"""What the cases of M9 share: Consul agents on an internal podman network of their own (static addresses, joined by address, no
port published), HTTP to them, a reader of the packets to port 8300, a watcher of the catalog. Black box, Python standard library.
`lab.py net IFACE` runs in podman's network namespace: requests come as JSON lines on stdin, answers and RPC calls go to stdout.
"""
import base64, datetime, json, os, queue, re, socket, struct, subprocess, sys, threading, time, urllib.error, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../../wire/rpc-port")
from rpc_probe import Incomplete, dec  # noqa: E402


# ---- in the network namespace

def emit(o, lock=threading.Lock()):
    with lock:
        print(json.dumps(o, default=repr), flush=True)


def one_request(q):
    at = time.time()
    r = {"kind": "http", "id": q["id"], "at": at}
    try:
        body = base64.b64decode(q["body"]) if q["body"] is not None else None
        with urllib.request.urlopen(urllib.request.Request(q["url"], data=body, method=q["method"], headers=q["headers"]), timeout=q["timeout"]) as a:
            r |= {"code": a.status, "head": dict(a.headers), "raw": base64.b64encode(a.read()).decode()}
    except urllib.error.HTTPError as e:
        r |= {"code": e.code, "head": dict(e.headers), "raw": base64.b64encode(e.read()).decode()}
    except Exception as e:
        r |= {"code": 0, "head": {}, "raw": base64.b64encode(f"no answer: {getattr(e, 'reason', e)}".encode()).decode()}
    emit(r | {"took": time.time() - at})


class Tap:
    """The msgpack-RPC calls (first byte 0x04) to port 8300 from the packets on the bridge; other connections only by first byte."""

    def __init__(self, iface):
        self.flows, self.kind, self.streams, self.half, self.calls = {}, {}, {}, {}, {}
        self.sock = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)
        self.sock.bind((iface, 0))
        self.sock.setsockopt(263, 1, struct.pack("IHH8s", socket.if_nametoindex(iface), 1, 0, b""))  # SOL_PACKET, PACKET_ADD_MEMBERSHIP, promiscuous

    def value(self, t, flow, sid, v):
        """Header and body follow each other on a stream, both ways."""
        up = flow[3] == 8300
        if (flow, sid) not in self.half:
            self.half[flow, sid] = v
            return
        head, conn = self.half.pop((flow, sid)), flow if up else flow[2:] + flow[:2]
        if up:
            self.calls.setdefault((conn, sid), []).append((t, head["ServiceMethod"], v))
            emit({"kind": "call", "at": t, "from": flow[0], "to": flow[2], "method": head["ServiceMethod"], "body": v})
        elif self.calls.get((conn, sid)):
            t0, method, body = self.calls[conn, sid].pop(0)
            emit({"kind": "reply", "at": t, "from": conn[0], "to": conn[2], "method": method, "body": body, "error": head["Error"], "reply": v, "sent": t0})

    def data(self, t, flow, buf):
        up = flow[3] == 8300
        conn = flow if up else flow[2:] + flow[:2]
        if up and conn not in self.kind:
            self.kind[conn] = buf.pop(0)
            emit({"kind": "conn", "at": t, "from": flow[0], "to": flow[2], "first": self.kind[conn]})
        if self.kind.get(conn) != 4:
            return buf.clear()
        while len(buf) >= 12:
            _, typ, _, sid, n = struct.unpack(">BBHII", buf[:12])
            size = 12 + (n if typ == 0 else 0)
            if len(buf) < size:
                return
            s = self.streams.setdefault((flow, sid), bytearray())
            s += buf[12:size]
            del buf[:size]
            while s:
                try:
                    v, i = dec(bytes(s))
                except Incomplete:
                    break
                del s[:i]
                self.value(t, flow, sid, v)

    def run(self):
        while True:
            p = self.sock.recv(1 << 18)
            t = time.time()
            if p[12:14] != b"\x08\x00" or p[23] != 6:
                continue
            ip = p[14:14 + (struct.unpack(">H", p[16:18])[0] or len(p))]
            tcp = ip[(ip[0] & 15) * 4:]
            sport, dport, seq = struct.unpack(">HHI", tcp[:8])
            if 8300 not in (sport, dport):
                continue
            flow = (socket.inet_ntoa(ip[12:16]), sport, socket.inet_ntoa(ip[16:20]), dport)
            if tcp[13] & 2:
                self.flows[flow] = [seq + 1 & 0xFFFFFFFF, bytearray(), {}]
                self.kind.pop(flow, None)
                continue
            data = tcp[(tcp[12] >> 4) * 4:]
            f = self.flows.get(flow)
            if not data or not f:
                continue
            f[2][seq] = data
            while (s := next((s for s in f[2] if (f[0] - s) & 0xFFFFFFFF < 1 << 31), None)) is not None:
                d = f[2].pop(s)[(f[0] - s) & 0xFFFFFFFF:]
                f[1] += d
                f[0] = f[0] + len(d) & 0xFFFFFFFF
            if f[1]:
                self.data(t, flow, f[1])


def net(iface):
    threading.Thread(target=Tap(iface).run, daemon=True).start()
    emit({"kind": "ready"})
    for line in sys.stdin:
        threading.Thread(target=one_request, args=(json.loads(line),), daemon=True).start()


# ---- on the host

class Answer:
    def __init__(self, m):
        self.at, self.took, self.code, self.head, self.raw = m["at"], m["took"], m["code"], m["head"], base64.b64decode(m["raw"])
        self.text = self.raw.decode("utf-8", "replace")

    def json(self):
        return json.loads(self.text)

    def __str__(self):
        return f"{self.code} {self.text.strip()[:300]}"


def podman(*a, check=True, **kw):
    r = subprocess.run(["podman", *a], capture_output=True, text=True, **kw)
    if check and r.returncode:
        raise RuntimeError(f"podman {a}: {r.stderr}")
    return r.stdout


def full(d):
    """d without the fields that hold nothing."""
    if isinstance(d, dict):
        return {k: v for k, v in ((k, full(v)) for k, v in d.items()) if v not in (None, "", 0, False, [], {})}
    return [full(v) for v in d] if isinstance(d, list) else d


def flat(d, pre=""):
    out = {}
    for k, v in d.items():
        out |= flat(v, f"{pre}{k}.") if isinstance(v, dict) and v else {pre + k: v}
    return out


class Lab:
    """name: of the case; third: the third number of its /24 in run 1, 10.92.third.0; each run after it takes 10 more, so that runs go side by side."""

    def __init__(self, name, third, run):
        self.name, self.p, self.run, self.iface = name, f"10.92.{third + 10 * int(run) - 10}.", run, f"m9{name}r{run}"
        self.net, self.pre = "unsu_" + self.iface, self.iface + "-"
        self.lines, self.events, self.ids, self.waiting, self.agents, self.lock = [], [], 0, {}, {}, threading.Lock()
        self.image = re.search(r"image: (docker.io/hashicorp/consul:\S+)", open(HERE + "/../../../devenv/compose.yaml").read())[1]
        self.t0, self.child, self.watched, self.stop, self.quiet = time.time(), None, {}, False, False

    def __enter__(self):
        podman("network", "create", "--internal", "--interface-name", self.iface, "--subnet", self.p + "0/24", self.net)
        return self

    def __exit__(self, *exc):
        self.stop = True
        if self.child:
            self.child.stdin.close()
            self.child.wait()
        for a in self.agents:
            podman("rm", "-f", "-v", "-t", "0", self.pre + a, check=False)
        podman("network", "rm", self.net, check=False)
        with open(f"{HERE}/logs/{self.name}-{self.run}.txt", "w") as f:
            f.writelines(l.rstrip() + "\n" for _, l in sorted(self.lines, key=lambda x: x[0]))

    def say(self, text, at=None):
        at = at or time.time()
        with self.lock:
            self.lines.append((at, f"{at - self.t0:8.3f} {text}"))

    def agent(self, n, ip, *args, server=False, join=(), files=None, mem="1g"):
        """Starts an agent; files: name to text, in /consul/config if the name is not a path."""
        self.agents[n] = self.p + str(ip)
        i = len(self.agents)
        podman("create", "--name", self.pre + n, "--hostname", n, "--network", self.net, "--ip", self.agents[n], "--memory", mem, "--log-driver", "k8s-file", self.image,
               "agent", f"-node={n}", f"-node-id=00000000-0000-4000-8000-0000000009{i:02}", "-data-dir=/consul/data", f"-bind={self.agents[n]}", "-client=0.0.0.0", "-log-level=debug",
               *(["-server"] if server else []), *[f"-retry-join={self.p}{j}" for j in join], *args)
        for name, text in (files or {}).items():
            self.put(n, name, text)
        podman("start", self.pre + n)
        if not self.child:
            self.child = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/lab.py", "net", self.iface], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            assert "ready" in self.child.stdout.readline()
            threading.Thread(target=self.read, daemon=True).start()

    def signal(self, n, sig, text=None):
        """Process 1 of the image is an init that hands a signal on; SIGKILL ends all. Notes when the container ended and its exit code, but for STOP, CONT and HUP."""
        self.say(f"=== {sig} to {n}" + (f": {text}" if text else ""))
        if sig in ("STOP", "CONT", "HUP"):
            return podman("exec", self.pre + n, "killall", f"-{sig}", "consul")
        podman("kill", "-s", sig, self.pre + n)
        code = podman("wait", self.pre + n).strip()
        self.say(f"   {n} has ended, exit code {code}")

    def start(self, n):
        self.say(f"=== {n} starts")
        podman("start", self.pre + n)

    def watch_agent(self, n, every=0.05):
        """Notes every change of what the agent itself says of its services and checks, and when it answers or does not."""
        def loop():
            old = None
            while not self.stop:
                a, b = self.get(n, "/v1/agent/services", timeout=5), self.get(n, "/v1/agent/checks", timeout=5)
                t = a.at + a.took
                if a.code != 200 or b.code != 200:
                    new = None
                else:
                    new = {k: v for k, v in flat({"service": a.json(), "check": b.json()}).items() if v not in (None, "", [], {}, 0, False)}
                if self.quiet:
                    old = new
                elif new is None and old is not None:
                    self.say(f"   {n} itself: {a if a.code != 200 else b}", t)
                elif new is not None and old is None:
                    self.say(f"   {n} itself answers: {len(a.json())} services, checks: " + "; ".join(f"{c['CheckID']} {c['Status']} {c['Output'][:60]!r}" for _, c in sorted(b.json().items())), t)
                elif new != old:
                    self.say(f"   {n} itself: " + "; ".join(changes(old, new)), t)
                old = new
                time.sleep(every)
        threading.Thread(target=loop, daemon=True).start()

    def files(self, n, where, contents=False):
        """The files under a directory of the agent: mode, owner, size, name, and what is in them."""
        text = podman("exec", self.pre + n, "sh", "-c", f"find {where} -exec stat -c '%A %U %s %n' {{}} + | sort -k4" + (f"; for f in $(find {where} -type f | sort); do echo; echo \"## $f\"; cat $f; done" if contents else ""))
        self.say(f"   files of {n}:\n" + "\n".join("           | " + l for l in text.splitlines() if l))

    def put(self, n, name, text):
        path = f"/tmp/.{self.pre}{n}"
        with open(path, "w") as f:
            f.write(text)
        podman("cp", path, f"{self.pre}{n}:" + (name if name[0] == "/" else f"/consul/config/{name}"))
        os.unlink(path)

    def read(self):
        for line in self.child.stdout:
            m = json.loads(line)
            if m["kind"] == "http":
                self.waiting.pop(m["id"]).put(Answer(m))
            else:
                names = {a: n for n, a in self.agents.items()}
                m["from"], m["to"] = names.get(m["from"], m["from"]), names.get(m["to"], m["to"])
                self.events.append(m)

    def send(self, n, path, method="GET", body=None, timeout=60, headers=None):
        """A request in the background; .get() is its answer."""
        if body is not None and not isinstance(body, bytes):
            body = (body if isinstance(body, str) else json.dumps(body)).encode()
        q = queue.Queue()
        with self.lock:
            self.ids += 1
            self.waiting[self.ids] = q
            self.child.stdin.write(json.dumps({"id": self.ids, "url": f"http://{self.agents[n]}:8500{path}", "method": method, "timeout": timeout, "headers": headers or {},
                                               "body": None if body is None else base64.b64encode(body).decode()}) + "\n")
            self.child.stdin.flush()
        return q

    def get(self, n, path, **kw):
        return self.send(n, path, **kw).get()

    def do(self, n, path, body=None, method="PUT", quiet=False):
        a = self.get(n, path, method=method, body=body)
        if not quiet or a.code != 200:
            self.say(f"{n}: {method} {path} {json.dumps(body) if body is not None else ''} -> {a}", a.at)
        return a

    def ready(self, n, tries=600):
        """Until the agent n sees a leader and its node is in the catalog."""
        for _ in range(tries):
            a = self.get(n, f"/v1/health/node/{n}")
            if a.code == 200 and any(c["CheckID"] == "serfHealth" for c in a.json()):
                return
            time.sleep(0.1)
        raise RuntimeError(f"{n} is not ready")

    def catalog(self, at, node):
        """What the server `at` has under the name of the node, as flat fields without the indexes; None if there is no answer."""
        a, b = self.send(at, f"/v1/catalog/node-services/{node}?stale", timeout=5), self.send(at, f"/v1/health/node/{node}?stale", timeout=5)
        a, b = a.get(), b.get()
        if a.code != 200 or b.code != 200:
            return None
        a = a.json() or {"Node": {}, "Services": []}
        d = {"node": a["Node"] or {}, "service": {s["ID"]: s for s in a["Services"] or []}, "check": {c["CheckID"]: c for c in b.json()}}
        return {k: v for k, v in flat(d).items() if not k.endswith("Index") and v not in (None, "", [], {}, False)}

    def watch(self, at, node, every=0.1):
        """Notes every change of the node's entries in the catalog."""
        def loop():
            old = None
            while not self.stop:
                new, t = self.catalog(at, node), time.time()
                if new is not None and old is not None and new != old and not self.quiet:
                    self.say(f"   catalog of {node}: " + "; ".join(changes(old, new)), t)
                if new is not None:
                    old = self.watched[node] = new
                time.sleep(every)
        threading.Thread(target=loop, daemon=True).start()
        while node not in self.watched:
            time.sleep(0.05)

    def rpc(self, since, frm, skip=("Operator.FeatureGateGet", "Coordinate.Update"), brief=True):
        """Notes the RPC calls an agent sent since a time."""
        for m in list(self.events):
            if m["kind"] == "reply" and m["from"] == frm and m["sent"] >= since and m["method"] not in skip:
                self.say(self.brief(m) if brief else f"   RPC {frm} -> {m['to']} {m['method']} {json.dumps(full(m['body']), sort_keys=True)}"
                         + (f": {m['error']}" if m["error"] else ""), m["sent"])

    def brief(self, m):
        """A sync's call without what is the same in each: a registration of a service or a check without the node's fields."""
        b = full(m["body"])
        if b.get("SkipNodeUpdate"):
            b = {k: v for k, v in b.items() if k in ("Service", "Check", "Checks", "Token")}
        return f"   RPC {m['from']} -> {m['to']} {m['method']} " + json.dumps({k: v for k, v in b.items() if k != "Datacenter"}, sort_keys=True)

    def output(self, n):
        return subprocess.run(["podman", "logs", self.pre + n], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout.splitlines()

    def logs(self, n, pattern, since=0, until=1e12):
        for l in self.output(n):
            m = re.match(r"(\d{4}-\S+?)Z? +(\[.*)", l)
            if m and re.search(pattern, m[2]):
                t = datetime.datetime.fromisoformat(m[1] + "+00:00").timestamp()
                if since <= t <= until:
                    self.say(f"   log {n} {m[2][:400]}", t)


def changes(old, new):
    """One text for each thing that came, went or changed; a new or lost service or check is one entry."""
    head = lambda k: ".".join(k.split(".")[:2])
    was, now, out = {head(k) for k in old}, {head(k) for k in new}, []
    for h in sorted(was | now):
        if h.startswith(("service.", "check.")) and (h not in was or h not in now):
            out.append(("+" if h in now else "-") + h)
        else:
            out += [f"{k}: {json.dumps(old.get(k))} -> {json.dumps(new.get(k))}" for k in sorted(old.keys() | new.keys()) if head(k) == h and old.get(k) != new.get(k)]
    return out


if __name__ == "__main__":
    net(sys.argv[2])
