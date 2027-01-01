"""What the cases of M9 share: Consul agents on an internal podman network of their own (static addresses, joined by address, no
port published), HTTP to them, a reader of the packets to port 8300, a watcher of the catalog. Black box, Python standard library.
`lab.py dns HOST NAME TYPE` and `lab.py net IFACE` run in podman's network namespace; to the second requests come as JSON lines on stdin, answers and RPC calls go to stdout.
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


def proto(b):
    """A protobuf message without its schema: [field, value] pairs. A field of bytes is a text if all of it is printable, else a
    message if it reads as one, else hex."""
    out, i = [], 0

    def varint():
        nonlocal i
        v = n = 0
        while True:
            v, n, i = v | (b[i] & 127) << n, n + 7, i + 1
            if b[i - 1] < 128:
                return v
    while i < len(b):
        key = varint()
        if key & 7 == 0:
            out.append([key >> 3, varint()])
        elif key & 7 in (1, 5):
            n = 8 if key & 7 == 1 else 4
            out.append([key >> 3, "fixed " + b[i:i + n].hex()])
            i += n
        elif key & 7 == 2 and key >> 3:
            n = varint()
            v, i = b[i:i + n], i + n
            if len(v) != n:
                raise ValueError
            if v and all(31 < c < 127 for c in v):
                out.append([key >> 3, v.decode()])
                continue
            try:
                out.append([key >> 3, proto(v)])
            except (ValueError, IndexError):
                out.append([key >> 3, "hex " + v.hex()])
        else:
            raise ValueError
    return out


def message(*fields):
    """The hex of a protobuf message from (field, number, text or message in hex as bytes)."""
    def varint(v):
        return bytes([v & 127 | 128]) + varint(v >> 7) if v > 127 else bytes([v])
    out = b""
    for k, v in fields:
        out += varint(k << 3) + varint(v) if isinstance(v, int) else varint(k << 3 | 2) + varint(len(v)) + (v if isinstance(v, bytes) else v.encode())
    return out


def subscription(topic, key=None, *more):
    """A request of Subscribe: 1 topic, 5 datacenter, 9 every key, 10 one key; more: other fields."""
    return message((1, topic), *more, (5, "dc1"), (9, 1) if key is None else (10, message((1, key))))


def show(m):
    return "{" + ", ".join(f"{k}: " + (show(v) if isinstance(v, list) else json.dumps(v)) for k, v in m) + "}"


class H2:
    """One direction of an HTTP/2 connection with gRPC: told every call's headers, messages, RST_STREAM and GOAWAY. Needs `hpack` from PyPI."""

    def __init__(self, tell, preface):
        import hpack
        self.tell, self.preface, self.hpack, self.half = tell, 24 if preface else 0, hpack.Decoder(), {}

    def data(self, buf):
        if self.preface:
            if len(buf) < 24:
                return
            del buf[:24]
            self.preface = 0
        while len(buf) >= 9 and len(buf) >= 9 + (n := int.from_bytes(buf[:3], "big")):
            typ, flags, sid, d = buf[3], buf[4], int.from_bytes(buf[5:9], "big") & 0x7FFFFFFF, bytes(buf[9:9 + n])
            del buf[:9 + n]
            if typ in (0, 1) and flags & 8:
                d = d[1:len(d) - d[0]]
            if typ == 0:
                h = self.half.setdefault(sid, bytearray())
                h += d
                while len(h) >= 5 and len(h) >= 5 + (n := int.from_bytes(h[1:5], "big")):
                    self.tell(sid, "message", h[5:5 + n].hex())
                    del h[:5 + n]
            elif typ == 1:
                self.tell(sid, "headers", {k: v for k, v in self.hpack.decode(d[5:] if flags & 32 else d)})
            elif typ in (3, 7):
                self.tell(sid, "RST_STREAM" if typ == 3 else "GOAWAY", d.hex())
            if flags & 1 and typ < 2:
                self.tell(sid, "end", None)


class Tap:
    """The msgpack-RPC calls (first byte 0x04) and the gRPC calls (0x08) to port 8300 from the packets on the bridge; other connections only by first byte."""

    def __init__(self, iface, grpc=False):
        self.grpc, self.h2 = grpc, {}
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
            if self.kind[conn] == 8 and self.grpc:
                for f in (conn, conn[2:] + conn[:2]):
                    self.h2[f] = H2(lambda sid, what, v, f=f: emit({"kind": "grpc", "at": time.time(), "from": f[0], "to": f[2], "conn": conn, "stream": sid, "what": what, "value": v}), f == conn)
        if self.kind.get(conn) == 8 and self.grpc:
            return self.h2[flow].data(buf)
        if self.kind.get(conn) != 4:
            if self.kind.get(conn) == 8:
                emit({"kind": "h2", "at": t, "from": flow[0], "to": flow[2], "bytes": len(buf)})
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
            if not self.grpc and self.kind.get(flow if dport == 8300 else flow[2:] + flow[:2]) == 8:
                # Only counted, so that it goes on after a packet that the capture lost.
                end = seq + len(data) & 0xFFFFFFFF
                if 0 < (end - f[0]) & 0xFFFFFFFF < 1 << 31:
                    f[0] = end
                    self.data(t, flow, bytearray(data))
                continue
            f[2][seq] = data
            while (s := next((s for s in f[2] if (f[0] - s) & 0xFFFFFFFF < 1 << 31), None)) is not None:
                d = f[2].pop(s)[(f[0] - s) & 0xFFFFFFFF:]
                f[1] += d
                f[0] = f[0] + len(d) & 0xFFFFFFFF
            if f[1]:
                self.data(t, flow, f[1])


def net(iface, grpc=""):
    threading.Thread(target=Tap(iface, bool(grpc)).run, daemon=True).start()
    emit({"kind": "ready"})
    for line in sys.stdin:
        threading.Thread(target=one_request, args=(json.loads(line),), daemon=True).start()


def ask_dns(host, name, typ):
    """One question by UDP: prints the code and all records."""
    q = b"\x12\x34\x01\x00\0\1\0\0\0\0\0\0" + b"".join(bytes([len(x)]) + x.encode() for x in name.split(".")) + b"\0" + struct.pack(">HH", int(typ), 1)
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.settimeout(20)
    s.sendto(q, (host, 8600))
    r = s.recv(65535)

    def read(i):
        out = []
        while r[i]:
            if r[i] >= 192:
                return ".".join(out + [read((r[i] & 63) << 8 | r[i + 1])[0]]), i + 2
            out.append(r[i + 1:i + 1 + r[i]].decode())
            i += 1 + r[i]
        return ".".join(out), i + 1
    i, out = read(12)[1] + 4, []
    for _ in range(sum(struct.unpack(">HHH", r[6:12]))):
        who, i = read(i)
        t, _, _, n = struct.unpack(">HHIH", r[i:i + 10])
        i += 10
        out.append(f"{who} " + (f"A {socket.inet_ntoa(r[i:i + 4])}" if t == 1 else f"SRV {struct.unpack('>H', r[i + 4:i + 6])[0]} {read(i + 6)[0]}" if t == 33 else
                                f"{ {2: 'NS', 5: 'CNAME', 12: 'PTR'}[t]} {read(i)[0]}" if t in (2, 5, 12) else f"type {t}"))
        i += n
    print("NOERROR FORMERR SERVFAIL NXDOMAIN NOTIMP REFUSED".split()[r[3] & 15], "; ".join(out))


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

    def __init__(self, name, third, run, grpc=False):
        self.name, self.p, self.run, self.iface = name, f"10.92.{third + 10 * int(run) - 10}.", run, f"m9{name}r{run}"
        self.taps_grpc, self.helpers = grpc, []
        self.net, self.pre = "unsu_" + self.iface, self.iface + "-"
        self.lines, self.events, self.ids, self.waiting, self.agents, self.lock = [], [], 0, {}, {}, threading.Lock()
        self.image = re.search(r"image: (docker.io/hashicorp/consul:\S+)", open(HERE + "/../../../devenv/compose.yaml").read())[1]
        self.dev_image, self.unsu = "@".join(re.findall(r'^(?:image|digest) = "(.+)"', open(HERE + "/../../../devenv/image.lock").read(), re.M)), set()
        self.t0, self.child, self.watched, self.stop, self.quiet = time.time(), None, {}, False, False

    def __enter__(self):
        podman("network", "create", "--internal", "--interface-name", self.iface, "--subnet", self.p + "0/24", self.net)
        return self

    def __exit__(self, *exc):
        self.stop = True
        for p in self.helpers:
            p.stdin.close()
            p.wait()
        if self.child:
            self.child.stdin.close()
            self.child.wait()
        for a in self.agents:
            podman("rm", "-f", "-v", "-t", "0", self.pre + a, check=False)
            self.forget(a)
        podman("network", "rm", self.net, check=False)
        logs = os.environ.get("LOGS") or os.path.dirname(os.path.abspath(sys.argv[0])) + "/logs"
        with open(f"{logs}/{self.name}-{self.run}.txt", "w") as f:
            f.writelines(l.rstrip() + "\n" for _, l in sorted(self.lines, key=lambda x: x[0]))

    def say(self, text, at=None):
        at = at or time.time()
        with self.lock:
            self.lines.append((at, f"{at - self.t0:8.3f} {text}"))

    def agent(self, n, ip, *args, server=False, join=(), files=None, mem="1g", create=(), level="debug", unsu=None):
        """Starts an agent; unsu: the path of the binary, for one of unsu instead of Consul, as UNSU_ALL in the environment says for all, its data and /tmp under the directory STATE, if that is there too; files: name to text, in /consul/config if the name is not a path; create: more flags for podman; level: None for no flag, as a flag wins over a file."""
        self.agents[n] = self.p + str(ip)
        i = list(self.agents).index(n) + 1
        unsu = unsu or os.environ.get("UNSU_ALL")
        if unsu:
            self.unsu.add(n)
            args += tuple(f"-config-file=/consul/{name}" for name in files or {} if name[0] != "/")
        where = ["-v", "/consul"]
        if unsu and os.environ.get("STATE"):
            self.forget(n)
            where = []
            for path in ("/consul", "/tmp"):
                os.makedirs(own := f"{os.environ['STATE']}/{self.pre}{n}{path}")
                os.chmod(own, 0o1777 if path == "/tmp" else 0o755)
                where += ["-v", f"{own}:{path}:z"]
        podman("create", "--name", self.pre + n, "--hostname", n, "--network", self.net, "--ip", self.agents[n], "--memory", mem, "--log-driver", "k8s-file", *create,
               *([*where, "-v", f"{os.path.realpath(unsu)}:/unsu:ro,z", self.dev_image, "/unsu"] if unsu else [self.image]),
               "agent", f"-node={n}", f"-node-id=00000000-0000-4000-8000-0000000009{i:02}", "-data-dir=/consul/data", f"-bind={self.agents[n]}", "-client=0.0.0.0", *([f"-log-level={level}"] if level else []),
               *(["-server"] if server else []), *[f"-retry-join={self.p}{j}" for j in join], *args)
        for name, text in (files or {}).items():
            self.put(n, name, text)
        podman("start", self.pre + n)
        if not self.child:
            self.child = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/lab.py", "net", self.iface, *(["grpc"] if self.taps_grpc else [])], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            assert "ready" in self.child.stdout.readline()
            threading.Thread(target=self.read, daemon=True).start()

    def signal(self, n, sig, text=None):
        """Process 1 of the image is an init that hands a signal on; SIGKILL ends all. Notes when the container ended and its exit code, but for STOP, CONT and HUP."""
        self.say(f"=== {sig} to {n}" + (f": {text}" if text else ""))
        if sig in ("STOP", "CONT", "HUP") and n not in self.unsu:
            return podman("exec", self.pre + n, "killall", f"-{sig}", "consul")
        podman("kill", "-s", sig, self.pre + n)
        if sig in ("STOP", "CONT", "HUP"):
            return
        code = podman("wait", self.pre + n).strip()
        self.say(f"   {n} has ended, exit code {code}")

    def remove(self, n):
        """The container with its data; agent() with the same name makes it anew."""
        self.say(f"=== {n} goes with its data")
        podman("rm", "-f", "-v", "-t", "0", self.pre + n)

    def forget(self, n):
        if os.environ.get("STATE"):
            podman("unshare", "rm", "-rf", f"{os.environ['STATE']}/{self.pre}{n}")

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
        podman("cp", path, f"{self.pre}{n}:" + (name if name[0] == "/" else f"/consul/{name}" if n in self.unsu else f"/consul/config/{name}"))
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
            self.child.stdin.write(json.dumps({"id": self.ids, "url": f"http://{self.agents[n]}{'' if ':' in self.agents[n] else ':8500'}{path}", "method": method, "timeout": timeout, "headers": headers or {},
                                               "body": None if body is None else base64.b64encode(body).decode()}) + "\n")
            self.child.stdin.flush()
        return q

    def get(self, n, path, **kw):
        return self.send(n, path, **kw).get()

    def dns(self, n, name, typ):
        r = subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/lab.py", "dns", self.agents[n], name, str(typ)], capture_output=True, text=True)
        return r.stdout.strip() or r.stderr.strip().splitlines()[-1]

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

    def subscribe(self, at, names, skip=()):
        """Subscribes at a server with sub.py; names: name to request. Notes all that comes, without the headers of an answer that goes on, and without its last frame."""
        p = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/sub.py", self.agents[at], *[r.hex() for r in names.values()]], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.helpers.append(p)

        def loop():
            for m in map(json.loads, p.stdout):
                n = list(names)[m["i"]]
                if m["what"] == "headers" and "grpc-status" not in m["value"] or m["what"] in ("closed", "end"):
                    continue
                self.say(f"   [{n}] {m['what']} " + (show(proto(bytes.fromhex(m["value"]))) if m["what"] == "message" else json.dumps(m["value"] or "")), m["at"])
        for n, r in names.items():
            self.say(f"   [{n}] subscribes at {at}: {show(proto(r))}")
        threading.Thread(target=loop, daemon=True).start()
        return p

    def grpc(self, frm, since=0, messages=True):
        """Notes the gRPC of an agent with its servers."""
        for m in list(self.events):
            if m["kind"] == "grpc" and frm in (m["from"], m["to"]) and m["at"] >= since:
                v = m["value"]
                if m["what"] == "message":
                    v = show(proto(bytes.fromhex(v)))
                    if m["from"] != frm and not messages:
                        continue
                elif m["what"] == "headers":
                    if "grpc-status" not in v:
                        continue
                    v = json.dumps(v)
                self.say(f"   gRPC {m['from']} -> {m['to']}, stream {m['stream']}: {m['what']} {v or ''}", m["at"])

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
    {"net": net, "dns": ask_dns}[sys.argv[1]](*sys.argv[2:])
