"""What the cases of M12 share, on m9/lab.py: one read with its cache headers and the calls it made the agent send.

AGENT=unsu: the client agents are unsu's, SERVER=unsu: the servers too; else Consul's. UNSU_BIN: the binary, else target/m12/bin/unsu.
The log of a run with unsu is in target/m12/SERVER/, and compare.py puts it beside the one of Consul in logs/."""
import json, os, re, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
import lab as m9  # noqa: E402
from lab import podman, proto, show  # noqa: E402,F401

ROOT = HERE + "/../../.."
AGENT, SERVER = os.environ.get("AGENT", "consul"), os.environ.get("SERVER", "consul")
if "unsu" in (AGENT, SERVER):
    sys.argv[0] = f"{ROOT}/target/m12/{SERVER}/{os.path.basename(sys.argv[0])}"  # where the lab puts its log
    os.makedirs(os.path.dirname(sys.argv[0]) + "/logs", exist_ok=True)


class Lab(m9.Lab):
    def __init__(self, name, third, run, grpc=False):
        # What unsu sends is its own affair, and to read its streams takes a package.
        super().__init__(name, third, run, grpc and AGENT == "consul")
        if "unsu" in (AGENT, SERVER):  # so that it goes beside one of Consul, and the two series beside each other
            self.p = self.p.replace("10.92.", "10.93." if SERVER == "consul" else "10.94.")
            self.iface = self.iface.replace("m9", "mc" if SERVER == "consul" else "mu")
            self.net, self.pre = "unsu_" + self.iface, self.iface + "-"

    def agent(self, n, ip, *args, server=False, files=None, **kw):
        if (SERVER if server else AGENT) == "unsu":
            kw["unsu"] = os.environ.get("UNSU_BIN", ROOT + "/target/m12/bin/unsu")
            # Only Consul's image has a directory for them.
            args += tuple(f"-config-file=/consul/{name}" for name in files or {})
            files = {f"/consul/{name}": text for name, text in (files or {}).items()}
        super().agent(n, ip, *args, server=server, files=files, **kw)


def metrics(lab, n):
    """What the agent counted; nothing at unsu, which has no such route yet."""
    a = lab.get(n, "/v1/agent/metrics")
    return a.json() if a.code == 200 else {"Gauges": [], "Counters": [], "Samples": []}


QUIET = ("Coordinate.Update", "Operator.FeatureGateGet", "Catalog.Register", "Catalog.Deregister")


def key(body):
    """What a call asks for: its name and the index it waits for."""
    q = body.get("QueryOptions") or body
    name = next((str(body[k]) for k in ("ServiceName", "QueryIDOrName", "Node", "Service", "Name", "ServiceAddress") if body.get(k)), "")
    return f"{name} index {q['MinQueryIndex']}" if q.get("MinQueryIndex") else name


def calls(lab, n, at, until=1e12, count=False):
    """The calls and streams the agent n began in that time, as one text."""
    out = []
    for m in list(lab.events):
        if m["from"] == n and at <= m["at"] <= until:
            if m["kind"] == "call" and m["method"] not in QUIET:
                out.append(f"{m['method']}({key(m['body'])})")
            elif m["kind"] == "grpc" and m["what"] == "message":
                out.append("Subscribe" + show(proto(bytes.fromhex(m["value"]))))
    return len(out) if count else ", ".join(out) or "nothing"


def body(a):
    if a.code != 200:
        return a.text.strip()[:230]
    ports = re.findall(r'"Port": ?([1-9]\d*)', a.text)
    return "port " + ",".join(sorted(set(ports))) if ports else f"{a.text.strip()[:70]!r}"


def line(a):
    h, f = a.head, []
    for k, t in (("X-Cache", ""), ("Age", "Age "), ("X-Consul-Index", "index "), ("X-Consul-Knownleader", "leader "), ("X-Consul-Lastcontact", "contact "), ("X-Consul-Query-Backend", ""), ("X-Consul-Effective-Consistency", ""),
                 ("X-Consul-Contenthash", "hash "), ("Cache-Control", "Cache-Control ")):
        if h.get(k) is not None:
            f.append(t + h[k])
    return f"{a.code} {', '.join(f) or 'no headers'}; {a.took:.2f} s; {body(a)}"


def read(lab, n, path, cc=None, wait=0.15, headers=None, sent=True, **kw):
    """One GET, noted with the calls it caused."""
    at = time.time()
    a = lab.get(n, "/v1/" + path, headers=(headers or {}) | ({"Cache-Control": cc} if cc is not None else {}), **kw)
    time.sleep(wait)
    lab.say(f"{n} {path}" + (f" [{cc}]" if cc is not None else "") + f" -> {line(a)}" + (f"; sent {calls(lab, n, at)}" if sent else ""), at)
    return a


def service(lab, n, name, port, **more):
    a = lab.get(n, "/v1/agent/service/register", method="PUT", body={"Name": name, "Port": port} | more)
    assert a.code == 200, a
    return a.at + a.took


def load(lab):
    """The machine's load, and by how much a sleep of 100 ms was late at worst."""
    def loop():
        late, last = 0, time.time()
        while not lab.stop:
            t = time.time()
            time.sleep(0.1)
            late = max(late, time.time() - t - 0.1)
            if t - last > 30:
                lab.say(f"load {os.getloadavg()[0]:.2f}, a sleep of 100 ms late by up to {late * 1000:.0f} ms")
                late, last = 0, t
    threading.Thread(target=loop, daemon=True).start()


def parallel(*jobs):
    ts = [threading.Thread(target=j) for j in jobs]
    [t.start() for t in ts]
    [t.join() for t in ts]


def config(**k):
    return {"own.json": json.dumps(k)}
