"""What the cases of M12 share, on m9/lab.py: one read with its cache headers and the calls it made the agent send."""
import json, os, re, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
from lab import Lab, podman, proto, show  # noqa: E402,F401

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
