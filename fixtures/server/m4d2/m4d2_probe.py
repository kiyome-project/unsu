#!/usr/bin/env python3
"""M4d-2 task 16 probes (docs/protocol/rpc.md 9.19, server.md 9.3, http-api.md 7.4). Black box, Python standard library,
no unsu code. Builds on fixtures/server/m4d/m4d_probe.py (and the two probes it imports), mounted beside it in /probe.

usage: m4d2_probe.py HOST SCENARIO [ARGS...]
  raw METHOD=HEX...      m4d_probe.py raw: one 0x04 connection, one call per argument, exact body bytes
  at TIMES METHOD=HEX    TIMES is a comma list of Unix times; at each one, prints the time and makes the call as raw
                         (a new 0x04 connection per call)
  http SPEC...           SPEC is GET:/path or PUT:/path=JSON; one HTTP/1.1 request each to HOST:8500, prints the status
                         and the body
  watch SECONDS          for SECONDS, about every 0.3 s: GET /v1/operator/autopilot/state, .../autopilot/health,
                         /v1/operator/raft/configuration (HTTP, HOST:8500) and Operator.ServerHealth (0x04, HOST:8300,
                         body {"Datacenter": "unsu-ref"}); prints one line per server whenever the line set changes, then
                         the last full answers (the 0x04 one with its msgpack formats)
"""
import json
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, "/probe")
from m4c_probe import typed  # noqa: E402
from m4d_probe import raw  # noqa: E402
from rpc_probe import DC, Session, enc  # noqa: E402


def ts():
    t = time.time()
    return time.strftime("%H:%M:%S", time.gmtime(t)) + f".{int(t * 1000) % 1000:03d}"


def js(v):
    return json.dumps(v, sort_keys=True, default=lambda b: b.hex() if isinstance(b, bytes) else repr(b))


def get(host, method, path, body=None):
    req = urllib.request.Request(f"http://{host}:8500{path}", method=method,
                                 data=None if body is None else body.encode())
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:  # 429 from autopilot/health carries the body
        return e.code, e.read().decode()


def http(host, *specs):
    for spec in specs:
        method, _, rest = spec.partition(":")
        path, _, body = rest.partition("=")
        code, text = get(host, method, path, body or None)
        print(f"== {ts()} {method} {path} {body}\nHTTP {code}\n{text}", flush=True)


def at(host, times, spec):
    for t in (float(x) for x in times.split(",")):
        time.sleep(max(0.0, t - time.time()))
        print(f"# {ts()} call", flush=True)
        raw(host, spec)


def server_health(sess, seq):
    sid = sess.open()
    h, b, _ = sess.call(sid, "Operator.ServerHealth", {"Datacenter": DC}, seq, timeout=5)
    return h, b


def watch(host, seconds):
    sess, seq, last, keep = Session(host), 0, None, {}
    end = time.time() + float(seconds)
    while time.time() < end:
        t, rows = ts(), {}
        try:
            code, text = get(host, "GET", "/v1/operator/autopilot/state")
            st = json.loads(text)
            keep["state"] = text
            head = f"state HTTP {code} Healthy={st['Healthy']} FailureTolerance={st['FailureTolerance']} " \
                   f"OptimisticFailureTolerance={st['OptimisticFailureTolerance']}"
            for s in st["Servers"].values():
                rows.setdefault(s["Name"], {})["state"] = f"NodeStatus={s['NodeStatus']} Status={s['Status']} " \
                                                         f"Healthy={s['Healthy']}"
        except (OSError, ValueError, KeyError) as e:
            head = f"state error {e}"
        try:
            code, text = get(host, "GET", "/v1/operator/autopilot/health")
            hl = json.loads(text)
            keep["health"] = text
            head += f" | health HTTP {code} Healthy={hl['Healthy']} FailureTolerance={hl['FailureTolerance']}"
            for s in hl["Servers"]:
                rows.setdefault(s["Name"], {})["health"] = f"SerfStatus={s['SerfStatus']} Healthy={s['Healthy']}"
        except (OSError, ValueError, KeyError) as e:
            head += f" | health error {e}"
        try:
            _, text = get(host, "GET", "/v1/operator/raft/configuration")
            for s in json.loads(text)["Servers"]:
                rows.setdefault(s["Node"], {})["raft"] = f"Voter={s['Voter']} Leader={s['Leader']}"
        except (OSError, ValueError, KeyError) as e:
            head += f" | raft error {e}"
        seq += 1
        h, b = server_health(sess, seq)
        if h is None or b is None or (h.get("Error") or "") != "":
            head += f" | 0x04 {js(h)} {js(b)}"
            if h is None:  # the connection is gone: open a new one for the next round
                sess.close()
                sess = Session(host)
        else:
            body = b
            head += f" | 0x04 Healthy={body['Healthy']} FailureTolerance={body['FailureTolerance']}"
            for s in body["Servers"]:
                rows.setdefault(s["Name"], {})["0x04"] = f"SerfStatus={s['SerfStatus']} Healthy={s['Healthy']}"
        now = [head] + [f"  {n}: " + "; ".join(f"{k} {v}" for k, v in sorted(r.items()) if k != "raft")
                        + ("; raft " + r["raft"] if "raft" in r else "; not in raft configuration")
                        for n, r in sorted(rows.items())]
        if now != last:
            print(f"# {t}", *now, sep="\n", flush=True)
            last = now
        time.sleep(0.3)
    print(f"# {ts()} last full answers\nstate {keep.get('state')}\nhealth {keep.get('health')}", flush=True)
    seq += 1
    sid = sess.open()
    sess.send(sid, enc({"Seq": seq, "ServiceMethod": "Operator.ServerHealth"}) + enc({"Datacenter": DC}))
    h = sess.read_value(sid, 5)
    b = sess.bufs.get(sid, bytearray())
    for _ in range(50):  # the body may still be arriving
        try:
            body = typed(bytes(b))[0]
            print(f"Operator.ServerHealth header {js(h)}\nbody {json.dumps(body, indent=1)}", flush=True)
            break
        except Exception:  # noqa: BLE001 (incomplete msgpack)
            time.sleep(0.1)
    sess.close()


if __name__ == "__main__":
    host, scen, *rest = sys.argv[1:]
    {"raw": raw, "at": at, "http": http, "watch": watch}[scen](host, *rest)
