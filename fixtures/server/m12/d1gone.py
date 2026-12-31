#!/usr/bin/env python3
"""D1: the cache of a client agent without a server, and how it comes back (docs/protocol/cache.md 5). d1gone.py RUN [CASE], 9 to 15 minutes
gone: the only server is killed, comes back, is stopped by SIGSTOP. noleader: two of three servers are killed for 10 minutes, the third answers with errors."""
import sys, threading, time
from common import Lab, calls, line, load, podman, read, service

CC = [None, "max-age=0", "max-age=5", "max-age=5, stale-if-error=20", "stale-if-error=20", "max-age=0, stale-if-error=20", "must-revalidate", "max-age=60, must-revalidate", "max-age=0, stale-if-error=0"]
KINDS = ["catalog/service/w%d", "health/service/w%d", "query/q%d/execute"]
case = sys.argv[2] if len(sys.argv) > 2 else "gone"
servers = {"s1": 11} if case == "gone" else {"s1": 11, "s2": 12, "s3": 13}


def all_reads(text, sent=True):
    """Each Cache-Control on an entry that no other touches, all at once."""
    lab.say(f"--- {text}")
    at = time.time()
    qs = [(p % i + "?cached", cc, lab.send("c1", "/v1/" + p % i + "?cached", timeout=100, headers={"Cache-Control": cc} if cc else None)) for p in KINDS for i, cc in enumerate(CC)]
    qs += [(p, None, lab.send("c1", "/v1/" + p, timeout=100)) for p in ("catalog/services?cached", "catalog/datacenters?cached", "agent/connect/ca/roots", "catalog/service/w0", "catalog/service/new?cached", "health/service/new?cached")]
    for p, cc, q in qs:
        a = q.get()
        lab.say(f"c1 {p} [{cc}] -> {line(a)}", at)


def follow(since, port):
    """When the cached entries have a new port, and how."""
    left = {p % i + "?cached" for p in KINDS[:2] for i in (0, 4)}
    while left and time.time() - since < 90:
        for p in sorted(left):
            a = lab.get("c1", "/v1/" + p, timeout=30)
            if f'Port":{port}' in a.text.replace(" ", ""):
                lab.say(f"   {p} has port {port} {a.at + a.took - since:.1f} s after the change: {line(a)}")
                left.discard(p)
        time.sleep(0.1)
    for p in left:
        lab.say(f"   {p} never had port {port}")


def ages():
    """Reads some entries five times a second, and notes when Age leaves 0 and when it is 0 again."""
    old = {}
    while not lab.stop:
        for p in ("catalog/service/w0?cached", "catalog/services?cached", "health/service/w0?cached", "agent/connect/ca/roots"):
            a = lab.get("c1", "/v1/" + p, timeout=30)
            now = int(a.head.get("Age", -1)) > 0
            if a.code == 200 and now != old.get(p, False):
                lab.say(f"   {p}: Age {a.head['Age'] if 'Age' in a.head else 'none, a MISS'}, before {old.get(p + ' age', 0)}", a.at)
                old[p] = now
            old[p + " age"] = a.head.get("Age")
        time.sleep(0.2)


def refreshes(since):
    """Every call of the agent for one entry, with what came."""
    for m in list(lab.events):
        if m["kind"] == "reply" and m["from"] == "c1" and m["at"] >= since and str(m["body"].get("ServiceName")) == "w0" and m["method"] == "Catalog.ServiceNodes":
            lab.say(f"   c1 -> {m['to']} {m['method']} w0 index {(m['body'].get('QueryOptions') or m['body']).get('MinQueryIndex')}: after {m['at'] - m['sent']:.2f} s {m['error'] or 'an answer'}", m["sent"])


with Lab("d1" + case, 172 if case == "gone" else 173, sys.argv[1], grpc=True) as lab:
    load(lab)
    for n, ip in servers.items():
        lab.agent(n, ip, f"-bootstrap-expect={len(servers)}", server=True, join=servers.values())
    lab.agent("c1", 21, join=servers.values())
    lab.ready("s1"), lab.ready("c1")
    for i in range(len(CC)):
        lab.do("s1", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": f"w{i}", "Port": 80}}, quiet=True)
        lab.get("s1", "/v1/query", method="POST", body={"Name": f"q{i}", "Service": {"Service": f"w{i}"}})
    change = lambda port: [lab.do("s1", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": f"w{i}", "Port": port}}, quiet=True) for i in range(len(CC))]
    time.sleep(2)
    all_reads("with a server, first")
    time.sleep(1)
    all_reads("with a server, again")
    start = time.time()
    threading.Thread(target=ages, daemon=True).start()
    if case == "gone":
        lab.signal("s1", "KILL", "the only server")
        end = time.time()
        for t in (0.5, 3, 7, 15, 23, 45, 90, 150):
            time.sleep(max(0, end + t - time.time()))
            all_reads(f"{t} s without a server")
        lab.start("s1")
        while lab.get("s1", "/v1/kv/x?", timeout=5).code not in (200, 404):
            time.sleep(0.1)
        lab.say("   s1 leads again")
        change(81)
        follow(time.time(), 81)
        all_reads("the server is back")
        time.sleep(5)
        lab.signal("s1", "STOP", "the server hangs")
        end = time.time()
        for t in (1, 40):
            time.sleep(max(0, end + t - time.time()))
            all_reads(f"{t} s with a server that hangs")
        lab.signal("s1", "CONT")
        time.sleep(15)
        change(82)
        follow(time.time(), 82)
    else:
        lead = lab.get("s1", "/v1/status/leader").json().split(":")[0]
        two = sorted(servers, key=lambda n: lab.agents[n] != lead)[:2]  # the leader and one more
        for n in two:
            lab.signal(n, "KILL")
        end = time.time()
        for t in (1, 12, 30, 60, 120):
            time.sleep(max(0, end + t - time.time()))
            all_reads(f"{t} s without a leader")
        time.sleep(max(0, end + 600 - time.time()))
        all_reads("600 s without a leader")
        for n in two:
            lab.start(n)
        alive = next(n for n in servers if n not in two)
        while lab.get(alive, "/v1/kv/x", timeout=20).code not in (200, 404):
            time.sleep(0.1)
        lab.say("   a leader again")
        for i in range(len(CC)):
            lab.do(alive, "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": f"w{i}", "Port": 81}}, quiet=True)
        follow(time.time(), 81)
    refreshes(start)
    lab.logs("c1", r"\[(WARN|ERROR)\].*(Catalog|cache|Roots|fetch|key=w0)", start)
