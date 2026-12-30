#!/usr/bin/env python3
"""B3: the index of a stream, and what a stream does at a leader change, a restore and the end of a server (docs/protocol/agent.md
11.3). b3.py RUN
c1 waits on the health of `web` all the time; sub.py subscribes at each server too. Needs `hpack` from PyPI."""
import sys, threading, time
from lab import Lab, subscription

S = ("s1", "s2", "s3")
INDEX = 4  # the field of the index in a request; 11.1

with Lab("b3", 109, sys.argv[1], grpc=True) as lab:
    for i, n in enumerate(S):
        lab.agent(n, 11 + i, "-bootstrap-expect=3", server=True, join=[11, 12, 13])
    lab.agent("c1", 21, join=[11, 12, 13])
    lab.ready("c1")
    names = {f"{lab.agents[n]}:8300": n for n in S}
    ids = {n: lab.get(n, "/v1/agent/self").json()["Config"]["NodeID"] for n in S}
    alive = set(S)

    def leader():
        while True:
            for n in alive:
                a = lab.get(n, "/v1/status/leader", timeout=3)
                if a.code == 200 and names.get(a.json()) in alive:
                    return names[a.json()]
            time.sleep(0.2)

    def reg(name="web", i=1, **kw):
        lab.do(leader(), "/v1/catalog/register", {"Node": f"n{i}", "Address": f"192.0.2.{i}", "Service": {"Service": name} | kw})

    def ask(what, path):
        a = lab.get("c1", "/v1/" + path)
        lab.say(f"   {what}: {path} -> {a.code}, index {a.head.get('X-Consul-Index')}, {a.head.get('X-Consul-Query-Backend')}, leader {a.head.get('X-Consul-Knownleader')}, {a.took:.2f} s, "
                + (f"ports {[x.get('Service', {}).get('Port') or x.get('ServicePort') for x in a.json()]}" if a.code == 200 else a.text.strip()), a.at)
        return a

    def blocked():
        """A client that asks again and again with the last index."""
        i, last = 1, None
        while not lab.stop:
            a = lab.get("c1", f"/v1/health/service/web?index={i}&wait=60s", timeout=90)
            if lab.stop:
                return
            now = (a.code, a.head.get("X-Consul-Index"), [x["Service"].get("Port") for x in a.json()] if a.code == 200 else a.text.strip())
            if now != last or a.took < 1:
                lab.say(f"   c1's waiting client: index={i} -> {now[0]}, index {now[1]}, {now[2]}, after {a.took:.2f} s", a.at + a.took)
            last, i = now, int(a.head.get("X-Consul-Index") or 0) or 1
            time.sleep(0.2)

    lab.say(f"=== the index; {leader()} leads")
    ask("nothing there yet", "health/service/web?index=1&wait=1s")
    reg(Port=1)
    reg("other", 2)
    for i in range(5):
        lab.do(leader(), "/v1/kv/x", str(i))
    reg("third", 3)
    ask("plain", "health/service/web")
    ask("stream", "health/service/web?index=1&wait=1s")
    ask("a service without an instance, plain", "health/service/none")
    ask("a service without an instance", "health/service/none?index=1&wait=1s")
    now = int(ask("plain, another service has changed since", "health/service/web").head["X-Consul-Index"])
    stream = int(ask("stream", "health/service/web?index=1&wait=1s").head["X-Consul-Index"])
    for what, i in (("the plain read's index", now), ("the stream's index", stream), ("one less", stream - 1), ("an index far ahead", 10**6)):
        ask(what, f"health/service/web?index={i}&wait=3s")
        ask(what + ", another key", f"health/service/other?index={i}&wait=3s")
        ask(what + ", not from the stream", f"catalog/service/web?index={i}&wait=3s")
    lead = leader()
    lab.subscribe(lead, {f"index {w}": subscription(1, "web", (INDEX, i)) for w, i in (("of the stream", stream), ("one less", stream - 1), ("of the plain read", now), ("1", 1), ("far ahead", 10**6))})
    time.sleep(1)
    reg(Port=2)
    time.sleep(2)
    lab.subscribe(lead, {f"later, index {w}": subscription(1, "web", (INDEX, i)) for w, i in (("of the last event", int(lab.get("c1", "/v1/health/service/web").head["X-Consul-Index"])), ("before the last event", stream))})
    time.sleep(2)

    lab.say("=== streams at each server, and a client that waits at c1")
    for n in S:
        lab.subscribe(n, {f"own at {n}": subscription(1, "web")})
    threading.Thread(target=blocked, daemon=True).start()
    time.sleep(3)

    def phase(what, wait=15):
        lab.say(f"=== {what}")
        return time.time(), wait

    def after(p):
        time.sleep(p[1])
        lab.grpc("c1", p[0])
        lab.logs("c1", r"subscri|stream|view|manager", p[0])
    begin = time.time()
    p = phase(f"a new leader; {leader()} leads")
    lab.do(leader(), "/v1/operator/raft/transfer-leader", method="POST")
    time.sleep(3)
    lab.say(f"   now {leader()} leads")
    reg(Port=3)
    after(p)

    snap = lab.get(leader(), "/v1/snapshot").raw
    reg(Port=4)
    reg("other", 3, Port=4)
    time.sleep(2)
    p = phase("a restore of a snapshot with port 3; the catalog has port 4")
    lab.get(leader(), "/v1/snapshot", method="PUT", body=snap)
    time.sleep(3)
    ask("plain", "health/service/web")
    ask("stream", "health/service/web?index=1&wait=1s")
    time.sleep(3)
    reg(Port=5)
    after(p)

    p = phase("nothing for a while", 5)
    use = [m["to"] for m in lab.events if m["kind"] == "grpc" and m["from"] == "c1"][-1]
    after(p)
    p = phase(f"the server of c1's stream, {use}, is killed; {leader()} leads", 25)
    lab.signal(use, "KILL")
    alive.discard(use)
    time.sleep(12)
    reg(Port=6)
    after(p)
    lab.start(use)
    alive.add(use)
    time.sleep(15)
    use = [m["to"] for m in lab.events if m["kind"] == "grpc" and m["from"] == "c1"][-1]
    p = phase(f"the server of c1's stream, {use}, leaves; {leader()} leads", 25)
    alive.discard(use)
    lab.signal(use, "TERM")
    time.sleep(2)
    reg(Port=7)
    after(p)
