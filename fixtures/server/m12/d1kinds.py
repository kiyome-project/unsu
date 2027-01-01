#!/usr/bin/env python3
"""D1: of 40 entries of each route with ?cached, how many have the body of the uncached answer after each change (docs/protocol/cache.md 4). d1kinds.py RUN, 2 minutes"""
import json, sys, time
from common import SERVER, Lab, load

N = 40
KINDS = {"catalog/services": "catalog/services?node-meta=k:%d", "catalog/service": "catalog/service/s%d?", "health/service, near": "health/service/s%d?near=_agent",
         "health/service, a stream": "health/service/s%d?", "discovery-chain": "discovery-chain/s%d?", "intentions/match": "connect/intentions/match?by=destination&name=s%d"}

with Lab("d1kinds", 196, sys.argv[1]) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("s1"), lab.ready("c1")

    def change(p):
        ops = [{"Node": {"Verb": "set", "Node": {"Node": f"n{i}", "Address": "192.0.2.1", "Meta": {"k": str(i), "g": "a", "h": "a"}}}} for i in range(N)]
        ops += [{"Service": {"Verb": "set", "Node": f"n{i}", "Service": {"ID": f"s{i}", "Service": f"s{i}", "Port": p, "Tags": [f"t{p}"], "Connect": {"Native": True}}}} for i in range(N)]
        for i in range(0, 2 * N, N):
            a = lab.get("s1", "/v1/txn", method="PUT", body=ops[i:i + N])
            assert a.code == 200, a
        for body in [{"Kind": "service-resolver", "Name": f"s{i}", "ConnectTimeout": f"{p - 990}s"} for i in range(N)] + [{"Kind": "service-intentions", "Name": "*", "Sources": [{"Name": f"x{p}", "Action": "deny"}]}]:
            a = lab.get("s1", "/v1/config", method="PUT", body=body)
            if SERVER == "unsu" and a.code == 404:  # not before phase 4
                break
            assert a.code == 200, a

    def bodies(path):
        # Without regard to the order of the keys, which at unsu is the one in which Consul's servers sent a map: any.
        return [json.loads(a.text) if a.code == 200 else a.text for a in [q.get() for q in [lab.send("c1", "/v1/" + path % i) for i in range(N)]]]
    change(1000)
    time.sleep(1)
    old = {k: bodies(p) for k, p in KINDS.items()}
    [bodies(p + "&cached") for p in KINDS.values()]
    for p in range(1001, 1007):
        time.sleep(2)
        change(p)
        time.sleep(1)
        new = {k: bodies(path) for k, path in KINDS.items()}
        lab.say(f"change {p - 1000}, 1 s later, of {N}: " + ", ".join(f"{k} {sum(a == b for a, b in zip(bodies(path + '&cached'), new[k]))}" + ("" if all(a != b for a, b in zip(old[k], new[k])) else " (NOT ALL CHANGED)") for k, path in KINDS.items()))
        old = new
    lab.say("=== entries of catalog/services, each read once before one change")
    at = time.time()
    for key, text, job in (("g", "another tag for every service", lambda: change(1007)), ("h", "a new service", lambda: lab.do("s1", "/v1/catalog/register", {"Node": "n0", "Address": "192.0.2.1", "SkipNodeUpdate": True, "Service": {"Service": "a-new-one"}}))):
        path = f"/v1/catalog/services?node-meta={key}:a"
        lab.get("c1", path + "&cached")
        job()
        time.sleep(5)
        a, b = lab.get("c1", path + "&cached"), lab.get("c1", path)
        lab.say(f"   {text}, 5 s later: cached {a.text[:40]} index {a.head['X-Consul-Index']}, Age {a.head.get('Age')}; not cached {b.text[:40]} index {b.head['X-Consul-Index']}")
    for m in list(lab.events):
        if m["kind"] in ("call", "reply") and m["from"] == "c1" and m["at"] > at and m["method"] == "Catalog.ListServices" and m["body"].get("NodeMetaFilters") in ({"g": "a"}, {"h": "a"}):
            r = m.get("reply") or {}
            lab.say(f"   {m['kind']} {m['body']['NodeMetaFilters']} index {m['body'].get('MinQueryIndex')}, AllowNotModifiedResponse {m['body'].get('AllowNotModifiedResponse')}" + (f": index {r.get('Index')}, NotModified {r.get('NotModified')}, s0 {r['Services'].get('s0')}, {len(r['Services'])} services" if r else ""), m["at"])
