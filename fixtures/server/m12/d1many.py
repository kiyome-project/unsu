#!/usr/bin/env python3
"""D1: of 100 entries, how many still follow after each change (docs/protocol/cache.md 4). d1many.py RUN, 2 minutes"""
import re, sys, time
from common import Lab, load

N = 100
KINDS = {"catalog/service, read each time": "/v1/catalog/service/s%d?cached", "catalog/service, not read between": "/v1/catalog/service/s%d?cached&tag=t", "health/service with near=, read each time": "/v1/health/service/s%d?cached&near=_agent"}

with Lab("d1many", 179, sys.argv[1]) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("s1"), lab.ready("c1")

    def change(p):  # in transactions, so that all change within some ms
        for i in range(0, N, 50):
            a = lab.get("s1", "/v1/txn", method="PUT", body=[{"Service": {"Verb": "set", "Node": "n", "Service": {"ID": f"s{j}", "Service": f"s{j}", "Port": p, "Tags": ["t"]}}} for j in range(i, i + 50)])
            assert a.code == 200, a

    def fresh(kind, p):
        qs = [lab.send("c1", KINDS[kind] % i) for i in range(N)]
        return sum(f'Port":{p}' in q.get().text.replace(" ", "") for q in qs)
    lab.do("s1", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1"})
    change(1000)
    time.sleep(1)
    lab.say("first reads: " + ", ".join(f"{k}: {fresh(k, 1000)}" for k in KINDS))
    for p in range(1001, 1009):
        time.sleep(3)
        change(p)
        time.sleep(1)
        lab.say(f"port {p}, 1 s later, of {N}: " + ", ".join(f"{k}: {fresh(k, p)}" for k in KINDS if "not read" not in k))
    lab.say(f"at the end: {[*KINDS][1]}: {fresh([*KINDS][1], 1008)}")
    by = {}
    for m in lab.events:
        if m["kind"] == "call" and m["from"] == "c1" and m["method"] == "Catalog.ServiceNodes":
            k = m["body"]["ServiceName"], bool(m["body"].get("TagFilter"))
            by[k] = by.get(k, 0) + 1
    for tag in (False, True):
        ns = [v for k, v in by.items() if k[1] == tag]
        lab.say(f"calls for an entry of {'the second' if tag else 'the first'} kind (2 is: never again after the first change): " + ", ".join(f"{n}: {ns.count(n)} entries" for n in sorted(set(ns))))
