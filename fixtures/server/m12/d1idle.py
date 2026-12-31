#!/usr/bin/env python3
"""D1: how long an entry that nobody asks for is kept, and refreshed (docs/protocol/cache.md 4). d1idle.py RUN, 80 minutes"""
import sys, time
from common import Lab, calls, load, read, service

TIMES = [5, 15, 25, 45, 60, 78]  # minutes; each has entries of its own that were read once, at the start

with Lab("d1idle", 175, sys.argv[1], grpc=True) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("s1"), lab.ready("c1")
    KINDS = ["catalog/service/w%d", "health/service/w%d", "query/q%d/execute", "discovery-chain/w%d", "agent/connect/ca/leaf/w%d"]
    for i in TIMES:
        service(lab, "s1", f"w{i}", 80)
        lab.get("s1", "/v1/query", method="POST", body={"Name": f"q{i}", "Service": {"Service": f"w{i}"}})
    time.sleep(3)
    for i in TIMES:
        for p in KINDS:
            read(lab, "c1", p % i + "?cached")
    for p in ("catalog/services", "catalog/datacenters", "agent/connect/ca/roots"):
        read(lab, "c1", p + "?cached")
    start = time.time()
    for i in TIMES:
        time.sleep(start + 60 * i - time.time())
        lab.say(f"=== {i} minutes later")
        for p in KINDS:
            read(lab, "c1", p % i + "?cached")
        m = lab.get("c1", "/v1/agent/metrics").json()
        lab.say("   " + "; ".join(f"{x['Name'].replace('c1.', '')} {x.get('Value', x.get('Count'))}" for k in ("Gauges", "Counters") for x in m[k] if "cache" in x["Name"]))
    for p in ("catalog/services", "catalog/datacenters", "agent/connect/ca/roots"):
        read(lab, "c1", p + "?cached")
    lab.say("=== the calls after the first two minutes")
    by = {}
    for m in lab.events:
        if m["kind"] == "call" and m["from"] == "c1" and m["at"] > start + 120:
            by.setdefault((m["method"], str(m["body"].get("ServiceName") or m["body"].get("Name") or "")), []).append(f"{(m['at'] - start) / 60:.1f}")
    for k, v in sorted(by.items()):
        if k[0] not in ("Coordinate.Update", "Operator.FeatureGateGet"):
            lab.say(f"   {k[0]} {k[1]}: at minute {' '.join(v[:40])}")
