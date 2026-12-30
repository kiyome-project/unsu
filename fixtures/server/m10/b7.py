#!/usr/bin/env python3
"""B7: several changes of one service in one transaction, so with one index (docs/protocol/agent.md 11.6). b7.py RUN
One server; sub.py subscribes to a service and the service list, then each /v1/txn makes one kind of change."""
import json, os, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../m9")
from lab import Lab, subscription  # noqa: E402

svc = lambda verb, node, sid, **kw: {"Service": {"Verb": verb, "Node": node, "Service": {"ID": sid, "Service": "web"} | kw}}
chk = lambda verb, node, sid, status, cid="c": {"Check": {"Verb": verb, "Check": {"Node": node, "CheckID": cid, "Name": cid, "ServiceID": sid, "Status": status}}}
node = lambda name, addr: {"Node": {"Verb": "set", "Node": {"Node": name, "Address": addr}}}
CASES = {
    "two instances come, on two nodes": [svc("set", "n1", "a", Port=1), svc("set", "n2", "b", Port=1)],
    "two instances come, on one node": [svc("set", "n1", "c", Port=1), svc("set", "n1", "d", Port=1)],
    "both change": [svc("set", "n1", "a", Port=2), svc("set", "n2", "b", Port=2)],
    "both change, in the other order": [svc("set", "n2", "b", Port=3), svc("set", "n1", "a", Port=3)],
    "one instance changes twice": [svc("set", "n1", "a", Port=4), svc("set", "n1", "a", Port=5)],
    "one instance changes and its check comes": [svc("set", "n1", "a", Port=6), chk("set", "n1", "a", "passing")],
    "its check changes twice": [chk("set", "n1", "a", "warning"), chk("set", "n1", "a", "critical")],
    "one changes, one goes": [svc("set", "n1", "a", Port=7), svc("delete", "n2", "b")],
    "one goes and comes again": [svc("delete", "n1", "a"), svc("set", "n1", "a", Port=8)],
    "one comes and goes again": [svc("set", "n2", "e", Port=1), svc("delete", "n2", "e")],
    "the address of a node with three instances and one of these": [node("n1", "192.0.2.11"), svc("set", "n1", "c", Port=9)],
}
with Lab("b7", 115, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    lab.get("s1", "/v1/txn", method="PUT", body=[node("n1", "192.0.2.1"), node("n2", "192.0.2.2")])
    lab.subscribe("s1", {"web": subscription(1, "web"), "list": subscription(7)})
    time.sleep(2)
    for what, ops in CASES.items():
        lab.say(f"=== {what}")
        lab.say(f"   PUT /v1/txn {json.dumps(ops)} -> {lab.get('s1', '/v1/txn', method='PUT', body=ops).code}")
        time.sleep(1)
    lab.subscribe("s1", {"a new one": subscription(1, "web")})
    time.sleep(1)
