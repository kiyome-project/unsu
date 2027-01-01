#!/usr/bin/env python3
"""What a client agent sends for a transaction that only reads, and what the servers answer (docs/protocol/rpc.md 9.22). txnread.py RUN"""
import json, sys, time
from lab import Lab

GET = {"KV": {"Verb": "get", "Key": "t/a"}}
NONE = {"KV": {"Verb": "get", "Key": "t/none"}}
CASES = {"get": [GET], "get-tree": [{"KV": {"Verb": "get-tree", "Key": "t/"}}], "a key that is not there": [GET, NONE], "empty": [], "unknown verb": [{"KV": {"Verb": "frobnicate", "Key": "t/a"}}],
         "get, unknown verb, not there": [GET, {"KV": {"Verb": "frobnicate", "Key": "t/a"}}, NONE],
         "check-index": [{"KV": {"Verb": "check-index", "Key": "t/a", "Index": 1}}], "check-session": [{"KV": {"Verb": "check-session", "Key": "t/a", "Session": "s"}}],
         "check-not-exists": [{"KV": {"Verb": "check-not-exists", "Key": "t/a"}}], "check-not-exists of none": [{"KV": {"Verb": "check-not-exists", "Key": "t/none"}}], "get-or-empty": [{"KV": {"Verb": "get-or-empty", "Key": "t/none"}}],
         "node get": [{"Node": {"Verb": "get", "Node": {"Node": "n1"}}}], "node get of none": [{"Node": {"Verb": "get", "Node": {"Node": "nope"}}}],
         "service get": [{"Service": {"Verb": "get", "Node": "n1", "Service": {"ID": "web"}}}], "check get": [{"Check": {"Verb": "get", "Check": {"Node": "n1", "CheckID": "c"}}}],
         "get and set": [GET, {"KV": {"Verb": "set", "Key": "t/b", "Value": "Yg=="}}]}

with Lab("txr", 116, sys.argv[1]) as lab:
    for i in range(3):
        lab.agent(f"s{i + 1}", 11 + i, "-bootstrap-expect=3", server=True, join=[11, 12, 13])
    lab.agent("c1", 21, join=[11, 12, 13])
    lab.ready("c1")
    lab.do("c1", "/v1/kv/t/a", "1")
    lab.do("c1", "/v1/catalog/register", {"Node": "n1", "Address": "192.0.2.1", "Service": {"Service": "web", "Port": 80}, "Check": {"CheckID": "c", "Name": "c", "ServiceID": "web", "Status": "passing"}})

    def ask(what, ops, query="", at="c1", **kw):
        t = time.time()
        a = lab.get(at, "/v1/txn" + query, method="PUT", body=ops, **kw)
        lab.say(f"{at}: {what}{query} -> {a.code} {a.head.get('X-Consul-Index')} {a.head.get('X-Consul-Knownleader')} {a.head.get('X-Consul-Lastcontact')} {a.text.strip()}", t)
        time.sleep(0.3)
        for m in list(lab.events):
            if m["kind"] == "reply" and m["sent"] >= t and m["method"].startswith("Txn"):
                lab.say(f"   RPC {m['from']} -> {m['to']} {m['method']} {json.dumps(m['body'], sort_keys=True, default=str)}", m["sent"])
                lab.say(f"   answer {m['error']!r} {json.dumps(m['reply'], sort_keys=True, default=str)}", m["at"])
    for what, ops in CASES.items():
        ask(what, ops)
    for q in ("?stale", "?consistent", "?dc=dc1", "?dc=other", "?index=1&wait=1s", "?cached"):
        ask("get", [GET], q)
    ask("get with a token", [GET], headers={"X-Consul-Token": "not-a-secret"})
    for q in ("", "?stale"):
        for s in ("s1", "s2", "s3"):
            ask("get at a server", [GET], q, at=s)
    lab.say("=== no leader: two servers are frozen")
    lab.signal("s2", "STOP"), lab.signal("s3", "STOP")
    time.sleep(20)
    for q in ("", "?stale"):
        ask("get", [GET], q, at="s1", timeout=30)
        ask("get", [GET], q, timeout=30)
