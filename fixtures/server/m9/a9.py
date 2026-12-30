#!/usr/bin/env python3
"""A9: which RPC calls a client agent makes for a DNS question or an HTTP request (docs/protocol/agent.md 10). a9.py RUN"""
import json, sys, time
from lab import Lab

A, SRV, PTR = 1, 33, 12
DNS = [("node.node.consul", A), ("web.service.consul", A), ("web.service.consul", SRV), ("t.web.service.consul", A), ("consul.service.consul", A), ("nope.service.consul", A), ("nope.node.consul", A),
       ("q.query.consul", A), ("web.connect.consul", A), ("web.virtual.consul", A), ("7.2.0.192.in-addr.arpa", PTR), ("8.2.0.192.in-addr.arpa", PTR), ("99.2.0.192.in-addr.arpa", PTR),
       ("1." + "0." * 23 + "8.b.d.0.1.0.0.2.ip6.arpa", PTR), ("consul", 2), ("consul", 6), ("example.com", A)]
HTTP = ["status/leader", "status/leader?dc=dc1", "status/peers", "agent/self", "agent/members", "agent/metrics", "agent/services", "agent/service/web", "agent/health/service/name/web", "catalog/datacenters",
        "catalog/nodes", "catalog/services", "catalog/service/web", "catalog/node/node", "health/service/web", "health/service/web?passing", "health/service/web?stale", "health/service/web?cached", "health/node/node",
        "health/state/any", "catalog/services?cached", "coordinate/nodes", "event/list", "query", "query/q/execute", "query/q/execute?cached", "query/q/explain", "operator/raft/configuration",
        "operator/autopilot/health", "session/list", "kv/x", "internal/ui/services"]

with Lab("a9", 106, sys.argv[1]) as lab:
    def calls(at):
        time.sleep(0.4)
        for m in list(lab.events):
            if m["from"] == "c1" and m["at"] >= at and m["kind"] == "call" and m["method"] not in ("Coordinate.Update", "Operator.FeatureGateGet"):
                lab.say("   " + m["method"] + " " + json.dumps({k: v for k, v in m["body"].items() if v not in (None, "", 0, False, [], {})}, sort_keys=True), m["at"])
            if m["from"] == "c1" and m["at"] >= at and m["kind"] == "conn":
                lab.say(f"   a new connection, first byte {m['first']:#04x}", m["at"])

    def ask():
        for name, typ in DNS:
            at = time.time()
            r = lab.dns("c1", name, typ)
            lab.say(f"DNS {name} {dict([(1, 'A'), (33, 'SRV'), (12, 'PTR'), (2, 'NS'), (6, 'SOA')])[typ]} -> {r}", at)
            calls(at)
        for path in HTTP:
            at = time.time()
            a = lab.get("c1", "/v1/" + path)
            lab.say(f"GET /v1/{path} -> {a.code} {a.text.strip()[:140]!r} after {a.took:.2f} s", at)
            calls(at)

    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("c1")
    lab.do("s1", "/v1/catalog/register", {"Node": "node", "Address": "192.0.2.7", "Service": {"Service": "web", "Address": "192.0.2.8", "Port": 80, "Tags": ["t"]}})
    lab.do("c1", "/v1/query", {"Name": "q", "Service": {"Service": "web"}}, method="POST")
    time.sleep(3)
    ask()
    lab.signal("s1", "KILL")
    time.sleep(12)
    lab.say("\n=== without a server")
    ask()
