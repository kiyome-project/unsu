#!/usr/bin/env python3
"""B2: when a client agent subscribes, to what, and when it ends that (docs/protocol/agent.md 11.2). b2.py RUN
c1 has the defaults, c2 `dns_config.use_cache`. Needs `hpack` from PyPI for the tap."""
import json, sys, time
from lab import Lab

I = "index=1&wait=1s"
HTTP = ["health/service/web", f"health/service/web?{I}", f"health/service/web?{I}", "health/service/web?cached", f"health/service/web?passing&{I}", f"health/service/web?tag=t&{I}", f"health/service/web?filter=Service.Port==80&{I}",
        f"health/service/web?near=_agent&{I}", f"health/service/web?node-meta=k:v&{I}", f"health/service/web?stale&{I}", f"health/service/web?consistent&{I}", f"health/service/web?dc=dc1&{I}", f"health/service/WEB?{I}",
        f"health/service/none?{I}", f"health/connect/web?{I}", "health/connect/web?cached", f"health/ingress/web?{I}", "health/ingress/web?cached", f"catalog/service/web?{I}", "catalog/service/web?cached",
        f"catalog/connect/web?{I}", "catalog/connect/web?cached", f"catalog/services?{I}", "catalog/services?cached", f"catalog/nodes?{I}", f"catalog/node/n1?{I}", f"health/checks/web?{I}", "health/checks/web?cached",
        f"health/state/any?{I}", f"health/node/n1?{I}", "query/q/execute?cached", f"internal/ui/services?{I}", f"internal/ui/nodes?{I}", f"agent/connect/ca/roots?{I}", "agent/connect/ca/leaf/web", "discovery-chain/web?cached",
        f"config/service-defaults/web?{I}", "catalog/gateway-services/tg?cached", f"kv/x?{I}", f"coordinate/nodes?{I}"]

with Lab("b2", 108, sys.argv[1], grpc=True) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.agent("c2", 22, join=[11], files={"own.json": json.dumps({"dns_config": {"use_cache": True}})})
    lab.ready("c1"), lab.ready("c2")
    lab.do("s1", "/v1/catalog/register", {"Node": "n1", "Address": "192.0.2.7", "NodeMeta": {"k": "v"}, "Service": {"Service": "web", "Port": 80, "Tags": ["t"]}, "Check": {"CheckID": "c", "Name": "c", "ServiceID": "web", "Status": "passing"}})
    lab.do("s1", "/v1/query", {"Name": "q", "Service": {"Service": "web"}}, method="POST")
    lab.do("s1", "/v1/connect/ca/configuration", method="GET")

    def calls(n, at):
        time.sleep(0.3)
        for m in list(lab.events):
            if m["from"] == n and m["at"] >= at and m["kind"] == "call" and m["method"] not in ("Coordinate.Update", "Operator.FeatureGateGet"):
                lab.say("      " + m["method"] + (" index 0" if not m["body"].get("MinQueryIndex") else f" index {m['body']['MinQueryIndex']}"), m["at"])
        lab.grpc(n, at, messages=False)

    def ask(n, path, **kw):
        at = time.time()
        a = lab.get(n, "/v1/" + path, **kw)
        lab.say(f"{n}: GET /v1/{path} -> {a.code}, {a.head.get('X-Consul-Query-Backend')}, index {a.head.get('X-Consul-Index')}, X-Cache {a.head.get('X-Cache')}, {a.took:.2f} s, {len(a.raw)} bytes", at)
        calls(n, at)
    for path in HTTP:
        ask("c1", path)
    lab.say("=== with a token")
    ask("c1", f"health/service/web?{I}", headers={"X-Consul-Token": "not-a-secret"})
    for n in ("c1", "c2"):
        lab.say(f"=== DNS at {n}")
        for name, typ in (("web.service.consul", 1), ("web.service.consul", 33), ("t.web.service.consul", 1), ("web.connect.consul", 1), ("q.query.consul", 1), ("n1.node.consul", 1), ("nope.service.consul", 1)):
            at = time.time()
            r = lab.dns(n, name, typ)
            lab.say(f"{n}: DNS {name} {typ} -> {r}", at)
            calls(n, at)
    lab.say("=== the last request was now; one key is asked again every minute at c1 for 5 min, then 25 min of silence")
    at = time.time()
    for _ in range(5):
        time.sleep(60)
        lab.get("c1", f"/v1/health/service/web?{I}")
    lab.say("   that was the last one")
    time.sleep(1500)
    for n in ("c1", "c2"):
        lab.grpc(n, at, messages=False)
        lab.logs(n, r"subscri|view|stream", at)
    ask("c1", f"health/service/web?{I}")
