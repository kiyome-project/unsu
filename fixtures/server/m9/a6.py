#!/usr/bin/env python3
"""A6: a client agent without a server (docs/protocol/agent.md 7). a6.py RUN
c1 has never seen a server; c2 and c3 lose the only one, by a kill and for good. Then a server comes (back)."""
import json, sys, time
from lab import Lab

READS = ["/v1/status/leader", "/v1/status/peers", "/v1/agent/self", "/v1/agent/members", "/v1/agent/services", "/v1/agent/checks", "/v1/agent/service/own", "/v1/agent/health/service/name/own", "/v1/agent/version",
         "/v1/agent/host", "/v1/agent/metrics", "/v1/agent/connect/ca/roots",
         "/v1/kv/a", "/v1/kv/a?stale", "/v1/kv/a?consistent", "/v1/kv/a?index=5&wait=5s", "/v1/kv/?keys", "/v1/catalog/datacenters", "/v1/catalog/nodes", "/v1/catalog/services", "/v1/catalog/services?cached", "/v1/catalog/service/own",
         "/v1/catalog/node/s1", "/v1/health/service/own", "/v1/health/service/own?stale", "/v1/health/service/own?cached", "/v1/health/service/own?index=5&wait=5s", "/v1/health/node/s1", "/v1/health/state/any",
         "/v1/session/list", "/v1/query", "/v1/query/x/execute", "/v1/coordinate/nodes", "/v1/coordinate/datacenters", "/v1/event/list", "/v1/operator/raft/configuration", "/v1/operator/raft/configuration?stale",
         "/v1/operator/autopilot/health", "/v1/operator/autopilot/configuration", "/v1/operator/keyring", "/v1/snapshot", "/v1/snapshot?stale", "/v1/internal/ui/nodes", "/v1/kv/a?dc=other", "/ui/"]
WRITES = [("/v1/kv/a", "PUT", "1"), ("/v1/kv/a", "DELETE", None), ("/v1/session/create", "PUT", {}), ("/v1/txn", "PUT", [{"KV": {"Verb": "get", "Key": "a"}}]), ("/v1/catalog/register", "PUT", {"Node": "x", "Address": "192.0.2.1"}),
          ("/v1/catalog/deregister", "PUT", {"Node": "x"}), ("/v1/query", "POST", {"Name": "q", "Service": {"Service": "own"}}), ("/v1/event/fire/e", "PUT", ""), ("/v1/operator/raft/transfer-leader", "POST", None),
          ("/v1/coordinate/update", "PUT", {"Node": "x", "Coord": {"Vec": [0] * 8, "Error": 1, "Adjustment": 0, "Height": 0}}), ("/v1/snapshot", "PUT", "x")]


def ask_all(lab, n, title):
    """All at once, twice."""
    lab.say(f"=== {title}: what {n} answers")
    qs = [[(m, p, lab.send(n, p, method=m, body=b, timeout=90)) for p, m, b in [*((p, "GET", None) for p in READS), *WRITES]] for _ in range(2)]
    for (m, p, q), (_, _, r) in zip(*qs):
        a, b = q.get(), r.get()
        text = a.raw[:150] if p in ("/v1/snapshot", "/v1/snapshot?stale", "/ui/") else a.text.strip()[:150]
        head = {k: v for k, v in a.head.items() if k.startswith("X-Consul") and k != "X-Consul-Default-Acl-Policy" or k == "X-Cache"}
        lab.say(f"   {n} {m} {p}: {a.code} after {a.took:.2f} and {b.took:.2f} s: {text}" + (f" {json.dumps(head)}" if head else "") + ("" if a.text == b.text or a.code == 200 else f"   the second time {b}"), a.at)


def own(lab, n):
    lab.do(n, "/v1/agent/service/register", {"Name": "made-without", "Check": {"TTL": "1h"}})
    lab.do(n, "/v1/agent/check/pass/service:made-without?note=fine")
    lab.do(n, "/v1/agent/service/deregister/going")
    lab.do(n, "/v1/agent/check/pass/service:own?note=beat-without")


with Lab("a6", 88, sys.argv[1]) as lab:
    lab.agent("c1", 21, join=[11])
    lab.agent("s1", 12, "-bootstrap-expect=1", server=True)
    for n in ("c2", "c3"):
        lab.agent(n, 20 + int(n[1]), join=[12])
        lab.ready(n)
    for n in ("c1", "c2", "c3"):
        for s in ("own", "going"):
            lab.do(n, "/v1/agent/service/register", {"Name": s, "Check": {"TTL": "1h", "Status": "passing"}})
    lab.do("s1", "/v1/kv/a", "1")
    lab.watch("s1", "c2")
    lab.get("c2", "/v1/health/service/own?cached"), lab.get("c2", "/v1/catalog/services?cached")
    time.sleep(3)
    ask_all(lab, "c1", "never a server")
    own(lab, "c1")
    lab.signal("s1", "KILL")
    ask_all(lab, "c2", "at once after the only server was killed")
    ask_all(lab, "c2", "again, the server is failed in the pool")
    own(lab, "c2")
    lab.say("=== c2 is killed too and starts without a server")
    lab.signal("c2", "KILL")
    lab.start("c2")
    time.sleep(5)
    lab.say(f"   c2 has {lab.get('c2', '/v1/agent/checks')}")
    for w in ("made-late", "made-later"):
        lab.do("c2", "/v1/agent/service/register", {"Name": w})
    back = time.time()
    lab.start("s1")
    for n in ("c2",):
        lab.ready(n)
    for i in range(400):
        d = lab.catalog("s1", "c2")
        if d and "service.made-later.ID" in d and "service.going.ID" not in d:
            break
        time.sleep(0.2)
    lab.say(f"=== all of c2 is in the catalog {time.time() - back:.1f} s after the start of the server: " + ", ".join(sorted(v for k, v in d.items() if k.endswith(".ID"))))
    came = time.time()
    lab.agent("s0", 11, "-bootstrap-expect=1", server=True)
    lab.ready("c1", 1200)
    for i in range(400):
        d = lab.catalog("s0", "c1")
        if d and "service.made-without.ID" in d:
            break
        time.sleep(0.2)
    lab.say(f"=== all of c1 is in the catalog of the first server it ever sees {time.time() - came:.1f} s after its start: " + ", ".join(sorted(v for k, v in d.items() if k.endswith(".ID"))))
    for n in ("c1", "c2", "c3"):
        lab.logs(n, r"anti_entropy|Synced|Deregistered|[Jj]oin|dding server|emov")
