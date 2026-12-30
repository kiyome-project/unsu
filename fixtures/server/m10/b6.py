#!/usr/bin/env python3
"""B6: Subscribe and the datacenter (docs/protocol/agent.md 11.5). b6.py RUN
A server and a client agent of dc1 and a server of dc2, known over the WAN pool; "other" is a datacenter that nobody knows. Requests of
sub.py with every kind of field 5, then reads with ?dc= at the client agent. Needs `hpack` from PyPI."""
import json, os, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../m9")
from lab import Lab, message  # noqa: E402

with Lab("b6", 114, sys.argv[1], grpc=True) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("d1", 12, "-bootstrap-expect=1", "-datacenter=dc2", f"-retry-join-wan={lab.p}11", server=True)
    lab.agent("c1", 21, join=[11])
    for n in ("s1", "d1", "c1"):
        lab.ready(n)
    while "dc2" not in lab.get("s1", "/v1/catalog/datacenters").text or lab.get("s1", "/v1/catalog/nodes?dc=dc2").code != 200:
        time.sleep(0.5)

    def reg(at, port):
        lab.do(at, "/v1/catalog/register", {"Node": "n1", "Address": "192.0.2.1", "Service": {"Service": "web", "Port": port}})
        time.sleep(1.5)
    reg("s1", 1), reg("d1", 2)
    ask = lambda dc, *more: message((1, 1), *more, *([] if dc is None else [(5, dc)]), (10, message((1, "web"))))
    names = {"absent": None, "empty": "", "dc1": "dc1", "DC1": "DC1", "dc2": "dc2", "DC2": "DC2", "other": "other"}
    lab.subscribe("s1", {n: ask(dc) for n, dc in names.items()} | {f"{n}, index 1": ask(names[n], (4, 1)) for n in ("dc2", "other")})
    time.sleep(3)
    lab.say("=== a change in each datacenter")
    reg("s1", 3), reg("d1", 4)
    time.sleep(1)
    for path in ("", "?index=1&wait=2s", "?cached"):
        for dc in ("dc1", "DC1", "dc2", "DC2", "other"):
            at = time.time()
            a = lab.get("c1", f"/v1/health/service/web{path}{'&' if path else '?'}dc={dc}")
            lab.say(f"c1: GET health/service/web{path} dc={dc} -> {a.code}, {a.head.get('X-Consul-Query-Backend')}, index {a.head.get('X-Consul-Index')}, X-Cache {a.head.get('X-Cache')}, after {a.took:.2f} s: "
                    + (f"ports {[e['Service']['Port'] for e in a.json()]}" if a.code == 200 else a.text.strip()[:300]), at)
            time.sleep(1)
            for m in list(lab.events):
                if m["from"] in ("c1", "s1") and m["at"] >= at and m["kind"] == "call" and m["method"].startswith("Health.Service"):
                    lab.say(f"      {m['from']} -> {m['to']} {m['method']} {json.dumps({k: v for k, v in m['body'].items() if k in ('Datacenter', 'MinQueryIndex')})}", m["at"])
            lab.grpc("c1", at)
    lab.logs("c1", r"rpcclient.health")
    lab.logs("s1", r"subscri")
