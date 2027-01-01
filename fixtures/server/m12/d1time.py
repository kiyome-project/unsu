#!/usr/bin/env python3
"""D1: X-Cache and Age over time, Cache-Control, what makes an entry, how soon a change is there (docs/protocol/cache.md 2 to 4). d1time.py RUN, 6 minutes"""
import sys, time
from common import Lab, calls, line, load, metrics, parallel, read, service

MAIN = ["catalog/datacenters", "catalog/services", "catalog/service/web", "health/service/web", "health/connect/web", "query/q/execute"]
OTHER = ["catalog/connect/web", "catalog/gateway-services/tg", "catalog/nodes", "health/ingress/web", "health/checks/web", "discovery-chain/web", "agent/connect/ca/roots", "agent/connect/ca/leaf/web", "config/service-defaults/web", "connect/intentions/match?by=destination&name=web",
         "internal/ui/services", "connect/ca/roots", "event/list", "kv/x"]
CC = [None, "max-age=0", "max-age=1", "max-age=60", "max-age=-1", "max-age", "Max-Age=1", "max-age=1, max-age=60", "max-age=60, max-age=1", "max-age=1,max-age=60", "must-revalidate", "max-age=60, must-revalidate", "no-cache", "no-store", "only-if-cached", "stale-if-error=60", "max-age=1, stale-if-error=60", "s-maxage=1"]
KEYS = ["", "stale", "consistent", "dc=dc1", "tag=t", "filter=Service.Port==80", "near=_agent", "node-meta=a:b", "passing", "limit=1", "ns=default", "wait=5s", "index=0", "pretty", "nonsense=1", "stale&max_stale=1s"]
join = lambda path, *q: path + ("&" if "?" in path else "?") + "&".join(x for x in q if x)

with Lab("d1time", 171, sys.argv[1], grpc=True) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("s1"), lab.ready("c1")
    for s in ("web", "keys", "par"):
        service(lab, "s1", s, 80, Tags=["t"])
        lab.get("s1", "/v1/query", method="POST", body={"Name": {"web": "q"}.get(s, "q-" + s), "Service": {"Service": s}})
    time.sleep(3)
    for n in ("c1", "s1"):
        lab.say(f"=== three reads at {n}, at 0, 1 and 4 s")
        for wait in (0, 1, 3):
            time.sleep(wait)
            for p in MAIN:
                read(lab, n, join(p, "cached"))
    lab.say("=== other routes, twice")
    for p in OTHER:
        read(lab, "c1", join(p, "cached")), read(lab, "c1", join(p, "cached"))
    lab.say("=== Cache-Control, each on an entry of 3 s, and a plain ?cached after it")
    for cc in CC:
        for p in MAIN:
            read(lab, "c1", join(p, "cached"), "max-age=0", wait=0, sent=False) if p in (MAIN[0], MAIN[-1]) else None
        time.sleep(3)
        lab.say(f"--- {cc}")
        for p in MAIN:
            read(lab, "c1", join(p, "cached"), cc), read(lab, "c1", join(p, "cached"), wait=0, sent=False)
    lab.say("=== Cache-Control without ?cached")
    for p in MAIN:
        read(lab, "c1", p, "max-age=60")
    lab.say("=== what is an entry of its own: each twice")
    for p in ("catalog/services", "catalog/service/keys", "health/service/keys", "query/q-keys/execute"):
        for k in KEYS:
            for _ in "12":
                read(lab, "c1", join(p, "cached", k))
        for _ in "12":
            read(lab, "c1", join(p, "cached"), headers={"X-Consul-Token": "unsu-test-key"})
        read(lab, "c1", p.replace("keys", "KEYS") + "?cached")
    lab.say("=== a change at the server: when ?cached at c1 has it")
    for i in range(5):
        for p in ("catalog/service/web", "health/service/web"):
            port = 1000 + 10 * i + (p[0] == "h")
            t = service(lab, "s1", "web", port, Tags=["t"])
            while time.time() - t < 3 and f'Port":{port}' not in (a := lab.get("c1", f"/v1/{p}?cached")).text.replace(" ", ""):
                pass
            lab.say(f"   {p}: port {port} " + (f"seen {(a.at + a.took - t) * 1000:.0f} ms after the registration's answer" if f'Port":{port}' in a.text.replace(" ", "") else "not seen in 3 s") + f": {line(a)}")
            time.sleep(1.5)
    for p in ("query/q/execute", "query/q/execute"):
        read(lab, "c1", p + "?cached")
    read(lab, "c1", "query/q/execute?cached", "max-age=1")
    lab.say("=== ?cached with an index")
    for p in MAIN:
        time.sleep(0.5)  # until the agent has the last registration, so that the index is that of now
        i = int(lab.get("c1", f"/v1/{p}?cached").head.get("X-Consul-Index", 1))
        for q, cc in ((f"index={i}&wait=2s", None), (f"index={i}&wait=2s", "max-age=0"), (f"index={i}&wait=2s", "must-revalidate"), ("index=1&wait=2s", None), ("index=1000000&wait=2s", None)):
            read(lab, "c1", join(p, "cached", q), cc)
        parallel(lambda: read(lab, "c1", join(p, "cached", f"index={i}&wait=10s")), lambda: (time.sleep(1), service(lab, "s1", "web", 2000 + i, Tags=["t"])))
    lab.say("=== ten first reads at once")
    for p in ("catalog/service/par", "health/service/par", "query/q-par/execute", "catalog/datacenters?x"):
        at = time.time()
        qs = [lab.send("c1", "/v1/" + join(p, "cached"), headers={"Cache-Control": "max-age=0"} if "data" in p else None) for _ in range(10)]
        heads = [q.get().head for q in qs]
        time.sleep(0.2)
        lab.say(f"{p}: {sorted(str(h.get('X-Cache')) + ' ' + str(h.get('Age')) for h in heads)}; sent {calls(lab, 'c1', at)}", at)
    lab.say("=== errors")
    for p in ("query/nope/execute", "catalog/service/web?dc=nope", "catalog/service/web?filter=Nope==1", "catalog/service/none"):
        read(lab, "c1", join(p, "cached")), read(lab, "c1", join(p, "cached")), time.sleep(2), read(lab, "c1", join(p, "cached"))
    lab.get("s1", "/v1/query", method="POST", body={"Name": "nope", "Service": {"Service": "web"}})
    read(lab, "c1", "query/nope/execute?cached")
    time.sleep(11)
    m = metrics(lab, "c1")
    for kind in ("Gauges", "Counters", "Samples"):
        for x in m[kind]:
            if "cache" in x["Name"]:
                lab.say(f"   metric {x['Name'].replace('c1.', '')} {x['Labels']} {x.get('Value', x.get('Sum'))}")
