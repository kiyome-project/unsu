#!/usr/bin/env python3
"""D1: when entries are refreshed again after the server was away (docs/protocol/cache.md 5). d1back.py RUN, 25 minutes
For each length of the outage: 20 fresh entries of catalog/service, the server killed and started, then their Age and port for 5 minutes."""
import re, sys, time
from common import Lab, load

N = 20

with Lab("d1back", 193, sys.argv[1]) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("s1"), lab.ready("c1")
    metric = [0, ""]

    def metrics():
        if time.time() - metric[0] > 10:
            m = lab.get("c1", "/v1/agent/metrics").json()
            new = ", ".join(f"{x['Name'].split('.', 1)[1]} {x['Count']}" for x in m["Counters"] if "cache.fetch" in x["Name"] or "cache" in x["Name"] and "fetch" in x["Name"])
            if new != metric[1]:
                lab.say(f"      metrics of 10 s: {new or 'no fetch'}")
            metric[:] = time.time(), new

    def register(gen, port):
        for i in range(N):
            a = lab.get("s1", "/v1/catalog/register", method="PUT", body={"Node": "n", "Address": "192.0.2.1", "Service": {"ID": f"g{gen}-{i}", "Service": f"g{gen}-{i}", "Port": port}})
            assert a.code == 200, a

    def watch(gen, until, old, since):
        """Notes each entry whose port or whose Age (0 or more) changes."""
        while time.time() < until:
            for i in range(N):
                a = lab.get("c1", f"/v1/catalog/service/g{gen}-{i}?cached")
                now = re.search(r'ServicePort":(\d+)', a.text)[1], int(a.head.get("Age", 0)) > 0
                if old.get(i) not in (None, now):
                    lab.say(f"   entry {i}: port {now[0]}, Age {a.head.get('Age')}, {time.time() - since:.1f} s")
                old[i] = now
            metrics()
            time.sleep(0.5)
    for gen, away in enumerate((3, 30, 90, 200)):
        lab.say(f"=== away for {away} s")
        register(gen, 80)
        time.sleep(1)
        old = {}
        watch(gen, time.time() + 2, old, time.time())
        lab.signal("s1", "KILL")
        t = time.time()
        watch(gen, t + away, old, t)
        lab.start("s1")
        while lab.get("s1", "/v1/kv/x", timeout=5).code not in (200, 404):
            time.sleep(0.1)
        register(gen, 81)
        t = time.time()
        lab.say("   the server leads again and all have port 81; seconds from now on")
        watch(gen, t + 300, old, t)
        lab.say(f"   after 300 s: {sum(p == '81' for p, _ in old.values())} of {N} have port 81; {sum(p == '80' and x for p, x in old.values())} have port 80 and an Age, {sum(p == '80' and not x for p, x in old.values())} port 80 and Age 0")
