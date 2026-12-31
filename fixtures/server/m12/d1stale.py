#!/usr/bin/env python3
"""D1: max-age, stale-if-error and must-revalidate without a server (docs/protocol/cache.md 5). d1stale.py RUN, 2 minutes"""
import sys, time
from common import Lab, line, load, read

CC = [", ".join(x for x in (f"max-age={m}" if m is not None else "", f"stale-if-error={s}" if s is not None else "", r) if x) for m in (None, 0, 1, 60) for s in (None, 0, 1, 20, 600) for r in ("", "must-revalidate")]

with Lab("d1stale", 181, sys.argv[1]) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("s1"), lab.ready("c1")
    lab.do("s1", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "web", "Port": 80}})
    for i in range(len(CC)):
        lab.get("s1", "/v1/query", method="POST", body={"Name": f"q{i}", "Service": {"Service": "web"}})
    time.sleep(1)
    start = time.time()
    for i in range(len(CC)):
        lab.get("c1", f"/v1/query/q{i}/execute?cached")
    lab.get("c1", "/v1/catalog/datacenters?cached")
    lab.signal("s1", "KILL")
    for t in (12, 40):
        time.sleep(max(0, start + t - time.time()))
        for path, name in (("query/q%d/execute?cached", "a query of its own"), ("catalog/service/web?cached", "never read before"), ("query/q0/execute", "without ?cached")):
            lab.say(f"=== {t} s after the read, {name}")
            got = {}
            for i, cc in enumerate(CC):
                a = lab.get("c1", "/v1/" + (path % i if "%" in path else path), headers={"Cache-Control": cc} if cc else {})
                got.setdefault(line(a).split(";")[0].split(", index")[0] + "; " + (a.text.strip()[:60] if a.code != 200 else "the old answer"), []).append(cc or "nothing")
            for k, v in got.items():
                lab.say(f"   {k}: {' | '.join(v)}")
    for cc in ("max-age=0", "max-age=1, stale-if-error=600", "must-revalidate", ""):
        read(lab, "c1", "catalog/datacenters?cached", cc or None)
