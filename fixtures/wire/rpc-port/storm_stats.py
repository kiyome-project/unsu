#!/usr/bin/env python3
"""For decode_tap.py -v output of a client agent's connection: per burst of blocking requests with MaxQueryTime 8 s,
how many requests, distinct streams and new streams (SYN). usage: decode_tap.py -v LOG | storm_stats.py"""
import re
import sys

ev = []
for line in sys.stdin:
    m = re.match(r"\s+([\d.]+) (c2s|s2c) stream (\d+) (.*)", line)
    if m:
        ev.append((float(m[1]), m[2], int(m[3]), m[4]))
reqs = [(t, sid) for t, d, sid, k in ev if d == "c2s" and k.startswith("body MaxQueryTime=8000000000")]
groups = []
for t, sid in reqs:
    if groups and t - groups[-1][-1][0] < 4:
        groups[-1].append((t, sid))
    else:
        groups.append([(t, sid)])
seen = set()
for g in groups:
    sids = {s for _, s in g}
    t0, t1 = g[0][0], g[-1][0]
    syn = {sid for t, d, sid, k in ev if d == "c2s" and k.startswith("window flags=1") and t0 - 0.5 <= t <= t1 + 0.5}
    print(f"burst at {t0:.1f} s: {len(g)} blocking requests (all sent within {t1 - t0:.3f} s) on {len(sids)} distinct streams; "
          f"{len(syn)} new streams, {len(sids - syn)} reused idle streams")
print("session total: streams opened", len({sid for t, d, sid, k in ev if d == 'c2s' and k.startswith('window flags=1')}),
      "requests", sum(1 for e in ev if e[1] == 'c2s' and e[3].startswith('msg')), end="; ")
print("pings from the client agent:", sum(1 for e in ev if e[1] == "c2s" and e[3].startswith("ping flags=1")), end="; ")
print("streams the client agent closed with FIN:", sum(1 for e in ev if e[1] == "c2s" and e[3].startswith("window flags=4")),
      "with RST:", sum(1 for e in ev if e[1] == "c2s" and "flags=8" in e[3]))
