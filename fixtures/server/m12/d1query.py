#!/usr/bin/env python3
"""D1: a prepared query over DNS with use_cache, asked all the time (docs/protocol/cache.md 6). d1query.py RUN, 50 minutes
age4 and age2 have cache_max_age, cache has none. The first two minutes a question every 0.5 s, then one every 10 s at `cache` only."""
import sys, time
from common import Lab, config, load, parallel

with Lab("d1query", 180, sys.argv[1]) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    for i, (n, c) in enumerate({"age4": {"cache_max_age": "4s"}, "age2": {"cache_max_age": "2s"}, "cache": {}}.items()):
        lab.agent(n, 21 + i, join=[11], files=config(dns_config={"use_cache": True} | c))
    [lab.ready(n) for n in ("s1", "age4", "age2", "cache")]

    def register(last):
        return lab.do("s1", "/v1/catalog/register", {"Node": "far", "Address": f"192.0.2.{last}", "Service": {"Service": "web", "Port": 80}}, quiet=True)
    register(1)
    lab.do("s1", "/v1/query", {"Name": "q", "Service": {"Service": "web"}}, method="POST")
    time.sleep(1)
    start, last = time.time(), {}

    def ask(n):
        at, r = time.time(), lab.dns(n, "q.query.consul", 1)
        if r != last.get(n):
            lab.say(f"   {n}: {r}", at)
        last[n] = r

    def many(n):
        while time.time() - start < 40:
            ask(n)
            time.sleep(0.3)

    def writer():
        for i in range(2, 42):
            register(i)
            time.sleep(1)
    parallel(writer, *[lambda n=n: many(n) for n in ("age4", "age2", "cache")])
    lab.say("=== only `cache` is asked now, every 10 s; the address does not change any more")
    while time.time() - start < 2900:
        ask("cache")
        time.sleep(10)
    lab.say(f"   the last answer: {last['cache']}")
    for n in ("age4", "age2", "cache"):
        t = [m["at"] - start for m in list(lab.events) if m["kind"] == "call" and m["from"] == n and m["method"] == "PreparedQuery.Execute"]
        lab.say(f"   {n} asked the server after s: " + " ".join(f"{x:.1f}" for x in t))
