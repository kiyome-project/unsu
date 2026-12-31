#!/usr/bin/env python3
"""D1: dns_config.use_cache and cache_max_age (docs/protocol/cache.md 6). d1dns.py RUN, 6 minutes"""
import sys, time
from common import Lab, calls, config, load, parallel, podman, service

AGENTS = {"plain": {}, "cache": {"use_cache": True}, "max-age": {"use_cache": True, "cache_max_age": "4s"}, "no-stale": {"use_cache": True, "allow_stale": False}, "age-alone": {"cache_max_age": "4s"}, "max-stale": {"use_cache": True, "max_stale": "5s"}}
NAMES = [("web.service.consul", 1), ("web.service.consul", 33), ("t.web.service.consul", 1), ("none.service.consul", 1), ("web.connect.consul", 1), ("far.node.consul", 1), ("none.node.consul", 1), ("q.query.consul", 1), ("none.query.consul", 1), ("7.2.0.192.in-addr.arpa", 12)]

with Lab("d1dns", 174, sys.argv[1], grpc=True) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    for i, (n, c) in enumerate(AGENTS.items()):
        lab.agent(n, 21 + i, join=[11], files=config(dns_config=c, node_name=n))
    lab.ready("s1"), [lab.ready(n) for n in AGENTS]

    def register(last):
        lab.do("s1", "/v1/catalog/register", {"Node": "far", "Address": f"192.0.2.{last}", "Service": {"Service": "web", "Port": 80 + last, "Tags": ["t"]}})
    register(7)
    lab.do("s1", "/v1/query", {"Name": "q", "Service": {"Service": "web"}}, method="POST")
    time.sleep(2)

    def ask(n, name, typ):
        at = time.time()
        r = lab.dns(n, name, typ)
        took = time.time() - at
        time.sleep(0.1)
        lab.say(f"{n}: {name} {typ} -> {r}" + (f" ({took:.1f} s)" if took > 1 else "") + f"; sent {calls(lab, n, at)}", at)

    def round_(text):
        lab.say(f"=== {text}")
        parallel(*[lambda n=n: [ask(n, *q) for q in NAMES] for n in AGENTS])
    round_("first questions"), round_("again")
    time.sleep(5)
    round_("5 s later")
    lab.say("=== the address changes: when each agent says so")
    register(8)
    since = time.time()

    def until(n, name, typ):
        while time.time() - since < 25:
            r = lab.dns(n, name, typ)
            if "192.0.2.8" in r:
                return lab.say(f"   {n}: {name} has the new address after {time.time() - since:.1f} s")
        lab.say(f"   {n}: {name} has the old address after 25 s: {r}")
    parallel(*[lambda n=n, q=q: until(n, *q) for n in AGENTS for q in (NAMES[0], NAMES[5], NAMES[7])])
    round_("after the change")
    lab.signal("s1", "KILL", "the only server")
    end = time.time()
    for t in (1, 8, 30, 90):
        time.sleep(max(0, end + t - time.time()))
        round_(f"{t} s without a server")
    lab.start("s1")
    lab.ready("s1")
    register(9)
    time.sleep(20)
    round_("the server is back for 20 s, and the address is another")
