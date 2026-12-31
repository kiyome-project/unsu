#!/usr/bin/env python3
"""D1: of 30 node names over DNS with use_cache, how many follow after each change, and after an outage (docs/protocol/cache.md 6). d1node.py RUN, 6 minutes"""
import sys, time
from concurrent.futures import ThreadPoolExecutor
from common import Lab, calls, config, load

N = 30

with Lab("d1node", 195, sys.argv[1]) as lab, ThreadPoolExecutor(6) as pool:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11], files=config(dns_config={"use_cache": True}))
    lab.ready("s1"), lab.ready("c1")

    def change(net):
        a = lab.get("s1", "/v1/txn", method="PUT", body=[{"Node": {"Verb": "set", "Node": {"Node": f"n{i}", "Address": f"192.0.{net}.{i + 1}"}}} for i in range(N)])
        assert a.code == 200, a

    def fresh(net):
        return sum(f"192.0.{net}." in r for r in pool.map(lambda i: lab.dns("c1", f"n{i}.node.consul", 1), range(N)))
    change(0)
    lab.say(f"first questions: {fresh(0)} of {N}")
    for net in range(1, 7):
        change(net)
        time.sleep(2)
        at = time.time()
        lab.say(f"change {net}, 2 s later: {fresh(net)}; sent {calls(lab, 'c1', at)[:200]}")
    for away in (5, 40):
        lab.say(f"=== the agent starts anew, then the server is away for {away} s")
        lab.signal("c1", "KILL")
        lab.start("c1")
        lab.ready("c1")
        net += 1
        change(net)
        lab.say(f"first questions: {fresh(net)}")
        lab.signal("s1", "KILL")
        time.sleep(away)
        lab.say(f"without a server: {fresh(net)} answers")
        lab.start("s1")
        lab.ready("s1")
        net += 1
        change(net)
        for wait in (2, 20, 60):
            time.sleep(wait)
            lab.say(f"{wait} s more after the change: {fresh(net)}")
