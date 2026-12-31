#!/usr/bin/env python3
"""C1: alias checks (docs/protocol/checks.md 8). c1alias.py RUN, 4 minutes. s1 a server, a1 to a3 client agents; the packets to port 8300 are read.
On a1 each alias belongs to a service of its own, as an alias that is a check of the node counts for every service, itself included: that is a3's part."""
import sys, time

from bench import Bench, Lab

with Lab("c1alias", 133, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    for i in (1, 2, 3):
        lab.agent(f"a{i}", 20 + i, join=[11])
    for n in ("s1", "a1", "a2", "a3"):
        lab.ready(n)
    b = Bench(lab)
    ttl = {"TTL": "300s", "Status": "passing"}
    web = lambda **m: {"ID": "web1", "Name": "web"} | m
    two = [{"CheckID": "w1", "Name": "first", "Notes": "n"} | ttl, {"CheckID": "w2", "Name": "second"} | ttl]

    def step(text, n=None, path=None, body=None, wait=1.5, calls=0):
        lab.say(f"=== {text}")
        at = time.time()
        if path:
            lab.do(n, path, body)
        time.sleep(wait)
        for m in [m for m in list(lab.events) if m["kind"] == "reply" and m["from"] == "a1" and m["sent"] >= at and m["method"] in ("Health.NodeChecks", "Catalog.NodeServices", "Health.ServiceChecks")][:calls]:
            lab.say(lab.brief(m), m["sent"])

    lab.do("a1", "/v1/agent/service/register", {"Name": "bare"})
    lab.do("a1", "/v1/agent/service/register", web(Checks=two))
    lab.do("a2", "/v1/agent/service/register", {"Name": "far", "Check": {"CheckID": "f1", "Name": "far check"} | ttl})
    time.sleep(1)
    lab.watch_agent("a1")
    time.sleep(1)
    for name, d in {"al-bare": {"AliasService": "bare"}, "al-web": {"AliasService": "web1"}, "al-by-name": {"AliasService": "web"}, "al-none": {"AliasService": "nope"}, "al-self": {"AliasNode": "a1"}, "al-self-web": {"AliasNode": "a1", "AliasService": "web1"},
                    "al-node": {"AliasNode": "a2"}, "al-far": {"AliasNode": "a2", "AliasService": "far"}, "al-far-none": {"AliasNode": "a2", "AliasService": "nope"}, "al-no-node": {"AliasNode": "nope"}, "al-no-node-svc": {"AliasNode": "nope", "AliasService": "far"},
                    "al-status": {"AliasService": "web1", "Status": "critical"}, "al-interval": {"AliasService": "web1", "Interval": "5s", "Timeout": "2s"}, "al-ttl": {"AliasService": "web1", "TTL": "5s"}, "al-own": {"AliasService": "h-al-own"}, "al-of-alias": {"AliasService": "h-al-web"}}.items():
        step(f"{name} {d}", "a1", "/v1/agent/service/register", {"Name": "h-" + name, "Check": {"CheckID": name, "Name": name} | d}, 1.2, 6 if "Node" in str(d) else 0)

    def table(n):
        for k, c in sorted(lab.get(n, "/v1/agent/checks").json().items()):
            lab.say(f"   {n}, check {k}: {c['Status']} {c['Output']!r} type {c['Type']!r} interval {c['Interval']!r} timeout {c['Timeout']!r}")
    table("a1")
    for text, n, path in (("w1 warning", "a1", "warn/w1"), ("w2 critical", "a1", "fail/w2?note=bad"), ("w1 critical too", "a1", "fail/w1"), ("w1 passing", "a1", "pass/w1"), ("w2 passing", "a1", "pass/w2"), ("f1 warning on a2", "a2", "warn/f1"), ("f1 critical on a2", "a2", "fail/f1?note=down"), ("f1 passing on a2", "a2", "pass/f1")):
        step(text, n, "/v1/agent/check/" + path)
    for n, who in (("a1", "n1"), ("a2", "n2")):
        step(f"a check of the node {n}, critical", n, "/v1/agent/check/register", {"ID": who, "Name": "of the node", "TTL": "300s", "Status": "critical"})
        step("it goes", n, f"/v1/agent/check/deregister/{who}")
    step("maintenance of web1", "a1", "/v1/agent/service/maintenance/web1?enable=true&reason=work")
    step("and off", "a1", "/v1/agent/service/maintenance/web1?enable=false")
    step("web1 goes", "a1", "/v1/agent/service/deregister/web1")
    step("web1 comes back, warning", "a1", "/v1/agent/service/register", web(Check={"CheckID": "w1", "TTL": "300s", "Status": "warning"}))
    step("far goes", "a2", "/v1/agent/service/deregister/far")
    step("nope comes on a1", "a1", "/v1/agent/service/register", {"Name": "nope"})
    step("a beat on an alias", "a1", "/v1/agent/check/pass/al-web")
    # aliases that are checks of the node, one at a time
    lab.watch_agent("a3")
    step("a3: web1 with two checks", "a3", "/v1/agent/service/register", web(Checks=two))
    for text, d in (("an alias of the node, no status", {}), ("the same with Status passing", {"Status": "passing"})):
        step(f"a3: {text}", "a3", "/v1/agent/check/register", {"ID": "n-al", "Name": "n-al", "AliasService": "web1"} | d, 2)
        table("a3")
        step("a3: w1 critical", "a3", "/v1/agent/check/fail/w1")
        step("a3: w1 passing", "a3", "/v1/agent/check/pass/w1")
        step("a3: w2 warning", "a3", "/v1/agent/check/warn/w2")
        step("a3: w2 passing", "a3", "/v1/agent/check/pass/w2", wait=4)
        table("a3")
        step("a3: the alias goes", "a3", "/v1/agent/check/deregister/n-al")
    # when an alias of a service on the same agent notices a check of the node
    step("a3: an alias in a service", "a3", "/v1/agent/service/register", {"Name": "h", "Check": {"CheckID": "al", "Name": "al", "AliasService": "web1"}})
    step("a3: a check of the node, critical", "a3", "/v1/agent/check/register", {"ID": "n3", "Name": "of the node", "TTL": "300s", "Status": "critical"}, wait=65)
    step("a3: the check of the node goes", "a3", "/v1/agent/check/deregister/n3", wait=3)
    step("a3: a beat of w1 with another note", "a3", "/v1/agent/check/pass/w1?note=again", wait=3)
    step("a3: w1 warning", "a3", "/v1/agent/check/warn/w1", wait=3)
    step("a3: w1 passing", "a3", "/v1/agent/check/pass/w1", wait=3)
    at = time.time()
    lab.signal("a2", "KILL", "a2 dies")
    time.sleep(12)
    lab.signal("s1", "KILL", "no server any more")
    time.sleep(12)
    lab.logs("a1", r"(?i)(WARN|ERROR).*(alias)", 0)
