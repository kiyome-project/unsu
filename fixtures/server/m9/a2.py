#!/usr/bin/env python3
"""A2: what the sync of an agent repairs and what it removes (docs/protocol/agent.md 3). a2.py RUN
One server s1 and one client agent c1; both get the same services over HTTP, then somebody changes both nodes through the catalog."""
import sys, time
from lab import Lab, changes

FIELDS = {"tags": {"Tags": ["x"]}, "port": {"Port": 9}, "meta": {"Meta": {"k": "other"}}, "addr": {"Address": "192.0.2.9"}, "name": {"Service": "renamed"},
          "weights": {"Weights": {"Passing": 7, "Warning": 7}}, "override": {"EnableTagOverride": True}, "tagged": {"TaggedAddresses": {"lan_ipv4": {"Address": "192.0.2.8", "Port": 8}}}}


def service(i, **kw):
    return {"ID": i, "Name": i, "Tags": ["a", "b"], "Port": 80, "Address": "192.0.2.1", "Meta": {"k": "v"}, **kw}


def spoil(lab, n):
    node = {"Node": n, "Address": lab.agents[n], "SkipNodeUpdate": True}
    put = lambda **kw: lab.do("s1", "/v1/catalog/register", {**node, **kw})
    drop = lambda **kw: lab.do("s1", "/v1/catalog/deregister", {"Node": n, **kw})
    entry = lambda i: {"ID": i, "Service": i, "Tags": ["a", "b"], "Port": 80, "Address": "192.0.2.1", "Meta": {"k": "v"}, "Weights": {"Passing": 1, "Warning": 1},
                       "TaggedAddresses": {w: {"Address": "192.0.2.1", "Port": 80} for w in ("lan_ipv4", "wan_ipv4")}}
    for f, change in FIELDS.items():
        put(Service=entry("w-" + f) | change)
    put(Service=entry("ov-tags") | {"EnableTagOverride": True, "Tags": ["from-catalog"]})
    put(Service=entry("ov-port") | {"EnableTagOverride": True, "Tags": ["from-catalog"], "Port": 9})
    put(Service=entry("foreign"), Checks=[{"CheckID": "foreign-of-service", "Name": "f", "Status": "critical", "ServiceID": "foreign"}])
    put(Check={"CheckID": "foreign-of-node", "Name": "f", "Status": "critical"})
    put(Check={"CheckID": "foreign-on-own", "Name": "f", "Status": "critical", "ServiceID": "own"})
    for c, change in {"status": {"Status": "critical"}, "output": {"Output": "other"}, "notes": {"Notes": "other"}, "name": {"Name": "other"}}.items():
        put(Check={"CheckID": "c-" + c, "Name": "c-" + c, "Status": "passing", "Output": "fine", "Notes": "n", "Type": "ttl", "Interval": "0s", "Timeout": "0s"} | change)
    drop(ServiceID="lost")
    drop(CheckID="c-lost")
    if n == "c1":
        put(Service={"ID": "consul", "Service": "other", "Port": 1}, Check={"CheckID": "of-consul", "Name": "of-consul", "Status": "critical", "ServiceID": "consul"})
        put(Service={"ID": "consul-2", "Service": "consul", "Port": 8300})
    else:
        put(Service={"ID": "consul", "Service": "consul", "Port": 1, "Tags": ["other"]})
        put(Service={"ID": "consul-2", "Service": "consul", "Port": 8300})
    put(Check={"CheckID": "serfHealth", "Name": "other", "Status": "critical", "Output": "other"})
    lab.do("s1", "/v1/catalog/register", {"Node": n, "Address": lab.agents[n], "NodeMeta": {"foreign": "yes"}, "TaggedAddresses": {"lan": "192.0.2.7", "own": "192.0.2.6"}})


def settle(lab, good, limit=170):
    """Until both nodes have been as good as before for 5 s, or the limit."""
    time.sleep(1)
    end = time.time() + limit
    while time.time() < end and any(changes(good[n], lab.watched[n]) for n in good):
        time.sleep(0.2)
    time.sleep(5)
    for n in good:
        left = changes(good[n], lab.watched[n])
        lab.say(f"=== {n} against the state before: " + ("; ".join(left) or "the same"))


with Lab("a2", 86, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    for n in ("s1", "c1"):
        lab.ready(n)
        for s in [*("w-" + f for f in FIELDS), "own", "lost"]:
            lab.do(n, "/v1/agent/service/register", service(s), quiet=True)
        for s in ("ov-tags", "ov-port"):
            lab.do(n, "/v1/agent/service/register", service(s, EnableTagOverride=True), quiet=True)
        for c in ("c-status", "c-output", "c-notes", "c-name", "c-lost"):
            lab.do(n, "/v1/agent/check/register", {"ID": c, "Name": c, "TTL": "1h", "Notes": "n"}, quiet=True)
            lab.do(n, f"/v1/agent/check/update/{c}", {"Status": "passing", "Output": "fine"}, quiet=True)
        lab.watch("s1", n)
    time.sleep(3)
    snap = lab.get("s1", "/v1/snapshot").raw
    good = {n: dict(lab.watched[n]) for n in ("s1", "c1")}
    lab.say("=== somebody writes to the catalog")
    start = time.time()
    for n in good:
        spoil(lab, n)
    settle(lab, good)
    for n in good:
        lab.say(f"   what {n} itself says of ov-tags, ov-port: " + str([lab.get(n, f"/v1/agent/service/{s}").json()["Tags"] for s in ("ov-tags", "ov-port")]))
    lab.say("=== after the snapshot: a new service, a changed one, one that goes; then the restore")
    for n in good:
        lab.do(n, "/v1/agent/service/register", service("new"))
        lab.do(n, "/v1/agent/service/register", service("own", Port=81))
        lab.do(n, "/v1/agent/service/deregister/w-tags")
    time.sleep(3)
    good = {n: dict(lab.watched[n]) for n in good}
    a = lab.get("s1", "/v1/snapshot", method="PUT", body=snap)
    lab.say(f"s1: PUT /v1/snapshot -> {a}", a.at)
    settle(lab, good)
    lab.rpc(start, "c1")
    lab.logs("s1", r"agent: (Synced|Dereg)|agent.anti_entropy", start)
    lab.logs("c1", r"agent: (Synced|Dereg)|agent.anti_entropy", start)
