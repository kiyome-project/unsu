#!/usr/bin/env python3
"""D1: the entry that is refreshed once and no more: what wakes it, and what does not (docs/protocol/cache.md 4). d1stall.py RUN, 3 minutes"""
import re, sys, threading, time
from common import Lab, calls, line, load

HOW = {  # name of the service: query and Cache-Control of the one read after the third change
    "plain": ("", None), "maxage0": ("", "max-age=0"), "maxage1": ("", "max-age=1"), "revalidate": ("", "must-revalidate"), "stale": ("&stale", None), "index-own": ("&index=%d&wait=3s", None), "index-1": ("&index=1&wait=3s", None), "index-0": ("&index=0&wait=3s", None),
    "index-far": ("&index=1000000&wait=3s", None), "index-revalidate": ("&index=%d&wait=3s", "must-revalidate"), "uncached": None}
port = lambda a: ",".join(sorted(set(p for p in re.findall(r'Port": ?(\d+)', a.text) if len(p) == 4)))

with Lab("d1stall", 178, sys.argv[1]) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("s1"), lab.ready("c1")
    names = [*HOW, "unread", "watched", "server"]
    path = lambda s: f"/v1/catalog/service/{s}?cached"

    def change(p):
        for s in names:
            lab.do("s1", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"ID": s, "Service": s, "Port": p}}, quiet=True)

    def show(text, ns=names):
        lab.say(f"{text}: " + ", ".join(f"{s} {port(a)}" for s in ns for a in [lab.get("s1" if s == "server" else "c1", path(s))]))

    def watch():
        i, seen = 0, None
        while not lab.stop:
            a = lab.get("c1", path("watched") + f"&index={i}&wait=5s")
            if port(a) != seen:
                seen = port(a)
                lab.say(f"   the watcher with an index has {seen}, index {a.head.get('X-Consul-Index')}")
            i = int(a.head.get("X-Consul-Index", 1))
    change(1000)
    show("first reads")
    threading.Thread(target=watch, daemon=True).start()
    for p in (1001, 1002, 1003):
        time.sleep(4)
        change(p)
        lab.say(f"=== port {p}")
        time.sleep(1)
        show("1 s later", [s for s in names if s != "unread"])
    show("the one that was not read since the first time", ["unread"])
    lab.say("=== one read of each kind")
    for s, how in HOW.items():
        i = int(lab.get("c1", path(s)).head["X-Consul-Index"])
        at = time.time()
        q, cc = how or ("", None)
        a = lab.get("c1", (path(s) if how else path(s).split("?")[0]) + (q % i if "%" in q else q), headers={"Cache-Control": cc} if cc else None)
        time.sleep(0.3)
        lab.say(f"{s} {q % i if '%' in q else q} [{cc}] -> {line(a)[:110]}, port {port(a)}; sent {calls(lab, 'c1', at)}", at)
    time.sleep(1)
    show("plain ?cached after it")
    for p in (1004, 1005):
        change(p)
        lab.say(f"=== port {p}")
        time.sleep(3)
        show("3 s later")
    lab.say("=== the agent restarts")
    lab.signal("c1", "KILL")
    lab.start("c1")
    lab.ready("c1")
    show("after it")
    for p in (1006, 1007):
        change(p)
        time.sleep(3)
        show(f"port {p}, 3 s later")
    for s in ("plain", "revalidate", "watched"):
        lab.say(f"=== the calls for {s}")
        for m in list(lab.events):
            if m["kind"] in ("call", "reply") and m["from"] == "c1" and m["method"] == "Catalog.ServiceNodes" and m["body"].get("ServiceName") == s:
                q = m["body"].get("QueryOptions") or m["body"]
                lab.say(f"   call index {q.get('MinQueryIndex')}" if m["kind"] == "call" else f"   reply to index {q.get('MinQueryIndex')}: " + (m["error"] or f"index {(m['reply'].get('QueryMeta') or m['reply']).get('Index')}, ports {[x.get('ServicePort') for x in m['reply'].get('ServiceNodes') or []]}"), m["at"])
