#!/usr/bin/env python3
"""C2: deregister_critical_service_after (docs/protocol/checks.md 10). c2gone.py RUN, 5 minutes. s1 a server, a1 a client agent, a2 one that is killed and started again."""
import sys, time

from bench import Bench, Lab, answer

U = "http://{T}:8001/"
AFTER = {"DeregisterCriticalServiceAfter": "1m"}
bad, ok, warn = [answer("500 Internal Server Error", "bad")], [answer("200 OK", "ok")], [answer("429 Too Many Requests", "warn")]
IT = {"Interval": "5s", "Timeout": "2s"}

with Lab("c2gone", 137, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    for n, i in (("a1", 21), ("a2", 22)):
        lab.agent(n, i, join=[11])
        lab.ready(n)
    plan = {"always": [bad], "other-output": [[answer("500 Internal Server Error", f"bad {i}")] for i in range(100)], "flap-warn": [bad] * 8 + [warn] + [bad], "flap-pass": [bad] * 8 + [ok] + [bad], "fails-later": [ok] * 6 + [bad], "warning": [warn], "again": [bad],
            "restart": [bad], "two-one-ok": [ok], "held": [bad], "node": [bad]} | {f"step-{i}": [ok] * (i + 1) + [bad] for i in range(10)}
    b = Bench(lab, {"http": plan, "udp": {"udp-silent": [[0]]}})
    b.watch("a1", "a2", every=0.1)
    http = lambda n, **m: {"HTTP": U + n} | IT | AFTER | m
    for n in ("always", "other-output", "flap-warn", "flap-pass", "fails-later", "warning", "again"):
        b.reg("a1", n, http(n), service={})
    b.reg("a1", "never-ran", {"HTTP": U + "x", "Interval": "1h"} | AFTER, service={})
    b.reg("a1", "never-ran-status", {"HTTP": U + "x", "Interval": "1h", "Status": "critical"} | AFTER, service={})
    b.reg("a1", "after-1s", http("always", DeregisterCriticalServiceAfter="1s"), service={})
    b.reg("a1", "after-90s", http("always", DeregisterCriticalServiceAfter="90s"), service={})
    b.reg("a1", "after-0", http("always", DeregisterCriticalServiceAfter="0s"), service={})
    b.reg("a1", "after-minus", http("always", DeregisterCriticalServiceAfter="-1m"), service={})
    b.reg("a1", "node", http("node"))
    b.reg("a1", "held", http("held", FailuresBeforeCritical=8, Status="passing"), service={})
    b.reg("a1", "tcp", {"TCP": "{T}:8009"} | IT | AFTER, service={})
    b.reg("a1", "alias", {"AliasService": "always"} | AFTER, service={})
    b.reg("a1", "udp-silent", {"UDP": "{T}:8021"} | IT | AFTER, service={})
    b.reg("a1", "two-one-ok", http("two-one-ok"), service={"Checks": [{"CheckID": "two-bad", "HTTP": f"http://{b.host}:8001/always"} | IT | AFTER]})
    for n in ("ttl-fail", "ttl-never", "ttl-fails-again", "ttl-status"):
        b.reg("a1", n, {"TTL": "300s"} | AFTER | ({"Status": "critical"} if n == "ttl-status" else {}), service={})
    b.reg("a1", "ttl-expires", {"TTL": "10s", "Status": "passing"} | AFTER, service={})
    for i in range(10):
        b.reg("a1", f"step-{i}", http(f"step-{i}"), service={})
    b.reg("a2", "restart", http("restart"), service={})
    t0, beat, again, killed = time.time(), 0, False, False
    lab.get("a1", "/v1/agent/check/fail/ttl-fail", method="PUT")
    while time.time() - t0 < 230:
        now = time.time() - t0
        if now // 10 > beat:
            beat += 1
            lab.get("a1", f"/v1/agent/check/fail/ttl-fails-again?note={beat}", method="PUT")
        if now > 40 and not again:
            again = True
            lab.say(f"=== {now:.1f} s: the definition of `again` is sent again")
            lab.get("a1", "/v1/agent/service/register", method="PUT", body={"Name": "again", "Check": {"CheckID": "again"} | b.answers["again"][2]})
        if now > 45 and not killed:
            killed = True
            lab.signal("a2", "KILL", f"{now:.1f} s after the registration")
            b.away("a2")
            lab.start("a2")
        time.sleep(0.2)
    names = [n for n in b.answers if n != "restart"]
    for n in [*names, "two-bad", "restart"]:
        h = b.seen["a2" if n == "restart" else "a1"].get(n, [])
        t = b.answers["two-one-ok" if n == "two-bad" else n][0]
        lab.say(f"## {n} {b.answers[n][2] if n in b.answers else ''} -> {b.answers[n][1] if n in b.answers else ''}")
        first = t
        for i, (at, s, o, *_) in enumerate(h):
            if i < 3 or s != h[i - 1][1]:
                lab.say(f"   {at - t:+8.2f} (at {at - lab.t0:.2f}) {s}, {o[:90]!r}" + (f": {at - next(a for a, *_ in reversed(h[:i])):.1f} s after the last change, {at - first:.1f} s after it became critical" if s == "gone" and i else ""))
            if s == "critical" and (i == 0 or h[i - 1][1] != "critical"):
                first = at
    lab.say("   requests of udp-silent: " + " ".join(f"{m['at'] - b.answers['udp-silent'][0]:.2f}" for m in b.of("udp-silent")))
    lab.say("   services left on a1: " + " ".join(sorted(lab.get("a1", "/v1/agent/services").json())))
    lab.say("   services left on a2: " + " ".join(sorted(lab.get("a2", "/v1/agent/services").json())))
    for n in ("a1", "a2"):
        lab.logs(n, r"(?i)deregister|critical health", 0)
