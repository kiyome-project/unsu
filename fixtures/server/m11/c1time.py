#!/usr/bin/env python3
"""C1: the bounds of interval and timeout, and when a check runs for the first time (docs/protocol/checks.md 1). c1time.py RUN, 2 minutes"""
import sys, time

from bench import Bench, Lab, answer

U = "http://{T}:8001/"
OK = answer("200 OK", "x")
LONG = {"Timeout": "30s"}
INTERVALS = ("1ns", "1ms", "100ms", "500ms", "999ms", "1s", "1001ms", "1500ms", "2500ms")
CASES = {f"every-{i}": {"HTTP": U + f"every-{i}", "Interval": i} for i in INTERVALS} | {
    "every-minus": {"HTTP": U + "every-minus", "Interval": "-1s"}, "every-number": {"HTTP": U + "every-number", "Interval": 2_000_000_000},
    "udp-100ms": {"UDP": "{T}:8021", "Interval": "100ms"}, "tcp-100ms": {"TCP": "{T}:8004", "Interval": "100ms"}, "g-100ms": {"GRPC": "{T}:8010/g-100ms", "Interval": "100ms"}, "h2-100ms": {"H2PING": "{T}:8012", "H2PingUseTLS": False, "Interval": "100ms"},
    # no timeout, and odd ones
    "http-silent": {"HTTP": U + "http-silent", "Interval": "5s"}, "http-silent-20s": {"HTTP": U + "http-silent-20s", "Interval": "20s"}, "http-dropped": {"HTTP": "http://{T}:8099/", "Interval": "5s"},
    "tcp-dropped": {"TCP": "{T}:8099", "Interval": "5s"}, "tls-hangs": {"TCP": "{T}:8003", "TCPUseTLS": True, "Interval": "5s"},
    "g-silent": {"GRPC": "{T}:8010/g-silent", "Interval": "5s"}, "g-hangs": {"GRPC": "{T}:8003/x", "Interval": "5s"}, "h2-hangs": {"H2PING": "{T}:8003", "H2PingUseTLS": False, "Interval": "5s"}, "udp-silent": {"UDP": "{T}:8022", "Interval": "5s"},
    "t-0": {"HTTP": U + "t-0", "Interval": "5s", "Timeout": "0s"}, "t-minus": {"HTTP": U + "t-minus", "Interval": "5s", "Timeout": "-1s"}, "t-1ms": {"HTTP": U + "t-1ms", "Interval": "5s", "Timeout": "1ms"},
    "t-30": {"HTTP": U + "t-30", "Interval": "5s"} | LONG, "t-tcp-1ns": {"TCP": "{T}:8003", "Interval": "5s", "Timeout": "1ns"}, "t-udp-silent-7": {"UDP": "{T}:8023", "Interval": "5s", "Timeout": "7s"},
    # from the start or from the end of a run
    "takes-1.5-every-2": {"HTTP": U + "takes-1.5-every-2", "Interval": "2s"}, "takes-3-every-1": {"HTTP": U + "takes-3-every-1", "Interval": "1s"},
    # the status before the first run
    "first-passing": {"HTTP": U + "first-silent", "Interval": "10s", "Status": "passing"}, "first-warning": {"HTTP": U + "first-silent", "Interval": "10s", "Status": "warning"}, "first-empty": {"HTTP": U + "first-silent", "Interval": "10s", "Status": ""},
    "first-ttl": {"TTL": "10s"}, "first-ttl-passing": {"TTL": "10s", "Status": "passing"}}

with Lab("c1time", 132, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("a1", 21, join=[11])
    lab.ready("s1")
    lab.ready("a1")
    spread = [f"spread-{i}" for i in range(40)]
    http = {n: [[OK]] for n in [*CASES, *spread, "sent-again"]} | {n: [[600]] for n in ("http-silent", "http-silent-20s", "t-0", "t-minus", "t-1ms", "t-30", "first-silent")} | {"takes-1.5-every-2": [[1.5, OK]], "takes-3-every-1": [[3, OK]]}
    b = Bench(lab, {"http": http, "grpc": {"g-100ms": [["1"]], "g-silent": [[600]]}, "udp": {"udp-100ms": [["x"]], "udp-silent": [[0]], "t-udp-silent-7": [[0]]}})
    b.drop("s1")
    b.watch("s1", "a1")
    for n, d in CASES.items():
        b.reg("s1", n, d)
    b.reg("s1", "svc-first", {"HTTP": U + "first-silent", "Interval": "10s"}, service={})
    b.reg("s1", "svc-first-passing", {"HTTP": U + "first-silent", "Interval": "10s", "Status": "passing"}, service={})
    # when 40 checks with 20 s run for the first time, and one that is taken away and registered again
    for n in spread:
        b.reg("a1", n, {"HTTP": U + n, "Interval": "20s"})
    firsts = []
    for _ in range(8):
        at = b.reg("a1", "sent-again", {"HTTP": U + "sent-again", "Interval": "8s"})
        while not b.of("sent-again", at.at):
            time.sleep(0.02)
        firsts.append(b.of("sent-again", at.at)[0]["at"] - at.at)
        lab.get("a1", "/v1/agent/check/deregister/sent-again", method="PUT")
    time.sleep(max(0, 75 - (time.time() - lab.t0)))
    for n in [*CASES, "svc-first", "svc-first-passing"]:
        b.report("s1", n, requests=False)
        asked = [m["at"] - b.answers[n][0] for m in ([m for m in b.requests if m.get("port") == {"tcp-100ms": 8004, "h2-100ms": 8012}[n] and m["what"] in ("connection",)] if n in ("tcp-100ms", "h2-100ms") else b.of(n))]
        if asked:
            lab.say(f"      {len(asked)} requests at " + " ".join(f"{t:.2f}" for t in asked[:12]))
    first = [(b.of(n)[0]["at"] - b.answers[n][0], n) if b.of(n) else (99, n) for n in spread]
    lab.say("## 40 checks with an interval of 20 s, the first run after s: " + " ".join(f"{t:.1f}" for t, _ in first))
    lab.say("   sorted: " + " ".join(f"{t:.1f}" for t, _ in sorted(first)))
    lab.say("   second run after the first: " + " ".join(f"{b.of(n)[1]['at'] - b.of(n)[0]['at']:.2f}" for n in spread if len(b.of(n)) > 1))
    lab.say("## one check with 8 s, eight times registered and taken away, the first run after s: " + " ".join(f"{t:.2f}" for t in firsts))
    lab.logs("s1", r"(?i)WARN.*(interval|timeout|check has)", 0)
