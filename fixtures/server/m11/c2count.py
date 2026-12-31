#!/usr/bin/env python3
"""C2: success_before_passing, failures_before_warning, failures_before_critical (docs/protocol/checks.md 9). c2count.py RUN, 1 minute
Each check has a row of answers of its own, one a second: P 200, W 429, C 500; the report says after which answer the status changed."""
import sys, time

from bench import Bench, Lab, answer

CODE = {"P": "200 OK", "W": "429 Too Many Requests", "C": "500 Internal Server Error"}
S, W, C = "SuccessBeforePassing", "FailuresBeforeWarning", "FailuresBeforeCritical"
ROWS = {  # name: definition, answers; the last answer goes on
    "none": ({}, "PCPWC"), "s0": ({S: 0}, "PCP"), "s1": ({S: 1}, "PCP"), "s2": ({S: 2}, "PPPCPP"), "s3": ({S: 3}, "PPPPCPPP"), "s3-broken": ({S: 3}, "PPCPPWPPP"), "s3-warn": ({S: 3}, "WPPCWPPP"),
    "c1": ({C: 1}, "PCP"), "c2": ({C: 2}, "PCCPCPCC"), "c3": ({C: 3}, "PCCCCPCCC"), "c3-broken": ({C: 3}, "PCCPCCWCCC"), "c3-warn": ({C: 3}, "PWCCCWWCCC"), "c3-first": ({C: 3}, "CCCC"), "c3-first-warn": ({C: 3}, "WWWWCCC"),
    "w1": ({W: 1}, "PCCP"), "w2": ({W: 2}, "PCCCC"), "w2-warn": ({W: 2}, "PWWWW"), "w0-c3": ({W: 0, C: 3}, "PCCCC"),
    "w1-c3": ({W: 1, C: 3}, "PCCCCP"), "w2-c4": ({W: 2, C: 4}, "PCCCCCPCCCC"), "w2-c4-warn": ({W: 2, C: 4}, "PWWWWWWCCCCC"), "w2-c4-mixed": ({W: 2, C: 4}, "PCWCWCWCC"), "w3-c3": ({W: 3, C: 3}, "PCCCC"), "w3-c1": ({W: 3, C: 1}, "PCCCC"),
    "w4-c2": ({W: 4, C: 2}, "PCCCCC"), "all": ({S: 2, W: 2, C: 3}, "PPCCCCPPPCPCP"), "minus": ({S: -1}, "PCP"), "c-minus": ({C: -1}, "PCP"), "w-minus": ({W: -1, C: 2}, "PCCC"),
    "from-passing": ({C: 3, "Status": "passing"}, "CCCC"), "from-warning": ({C: 3, "Status": "warning"}, "CCCC"), "from-passing-s": ({S: 3, "Status": "passing"}, "PCPPPP"), "from-passing-w": ({W: 2, C: 4, "Status": "passing"}, "CCCCC"),
    "bodies": ({C: 3}, "PPCCCPP")}

with Lab("c2count", 136, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    grpc = {"g-c3": [["1"], ["2"], ["2"], ["2"], ["2"]], "g-s3": [["1"]]}
    b = Bench(lab, {"http": {n: [[answer(CODE[x], f"{x}{i + 1}")] for i, x in enumerate(row)] for n, (_, row) in ROWS.items()}, "grpc": grpc})
    b.watch("s1", every=0.03)
    for n, (d, _) in ROWS.items():
        b.reg("s1", n, {"HTTP": "http://{T}:8001/" + n, "Interval": "1s", "Timeout": "1s"} | d)
    for n, d in {"g-c3": {C: 3}, "g-s3": {S: 3}}.items():
        b.reg("s1", n, {"GRPC": "{T}:8010/" + n, "Interval": "1s"} | d)
    for n, d in {"tcp-s3": {"TCP": "{T}:8003", S: 3}, "tcp-c3": {"TCP": "{T}:8009", C: 3, "Status": "passing"}, "udp-c3": {"UDP": "{T}:8009", C: 3, "Status": "passing"}, "h2-c3": {"H2PING": "{T}:8009", C: 3, "Status": "passing"}}.items():
        b.reg("s1", n, {"Interval": "1s", "Timeout": "1s"} | d)
    b.reg("s1", "ttl", {"TTL": "60s", S: 2, C: 2})
    b.reg("s1", "refused-text", {"HTTP": "http://{T}:8009/", "Interval": "1s", S: "3"})
    for how in ("pass", "pass", "fail", "fail", "pass"):
        time.sleep(0.4)
        lab.get("s1", f"/v1/agent/check/{how}/ttl?note={how}", method="PUT")
    time.sleep(17)
    for n, (d, row) in ROWS.items():
        lab.say(f"## {n} {d} answers {' '.join(row)} -> {b.answers[n][1]}")
        if b.answers[n][1].code != 200:
            continue
        asked = b.of(n)
        rows = [(m["at"] + 0.01, f"[{x}{i + 1}]") for i, (x, m) in enumerate(zip(row + row[-1] * 99, asked))] + [(at, f"{s} {o.split()[-1] if o else repr(o)}") for at, s, o, *_ in b.seen["s1"][n]]
        lab.say("   [answer] and what the agent said then: " + ", ".join(x for _, x in sorted(rows)[:2 * len(row) + 1]))
        if n in ("c3", "s3", "bodies", "w2-c4", "c3-first"):
            b.report("s1", n, requests=False)
    for n in ("g-c3", "g-s3", "tcp-s3", "tcp-c3", "udp-c3", "h2-c3", "ttl", "refused-text"):
        b.report("s1", n, requests=False)
    lab.logs("s1", r"Check (is now|passed|failed|status).*check=(c3|s3|w2-c4|s3-broken|w2-c4-warn|ttl)( |$)", 0)
