#!/usr/bin/env python3
"""C1: checks over TLS on an agent that has a CA and a certificate, with and without enable_agent_tls_for_checks (docs/protocol/checks.md 4). c1tls.py RUN, 1 minute"""
import json, sys, time

from bench import Bench, Lab, answer

IT = {"Interval": "2s", "Timeout": "2s"}
KINDS = {"http": {"HTTP": "https://{T}:8002/NAME"}, "grpc": {"GRPC": "{T}:8011/NAME", "GRPCUseTLS": True}, "h2": {"H2PING": "{T}:8011"}, "tcp": {"TCP": "{T}:8011", "TCPUseTLS": True}}
MORE = {"": {}, "-name": {"TLSServerName": "target.test"}, "-wrong": {"TLSServerName": "wrong.test"}, "-skip": {"TLSSkipVerify": True}}

with Lab("c1tls", 134, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    names = [k + m for k in KINDS for m in MORE]
    b = Bench(lab, {"http": {n: [[answer("200 OK", "x")]] for n in names}, "grpc": {n: [["1"]] for n in names}})
    files = {f"/consul/{n}": open(f"{b.dir.name}/{n}").read() for n in ("ca.pem", "cert", "key")}
    tls = {"defaults": {"ca_file": "/consul/ca.pem", "cert_file": "/consul/cert", "key_file": "/consul/key"}}
    lab.agent("on", 21, join=[11], files=files | {"t.json": json.dumps({"tls": tls, "enable_agent_tls_for_checks": True})})
    lab.agent("off", 22, join=[11], files=files | {"t.json": json.dumps({"tls": tls})})
    lab.agent("ca", 23, join=[11], files=files | {"t.json": json.dumps({"tls": {"defaults": {"ca_file": "/consul/ca.pem"}}, "enable_agent_tls_for_checks": True, "server_name": "agent.test"})})
    for a in ("on", "off", "ca"):
        # An agent of unsu with a certificate talks to servers in TLS alone, and s1 has none.
        b.up(a)
        b.watch(a)
        lab.say(f"== agent {a}")
        for k, d in KINDS.items():
            for m, e in MORE.items():
                b.reg(a, k + m, {x: v.replace("NAME", k + m) if isinstance(v, str) else v for x, v in d.items()} | e | IT)
        since = time.time()
        time.sleep(4)
        for n in names:
            b.report(a, n, requests=False)
            for r in b.of(n, since)[:1]:
                lab.say(f"      target: {r['sni']}")
        for r in [r for r in b.requests if r["at"] >= since and r["what"] == "preface"][:12]:
            lab.say(f"      port {r['port']}: preface, {r['sni']}")
        for n in names:
            lab.get(a, f"/v1/agent/check/deregister/{n}", method="PUT")
        time.sleep(0.5)
