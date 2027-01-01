#!/usr/bin/env python3
"""C3: what of running checks survives a restart of their agent (docs/protocol/checks.md 12). c3restart.py RUN, 2 minutes. k1 is killed (SIGKILL), t1 ends by SIGTERM; both stay away for 3 s."""
import json, sys, threading, time

from bench import Bench, Lab, answer

U = "http://{T}:8001/"
ok, bad, warn = [answer("200 OK", "ok")], [answer("500 Internal Server Error", "bad")], [answer("429 Too Many Requests", "warn")]
IT = {"Interval": "5s", "Timeout": "2s"}
H = lambda n, **m: {"HTTP": U + n} | IT | m
CHECKS = {"http-ok": H("ok"), "http-bad": H("bad"), "http-warn": H("warn"), "http-svc": H("ok"), "http-status": H("ok", Status="passing"), "http-60s": H("ok", Interval="60s", Status="passing"), "tcp-ok": {"TCP": "{T}:8003"} | IT, "udp-ok": {"UDP": "{T}:8021"} | IT, "grpc-ok": {"GRPC": "{T}:8010/g"} | IT,
          "h2-ok": {"H2PING": "{T}:8010", "H2PingUseTLS": False} | IT, "script-ok": {"ScriptArgs": ["echo", "from a script"]} | IT, "script-warn": {"ScriptArgs": ["sh", "-c", "echo w; exit 1"]} | IT, "alias-ok": {"AliasService": "http-svc"}, "alias-bad": {"AliasService": "http-bad"}, "ttl-ok": {"TTL": "60s"}, "ttl-unbeaten": {"TTL": "60s"},
          "ttl-short": {"TTL": "10s"}, "s3": H("ok", SuccessBeforePassing=3, Interval="2s"), "slow": H("slow", Timeout="10s", Interval="2s")}

with Lab("c3restart", 151, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    file = {"c.json": json.dumps({"service": {"name": "in-file", "check": {"id": "file-http", "http": f"http://{lab.p}1:8001/ok", "interval": "5s"}}})}
    for n, i in (("k1", 21), ("t1", 22)):
        lab.agent(n, i, "-enable-script-checks", join=[11], files=file)
        lab.ready(n)
    b = Bench(lab, {"http": {"ok": [ok], "bad": [bad], "warn": [warn], "k1-count": [ok, bad], "t1-count": [ok, bad], "slow": [[600]]}, "grpc": {"g": [["1"]]}, "udp": {"u": [["x"]]}})
    b.watch("k1", "t1", every=0.05)
    for a in ("k1", "t1"):
        for n, d in CHECKS.items():
            b.reg(a, n, d, service={})
        b.reg(a, "changed", H("ok"), service={})
        b.reg(a, "changed", {"TCP": "{T}:8009"} | IT, service={})
        for n in ("ttl-ok", "ttl-short"):
            lab.get(a, f"/v1/agent/check/pass/{n}?note=beat", method="PUT")
    time.sleep(12)
    for a in ("k1", "t1"):
        for n in ("ttl-ok", "ttl-short"):
            lab.get(a, f"/v1/agent/check/pass/{n}?note=beat", method="PUT")
    down = {}

    def restart(a, sig):
        b.reg(a, "count", H(f"{a}-count", Interval="2s", FailuresBeforeCritical=4), service={})
        while len(b.of(f"{a}-count")) < 3:
            time.sleep(0.02)
        time.sleep(0.5)  # one success, two failures of four
        b.sh(a, "cd /consul/data; ls services | wc -l; ls checks | grep -v state | wc -l; for f in checks/state/*; do cat $f; echo; done")
        down[a] = [time.time(), {k: h[-1][1:3] for k, h in b.seen[a].items()}]
        lab.signal(a, sig, "")
        b.away(a)
        down[a].append(time.time())
        time.sleep(3)
        lab.start(a)
    ts = [threading.Thread(target=restart, args=x) for x in (("k1", "KILL"), ("t1", "TERM"))]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    time.sleep(25)
    for a in ("k1", "t1"):
        t0 = down[a][0]
        lab.say(f"## {a}; +0 is its end")
        for n in sorted(down[a][1]):
            lab.say(f"   {n}: before {down[a][1][n][0]} {down[a][1][n][1][:70]!r}; after: " + "; ".join(f"{t - t0:+.2f} {s} {o[:70]!r}" for t, s, o, *_ in [h for h in b.seen[a][n] if h[0] > down[a][2] and h[1] != "no answer"][:6]))
        lab.say(f"   the first answer of /v1/agent/checks: {min((h[0] for hs in b.seen[a].values() for h in hs if h[0] > down[a][2] + 2 and h[1] != "no answer"), default=0) - t0:+.2f}")
        lab.say("   requests for count: " + " ".join(f"{m['at'] - t0:+.2f}" for m in b.of(f"{a}-count")[:12]))
