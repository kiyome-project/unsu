#!/usr/bin/env python3
"""C3: a definition sent again while its check runs (docs/protocol/checks.md 11). c3again.py RUN, 2 minutes. Each case has a check of its own, all go side by side."""
import sys, threading, time

from bench import Bench, Lab, answer, podman

U = "http://{T}:8001/"
ok, bad = [answer("200 OK", "ok")], [answer("500 Internal Server Error", "bad")]
IT = {"Interval": "3s", "Timeout": "10s"}
H = lambda n, **m: {"HTTP": U + n} | IT | m
PLAN = {"same": [ok], "same-svc": [ok], "url": [ok], "url-new": [bad], "interval": [ok], "shorter": [ok], "to-tcp": [ok], "to-ttl": [ok], "from-ttl": [ok], "status": [ok], "status-passing": [bad], "counter": [ok, bad], "counter-pass": [bad, ok], "counter-new": [ok, bad],
        "slow": [[4, answer("200 OK", "slow old")]], "slow-new": [ok], "slow-same": [[4, answer("200 OK", "slow old")]], "slow-type": [[4, answer("200 OK", "slow old")]], "gone": [[4, answer("200 OK", "slow old")]], "notes": [ok], "other-service": [ok], "often": [ok], "often-svc": [ok], "sent-while": [[4, answer("200 OK", "slow old")], [answer("200 OK", "second")]],
        "back": [ok], "replace": [ok], "to-alias": [ok], "leftover": [ok], "leftover-ttl": [ok], "there-and-back": [ok], "output": [[answer("200 OK", "x" * 100)]]}

with Lab("c3again", 140, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    for i in (1, 2):
        lab.agent(f"a{i}", 20 + i, "-enable-script-checks", join=[11])
        lab.ready(f"a{i}")
    b = Bench(lab, {"http": PLAN})
    b.watch("a1", "a2", every=0.03)
    acts = {}

    def act(name, text, definition, service=None, q="", path=None, agent="a1"):
        at = time.time()
        if path:
            a = lab.get(agent, path, method="PUT")
        else:
            keep = b.answers.get(name)
            a = b.reg(agent, name, definition, service=service, q=q)
            if keep:
                b.answers[name] = keep
        acts.setdefault(name, []).append((at, f"=== {text}: {definition if path is None else path} -> {a} after {a.took:.3f} s"))

    def after(name, first, wait, text, second, service=None, runs=1, service2=None, q="", more=()):
        """Registers first; after that many answers and a wait, sends second."""
        def run():
            act(name, "first", first, service=service)
            while len(b.of(name)) < runs:
                time.sleep(0.01)
            time.sleep(wait)
            act(name, text, second, service=service2 if service2 is not None else service, q=q)
            for w, t, d in more:
                time.sleep(w)
                act(name, t, d, service=service, path=None if d else f"/v1/agent/check/deregister/{name}")
        t = threading.Thread(target=run, daemon=True)
        t.start()
        return t

    W = 1.0
    jobs = [after("same", H("same"), W, "the same", H("same")), after("same-svc", H("same-svc"), W, "the same", H("same-svc"), service={}),
            after("url", H("url"), W, "another URL", H("url-new")), after("interval", H("interval"), W, "a longer interval", H("interval", Interval="12s")), after("shorter", H("shorter", Interval="12s"), W, "a shorter interval", H("shorter", Interval="1s")),
            after("to-tcp", H("to-tcp"), W, "TCP in the place of HTTP", {"TCP": "{T}:8009"} | IT), after("to-ttl", H("to-ttl"), W, "TTL in the place of HTTP", {"TTL": "4s"}), after("status", H("status"), W, "Status critical", H("status", Status="critical")),
            after("status-passing", H("status-passing"), W, "Status passing", H("status-passing", Status="passing")), after("counter", H("counter", FailuresBeforeCritical=4), W, "the same after two failures of four", H("counter", FailuresBeforeCritical=4), runs=3),
            after("counter-pass", H("counter-pass", SuccessBeforePassing=4), W, "the same after two successes of four", H("counter-pass", SuccessBeforePassing=4), runs=3),
            after("counter-new", H("counter-new", FailuresBeforeCritical=4), W, "FailuresBeforeCritical 0 after two failures of four", H("counter-new"), runs=3),
            after("notes", H("notes"), W, "other notes and name", H("notes", Notes="new", Name="new name")), after("to-alias", H("to-alias"), W, "an alias in its place", {"AliasService": "same-svc"}),
            after("replace", H("replace"), W, "a service with ?replace-existing-checks", H("replace"), service={}, q="?replace-existing-checks"),
            after("other-service", H("other-service"), W, "the check of a service again, for another service", H("other-service"), service={}, service2={"Name": "second-service"}),
            after("leftover", H("leftover"), W, "TCP in the place of HTTP", {"TCP": "{T}:8009"} | IT, more=[(8, "taken away", None)]), after("leftover-ttl", H("leftover-ttl"), W, "TTL in the place of HTTP", {"TTL": "4s"}, more=[(8, "taken away", None)]),
            after("there-and-back", H("there-and-back"), W, "TCP in the place of HTTP", {"TCP": "{T}:8009"} | IT, more=[(8, "HTTP again", H("there-and-back"))]),
            after("output", H("output"), W, "OutputMaxSize 10", H("output", OutputMaxSize=10)),
            after("often", H("often"), 0.7, "the same, every 0.7 s", H("often"), more=[(0.7, "the same", H("often"))] * 14), after("often-svc", H("often-svc"), 0.7, "the same, every 0.7 s", H("often-svc"), service={}, more=[(0.7, "the same", H("often-svc"))] * 14)]

    def ttl():
        act("from-ttl", "first", {"TTL": "20s"})
        lab.get("a1", "/v1/agent/check/pass/from-ttl?note=beat", method="PUT")
        time.sleep(2)
        act("from-ttl", "HTTP in the place of TTL", H("from-ttl"))

    def back():
        act("back", "first", H("back"))
        while not b.of("back"):
            time.sleep(0.01)
        time.sleep(1)
        act("back", "taken away", None, path="/v1/agent/check/deregister/back")
        act("back", "and registered again", H("back"))

    def alone():
        """On a2, one after the other: what is sent while a run goes on, how long the answer takes, and what other requests do meanwhile."""
        def one(name, first, text, second, running, path=None, end=9):
            act(name, "first", first, agent="a2")
            while not running():
                time.sleep(0.02)
            time.sleep(0.5)
            other = []

            def ask():
                for p in ("/v1/agent/self", "/v1/agent/checks", "/v1/agent/services", "/v1/agent/check/register"):
                    a = lab.get("a2", p) if "register" not in p else lab.get("a2", p, method="PUT", body={"Name": "bystander", "TTL": "60s"})
                    other.append(f"{p} {a.took:.3f} s")
            t = threading.Timer(0.3, ask)
            t.start()
            act(name, text, second, path=path, agent="a2")
            t.join()
            time.sleep(end)
            while len(other) < 4:
                time.sleep(0.02)
            acts[name].append((acts[name][-1][0] + 0.3, "    other requests meanwhile: " + ", ".join(other)))
            lab.get("a2", f"/v1/agent/check/deregister/{name}", method="PUT")

        out = lambda n: lambda: b.of(n)
        one("slow", H("slow"), "another URL while a request is out", H("slow-new"), out("slow"))
        one("slow-same", H("slow-same"), "the same while a request is out", H("slow-same"), out("slow-same"))
        one("sent-while", H("sent-while"), "an answer at once while a request is out", H("sent-while"), out("sent-while"))
        one("slow-type", H("slow-type"), "TCP while a request is out", {"TCP": "{T}:8009"} | IT, out("slow-type"))
        one("gone", H("gone"), "taken away while a request is out", None, out("gone"), path="/v1/agent/check/deregister/gone")
        at = lambda port: (lambda n: lambda: sum(m.get("port") == port and m["what"] == "connection" for m in b.requests) > n)(sum(m.get("port") == port and m["what"] == "connection" for m in b.requests))
        one("tls", {"TCP": "{T}:8003", "TCPUseTLS": True} | IT | {"Timeout": "5s"}, "another address while a TCP check waits for TLS", {"TCP": "{T}:8009"} | IT, at(8003))
        d = {"ScriptArgs": ["sh", "-c", "echo start $$ $(cut -d' ' -f1 /proc/uptime) >>/tmp/s; sleep 4; echo end $$ $(cut -d' ' -f1 /proc/uptime) >>/tmp/s; echo old"], "Interval": "1s", "Timeout": "20s"}
        one("script", d, "another script while the first runs", d | {"ScriptArgs": ["sh", "-c", "echo new $$ $(cut -d' ' -f1 /proc/uptime) >>/tmp/s; echo new"]}, lambda: "start" in podman("exec", lab.pre + "a2", "sh", "-c", "cat /tmp/s; true"))
        b.sh("a2", "cat /tmp/s")
    jobs += [threading.Thread(target=f, daemon=True) for f in (ttl, back, alone)]
    for j in jobs[-3:]:
        j.start()
    time.sleep(32)
    jobs[-1].join()
    for n in acts:
        h, d = (b.seen["a1"].get(n) or b.seen["a2"].get(n, [])), b.of(n) + b.of(n + "-new")
        t0 = acts[n][0][0]
        lab.say(f"## {n}")
        rows = [(at, text) for at, text in acts[n]] + [(a, f"{s}, {o[:120]!r}") for a, s, o, *_ in h] + [(m["at"], f"      target: {m['head'][0]}") for m in d]
        if n in ("often", "often-svc"):
            rows = [r for r in rows if "target" in r[1] or "===" in r[1]]
        for at, text in sorted(rows)[:36]:
            lab.say(f"   {at - t0:+8.3f} {text}")
    lab.logs("a1", r"(WARN|ERROR).*agent: [Cc]heck", 0)
