#!/usr/bin/env python3
"""C1: Docker checks against fakedocker.py, and OS services (docs/protocol/checks.md 7). c1docker.py RUN, 1 minute"""
import json, subprocess, sys, threading, time

from bench import HERE, Bench, Lab

IT = {"Interval": "3s", "Timeout": "2s"}
D = lambda who, **m: {"DockerContainerID": who, "ScriptArgs": ["check", "it now"]} | m
CASES = {n: D(n) for n in ("exit-0", "exit-1", "exit-2", "exit-127", "late-1", "late-4", "missing", "stopped", "big", "running")} | {
    "shell": D("exit-0", Shell="/bin/bash"), "no-args": {"DockerContainerID": "exit-0"}, "max-10": D("big", OutputMaxSize=10), "no-timeout": D("late-15"), "with-http": D("exit-1", HTTP="http://{T}:8009/")}

with Lab("c1docker", 135, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    b = Bench(lab)
    fake = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/fakedocker.py", b.host, "8030"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    lab.helpers.append(fake)
    seen = []
    assert "ready" in fake.stdout.readline()
    threading.Thread(target=lambda: [seen.append(json.loads(l)) for l in fake.stdout], daemon=True).start()
    lab.agent("d1", 21, "-enable-script-checks", join=[11], create=["--env", f"DOCKER_HOST=tcp://{b.host}:8030"])
    lab.agent("d2", 22, "-enable-script-checks", join=[11])
    lab.agent("d3", 23, "-enable-script-checks", join=[11], create=["--env", f"DOCKER_HOST=tcp://{b.host}:8009"])
    for a in ("d1", "d2", "d3"):
        lab.ready(a)
    b.watch("d1", "d2", "d3")
    for a, some in (("d1", CASES), ("d2", ("exit-0",)), ("d3", ("exit-0",))):
        lab.say(f"== {a}, DOCKER_HOST " + {"d1": "answers", "d2": "not set, no socket", "d3": "refuses"}[a])
        since = time.time()
        for n in some:
            b.reg(a, n, {k: v for k, v in IT.items() if n != "no-timeout" or k != "Timeout"} | CASES[n])
        time.sleep(35 if a == "d1" else 8)
        for n in some:
            b.report(a, n)
        if a == "d1":
            shown = {}
            for m in seen:
                shown.setdefault((m["head"][0], m["body"]), m)
            for m in shown.values():
                lab.say(f"      docker: {json.dumps(m['head'])} {m['body']}")
        lab.logs(a, r"(?i)created docker|Check failed", since, since + 8)
    lab.say("== OS services over HTTP and in a file")
    b.reg("d1", "os-http", {"OSService": "sshd"} | IT)
    b.report("d1", "os-http")
    lab.agent("o1", 24, join=[11], files={"c.json": json.dumps({"check": {"id": "os1", "name": "os1", "os_service": "sshd", "interval": "2s"}})})
    time.sleep(10)
    for l in lab.output("o1")[-4:]:
        lab.say("   o1 says: " + l[:300])
    a = lab.get("o1", "/v1/agent/checks", timeout=5)
    lab.say(f"   checks of o1: {a}")
