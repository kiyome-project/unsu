#!/usr/bin/env python3
"""C2: script checks that are not switched on (docs/protocol/checks.md 6.4). c2off.py RUN, 1 minute"""
import json, sys, time

from bench import Bench, Lab

SCRIPT = {"id": "f1", "name": "f1", "args": ["sh", "-c", "echo from a file"], "interval": "2s"}
FILE = {"c.json": json.dumps({"check": SCRIPT})}
SVC = {"c.json": json.dumps({"service": {"name": "web", "check": SCRIPT}})}
DOCKER = {"c.json": json.dumps({"check": {"id": "d1", "name": "d1", "docker_container_id": "abc", "args": ["true"], "interval": "2s"}})}
on = lambda **m: {"on.json": json.dumps(m)}
AGENTS = [  # name, arguments, files
    ("none", [], {}), ("local", ["-enable-local-script-checks"], FILE), ("all", ["-enable-script-checks"], FILE), ("key-all", [], on(enable_script_checks=True) | FILE), ("key-local", [], on(enable_local_script_checks=True) | SVC),
    ("both", ["-enable-script-checks", "-enable-local-script-checks"], FILE), ("off", ["-enable-script-checks=false"], {}),
    ("file-only", [], FILE), ("file-svc", [], SVC), ("file-docker", [], DOCKER), ("os-file", [], {"c.json": json.dumps({"check": {"id": "os1", "name": "os1", "os_service": "sshd", "interval": "2s"}})}),
    ("local-docker", ["-enable-local-script-checks"], DOCKER)]
HTTP = {"script": ("/v1/agent/check/register", {"Name": "h1", "ScriptArgs": ["true"], "Interval": "2s"}), "args": ("/v1/agent/check/register", {"Name": "h2", "Args": ["true"], "Interval": "2s"}),
        "docker": ("/v1/agent/check/register", {"Name": "h3", "DockerContainerID": "x", "ScriptArgs": ["true"], "Interval": "2s"}), "docker, no script": ("/v1/agent/check/register", {"Name": "h3b", "DockerContainerID": "x", "Interval": "2s"}),
        "service": ("/v1/agent/service/register", {"Name": "s1", "Check": {"ScriptArgs": ["true"], "Interval": "2s"}}), "service, second check": ("/v1/agent/service/register", {"Name": "s2", "Checks": [{"TTL": "10s"}, {"ScriptArgs": ["true"], "Interval": "2s"}]}),
        "no interval": ("/v1/agent/check/register", {"Name": "h4", "ScriptArgs": ["true"]}), "script and TTL": ("/v1/agent/check/register", {"Name": "h5", "ScriptArgs": ["true"], "TTL": "10s"}), "unknown service": ("/v1/agent/check/register", {"Name": "h6", "ServiceID": "nope", "ScriptArgs": ["true"], "Interval": "2s"}),
        "os service": ("/v1/agent/check/register", {"Name": "h7", "OSService": "x", "Interval": "2s"}), "empty args": ("/v1/agent/check/register", {"Name": "h8", "ScriptArgs": [], "Interval": "2s"}),
        "http": ("/v1/agent/check/register", {"Name": "h9", "HTTP": "http://x", "Interval": "2s"})}

with Lab("c2off", 139, sys.argv[1]) as lab:
    from bench import podman
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    for i, (n, args, files) in enumerate(AGENTS):
        lab.agent(n, 21 + i, *args, join=[11], files=files)
        lab.say(f"## {n}: {' '.join(args)} {files}")
        for _ in range(100):
            state = podman("inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", lab.pre + n).split()
            if state[0] == "exited" or lab.get(n, "/v1/agent/checks", timeout=2).code == 200:
                break
            time.sleep(0.1)
        if state[0] == "exited":
            lab.say(f"   it ends with code {state[1]}")
            for l in lab.output(n)[-4:]:
                lab.say("   | " + l[:300])
        else:
            for text, (path, body) in HTTP.items():
                lab.say(f"   {text}: {json.dumps(body)} -> {lab.get(n, path, method='PUT', body=body)}")
            time.sleep(4)
            for k, c in sorted(lab.get(n, "/v1/agent/checks").json().items()):
                lab.say(f"   check {k}: {c['Status']} {c['Output'][:200]!r} type {c['Type']!r}")
            lab.say("   services: " + " ".join(sorted(lab.get(n, "/v1/agent/services").json())))
            for l in dict.fromkeys(l[25:] for l in lab.output(n) if "WARN" in l and "script" in l.lower()):
                lab.say("   | " + l[:400])
        podman("rm", "-f", "-v", "-t", "0", lab.pre + n)
