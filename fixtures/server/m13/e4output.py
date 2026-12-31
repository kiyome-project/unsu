"""E4d: check_output_max_size: seven agents with another value each, all with the same checks from a file, long outputs. Usage: e4output.py RUN"""
import json, re, subprocess, sys, time
from ops import Lab, ask, load, podman

RUN = sys.argv[1]
LONG = "seq -w 1 2500"  # 12500 bytes
S = lambda i, **m: {"id": i, "name": i, "args": ["sh", "-c", LONG], "interval": "2s"} | m
CHECKS = [S("script"), S("script-10", output_max_size=10), S("script-5000", output_max_size=5000), S("script-9000", output_max_size=9000), S("script-0", output_max_size=0),
          {"id": "http", "name": "http", "http": "http://127.0.0.1:8500/v1/agent/metrics", "interval": "2s"}, {"id": "http-10", "name": "http-10", "http": "http://127.0.0.1:8500/v1/agent/metrics", "interval": "2s", "output_max_size": 10},
          {"id": "ttl", "name": "ttl", "ttl": "1h"}, {"id": "ttl-10", "name": "ttl-10", "ttl": "1h", "output_max_size": 10}]
AGENTS = {"none": None, "v1": 1, "v100": 100, "v4096": 4096, "v5000": 5000, "v8000": 8000, "v0": 0, "minus": -1, "mib": 1048576, "huge": 2147483647}


def shape(o):
    return f"{len(o.encode())} bytes {o[:44]!r} ... {o[-14:]!r}"


with Lab("e4output", 155, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    names = list(AGENTS)
    for i in range(0, len(names), 6):
        for j, n in enumerate(names[i:i + 6]):
            v = AGENTS[n]
            lab.agent(n, 20 + i + j, join=[11], files={"c.json": json.dumps({"enable_script_checks": True, "checks": CHECKS} | ({} if v is None else {"check_output_max_size": v}))})
        time.sleep(7)
        for n in names[i:i + 6]:
            if podman("inspect", "-f", "{{.State.Running}}", lab.pre + n).strip() != "true":
                lab.say(f"=== check_output_max_size {AGENTS[n]}: ended, {podman('inspect', '-f', 'exit code {{.State.ExitCode}}, killed for its memory (1 GiB): {{.State.OOMKilled}}', lab.pre + n).strip()}; {(lab.output(n) or [''])[-1][:200]}")
                continue
            lab.say(f"=== check_output_max_size {AGENTS[n]}")
            for c in ("ttl", "ttl-10"):
                a = lab.get(n, f"/v1/agent/check/update/{c}", method="PUT", body={"Status": "passing", "Output": "".join(f"{x:04}\n" for x in range(1, 2501))})
                if a.code != 200:
                    lab.say(f"   update {c}: {a}")
            for m in (10, 6000, 0, -1):
                a = lab.get(n, "/v1/agent/check/register", method="PUT", body={"Name": f"api{m}", "Args": ["sh", "-c", LONG], "Interval": "2s", "OutputMaxSize": m})
                lab.say(f"   registered over HTTP with OutputMaxSize {m}: {a}")
            time.sleep(4)
            if podman("inspect", "-f", "{{.State.Running}}", lab.pre + n).strip() != "true":
                lab.say(f"   {n} (1 GiB of memory) has ended, {podman('inspect', '-f', 'exit code {{.State.ExitCode}}, killed for its memory: {{.State.OOMKilled}}', lab.pre + n).strip()}")
                continue
            lab.say(f"   DebugConfig.CheckOutputMaxSize {lab.get(n, '/v1/agent/self').json()['DebugConfig'].get('CheckOutputMaxSize')}")
            for k, c in sorted(lab.get(n, "/v1/agent/checks").json().items()):
                lab.say(f"   {k:12} {c['Status']}: {shape(c['Output'])}")
            lab.logs(n, r"(?i)output.?max")
        if i == 0:
            n = "v100"
            lab.say("=== a reload of v100 with 50")
            lab.put(n, "c.json", json.dumps({"enable_script_checks": True, "checks": CHECKS, "check_output_max_size": 50}))
            ask(lab, n, "PUT", "/v1/agent/reload")
            time.sleep(5)
            for k, c in sorted(lab.get(n, "/v1/agent/checks").json().items()):
                lab.say(f"   {k:12} {c['Status']}: {shape(c['Output'])}")
            lab.say("=== discard_check_output with it")
            lab.put(n, "c.json", json.dumps({"enable_script_checks": True, "checks": CHECKS, "check_output_max_size": 50, "discard_check_output": True}))
            ask(lab, n, "PUT", "/v1/agent/reload")
            time.sleep(5)
            lab.say(f"   { {k: len(c['Output']) for k, c in sorted(lab.get(n, '/v1/agent/checks').json().items())} }")
        for n in names[i:i + 6]:
            podman("rm", "-f", "-v", "-t", "0", lab.pre + n)
    lab.say("=== a check in a file with a negative output_max_size, and the key with a text")
    for i, (n, c) in enumerate({"neg": {"checks": [S("x", output_max_size=-1)]}, "text": {"check_output_max_size": "4k"}}.items()):
        lab.agent(n, 40 + i, join=[11], files={"c.json": json.dumps({"enable_script_checks": True} | c)})
        time.sleep(3)
        lab.say(f"   {n}: running {podman('inspect', '-f', '{{.State.Running}}', lab.pre + n).strip()}: " + " | ".join(l for l in lab.output(n) if "==>" in l or "error" in l.lower() or "output" in l.lower())[:500])
