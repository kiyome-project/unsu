#!/usr/bin/env python3
"""A4: kill -9 of an agent and what lies in its data directory (docs/protocol/agent.md 5). a4.py RUN
One server s1, one client agent c1 with services and checks over HTTP."""
import sys, threading, time
from lab import Lab, podman


def until_killed(lab, n, step, wait):
    """Calls step(0), step(1) ... until the agent is killed after `wait` seconds; how many were answered 200, and when the last."""
    done, last, stop = [], [0], threading.Event()

    def loop():
        i = 0
        while not stop.is_set():
            a = step(i)
            if a.code != 200:
                return
            done.append(i)
            last[0] = a.at + a.took
            i += 1
    t = threading.Thread(target=loop)
    t.start()
    time.sleep(wait)
    at = time.time()
    lab.signal(n, "KILL")
    stop.set()
    t.join()
    lab.say(f"   {len(done)} answers 200, the last {(last[0] - at) * 1000:.0f} ms after the command to kill")
    return len(done)


with Lab("a4", 87, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("c1")
    lab.files("c1", "/consul/data")
    put = lambda path, body=None, **kw: lab.do("c1", path, body, **kw)
    put("/v1/agent/service/register", {"ID": "web/1", "Name": "web", "Tags": ["a"], "Port": 80, "Check": {"TTL": "30s", "Status": "passing"}})
    put("/v1/agent/service/register", {"Name": "plain"})
    put("/v1/agent/service/register", {"Name": "kept-out", "Port": 1}, quiet=True)
    put("/v1/agent/service/deregister/kept-out")
    for c, ttl, status in (("t5-pass", "5s", "pass"), ("t30-pass", "30s", "pass"), ("t30-warn", "30s", "warn"), ("t30-fail", "30s", "fail"), ("t1h-pass", "1h", "pass"), ("t30-never", "30s", None), ("t3-ran-out", "3s", "pass")):
        put("/v1/agent/check/register", {"ID": c, "Name": c, "TTL": ttl})
        if status:
            put(f"/v1/agent/check/{status}/{c}?note=from-{status}")
    put("/v1/agent/check/register", {"ID": "t30-defined", "Name": "t30-defined", "TTL": "30s", "Status": "passing"})
    put("/v1/agent/check/register", {"ID": "tcp", "Name": "tcp", "TCP": "127.0.0.1:8500", "Interval": "10s"})
    put("/v1/agent/service/maintenance/plain?enable=true&reason=work")
    put("/v1/agent/maintenance?enable=true&reason=node-work")
    lab.watch("s1", "c1")
    lab.watch_agent("c1")
    time.sleep(12)
    lab.files("c1", "/consul/data", contents=True)
    for c in ("t30-pass", "t30-warn", "t30-fail", "t1h-pass"):
        put(f"/v1/agent/check/{c.split('-')[1]}/{c}?note=again")
    put("/v1/agent/check/pass/t5-pass?note=again")
    time.sleep(2)
    lab.signal("c1", "KILL", "2 s after the last beat of t30-*, down for 8 s")
    time.sleep(8)
    lab.start("c1")
    up = time.time()
    time.sleep(45)
    lab.logs("c1", r"agent: (Synced|Dereg|Check|Node info|started|.*expired)|missed TTL", up)
    lab.signal("c1", "KILL", "again, 45 s later, with nothing new")
    lab.start("c1")
    time.sleep(8)

    lab.say("=== writes until the kill")
    lab.quiet = True
    for wait in (0.5, 1, 1.5):
        n = until_killed(lab, "c1", lambda i: lab.get("c1", "/v1/agent/service/register", method="PUT", body={"Name": f"r{wait * 10:.0f}-{i}"}), wait)
        lab.start("c1")
        lab.ready("c1")
        have = {int(s.rsplit("-", 1)[1]) for s in lab.get("c1", "/v1/agent/services").json() if s.startswith(f"r{wait * 10:.0f}-")}
        lab.say(f"=== registrations, {n} answered: lost {sorted(set(range(n)) - have)}, there without an answer {sorted(have - set(range(n)))}")
        k = until_killed(lab, "c1", lambda i: lab.get("c1", f"/v1/agent/service/deregister/r{wait * 10:.0f}-{i}", method="PUT"), wait)
        lab.start("c1")
        lab.ready("c1")
        have = {int(s.rsplit("-", 1)[1]) for s in lab.get("c1", "/v1/agent/services").json() if s.startswith(f"r{wait * 10:.0f}-")}
        lab.say(f"=== deregistrations, {k} answered: back again {sorted(have & set(range(k)))}, gone without an answer {sorted(set(range(k, n)) - have)[:5]}")
        k = until_killed(lab, "c1", lambda i: lab.get("c1", "/v1/agent/check/update/t1h-pass", method="PUT", body={"Status": ["passing", "warning"][i % 2], "Output": f"beat {i}"}), wait)
        lab.start("c1")
        lab.ready("c1")
        c = lab.get("c1", "/v1/agent/checks").json()["t1h-pass"]
        lab.say(f"=== beats of t1h-pass, {k} answered (0 to {k - 1}): after the start {c['Status']} {c['Output']!r}")

    lab.say("=== damaged files")
    for i in range(4):
        put("/v1/agent/service/register", {"Name": f"d{i}"}, quiet=True)
        put("/v1/agent/check/register", {"Name": f"cd{i}", "TTL": "1h"}, quiet=True)
        put(f"/v1/agent/check/pass/cd{i}?note=fine", quiet=True)
    time.sleep(3)
    lab.quiet = False
    for d in ("services", "checks", "checks/state"):
        names = podman("exec", lab.pre + "c1", "sh", "-c", f"find /consul/data/{d} -maxdepth 1 -type f ! -name '*.tmp' | sort").split()
        half, empty = names[0], names[1]
        for f, how in ((half, "head -c 40"), (empty, "head -c 0")):
            what = podman("exec", lab.pre + "c1", "cat", f)
            lab.say(f"=== {how} of {f}: {what[:300]}")
            podman("exec", lab.pre + "c1", "sh", "-c", f"{how} {f} > /tmp/x && cat /tmp/x > {f}")
        podman("exec", lab.pre + "c1", "sh", "-c", f"echo garbage > /consul/data/{d}/stranger; cp {names[2]} {names[2]}.tmp; chown consul: /consul/data/{d}/*")
        lab.signal("c1", "KILL")
        at = time.time()
        lab.start("c1")
        time.sleep(15)
        lab.say(f"=== after 15 s: {podman('inspect', '-f', '{{.State.Status}} {{.State.ExitCode}}', lab.pre + 'c1').strip()}")
        lab.logs("c1", r"(service|check) (file|state)|Failed (to restore|decoding)|(Synced|Deregistered)", at)
        lab.files("c1", f"/consul/data/{d}")
