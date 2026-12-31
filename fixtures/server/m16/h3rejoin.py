#!/usr/bin/env python3
"""H3: rejoin_after_leave (docs/protocol/agent.md 9.1). h3rejoin.py RUN
s1 bootstraps. c1 (client) and s2 (server) have the key, c2 and s3 do not. None has retry_join: they join once over HTTP, leave in each way and start again."""
import json, os, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../m9")
from lab import Lab, podman  # noqa: E402

LOG = r"(?i)re-?join|snapshot|Attempting|no (known )?(peers|servers)|leave|Failed to (join|re-join)"


def alive(lab, n):
    a = lab.get(n, "/v1/agent/members", timeout=3)
    return sorted(m["Name"] for m in a.json() if m["Status"] == 1) if a.code == 200 else None


def events(lab, n):
    a = lab.get(n, "/v1/event/list", timeout=3)
    return [e["Name"] for e in a.json()] if a.code == 200 else None


def until(lab, n, want, secs):
    """Notes each change of the members that n sees as alive, until `want` is among them."""
    old, end = None, time.time() + secs
    while time.time() < end:
        now = alive(lab, n)
        if now != old:
            lab.say(f"   {n} sees alive: {now}")
        old = now
        if now and want in now:
            return True
        time.sleep(0.1)
    lab.say(f"   {n}: after {secs} s still without {want}")
    return False


def round_(lab, n, how, key=None, count=[0], lock=threading.Lock()):
    """One leave and one start; key: rejoin_after_leave is changed to this between the two."""
    with lock:
        count[0] += 1
        i = count[0]
    lab.say(f"=== {n}: {how}" + ("" if key is None else f", and rejoin_after_leave is {key} at the next start"))
    lab.do("s1", f"/v1/event/fire/before-{i}", quiet=True)
    time.sleep(3)
    lab.say(f"   {n} lists the events {events(lab, n)}")
    if how == "consul leave":
        r = podman("exec", lab.pre + n, "consul", "leave", check=False).strip()
        lab.say(f"   the command says {r!r}, exit code of the agent {podman('wait', lab.pre + n).strip()}")
    else:
        lab.signal(n, how)
    time.sleep(2)
    lab.say(f"   s1 has {n} as {[m['Status'] for m in lab.get('s1', '/v1/agent/members').json() if m['Name'] == n]} (1 alive, 3 left, 4 failed)")
    podman("cp", f"{lab.pre}{n}:/consul/data/serf/local.snapshot", f"/tmp/.{lab.pre}{n}.snap")
    with open(f"/tmp/.{lab.pre}{n}.snap") as f:
        lab.say(f"   {n}'s local.snapshot: {f.read().splitlines()[-8:]}")
    os.unlink(f"/tmp/.{lab.pre}{n}.snap")
    lab.do("s1", f"/v1/event/fire/away-{i}", quiet=True)
    if key is not None:
        lab.put(n, "x.json", json.dumps({"rejoin_after_leave": key}))
    time.sleep(3)
    at = time.time()
    lab.start(n)
    ok = until(lab, n, "s1", 45)
    lab.logs(n, LOG, at)
    if not ok:
        lab.do(n, f"/v1/agent/join/{lab.agents['s1']}")
        until(lab, n, "s1", 20)
    else:
        time.sleep(3)
    lab.say(f"   {n} lists the events {events(lab, n)}")
    time.sleep(3)


with Lab("h3rejoin", 163, sys.argv[1]) as lab:
    conf = lambda **k: {"x.json": json.dumps(k)}
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("s2", 12, server=True, files=conf(rejoin_after_leave=True))
    lab.agent("s3", 13, server=True)
    lab.agent("c1", 21, files=conf(rejoin_after_leave=True))
    lab.agent("c2", 22)
    lab.ready("s1")
    for n in ("s2", "s3", "c1", "c2"):
        while alive(lab, n) is None:
            time.sleep(0.2)
        lab.do(n, f"/v1/agent/join/{lab.agents['s1']}")
        lab.ready(n)
    time.sleep(12)
    lab.say(f"load {os.getloadavg()[0]:.0f}")
    todo = {"c1": [("TERM",), ("consul leave",), ("KILL",), ("TERM", False)], "c2": [("TERM",), ("consul leave",), ("KILL",), ("TERM", True)]}
    ts = [threading.Thread(target=lambda n=n: [round_(lab, n, *x) for x in todo[n]]) for n in todo]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    # one server after the other: each leave changes the quorum
    for n in ("s2", "s3"):
        round_(lab, n, "TERM")
        round_(lab, n, "consul leave")
        lab.say(f"   the servers of Raft: " + str([(x["Node"], x["Voter"]) for x in lab.get("s1", "/v1/operator/raft/configuration").json()["Servers"]]))
    lab.say(f"load {os.getloadavg()[0]:.0f}")
