#!/usr/bin/env python3
"""A1: when an agent syncs, and in which requests (docs/protocol/agent.md 2). a1.py RUN, 55 minutes
One server s1 and three client agents with check_update_interval of 5m (the default), 10s and 0s. First changes over HTTP, then beats
with a new output, then the full syncs with 4, 128, 129 and 257 members (fake.py), then the tries without the server."""
import json, subprocess, sys, threading, time
from lab import HERE, Lab

MIN = 60
with Lab("a1", 89, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    clients = {"c1": None, "c2": "10s", "c3": "0s"}
    for i, (n, interval) in enumerate(clients.items()):
        lab.agent(n, 21 + i, *(["-hcl", f'check_update_interval = "{interval}"'] if interval else []), join=[11])
    for n in clients:
        lab.ready(n)
    time.sleep(5)
    lab.rpc(lab.t0, "c1", brief=False)

    def step(title, *requests):
        """The requests one after the other, and every call within 2 s."""
        lab.say(f"=== {title}")
        at = time.time()
        for path, body in requests:
            a = lab.do("c1", path, body, quiet=True)
        lab.say(f"   the last answer {a.code}", a.at + a.took)
        time.sleep(2)
        lab.rpc(at, "c1")

    reg, chk = "/v1/agent/service/register", "/v1/agent/check/"
    one, two = {"TTL": "1h"}, [{"CheckID": "k1", "TTL": "1h"}, {"CheckID": "k2", "TTL": "1h", "Status": "passing"}]
    step("a service without a check", (reg, {"Name": "bare"}))
    step("the same again", (reg, {"Name": "bare"}))
    step("a service with a check", (reg, {"Name": "one", "Check": one}))
    step("the same again", (reg, {"Name": "one", "Check": one}))
    step("another port", (reg, {"Name": "one", "Port": 1, "Check": one}))
    step("a service with two checks", (reg, {"Name": "two", "Checks": two}))
    step("another port and another check", (reg, {"Name": "two", "Port": 1, "Checks": [two[0], two[1] | {"Notes": "x"}]}))
    step("a status", (chk + "pass/k1", None))
    step("the same status and output again", (chk + "pass/k1", None))
    step("a new output with a new status", (chk + "warn/k1?note=w", None))
    step("a check of a service that is there", (chk + "register", {"Name": "k3", "ServiceID": "bare", "TTL": "1h"}))
    step("a check of the node", (chk + "register", {"Name": "k4", "TTL": "1h"}))
    step("three requests at once", (reg, {"Name": "x1", "Check": one}), (reg, {"Name": "x2", "Check": one}), (chk + "pass/service:x1", None))
    step("maintenance of a service", ("/v1/agent/service/maintenance/one?enable=true", None))
    step("a check goes", (chk + "deregister/k4", None))
    step("a service with two checks goes", ("/v1/agent/service/deregister/two", None))

    lab.say("=== a beat every second with a new output and the same status, for 11 min; the calls and the outputs in them")
    for n in clients:
        lab.do(n, chk + "register", {"Name": "beat", "TTL": "1h", "Status": "passing"})
    start = time.time()

    def beats():
        for i in range(11 * MIN):
            for n in clients:
                lab.get(n, f"{chk}pass/beat?note=beat-{i}", method="PUT")
            time.sleep(max(0, start + i + 1 - time.time()))
    t = threading.Thread(target=beats)
    t.start()

    def syncs(since):
        for n in clients:
            at = [m["at"] for m in lab.events if m["kind"] == "call" and m["from"] == n and m["method"] == "Catalog.NodeServiceList" and m["at"] >= since]
            lab.say(f"   seconds between the full syncs of {n}: " + ", ".join(f"{b - a:.1f}" for a, b in zip(at, at[1:])))

    t.join()
    lab.say(f"   c3 sent {sum(m['kind'] == 'reply' and m['from'] == 'c3' and m['sent'] >= start and m['method'] == 'Catalog.Register' for m in lab.events)} registrations")
    for n in ("c1", "c2"):
        lab.rpc(start, n, skip=("Operator.FeatureGateGet", "Coordinate.Update", "Status.Ping", "Health.NodeChecks", "Catalog.NodeServiceList"))
    lab.say("=== 4 members")
    syncs(lab.t0)
    fake = None
    for total, minutes in ((128, 9), (129, 11), (257, 16)):
        if fake:
            subprocess.run(["pkill", "-f", f"^python3 -B {HERE}/fake.py {lab.p}1 "])
        since = time.time()
        fake = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/fake.py", lab.p + "1", "9301", json.dumps({"build": "2.1.1:294ca169", "dc": "dc1", "role": "node",
                                "segment": "", "vsn": "2", "vsn_max": "3", "vsn_min": "2"}), str(total - 4), *(f"{lab.agents[n]}:8301" for n in lab.agents)], stderr=subprocess.DEVNULL)
        time.sleep(30)
        lab.say(f"=== {total} members: seen as alive by " + ", ".join(f"{n} {sum(m['Status'] == 1 for m in lab.get(n, '/v1/agent/members').json())}" for n in lab.agents))
        time.sleep(minutes * MIN - 30)
        lab.say(f"=== at the end: " + ", ".join(f"{n} {sum(m['Status'] == 1 for m in lab.get(n, '/v1/agent/members').json())}" for n in lab.agents))
        syncs(since)
    subprocess.run(["pkill", "-f", f"^python3 -B {HERE}/fake.py {lab.p}1 "])
    lab.say("=== the server is gone: the tries of a full sync")
    down = time.time()
    lab.signal("s1", "KILL")
    time.sleep(6 * MIN)
    for n in clients:
        lab.logs(n, r"anti_entropy", down)
