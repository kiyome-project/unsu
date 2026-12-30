#!/usr/bin/env python3
"""A8: SIGHUP, SIGTERM and SIGINT to a client agent, and `PUT /v1/agent/leave` (docs/protocol/agent.md 9). a8.py RUN
c1 has the defaults, c2 `leave_on_terminate` false and `skip_leave_on_interrupt` true. Both have a service and a TTL check over
HTTP and a service with a token in a file. After each end the catalog is watched for 20 s, then the agent starts again."""
import json, sys, time
from lab import Lab

SVC = lambda name, **kw: json.dumps({"service": {"name": name, "check": {"ttl": "1h", "status": "passing"}} | kw})

with Lab("a8", 93, sys.argv[1]) as lab:
    def logs(n, since):
        lab.logs(n, r"^\[(?!DEBUG).*|.*(leav|left|shutdown)", since)

    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    turned = {"leave_on_terminate": False, "skip_leave_on_interrupt": True}
    for i, (n, conf) in enumerate({"c1": {}, "c2": turned}.items()):
        lab.agent(n, 21 + i, join=[11], files={"own.json": json.dumps(conf), "file.json": SVC("file", token="not-a-secret")})
        lab.ready(n)
        lab.do(n, "/v1/agent/service/register", {"Name": "http", "Check": {"TTL": "1h"}})
        lab.do(n, "/v1/agent/check/pass/service:http?note=beaten")
        a = lab.get(n, "/v1/agent/self").json()["DebugConfig"]
        lab.say(f"   {n}: " + ", ".join(f"{k} {a[k]}" for k in ("LeaveOnTerm", "SkipLeaveOnInt", "LeaveDrainTime")))
        lab.watch("s1", n)
    time.sleep(3)
    lab.rpc(0, "c1", brief=False)

    def hup(title, name, text):
        at = time.time()
        lab.put("c1", name, text)
        lab.signal("c1", "HUP", title)
        time.sleep(4)
        lab.rpc(at, "c1")
        logs("c1", at)
    hup("one more service in a new file", "new.json", SVC("new"))
    hup("the service of the first file has a port now", "file.json", SVC("file", port=5))
    hup("a file that cannot be read", "new.json", "{")
    hup("the file is empty of services", "new.json", "{}")
    hup("bind address changed", "new.json", '{"node_name": "other"}')
    lab.put("c1", "new.json", "{}")

    def end(n, sig, text=None):
        at = time.time()
        if sig == "leave":
            lab.do(n, "/v1/agent/leave")
            lab.say(f"   {n} has ended, exit code " + __import__("lab").podman("wait", lab.pre + n).strip())
        else:
            lab.signal(n, sig, text)
        lab.say(f"      {n} took {time.time() - at:.1f} s")
        time.sleep(20)
        lab.rpc(at, n)
        logs(n, at)
        lab.logs("s1", r"serf.lan: serf: Event|leader: |deregister", at)
        for m in lab.get("s1", "/v1/agent/members").json():
            lab.say(f"      member {m['Name']}: status {m['Status']}")
        lab.say("      nodes of the catalog: " + ", ".join(x["Node"] for x in lab.get("s1", "/v1/catalog/nodes").json()))
        at = time.time()
        lab.start(n)
        time.sleep(15)
        lab.rpc(at, n)
    for how in ("TERM", "INT", "leave"):
        end("c1", how)
    end("c2", "TERM")
    end("c2", "INT")
    lab.signal("s1", "KILL")
    time.sleep(10)
    for n in ("c1", "c2"):
        at = time.time()
        lab.signal(n, "TERM", "no server is left")
        lab.say(f"      {n} took {time.time() - at:.1f} s")
        logs(n, at)
