"""E4c: a reload and checks that have a result. One server, c1 with checks from a file, whose HTTP check asks c1 itself, so that its log has the time of each run.
After each reload: what the agent and the catalog show, what c1 sent, the runs. Usage: e4reload.py RUN"""
import copy, json, re, sys, time
from ops import Lab, ask, load, podman

RUN = sys.argv[1]
URL = "http://127.0.0.1:8500/v1/status/leader"
FILE = {"services": [{"name": "web", "port": 1, "tags": ["a"], "checks": [
            {"id": "ttl", "name": "ttl", "ttl": "20m", "notes": "n1"},
            {"id": "http", "name": "http", "http": URL + "?http", "interval": "4s", "notes": "n1"},
            {"id": "crit", "name": "crit", "ttl": "20m"}]},
            {"name": "noid", "port": 3, "check": {"ttl": "20m"}}],
        "checks": [{"id": "node-ttl", "name": "node-ttl", "ttl": "20m"}, {"id": "born", "name": "born", "ttl": "20m", "status": "passing"}, {"id": "short", "name": "short", "ttl": "15s"}]}

with Lab("e4reload", 154, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 31, join=[11], files={"f.json": json.dumps(FILE)})
    for n in ("s1", "c1"):
        lab.ready(n)
    lab.do("c1", "/v1/agent/service/register", {"Name": "byhand", "ID": "byhand", "Port": 5, "Check": {"CheckID": "hand", "TTL": "20m"}})
    lab.do("c1", "/v1/agent/service/register", {"Name": "byhand2", "ID": "byhand2", "Port": 6, "Tags": ["hand"], "Meta": {"from": "hand"}, "Check": {"CheckID": "hand2", "TTL": "20m"}})
    for i, s in (("ttl", "pass"), ("crit", "fail"), ("service:noid", "warn"), ("node-ttl", "pass"), ("hand", "pass"), ("hand2", "pass"), ("born", "warn"), ("short", "pass")):
        lab.do("c1", f"/v1/agent/check/{s}/{i}?note=said-{i}", quiet=True)
    time.sleep(6)
    lab.watch_agent("c1")
    lab.watch("s1", "c1")
    time.sleep(1)

    old, last = {}, [time.time() - 9]

    def note(what, line):
        if old.get(what) != line:
            lab.say("   " + line)
        old[what] = line

    def state(text):
        """Each check and service at the agent, and in the catalog with its interval and indexes; only what is not as it was the last time."""
        a, s = lab.get("c1", "/v1/agent/checks").json(), lab.get("c1", "/v1/agent/services").json()
        c = {x["CheckID"]: x for x in lab.get("s1", "/v1/health/node/c1").json()}
        cs = {x["ID"]: x for x in lab.get("s1", "/v1/catalog/node-services/c1").json()["Services"]}
        lab.say(f"   -- {text}")
        for i, x in sorted(a.items()):
            y = c.get(i)
            note(i, f"{i:13} {x['Status']:9} {x['Output'][:46]!r:50} notes {x['Notes']!r}, {x['Interval']} {x['Type']}; catalog: " + (f"{y['Status']} {y['Output'][:46]!r}, {y['Interval']}, {y['CreateIndex']}/{y['ModifyIndex']}" if y else "not there"))
        for i, x in sorted(s.items()):
            note("service " + i, f"service {i:8} port {x['Port']} tags {x['Tags']} meta {x['Meta']}; catalog: " + (f"port {cs[i]['Port']}, {cs[i]['CreateIndex']}/{cs[i]['ModifyIndex']}" if i in cs else "not there"))

    def reload(text, change=lambda f: None, wait=9):
        lab.say(f"=== {text}")
        f = copy.deepcopy(FILE)
        change(f)
        lab.put("c1", "f.json", json.dumps(f))
        t = time.time()
        a = ask(lab, "c1", "PUT", "/v1/agent/reload")
        time.sleep(1.5)
        lab.rpc(t, "c1")
        state("1.5 s after")
        time.sleep(wait - 1.5)
        lab.logs("c1", r"Request finished.*status/leader\?http", since=last[0])
        last[0] = time.time()
        lab.say(f"   the runs of `http` above; the reload was at {t - lab.t0:.3f}")
        return a

    web = lambda f: f["services"][0]
    state("before")
    reload("the same file")
    reload("the same file again")
    reload("another notes", lambda f: [c.update(notes="n2") for c in web(f)["checks"]])
    reload("another interval and TTL", lambda f: (web(f)["checks"][1].update(interval="3s"), web(f)["checks"][0].update(ttl="30m")))
    reload("the same file as at first")
    reload("another URL", lambda f: web(f)["checks"][1].update(http=URL + "?http&2"))
    reload("the ttl check becomes an HTTP check with the same ID", lambda f: web(f)["checks"].__setitem__(0, {"id": "ttl", "name": "ttl", "http": URL + "?other", "interval": "5s"}))
    reload("back")
    lab.do("c1", "/v1/agent/check/pass/ttl?note=said-ttl")
    reload("the service has another port and tag, the checks are the same", lambda f: web(f).update(port=2, tags=["b"]))
    reload("the check goes to another service", lambda f: (web(f)["checks"].pop(0), f["services"][1].update(check=None, checks=[{"id": "ttl", "name": "ttl", "ttl": "20m"}])))
    reload("a definition with `status` critical for a check that is passing", lambda f: f["checks"][0].update(status="critical"))
    reload("a check goes from the file", lambda f: f["checks"].pop(0), wait=2)
    reload("and comes back", wait=2)

    lab.say("=== how long does a TTL live that was passing before the reload: `short` has 15 s")
    lab.do("c1", "/v1/agent/check/pass/short?note=beat")
    t = time.time()
    time.sleep(8)
    reload("the same file, 8 s after the beat", wait=2)
    while lab.get("c1", "/v1/agent/checks").json()["short"]["Status"] != "critical":
        time.sleep(0.05)
    lab.say(f"   short is critical {time.time() - t:.1f} s after its beat: {lab.get('c1', '/v1/agent/checks').json()['short']['Output']!r}")
    reload("the same file, `short` is critical by expiry", wait=2)

    lab.say("=== a service that was registered over HTTP and is now in the file too, with other fields")
    both = lambda f: f["services"].append({"name": "byhand2", "id": "byhand2", "port": 66, "tags": ["file"], "checks": [{"id": "hand2", "name": "of the file", "ttl": "20m"}]})
    reload("byhand2 in the file", both, wait=3)
    lab.files("c1", "/consul/data/services /consul/data/checks")
    reload("byhand2 in the file, once more", both, wait=2)
    reload("byhand2 gone from the file", wait=3)
    lab.files("c1", "/consul/data/services /consul/data/checks")
    lab.say("=== a service of the file is registered over HTTP, then a reload")
    lab.do("c1", "/v1/agent/service/register", {"Name": "web", "ID": "web", "Port": 99, "Tags": ["http"]})
    time.sleep(1)
    state("after the registration")
    reload("the same file", wait=3)
    lab.files("c1", "/consul/data/services /consul/data/checks", contents=True)
    reload("web gone from the file", lambda f: f["services"].pop(0), wait=3)
    lab.say("=== a service of the file is taken away over HTTP, then a reload")
    reload("the same file", wait=2)
    lab.do("c1", "/v1/agent/service/deregister/noid")
    time.sleep(1)
    reload("the same file", wait=2)
    lab.say("=== maintenance of a service and of the node over a reload")
    lab.do("c1", "/v1/agent/service/maintenance/web?enable=true&reason=why")
    lab.do("c1", "/v1/agent/maintenance?enable=true&reason=whynode")
    reload("the same file", wait=2)
