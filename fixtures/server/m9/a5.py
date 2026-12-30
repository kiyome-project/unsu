#!/usr/bin/env python3
"""A5: services and checks in the configuration (docs/protocol/agent.md 6). a5.py RUN
First one client agent for each set of files, without a server: does it start, and what does it have. Then c1 with a server: the
same ID in a file and over HTTP, files that change between restarts."""
import json, re, sys, time
from lab import Lab, full, podman

W = {"name": "web", "port": 80}
TTL = {"ttl": "1h"}
CASES = {
    "one service, one check of the node": {"a.json": {"service": W | {"check": TTL}, "check": {"name": "node", "ttl": "1h", "status": "passing"}}},
    "service and services in one file": {"a.json": {"service": W, "services": [{"name": "x"}, {"name": "y"}]}},
    "the same ID in service and services": {"a.json": {"service": W, "services": [W | {"port": 81}]}},
    "the same ID twice in services": {"a.json": {"services": [W, W | {"port": 81}]}},
    "the same ID in two files": {"a.json": {"service": W}, "b.json": {"service": W | {"port": 81}}},
    "the same in two files, not a field differs": {"a.json": {"service": W}, "b.json": {"service": W}},
    "service in two files, other IDs": {"a.json": {"service": W}, "b.json": {"service": {"name": "web", "id": "w2"}}},
    "two service blocks in one HCL file": {"a.hcl": 'service { name = "x" }\nservice { name = "y" }'},
    "HCL, the same ID in two blocks": {"a.hcl": 'service {\n id = "x"\n name = "x"\n}\nservice {\n id = "x"\n name = "y"\n}'},
    "the same check ID in two files": {"a.json": {"check": {"id": "k", "name": "one", "ttl": "1h"}}, "b.json": {"check": {"id": "k", "name": "two", "ttl": "1h"}}},
    "the same check ID, in a service and alone": {"a.json": {"service": W | {"check": {"id": "k", "ttl": "1h"}}, "check": {"id": "k", "name": "two", "ttl": "1h"}}},
    "a check with service_id": {"a.json": {"service": W | {"id": "w1", "tags": ["t"]}, "check": {"name": "k", "service_id": "w1", "ttl": "1h"}}},
    "a check with service_id, the service in a later file": {"a.json": {"check": {"name": "k", "service_id": "web", "ttl": "1h"}}, "b.json": {"service": W}},
    "a check with an unknown service_id": {"a.json": {"check": {"name": "k", "service_id": "nope", "ttl": "1h"}}},
    "check and checks in a service": {"a.json": {"service": W | {"check": TTL, "checks": [TTL, {"name": "n", "ttl": "1h"}]}}},
    "ports": {"a.json": {"service": {"name": "web", "ports": [{"name": "http", "port": 80, "default": True}, {"name": "admin", "port": 81}]}}},
    "ports without a default": {"a.json": {"service": {"name": "web", "ports": [{"name": "http", "port": 80}]}}},
    "port and ports": {"a.json": {"service": W | {"ports": [{"name": "http", "port": 80, "default": True}]}}},
    "a service without a name": {"a.json": {"service": {"port": 80}}},
    "a service with id only": {"a.json": {"service": {"id": "x"}}},
    "address 0.0.0.0": {"a.json": {"service": W | {"address": "0.0.0.0"}}},
    "a bad meta key": {"a.json": {"service": W | {"meta": {"a b": "x"}}}},
    "weights -1": {"a.json": {"service": W | {"weights": {"passing": -1, "warning": 1}}}},
    "weights empty": {"a.json": {"service": W | {"weights": {}}}},
    "an unknown key in a service": {"a.json": {"service": W | {"nope": 1}}},
    "keys of the HTTP API": {"a.json": {"service": {"Name": "web", "Port": 80, "EnableTagOverride": True, "Check": {"TTL": "1h", "DeregisterCriticalServiceAfter": "5m"}}}},
    "a check without a kind": {"a.json": {"check": {"name": "k"}}},
    "a check without a name": {"a.json": {"check": {"ttl": "1h"}}},
    "a check with a bad status": {"a.json": {"check": {"name": "k", "ttl": "1h", "status": "good"}}},
    "a bad check in a service": {"a.json": {"service": W | {"check": {"interval": "10s"}}}},
    "a script check, not enabled": {"a.json": {"check": {"name": "k", "args": ["true"], "interval": "10s"}}},
    "a script check, enabled": {"a.json": {"enable_local_script_checks": True, "check": {"name": "k", "args": ["true"], "interval": "10s"}}},
    "a service named consul": {"a.json": {"service": {"name": "consul", "port": 1}}},
    "a bad service after a good one": {"a.json": {"service": W}, "b.json": {"service": {"name": "bad", "address": "0.0.0.0"}}},
}


def text(files):
    return {n: t if isinstance(t, str) else json.dumps(t) for n, t in files.items()}


with Lab("a5", 91, sys.argv[1]) as lab:
    def has(n):
        for kind in ("services", "checks"):
            for i, v in sorted(lab.get(n, f"/v1/agent/{kind}").json().items()):
                lab.say(f"      {kind[:-1]} {i}: " + json.dumps(full({k: x for k, x in v.items() if k not in ("Node", "CheckID", "ID", "Datacenter")}), sort_keys=True))

    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    for i, (title, files) in enumerate(CASES.items()):
        n = f"f{i}"
        lab.say(f"=== {title}: " + "; ".join(f"{f}: {t}" for f, t in text(files).items()))
        lab.agent(n, 100 + i, files=text(files))
        end = time.time() + 15
        while time.time() < end:
            if podman("inspect", "-f", "{{.State.Status}}", lab.pre + n).strip() == "exited":
                lab.say(f"   it does not start: exit code {podman('inspect', '-f', '{{.State.ExitCode}}', lab.pre + n).strip()}")
                break
            if lab.get(n, "/v1/agent/services", timeout=2).code == 200:
                lab.say("   it runs")
                has(n)
                break
            time.sleep(0.1)
        for l in lab.output(n):
            if re.search(r"(?i)==>|error|\bWARN|invalid", l) and not re.search(r"Consul agent running|Log data|\[core\]|No servers|No known|updates|starting server|systemd|bootstrap", l):
                lab.say("      | " + re.sub(r"^\S+Z? +(?=\[)", "", l)[:400])
        podman("rm", "-f", "-v", "-t", "0", lab.pre + n)

    lab.say("=== a file and HTTP")
    file = {"service": {"name": "web", "port": 1, "check": {"ttl": "1h", "status": "passing"}}, "services": [{"name": "no-status", "check": {"ttl": "1h"}}],
            "checks": [{"name": "node", "ttl": "1h"}, {"name": "node-status", "ttl": "1h", "status": "passing"}]}
    lab.agent("c1", 21, join=[11], files=text({"a.json": file}))
    lab.ready("c1")
    lab.watch("s1", "c1")
    has("c1")
    lab.files("c1", "/consul/data", contents=False)

    def again(title, new=None, remove=None):
        lab.say(f"=== {title}")
        if new:
            lab.put("c1", new[0], json.dumps(new[1]))
        if remove:
            podman("exec", lab.pre + "c1", "rm", "/consul/config/" + remove)
        lab.signal("c1", "KILL")
        lab.start("c1")
        at = time.time()
        time.sleep(4)
        has("c1")
        lab.logs("c1", r"(WARN|ERROR).*(service|check)|Deregistered", at)

    lab.do("c1", "/v1/agent/check/warn/service:web?note=beaten")
    lab.do("c1", "/v1/agent/service/register", {"Name": "http-status", "Check": {"TTL": "1h", "Status": "passing"}})
    for c in ("service:no-status", "node", "node-status", "service:http-status"):
        lab.do("c1", f"/v1/agent/check/warn/{c}?note=beaten")
    lab.files("c1", "/consul/data", contents=True)
    again("a restart: the statuses of checks from a file")
    lab.do("c1", "/v1/agent/service/register", {"Name": "web", "Port": 2, "Check": {"TTL": "2h"}})
    lab.do("c1", "/v1/agent/service/deregister/http-status")
    again("the service of the file was registered over HTTP with port 2, then a restart")
    lab.do("c1", "/v1/agent/service/deregister/web")
    has("c1")
    again("it was deregistered over HTTP, then a restart")
    lab.do("c1", "/v1/agent/service/register", {"Name": "http", "Port": 2, "Check": {"TTL": "2h"}})
    lab.do("c1", "/v1/agent/check/pass/service:http?note=beaten")
    lab.files("c1", "/consul/data/services")
    again("a service from HTTP that a new file has too, with port 3", new=("b.json", {"service": {"name": "http", "port": 3}}))
    lab.files("c1", "/consul/data/services")
    again("that file is gone again", remove="b.json")
    again("the first file is gone too", remove="a.json")
    lab.files("c1", "/consul/data", contents=True)
