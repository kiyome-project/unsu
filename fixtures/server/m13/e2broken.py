"""E2: what a reload does with files that are not right. Each file also carries a service `mark-N` and a DNS setting, which show whether a part of it was taken.
Usage: e2broken.py RUN"""
import json, sys, time
from ops import Lab, ask, cli, load, self_

RUN = sys.argv[1]
GOOD = {"services": [{"name": "keep", "port": 1}]}


def file(i, more):
    return json.dumps(GOOD | {"services": [{"name": f"mark-{i}", "port": 1}, *more.pop("services", [])], "dns_config": {"node_ttl": f"{i + 10}s"}} | more)


CASES = {
    "syntax": '{"services": [', "unknown key": {"bogus": 1}, "wrong type": {"node_meta": 5}, "bad duration": {"check_update_interval": "x"}, "bad log level": {"log_level": "loud"}, "data_dir empty": {"data_dir": ""},
    "encrypt that is no base64": {"encrypt": "x"}, "node_name changed": {"node_name": "other"}, "datacenter changed": {"datacenter": "dc9"}, "server true": {"server": True}, "data_dir changed": {"data_dir": "/tmp/other"},
    "service without a name": {"services": [{"port": 9}]}, "service with a bad check": {"services": [{"name": "s", "check": {"interval": "10s"}}]}, "script check that is not enabled": {"services": [{"name": "s", "check": {"args": ["true"], "interval": "10s"}}]},
    "two services with one ID": {"services": [{"name": "s", "id": "a"}, {"name": "t", "id": "a"}]}, "check of a service that is not there": {"checks": [{"name": "c", "ttl": "10s", "service_id": "nosvc"}]},
    "watch of an unknown type": {"watches": [{"type": "bogus", "args": ["true"]}]}, "watch without a handler": {"watches": [{"type": "nodes"}]}, "prefix_filter without a sign": {"telemetry": {"prefix_filter": ["consul.x"]}},
    "node_meta with a reserved key": {"node_meta": {"consul-x": "1"}}, "a certificate that is not there": {"tls": {"defaults": {"cert_file": "/nofile", "key_file": "/nofile"}}},
}
with Lab("e2broken", 216, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    lab.agent("c1", 31, join=[11], files={"own.json": json.dumps(GOOD)}, level="info")
    lab.ready("c1")

    def taken():
        time.sleep(0.5)
        return f"services {sorted(lab.get('c1', '/v1/agent/services').json())}, checks {sorted(lab.get('c1', '/v1/agent/checks').json())}, DNSNodeTTL in agent/self {self_(lab, 'c1')['DebugConfig']['DNSNodeTTL']}"
    for i, (name, more) in enumerate(CASES.items()):
        lab.say(f"=== {name}: {more if isinstance(more, str) else json.dumps(more)}")
        lab.put("c1", "own.json", more if isinstance(more, str) else file(i, dict(more)))
        t = time.time()
        ask(lab, "c1", "PUT", "/v1/agent/reload")
        lab.say("   " + taken())
        if i < 3:
            cli(lab, "c1", "reload")
            lab.signal("c1", "HUP")
            time.sleep(1)
        lab.logs("c1", "WARN|ERROR|eload|Caught", t)
        lab.put("c1", "own.json", json.dumps(GOOD))
        a = lab.get("c1", "/v1/agent/reload", method="PUT")
        lab.say(f"   the good file again -> {a}; {taken()}")
    lab.say("=== the file is gone, then the directory is empty but for one that is not read")
    cli(lab, "c1", "sh", "-c", "rm /consul/config/own.json; echo '{' >/consul/config/x.txt; ls /consul/config", sh=True)
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    lab.say("   " + taken())
    lab.say("=== a file that cannot be read by the agent's user")
    lab.put("c1", "own.json", json.dumps(GOOD))
    cli(lab, "c1", "sh", "-c", "chown root /consul/config/own.json; chmod 000 /consul/config/own.json", sh=True)
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    lab.say("   " + taken())
    lab.say("=== 20 reloads at once")
    t = time.time()
    cli(lab, "c1", "sh", "-c", "chmod 644 /consul/config/own.json", sh=True)
    rs = [lab.send("c1", "/v1/agent/reload", method="PUT") for _ in range(20)]
    lab.say(f"   {sorted(r.get().code for r in rs)}, after {time.time() - t:.2f} s")
