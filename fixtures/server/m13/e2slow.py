"""E2: keys whose effect after a reload takes time or that the limits of e2keys.py would hide, on a client: log_level, node_meta, tagged_addresses, telemetry,
recursors, disable_remote_exec, response headers alone, and retry_join of an agent that has joined nobody. Usage: e2slow.py RUN"""
import json, subprocess, sys, time
from ops import Lab, ask, cli, load, self_

RUN = sys.argv[1]
OLD = {"log_level": "info", "node_meta": {"m": "old", "gone": "x"}, "tagged_addresses": {"wan": "10.255.0.2"}, "recursors": [], "disable_remote_exec": True, "http_config": {"response_headers": {"X-Test": "old"}},
       "telemetry": {"prefix_filter": ["-consul.memberlist"], "filter_default": True, "disable_hostname": True, "metrics_prefix": "consul"}}
with Lab("e2slow", 215, RUN) as lab:
    load(lab)
    new = {"log_level": "debug", "node_meta": {"m": "new", "more": "y"}, "tagged_addresses": {"wan": "10.255.0.3"}, "recursors": [f"{lab.p}11:8600"], "disable_remote_exec": False, "http_config": {"response_headers": {"X-Test": "new"}},
           "telemetry": {"prefix_filter": ["-consul.runtime"], "filter_default": True, "disable_hostname": False, "metrics_prefix": "new"}}
    lab.agent("s1", 11, "-bootstrap-expect=1", '-hcl=alt_domain = "alt"', server=True)
    lab.ready("s1")
    lab.agent("c1", 31, join=[11], files={"own.json": json.dumps(OLD)}, level=None)
    lab.agent("c2", 32, files={"own.json": "{}"}, level=None)
    lab.ready("c1")

    def see(text):
        lab.say(f"=== c1 {text}")
        n = lab.get("s1", "/v1/catalog/node/c1").json()["Node"]
        lab.say(f"   the catalog: Meta {json.dumps(n['Meta'])}, TaggedAddresses {json.dumps(n['TaggedAddresses'])}")
        lab.say(f"   agent/self: Meta {json.dumps(self_(lab, 'c1').get('Meta'))}")
        lab.say(f"   response header: {lab.get('c1', '/v1/agent/members').head.get('X-Test')}")
        lab.say(f"   a name of another domain over the recursor: {lab.dns('c1', 's1.node.alt', 1)}")
        cli(lab, "s1", "exec", "-node=c1", "-wait=1s", "echo hello")
        t = time.time()
        time.sleep(1)
        lab.get("c1", "/v1/agent/members")
        time.sleep(0.5)
        lab.say(f"   log: {sorted({l.split('[')[1].split(']')[0] for l in lab.output('c1')[-15:] if '[' in l and l[:19] >= time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(t - 1))})} are the levels of the last second")
        time.sleep(20)
        m = lab.get("c1", "/v1/agent/metrics").json()
        lab.say("   metrics: " + ", ".join(sorted({x["Name"].rsplit(".", 1)[0] for k in ("Gauges", "Counters", "Samples") for x in m[k]})))
    lab.watch("s1", "c1")
    see("with the first file")
    lab.put("c1", "own.json", json.dumps(new))
    t = time.time()
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    see("after the reload")
    time.sleep(100)
    see("125 s later")
    lab.logs("c1", "WARN|ERROR|node info", t)
    lab.say("=== c2 has joined nobody; its file gets retry_join")
    lab.put("c2", "own.json", json.dumps({"retry_join": [lab.p + "11"], "retry_interval": "1s"}))
    ask(lab, "c2", "PUT", "/v1/agent/reload")
    time.sleep(10)
    lab.say(f"   its members: {[m['Name'] for m in lab.get('c2', '/v1/agent/members').json()]}")
