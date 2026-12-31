"""E2: /v1/agent/metrics (forms, times, names) and /v1/agent/metrics/stream. Usage: e2metrics.py RUN"""
import json, re, sys, time
from ops import Lab, Stream, ask, load

RUN = sys.argv[1]
KINDS = "Gauges", "PrecisionGauges", "Points", "Counters", "Samples"


def names(lab, n, kinds=KINDS):
    m = lab.get(n, "/v1/agent/metrics").json()
    for k in kinds:
        lab.say(f"   {n} {k} ({len(m[k])}): " + ", ".join(sorted({x["Name"] + ("{" + ",".join(sorted(x["Labels"])) + "}" if x.get("Labels") else "") for x in m[k]})))
    return m


with Lab("e2metrics", 212, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    lab.agent("c1", 31, join=[11])
    lab.agent("c2", 32, '-hcl=telemetry { prometheus_retention_time = "30s" disable_hostname = true prefix_filter = ["+consul.runtime", "-consul.http"] }', join=[11])
    lab.agent("c3", 33, '-hcl=telemetry { prometheus_retention_time = "30s" metrics_prefix = "my" filter_default = false prefix_filter = ["+my.runtime", "+my.c3.runtime"] }', join=[11])
    for n in ("c1", "c2", "c3"):
        lab.ready(n)
    lab.say("=== one kind of each, as it is")
    m = lab.get("c1", "/v1/agent/metrics").json()
    lab.say(f"   keys {list(m)}, Timestamp {m['Timestamp']}")
    for k in KINDS:
        lab.say(f"   {k}: {json.dumps(m[k][:2])}")
    lab.say("=== when the answer changes: asked every 250 ms for 25 s; the time stamp, the number of entries, a counter")
    old, end = None, time.time() + 25
    while time.time() < end:
        a = lab.get("c1", "/v1/agent/metrics")
        m = a.json()
        new = m["Timestamp"], len(m["Gauges"]), len(m["Counters"]), len(m["Samples"])
        if new != old:
            lab.say(f"   {time.strftime('%H:%M:%S', time.gmtime(a.at))}: {new}, http " + json.dumps([x for x in m["Samples"] if "http" in x["Name"]][:1]), a.at)
        old = new
        time.sleep(0.25)
    lab.say("=== the names after a write, a read, a DNS question and an event")
    for n in ("s1", "c1"):
        lab.get(n, "/v1/agent/service/register", method="PUT", body={"Name": "web", "Port": 80, "Check": {"TTL": "30s"}})
        lab.get(n, "/v1/kv/a", method="PUT", body="1")
        lab.get(n, "/v1/kv/a")
        lab.get(n, "/v1/health/service/web?cached")
        lab.get(n, "/v1/event/fire/x", method="PUT")
        lab.dns(n, "web.service.consul", 1)
    time.sleep(10)  # an answer shows the last interval of 10 s that has ended
    for n in ("s1", "c1"):
        names(lab, n)
    lab.say("=== c2: without the host name, consul.http taken out; c3: another prefix, nothing but runtime")
    names(lab, "c2")
    names(lab, "c3")
    lab.say("=== prometheus")
    for n in ("c1", "c2", "c3"):
        for h in ({}, {"Accept": "application/openmetrics-text"}):
            for q in ("?format=prometheus", "?format=Prometheus", ""):
                a = lab.get(n, "/v1/agent/metrics" + q, headers=h)
                lines = a.text.splitlines()
                lab.say(f"{n}: GET metrics{q} {h or ''} -> {a.code} {a.head.get('Content-Type')}, {a.head.get('X-Consul-Reason')}, {len(lines)} lines" + ("".join("\n           | " + l[:200] for l in lines[:12]) if q == "?format=prometheus" and not h else ""), a.at)
    a = lab.get("c2", "/v1/agent/metrics?format=prometheus")
    lab.say("   the types: " + json.dumps({t: len(re.findall(rf"(?m)^# TYPE \S+ {t}$", a.text)) for t in ("counter", "gauge", "summary", "histogram", "untyped")}))
    lab.say("   a summary: " + "".join("\n           | " + l for l in a.text.splitlines() if "raft_apply" in l or "consul_api_http" in l or "gossip" in l.split("{")[0] or "client_rpc" in l)[:3000])
    lab.say("=== the stream")
    s = Stream(lab, "c1", "/v1/agent/metrics/stream", 35)
    time.sleep(33)
    s.take(cut=420)
    s.close()
