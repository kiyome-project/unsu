#!/usr/bin/env python3
"""A3: the agent's own routes at their edges, asked of a client agent (docs/protocol/agent.md 4). a3.py RUN"""
import json, sys, time
from urllib.parse import quote
from lab import Lab, full

S, C = "/v1/agent/service/", "/v1/agent/check/"
TTL = {"TTL": "1h"}

with Lab("a3", 90, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.ready("c1")

    def ask(path, body=None, method="PUT", **kw):
        a = lab.get("c1", path, method=method, body=body, **kw)
        head = {k: v for k, v in a.head.items() if k in ("X-Consul-Reason", "Allow", "X-Consul-Contenthash", "X-Consul-Index")}
        sent = "" if body is None else " " + (body if isinstance(body, str) else json.dumps(body))
        lab.say(f"{method} {path}{sent[:300]} -> {a.code} {a.text.strip()[:700]}" + (f" {json.dumps(head)}" if head else ""), a.at)
        return a

    def checks(*services):
        """The checks as the agent has them: ID, name, status, output, service, tags, type, interval, notes."""
        every = lab.get("c1", "/v1/agent/checks").json()
        for i, c in sorted(every.items()):
            if not services or c["ServiceID"] in services:
                lab.say("      " + json.dumps(full({k: v for k, v in c.items() if k not in ("Node", "CheckID")} | {"CheckID": i}), sort_keys=True))

    def part(title):
        lab.say(f"=== {title}")

    def clean():
        for s in lab.get("c1", "/v1/agent/services").json():
            lab.get("c1", S + "deregister/" + quote(s, safe=""), method="PUT")
        for c in lab.get("c1", "/v1/agent/checks").json():
            lab.get("c1", C + "deregister/" + quote(c, safe=""), method="PUT")

    reg = lambda body, q="": ask(S + "register" + q, body)

    part("the IDs and names of checks")
    reg({"Name": "a", "Check": TTL})
    reg({"Name": "b", "ID": "b/1", "Checks": [TTL]})
    reg({"Name": "c", "Checks": [TTL, TTL, {"CheckID": "own", "TTL": "1h"}, {"Name": "named", "TTL": "1h"}]})
    reg({"Name": "d", "Check": TTL, "Checks": [TTL]})
    reg({"Name": "e", "Check": {"checkid": "small", "name": "n", "ttl": "1h", "notes": "x", "status": "warning"}, "Tags": ["t"]})
    checks()
    clean()

    part("a service sent again: which checks stay, and with which status")
    for q in ("", "?replace-existing-checks", "?replace-existing-checks=true", "?replace-existing-checks=false", "?replace-existing-checks=x"):
        both = {"Name": "s", "Checks": [{"CheckID": "k1", "TTL": "1h"}, {"CheckID": "k2", "TTL": "1h"}]}
        for title, again in (("without a check", {"Name": "s", "Port": 1}), ("with one of them, changed", {"Name": "s", "Checks": [{"CheckID": "k1", "TTL": "2h", "Notes": "new"}]}), ("with another", {"Name": "s", "Check": {"CheckID": "k3", "TTL": "1h"}})):
            lab.get("c1", S + "register", method="PUT", body=both)
            lab.get("c1", C + "register", method="PUT", body={"ID": "apart", "Name": "apart", "ServiceID": "s", "TTL": "1h"})
            for c in ("k1", "k2", "apart"):
                lab.get("c1", f"{C}pass/{c}?note=before", method="PUT")
            reg(again, q)
            lab.say(f"   {title}:")
            checks("s")
            clean()
    part("the same service with a status in the definition, after a beat with another one")
    for status in ("passing", "critical"):
        body = {"Name": "s", "Check": {"TTL": "1h", "Status": status}}
        reg(body)
        ask(C + "warn/service:s?note=beat")
        reg(body)
        checks()
        reg(body, "?replace-existing-checks")
        checks()
    clean()

    part("a check: its ID, its service")
    ask(C + "register", {"Name": "only a name", "TTL": "1h"})
    ask(C + "register", {"CheckID": "ci", "ID": "i", "Name": "both IDs", "TTL": "1h"})
    ask(C + "register", {"CheckID": "ci", "Name": "CheckID alone", "TTL": "1h"})
    ask(C + "register", {"Name": "x", "ServiceID": "nope", "TTL": "1h"})
    reg({"Name": "s", "ID": "s1", "Tags": ["t"]})
    ask(C + "register", {"Name": "x", "ServiceID": "s1", "TTL": "1h"})
    ask(C + "register", {"Name": "x", "ServiceID": "s1", "TTL": "2h", "Status": "passing"})
    ask(C + "register", {"Name": "x", "TTL": "1h"})
    checks()
    clean()
    part("a check that is refused")
    for body in ({"TTL": "1h"}, {"Name": "x"}, {"Name": "x", "TTL": "1h", "Status": "good"}, {"Name": "x", "TTL": "x"}, {"Name": "x", "TTL": "0s"}, {"Name": "x", "TTL": "-1s"}, {"Name": "x", "TTL": 5}, {"Name": "x", "TTL": "1h", "HTTP": "http://127.0.0.1"},
                 {"Name": "x", "TTL": "1h", "Interval": "10s"}, {"Name": "x", "HTTP": "http://127.0.0.1"}, {"Name": "x", "HTTP": "http://127.0.0.1", "Interval": "10s", "TCP": "127.0.0.1:1"}, {"Name": "x", "Interval": "10s"},
                 {"Name": "x", "Args": ["true"], "Interval": "10s"}, {"Name": "x", "Script": "true", "Interval": "10s"}, {"Name": "x", "TTL": "1h", "Nope": 1}, {"Name": "x", "TTL": "1h", "OutputMaxSize": -1},
                 {"Name": "x", "TTL": "1h", "DeregisterCriticalServiceAfter": "x"}, "", "{", "[]", "null", '{"Name":"x","TTL":"1h"}{}'):
        ask(C + "register", body)
    checks()
    clean()
    part("the same inside a service")
    for c in ({"Name": "x"}, {"TTL": "1h", "Status": "good"}, {}, {"TTL": "1h", "HTTP": "http://127.0.0.1"}, {"Args": ["true"], "Interval": "10s"}, None, {"Interval": "10s"}):
        reg({"Name": "s", "Check": c})
        reg({"Name": "s", "Checks": [c]})
    reg({"Name": "s", "Checks": [{"CheckID": "k", "TTL": "1h"}, {"CheckID": "k", "TTL": "2h"}]})
    checks()
    clean()
    part("a check ID that another service has")
    reg({"Name": "s", "Check": {"CheckID": "k", "TTL": "1h"}})
    reg({"Name": "t", "Check": {"CheckID": "k", "TTL": "1h"}})
    checks()
    ask(S + "deregister/t")
    checks()
    clean()

    part("a service that is refused, or not")
    for body in ({}, {"Name": ""}, {"ID": "x"}, {"Name": "a b"}, {"Name": "a.b_c"}, {"Name": "ä"}, {"Name": "s", "ID": ""}, {"Name": "s", "ID": "a b/ä"}, {"Name": "s", "Address": "0.0.0.0"}, {"Name": "s", "Address": "[::]"}, {"Name": "s", "Address": "not an address"},
                 {"Name": "s", "Port": -1}, {"Name": "s", "Port": 70000}, {"Name": "s", "Port": "80"}, {"Name": "s", "Weights": {"Passing": -1}}, {"Name": "s", "Weights": {"Passing": 0, "Warning": 0}}, {"Name": "s", "Weights": {"Passing": 70000}},
                 {"Name": "s", "Weights": {}}, {"Name": "s", "Meta": {"a b": "x"}}, {"Name": "s", "Kind": "x"}, {"Name": "s", "Kind": "connect-proxy", "Port": 1}, {"Name": "s", "TaggedAddresses": {"lan": {"Address": "0.0.0.0", "Port": 1}}},
                 {"Name": "s", "Tags": None}, {"Name": "s", "Tags": ["x", "x", ""]}, {"Name": "s", "Nope": 1}, {"Name": "consul", "Port": 1}, {"Name": "x", "ID": "consul"}, {"Name": "s", "EnableTagOverride": "x"}, "", "{", "null"):
        reg(body)
    lab.say("   services: " + json.dumps({k: full(v) for k, v in lab.get("c1", "/v1/agent/services").json().items()}, sort_keys=True))
    clean()
    part("the order of the refusals")
    reg({"Name": "", "Port": -1, "Meta": {"a b": "x"}, "Check": {"TTL": "1h", "Status": "good"}, "Kind": "x", "Weights": {"Passing": -1}, "Address": "0.0.0.0"})
    reg({"Name": "s", "Port": -1, "Meta": {"a b": "x"}, "Check": {"TTL": "1h", "Status": "good"}, "Kind": "x", "Weights": {"Passing": -1}, "Address": "0.0.0.0"})
    reg({"Name": "s", "Port": -1, "Meta": {"a b": "x"}, "Check": {"TTL": "1h", "Status": "good"}, "Weights": {"Passing": -1}})
    reg({"Name": "s", "Meta": {"a b": "x"}, "Check": {"TTL": "1h", "Status": "good"}, "Weights": {"Passing": -1}})
    reg({"Name": "s", "Check": {"TTL": "1h", "Status": "good"}, "Weights": {"Passing": -1}})
    reg({"Name": "s", "Meta": {"a b": "x"}, "Check": {"TTL": "1h", "Status": "good"}, "Kind": "connect-proxy"})
    reg({"Name": "s", "Check": {"TTL": "1h", "Status": "good"}, "Kind": "connect-proxy"})
    reg({"Name": "s", "Check": {"HTTP": "http://127.0.0.1", "Status": "good"}})
    lab.say(f"   services now: {sorted(lab.get('c1', '/v1/agent/services').json())}")
    reg({"Name": "", "Nope": 1})
    clean()

    part("statuses: pass, warn, fail, update")
    reg({"Name": "s", "Check": TTL})
    k = "service:s"
    for path, body in ((f"pass/{k}", None), (f"pass/{k}?note=a%20b", None), (f"warn/{k}?note=", None), (f"fail/{k}", "a body"), (f"update/{k}", {"Status": "passing"}), (f"update/{k}", {"Status": "critical", "Output": "o"}),
                       (f"update/{k}", {"Status": "good"}), (f"update/{k}", {"Status": "maintenance"}), (f"update/{k}", {"Status": ""}), (f"update/{k}", {}), (f"update/{k}", {"status": "warning", "output": "small"}),
                       (f"update/{k}", {"Status": "passing", "Nope": 1}), (f"update/{k}", ""), (f"update/{k}", "{"), ("update/nope", {"Status": "passing"}), ("update/nope", {"Status": "good"}), ("pass/", None), ("update/", {"Status": "passing"}), ("deregister/", None)):
        ask(C + path, body)
        checks("s")
    ask(f"{C}pass/{k}", method="POST")
    ask(f"{C}pass/{k}", method="GET")
    a = ask(f"{C}update/{k}", {"Status": "passing", "Output": "x" * 5000})
    lab.say(f"   5000 bytes of Output are kept as {len(lab.get('c1', '/v1/agent/checks').json()[k]['Output'])}: ...{lab.get('c1', '/v1/agent/checks').json()[k]['Output'][-60:]!r}")
    a = ask(f"{C}pass/{k}?note=" + "y" * 5000)
    lab.say(f"   5000 bytes of note are kept as {len(lab.get('c1', '/v1/agent/checks').json()[k]['Output'])}")
    part("a beat for a check that is no TTL")
    ask(C + "register", {"Name": "t", "TCP": "127.0.0.1:1", "Interval": "1h"})
    ask(C + "pass/t")
    ask(C + "update/t", {"Status": "passing"})
    clean()

    part("a TTL that runs out")
    ask(C + "register", {"Name": "k", "TTL": "2s"})
    ask(C + "register", {"Name": "never", "TTL": "2s", "Status": "passing"})
    ask(C + "pass/k?note=last")
    t = time.time()
    while (c := lab.get("c1", "/v1/agent/checks").json())["k"]["Status"] == "passing":
        time.sleep(0.01)
    lab.say(f"   k is critical after {time.time() - t:.2f} s")
    time.sleep(1)
    checks()
    time.sleep(3)
    checks()
    ask(C + "pass/k?note=back")
    checks()
    clean()
    part("DeregisterCriticalServiceAfter")
    ages = {"never-beaten": "1s", "failed": "1s", "after-90s": "90s"}
    for n, after in ages.items():
        reg({"Name": n, "Check": {"TTL": "1h", "DeregisterCriticalServiceAfter": after}})
    ask(C + "pass/service:failed")
    time.sleep(3)
    ask(C + "fail/service:failed")
    t = time.time()
    while ages and time.time() - t < 200:
        for n in ages.keys() - lab.get("c1", "/v1/agent/services").json().keys():
            lab.say(f"   {n} ({ages.pop(n)}) is gone {time.time() - t:.0f} s after the fail")
        time.sleep(0.2)
    lab.say(f"   still there: {sorted(ages)}")
    lab.logs("c1", "critical for too long|eregister.*critical|reap")
    clean()

    part("the health of a service")
    reg({"Name": "h", "ID": "h1", "Checks": [{"CheckID": "h1a", "TTL": "1h", "Status": "passing"}, {"CheckID": "h1b", "TTL": "1h", "Status": "passing"}]})
    reg({"Name": "h", "ID": "h2", "Check": {"CheckID": "h2a", "TTL": "1h", "Status": "passing"}})
    reg({"Name": "nocheck"})
    H = "/v1/agent/health/service/"

    def health():
        for p in ("id/h1", "name/h", "id/h1?format=text", "name/h?format=text", "id/nocheck?format=text", "name/nocheck"):
            a = lab.get("c1", H + p)
            text = a.text.strip()
            if text[:1] in "[{" and text:
                d = a.json()
                text = "; ".join(f"{x['AggregatedStatus']} {x['Service']['ID']} {sorted(c['CheckID'] + ' ' + c['Status'] for c in x['Checks'] or [])}" for x in (d if isinstance(d, list) else [d]))
            lab.say(f"   GET {H}{p} -> {a.code} {text} ({a.head.get('X-Consul-Reason')}, {a.head.get('Content-Type')})")
    health()
    ask(C + "warn/h1a")
    health()
    ask(C + "fail/h2a")
    health()
    ask(C + "register", {"ID": "node-check", "Name": "node-check", "TTL": "1h"})
    ask(C + "pass/h1a")
    ask(C + "pass/h2a")
    health()
    ask(C + "deregister/node-check")
    ask("/v1/agent/maintenance?enable=true")
    health()
    ask("/v1/agent/maintenance?enable=false")
    for p in ("id/", "name/", "id/h1?format=x", "id/nope?format=text", "name/nope?format=text"):
        ask(H + p, method="GET")
    clean()

    part("maintenance")
    reg({"Name": "s"})
    for p in ("maintenance/s?enable=true&reason=one", "maintenance/s?enable=true&reason=two", "maintenance/s?enable=x", "maintenance/s?enable=", "maintenance/?enable=true", "maintenance/s?enable=false", "maintenance/s?enable=false"):
        ask(S + p)
        checks()
    ask("/v1/agent/maintenance")
    ask("/v1/agent/maintenance?enable=x")
    clean()

    part("the kinds of a token (the word is no secret), and parameters")
    for path, headers in (("register", {"X-Consul-Token": "not-a-secret"}), ("register?token=not-a-secret", {}), ("register", {"Authorization": "Bearer not-a-secret"}), ("register", {}), ("register?ns=x", {}), ("register?partition=x", {}), ("register?index=abc", {}), ("register?dc=other", {})):
        at = time.time()
        ask(S + path, {"Name": "tok", "Token": "in-the-body", "Port": int(at) % 60000} if not headers and path == "register" else {"Name": "tok", "Port": int(at) % 60000}, headers=headers)
        time.sleep(1.2)
        for m in lab.events:
            if m["kind"] == "reply" and m["sent"] >= at and m["method"] == "Catalog.Register":
                lab.say(f"      the call has Token {m['body'].get('Token')!r}, service {(m['body'].get('Service') or {}).get('ID')}, Error {m['error']!r}")
    ask(S + "tok", method="GET")
    ask(S + "deregister/tok")
    part("methods and paths")
    for m, p in (("GET", S + "register"), ("POST", S + "register"), ("DELETE", S + "deregister/x"), ("PUT", S + "deregister/"), ("PUT", S + "deregister/nope"), ("PUT", C + "deregister/nope"), ("GET", S), ("PUT", "/v1/agent/services"), ("GET", "/v1/agent/checks?filter=Status%20%3D%3D%20passing"), ("GET", "/v1/agent/services?filter=Nope%20%3D%3D%20x")):
        ask(p, method=m)
