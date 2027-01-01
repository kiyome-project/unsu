#!/usr/bin/env python3
"""D2: ?hash= and X-Consul-ContentHash (docs/protocol/cache.md 7). d2.py RUN, 14 minutes"""
import json, queue, re, sys, threading, time
from common import Lab, line, load, podman, read, service

S = "agent/service/web"
ROUTES = [S, "agent/services", "agent/checks", "agent/health/service/id/web", "agent/health/service/name/web", "agent/self", "agent/members", "agent/host", "agent/version", "agent/metrics", "agent/connect/ca/roots", "agent/connect/ca/leaf/web", "catalog/service/web", "catalog/services", "catalog/node/c1", "catalog/node-services/c1", "health/service/web", "health/checks/web", "health/node/c1",
          "kv/x", "config/service-defaults/web", "discovery-chain/web", "query/q/execute", "event/list", "session/list", "status/leader", "coordinate/nodes", "internal/ui/services"]
BASE = {"ID": "web", "Name": "web", "Port": 80, "Tags": ["a", "b"], "Meta": {"k": "v", "l": "w"}, "Address": "192.0.2.1"}
ttl = lambda **k: {"CheckID": "w1", "TTL": "300s"} | k
CHANGES = {  # each sent instead of BASE
    "the same again": {}, "tags in another order": {"Tags": ["b", "a"]}, "a tag twice": {"Tags": ["a", "b", "b"]}, "another tag": {"Tags": ["a", "c"]}, "no tags": {"Tags": None}, "tags []": {"Tags": []},
    "meta in another order": {"Meta": {"l": "w", "k": "v"}}, "another meta": {"Meta": {"k": "v"}}, "no meta": {"Meta": None}, "meta {}": {"Meta": {}}, "port": {"Port": 81}, "no port": {"Port": 0}, "address": {"Address": "192.0.2.2"}, "no address": {"Address": ""},
    "EnableTagOverride": {"EnableTagOverride": True}, "weights 1 1, the default": {"Weights": {"Passing": 1, "Warning": 1}}, "weights": {"Weights": {"Passing": 2, "Warning": 1}}, "tagged address": {"TaggedAddresses": {"lan": {"Address": "192.0.2.9", "Port": 1}}},
    "another name": {"Name": "web2"}, "token": None, "a check": {"Check": ttl()}, "a check, passing": {"Check": ttl(Status="passing")}, "Connect.Native": {"Connect": {"Native": True}}, "Kind typical by name": {"Kind": ""}, "a proxy": {"Kind": "connect-proxy", "Proxy": {"DestinationServiceName": "x"}},
    "a proxy with config": {"Kind": "connect-proxy", "Proxy": {"DestinationServiceName": "x", "Config": {"a": 1}}}, "a proxy with an upstream": {"Kind": "connect-proxy", "Proxy": {"DestinationServiceName": "x", "Upstreams": [{"DestinationName": "y", "LocalBindPort": 9}]}},
    "locality": {"Locality": {"Region": "r", "Zone": "z"}}, "ns default": {"Namespace": "default"}, "socket": {"Port": 0, "SocketPath": "/tmp/s", "Address": ""}, "sidecar": {"Connect": {"SidecarService": {}}}}
HASH = "X-Consul-Contenthash"

with Lab("d2", 176, sys.argv[1]) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 21, join=[11])
    lab.agent("c2", 22, join=[11])
    [lab.ready(n) for n in ("s1", "c1", "c2")]
    put = lambda body, n="c1", **kw: lab.get(n, "/v1/agent/service/register", method="PUT", body=body, **kw)
    hash_ = lambda n="c1", s="web": lab.get(n, f"/v1/agent/service/{s}").head.get(HASH)
    put(BASE)
    lab.get("s1", "/v1/query", method="POST", body={"Name": "q", "Service": {"Service": "web"}})
    time.sleep(2)
    lab.say("=== which routes know a hash: without, with a wrong one, with their own for 2 s")
    for p in ROUTES:
        a = lab.get("c1", "/v1/" + p)
        h = a.head.get(HASH)
        b, c = lab.get("c1", f"/v1/{p}?hash=0123456789abcdef&wait=2s"), lab.get("c1", f"/v1/{p}?hash={h or '0123456789abcdef'}&wait=2s&index=0")
        lab.say(f"{p}: {a.code}, header {h}; wrong hash {b.took:.1f} s {b.code}; own hash {c.took:.1f} s {c.code} {c.head.get(HASH)}")
    lab.say("   headers and body: " + json.dumps(lab.get("c1", "/v1/" + S).head) + " " + lab.get("c1", "/v1/" + S).text)
    h = hash_()
    lab.say("=== the parameter")
    for q in (f"hash={h}&wait=1ms", f"hash={h}&wait=1", f"hash={h}&wait=abc", f"hash={h}&wait=4s", "hash=&wait=2s", "hash&wait=2s", f"hash={h.upper()}&wait=2s", f"hash={h[:8]}&wait=2s", f"hash=%20{h}&wait=2s", f"hash=x&hash={h}&wait=2s", f"hash={h}&hash=x&wait=2s", f"HASH={h}&wait=2s",
              f"index=1&wait=2s", f"index=abc&hash={h}&wait=2s", f"hash={h}&wait=2s&stale", f"hash={h}&wait=2s&cached", f"hash={h}&wait=2s&pretty", f"hash={h}&wait=2s&filter=Port==1", f"hash={h}&wait=2s&dc=nope", "wait=2s"):
        a = read(lab, "c1", f"{S}?{q}", wait=0, sent=False, timeout=30)
    read(lab, "c1", f"agent/service/nope?hash={h}&wait=2s", wait=0, sent=False)
    a = lab.get("c1", f"/v1/{S}?hash={h}&wait=2s", method="HEAD")
    lab.say(f"HEAD: {line(a)}")
    lab.say("=== what changes the hash; and whether one who waits with the hash of BASE wakes")
    seen = {}
    for text, more in CHANGES.items():
        put(BASE)
        for c in lab.get("c1", "/v1/agent/checks").json():
            lab.get("c1", f"/v1/agent/check/deregister/{c}", method="PUT")
        time.sleep(0.1)
        h0 = hash_()
        q = lab.send("c1", f"/v1/{S}?hash={h0}&wait=2s")
        time.sleep(0.5)
        r = put(BASE, headers={"X-Consul-Token": "unsu-test-key"}) if more is None else put(BASE | more)
        a = q.get()
        h1 = hash_()
        lab.say(f"{text}: {r.code} {r.text.strip()[:120]} hash {h0} -> {h1} {'the same' if h0 == h1 else 'ANOTHER'}; the waiter came after {a.took:.2f} s with {a.head.get(HASH)}")
        seen[text] = h1
        lab.get("c1", "/v1/agent/service/deregister/web", method="PUT")
    lab.say("   all bases alike: " + str(h0 == h))
    put(BASE)
    lab.say("=== what is not a registration, while one waits 3 s")
    lab.get("c1", "/v1/agent/check/register", method="PUT", body={"ID": "x1", "Name": "x1", "ServiceID": "web", "TTL": "300s"})
    time.sleep(0.2)
    for text, job in {"a check of the service passes": lambda: lab.get("c1", "/v1/agent/check/pass/x1", method="PUT"), "a check of the service goes": lambda: lab.get("c1", "/v1/agent/check/deregister/x1", method="PUT"),
                      "maintenance": lambda: lab.get("c1", "/v1/agent/service/maintenance/web?enable=true", method="PUT"), "maintenance off": lambda: lab.get("c1", "/v1/agent/service/maintenance/web?enable=false", method="PUT"),
                      "another service comes": lambda: put({"Name": "other"}), "service-defaults of the service": lambda: lab.get("s1", "/v1/config", method="PUT", body={"Kind": "service-defaults", "Name": "web", "Protocol": "http"}),
                      "a tag in the catalog, no override": lambda: lab.get("s1", "/v1/catalog/register", method="PUT", body={"Node": "c1", "Address": lab.agents["c1"], "SkipNodeUpdate": True, "Service": {"ID": "web", "Service": "web", "Port": 80, "Tags": ["cat"]}}),
                      "the service changes and changes back": lambda: (put(BASE | {"Port": 5}), put(BASE)), "the service goes": lambda: lab.get("c1", "/v1/agent/service/deregister/web", method="PUT")}.items():
        h0 = hash_()
        q = lab.send("c1", f"/v1/{S}?hash={h0}&wait=3s")
        time.sleep(0.5)
        job()
        lab.say(f"{text}: before {h0}; the waiter: {line(q.get())}")
    q = lab.send("c1", f"/v1/{S}?hash={h}&wait=3s")
    time.sleep(0.5)
    put(BASE)
    lab.say(f"a waiter for a service that is not there yet: {line(q.get())}")
    lab.say("=== the same service elsewhere")
    put(BASE, "c2"), put(BASE, "s1")
    put(BASE | {"ID": "web-b"})
    lab.say(f"c1 {hash_()}, c2 {hash_('c2')}, the server {hash_('s1')}, with another ID {hash_('c1', 'web-b')}")
    lab.say("=== a restart while one waits")
    q = lab.send("c1", f"/v1/{S}?hash={h}&wait=20s")
    time.sleep(0.5)
    lab.signal("c1", "TERM")
    lab.say(f"the waiter: {line(q.get())}")
    lab.start("c1")
    lab.ready("c1")
    lab.say(f"after the restart: {hash_()}")
    q = lab.send("c1", f"/v1/{S}?hash={h}&wait=20s")
    time.sleep(1)
    lab.signal("s1", "KILL", "no server")
    try:
        a = q.get(timeout=30)
    except queue.Empty:
        # Seen twice (nightly runs 53120361391, 53156044667): with bytes in tx_queue of port 8500 the agent has answered, and the network lost it. Then once more.
        pid = podman("inspect", "--format", "{{.State.Pid}}", lab.pre + "c1").strip()
        sockets = podman("unshare", "cat", f"/proc/{pid}/net/tcp")
        lab.say("no answer after 30 s; the sockets of c1:\n" + sockets)
        if re.search(r":2134 \S+ \w\w (?!0{8})", sockets):
            q = lab.send("c1", f"/v1/{S}?hash={h}&wait=20s")
        a = q.get()
    lab.say(f"the waiter meanwhile: {line(a)}")
    lab.say("=== how long without wait=, and with one that is too long")
    qs = {q: lab.send("c1", f"/v1/{S}?hash={h}{q}", timeout=1500) for q in ("", "&wait=0s", "&wait=-1s", "&wait=", "&wait=20m")}
    for q, a in qs.items():
        lab.say(f"{q or 'no wait'}: {line(a.get())}")
