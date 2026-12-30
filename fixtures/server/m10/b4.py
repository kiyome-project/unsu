#!/usr/bin/env python3
"""B4: which number each field of an instance has in a message of Subscribe (docs/protocol/agent.md 11.1). b4.py RUN
One server. An instance with one field set at a time goes in with Catalog.Register over RPC, for every field that unsu-structs has of
a service, its proxy and a check; what its event has more than that of the instance without the field is the number. Then values that
are odd, and checks that come from an agent. Needs `hpack` from PyPI."""
import json, os, queue, re, struct, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
from lab import HERE as M9, Lab, flat, proto, show, subscription  # noqa: E402

TYPES = {m[1]: re.findall(r"Wire key `(\w+)`, Go type `([^`]+)`", m[2])
         for m in re.finditer(r"/// Go `(\w+)`[^\n]*\n(?:///[^\n]*\n)*#\[derive[^\n]*\n(?:#\[[^\n]*\n)*pub struct \w+ \{(.*?)\n\}", open(HERE + "/../../../crates/unsu-structs/src/generated.rs").read(), re.S)}
TYPES["Upstreams"] = TYPES["Upstream"]
ENUMS = {"ServiceKind": ["connect-proxy", "mesh-gateway", "terminating-gateway", "ingress-gateway", "api-gateway"], "LogSinkType": ["file", "stdout", "stderr"], "MeshGatewayMode": ["none", "local", "remote"],
         "ProxyMode": ["transparent", "direct"], "MutualTLSMode": ["strict", "permissive"]}
ANY = {"AI": [{"k": "v"}], "Ports": [[{"Name": "http", "Port": 5001, "Default": True}, {"Name": "admin", "Port": 5002}]], "LocalServicePorts": [[{"Name": "http", "Port": 5001, "Default": True}]]}
CONFIG = {"number": 7, "negative": -7, "float": 1.5, "text": "t", "yes": True, "no": False, "null": None, "list": ["a", 1], "map": {"in": "x"}, "empty-list": [], "empty-map": {}}


def leaves(struct_name):
    """(path, value) for every field, one at a time: the value sits in as much of a structure as it needs."""
    for key, typ in TYPES[struct_name]:
        base, many = typ.lstrip("*"), typ.startswith("[]") or typ == "Upstreams"
        base = base.removeprefix("[]").lstrip("*")
        if key in ("CreateIndex", "ModifyIndex", "SidecarService") or key == "Node" and struct_name == "HealthCheck":
            continue
        if base in TYPES:
            for path, v in leaves(base):
                yield f"{key}.{path}", {key: [v] if many else v}
            continue
        values = (ANY[key] if typ == "interface{}" else ENUMS[typ] if typ in ENUMS else [True] if typ == "bool" else [77] if typ in ("int", "uint") else [1500000000] if typ == "time.Duration" else [["a", "b"]] if typ == "[]string"
                  else [{"k": "v"}] if typ == "map[string]string" else [{"k": ["v", "w"]}] if typ == "map[string][]string" else [{"k": {"Address": "192.0.2.9", "Port": 78}}] if typ == "map[string]ServiceAddress"
                  else [{k: v} for k, v in CONFIG.items()] if typ == "map[string]interface{}" else ["v-" + key])
        for v in values:
            yield key + (f" {json.dumps(v)}" if len(values) > 1 else ""), {key: v}


def paths(m, pre=()):
    """Every value with the numbers that lead to it, without the indexes."""
    for k, v in m:
        p = pre + (k,)
        if p in ((1,), (10, 2, 1, 7), (10, 2, 2, 14), (10, 2, 3, 11)):
            continue
        if isinstance(v, list):
            if not v:
                yield p, "{}"
            yield from paths(v, p)
        else:
            if isinstance(v, str) and v.startswith("fixed ") and len(v) == 22:
                v = f"double {struct.unpack('<d', bytes.fromhex(v[6:]))[0]}"
            yield p, v


def less(a, b):
    """What a has more than b."""
    b = list(b)
    return [x for x in a if not (x in b and (b.remove(x) or True))]


with Lab("b4", 113, sys.argv[1]) as lab:
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    inside = ["podman", "unshare", "--rootless-netns", "python3", "-B"]
    came = {}

    def subscribe(key):
        p = subprocess.Popen([*inside, M9 + "/sub.py", lab.agents["s1"], subscription(1, key).hex()], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        lab.helpers.append(p)
        q = came[key] = queue.Queue()

        def read():
            for l in p.stdout:
                m = json.loads(l)
                if m["what"] == "message":
                    q.put(proto(bytes.fromhex(m["value"])))
        threading.Thread(target=read, daemon=True).start()
        q.get(timeout=10)

    def event(key):
        """The last message within 0.4 s of the one before, or None."""
        m, wait = None, 1.5
        while True:
            try:
                m, wait = came[key].get(timeout=wait), 0.4
            except queue.Empty:
                return m

    def rpc(svc=None, chk=None, **kw):
        body = {"Datacenter": "dc1", "Node": "n1", "Address": "192.0.2.1", "Service": {"ID": "web-1", "Service": "web"} | (svc or {}),
                "Check": {"Node": "n1", "CheckID": "c", "Name": "c", "ServiceID": "web-1", "Status": "passing"} | (chk or {})} | kw
        r = subprocess.run([*inside, HERE + "/../../wire/rpc-port/rpc_probe.py", lab.agents["s1"], "calls", "Catalog.Register=" + json.dumps(body)], capture_output=True, text=True, timeout=30)
        return (r.stdout + r.stderr[-300:]).strip()

    def http(svc=None, chk=None):
        return str(lab.get("s1", "/v1/catalog/register", method="PUT", body={"Node": "n1", "Address": "192.0.2.1", "Service": {"ID": "web-1", "Service": "web"} | (svc or {}),
                                                                         "Check": {"CheckID": "c", "Name": "c", "ServiceID": "web-1", "Status": "passing"} | (chk or {})}))

    def state():
        """The instance as the catalog has it, with the names of its fields."""
        rows = lab.get("s1", "/v1/health/service/web").json()
        d = {k: v for r in rows[:1] for k, v in flat({"Check": r["Checks"][0], "Service": r["Service"]}).items()} if rows else {}
        return {f"{k}={json.dumps(v)}" for k, v in d.items() if not k.endswith("Index")} or {"no instance"}

    subscribe("web")
    lab.say(f"=== the instance without anything: {rpc()}")
    first = event("web")
    base, plain = list(paths(first)), state()
    lab.say(f"   {show(first)}")

    def one(what, how, *args):
        lab.get("s1", "/v1/catalog/deregister", method="PUT", body={"Node": "n1"})
        event("web")
        got, m = how(*args), event("web")
        error = re.search(r'"Error": ("(?:[^"\\]|\\.)+")', got) or re.match(r"([45]\d\d .*)", got) or not m and re.search(r"(header .*)", got)
        new = list(paths(m)) if m else []
        text = "no event" if not m else ", ".join(f"{'.'.join(map(str, p[1:]))}: {json.dumps(v)}" for p, v in less(new, base)) or "nothing in the message"
        gone = ", ".join(".".join(map(str, p[1:])) for p, _ in less(base, new)) if m else ""
        lab.say(f"   {what} -> {text}" + (f"; without {gone}" if gone else "") + f"; in the catalog: {', '.join(sorted(state() - plain)) or 'nothing'}" + (f"; error {error[1]}" if error else ""))
    lab.say("=== every field of a service")
    for path, v in leaves("NodeService"):
        one(path, rpc, v)
    lab.say("=== every field of a check")
    for path, v in leaves("HealthCheck"):
        one(path, rpc, None, v)
    lab.say("=== odd values, over RPC")
    for svc in ({"Weights": {"Passing": 0, "Warning": 0}}, {"Weights": {"Passing": 0, "Warning": 5}}, {"Port": -1}, {"Port": 1 << 40}, {"Tags": []}, {"Tags": [""]}, {"Meta": {"k": ""}}, {"Proxy": {"LocalServicePort": -1}},
                {"Proxy": {"Upstreams": [{"DestinationName": "a"}, {"DestinationName": "b"}]}}, {"Connect": {"SidecarService": {"Name": "x"}}},
                {"Connect": {"Native": True}, "Port": 1}, {"Kind": "connect-proxy", "Port": 1, "Proxy": {"DestinationServiceName": "db"}}, {"Kind": "mesh-gateway", "Port": 1}, {"Kind": "terminating-gateway", "Port": 1}):
        one(json.dumps(svc), rpc, svc)
    for d in (1, 999999999, 1000000000, 60000000000, 3600000000000, -1, -1500000000):
        one(f"Definition.Interval {d} ns", rpc, None, {"Definition": {"Interval": d}})
    one("ExposedPort -1", rpc, None, {"ExposedPort": -1})
    lab.say("=== over HTTP")
    for c in [{k: v} for k, v in CONFIG.items()]:
        one(f"Proxy.Config {json.dumps(c)}", http, {"Proxy": {"Config": c}})
    for svc in ({"Weights": {"Passing": 0, "Warning": 0}}, {"Port": -1}):
        one(json.dumps(svc), http, svc)
    for k in ("Interval", "Timeout", "DeregisterCriticalServiceAfter", "TTL"):
        for d in ("1500ms", "1ns", "14s"):
            one(f"Definition.{k} {d}", http, None, {"Definition": {k: d}})
    lab.say("=== checks of the server's own agent")
    subscribe("own")
    checks = [{"HTTP": "http://192.0.2.1/", "Header": {"H": ["a"]}, "Method": "POST", "Body": "b", "TLSServerName": "sni", "TLSSkipVerify": True, "DisableRedirects": True, "Interval": "1500ms", "Timeout": "2500ms", "DeregisterCriticalServiceAfter": "90m", "OutputMaxSize": 100,
               "SuccessBeforePassing": 2, "FailuresBeforeCritical": 3, "FailuresBeforeWarning": 2}, {"TCP": "192.0.2.1:1", "TCPUseTLS": True, "Interval": "90s"}, {"UDP": "192.0.2.1:1", "Interval": "90s"}, {"GRPC": "192.0.2.1:1/x", "GRPCUseTLS": True, "Interval": "90s"},
              {"H2PING": "192.0.2.1:1", "H2PingUseTLS": True, "Interval": "90s"}, {"TTL": "90s"}, {"AliasNode": "s1", "AliasService": "x"}, {"DockerContainerID": "d", "Args": ["true"], "Shell": "sh", "Interval": "90s"}, {"OSService": "os", "Interval": "90s"}]
    for c in checks:
        a = lab.get("s1", "/v1/agent/service/register", method="PUT", body={"Name": "own", "Check": c})
        m = event("own")
        lab.say(f"   {json.dumps(c)} -> {a}: " + (show(m) if m else "no event"))
        lab.get("s1", "/v1/agent/service/deregister/own", method="PUT")
        event("own")
