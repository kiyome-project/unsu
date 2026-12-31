#!/usr/bin/env python3
"""H2: the files under services/ and checks/ of an agent, for every type of check and kind of service (docs/protocol/agent.md 5.5). h2files.py RUN
Each registration over HTTP is followed by the files that are new or changed. One server s1, one client agent c1, which is killed and started again."""
import base64, hashlib, json, os, shutil, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../m9")
from lab import Lab, podman  # noqa: E402

HERE, KEY = os.path.dirname(os.path.abspath(__file__)), "unsu-test-key-h2"
EVERY = {"Interval": "10s", "Timeout": "3s", "Notes": "a note", "Status": "warning", "SuccessBeforePassing": 2, "FailuresBeforeWarning": 3, "FailuresBeforeCritical": 4,
         "DeregisterCriticalServiceAfter": "72h", "OutputMaxSize": 100}
TLS = {"TLSServerName": "name.test", "TLSSkipVerify": True}
CHECKS = {
    "http-little": {"HTTP": "http://127.0.0.1:1/x", "Interval": "10s"},
    "http-all": {"HTTP": "https://127.0.0.1:1/x?a=<b>&c=ü", "Method": "POST", "Header": {"X-One": ["1", "2"], "Authorization": [f"Bearer {KEY}"]}, "Body": '{"a":\n"<ü>"}', "DisableRedirects": True} | TLS | EVERY,
    "tcp-all": {"TCP": "127.0.0.1:1", "TCPUseTLS": True} | TLS | EVERY,
    "udp-all": {"UDP": "127.0.0.1:1"} | EVERY,
    "grpc-all": {"GRPC": "127.0.0.1:1/svc", "GRPCUseTLS": True} | TLS | EVERY,
    "h2ping-default": {"H2PING": "127.0.0.1:1", "Interval": "10s"},
    "h2ping-plain": {"H2PING": "127.0.0.1:1", "H2PingUseTLS": False} | TLS | EVERY,
    "script-all": {"ScriptArgs": ["sh", "-c", "exit 0 # <&> ü"], "Shell": "/bin/sh"} | EVERY,
    "script-args": {"Args": ["true"], "Interval": "10s"},
    "docker-all": {"DockerContainerID": "abc", "Shell": "/bin/sh", "ScriptArgs": ["true"]} | EVERY,
    "alias-service": {"AliasService": "target"},
    "alias-node": {"AliasNode": "s1"},
    "alias-both": {"AliasNode": "s1", "AliasService": "target", "Notes": "n"},
    "ttl-all": {"TTL": "72h"} | {k: v for k, v in EVERY.items() if k not in ("Interval", "Timeout")},
    "ttl-odd": {"TTL": "1h1m1.5s"},
    "of-a-service": {"ServiceID": "target", "TTL": "72h", "Token": KEY},
    "two-kinds": {"HTTP": "http://127.0.0.1:1", "TCP": "127.0.0.1:1", "Interval": "10s"},
    "typed": {"Type": "tcp", "TCP": "127.0.0.1:1", "Interval": "300ms"},
}
UP = {"DestinationName": "db", "LocalBindPort": 9191, "Config": {"connect_timeout_ms": 1000, "f": 1.5}, "MeshGateway": {"Mode": "local"}}
ALL = {"Tags": ["a", "B", "ü<"], "Meta": {"k": "v", "Two": ""}, "Address": "10.0.0.1", "Weights": {"Passing": 5, "Warning": 0}, "EnableTagOverride": True,
       "TaggedAddresses": {"lan": {"Address": "10.0.0.2", "Port": 81}, "wan": {"Address": "192.0.2.1", "Port": 82}}}
SERVICES = {
    "target": {"Name": "target"},
    "all": {"ID": "all", "Name": "web", "Port": 80, "Token": KEY} | ALL,
    "ports": {"Name": "ports", "Ports": [{"Name": "http", "Port": 8080, "Default": True}, {"Name": "adm", "Port": 8081}]},
    "socket": {"Name": "socket", "SocketPath": "/run/x.sock"},
    "locality": {"Name": "locality", "Locality": {"Region": "r1", "Zone": "z1"}},
    "ai": {"Name": "ai", "AI": {}},
    "native": {"Name": "native", "Port": 1, "Connect": {"Native": True}},
    "one-check": {"Name": "one-check", "Check": {"TTL": "72h"}, "Token": KEY},
    "checks": {"Name": "checks", "Checks": [{"TTL": "72h", "Name": "first"}, {"CheckID": "own-id", "TCP": "127.0.0.1:1", "Interval": "10s"}, {"HTTP": "http://127.0.0.1:1", "Interval": "10s"}]},
    "proxy": {"Name": "proxy", "Kind": "connect-proxy", "Port": 21000, "Proxy": {
        "DestinationServiceName": "web", "DestinationServiceID": "all", "LocalServiceAddress": "127.0.0.1", "LocalServicePort": 80, "Config": {"protocol": "http", "n": 1}, "Mode": "transparent",
        "TransparentProxy": {"OutboundListenerPort": 15001, "DialedDirectly": True}, "MeshGateway": {"Mode": "remote"}, "Upstreams": [UP], "Expose": {"Checks": True, "Paths": [{"Path": "/h", "LocalPathPort": 80, "ListenerPort": 21500, "Protocol": "http"}]}}},
    "mesh-gateway": {"Name": "mesh-gateway", "Kind": "mesh-gateway", "Port": 443},
    "terminating": {"Name": "terminating", "Kind": "terminating-gateway", "Port": 444},
    "ingress": {"Name": "ingress", "Kind": "ingress-gateway", "Port": 445},
    "api-gateway": {"Name": "api-gateway", "Kind": "api-gateway", "Port": 446},
    "sidecar": {"Name": "sidecar", "Port": 90, "Token": KEY, "Connect": {"SidecarService": {}}},
    "sidecar-own": {"Name": "sidecar-own", "Port": 91, "Connect": {"SidecarService": {"Port": 21100, "Tags": ["s"], "Proxy": {"Upstreams": [UP]}, "Check": {"TTL": "72h"}}}},
    "SPELLING": {"Name": "SPELLING", "Port": 1}, "spelling": {"Name": "spelling", "Port": 2}, "Spelling-in-id": {"ID": "Spelling", "Name": "other", "Port": 3},
    "odd-id": {"ID": "a/b c:ü.tmp", "Name": "odd"},
}
FILE = {"services": [{"name": "from-file", "port": 7, "token": KEY, "check": {"ttl": "72h"}}], "checks": [{"id": "file-check", "name": "file-check", "ttl": "72h"}]}


def ident(name, text):
    d = json.loads(text)
    i = d.get("Service", {}).get("ID") or d.get("Check", {}).get("CheckID") or d.get("CheckID") or d.get("ServiceID") or ""
    return name.replace(hashlib.sha256(i.encode()).hexdigest(), f"SHA256({i})")


def look(lab, seen):
    """Says every file below services/ and checks/ that is new, changed or gone since the last look."""
    text = podman("exec", lab.pre + "c1", "sh", "-c", "cd /consul/data; for f in $(find services checks -type f 2>/dev/null | sort); do echo \"$(stat -c '%a' $f) $f $(base64 $f | tr -d '\\n')\"; done")
    now = {}
    for l in text.splitlines():
        mode, name, *b = l.split(" ")
        now[name] = mode, base64.b64decode("".join(b)).decode()
    for name in sorted(now.keys() | seen.keys()):
        if name not in now:
            lab.say(f"   gone: {ident(name, seen[name][1])}")
        elif now[name] != seen.get(name):
            lab.say(f"   {'changed' if name in seen else 'new'}: {ident(name, now[name][1])} {now[name][0]} {now[name][1]!r}")
    seen.clear()
    seen.update(now)


def differ(lab, old, new):
    for kind in old:
        for k in sorted(old[kind].keys() | new[kind].keys()):
            a, b = old[kind].get(k), new[kind].get(k)
            if a != b:
                lab.say(f"   {kind} {k}: " + ("is gone" if b is None else "is new" if a is None else str({f: (a.get(f), b.get(f)) for f in sorted(a.keys() | b.keys()) if a.get(f) != b.get(f)})))


def stand(lab, text):
    s, c = lab.get("c1", "/v1/agent/services").json(), lab.get("c1", "/v1/agent/checks").json()
    lab.say(f"=== {text}: {len(s)} services, {len(c)} checks")
    return {"services": s, "checks": {k: {a: b for a, b in v.items() if a not in ("Status", "Output")} for k, v in c.items()}}


if __name__ == "__main__":
    with Lab("h2files", 161, sys.argv[1]) as lab:
        lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
        lab.agent("c1", 21, "-enable-script-checks", "-node-id=", join=[11], files={"file.json": json.dumps(FILE)}, create=["-e", "DOCKER_HOST=tcp://127.0.0.1:1"])
        lab.ready("c1")
        lab.say(f"load {os.getloadavg()[0]:.0f}")
        seen = {}
        look(lab, seen)
        lab.say("   (above: what is there with one service and one check from a file, and nothing over HTTP)")
        for n, d in SERVICES.items():
            lab.do("c1", "/v1/agent/service/register", d)
            look(lab, seen)
        for n, d in CHECKS.items():
            lab.do("c1", "/v1/agent/check/register", {"ID": n, "Name": n.replace("-", " ")} | d)
            look(lab, seen)
        lab.say("=== the token of the request, not of the body")
        for path, body in (("service/register", {"Name": "token-head", "Check": {"TTL": "72h"}}), ("check/register", {"Name": "token-head-check", "TTL": "72h"})):
            lab.say(f"c1: PUT /v1/agent/{path} {json.dumps(body)} with X-Consul-Token -> {lab.get('c1', '/v1/agent/' + path, method='PUT', body=body, headers={'X-Consul-Token': KEY})}")
            look(lab, seen)
        lab.say("=== what is in files comes over HTTP as well, and the other way round")
        lab.do("c1", "/v1/agent/service/register", {"Name": "from-file", "Port": 8})
        look(lab, seen)
        lab.do("c1", "/v1/agent/service/maintenance/from-file?enable=true&reason=work")
        lab.do("c1", "/v1/agent/maintenance?enable=true&reason=node-work")
        for c, how in (("file-check", "pass"), ("service:from-file", "warn"), ("ttl-all", "fail")):
            lab.do("c1", f"/v1/agent/check/{how}/{c}?note=beat")
        look(lab, seen)
        old = stand(lab, "before the restart")
        lab.signal("c1", "KILL")
        at = time.time()
        lab.start("c1")
        lab.ready("c1")
        time.sleep(3)
        new = stand(lab, "after the restart")
        differ(lab, old, new)
        lab.logs("c1", r"\[(WARN|ERROR)\].*(service|check)", at, at + 5)
        look(lab, seen)
        if sys.argv[1] == "1":
            shutil.rmtree(HERE + "/data", ignore_errors=True)
            podman("cp", lab.pre + "c1:/consul/data", HERE + "/data")
            os.unlink(HERE + "/data/checkpoint-signature")  # a UUID and a text for people
        lab.say("=== one goes: a service with a sidecar, one with checks, a check")
        for p in ("service/deregister/sidecar-own", "service/deregister/checks", "check/deregister/ttl-all"):
            lab.do("c1", f"/v1/agent/{p}")
            look(lab, seen)
        lab.say("=== the way back: services/ and checks/ are moved away while the agent is down, and back again")
        old = stand(lab, "before")
        for step in ("mkdir aside; mv services checks aside", "rm -rf services checks; mv aside/* ."):
            lab.signal("c1", "KILL")
            podman("run", "--rm", "--network", "none", "--volumes-from", lab.pre + "c1", "--entrypoint", "sh", lab.image, "-c", f"cd /consul/data; {step}")
            lab.start("c1")
            lab.ready("c1")
            time.sleep(3)
            new = stand(lab, f"after `{step}`")
        differ(lab, old, new)
