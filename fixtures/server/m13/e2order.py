"""E2: a reload that fails half way: what has been taken before the step that fails. Every file but the first changes the same eight things and has one fault.
And TLS: a certificate that is changed in place, a server that had none, verify_incoming. Usage: e2order.py RUN"""
import json, re, subprocess, sys, time
from ops import UNSU, Lab, ask, cli, load, podman

RUN = sys.argv[1]
# With `defaults` an agent of unsu speaks TLS to its servers, also without `verify_outgoing`; s1 has none at first.
BLOCK = "https" if UNSU else "defaults"
TLS = {BLOCK: {"ca_file": "/tmp/ca.pem", "cert_file": "/tmp/cert.pem", "key_file": "/tmp/key.pem"}}


def file(i, **more):
    return json.dumps({"services": [{"name": f"file-{i}", "port": 1}], "checks": [{"id": f"check-{i}", "name": "c", "ttl": "10m"}], "log_level": "debug" if i % 2 else "info", "node_meta": {"m": str(i)}, "acl": {"tokens": {"default": f"unsu-test-key-{i}"}},
                       "dns_config": {"node_ttl": f"{i + 10}s"}, "limits": {"http_max_conns_per_client": 100 + i, "rpc_rate": 10000 + i}, "discard_check_output": bool(i % 2),
                       "tls": TLS, "ports": {"https": 8501}, "watches": [{"type": "key", "key": f"w{i}", "handler_type": "script", "args": ["true"]}]} | more)


NET = """
import socket, ssl, struct, sys, hashlib
what, host = sys.argv[1:3]
if what == "ttl":
    q = b"\\x12\\x34\\x01\\0\\0\\1\\0\\0\\0\\0\\0\\0" + b"".join(bytes([len(x)]) + x.encode() for x in "c1.node.consul".split(".")) + b"\\0\\0\\1\\0\\1"
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.settimeout(3); s.connect((host, 8600)); s.send(q); r = s.recv(9999)
    print(struct.unpack(">I", r[len(q) + 6:len(q) + 10])[0])
elif what == "conns":
    ok = 0; ss = []
    for i in range(130):
        s = socket.create_connection((host, 8500)); s.settimeout(1); ss.append(s)
        s.sendall(b"GET /v1/agent/checks HTTP/1.1\\r\\nHost: x\\r\\n\\r\\n")
        try: ok += s.recv(99).startswith(b"HTTP/1.1 200")
        except OSError: pass
    print(ok)
else:
    c = ssl.create_default_context(); c.check_hostname = False; c.verify_mode = ssl.CERT_NONE
    try:
        with c.wrap_socket(socket.create_connection((host, 8501), timeout=3)) as s:
            print("certificate", hashlib.sha256(s.getpeercert(True)).hexdigest()[:8], end=", ")
            s.sendall(b"GET /v1/status/leader HTTP/1.0\\r\\n\\r\\n"); print(s.recv(12)[9:].decode() or "closed")
    except OSError as e: print("no answer:", e)
"""


def net(lab, what, n="c1"):
    r = subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-c", NET, what, lab.agents[n]], capture_output=True, text=True)
    return r.stdout.strip() or r.stderr.strip().splitlines()[-1]


def tok(b):
    for k, v in b.items() if isinstance(b, dict) else ():
        if k == "Token":
            return v
        if (r := tok(v)) is not None:
            return r


with Lab("e2order", 220, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    make = "cd /tmp && consul tls ca create >/dev/null && for i in 0 1 2; do consul tls cert create -server >/dev/null; done; "
    if UNSU:  # which has no `tls` yet
        pem = podman("run", "--rm", "--network", "none", "--entrypoint", "sh", lab.image, "-c", make + "for f in *.pem; do echo \"== $f\"; cat $f; done")
        pem = dict(re.findall(r"(?ms)^== (\S+)\n(.*?)(?=^== |\Z)", pem))
    else:
        cli(lab, "s1", "sh", "-c", make + "cat /tmp/dc1-server-consul-1.pem | wc -l", sh=True)
        pem = {f: cli(lab, "s1", "cat", "/tmp/" + f, sh=True, note=False).stdout for f in ("consul-agent-ca.pem", *(f"dc1-server-consul-{i}{k}.pem" for i in (0, 1) for k in ("", "-key")))}

    def cert(n, i):
        for name, f in (("ca", "consul-agent-ca"), ("cert", f"dc1-server-consul-{i}"), ("key", f"dc1-server-consul-{i}-key")):
            lab.put(n, f"/tmp/{name}.pem", pem[f + ".pem"])
        cli(lab, n, "sh", "-c", "chmod 644 /tmp/*.pem", sh=True, note=False)
    lab.agent("c1", 31, join=[11], files={"own.json": file(0)} | {f"/tmp/{name}.pem": pem[f + ".pem"] for name, f in (("ca", "consul-agent-ca"), ("cert", "dc1-server-consul-0"), ("key", "dc1-server-consul-0-key"))}, level=None)
    lab.ready("c1")
    lab.get("c1", "/v1/agent/service/register", method="PUT", body={"Name": "http", "Port": 1})
    lab.get("c1", "/v1/agent/check/register", method="PUT", body={"Name": "ttl", "TTL": "10m"})

    def see(level=True):
        lab.get("c1", "/v1/agent/check/pass/ttl?note=n", method="PUT")
        t = time.time()
        lab.get("c1", "/v1/kv/nokey")
        time.sleep(1)
        token = {tok(m["body"]) for m in lab.events if m["kind"] == "call" and m["from"] == "c1" and m["at"] > t and m["method"] == "KVS.Get"}
        mark = f"/v1/agent/members?mark={t}"
        lab.get("c1", mark)
        time.sleep(0.3)
        lab.say(f"   services {sorted(lab.get('c1', '/v1/agent/services').json())}, checks { {k: c['Output'] for k, c in sorted(lab.get('c1', '/v1/agent/checks').json().items())} }; debug lines {any(mark in l for l in lab.output('c1'))}; "
                f"node_ttl {net(lab, 'ttl')}; HTTP connections {net(lab, 'conns')}; token {token}; catalog's node_meta {lab.get('s1', '/v1/catalog/node/c1').json()['Node']['Meta'].get('m')}; HTTPS {net(lab, 'tls')}")
    lab.say("=== the first file, 0")
    see()
    lab.say("=== 1: all changed, no fault")
    lab.put("c1", "own.json", file(1))
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    see()
    faults = {3: ("a key file that is not there", {"tls": {BLOCK: TLS[BLOCK] | {"key_file": "/nofile"}}}), 5: ("a service without a name after the good one", {"services": [{"name": "file-5", "port": 1}, {"port": 2}]}),
              7: ("a check of a service that is not there", {"checks": [{"id": "check-7", "name": "c", "ttl": "10m"}, {"name": "d", "ttl": "10m", "service_id": "nosvc"}]}), 9: ("a watch of an unknown type", {"watches": [{"type": "bogus", "args": ["true"]}]})}
    for i, (what, more) in faults.items():
        lab.say(f"=== {i - 1}: no fault")
        lab.put("c1", "own.json", file(i - 1))
        ask(lab, "c1", "PUT", "/v1/agent/reload")
        see()
        lab.say(f"=== {i}: {what}")
        lab.put("c1", "own.json", file(i, **more))
        ask(lab, "c1", "PUT", "/v1/agent/reload")
        see()
        for wait in (0, 10) if i == 3 else (0,):
            time.sleep(wait)
            lab.say(f"   {wait} s later the catalog has for c1: {sorted(s['ID'] for s in lab.get('s1', '/v1/catalog/node-services/c1').json()['Services'] or [])}, checks {sorted(c['CheckID'] for c in lab.get('s1', '/v1/health/node/c1').json())}")
    lab.say("=== the certificate is another one; its files keep their names")
    lab.put("c1", "own.json", file(0))
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    cert("c1", 1)
    lab.say(f"   before a reload: {net(lab, 'tls')}")
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    lab.say(f"   after it: {net(lab, 'tls')}")
    for verify in (True, False):
        lab.put("c1", "own.json", file(0, tls={BLOCK: TLS[BLOCK] | {"verify_incoming": verify}}))
        ask(lab, "c1", "PUT", "/v1/agent/reload")
        lab.say(f"   verify_incoming {verify}, asked without a certificate: {net(lab, 'tls')}")
    lab.say("=== s1 had no TLS; it gets a certificate and the port 8501 by a reload")
    cert("s1", 0)
    lab.put("s1", "own.json", json.dumps({"tls": TLS, "ports": {"https": 8501}}))
    ask(lab, "s1", "PUT", "/v1/agent/reload")
    lab.say(f"   {net(lab, 'tls', 's1')}")
