"""E2: which keys a reload takes. A server and a client get a file with many keys, then one with all of them changed and a reload, then a start with
the same file. The keys that the limits here would hide are in e2slow.py. DebugConfig of the three, and for the keys whose effect can be seen from outside, the effect. Usage: e2keys.py RUN"""
import json, re, subprocess, sys, time
from ops import Lab, ask, load, self_

RUN = sys.argv[1]
OLD = {
    "check_update_interval": "5m", "discard_check_output": False, "enable_script_checks": False, "disable_remote_exec": True,
    "leave_on_terminate": True, "skip_leave_on_interrupt": False, "enable_debug": False, "session_ttl_min": "10s", "translate_wan_addrs": False, "disable_host_node_id": True, "retry_interval": "30s",
    "dns_config": {"only_passing": False, "node_ttl": "1s", "udp_answer_limit": 3, "max_stale": "87600h", "enable_truncate": False},
    "http_config": {"response_headers": {"X-Test": "old"}, "block_endpoints": [], "use_cache": True},
    "limits": {"http_max_conns_per_client": 200, "rpc_rate": 100000, "rpc_max_burst": 100000, "rpc_max_conns_per_client": 100, "rpc_handshake_timeout": "5s", "kv_max_value_size": 524288, "txn_max_req_len": 524288,
               "request_limits": {"mode": "disabled", "read_rate": -1, "write_rate": -1}},
    "cache": {"entry_fetch_max_burst": 2, "entry_fetch_rate": 100000}, "performance": {"leave_drain_time": "5s", "rpc_hold_timeout": "7s"},
    "ui_config": {"enabled": False}, "acl": {"tokens": {"default": "unsu-test-key-old"}}, "services": [{"id": "f", "name": "old", "port": 1}],
}
NEW = {
    "check_update_interval": "1m", "discard_check_output": True, "enable_script_checks": True, "disable_remote_exec": False,
    "leave_on_terminate": False, "skip_leave_on_interrupt": True, "enable_debug": True, "session_ttl_min": "20s", "translate_wan_addrs": True, "disable_host_node_id": False, "retry_interval": "31s",
    "dns_config": {"only_passing": True, "node_ttl": "9s", "udp_answer_limit": 5, "max_stale": "1h", "enable_truncate": True},
    "http_config": {"response_headers": {"X-Test": "new"}, "block_endpoints": ["/v1/status"], "use_cache": False},
    "limits": {"http_max_conns_per_client": 7, "rpc_rate": 5, "rpc_max_burst": 5, "rpc_max_conns_per_client": 50, "rpc_handshake_timeout": "6s", "kv_max_value_size": 10, "txn_max_req_len": 10,
               "request_limits": {"mode": "enforcing", "read_rate": 3, "write_rate": 3}},
    "cache": {"entry_fetch_max_burst": 3, "entry_fetch_rate": 5}, "performance": {"leave_drain_time": "1s", "rpc_hold_timeout": "8s"},
    "ui_config": {"enabled": True}, "acl": {"tokens": {"default": "unsu-test-key-new"}}, "services": [{"id": "f", "name": "new", "port": 2}],
    "ports": {"dns": 8601}, "watches": [{"type": "key", "key": "w", "handler_type": "script", "args": ["sh", "-c", "cat >>/tmp/watch"]}],
}
SERVER_OLD = {"raft_snapshot_threshold": 16384, "raft_snapshot_interval": "30s", "raft_trailing_logs": 10240, "autopilot": {"cleanup_dead_servers": True}, "default_query_time": "300s", "max_query_time": "600s"}
SERVER_NEW = {"raft_snapshot_threshold": 8, "raft_snapshot_interval": "1s", "raft_trailing_logs": 11, "autopilot": {"cleanup_dead_servers": False}, "default_query_time": "200s", "max_query_time": "500s",
              "config_entries": {"bootstrap": [{"kind": "service-defaults", "name": "late", "protocol": "http"}]}}


def flat(d, pre=""):
    return {k2: v2 for k, v in d.items() for k2, v2 in (flat(v, pre + k + ".") if isinstance(v, dict) and v else {pre + k: v}).items()}


def effects(lab, n):
    """What can be seen of the keys from outside."""
    t = time.time()
    say = lab.say
    say(f"   -- the effects on {n}")
    a = lab.get(n, "/v1/catalog/nodes")
    say(f"   http_config.response_headers: X-Test {a.head.get('X-Test')}")
    say(f"   http_config.block_endpoints, /v1/status: {lab.get(n, '/v1/status/leader').code}; enable_debug, /debug/pprof/cmdline: {lab.get(n, '/debug/pprof/cmdline').code}; ui: {lab.get(n, '/ui/').code}")
    say(f"   enable_script_checks: {ask_(lab, n, 'PUT', '/v1/agent/check/register', {'Name': 'script', 'Args': ['true'], 'Interval': '60s'})}")
    lab.get(n, "/v1/agent/service/register", method="PUT", body={"Name": "warn", "Check": {"CheckID": "ttl", "TTL": "10m"}})
    lab.get(n, "/v1/agent/check/warn/ttl?note=output", method="PUT")
    time.sleep(1)
    say(f"   discard_check_output: {lab.get(n, '/v1/agent/checks').json().get('ttl', {}).get('Output')!r}")
    for port in (8600, 8601):
        r = subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-c", DNS, lab.agents[n], str(port), "warn.service.consul"], capture_output=True, text=True)
        say(f"   dns_config.only_passing, a service with a warning, port {port}: {r.stdout.strip() or r.stderr.strip().splitlines()[-1]}")
        r = subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-c", DNS, lab.agents[n], str(port), f"{n}.node.consul"], capture_output=True, text=True)
        say(f"   dns_config.node_ttl, port {port}: {r.stdout.strip() or r.stderr.strip().splitlines()[-1]}")
    r = subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-c", CONNS, lab.agents[n]], capture_output=True, text=True)
    say(f"   limits.http_max_conns_per_client: of 12 connections at once {r.stdout.strip()}")
    codes = [lab.send(n, f"/v1/kv/x{i}", method="PUT", body=b"longer than ten") for i in range(20)]
    codes = [c.get() for c in codes]
    say(f"   limits (rpc_rate, request_limits, kv_max_value_size), 20 writes of 15 bytes at once: { {c.code: sum(x.code == c.code for x in codes) for c in codes} }; " + "; ".join(sorted({re.sub(r'x[0-9]+', 'xN', c.text.strip())[:200] for c in codes if c.code != 200})))
    say(f"   services: {[(s['Service'], s['Port']) for s in lab.get(n, '/v1/agent/services').json().values() if s['ID'] == 'f']}")
    say(f"   acl.tokens.default: tokens on the wire { {json.dumps(tok(m['body'])) for m in lab.events if m['kind'] == 'call' and m['from'] == n and m['at'] > t} }")


def tok(b):
    """The token of an RPC."""
    if isinstance(b, dict):
        for k, v in b.items():
            if k == "Token":
                return v
            if (r := tok(v)) is not None:
                return r
    return None


def ask_(lab, n, m, path, body):
    a = lab.get(n, path, method=m, body=body)
    return f"{a.code} {a.text.strip()[:150]!r}"


DNS = """
import socket, struct, sys
q = b"\\x12\\x34\\x01\\0\\0\\1\\0\\0\\0\\0\\0\\0" + b"".join(bytes([len(x)]) + x.encode() for x in sys.argv[3].split(".")) + b"\\0\\0\\1\\0\\1"
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.settimeout(3); s.connect((sys.argv[1], int(sys.argv[2]))); s.send(q); r = s.recv(9999)
n = struct.unpack(">H", r[6:8])[0]
print("code", r[3] & 15, "answers", n, *(["TTL", struct.unpack(">I", r[len(q) + 6:len(q) + 10])[0]] if n else []))
"""
CONNS = """
import socket, sys, time
ok = 0; ss = []
for i in range(12):
    s = socket.create_connection((sys.argv[1], 8500)); s.settimeout(1); ss.append(s)
    try:
        s.sendall(b"GET /v1/agent/checks HTTP/1.1\\r\\nHost: x\\r\\n\\r\\n"); d = s.recv(99)
        ok += d.startswith(b"HTTP/1.1 200")
        last = d[:40]
    except OSError as e: last = e
print(ok, "were served; the last one:", last)
"""

with Lab("e2keys", 214, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True, files={"own.json": json.dumps(OLD | SERVER_OLD)})
    lab.ready("s1")
    lab.agent("c1", 31, join=[11], files={"own.json": json.dumps(OLD)})
    lab.ready("c1")
    # reload and restart each server and client; the client first, as the limits of the server would spoil it
    for n, new in (("c1", NEW), ("s1", NEW | SERVER_NEW)):
        lab.say(f"=== {n} with the first file")
        a = flat(self_(lab, n)["DebugConfig"])
        effects(lab, n)
        for id in ("check/deregister/script", "service/deregister/warn"):
            lab.get(n, "/v1/agent/" + id, method="PUT")
        lab.put(n, "own.json", json.dumps(new))
        t = time.time()
        ask(lab, n, "PUT", "/v1/agent/reload")
        time.sleep(3)
        lab.logs(n, "WARN|ERROR|eload|snapshot", t)
        b = flat(self_(lab, n)["DebugConfig"])
        lab.say(f"   DebugConfig of {n} after the reload: " + ("; ".join(f"{k}: {json.dumps(a.get(k))} -> {json.dumps(b.get(k))}" for k in sorted(a.keys() | b.keys()) if a.get(k) != b.get(k) and k != "Services") or "no change"))
        lab.get(n, "/v1/kv/w", method="PUT", body="1")
        effects(lab, n)
        if n == "s1":
            for i in range(30):
                lab.get(n, f"/v1/kv/snap{i}", method="PUT", body="1")
                time.sleep(0.05)
            time.sleep(6)
            lab.logs(n, "snapshot", t)
            lab.say(f"   config_entries.bootstrap: {lab.get(n, '/v1/config/service-defaults/late')}")
            lab.say(f"   autopilot: {lab.get(n, '/v1/operator/autopilot/configuration')}")
        r = subprocess.run(["podman", "exec", lab.pre + n, "cat", "/tmp/watch"], capture_output=True, text=True)
        lab.say(f"   watches: the handler has {(r.stdout or r.stderr)[:200]!r}")
        for id in ("check/deregister/script", "service/deregister/warn"):
            lab.get(n, "/v1/agent/" + id, method="PUT")
        lab.signal(n, "TERM", "leave_on_terminate was true, is false in the file since the reload")
        lab.start(n)
        end = time.time() + 40
        while time.time() < end and (lab.get(n, "/v1/agent/self", timeout=3).code != 200):
            time.sleep(0.3)
        time.sleep(3)
        x = lab.get(n, "/v1/agent/self")
        if x.code == 200:
            c = flat(x.json()["DebugConfig"])
            lab.say(f"   DebugConfig of {n} after a new start, what the reload did not change: " + "; ".join(f"{k}: {json.dumps(b.get(k))} -> {json.dumps(c.get(k))}" for k in sorted(c.keys() | b.keys()) if c.get(k) != b.get(k)))
        else:
            lab.say(f"   {n} does not answer: {x}")
            lab.logs(n, "ERROR", t)
