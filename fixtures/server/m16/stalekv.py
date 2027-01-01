"""A stale KV read without a token under the default policy `deny`: over RPC, over HTTP and through a client agent, with a leader and without one. Usage: stalekv.py RUN"""
import json, os, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m13")
from ops import Lab, load  # noqa: E402

RUN = sys.argv[1]
ROOT = "unsu-test-key-root"
ACL = f'-hcl=acl {{ enabled = true, default_policy = "deny", tokens {{ agent = "{ROOT}" }} }}'
S = ("s1", "s2", "s3")
CALL = """import json, sys
sys.path.insert(0, sys.argv[1])
from rpc_probe import Session
s = Session(sys.argv[2]); i = s.open()
for n, b in enumerate(json.loads(sys.argv[3])):
    h, r, t = s.call(i, "KVS.Get", b, n, timeout=40)
    print(json.dumps([h, r, round(t, 3)], default=repr))"""

with Lab("stalekv", 166, RUN) as lab:
    load(lab)
    for i, n in enumerate(S):
        lab.agent(n, 11 + i, "-bootstrap-expect=3", ACL, f'-hcl=acl {{ tokens {{ initial_management = "{ROOT}" }} }}', join=[11, 12, 13], server=True, create=["--cpus", "4"])
    lab.agent("c1", 31, ACL, join=[11, 12, 13], create=["--cpus", "4"])
    root = {"X-Consul-Token": ROOT}

    def until(what, f):
        for _ in range(600):
            if f():
                return
            time.sleep(0.2)
        raise SystemExit(f"no {what}")

    def leader(at):
        """The name of the leader that `at` knows, if the answer comes from a live one."""
        a = lab.get(at, "/v1/status/leader", headers=root)
        return next((n for n in S if a.code == 200 and lab.agents[n] + ":" in a.text), None)

    def rpc(n, *asks):
        bodies = [{"Datacenter": "dc1", "Key": k, "Token": t, "AllowStale": st} for k, t, st in asks]
        r = subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-B", "-c", CALL, HERE + "/../../wire/rpc-port", lab.agents[n], json.dumps(bodies)], capture_output=True, text=True)
        for (k, t, st), line in zip(asks, r.stdout.splitlines()):
            h, b, took = json.loads(line)
            lab.say(f"   RPC {n} KVS.Get {k} {'AllowStale' if st else 'default'} {'root' if t else 'no token'}: {took} s, Error {h and h['Error']!r}, body {json.dumps(b)}")
        if r.returncode:
            lab.say(f"   RPC {n}: {r.stderr.strip().splitlines()[-1]}")

    def http(n, k, token=False, stale=True):
        t = time.time()
        a = lab.get(n, f"/v1/kv/{k}" + ("?stale" if stale else ""), headers=root if token else {})
        lab.say(f"   HTTP {n} GET /v1/kv/{k}{'?stale' if stale else ''} {'root' if token else 'no token'}: {a.code} in {time.time() - t:.3f} s, {a.text!r}, {json.dumps({k: v for k, v in a.head.items() if k not in ('Date',)})}")
        if n == "c1":
            time.sleep(0.3)
            for m in list(lab.events):
                if m["at"] >= t and m["kind"] in ("call", "reply") and m["method"] == "KVS.Get" and "c1" in (m["from"], m["to"]):
                    lab.say(f"      {m['kind']} {m['from']} -> {m['to']} {json.dumps(m['body'] if m['kind'] == 'call' else m['reply'], default=repr)}" + (f" ERROR {m['error']!r}" if m.get("error") else ""), m["at"])

    def stale(n):
        rpc(n, ("here", "", True), ("none", "", True), ("here", ROOT, True), ("none", ROOT, True))
        for at in (n, "c1"):
            for k in ("here", "none"):
                http(at, k)
            http(at, "here", token=True)

    until("leader", lambda: leader("s1"))
    until("tokens", lambda: lab.get("s1", "/v1/acl/tokens", headers=root).code == 200)
    until("nodes", lambda: len(lab.get("s1", "/v1/catalog/nodes", headers=root).json()) == 4)
    a = lab.get("s1", "/v1/kv/here", method="PUT", headers=root, body="v")
    assert a.code == 200, a
    time.sleep(3)

    for survivor in ("a follower", "the leader"):
        lead = leader("s1")
        rest = [n for n in S if n != lead]
        last = rest[0] if survivor == "a follower" else lead
        lab.say(f"=== with a leader, {lead}")
        for n in (lead, rest[0]):
            stale(n)
            rpc(n, ("here", "", False), ("none", "", False))
            http(n, "here", stale=False)
        http("c1", "here", stale=False)
        load(lab)
        dead = [n for n in S if n != last]
        for n in dead:
            lab.signal(n, "KILL")
        t0 = time.time()
        lab.say(f"=== no leader: {survivor}, {last}, is left")
        for s in (1, 5, 15, 30, 60):
            time.sleep(max(0, t0 + s - time.time()))
            lab.say(f"--- {time.time() - t0:.1f} s after the kill; {last} names the leader {leader(last)}")
            stale(last)
        rpc(last, ("here", "", False), ("none", "", False))
        for n in (last, "c1"):
            http(n, "here", stale=False)
        load(lab)
        if survivor == "a follower":
            for n in dead:
                lab.start(n)
            until("new leader", lambda: leader(last) and all(lab.get(n, "/v1/kv/here", headers=root).code == 200 for n in (*S, "c1")))
            time.sleep(5)
