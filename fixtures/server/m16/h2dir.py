#!/usr/bin/env python3
"""H2: every file below data_dir of a client and of servers that found their node ID by themselves (docs/protocol/agent.md 5.6). h2dir.py RUN
s1 as it comes, with c1 (raft/peers.info is a text for people and is not kept here); b1 with the older store of Raft; a1 with ACLs and tokens that are kept, with c2; k1 with `encrypt`; each a cluster of its own."""
import json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../m9")
from lab import Lab, podman  # noqa: E402

KEY = "unsu-test-key-h2"
ACL = {"acl": {"enabled": True, "default_policy": "deny", "enable_token_persistence": True, "tokens": {"initial_management": KEY + "-root", "agent": KEY + "-root"}}}


def tree(lab, n, text):
    lab.say(f"=== {n}: {text}")
    lab.files(n, "/consul/data")


with Lab("h2dir", 162, sys.argv[1]) as lab:
    own = "-node-id="  # the flag of lab.py without a value: the agent makes an ID of its own
    lab.agent("s1", 11, "-bootstrap-expect=1", own, server=True)
    lab.agent("b1", 12, "-bootstrap-expect=1", own, server=True, files={"x.json": json.dumps({"raft_logstore": {"backend": "boltdb"}})})
    lab.agent("a1", 13, "-bootstrap-expect=1", own, server=True, files={"x.json": json.dumps(ACL)})
    lab.agent("k1", 14, "-bootstrap-expect=1", own, "-encrypt=dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=", server=True)
    lab.agent("c1", 21, own, join=[11])
    lab.agent("c2", 22, own, join=[13], files={"x.json": json.dumps(ACL)})
    for n in ("s1", "b1", "k1", "c1"):
        lab.ready(n)
    head = {"X-Consul-Token": KEY + "-root"}
    while "serfHealth" not in lab.get("c2", "/v1/health/node/c2", headers=head).text:
        time.sleep(0.2)
    lab.say(f"load {os.getloadavg()[0]:.0f}")
    for n in lab.agents:
        tree(lab, n, "nothing done yet")
    for n in lab.agents:
        lab.say(f"   node-id of {n}: " + podman("exec", lab.pre + n, "sh", "-c", "od -An -c /consul/data/node-id | tr -d '\\n'; echo; cat /consul/data/node-id") + " and the agent says " + str(lab.get(n, "/v1/agent/self", headers=head).json()["Config"]["NodeID"]))
    for n in ("a1", "c2"):
        for t in ("default", "agent", "agent_recovery", "replication", "config_file_service_registration", "dns"):
            a = lab.get(n, f"/v1/agent/token/{t}", method="PUT", body={"Token": f"{KEY}-{t}" if t != "agent" else KEY + "-root"}, headers=head)
            lab.say(f"{n}: PUT /v1/agent/token/{t} -> {a}")
    for n in ("s1", "b1"):
        for i in range(20):
            lab.get(n, f"/v1/kv/k{i}", method="PUT", body="v")
        snap = lab.get(n, "/v1/snapshot")
        lab.say(f"{n}: a snapshot of {len(snap.raw) > 0} is restored: {lab.get(n, '/v1/snapshot', method='PUT', body=snap.raw)}")
    lab.do("c1", "/v1/agent/service/register", {"Name": "web"})
    lab.do("s1", "/v1/agent/service/register", {"Name": "web", "Check": {"TTL": "72h"}})
    time.sleep(2)
    for n in ("s1", "b1", "a1", "c1", "c2"):
        tree(lab, n, "after tokens, a snapshot that was restored, a service")
    for n in ("a1", "c2"):
        lab.say(f"   its tokens: " + podman("exec", lab.pre + n, "sh", "-c", "cat /consul/data/acl-tokens.json", check=False))
    lab.say("   the first bytes of the stores: " + podman("exec", lab.pre + "s1", "sh", "-c", "cd /consul/data/raft; for f in wal/* raft.db; do [ -f $f ] && echo $f $(head -c 32 $f | od -An -tx1); done; cat snapshots/*/meta.json ../server_metadata.json"))
    lab.say("   the same of b1: " + podman("exec", lab.pre + "b1", "sh", "-c", "cd /consul/data/raft; for f in wal/* raft.db; do [ -f $f ] && echo $f $(head -c 32 $f | od -An -tx1); done; true"))
    lab.say("=== b1 and s1 start again with the other store")
    for n, conf in (("b1", {}), ("s1", {"raft_logstore": {"backend": "boltdb"}})):
        lab.get(n, "/v1/kv/late", method="PUT", body="v")  # in the log alone, not in a snapshot
        lab.signal(n, "KILL")
        lab.put(n, "x.json", json.dumps(conf))
        at = time.time()
        lab.start(n)
        time.sleep(15)
        lab.say(f"   {n}: the keys are {lab.get(n, '/v1/kv/?keys')}, late: {lab.get(n, '/v1/kv/late').code}")
        lab.logs(n, r"(?i)boltdb|logstore|log store|\bwal\b", at)
        tree(lab, n, "with the other store")
