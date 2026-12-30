#!/usr/bin/env python3
"""B5, the server of a client agent is cut off from the other two (docs/protocol/agent.md 11.4). b5cut.py RUN, 5 minutes
Three servers and the client agent c1, which has a stream at one of them. A firewall rule in that server's own network namespace drops
port 8300 between the servers for 60 s, both ways; gossip and the agent's connections stay. Once a follower, once the leader."""
import os, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
from lab import Lab, podman, subscription  # noqa: E402

S = ("s1", "s2", "s3")
with Lab("b5cut", 112, sys.argv[1], grpc=True) as lab:
    for i, n in enumerate(S):
        lab.agent(n, 11 + i, "-bootstrap-expect=3", server=True, join=[11, 12, 13])
    lab.agent("c1", 21, join=[11, 12, 13])
    lab.ready("c1")
    names = {f"{lab.agents[n]}:8300": n for n in S}
    ids = {n: lab.get(n, "/v1/agent/self").json()["Config"]["NodeID"] for n in S}
    time.sleep(30)  # until all three vote

    def leader(at=S):
        while True:
            for n in at:
                a = lab.get(n, "/v1/status/leader", timeout=3)
                if a.code == 200 and a.json() in names:
                    return names[a.json()]
            time.sleep(0.2)

    def reg(port, at=S):
        n = leader(at)
        a = lab.get(n, "/v1/catalog/register", method="PUT", body={"Node": "n1", "Address": "192.0.2.1", "Service": {"Service": "web", "Port": port}})
        lab.say(f"=== port {port} is written at {n}: {a}", a.at)

    def told(a):
        return f"{a.code}, index {a.head.get('X-Consul-Index')}, " + (f"ports {[e['Service']['Port'] for e in a.json()]}" if a.code == 200 else a.text.strip()[:200])

    stop = threading.Event()

    def waits():
        index = 1
        while not stop.is_set():
            a = lab.get("c1", f"/v1/health/service/web?index={index}&wait=60s", timeout=90)
            lab.say(f"   c1: waits with {index}: {told(a)}, after {a.took:.2f} s", a.at + a.took)
            index = a.head.get("X-Consul-Index") or 1
            time.sleep(0.2)
    reg(1)
    begin = time.time()
    t = threading.Thread(target=waits)
    t.start()
    port = 1
    for which in ("a follower", "the leader"):
        time.sleep(3)
        use = [m["to"] for m in list(lab.events) if m["kind"] == "grpc" and m["from"] == "c1"][-1]
        if (leader() == use) != (which == "the leader"):
            to = use if which == "the leader" else next(n for n in S if n != use)
            lab.do(leader(), f"/v1/operator/raft/transfer-leader?id={ids[to]}", method="POST")
            time.sleep(5)
        others = [n for n in S if n != use]
        lab.say(f"=== c1's stream is at {use}, {leader()} leads: {use} is cut off from {others}")
        lab.subscribe(use, {f"at {use}": subscription(1, "web")})
        time.sleep(1)
        pid = podman("inspect", "--format", "{{.State.Pid}}", lab.pre + use).strip()
        nft = lambda text: subprocess.run(["podman", "unshare", "nsenter", "-t", pid, "-n", "nft", "-f", "-"], input=text, text=True, check=True)
        ips = "{" + ",".join(lab.agents[n] for n in others) + "}"
        nft("table ip m10 {\n" + "".join(f" chain {hook} {{ type filter hook {hook} priority 0; ip {way} {ips} tcp dport 8300 drop; ip {way} {ips} tcp sport 8300 drop; }}\n" for hook, way in (("input", "saddr"), ("output", "daddr"))) + "}\n")
        cut = time.time()
        time.sleep(15)
        port += 1
        reg(port, others)
        time.sleep(3)
        lab.subscribe(use, {f"new, at {use}": subscription(1, "web")})
        for q in ("index=1&wait=2s", "index=1&wait=2s&passing", "stale"):
            lab.say(f"   c1: ?{q}: {told(lab.get('c1', '/v1/health/service/web?' + q))}")
        time.sleep(cut + 60 - time.time())
        nft("delete table ip m10\n")
        lab.say("=== the cut ends")
        time.sleep(20)
        port += 1
        reg(port)
        time.sleep(5)
    stop.set()
    reg(port + 1)
    t.join()
    lab.grpc("c1", begin)
    lab.logs("c1", r"rpcclient.health|router.manager|agent.client: ", begin)
