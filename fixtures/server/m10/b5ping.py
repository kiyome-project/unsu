#!/usr/bin/env python3
"""B5, PINGs without an answer (docs/protocol/agent.md 11.4). b5ping.py RUN, 5 minutes
One agent and three servers that feed.py plays. Key mute: after its snapshot the server answers no PING any more, the connection
stays. Key cut: a rule in the agent's network namespace drops every packet to and from the server that has its stream. A client waits on each."""
import json, os, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
from lab import Lab, podman  # noqa: E402

TAGS = {"acls": "0", "build": "2.1.1:294ca169", "dc": "dc1", "ft_fs": "1", "ft_si": "1", "raft_vsn": "3", "role": "consul", "segment": "", "vsn": "2", "vsn_max": "3", "vsn_min": "2"}
PORTS = ("8301", "8302", "8303")

with Lab("b5ping", 116, sys.argv[1]) as lab:
    lab.agent("c1", 21)
    inside = lambda *a, **kw: subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", *a], text=True, stdin=subprocess.PIPE, **kw)
    feed = inside(HERE + "/feed.py", lab.p + "1", *PORTS, stdout=subprocess.PIPE)
    lab.helpers.append(feed)
    tries = {}

    def listen():
        for m in map(json.loads, feed.stdout):
            if "method" in m:
                continue
            if m["what"] == "try":
                tries.setdefault(m["key"], []).append(m)
            lab.say(f"   server {m['server']}, connection {m['conn']}: {m['what']}" + (f" {m['n']} for {m['key']}, index {m['index']}" if m["what"] == "try" else ""), m["at"])
    threading.Thread(target=listen, daemon=True).start()
    fake = inside(HERE + "/../m9/fake.py", lab.p + "1", "9301", json.dumps([TAGS | {"port": p} for p in PORTS]), "3", lab.agents["c1"] + ":8301")
    time.sleep(20)
    begin = time.time()

    def client(key, seconds):
        index, end = 1, time.time() + seconds
        while time.time() < end:
            a = lab.get("c1", f"/v1/health/service/{key}?index={index}&wait=300s", timeout=max(5, end - time.time()))
            lab.say(f"   c1: waits for {key} with {index}: {a.code}, index {a.head.get('X-Consul-Index')}, {a.text.strip()[:200]!r}, after {a.took:.2f} s", a.at + a.took)
            index = a.head.get("X-Consul-Index") or 1
            time.sleep(0.2)
    lab.say("=== mute")
    client("mute", 100)
    t = threading.Thread(target=client, args=("cut", 130))
    t.start()
    time.sleep(3)
    port = PORTS[tries["cut"][-1]["server"] - 1]
    pid = podman("inspect", "--format", "{{.State.Pid}}", lab.pre + "c1").strip()
    rules = "table ip m10 {\n" + "".join(f" chain {hook} {{ type filter hook {hook} priority 0; tcp {way} {port} drop; }}\n" for hook, way in (("input", "sport"), ("output", "dport"))) + "}\n"
    subprocess.run(["podman", "unshare", "nsenter", "-t", pid, "-n", "nft", "-f", "-"], input=rules, text=True, check=True)
    lab.say(f"=== cut: every packet between c1 and server {tries['cut'][-1]['server']} is dropped")
    t.join()
    lab.logs("c1", r"rpcclient.health|agent.client: .*timeout", begin)
    subprocess.run(["pkill", "-P", str(fake.pid)])
