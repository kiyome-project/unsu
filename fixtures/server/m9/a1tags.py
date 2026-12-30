#!/usr/bin/env python3
"""A1, the tag by which an agent sees that a server speaks protocol 3: one client agent for each set of tags of a server that does not
exist (fake.py). It logs `Skipping coordinate updates` or tries to send one (docs/protocol/agent.md 2.4). a1tags.py RUN"""
import json, subprocess, sys, time
from lab import HERE, Lab

TAGS = {"acls": "0", "build": "2.1.1:294ca169", "dc": "dc1", "ft_fs": "1", "ft_si": "1", "grpc_tls_port": "8503", "port": "8300", "raft_vsn": "3", "role": "consul", "segment": "",
        "vsn": "2", "vsn_max": "3", "vsn_min": "2", "wan_join_port": "8302"}
CASES = {"all as Consul 2.1.1 has them": {}, "vsn_max=2": {"vsn_max": "2"}, "raft_vsn=2": {"raft_vsn": "2"}, "vsn=3": {"vsn": "3"}, "vsn_max=2, vsn=3": {"vsn": "3", "vsn_max": "2"},
         "no vsn_max": {"vsn_max": None}, "build=1.0.0": {"build": "1.0.0:0"}, "vsn_min=3": {"vsn_min": "3"}}

with Lab("a1t", 95, sys.argv[1]) as lab:
    fakes, names = [], list(CASES)
    for part in (names[:4], names[4:]):
        now = []
        for name in part:
            i = names.index(name)
            lab.agent(f"c{i}", 21 + i)
            tags = {k: v for k, v in (TAGS | CASES[name]).items() if v is not None}
            fakes.append(subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/fake.py", lab.p + "1", str(9401 + i), json.dumps(tags), "1", f"{lab.p}{21 + i}:8301"]))
        time.sleep(75)
        for name in part:
            n = f"c{names.index(name)}"
            lab.say(f"=== {n}: {name}: {lab.get(n, '/v1/agent/members').text.count('role')} members")
            lab.logs(n, r"oordinate|adding server|removing server|version|protocol|vsn")
    for f in fakes:
        subprocess.run(["pkill", "-P", str(f.pid)])
        f.kill()
