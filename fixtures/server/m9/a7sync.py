#!/usr/bin/env python3
"""A7, a sync that loses its server or is refused in the middle (docs/protocol/agent.md 8.3). a7sync.py RUN
One client agent for each case; its only server is fake.py with stub.py. The agent has the services own-1 and own-2, each case is
watched for 100 s."""
import json, subprocess, sys, tempfile, time
from lab import HERE, Lab, full, podman

CASES = {"good": "both reads and every write are answered", "services-error": "Catalog.NodeServiceList answers with an error", "checks-error": "Health.NodeChecks answers with an error",
         "checks-close": "the connection ends at Health.NodeChecks", "node-unknown": "the server does not know the node", "refuses-one": "the writes of own-2 and foreign are refused",
         "refuses-all": "every write is refused", "close-at-second-write": "the connection ends at the second write"}
TAGS = {"acls": "0", "build": "2.1.1:294ca169", "dc": "dc1", "ft_fs": "1", "ft_si": "1", "raft_vsn": "3", "role": "consul", "segment": "", "vsn": "2", "vsn_max": "3", "vsn_min": "2"}

with Lab("a7s", 94, sys.argv[1]) as lab:
    inside = lambda *a, **kw: subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", *a], text=True, **kw)
    helpers, stubs, said = [], {}, {}
    names = list(CASES)
    for part in (names[:4], names[4:]):
        for case in part:
            i = names.index(case)
            lab.agent(case, 21 + i)
            for s in ("own-1", "own-2"):
                while lab.get(case, "/v1/agent/service/register", method="PUT", body={"Name": s}).code != 200:
                    time.sleep(0.1)
            said[case] = tempfile.TemporaryFile("w+")
            stubs[case] = inside(HERE + "/stub.py", lab.p + "1", str(8301 + i), case, case, stdout=said[case])
            helpers += [stubs[case], inside(HERE + "/fake.py", lab.p + "1", str(9301 + i), json.dumps(TAGS | {"port": str(8301 + i)}), "1", lab.agents[case] + ":8301")]
        time.sleep(100)
        for case in part:
            subprocess.run(["pkill", "-P", str(stubs[case].pid)])
            lab.lines.append((time.time(), f"\n=== {case}: {CASES[case]}"))
            said[case].seek(0)
            for m in map(json.loads, said[case]):
                b = full(m["body"])
                what = "the node" if not any(k in b for k in ("Service", "ServiceID", "Check", "CheckID", "Checks")) else (b.get("Service") or {}).get("ID") or b.get("ServiceID") or (b.get("Check") or {}).get("CheckID") or b.get("CheckID")
                lab.lines.append((time.time(), f"{m['at'] - lab.t0:8.3f} {m['method']}" + (f" {what}" if m["method"] in ("Catalog.Register", "Catalog.Deregister") else "") + f": {m['answer']}"))
            for l in lab.output(case):
                if "anti_entropy" in l or l.startswith(("  ", "\t")) and "*" in l:
                    lab.lines.append((time.time(), "         | " + (l.partition(" ")[2].strip()[:300])))
            podman("rm", "-f", "-v", "-t", "0", lab.pre + case)
    for h in helpers:
        subprocess.run(["pkill", "-P", str(h.pid)])
