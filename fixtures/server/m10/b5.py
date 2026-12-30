#!/usr/bin/env python3
"""B5: what a client agent does when Subscribe goes wrong (docs/protocol/agent.md 11.4). b5.py RUN, 27 minutes
Seven agents with the defaults; their servers are members of fake.py that feed.py plays, three for the agents c-..., one for o-....
Each key is a service with a behaviour of its own (CASES in feed.py) and a client that asks for it: once a second for 5 min, once a
minute until 13 min; the key s12-idle not at all from 5 min until 26 min."""
import json, os, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
from lab import Lab, podman  # noqa: E402

TAGS = {"acls": "0", "build": "2.1.1:294ca169", "dc": "dc1", "ft_fs": "1", "ft_si": "1", "raft_vsn": "3", "role": "consul", "segment": "", "vsn": "2", "vsn_max": "3", "vsn_min": "2"}
STATUS = ["s8-1", "s8-10", "s8-60", "s10-1", "s10-10", "s14-1", "s14-10", "s14-60", "s2-10", "s12-10"]
MESSAGES = ["not-reset", "silent", "never", "forgets", "forgets-lower", "one-index", "lower-index", "halves"]
BIG = ["1-mib", "4-mib", "5-mib", "8-mib", "8-mib-1", "20-mib"]
AGENTS = {"c-close1": ["close-1"], "c-close5": ["close-5"], "c-close20": ["close-20"], "c-close60": ["close-60"], "c-other": STATUS + ["s12-idle", "s12-9-ok-9"] + MESSAGES + BIG,
          "o-close60": ["o-close-60"], "o-other": ["o-" + k for k in STATUS]}

with Lab("b5", 111, sys.argv[1]) as lab:
    for i, n in enumerate(AGENTS):
        lab.agent(n, 21 + i, mem="2g")
    inside = lambda *a, **kw: subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", *a], text=True, stdin=subprocess.PIPE, **kw)
    feed = inside(HERE + "/feed.py", lab.p + "1", "8301", "8302", "8303", "8304", stdout=subprocess.PIPE)
    lab.helpers.append(feed)
    seen = []

    def listen():
        for l in feed.stdout:
            m = json.loads(l)
            if "method" not in m or m["method"].startswith("Health.Service"):
                seen.append(m)
    threading.Thread(target=listen, daemon=True).start()
    fakes = [inside(HERE + "/../m9/fake.py", lab.p + "1", str(9301 + i), json.dumps([TAGS | {"port": str(p)} for p in ports]), str(len(ports)), *[lab.agents[n] + ":8301" for n in AGENTS if n[0] == kind])
             for i, (kind, ports) in enumerate({"c": (8301, 8302, 8303), "o": (8304,)}.items())]
    time.sleep(20)
    begin = time.time()

    def told(a):
        try:
            what = [f"port {e['Service']['Port']} of {e['Node']['Node']} from server {e['Node']['Address'][-1]}, {len(a.raw) >> 20} MiB" for e in a.json()]
        except ValueError:
            what = a.text.strip()[:200]
        return f"{a.code}, index {a.head.get('X-Consul-Index')}, {what}"

    def client(agent, key, waits):
        """Notes what it is told, once for as long as it stays the same."""
        same, index = [], 1
        url = f"/v1/health/service/{key}?index="

        def note():
            if same:
                took = [a.took for a in same]
                lab.say(f"   {agent}: {'waits' if waits else 'asks'} {key}: {len(same)} times {told(same[0])}, after {min(took):.2f} to {max(took):.2f} s, the last at {same[-1].at + took[-1] - lab.t0:.3f}", same[0].at + same[0].took)
                same.clear()
        while (t := time.time() - begin) < (300 if waits else 780):
            if key == "s12-idle" and t > 300:
                break
            a = lab.get(agent, url + (f"{index}&wait=60s" if waits else "1&wait=2s"), timeout=90)
            if same and told(a) != told(same[0]):
                note()
            same.append(a)
            index = int(a.head.get("X-Consul-Index") or index)
            time.sleep(0.2 if waits else 1 if t < 300 and not key.endswith(("mib", "mib-1")) else 60)
        note()
        if key.removeprefix("o-") in ("s12-10", "s12-idle", "s8-60", "s14-60", "close-60"):
            if key == "s12-idle":
                time.sleep(max(0, begin + 1560 - time.time()))
            for more in ("", "&passing"):
                lab.say(f"=== {agent}: {key} once more{more}: {told(lab.get(agent, url + '1&wait=2s' + more))}")
                time.sleep(3)
                lab.say(f"=== {agent}: {key} and again{more}: {told(lab.get(agent, url + '1&wait=2s' + more))}")
    ts = [threading.Thread(target=client, args=(n, k, w)) for n, keys in AGENTS.items() for k in keys for w in ((False, True) if k in MESSAGES or "close" in k else (False,))]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    pings = {}
    for m in seen:
        a = {v: k for k, v in lab.agents.items()}.get(m.get("agent"))
        if m["what"] == "PING":
            pings.setdefault((a, m["conn"], m["server"]), []).append(m["at"] - lab.t0)
        elif "method" in m or m["what"] != "try":
            lab.say(f"   {a or ''} {json.dumps(m)}"[:200], m["at"])
        else:
            lab.say(f"   {a}: try {m['n']} for {m['key']} at server {m['server']}, connection {m['conn']}" + (f", index {m['index']}" if m["index"] is not None else "") + f": {m['answer']}", m["at"])
    for (a, c, s), p in pings.items():
        lab.say(f"=== {a}, connection {c} to server {s}: {len(p)} PINGs, at " + ", ".join(f"{t:.1f}" for t in p[:12]))
    for n in AGENTS:
        lab.logs(n, r"rpcclient.health|panic", begin)
    for f in fakes:
        subprocess.run(["pkill", "-P", str(f.pid)])
