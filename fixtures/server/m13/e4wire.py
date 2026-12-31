"""E4a: usage and the feature gates between a client agent and the servers, the entry of a gate in the Raft log and in a snapshot, a server that does not know the methods.
Three servers, c1 asks them as it is, c2 through unknown.py. Usage: e4wire.py RUN"""
import gzip, json, os, re, subprocess, sys, tarfile, tempfile, time
from ops import HERE, Lab, ask, cli, load, podman

sys.path.insert(0, HERE + "/../../wire/rpc-port")
from rpc_probe import dec  # noqa: E402

RUN = sys.argv[1]
GATE, OTHER = "localized-dns", "api-gateway-upstream-routing"


def records(lab, n, text):
    """The records of type 31 in a snapshot."""
    podman("exec", lab.pre + n, "consul", "snapshot", "save", "/tmp/s.snap")
    with tempfile.TemporaryDirectory() as d:
        podman("cp", f"{lab.pre}{n}:/tmp/s.snap", d + "/s")
        b = tarfile.open(d + "/s").extractfile("state.bin").read()
    b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
    i = dec(b, 0)[1]
    while i < len(b):
        kind = b[i]
        v, i = dec(b, i + 1)
        if kind == 31 and "feature" in v["Key"]:
            lab.say(f"   snapshot, {text}: type 31 {json.dumps(v)}")


def raft(lab, n):
    """Entries of the Raft log on the disk that name a gate: the longest map around the name; the byte before it is the type."""
    good = lambda v: all(isinstance(k, str) and re.fullmatch(r"[A-Za-z]+", k) for k in v)
    with tempfile.TemporaryDirectory() as d:
        podman("cp", f"{lab.pre}{n}:/consul/data/raft/wal", d + "/raft")
        for name in sorted(os.listdir(d + "/raft")):
            b, at, seen = open(f"{d}/raft/{name}", "rb").read(), 0, set()
            for m in re.finditer(rb"feature-gates-|localized-dns", b):
                if m.start() < at:
                    continue
                for i in range(max(1, m.start() - 1500), m.start()):
                    if b[i] >> 4 == 8 or b[i] == 0xDE:
                        try:
                            v, end = dec(b, i)
                        except Exception:  # noqa: BLE001  not the begin of a map
                            continue
                        if end > m.start() and isinstance(v, dict) and v and good(v):
                            at = end
                            lab.say(f"   raft log, {name}: type {b[i - 1]} {json.dumps(v)}\n           | bytes: {b[i - 1:end].hex()}")
                            break
                else:
                    lab.say(f"   raft log, {name}: no map around {b[max(0, m.start() - 60):m.start() + 60]!r}")


def wire(lab, since, *methods, frm=None):
    for m in list(lab.events):
        if m["kind"] in ("call", "reply") and m["at"] >= since and m["method"].startswith(methods) and (not frm or m["from"] == frm):
            lab.say(f"   RPC {m['kind']} {m['from']} -> {m['to']} {m['method']} {json.dumps(m['body'] if m['kind'] == 'call' else m['reply'], default=repr)}" + (f" ERROR {m['error']!r}" if m.get("error") else ""), m["at"])


with Lab("e4wire", 152, RUN) as lab:
    load(lab)
    S = ("s1", "s2", "s3")
    for i, n in enumerate(S):
        lab.agent(n, 11 + i, "-bootstrap-expect=3", join=[11, 12, 13], server=True)
    lab.agent("c1", 31, join=[11, 12, 13], files={"s.json": json.dumps({"services": [{"name": "web", "port": 1}, {"name": "web", "id": "web2", "port": 2}, {"name": "sc", "port": 3, "connect": {"native": True}}]})})
    lab.agent("c2", 32, join=[11, 12, 13])
    for n in (*S, "c1", "c2"):
        lab.ready(n)
    time.sleep(3)
    lead = lab.get("s1", "/v1/status/leader").json()
    lab.say(f"   leader {lead}")
    FEATURE = ("Operator.Feature", "FeatureGate")
    lab.say("=== the gates after the start, from the first call of c1")
    wire(lab, 0, *FEATURE, frm="c1")
    records(lab, "s1", "before")

    def step(text, n, method, path, body=None):
        lab.say(f"=== {text}")
        t = time.time()
        a = ask(lab, n, method, path, body, cut=1500)
        time.sleep(0.4)
        wire(lab, t, "Operator.")
        return a
    step("usage, of a client", "c1", "GET", "/v1/operator/usage")
    step("usage, with global, stale and dc", "c1", "GET", "/v1/operator/usage?global&stale&dc=nope")
    step("usage, blocking", "c1", "GET", "/v1/operator/usage?index=1&wait=1s")
    step("usage, of a server", next(n for n in S if lab.agents[n] not in lead), "GET", "/v1/operator/usage")
    step("usage, consistent", "c1", "GET", "/v1/operator/usage?consistent")

    lab.say("=== a gate is set; what each agent says of it, asked every 20 ms with ?stale")
    t = time.time()
    seen, end = {}, t + 12
    a = step("set", "c1", "PUT", f"/v1/operator/feature/{GATE}", {"Enabled": True})
    index = a.json()["Feature"]["PolicyIndex"]
    while time.time() < end:
        for n in (*S, "c1", "c2"):
            r = lab.get(n, f"/v1/operator/feature/{GATE}?stale")
            v = {k: r.json()[k] for k in ("DesiredEnabled", "EffectiveEnabled", "Eligible", "Source", "Reason", "PolicyIndex", "StatusIndex")} if r.code == 200 else r.text
            if seen.get(n) != v:
                seen[n] = v
                lab.say(f"   {n}: {json.dumps(v)}", r.at + r.took)
        time.sleep(0.02)
    lab.say("   the agents' own blocking calls in this time")
    for n in ("c1", "c2"):
        for m in list(lab.events):
            if m["kind"] == "reply" and m["from"] == n and m["at"] >= t and m["method"] == "Operator.FeatureGateGet" and m["body"].get("MinQueryIndex"):
                f = {x["Name"]: (x["DesiredEnabled"], x["EffectiveEnabled"]) for x in m["reply"]["Features"]}
                lab.say(f"   {n}: MinQueryIndex {m['body']['MinQueryIndex']}, sent {m['at'] - m['sent']:.1f} s before; reply Index {m['reply']['Index']}, {f}", m["at"])
    for n in (*S, "c1", "c2"):
        lab.logs(n, r"feature-gate", since=t)
    records(lab, "s1", "set")
    raft(lab, "s2")

    step("set, a cas that is stale", "c1", "PUT", f"/v1/operator/feature/{GATE}?cas=1", {"Enabled": False})
    step("set, cas that is right", "c1", "PUT", f"/v1/operator/feature/{GATE}?cas={index}", {"Enabled": False})
    step("set, the same value again", "c1", "PUT", f"/v1/operator/feature/{GATE}", {"Enabled": False})
    step("set, cas=0", "c1", "PUT", f"/v1/operator/feature/{GATE}?cas=0", {"Enabled": True})
    step("set, the other one, never set before, cas=0", "c1", "PUT", f"/v1/operator/feature/{OTHER}?cas=0", {"Enabled": True})
    step("set, a name that is not known", "c1", "PUT", "/v1/operator/feature/nope", {"Enabled": True})
    step("get, a name that is not known", "c1", "GET", "/v1/operator/feature/nope")
    step("set, in another datacenter", "c1", "PUT", f"/v1/operator/feature/{GATE}?dc=nope", {"Enabled": True})
    step("set, at a follower", next(n for n in S if lab.agents[n] not in lead), "PUT", f"/v1/operator/feature/{GATE}", {"Enabled": True})
    records(lab, "s1", "both set")
    raft(lab, "s2")

    lab.say("=== the servers start again, all at once: are the gates still set")
    for n in S:
        lab.signal(n, "KILL")
    t = time.time()
    for n in S:
        lab.start(n)
    time.sleep(3)
    for n in S:
        lab.ready(n)
    for n in S:
        lab.say(f"   {n}: " + "; ".join(f"{x['Name']} desired {x['DesiredEnabled']}, effective {x['EffectiveEnabled']}, {x['Source']}, {x['Reason']}, {x['PolicyIndex']}, {x['StatusIndex']}" for x in lab.get(n, "/v1/operator/features?stale").json()))
    for n in S:
        lab.logs(n, r"feature-gate", since=t)
    raft(lab, "s2")

    lab.say("=== c2 is at servers that do not know the methods")
    lab.signal("c2", "KILL")
    lab.start("c2")
    pid = podman("inspect", "-f", "{{.State.Pid}}", lab.pre + "c2").strip()
    p = subprocess.Popen(["podman", "unshare", "nsenter", "-t", pid, "-n", "python3", "-B", HERE + "/unknown.py", "Operator.Usage", "Operator.FeatureGateSet"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    lab.helpers.append(p)
    assert p.stdout.readline().strip() == "ready"
    lab.ready("c2")
    t = time.time()
    step("usage", "c2", "GET", "/v1/operator/usage")
    step("set", "c2", "PUT", f"/v1/operator/feature/{GATE}", {"Enabled": False})
    for args in (("operator", "usage", "instances"), ("operator", "feature", "set", GATE, "disabled")):
        cli(lab, "c2", *args)
    ask(lab, "c2", "GET", "/v1/kv/x")
    lab.logs("c2", r"can't find", since=t)
