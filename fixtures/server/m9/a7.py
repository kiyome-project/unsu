#!/usr/bin/env python3
"""A7: one of three servers stops or freezes under a client agent (docs/protocol/agent.md 8). a7.py RUN
c1 gets four kinds of requests without a pause (each with its own key or name), while the server it uses, or the leader it does not
use, is killed, stopped with a leave, or frozen for 40 s. In the end the servers that c1 uses are watched for 12 min.
Equal lines of c1's log within a second are written once, with their number."""
import collections, json, sys, threading, time
from lab import HERE, Lab

S = ("s1", "s2", "s3")
KINDS = {"write": lambda i: (f"/v1/kv/w{i}", "PUT", b"x"), "session": lambda i: ("/v1/session/create", "PUT", {"Name": f"n{i}", "Checks": []}), "read": lambda i: ("/v1/kv/w0", "GET", None),
         "stale": lambda i: ("/v1/kv/w0?stale", "GET", None), "blocking": lambda i: ("/v1/kv/none?index=1000000&wait=20s", "GET", None)}

with Lab("a7", 92, sys.argv[1]) as lab:
    for i, n in enumerate(S):
        lab.agent(n, 11 + i, "-bootstrap-expect=3", server=True, join=[11, 12, 13])
    lab.agent("c1", 21, join=[11, 12, 13])
    lab.ready("c1")
    time.sleep(25)
    ids = {n: lab.get(n, "/v1/agent/self").json()["Config"]["NodeID"] for n in S}
    names = {f"{lab.agents[n]}:8300": n for n in S}
    number = 0

    def leader(at=S):
        while True:
            for n in at:
                a = lab.get(n, "/v1/status/leader", timeout=3)
                if a.code == 200 and a.json() in names:
                    return names[a.json()]
            time.sleep(0.2)

    def uses():
        """The server of the last call of c1."""
        lab.get("c1", "/v1/kv/w0?stale")
        return [m["to"] for m in list(lab.events) if m["kind"] == "call" and m["from"] == "c1"][-1]

    def healthy():
        while True:
            a = lab.get(leader(), "/v1/operator/autopilot/health")
            if a.code == 200 and a.json()["FailureTolerance"] == 1 and len(a.json()["Servers"]) == 3:
                return
            time.sleep(1)

    def lead(who):
        """Makes a server the leader."""
        while (old := leader()) != who:
            lab.get(old, f"/v1/operator/raft/transfer-leader?id={ids[who]}", method="POST")
            time.sleep(2)

    def case(title, verb, target_uses, target_leads):
        global number
        healthy()
        use = uses()
        other = [n for n in S if n != use][0]
        target = use if target_uses else other
        lead(target if target_leads else [n for n in S if n != target][0])
        time.sleep(3)
        use = uses()
        lab.say(f"=== {title}: c1 uses {use}, {leader()} leads, {verb} {target}")
        got, stop, base = {k: [] for k in KINDS}, threading.Event(), number

        def load(kind, start):
            i = start
            while not stop.is_set():
                path, method, body = KINDS[kind](base + i)
                got[kind].append((base + i, lab.get("c1", path, method=method, body=body, timeout=90)))
                i += 4
                time.sleep(0.02)
        ts = [threading.Thread(target=load, args=(k, w)) for k in KINDS for w in range(4)]
        begin = time.time()
        for t in ts:
            t.start()
        time.sleep(3)
        at = time.time()
        lab.signal(target, {"kill": "KILL", "leave": "TERM", "freeze": "STOP"}[verb])
        time.sleep(40)
        lab.signal(target, "CONT") if verb == "freeze" else lab.start(target)
        back = time.time() - at
        time.sleep(20)
        stop.set()
        for t in ts:
            t.join()
        number = base + 100000
        sent = collections.Counter((m["body"].get("DirEnt") or {}).get("Key") or (m["body"].get("Session") or {}).get("Name") for m in lab.events
                                   if m["kind"] == "call" and m["from"] == "c1" and m["at"] >= begin and m["method"] in ("KVS.Apply", "Session.Apply"))
        have = collections.Counter(s["Name"] for s in lab.get("c1", "/v1/session/list").json())
        keys = set(lab.get("c1", "/v1/kv/w?keys").json())
        lab.say(f"   {target} was away for {back:.0f} s; of {sum(len(v) for v in got.values())} requests:")
        for kind, answers in got.items():
            bad = [(i, a) for i, a in answers if a.code != 200]
            texts = collections.defaultdict(list)
            for i, a in bad:
                texts[f"{a.code} {a.text.strip()[:200]}"].append((a.at - at, a.took))
            slow = sorted((a.took, a.at - at) for i, a in answers if a.code == 200 and a.took > (21 if kind == "blocking" else 1))
            lab.say(f"      {kind}: {len(answers)}, not 200: {len(bad)}; 200 but slow: {len(slow)}" + (f", {slow[0][0]:.1f} to {slow[-1][0]:.1f} s, sent {min(s for _, s in slow):.1f} to {max(s for _, s in slow):.1f} s after the {verb}" if slow else ""))
            for t, v in texts.items():
                lab.say(f"         {len(v)} times {t}: sent {min(s for s, _ in v):.1f} to {max(s for s, _ in v):.1f} s after the {verb}, answered after {min(x for _, x in v):.2f} to {max(x for _, x in v):.2f} s")
            if kind in ("write", "session"):
                name = (lambda i: f"w{i}") if kind == "write" else (lambda i: f"n{i}")
                there = (lambda i: name(i) in keys) if kind == "write" else (lambda i: have[name(i)] > 0)
                lab.say(f"         200 but not there: {sum(not there(i) for i, a in answers if a.code == 200)}; not 200 but there: {sum(there(i) for i, a in bad)}; sent to a server more than once: {sum(sent[name(i)] > 1 for i, _ in answers)}"
                        + (f"; made more than once: {sum(have[name(i)] > 1 for i, _ in answers)}" if kind == "session" else ""))
        to = []
        for m in lab.events:
            if m["from"] == "c1" and m["at"] >= begin and m["kind"] == "call" and (not to or to[-1][1] != m["to"]):
                to.append((m["at"] - at, m["to"]))
        lab.say("      c1's calls go to: " + ", ".join(f"{n} from {t:.1f} s" for t, n in to[:12]) + (f" and {len(to) - 12} more changes" if len(to) > 12 else ""))
        lab.logs("c1", r"agent.client: |manager|WARN.*rpc|RPC failed", at)
        for s in lab.get("c1", "/v1/session/list").json():
            lab.get("c1", "/v1/session/destroy/" + s["ID"], method="PUT")

    lab.do("c1", "/v1/kv/w0", "x")
    for verb in ("kill", "freeze"):
        case(f"{verb} the follower that c1 uses", verb, True, False)
        case(f"{verb} the leader that c1 uses", verb, True, True)
        case(f"{verb} the leader that c1 does not use", verb, False, True)
        case(f"{verb} a follower that c1 does not use", verb, False, False)
    case("the follower that c1 uses leaves", "leave", True, False)
    healthy()
    lab.say("=== 12 min with all three servers: the server that c1 uses, asked once a second")
    since, last = time.time(), None
    while time.time() - since < 720:
        if (u := uses()) != last:
            lab.say(f"   {u}")
            last = u
        time.sleep(1)
    lab.logs("c1", r"manager|rebalanc", since)

log = f"{HERE}/logs/a7-{sys.argv[1]}.txt"
out, seen = [], {}
for l in open(log):
    key = (l[:8].split(".")[0], l[9:]) if " log c1 " in l else None
    if key in seen:
        seen[key][1] += 1
    else:
        out.append([l.rstrip("\n"), 1])
        if key:
            seen[key] = out[-1]
open(log, "w").write("".join(l + (f" (x{n})" if n > 1 else "") + "\n" for l, n in out))
