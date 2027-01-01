#!/usr/bin/env python3
"""Consul's client agents on their defaults at servers of Consul or of unsu (docs/protocol/agent.md 11).

agents.py consul|unsu RUN [CASE...]    UNSU_BIN: the binary, else target/m10/bin/unsu

Three servers, two client agents of the pinned Consul image: c1 has no setting that touches streaming, c2 only dns_config.use_cache.
Each case notes facts without indexes, times and IDs. A run at Consul's servers writes them to logs/agents-consul-RUN.txt; one at
unsu's must have those of agents-consul-1.txt, but for DIFFERS. The packets, requests and logs of a run are in target/m10/.
The case `hour` runs only by name, and `leader` to `rolling` need the services of `reads`, which always runs."""
import collections, json, os, re, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
from lab import Lab, podman  # noqa: E402

ROOT = HERE + "/../../.."
KIND, RUN, ONLY = sys.argv[1], sys.argv[2], sys.argv[3:]
UNSU = os.environ.get("UNSU_BIN", ROOT + "/target/m10/bin/unsu") if KIND == "unsu" else None
SERVERS = ("s1", "s2", "s3")
WEB = "/v1/health/service/web"

# (case, fact): (what unsu's servers do, why)
NO_CONNECT = ("200, instances 0, backend streaming", "service mesh is phase 4: a subscription to topic 2 is answered, without instances")
DIFFERS = {("connect", "?index=1"): NO_CONNECT, ("connect", "?cached"): NO_CONNECT}

facts = []


class Agents(Lab):
    def fact(self, case, name, value):
        facts.append((case, name, str(value)))
        self.say(f"--> {case}: {name}: {value}")

    def server(self, n, **kw):
        ip = {"s1": 11, "s2": 12, "s3": 13}[n]
        self.agent(n, ip, "-bootstrap-expect=3", server=True, join=[11, 12, 13], unsu=UNSU, **kw)

    def write(self, at, path, body):
        """Until it is answered with 200, as there may be no leader; when that was."""
        for _ in range(100):
            a = self.get(at, path, method="PUT", timeout=20, body=body)
            if a.code == 200:
                return a.at + a.took
            time.sleep(0.2)
        raise RuntimeError(f"{path} at {at}: {a}")

    def reg(self, node, service, at="s1", tags=("a",), port=80, check="passing", output="", address=None, meta=None, **more):
        """An instance in the catalog, with one check."""
        return self.write(at, "/v1/catalog/register", {
            "Node": node, "Address": address or "192.0.2." + re.sub(r"\D", "", node), "NodeMeta": meta or {"rack": "r1"},
            "Service": {"ID": service, "Service": service, "Tags": list(tags), "Port": port} | more,
            "Check": {"CheckID": service + "-c", "Name": "c", "ServiceID": service, "Status": check, "Output": output}})

    def deregister(self, node, service=None, at="s1"):
        return self.write(at, "/v1/catalog/deregister", {"Node": node} | ({"ServiceID": service} if service else {}))

    def home(self):
        """The server of c1's stream of `web`: the one that tells it a change. It can have connections to others."""
        assert self.right(within=5), "c1 does not have what the leader has"
        start = time.time()
        self.reg("n9", "web", at=self.leader())
        has = self.right(within=5)
        told = []
        while has and not told and time.time() < start + 5:
            # A PING has 17 bytes.
            told = [e["from"] for e in list(self.events) if e["kind"] == "h2" and e["to"] == "c1" and e["at"] > start and e["bytes"] > 100]
            time.sleep(0.05)
        self.deregister("n9", "web", at=self.leader())
        assert has, "c1 was not told of n9 within 5 s"
        assert told, "c1 has n9, but the capture shows nobody who told it"
        assert self.right(within=5), "c1 was not told within 5 s that n9 is gone"
        return told[0]

    def leader(self, at=None):
        """The name of the leader, once somebody says one that runs."""
        for _ in range(600):
            for n in [at] if at else SERVERS:
                a = self.get(n, "/v1/status/leader", timeout=2)
                if a.code == 200 and len(a.text) > 5:
                    return {v: k for k, v in self.agents.items()}.get(a.json().split(":")[0])
            time.sleep(0.1)
        raise RuntimeError("no leader")

    def healthy(self):
        """Until every server has the three as voters and passes, and the loss of one is bearable."""
        for _ in range(900):
            all_ = [self.get(n, "/v1/operator/autopilot/health", timeout=3) for n in SERVERS]
            if all(a.code == 200 and a.json()["Healthy"] and a.json()["FailureTolerance"] == 1 and len(a.json()["Servers"]) == 3 for a in all_):
                return
            time.sleep(0.2)
        raise RuntimeError(f"not healthy: {[str(a) for a in all_]}")

    def waits(self, path, wait="60s", timeout=90):
        """A client at c1 that has the state and waits for the next."""
        now = self.get("c1", path + ("&" if "?" in path else "?") + "index=1")
        assert now.code == 200, now
        index = now.head["X-Consul-Index"]
        q = self.send("c1", f"{path}{'&' if '?' in path else '?'}index={index}&wait={wait}", timeout=timeout)
        time.sleep(0.3)
        return q

    def same(self, a, path=WEB):
        """Whether the answer has what the leader has."""
        return a.code == 200 and body(a) == body(self.truth(path))

    def one_that_waits(self, case, text):
        self.say(f"    one that waits: {text}")
        self.fact(case, "one that waits", " or ".join(GONE[case]) if text in GONE[case] else text)

    def truth(self, path=WEB):
        """The answer of the leader, once there is one."""
        for _ in range(300):
            b = self.get(self.leader(), path + ("&" if "?" in path else "?") + "consistent", timeout=10)
            if b.code == 200:
                return b
            time.sleep(0.1)
        raise RuntimeError(f"no answer of the leader: {b}")

    def right(self, path=WEB, within=1.0, query="index=1"):
        """Whether a new read at c1 has within that time what the leader has."""
        end = time.time() + within
        while True:
            a = self.get("c1", path + "?" + query, timeout=10)
            if self.same(a, path):
                return True
            if time.time() > end:
                self.say(f"    c1 has {a}")
                return False
            time.sleep(0.05)


def body(a):
    """The instances of an answer without indexes, in order."""
    def bare(v):
        if isinstance(v, dict):
            return {k: bare(x) for k, x in v.items() if k not in ("CreateIndex", "ModifyIndex")}
        return [bare(x) for x in v] if isinstance(v, list) else v
    return sorted((bare(e) for e in a.json()), key=lambda e: json.dumps(e, sort_keys=True))


def reads(lab):
    lab.reg("n1", "web"), lab.reg("n2", "web", tags=("b",), check="critical", meta={"rack": "r2"})
    time.sleep(1)
    for q in ("index=1", "cached", "passing", "tag=b", "filter=Service.Port==80", "node-meta=rack:r2", "near=n1"):
        for more in ("", "&index=1", "&cached", "&cached") if q not in ("index=1", "cached") else ("", ""):
            a = lab.get("c1", f"{WEB}?{q}{more}")
            b = lab.get("s1", f"{WEB}?{q.replace('index=1', '').replace('cached', '')}")
            what = f"?{q}{more}" + (" again" if (("reads", f"?{q}{more}") in {f[:2] for f in facts}) else "")
            lab.fact("reads", what, f"{a.code}, as at a server: {body(a) == body(b)}, instances {len(a.json())}, backend {a.head.get('X-Consul-Query-Backend')}, cache {a.head.get('X-Cache')}")
    lab.fact("reads", "connections for streams", len([e for e in lab.events if e["kind"] == "conn" and e["first"] == 8 and e["from"] == "c1"]))


def connect(lab):
    lab.reg("n1", "web-proxy", Kind="connect-proxy", Proxy={"DestinationServiceName": "web"}, port=81)
    time.sleep(1)
    path = "/v1/health/connect/web"
    for q in ("index=1", "cached"):
        a = lab.get("c1", f"{path}?{q}")
        lab.fact("connect", f"?{q}", f"{a.code}, instances {len(a.json()) if a.code == 200 else a}, backend {a.head.get('X-Consul-Query-Backend')}")
    lab.deregister("n1", "web-proxy")


def wake(lab):
    ops = [{"Service": {"Verb": "set", "Node": n, "Service": {"Service": "web", "Port": 7}}} for n in ("n1", "n2")]

    def two():
        a = lab.get("s1", "/v1/txn", method="PUT", body=ops)
        assert a.code == 200, a
        return a.at + a.took
    for what, change in {
            "a new instance": lambda: lab.reg("n3", "web"),
            "its check turns critical": lambda: lab.reg("n3", "web", check="critical"),
            "its output": lambda: lab.reg("n3", "web", check="critical", output="down"),
            "the address of its node": lambda: lab.reg("n3", "web", check="critical", output="down", address="192.0.2.33"),
            "it goes": lambda: lab.deregister("n3", "web"),
            "two in one transaction": two}.items():
        q = lab.waits(WEB)
        done = change()
        a = q.get()
        late = a.at + a.took - done
        lab.say(f"    {what}: answered {late:.3f} s after the write")
        lab.fact("wake", what, f"{a.code}, within a second: {late < 1}, as at the leader: {lab.same(a)}")


def none(lab):
    path = "/v1/health/service/none"
    a = lab.waits(path, "3s").get()
    lab.fact("none", "nobody comes", f"{a.code} {a.text.strip()}, waited its time: {3 <= a.took < 4}")
    q = lab.waits(path, "30s")
    done = lab.reg("n1", "none")
    a = q.get()
    lab.fact("none", "the first one comes", f"{a.code}, within a second: {a.at + a.took - done < 1}, instances {len(a.json()) if a.code == 200 else a}")
    lab.deregister("n1", "none")


def dns(lab):
    def ask(name, typ):
        code, _, records = lab.dns("c2", name, typ).partition(" ")
        return f"{code} {'; '.join(sorted(records.split('; ')))}"

    def web(when):
        for typ, n in (("A", 1), ("SRV", 33)):
            lab.fact("dns", f"{typ} of web {when}", ask("web.service.consul", n))
    web("at first")
    lab.reg("n4", "web")
    time.sleep(1)
    web("with one more")
    lab.deregister("n4", "web")
    time.sleep(1)
    web("without it")
    lab.fact("dns", "a name that does not exist", ask("nope.service.consul", 1))


def many(lab, count=300):
    names = [f"m{i:03}" for i in range(count)]

    def write(port):
        for i in range(0, count, 50):
            ops = [{"Service": {"Verb": "set", "Node": "n1", "Service": {"Service": n, "Port": port}}} for n in names[i:i + 50]]
            a = lab.get("s1", "/v1/txn", method="PUT", body=ops)
            assert a.code == 200, a

    def right(port, query):
        # An agent takes 200 connections from one address.
        out = []
        for i in range(0, count, 100):
            out += [q.get() for q in [lab.send("c1", f"/v1/health/service/{n}?{query}") for n in names[i:i + 100]]]
        return sum(a.code == 200 and [e["Service"]["Port"] for e in a.json()] == [port] for a in out)
    write(1)
    time.sleep(1)
    lab.fact("many", "right answers of 300", right(1, "cached"))
    write(2)
    time.sleep(2)
    lab.fact("many", "right answers after a change in each", right(2, "cached"))


def move_leader(lab, to):
    """Hands the leadership to `to`."""
    for _ in range(20):
        if (old := lab.leader()) == to:
            return
        peers = {p["Node"]: p["ID"] for p in lab.get(old, "/v1/operator/raft/configuration").json()["Servers"]}
        a = lab.get(old, f"/v1/operator/raft/transfer-leader?id={peers[to]}", method="POST")
        lab.say(f"=== leadership from {old} to {to}: {a}")
        time.sleep(2)
    raise RuntimeError("the leadership does not move")


def leader(lab):
    home = lab.home()
    others = [n for n in SERVERS if n != home]
    move_leader(lab, others[0])
    q = lab.waits(WEB, "120s", 150)
    move_leader(lab, others[1])
    done = lab.reg("n5", "web", at=home)
    a = q.get()
    lab.fact("leader", "it hands over", f"{a.code}, the next change wakes within a second: {a.at + a.took - done < 1}, as at the leader: {lab.same(a)}")
    q = lab.waits(WEB, "120s", 150)
    lab.signal(others[1], "KILL")
    lab.leader(others[0])
    done = lab.deregister("n5", "web", at=others[0])
    a = q.get()
    lab.fact("leader", "it is killed", f"{a.code}, the next change wakes within a second: {a.at + a.took - done < 1}, as at the leader: {lab.same(a)}")
    lab.start(others[1])
    lab.healthy()


# What one that waits at c1 may get, each seen at Consul's servers: the agent's readers do not always see the end of a stream.
WAITED = "200, not woken"
GONE = {"killed": ["503 error reading from server: EOF", WAITED],
        "stopped": ["500 subscription closed by server, server is shutting down", "503 error reading from server: EOF", WAITED],
        "restore": ["200, woken only by the next change", "500 stream reset requested"]}


def restore(lab):
    # Consul's servers refuse one while a change of their configuration is under way.
    while (archive := lab.get(lab.leader(), "/v1/snapshot")).code != 200:
        lab.say(f"    no snapshot yet: {archive}")
        time.sleep(1)
    lab.reg("n6", "web")
    assert lab.right()
    q = lab.waits(WEB, "60s", 90)
    a = lab.get(lab.leader(), "/v1/snapshot", method="PUT", body=archive.raw)
    assert a.code == 200, a
    done = a.at + a.took
    while '"n6"' in (a := lab.get("c1", WEB + "?index=1")).text and time.time() < done + 30:
        time.sleep(0.05)
    lab.say(f"    new reads have the restored state after {a.at + a.took - done:.2f} s")
    lab.fact("restore", "new reads show it within a second", a.at + a.took - done < 1 and lab.right())
    time.sleep(3)
    done = time.time()
    lab.reg("n7", "web")
    a = q.get()
    woken = "200, woken only by the next change" if a.at + a.took > done and lab.same(a) else "200, woken"
    lab.one_that_waits("restore", woken if a.code == 200 else f"{a.code} {a.text.strip()}")
    lab.deregister("n7", "web")


def gone(case, sig):
    def run(lab):
        home = lab.home()
        q = lab.waits(WEB, "30s")
        lab.signal(home, sig)
        a = q.get()
        lab.one_that_waits(case, f"{a.code} {a.text.strip()}" if a.code != 200 else WAITED if a.took >= 30 else "200, woken")
        start = time.time()
        b = lab.get("c1", WEB + "?index=1", timeout=20)
        lab.say(f"    the next read: {b.code} after {b.took:.2f} s")
        lab.fact(case, "the next read", f"{b.code}, within two seconds: {time.time() - start < 2}, as at the leader: {lab.same(b)}")
        other = next(n for n in SERVERS if n != home)
        lab.leader(other)
        lab.fact(case, "a change after that is there within five seconds", lab.reg("n8", "web", at=other) > 0 and lab.right(within=5))
        lab.deregister("n8", "web", at=other)
        lab.start(home)
        lab.healthy()
    return run


def frozen(lab):
    home, start = lab.home(), time.time()
    other = next(n for n in SERVERS if n != home)
    lab.signal(home, "STOP")
    time.sleep(50)
    lab.reg("n8", "web", at=other)
    a = lab.get("c1", WEB + "?index=1", timeout=20)
    b = lab.truth()
    time.sleep(1)
    a = lab.get("c1", WEB + "?index=1", timeout=20)
    lab.fact("frozen", "after 50 s a change is at c1 within a second", a.code == 200 and body(a) == body(b))
    time.sleep(max(0, start + 90 - time.time()))
    lab.signal(home, "CONT")
    lab.healthy()
    lab.deregister("n8", "web")
    lab.fact("frozen", "afterwards", lab.right(within=5))


def rolling(lab):
    names = [f"r{i:02}" for i in range(20)]
    for n in names:
        lab.reg("n1", n)
    seen, stop = collections.defaultdict(list), threading.Event()

    def poll(n, query):
        while not stop.is_set():
            a = lab.get("c1", f"/v1/health/service/{n}?{query}", timeout=30)
            seen[n].append((a.at + a.took, "right" if a.code == 200 and len(a.json()) == 1 else "empty" if a.code == 200 else f"{a.code} {a.text.strip()}"))
            time.sleep(0.1)
    threads = [threading.Thread(target=poll, args=(n, "cached" if i % 2 else "index=1")) for i, n in enumerate(names)]
    for t in threads:
        t.start()
    time.sleep(2)
    # The leader last (operating.md).
    last = lab.leader()
    order = [n for n in SERVERS if n != last] + [last]
    for n in order:
        if n == order[1]:
            lab.signal(n, "TERM")
            lab.remove(n)
            lab.server(n)
        else:
            lab.signal(n, "TERM")
            lab.start(n)
        lab.healthy()
        time.sleep(3)
    stop.set()
    for t in threads:
        t.join()
    kinds = collections.Counter(re.sub(r"10[.]92[.][0-9.:>-]+", "ADDR", what) for l in seen.values() for _, what in l)
    lab.say(f"    answers: {dict(kinds)}")
    gaps = [b - a for l in seen.values() for right in [[t for t, what in l if what == "right"]] for a, b in zip(right, right[1:])]
    lab.say(f"    longest time without a right answer: {max(gaps):.2f} s")
    # Consul's servers have given one now and then; none may come from unsu's.
    lab.say(f"    answers [] for a service with an instance: {kinds['empty']}")
    lab.fact("rolling", "no answer [] for a service with an instance, or servers of Consul", KIND == "consul" or not kinds["empty"])
    lab.fact("rolling", "a right answer every ten seconds at least", max(gaps) < 10)
    lab.fact("rolling", "the last one is right", all(l[-1][1] == "right" for l in seen.values()))


def hour(lab):
    """By hand: 50 names asked for twice, then nobody; c1 ends the streams 20 minutes after that, each with a frame of 13 bytes."""
    names = [f"h{i:02}" for i in range(50)]
    for n in names:
        lab.reg("n1", n)

    def held(when):
        for n in SERVERS:
            text = podman("exec", lab.pre + n, "sh", "-c", "echo $(cat /proc/net/tcp /proc/net/tcp6 | grep -c ':206C .* 01 ') connections on 8300, $(grep -h VmRSS /proc/[0-9]*/status | sort -k2 -n | tail -1)", check=False)
            lab.say(f"    {when}: {n} has {' '.join(text.split())}")
    held("before")
    for minute in (0, 10):
        for n in names:
            assert lab.get("c1", f"/v1/health/service/{n}?cached").code == 200
        held(f"asked, minute {minute}")
        time.sleep(600)
    asked = time.time() - 600
    time.sleep(max(0, asked + 40 * 60 - time.time()))
    held("40 minutes after the last question")
    sent = collections.Counter(int((e["at"] - asked) // 60) for e in list(lab.events) if e["kind"] == "h2" and e["from"] == "c1" and e["at"] > asked and e["bytes"] % 13 == 0)
    lab.say(f"    frames of an end that c1 sent, by the minute since: {dict(sent)}")
    lab.fact("hour", "the streams end 20 minutes after their last reader", max(sent, key=sent.get, default=None) in (19, 20, 21))


CASES = {"reads": reads, "connect": connect, "wake": wake, "none": none, "dns": dns, "many": many, "leader": leader, "restore": restore,
         "killed": gone("killed", "KILL"), "stopped": gone("stopped", "TERM"), "frozen": frozen, "rolling": rolling, "hour": hour}

OUT = f"{ROOT}/target/m10"
os.makedirs(OUT + "/logs", exist_ok=True)
broken = []
argv0, sys.argv[0] = sys.argv[0], OUT + "/agents.py"  # where the lab puts its log
with Agents(f"ag{KIND[0]}", 114 if KIND == "consul" else 115, RUN) as lab:
    for s in SERVERS:
        lab.server(s)
    lab.agent("c1", 21, join=[11, 12, 13])
    lab.agent("c2", 22, "-hcl=dns_config { use_cache = true }", join=[11, 12, 13])
    for a in ("c1", "c2"):
        lab.ready(a)
    lab.healthy()
    for name, case in CASES.items():
        if name == "reads" or name in ONLY or not ONLY and name != "hour":
            lab.say(f"======== {name}")
            print(name, flush=True)
            try:
                case(lab)
            except Exception as e:
                lab.say(f"!!! {name}: {type(e).__name__}: {e}")
                broken.append(f"{name}: {type(e).__name__}: {e}")
    for n in lab.agents:
        with open(f"{OUT}/logs/{KIND}-{RUN}-{n}.log", "w") as f:
            f.write(podman("logs", lab.pre + n, check=False))

lines = [f"{c}: {n}: {v}" for c, n, v in facts]
if KIND == "consul":
    if not ONLY and not broken:
        with open(f"{HERE}/logs/agents-consul-{RUN}.txt", "w") as f:
            f.write("\n".join(lines) + "\n")
    print("\n".join(lines))
else:
    with open(HERE + "/logs/agents-consul-1.txt") as f:
        want = {tuple(l.rstrip("\n").split(": ", 2)[:2]): l.rstrip("\n").split(": ", 2)[2] for l in f}
    got = {(c, n): v for c, n, v in facts}
    ran = {c for c, _ in got}
    for k in [k for k in want | got if k[0] in ran]:
        known = DIFFERS.get(k)
        if got.get(k) == want.get(k) and not known:
            continue
        text = f"{k[0]}: {k[1]}: at Consul's servers {want.get(k)!r}, at unsu's {got.get(k)!r}"
        if known and got.get(k) == known[0]:
            print(f"known: {text} ({known[1]})")
        else:
            broken.append(text)
    print(f"{len(got)} facts")
for b in broken:
    print("BROKEN", b)
sys.exit(bool(broken))
