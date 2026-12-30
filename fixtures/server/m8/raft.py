#!/usr/bin/env python3
"""G4 to G6 of M8: three Consul 2.1.1 servers that lose a leader or a quorum (docs/protocol/http-api.md 7.3 and
server.md 9.8). Black box.
  raft.py g4|g4-follower|g5|g5-lost|g6|g6-min3 RUN      writes logs/ITEM-RUN.txt
g4: both followers are killed, what the leader says of itself. g4-follower: the leader and a follower are killed, then the
survivor is started again. g5: transfer-leader?id=, 20 times idle and 20 under writes. g5-lost: the same to a server that is
stopped or frozen and comes back, at once and 8 s later, with autopilot's cleanup off. g6: the leader is frozen for 40 s, woken, and its
successor killed 2 s later. g6-min3: the same with autopilot's min_quorum 3.
An internal network of its own with static addresses, joined by address, no port published. Needs rootless podman.
Processes in the network (`podman unshare --rootless-netns`) ask over HTTP; the one on the host stops and starts.
"""
import datetime, json, os, re, subprocess, sys, threading, time, urllib.error, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
NET, PRE, P = "unsu_m8raft", "m8raft-", "10.92.83.1"  # s1 is 10.92.83.11
S = ["s1", "s2", "s3"]
ID = {n: f"00000000-0000-4000-8000-0000000000f{n[1]}" for n in S}
BY_ADDR = {f"{P}{n[1]}:8300": n for n in S}


def http(n, path, method="GET", body=None, timeout=25):
    try:
        with urllib.request.urlopen(urllib.request.Request(f"http://{P}{n[1]}:8500{path}", data=body, method=method), timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except OSError:
        return 0, "no answer"


def short(path, code, text):
    if code != 200:
        return f"{code} {text}" if code else text
    if "raft/configuration" in path:
        rows = sorted(json.loads(text)["Servers"], key=lambda s: s["ID"])
        return " ".join(BY_ADDR[s["Address"]] + ("" if s["Voter"] else "(non-voter)") + ("*" if s["Leader"] else "") for s in rows)
    if "status/leader" in path:
        a = json.loads(text)
        return BY_ADDR.get(a, repr(a))
    if "agent/self" in path:
        r = json.loads(text)["Stats"]["raft"]
        return f"{r['state']} term {r['term']}"
    return text


# ---- in the network

def poll(t0, *paths):
    """Asks every server for every path ten times a second and prints an answer that differs from the one before."""
    lock = threading.Lock()

    def one(n, path):
        last = None
        while True:
            at = time.time()
            got = short(path, *http(n, path))
            if got != last:
                last = got
                took = time.time() - at
                with lock:
                    print(f"{time.time() - float(t0):8.3f}   {n} {path}: {got}" + (f"  (after {took:.1f} s)" if took > 1 else ""), flush=True)
            time.sleep(0.1)
    for n in S:
        for path in paths:
            threading.Thread(target=one, args=(n, path)).start()


def leader(servers=S):
    """The one that all servers name, or None."""
    got = {short("status/leader", *http(n, "/v1/status/leader", timeout=2)) for n in servers}
    return got.pop() if len(got) == 1 and got <= set(S) else None


def wait_leader(servers=S):
    while not (l := leader(servers)):
        time.sleep(0.1)
    return l


def ready():
    while True:
        l = wait_leader()
        code, text = http(l, "/v1/operator/autopilot/health")
        if code == 200 and json.loads(text)["FailureTolerance"] == 1:
            return print(l)
        time.sleep(0.5)


def transfers(count, writes):
    stop = threading.Event()
    errors = []

    def write(i):
        while not stop.is_set():
            code, text = http(S[i % 3], f"/v1/kv/w{i}", "PUT", b"x" * 512)
            if code != 200:
                errors.append(f"{code} {text.strip()}")
    ts = [threading.Thread(target=write, args=(i,)) for i in range(int(writes))]
    for t in ts:
        t.start()
    for i in range(int(count)):
        old = wait_leader()
        x = [n for n in S if n != old][i % 2]
        ask = [old, x, [n for n in S if n not in (old, x)][0]][i % 3]
        at = time.time()
        code, text = http(ask, f"/v1/operator/raft/transfer-leader?id={ID[x]}", "POST")
        answered = time.time() - at
        now = short("status/leader", *http(x, "/v1/status/leader"))
        while (l := leader()) in (old, None) and time.time() - at < 15:
            time.sleep(0.005)
        knows = time.time() - at
        time.sleep(1)
        print(f"  {i + 1:2} {old} -> {x}, asked at {ask}: {code} {text.strip()} after {answered * 1000:.0f} ms; then {x} names {now}; "
              f"all name {l} after {knows * 1000:.0f} ms, one second later {leader()}; term {short('agent/self', *http(x, '/v1/agent/self'))}", flush=True)
    stop.set()
    for t in ts:
        t.join()
    if int(writes):
        print("  writes that failed: " + ("; ".join(f"{errors.count(e)} times {e}" for e in sorted(set(errors))) or "none"))


def transfer_to(old, x, ask):
    """One transfer to a server that does not answer."""
    at = time.time()
    code, text = http(ask, f"/v1/operator/raft/transfer-leader?id={ID[x]}", "POST", timeout=60)
    print(f"  {old} -> {x}, asked at {ask}: {code} {text.strip()} after {time.time() - at:.3f} s", flush=True)


# ---- on the host

def podman(*a):
    return subprocess.run(["podman", *a], check=True, capture_output=True, text=True).stdout.strip()


def act(verb, n):
    """Process 1 of the image is an init; only consul itself is frozen."""
    podman(*{"kill": ["kill", PRE + n], "start": ["start", PRE + n]}.get(verb) or ["exec", PRE + n, "killall", {"freeze": "-STOP", "wake": "-CONT"}[verb], "consul"])


def net(*a, **kw):
    return subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-B", __file__, "net", *map(str, a)], check=True, capture_output=True, text=True, **kw).stdout


class Run:
    def __init__(self, item, run):
        self.lines, self.item, self.peers = [], item, None
        image = re.search(r"image: (docker.io/hashicorp/consul:\S+)", open(HERE + "/../../../devenv/compose.yaml").read())[1]
        podman("network", "create", "--internal", "--subnet", "10.92.83.0/24", NET)
        for n in S:
            hcl = {"g6-min3": "autopilot { min_quorum = 3 }", "g5-lost": "autopilot { cleanup_dead_servers = false }"}.get(item, "")
            podman("run", "-d", "--name", PRE + n, "--hostname", n, "--network", NET, "--ip", f"{P}{n[1]}", "--memory", "1g", image, "agent", "-server",
                   "-bootstrap-expect=3", f"-node={n}", f"-node-id={ID[n]}", "-data-dir=/consul/data", f"-bind={P}{n[1]}", "-client=0.0.0.0",
                   *[f"-retry-join={P}{i}" for i in (1, 2, 3)], *(["-hcl", hcl] if hcl else []))
        self.leader = net("ready").strip()
        self.others = [n for n in S if n != self.leader]
        self.t0 = time.time()
        self.poller = None

    def poll(self, *paths):
        self.poller = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", __file__, "net", "poll", str(self.t0), *paths], stdout=subprocess.PIPE, text=True)
        self.reader = threading.Thread(target=lambda: self.lines.extend(l.rstrip("\n") for l in self.poller.stdout))
        self.reader.start()

    def say(self, text, at=None):
        self.lines.append(f"{(at or time.time()) - self.t0:8.3f} {text}")

    def do(self, verb, n):
        act(verb, n)
        self.say(f"=== {verb} {n}")

    def close(self, run):
        if self.poller:
            subprocess.run(["pkill", "-P", str(self.poller.pid)])
            self.poller.terminate()
            self.reader.join()
        out = [f"# {self.item}, run {run}: the leader is {self.leader}; seconds; the servers' answers when they change (* marks `Leader`)",
               *sorted(self.lines, key=lambda l: float(l[:8]) if re.match(r" *\d+\.\d+ ", l) else 0)] if self.item != "g5" else self.lines
        out.append("## the logs of the servers (raft, autopilot, members; a line that repeats stands once for each server and step)")
        log = []
        steps = [float(l[:8]) for l in self.lines if "===" in l]
        for n in S:
            seen = set()
            for l in subprocess.run(["podman", "logs", PRE + n], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout.splitlines():
                m = re.match(r"(\d{4}-\S+?)Z? +(\[.*)", l)
                if not m or not re.search(r"raft|autopilot|serf\.lan: serf: Event|leader|member|Raft", m[2]) or re.search(r"\[DEBUG\]|routine:|memberlist|area=wan|verifier|\[core\]|leaf-certs|cert-manager", m[2]):
                    continue
                t = datetime.datetime.fromisoformat(m[1] + "+00:00").timestamp() - self.t0
                key = (sum(s < t for s in steps), re.sub(r"[\d.]+", "", m[2]))
                if t > 0 and key not in seen:
                    seen.add(key)
                    log.append(f"{t:8.3f} {n} {m[2][:260]}")
        out += sorted(log, key=lambda l: float(l[:8]))
        with open(f"{HERE}/logs/{self.item}-{run}.txt", "w") as f:
            f.write("\n".join(l.rstrip() for l in out) + "\n")


def cli(r, n):
    text = subprocess.run(["podman", "exec", PRE + n, "consul", "operator", "raft", "list-peers", "-stale"], capture_output=True, text=True)
    out = "\n".join("           | " + l for l in (text.stdout + text.stderr).strip().splitlines())
    r.say(f"$ consul operator raft list-peers -stale, at {n}: exit {text.returncode}" + (", as before" if out == r.peers else "\n" + out))
    r.peers = out


CONF = "/v1/operator/raft/configuration"


def main(item, run):
    r = Run(item, run)
    old, (a, b) = r.leader, r.others
    if item.startswith("g4"):
        r.poll(CONF + "?stale", CONF, "/v1/status/leader", "/v1/agent/self")
        time.sleep(3)
        stay = old if item == "g4" else a
        gone = [n for n in S if n != stay]
        cli(r, stay)
        for n in gone:
            r.do("kill", n)
        for _ in range(8):
            cli(r, stay)
            time.sleep(5)
        if item == "g4-follower":
            r.do("kill", stay)
            r.do("start", stay)
            for _ in range(4):
                time.sleep(5)
                cli(r, stay)
        for n in gone:
            r.do("start", n)
        time.sleep(20)
    elif item == "g5":
        r.lines += [f"# g5, run {run}: the first leader is {old}", "## 20 transfers", net("transfers", 20, 0).rstrip(), "## 20 transfers while six clients write", net("transfers", 20, 6).rstrip()]
    elif item == "g5-lost":
        r.poll("/v1/status/leader", "/v1/agent/self")
        # what is done to X, seconds until the transfer, whether the leader is asked, seconds until X is back
        for verb, wait, at_leader, rest in (("kill", 0, True, 10), ("kill", 8, True, 10), ("freeze", 0, True, 10), ("freeze", 8, True, 10),
                                            ("kill", 0, False, 0), ("freeze", 0, False, 0), ("freeze", 0, False, 10)):
            old = net("ready").strip()
            x, third = [n for n in S if n != old]
            r.do(verb, x)
            time.sleep(wait)
            r.say(net("transfer_to", old, x, old if at_leader else third).strip())
            time.sleep(rest)
            r.do({"kill": "start", "freeze": "wake"}[verb], x)
            time.sleep(15)
    else:
        r.poll(CONF + "?stale", "/v1/status/leader", "/v1/agent/self", "/v1/kv/a?consistent")
        time.sleep(3)
        r.do("freeze", old)
        time.sleep(40)
        nxt = net("wait_leader_of", a, b).strip()
        r.do("wake", old)
        time.sleep(2)
        r.do("kill", nxt)
        time.sleep(90)
        r.do("start", nxt)
        time.sleep(45)
    r.close(run)


if __name__ == "__main__":
    if sys.argv[1] == "net":
        a = sys.argv[3:]
        {"poll": poll, "ready": ready, "transfers": transfers, "transfer_to": transfer_to, "wait_leader_of": lambda *s: print(wait_leader(s))}[sys.argv[2]](*a)
    else:
        try:
            main(*sys.argv[1:])
        finally:
            subprocess.run(["podman", "rm", "-f", "-v", "-t", "0", *[PRE + n for n in S]], capture_output=True)
            subprocess.run(["podman", "network", "rm", NET], capture_output=True)
