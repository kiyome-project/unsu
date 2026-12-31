#!/usr/bin/env python3
"""A client agent of Consul that has thousands of streams, and one whose servers have no place for more (docs/protocol/agent.md 11.7).

full.py many consul|unsu RUN    one server, one agent that is asked for 4600 names
full.py past 1|3 RUN            servers of unsu, one agent that is asked for 8600 names, more than the 8192 of one address
full.py full 1|3 RUN            servers of unsu; two more agents at the address of c1 take its 8192 places at the server s1 first

UNSU_BIN: the binary, else target/m10/bin/unsu. Results in logs/fullWHAT-RUN.txt, of past in logs/pastWHAT-RUN.txt."""
import collections, os, re, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
from lab import Lab, podman  # noqa: E402

CASE, WHAT, RUN = sys.argv[1:]
UNSU = None if WHAT == "consul" else os.environ.get("UNSU_BIN", HERE + "/../../../target/m10/bin/unsu")
IPS = [11, 12, 13][:3 if WHAT == "3" else 1]
SERVERS = [f"s{i + 1}" for i in range(len(IPS))]


class Full(Lab):
    def say(self, text, at=None):
        super().say(text, at)
        print(self.lines[-1][1][:600], flush=True)

    def write(self, names, port):
        for i in range(0, len(names), 50):
            ops = [{"Service": {"Verb": "set", "Node": "n1", "Service": {"Service": n, "Port": port}}} for n in names[i:i + 50]]
            a = self.get("s1", "/v1/txn", method="PUT", body=ops)
            assert a.code == 200, a
        return a.at + a.took

    def ask(self, n, which, query, port=None):
        """What the agent n answers for each name: right is an instance with that port, or none without a port."""
        t, out, longest = time.time(), collections.Counter(), 0
        for i in range(0, len(which), 100):
            for q in [self.send(n, f"/v1/health/service/{x}?{query}", timeout=15) for x in which[i:i + 100]]:
                a = q.get()
                longest = max(longest, a.took)
                ports = [e["Service"]["Port"] for e in a.json()] if a.code == 200 else None
                out["right" if ports == ([port] if port else []) else f"200 {ports}" if ports is not None else re.sub(r"10[.][0-9.:>-]+", "ADDR", f"{a.code} {a.text.strip()}")] += 1
        return f"{dict(out)} in {time.time() - t:.1f} s, the longest {longest:.1f} s"

    def keep_on(self, names, minutes):
        """Asks c1 for them again and again."""
        out, end = collections.Counter(), time.time() + 60 * minutes
        while time.time() < end:
            for q in [self.send("c1", f"/v1/health/service/{x}?cached", timeout=15) for x in names]:
                out[q.get().code] += 1
            time.sleep(1)
        self.say(f"c1 is asked for them again and again, {minutes} min: {dict(out)}")
        self.cost()

    def cost(self):
        for n in SERVERS if UNSU else []:
            self.say(f"    {n}: " + re.sub(r"\s+", " ", podman("exec", self.pre + n, "sh", "-c", "echo processor time in 0.01 s: $(cut -d' ' -f14,15 /proc/1/stat); grep VmRSS /proc/1/status")))


with Full(f"{'past' if CASE == 'past' else 'full'}{WHAT}", {"consul": 116, "unsu": 117, "1": 118, "3": 119}[WHAT], RUN) as lab:
    for n, ip in zip(SERVERS, IPS):
        lab.agent(n, ip, f"-bootstrap-expect={len(IPS)}", server=True, join=IPS, unsu=UNSU, level="debug" if UNSU else "info")
    lab.agent("c1", 21, join=IPS, mem="3g", level="info")
    lab.ready("c1")
    lab.do("s1", "/v1/catalog/register", {"Node": "n1", "Address": "192.0.2.1", "Service": {"Service": "web", "Port": 1}})
    if CASE == "many":
        names = [f"m{i:04}" for i in range(4600)]
        lab.write(names, 1)
        for i in range(0, 4600, 500):
            lab.say(f"names {i} to {min(i + 500, 4600) - 1}, ?cached: " + lab.ask("c1", names[i:i + 500], "cached", 1))
        lab.say("names 4500 to 4599, ?index=1&wait=2s: " + lab.ask("c1", names[4500:], "index=1&wait=2s", 1))
        lab.write(names, 2)
        time.sleep(3)
        lab.say("names 0 to 499 after a change, ?cached: " + lab.ask("c1", names[:500], "cached", 2))
    elif CASE == "past":
        names = [f"m{i:04}" for i in range(8600)]
        lab.write(names, 1)
        for i in (0, 2000, 4000, 6000):
            lab.say(f"names {i} to {i + 1999}, ?cached: " + lab.ask("c1", names[i:i + 2000], "cached", 1))
        lab.say("names 8000 to 8191, ?cached: " + lab.ask("c1", names[8000:8192], "cached", 1))
        lab.cost()
        lab.say("names 8192 to 8391, ?cached: " + lab.ask("c1", names[8192:8392], "cached", 1))
        lab.say("names 8392 to 8491, ?index=1&wait=2s: " + lab.ask("c1", names[8392:8492], "index=1&wait=2s", 1))
        lab.say("names 8492 to 8599, ?index=1&wait=60s: " + lab.ask("c1", names[8492:], "index=1&wait=60s", 1))
        lab.say("names 8192 to 8599, plain: " + lab.ask("c1", names[8192:], "", 1))
        lab.cost()
        if WHAT == "1":
            lab.keep_on(names[8192:8492], 4)
        lab.write(names, 2)
        time.sleep(3)
        lab.say("names 0 to 8191 after a change, ?cached: " + lab.ask("c1", names[:8192], "cached", 2))
        lab.say("names 8192 to 8599 after a change, ?cached: " + lab.ask("c1", names[8192:], "cached", 2))
        lab.cost()
    else:
        for i, n in enumerate(("f1", "f2")):
            podman("exec", "-d", lab.pre + "c1", "consul", "agent", f"-node={n}", f"-data-dir=/tmp/{n}", f"-bind={lab.agents['c1']}", "-client=0.0.0.0", "-dns-port=-1", f"-http-port={8510 + i}",
                   f"-serf-lan-port={8311 + i}", f"-retry-join={lab.p}11:8301")
            lab.agents[n] = f"{lab.agents['c1']}:{8510 + i}"
            time.sleep(3)
            lab.ready(n)
        # c1 has no stream yet. With three servers the others may choose another one than c1.
        for n, count in (("f1", 4096), ("f2", 4096)):
            lab.say(f"{n}, {count} names without an instance: " + lab.ask(n, [f"{n}{i:04}" for i in range(count)], "cached"))
        lab.cost()
        names = [f"m{i:03}" for i in range(300)]
        lab.write(names, 1)
        for what in ("cached", "cached", "index=1&wait=2s", ""):
            lab.say(f"c1, 300 names, ?{what}: " + lab.ask("c1", names, what, 1))
        lab.keep_on(names, 4 if WHAT == "1" else 1)
        lab.say("c1, a minute later, ?cached: " + lab.ask("c1", names, "cached", 1))
        index = lab.get("f1", "/v1/health/service/f10000?index=1").head["X-Consul-Index"]
        q = lab.send("f1", f"/v1/health/service/f10000?index={index}&wait=30s")
        time.sleep(0.5)
        done = lab.write(["f10000"], 1)
        a = q.get()
        lab.say(f"a change of a name of f1, which has its place: {a.code}, {a.at + a.took - done:.3f} s after the write")
        lab.say("=== f1 and f2 end, so there is place")
        podman("exec", lab.pre + "c1", "pkill", "-KILL", "-f", "node=f[12]")
        for wait in (5, 25, 60, 60):
            time.sleep(wait)
            lab.say(f"c1, {wait} s later, ?cached: " + lab.ask("c1", names, "cached", 1))
        lab.cost()
    for n in ["c1"] + SERVERS:
        # An agent of unsu logs to stderr.
        log = subprocess.run(["podman", "logs", lab.pre + n], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=True).stdout
        said = collections.Counter(re.sub(r"10[.][0-9.:>-]+", "ADDR", m) for m in re.findall(r'subscribe call failed: err="(.*?)" failure', log))
        lab.say(f"the log of {n}: " + "; ".join(f"{c} times {t}" for t, c in said.most_common()))
        if UNSU and n != "c1":
            ends = collections.Counter(re.sub(r"[0-9.]+:[0-9]+", "ADDR", m) for m in re.findall(r"gRPC connection from (.*)", log))
            lab.say(f"connections for streams that {n} ended: {dict(ends)}")
            rare = [int(x) for x in re.findall(r"left_out=(\d+).*?subscriptions open, the most|subscriptions open, the most.*?left_out=(\d+)", log) for x in x if x]
            lab.say(f"subscriptions that {n} refused: {sum(rare) + len(rare)}, and those since the last line of its log")
        for l in [l for l in log.splitlines() if "subscriptions open" in l or "open subscriptions" in l][:5]:
            lab.say(f"    {l[:400]}")
