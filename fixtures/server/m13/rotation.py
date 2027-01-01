#!/usr/bin/env python3
"""WIRE-002, SEC-004: the keys of the gossip are changed while the agents run, in a datacenter with agents of both programs. Usage: rotation.py consul|unsu   (the three servers)
Beside the servers are two client agents, u1 of unsu and g1 of Consul. One whole change (install, use, remove) is asked of u1 and one of g1, each with the command of its own program; then one in which the
client of the other program stands still, as in e3.py; after each all agents have one key, in the file and in memory, and no agent ever saw another one as anything but alive. And who gets the keys over port
8300 (ruling M13-Q19d). UNSU_BIN is the binary of unsu, LOGS where the log goes."""
import json, os, re, subprocess, sys, threading, time
from ops import HERE, KEY, Lab, cli, podman

SERVERS, UNSU = sys.argv[1], os.environ["UNSU_BIN"]
bad = []


def check(lab, what, right, more=""):
    lab.say(f"{'right' if right else 'WRONG'}: {what}" + (f": {more}" if more else ""))
    if not right:
        bad.append(f"{what}: {more}")


def keyring(lab, n, *args, tries=3):
    """`keyring` at the agent n: whether it ended well, and all it said. An answer is one datagram that nobody repeats, and with servers of Consul 2 of 300 lists lacked one too: then the step is done again, as
    the guide says."""
    for _ in range(tries):
        r = cli(lab, n, "keyring", *args)
        if r.returncode == 0 or "4/5 nodes reported success" not in r.stdout + r.stderr:
            break
    return r.returncode == 0, r.stdout + r.stderr


def counts(text):
    """{pool: {key: nodes with it}} of `keyring -list`."""
    out, pool = {}, None
    for line in text.splitlines():
        if m := re.match(r"(WAN|\S+ \(LAN\)):$", line):
            pool = out.setdefault(m[1], {})
        elif m := re.match(r"  (\S+) \[(\d+/\d+)\]", line):
            pool[m[1]] = m[2]
    return out


def main(lab):
    unsu = {"unsu": UNSU}
    of_servers = unsu if SERVERS == "unsu" else {}
    servers = ["s1", "s2", "s3"]
    for i, n in enumerate(servers):
        lab.agent(n, 11 + i, "-bootstrap-expect=3", f"-encrypt={KEY[1]}", server=True, join=[11, 12, 13], **of_servers)
    lab.agent("u1", 31, f"-encrypt={KEY[1]}", join=[11, 12, 13], **unsu)
    lab.agent("g1", 32, f"-encrypt={KEY[1]}", join=[11, 12, 13])
    nodes = [*servers, "u1", "g1"]
    for n in nodes:
        lab.ready(n)
    # An unsu server is alone in its WAN pool until WAN federation, so each has a ring of its own there.
    wan, rings = ("1/1", servers) if SERVERS == "unsu" else ("3/3", ["s1"])

    def members(at):
        a = lab.get(at, "/v1/agent/members")
        return {m["Name"]: m["Status"] for m in a.json()} if a.code == 200 else {}
    while not all(set(members(n)) == set(nodes) for n in nodes) or SERVERS == "consul" and len(lab.get("s1", "/v1/agent/members?wan=1").json()) < 3:
        time.sleep(0.2)

    asleep, lost, stop = set(), set(), threading.Event()

    def watch():
        while not stop.is_set():
            for n in nodes:
                if n not in asleep and not asleep:
                    for name, status in members(n).items():
                        if status != 1:
                            lost.add(f"{n} has {name} as {status}")
            time.sleep(0.2)
    watcher = threading.Thread(target=watch)
    watcher.start()

    def has(at, key, what):
        """All agents have this one key, as the agent `at` hears, and in their files."""
        for flag in ("-list", "-list-primary"):
            ok, text = keyring(lab, at, flag)
            found = counts(text)
            check(lab, f"{what}: {flag} at {at} has the new key alone, at all nodes", ok and found == {"WAN": {key: wan}, "dc1 (LAN)": {key: "5/5"}}, found or text)
        for n in nodes:
            for name in ("local", *(["remote"] if n in servers else [])):
                text = podman("exec", lab.pre + n, "cat", f"/consul/data/serf/{name}.keyring")
                check(lab, f"{what}: {name}.keyring of {n}", json.loads(text) == [key])

    def rotate(asker, old, new, others=()):
        """A whole change; with servers of unsu each step at the others too, for their own WAN pools."""
        for step in (f"-install={new}", f"-use={new}", f"-remove={old}"):
            for n in (asker, *others):
                ok, text = keyring(lab, n, step)
                check(lab, f"{step.split('=')[0]} at {n}", ok, text if not ok else "")
            ok, text = keyring(lab, asker, "-list")
            lan = counts(text).get("dc1 (LAN)", {})
            check(lab, f"after {step.split('=')[0]} each node has each key", ok and lan.get(new) == "5/5" and set(lan.values()) == {"5/5"}, lan or text)

    others = rings if SERVERS == "unsu" else ()
    lab.say("=== asked of u1, a client agent of unsu")
    rotate("u1", KEY[1], KEY[2], others)
    has("u1", KEY[2], "asked of u1")
    lab.say("=== asked of g1, a client agent of Consul")
    rotate("g1", KEY[2], KEY[3], others)
    has("g1", KEY[3], "asked of g1")
    check(lab, "nobody left or failed during it", not lost, sorted(lost))

    for asker, asleep_one in (("u1", "g1"), ("g1", "u1")):
        old, new = (KEY[3], KEY[4]) if asker == "u1" else (KEY[4], KEY[5])
        lab.say(f"=== {asleep_one} stands still, asked of {asker}")
        asleep.add(asleep_one)
        lab.signal(asleep_one, "STOP")
        ok, text = keyring(lab, asker, f"-install={new}", tries=1)
        check(lab, "-install says that a node did not answer", not ok and "4/5 nodes reported success" in text, text)
        check(lab, "the silent node is named by a server of unsu alone", bool(re.search(f"no answer from {asleep_one}|{asleep_one}: unsu: no answer", text)) == (SERVERS == "unsu"), text)
        check(lab, "no key is in the error", new not in text)
        lab.signal(asleep_one, "CONT")
        end = time.time() + 60
        while time.time() < end and any(members(n).get(asleep_one) != 1 for n in nodes):
            time.sleep(0.2)
        time.sleep(1)
        lost.clear()
        asleep.clear()
        # The step again, as the guide says, and the rest.
        rotate(asker, old, new, others)
        has(asker, new, f"{asleep_one} stood still")
    stop.set()
    watcher.join()
    check(lab, "nobody left or failed after it", not lost, sorted(lost))

    lab.say("=== a machine that is no member asks a server on port 8300")
    r = subprocess.run(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/../../wire/rpc-port/rpc_probe.py", lab.agents["s1"], "calls", 'Internal.KeyringOperation={"Operation": "list", "Datacenter": "dc1"}'], capture_output=True, text=True)
    lab.say(f"   {r.stdout.strip()[:600]}{r.stderr.strip()[-300:]}")
    if SERVERS == "unsu":
        check(lab, "it is refused, without a key", "only for members of the gossip pools" in r.stdout and KEY[5] not in r.stdout)
    else:
        check(lab, "Consul gives it the keys", KEY[5] in r.stdout)


with Lab("rot" + SERVERS[0], 230 if SERVERS == "unsu" else 231, 1) as lab:
    main(lab)
    print("\n".join(f"WRONG {b}" for b in bad) or f"rotation.py {SERVERS}: all is right")
sys.exit(bool(bad))
