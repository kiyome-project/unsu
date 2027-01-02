#!/usr/bin/env python3
"""EVT-001, EXEC-001, WIRE-002: events, `exec` and watches in a datacenter with agents of both programs. Usage: mixed.py [SERVER C1]   (consul or unsu each; c2 is the other one than c1; else all four)
What c1 and c2 have to do is what Consul's agents of these names did in logs/: which of them lists an event with which filter. Then what each program says of the same `exec`, what the handlers of their watches
get, and what is left of all that on the machines. UNSU_BIN is the binary of unsu, LOGS where the logs go."""
import ast, json, os, re, subprocess, sys, time, urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, HERE + "/../m13"]
from facts import output  # noqa: E402
from ops import TIMEOUT, Lab, cli, podman  # noqa: E402,F401

UNSU = os.environ["UNSU_BIN"]
MARK = "unsu-test-mark"
bad = []
# Taken by both, and read otherwise by the crate `regex` or easily so (events.md 2.6).
TWENTY = [r"^\d$", r"^\D$", r"^\w$", r"^\W$", r"^\s$", r"^\S$", r"(?i)^k$", r"(?i)^s$", r"(?i)^i$", r"(?i)^[a-z]$", r"\bk\b", r"^[[:word:]]$", r"(?i)^σ$", r"^[k&&b]$", r"^[k~~b]$", r"[k&&k]", r"^[^k]$", r"^[\p{L}&&\p{Greek}]$", r"(?U)^x+$", r"k\z"]


def recorded():
    """{filter: the nodes that list it}, {pattern: the texts it finds}, {pattern: why it is refused}, the texts by their names."""
    filters, found, refused, texts = {}, {}, {}, {}
    text = r"('(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\")"
    for run in (1, 2):
        # An event can be lost, so what one of the runs has is right.
        for line in open(f"{HERE}/logs/f1events-{run}.txt", encoding="utf-8"):
            if m := re.match(rf" *[\d.]+    {text} +(\S\S \S\S \S\S)   NodeFilter", line):
                filters.setdefault(ast.literal_eval(m[1]), set()).update(set(m[2].split()) - {"--"})
    for line in open(f"{HERE}/logs/f2pattern-1.txt", encoding="utf-8"):
        if m := re.match(r" *[\d.]+    the texts: (\[.*?\]); all", line):
            texts = {n: {"x*60": "x" * 60, "(empty)": ""}.get(n) if n in ("x*60", "(empty)") else ast.literal_eval(f"'{n}'") for n in ast.literal_eval(m[1])}
        elif m := re.match(rf" *[\d.]+    {text} +refused, 500 (.*)", line):
            refused[ast.literal_eval(m[1])] = m[2]
        elif (m := re.match(rf" *[\d.]+    {text} +(.*)", line)) and ast.literal_eval(m[1]) in TWENTY:
            found.setdefault(ast.literal_eval(m[1]), set(m[2].split()) & texts.keys())
    assert len(filters) == 34 and len(found) == 20 and len(refused) > 50 and len(texts) == 27, (len(filters), len(found), len(refused), len(texts))
    return filters, found, refused, texts


def main(lab, server, first):
    kinds = {"s1": server, "c1": first, "c2": "consul" if first == "unsu" else "unsu"}
    unsu = lambda n: {"unsu": UNSU} if kinds[n] == "unsu" else {}
    filters, found, refused, texts = recorded()
    where = f"server {server}, c1 {first}"

    def check(what, right, more=""):
        lab.say(f"{'right' if right else 'WRONG'}: {what}" + (f": {more}" if more and not right else ""))
        if not right:
            bad.append(f"{where}: {what}: {str(more)[:600]}")

    def note(name):
        return ["sh", "-c", f"cat >/tmp/w.$$ && mv /tmp/w.$$ /tmp/seen-$0 # {MARK}", name]
    watches = [{"type": "key", "key": "k/a", "args": note("key")}, {"type": "event", "name": "ev", "args": note("event")}, {"type": "service", "service": "web", "args": note("service")}]
    # The services of f1events.py, and one for each text of f2pattern.py.
    tagged = [{"name": f"p{i}", "id": f"p{i}", "tags": [t]} for i, t in enumerate(texts.values())]
    own = {"c1": [{"name": "web", "tags": ["v1", "blue"]}, {"name": "db", "id": "db-7", "tags": ["master"]}, {"name": "api", "id": "x1"}],
           "c2": [{"name": "webshop", "tags": ["v2"], "check": {"ttl": "1h", "status": "critical"}}]}
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True, **unsu("s1"))
    for n in own:
        lab.agent(n, 30 + int(n[1]), "-hcl=disable_remote_exec = false", join=[11], files={"s.json": json.dumps({"services": own[n] + tagged, "watches": watches})}, **unsu(n))
    nodes = ["s1", "c1", "c2"]
    for n in nodes:
        lab.ready(n)
    time.sleep(2)
    count = 0

    def who_lists(cases):
        """cases: key to query. {key: nodes that list it}; each is fired at c1 and at c2, and once more if a node that `cases` wants lacks it, as an event can be lost."""
        nonlocal count
        have = {k: set() for k in cases}
        for key, (query, want) in list(cases.items()):
            assert want <= set(nodes), key
        for _ in range(3):
            todo = [(k, by) for k, (_, want) in cases.items() if not have[k] >= want or not have[k] and not _ for by in ("c1", "c2")]
            for at in range(0, len(todo), 80):
                fired = {}
                for k, by in todo[at:at + 80]:
                    count += 1
                    a = lab.get(by, f"/v1/event/fire/e{count}?{cases[k][0]}", method="PUT")
                    check(f"{by} takes {k!r}", a.code == 200, a) if a.code != 200 else None
                    fired[f"e{count}"] = (k, a.json()["ID"] if a.code == 200 else None)
                time.sleep(3)
                index = {}
                for n in nodes:
                    for e in lab.get(n, "/v1/event/list").json():
                        if e["Name"] in fired:
                            k, id = fired[e["Name"]]
                            have[k].add(n)
                            if e["ID"] != id:
                                check(f"{n} has the ID of {k!r}", False, (e, id))
                    for name in list(fired)[:3]:
                        a = lab.get(n, f"/v1/event/list?name={name}")
                        if a.json():
                            index.setdefault(name, set()).add(a.head["X-Consul-Index"])
                check("one index for an event at all nodes", all(len(v) == 1 for v in index.values()), index)
        return have

    lab.say("=== the recorded filters, fired at c1 and at c2")
    q = lambda s: urllib.parse.quote(s, safe="=&")
    have = who_lists({f: (q(f), want) for f, want in filters.items()})
    for f, want in filters.items():
        check(f"who lists {f!r}", have[f] == want, f"{sorted(have[f])}, recorded {sorted(want)}")
    lab.say("=== twenty patterns on 27 tags")
    q = lambda s: urllib.parse.quote(s, safe="")
    cases = {(p, t): (f"service=^p{i}$&tag={q(p)}", {"c1", "c2"} if t in found[p] else set()) for p in TWENTY for i, t in enumerate(texts)}
    have = who_lists({k: v for k, v in cases.items()})
    for p in TWENTY:
        wrong = {t: sorted(have[p, t]) for t in texts if have[p, t] != cases[p, t][1]}
        check(f"what {p!r} finds", not wrong, f"{wrong}, recorded {sorted(found[p])}")
    lab.say("=== the patterns that are refused")
    for n in ("c1", "c2"):
        wrong = {p: str(a) for p, why in refused.items() if (a := lab.get(n, f"/v1/event/fire/no?node={q(p)}", method="PUT")).code != 500 or a.text.strip() != why.strip()}
        check(f"{n} refuses them with the recorded text", not wrong, wrong)

    lab.say("=== exec over agents of both")
    left = lambda: (lab.get("s1", "/v1/kv/_rexec/?keys").text.strip(), lab.get("s1", "/v1/session/list").json())

    def both(what, *args, stdin=None, cut=False):
        said = {}
        for n in ("c1", "c2"):
            r = subprocess.run(["podman", "exec", "-i", lab.pre + n, "consul", "exec", *args], capture_output=True, text=True, input=stdin or "")
            # Consul can print the end of a node before its output.
            out, err = "\n".join(sorted(output(r.stdout).splitlines(), key=lambda x: x.startswith("==>"))), r.stderr.strip()
            if cut:  # where a piece ends is a matter of time
                out = f"{out.count('x')} x, {out.splitlines()[0]}"
            lab.say(f"{n}$ consul exec {' '.join(args)[:200]} => {r.returncode}, {out[:600]!r}, {err!r}")
            if kinds[n] == "unsu" and err.startswith("no node took part"):
                err = ""  # ruling M14-Q10
            said[n] = (r.returncode, re.sub(r"/tmp/(rexec|unsu-exec-[0-9a-f-]*-)\w+", "/tmp/SCRIPT", out), err)
            check(f"{what}, by {kinds[n]}: nothing is left in KV", left() in (("", []), ("[]", [])), left())
        check(f"{what}: both programs say the same", said["c1"] == said["c2"], said)
        return said["c1"]
    r = both("a command", f"hostname # {MARK}")
    check("both nodes ran it", r[0] == 0 and "2 / 2 node(s)" in r[1] and "c1: c1" in r[1] and "c2: c2" in r[1], r)
    r = both("an exit code", f"echo out; echo err >&2; exit 3 # {MARK}")
    check("it is 2 then", r[0] == 2 and "finished with exit code 3" in r[1], r)
    both("no shell", "-shell=false", "echo", "$HOME", "a  b")
    both("a script", "-", stdin="#!/bin/sh\necho script $#\ncat\n")
    both("a script without an interpreter", "-", stdin="echo plain $#\n")
    both("100 KB", "head -c 100000 /dev/zero | tr '\\0' x", cut=True)
    both("silent for longer than -wait", "-wait=1s", f"sleep 5; echo done # {MARK}")
    both("a service", "-service=^web$", "hostname")
    both("no such node", "-node=^zz$", "hostname")
    for n in ("c1", "c2"):
        r = subprocess.run(["podman", "exec", lab.pre + n, *TIMEOUT.split(), "-s", "INT", "3", "consul", "exec", f"sleep 20; echo late >>/tmp/late-{n} # {MARK}"], capture_output=True, text=True)
        check(f"SIGINT to the program of {kinds[n]}: nothing is left in KV", left() in (("", []), ("[]", [])), left())
    time.sleep(21)
    for n in ("c1", "c2"):
        late = podman("exec", lab.pre + n, "sh", "-c", "ls /tmp | grep late- | wc -l").strip()
        check(f"at {n} ({kinds[n]}) the command {'ended' if kinds[n] == 'unsu' else 'went on'}", late == ("0" if kinds[n] == "unsu" else "2"), late)

    lab.say("=== watches at both")
    lab.get("c2", "/v1/kv/k/a", method="PUT", body="one")
    lab.get("c1", "/v1/kv/k/a", method="PUT", body="two")
    lab.get("c1", "/v1/event/fire/ev", method="PUT", body="x")
    time.sleep(3)
    lab.get("c2", "/v1/event/fire/ev", method="PUT", body="y")
    for what, state in (("key", lambda a: a["Value"] == "dHdv"), ("event", lambda a: [e["Payload"] for e in a] == ["eQ=="]), ("service", lambda a: [i["Service"]["ID"] for i in a] == ["web"])):
        for _ in range(20):
            seen = [json.loads(podman("exec", lab.pre + n, "sh", "-c", f"cat /tmp/seen-{what} || echo null")) for n in ("c1", "c2")]
            if right := seen[0] and seen[0] == seen[1] and state(seen[0]):
                break
            time.sleep(0.5)
        check(f"the last run of both handlers of `{what}` had the last state, and the same", right, seen)

    lab.say("=== both start again, and one comes new")
    for n in ("c1", "c2"):
        lab.signal(n, "TERM")
        lab.start(n)
        lab.ready(n)
    lab.agent("c3", 33, join=[11], **unsu("c1"))
    lab.ready("c3")
    time.sleep(2)
    for n in ("c1", "c2", "c3"):
        check(f"{n} lists no old event", (a := lab.get(n, "/v1/event/list")).json() == [], a)
    for i in range(3):
        lab.get("s1", f"/v1/event/fire/after{i}", method="PUT")
        time.sleep(2)
    for n in ("c1", "c2", "c3"):
        check(f"{n} lists new ones", any(e["Name"].startswith("after") for e in lab.get(n, "/v1/event/list").json()))

    lab.say("=== what is left")
    for n in ("c1", "c2"):
        procs = podman("exec", lab.pre + n, "sh", "-c", "for p in /proc/[0-9]*; do tr '\\0' ' ' <$p/cmdline 2>/dev/null; echo; done | grep -E '[u]nsu-test-mark|^sleep' || true").strip()
        check(f"no process at {n}", not procs, procs)
        files = podman("exec", lab.pre + n, "sh", "-c", "ls -d /tmp/rexec* /tmp/unsu-exec-* /tmp/w.* 2>/dev/null || true").strip()
        check(f"no file at {n}", not files, files)
        if kinds[n] == "unsu":
            check(f"no command in the log of {n}", not [l for l in lab.output(n) if MARK in l])
    keys = lab.get("s1", "/v1/kv/?keys").json()
    check("no key and no session", keys == ["k/a"] and lab.get("s1", "/v1/session/list").json() == [], keys)


kind = lambda text: "unsu" if text == "unsu" else "consul"
runs = [tuple(map(kind, sys.argv[1:3]))] if sys.argv[2:] else [(s, c) for s in ("consul", "unsu") for c in ("unsu", "consul")]
for server, first in runs:
    with Lab(f"mix{server[0]}{first[0]}", 163 + 2 * (server == "unsu") + (first == "unsu"), 1) as lab:
        main(lab, server, first)
    print(f"mixed.py {server} {first}: {len([b for b in bad if b.startswith(f'server {server}, c1 {first}')])} are wrong", flush=True)
print("\n".join(f"WRONG {b}" for b in bad) or "mixed.py: all is right")
sys.exit(bool(bad))
