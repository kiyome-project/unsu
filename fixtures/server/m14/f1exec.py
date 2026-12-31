"""F1, `consul exec`: its session, its keys in KV as they come and go, the event `_rexec` on the wire, what the agents do, limits. Usage: f1exec.py RUN
s1, c1 (web, tag v1) and c2 (db) take part, c3 has the default (disable_remote_exec), t1 is dc2. The CLI runs in the container of c1."""
import base64, json, os, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE + "/../m13", HERE + "/../../wire/gossip/consul-2.1.1-wire"]
from ops import Lab, ask, cli, load  # noqa: E402
from lab import dec, full  # noqa: E402
import gossiplib as g  # noqa: E402

RUN = sys.argv[1]
ON = "-hcl=disable_remote_exec = false"


class Eye:
    """Every state of the keys below a prefix and of the sessions, asked every 20 ms; the events of Serf from the packets."""

    def __init__(self, lab, at="s1"):
        self.lab, self.quiet = lab, False
        self.p = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/../m13/e3.py", "tap", lab.iface], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        lab.helpers.append(self.p)
        self.p.stdout.readline()
        self.packets, self.told = [], set()
        threading.Thread(target=lambda: [self.packets.append(json.loads(l)) for l in self.p.stdout], daemon=True).start()
        threading.Thread(target=self.loop, args=(at,), daemon=True).start()

    def loop(self, at):
        old, sessions = {}, {}
        while not self.lab.stop:
            a, b = self.lab.get(at, "/v1/kv/?recurse"), self.lab.get(at, "/v1/session/list")
            t = a.at + a.took
            new = {e["Key"]: (e["Value"], e.get("Session"), e["Flags"], e["LockIndex"]) for e in a.json()} if a.code == 200 else {}
            now = {s["ID"]: s for s in b.json()} if b.code == 200 else {}
            if not self.quiet:
                for i in now.keys() - sessions.keys():
                    self.lab.say(f"   session + {json.dumps(now[i])}", t)
                for i in sessions.keys() - now.keys():
                    self.lab.say(f"   session - {i}", t)
                for k in sorted(new.keys() - old.keys() | {k for k in new.keys() & old.keys() if new[k] != old[k]}):
                    v = base64.b64decode(new[k][0] or "")
                    self.lab.say(f"   key {k} = {v[:1000 if len(v) <= 1000 else 30]!r}" + (f"... ({len(v)} bytes)" if len(v) > 1000 else "") + f", session {new[k][1]}, flags {new[k][2]}, LockIndex {new[k][3]}", t)
                if old.keys() - new.keys():
                    self.lab.say(f"   gone: {len(old.keys() - new.keys())} keys, {sorted(old.keys() - new.keys())[:2]} ...", t)
            old, sessions = new, now
            time.sleep(0.02)

    def events(self, since):
        for m in [m for m in list(self.packets) if m["at"] >= since]:
            for kind, body in g.decode_packet(bytes.fromhex(m["data"]), [])[1]:
                if kind == "user" and body[0] == 3 and body not in self.told:
                    self.told.add(body)
                    v = g.dec(body, 1)[0]
                    pay = v["Payload"]
                    self.lab.say(f"   event on the wire: {v['Name']!r}, LTime {v['LTime']}, CC {v['CC']}, payload {dec(pay)[0] if pay[:1] and pay[0] >= 128 else pay!r}\n           | bytes: {body.hex()}", m["at"])


with Lab("f1exec", 243, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", ON, server=True)
    lab.agent("t1", 21, "-bootstrap-expect=1", "-datacenter=dc2", ON, f"-retry-join-wan={lab.p}11", server=True)
    lab.agent("c1", 31, ON, join=[11], files={"s.json": '{"service": {"name": "web", "tags": ["v1"]}}'})
    lab.agent("c2", 32, ON, join=[11], files={"s.json": '{"service": {"name": "db"}}'})
    lab.agent("c3", 33, join=[11])
    for n in ("s1", "t1", "c1", "c2", "c3"):
        lab.ready(n)
    eye = Eye(lab)
    time.sleep(1)

    def run(text, *args, log=False, rpc=(), cut=1500, stdin=None, after=1.0, quiet=False, at="c1"):
        lab.say(f"=== {text}")
        eye.quiet, t = quiet, time.time()
        r = subprocess.run(["podman", "exec", *(["-i"] if stdin is not None else []), lab.pre + at, "consul", "exec", *args], capture_output=True, text=True, input=stdin)
        took = time.time() - t
        lab.say(f"{at}$ consul exec {' '.join(args)[:200]} => {r.returncode}, {took:.2f} s" + "".join(f"\n           {k}| {l[:200]}" for k, s in (("o", r.stdout), ("e", r.stderr)) for l in s[:cut].splitlines()) + (f"\n           ({len(r.stdout)} bytes on stdout)" if len(r.stdout) > cut else ""))
        time.sleep(after)
        eye.events(t)
        if log:
            for n in ("c1", "c2", "c3", "s1", "t1"):
                lab.logs(n, r"(?i)^(?!.*(warning:|messageUser)).*(remote exec|_rexec)", since=t)
        if rpc:
            for m in list(lab.events):
                if m["kind"] == "call" and m["at"] >= t and m["method"].split(".")[0] in rpc:
                    lab.say(f"   RPC {m['from']} -> {m['to']} {m['method']} {json.dumps(full(m['body']), default=repr)[:700]}", m["at"])
        eye.quiet = False
        return r
    run("one command everywhere", "-verbose", "hostname", log=True, rpc=("KVS", "Session"))
    ask(lab, "c1", "GET", "/v1/event/list", cut=2000)
    run("where a command runs, and as whom", "-node=^c2$", "pwd; id; env | sort; ps -o pid,ppid,pgid,args | grep -v ps")
    run("stdout and stderr, an exit code", "-node=^c2$", "echo out; sleep 0.5; echo err >&2; printf no-newline; exit 3")
    run("without a shell", "-node=^c2$", "-shell=false", "echo", "$HOME", "a  b")
    run("a program that is not there, without a shell", "-node=^c2$", "-shell=false", "nosuchprogram", log=True)
    run("a script by stdin", "-node=^c2$", "-", stdin="#!/bin/sh\necho script $0 $#; cat $0 | head -n 3\n")
    run("the filters: -service=web", "-service=web", "hostname")
    run("the filters: -service=web -tag=v2", "-service=web", "-tag=v2", "hostname")
    run("the filters: a node that has it off", "-node=c3", "hostname", log=True)
    run("options: -prefix, -wait-repl", "-node=^c2$", "-prefix=my/exec", "-wait-repl=1s", "hostname")
    run("100 KB of output", "-node=^c2$", "head -c 100000 /dev/zero | tr '\\0' x", cut=300)
    run("a line each second for 6 s, -wait default 2 s", "-node=^c2$", "for i in 1 2 3 4 5 6; do echo $i; sleep 1; done")
    run("silent for 9 s, -wait=2s", "-node=^c2$", "-wait=2s", "sleep 9; echo done", log=True)
    run("silent for 40 s, -wait=2s, the heartbeats", "-node=^c2$", "-wait=2s", "sleep 40; echo done", rpc=("Session",))
    lab.say("=== the CLI gets SIGINT while the command runs")
    t = time.time()
    p = subprocess.Popen(["podman", "exec", lab.pre + "c1", "timeout", "-s", "INT", "3", "consul", "exec", "-node=^c2$", "sleep 31; touch /tmp/was-not-killed"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    out = p.communicate()[0]
    lab.say(f"   exit code {p.returncode}, {time.time() - t:.1f} s: {out!r}")
    ps = lambda: subprocess.run(["podman", "exec", lab.pre + "c2", "sh", "-c", "ps -o pid,args | grep '[s]leep 31'; ls /tmp/was-not-killed 2>&1"], capture_output=True, text=True).stdout
    for w in (1, 10, 25):
        time.sleep(w)
        lab.say(f"   on c2: {ps()!r}")
    lab.logs("c2", r"(?i)remote exec", since=t)
    lab.say("=== the agent of the command is killed while it runs")
    t = time.time()
    p = subprocess.Popen(["podman", "exec", lab.pre + "c1", "consul", "exec", "-verbose", "-wait=4s", "-node=^c2$", "echo begin; sleep 30"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(3)
    lab.signal("c2", "KILL")
    out = p.communicate()[0]
    lab.say(f"   the CLI: exit code {p.returncode}, {time.time() - t:.1f} s: {out!r}")
    time.sleep(2)
    lab.start("c2")
    lab.ready("c2")
    time.sleep(3)
    for size in (1000, 100000, 370000, 400000, 600000):
        run(f"a script of {size} bytes", "-node=^c2$", "-", stdin="echo big $(wc -c <$0)\n#" + "x" * (size - 26) + "\n", quiet=size > 1000, after=0.3)
    lab.say("=== two at once")
    ps = [subprocess.Popen(["podman", "exec", lab.pre + n, "consul", "exec", "-node=^c2$", f"echo from {n}; sleep 1; echo end {n}"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) for n in ("c1", "s1")]
    for p in ps:
        out = p.communicate()[0]
        lab.say(f"   {p.returncode} {out!r}")
    time.sleep(1)
    run("in the other datacenter", "-datacenter=dc2", "-verbose", "hostname", log=True, rpc=("KVS", "Session"))
    run("in the other datacenter, asked of a server", "-datacenter=dc2", "-verbose", "hostname", log=True, rpc=("KVS", "Session"), at="s1")
    lab.say(f"   the keys of dc2 now: {lab.get('t1', '/v1/kv/?recurse')}; its sessions {lab.get('t1', '/v1/session/list')}")
    run("in one that is not known", "-datacenter=nope", "hostname")
    lab.say("=== the event by hand")
    for name, body in (("_rexec", "x"), ("_rexec", '{"Prefix":"_rexec","Session":"nope"}')):
        t = time.time()
        ask(lab, "c1", "PUT", f"/v1/event/fire/{name}?node=^c2$", body)
        time.sleep(3)
        lab.logs("c2", r"(?i)exec", since=t)
        lab.say(f"   c2 lists {[e['Name'] for e in lab.get('c2', '/v1/event/list').json()]}")
