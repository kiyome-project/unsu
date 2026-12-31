"""F1 with ACLs: who may fire, list and wait for events, what `exec` needs of the CLI's token and of the agent's, the token of a watch. Usage: f1acl.py RUN"""
import json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m13")
from ops import Lab, cli, load  # noqa: E402

RUN = sys.argv[1]
ROOT = "unsu-test-key-root"
ACL = "-hcl=acl { enabled = true, default_policy = \"deny\", tokens { agent = \"%s\" } }"
NODES = 'node_prefix "" { policy = "write" }\nservice_prefix "" { policy = "read" }\n'
RULES = {"nothing": 'key "none" { policy = "read" }', "read-a": 'event "a" { policy = "read" }', "write-a": 'event "a" { policy = "write" }', "write-prefix-a": 'event_prefix "a" { policy = "write" }', "deny-ab": 'event_prefix "a" { policy = "read" }\nevent "ab" { policy = "deny" }',
         "exec-key": 'key_prefix "_rexec" { policy = "write" }', "exec-session": 'key_prefix "_rexec" { policy = "write" }\nsession_prefix "" { policy = "write" }', "exec-node": 'key_prefix "_rexec" { policy = "write" }\nsession_prefix "" { policy = "write" }\nagent_prefix "" { policy = "read" }',
         "exec-event": 'key_prefix "_rexec" { policy = "write" }\nsession_prefix "" { policy = "write" }\nagent_prefix "" { policy = "read" }\nevent "_rexec" { policy = "write" }',
         "agent-off": NODES, "agent-on": NODES + 'key_prefix "_rexec" { policy = "write" }', "watch": 'key_prefix "" { policy = "read" }\nevent_prefix "" { policy = "read" }'}
TOKEN = {n: f"00000000-0000-4000-8000-0000000014{i:02}" for i, n in enumerate(RULES)}
WATCH = [{"type": "key", "key": "z", "handler_type": "script", "args": ["sh", "-c", "cat >>/tmp/$0; echo >>/tmp/$0", n], **({"token": t} if t else {})} for n, t in (("none", ""), ("good", TOKEN["watch"]), ("bad", TOKEN["nothing"]))]

with Lab("f1acl", 244, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", ACL % ROOT, f'-hcl=acl {{ tokens {{ initial_management = "{ROOT}" }} }}', server=True)
    root = {"X-Consul-Token": ROOT}
    for _ in range(300):
        if lab.get("s1", "/v1/acl/tokens", headers=root).code == 200:
            break
        time.sleep(0.2)
    for n, r in RULES.items():
        assert (a := lab.get("s1", "/v1/acl/policy", method="PUT", headers=root, body={"Name": n, "Rules": r})).code == 200, a
        assert (a := lab.get("s1", "/v1/acl/token", method="PUT", headers=root, body={"SecretID": TOKEN[n], "Policies": [{"Name": n}]})).code == 200, a
        lab.say(f"token <{n}>: {r!r}")
    for i, n in ((1, "agent-off"), (2, "agent-on")):
        lab.agent(f"c{i}", 30 + i, ACL % TOKEN[n], "-hcl=disable_remote_exec = false", join=[11], files={"w.json": json.dumps({"watches": WATCH})})
    for _ in range(300):
        if len(lab.get("s1", "/v1/catalog/nodes", headers=root).json()) == 3:
            break
        time.sleep(0.2)
    time.sleep(4)

    def named(x):
        for n, t in TOKEN.items():
            x = x.replace(t, f"<{n}>")
        return x
    head = lambda n: {} if not n else root if n == "root" else {"X-Consul-Token": TOKEN[n]}
    lab.say("=== who may fire a, ab and x")
    for n in ("", "nothing", "read-a", "write-a", "write-prefix-a", "root"):
        for e in ("a", "ab", "x"):
            a = lab.get("c1", f"/v1/event/fire/{e}", method="PUT", headers=head(n))
            lab.say(f"   <{n}> {e}: {a.code} {'' if a.code == 200 else named(a.text.strip())!r}")
    time.sleep(2)
    lab.say("=== who sees which")
    for n in ("", "nothing", "read-a", "write-a", "write-prefix-a", "deny-ab", "root"):
        for q in ("", "?name=x"):
            a = lab.get("c1", "/v1/event/list" + q, headers=head(n))
            lab.say(f"   <{n}> {q}: {a.code} " + (f"{[e['Name'] for e in a.json()]}, headers {({k: v for k, v in a.head.items() if k.startswith('X-')})}" if a.code == 200 else named(a.text)))
    lab.say("=== exec, by the token of the CLI; c1's agent has no right to _rexec, c2's has it")
    for n in ("nothing", "exec-key", "exec-session", "exec-node", "exec-event", "root"):
        t = time.time()
        r = cli(lab, "c1", "exec", "-verbose", "-wait=2s", f"-token={ROOT if n == 'root' else TOKEN[n]}", "hostname", note=False)
        lab.say(f"   <{n}> => {r.returncode} {named(r.stdout)!r} {named(r.stderr)!r}")
        if n in ("exec-event", "root"):
            for c in ("c1", "c2"):
                lab.logs(c, r"\[ERROR\].*exec", since=t)
    lab.say("=== the watches: without a token (the agent's own is not taken?), with a right one, with one without the right")
    lab.get("s1", "/v1/kv/z", method="PUT", body="1", headers=root)
    time.sleep(3)
    out = cli(lab, "c2", "sh", "-c", "for f in none good bad; do echo $f: $(cat /tmp/$f 2>/dev/null); done", sh=True, note=False).stdout
    lab.say(f"   {out!r}")
    lab.logs("c2", r"[wW]atch")
