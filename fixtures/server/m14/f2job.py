"""F2c: `_rexec` by hand: jobs and events that the CLI does not write, and what the CLI makes of answers that no agent writes. Usage: f2job.py RUN
c2 takes part in `exec` and is the only one. eye.py notes every key and session as it changes."""
import json, os, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m13")
from ops import Lab, load  # noqa: E402
from eye import Eye  # noqa: E402

RUN = sys.argv[1]
MARK = "echo run >>/tmp/ran; echo out"

with Lab("f2job", 158, RUN) as lab:
    load(lab)
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.agent("c1", 31, join=[11])
    lab.agent("c2", 32, "-hcl=disable_remote_exec = false", join=[11])
    for n in ("s1", "c1", "c2"):
        lab.ready(n)
    eye = Eye(lab)
    time.sleep(1)
    ran = lambda: subprocess.run(["podman", "exec", lab.pre + "c2", "sh", "-c", "wc -l </tmp/ran 2>/dev/null || echo 0"], capture_output=True, text=True).stdout.strip()

    def session(**more):
        return lab.get("c1", "/v1/session/create", method="PUT", body={"Name": "by hand", "Behavior": "delete", "TTL": "60s"} | more).json()["ID"]

    def put(key, value, by=None, note=True):
        a = lab.get("c1", f"/v1/kv/{key}" + (f"?acquire={by}" if by else ""), method="PUT", body=value if isinstance(value, bytes) else value.encode())
        if note:
            lab.say(f"   PUT {key}{' with acquire' if by else ''}: {a}", a.at)

    def fire(payload, wait=2.5):
        t, was = time.time(), ran()
        p = payload if isinstance(payload, str) else json.dumps(payload)
        lab.say(f"   the event {p}: {lab.get('c1', '/v1/event/fire/_rexec?node=^c2$', method='PUT', body=p).code}")
        time.sleep(wait)
        lab.logs("c2", r"(?i)(remote exec|rexec)", since=t)
        lab.say(f"   the command ran {int(ran()) - int(was)} times")

    def case(text, job, lock="own", prefix="_rexec", wait=2.5, event=None, twice=False):
        """lock: own, none, other."""
        lab.say(f"=== {text}")
        s = session()
        by = {"own": s, "none": None, "other": session() if lock == "other" else None}[lock]
        if job is not None:
            put(f"{prefix}/{s}/job", job if isinstance(job, (str, bytes)) else json.dumps(job), by)
        for _ in range(1 + twice):
            fire(event if event is not None else {"Prefix": prefix, "Session": s}, wait)
        lab.say(f"   keys left: {[k for k in (lab.get('s1', '/v1/kv/?keys').json() or [])] if lab.get('s1', '/v1/kv/?keys').code == 200 else []}")
        eye.quiet = True
        lab.get("c1", "/v1/kv/?recurse", method="DELETE")
        for x in lab.get("s1", "/v1/session/list").json():
            lab.get("c1", f"/v1/session/destroy/{x['ID']}", method="PUT")
        time.sleep(0.3)
        eye.quiet = False
        return s
    OK = {"Command": MARK, "Wait": 2000000000}
    case("as the CLI does it", OK)
    case("a job without a lock", OK, lock="none")
    case("a job locked by another session", OK, lock="other")
    case("the same event twice", OK, twice=True)
    lab.say("=== a session that there is not, a key without a lock")
    s = "00000000-0000-4000-8000-00000000abcd"
    put(f"_rexec/{s}/job", json.dumps(OK))
    fire({"Prefix": "_rexec", "Session": s})
    lab.get("c1", "/v1/kv/?recurse", method="DELETE")
    case("no job", None)
    lab.say("=== a Session that is no UUID, a path")
    put("_rexec/a/b/job", json.dumps(OK))
    fire({"Prefix": "_rexec", "Session": "a/b"})
    lab.get("c1", "/v1/kv/?recurse", method="DELETE")
    for text, wait in (("0", 0), ("-1", -1), ("absent", None), ("a text, \"2s\"", "2s"), ("1 ns", 1), ("a fraction, 1.5e9", 1.5e9)):
        case(f"Wait {text}, the command is silent for 2 s", {"Command": "echo run >>/tmp/ran; sleep 2; echo out"} | ({} if wait is None else {"Wait": wait}), wait=4)
    for text, job in (("no JSON", "hostname"), ("empty", ""), ("a list", "[]"), ("null", "null"), ("{}", "{}"), ("another key too", OK | {"Bogus": 1}), ("keys in small letters", {"command": MARK, "wait": 2000000000}), ("Command is a number", {"Command": 5, "Wait": 1}),
                      ("Command and Args", OK | {"Args": ["sh", "-c", "echo args; echo run >>/tmp/ran"]}), ("Command and Script", OK | {"Script": "ZWNobyBzY3JpcHQ7IGVjaG8gcnVuID4+L3RtcC9yYW4K"}), ("Args and Script", {"Args": ["sh", "-c", "echo args; echo run >>/tmp/ran"], "Script": "ZWNobyBzY3JpcHQ7IGVjaG8gcnVuID4+L3RtcC9yYW4K", "Wait": 2000000000}),
                      ("Args empty", {"Args": [], "Wait": 2000000000}), ("Script that is no base64", {"Script": "%%", "Wait": 1})):
        case(f"the job: {text}", job)
    case("another prefix", OK, prefix="other/place")
    case("a prefix that ends in a slash", OK, prefix="slash/")
    for text, p in (("no Prefix", {"Session": "SID"}), ("empty Prefix", {"Prefix": "", "Session": "SID"}), ("no Session", {"Prefix": "_rexec"}), ("another key", {"Prefix": "_rexec", "Session": "SID", "Bogus": 1}), ("null", None)):
        lab.say(f"=== the event: {text}")
        s = session()
        put(f"_rexec/{s}/job", json.dumps(OK), s)
        fire(json.dumps(p).replace("SID", s))
        lab.get("c1", f"/v1/session/destroy/{s}", method="PUT")
    fire("")

    def cli(text, *writes, args=()):
        """The CLI asks nobody; what stands in writes comes by hand: (seconds, node/key, value)."""
        lab.say(f"=== the CLI: {text}")
        t = time.time()
        p = subprocess.Popen(["podman", "exec", lab.pre + "c1", "consul", "exec", "-node=^nobody$", "-wait=3s", *args, "hostname"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="backslashreplace")
        out = []

        def loop():
            for line in p.stdout:
                out.append(line)
                lab.say(f"   CLI| {line.rstrip()!r}")
        r = threading.Thread(target=loop)
        r.start()
        while (k := lab.get("s1", "/v1/kv/?keys")).code != 200 or not k.json():  # 200 and [] is possible
            time.sleep(0.02)
        s = k.json()[0].split("/")[1]
        time.sleep(0.6)
        for pause, key, value in writes:
            time.sleep(pause)
            put(f"_rexec/{s}/{key}", value, s)
        p.wait()
        r.join()
        lab.say(f"   exit code {p.returncode} after {time.time() - t:.1f} s")
    A = [(0, "f/ack", ""), (0.3, "f/out/00000", "first\n")]
    cli("a node as it should be", *A, (0.3, "f/exit", "0"))
    cli("a text after the exit", *A, (0.3, "f/exit", "0"), (0.5, "f/out/00001", "late\n"))
    cli("a text after the exit, -verbose", *A, (0.3, "f/exit", "0"), (0.5, "f/out/00001", "late\n"), args=("-verbose",))
    cli("an ack and nothing more", (0, "f/ack", ""))
    cli("an ack and nothing more, -wait=1s", (0, "f/ack", ""), args=("-wait=1s",))
    cli("an ack, and an empty piece 4 s later", (0, "f/ack", ""), (4, "f/out/00000", ""))
    cli("a second exit, of another code", *A, (0.3, "f/exit", "0"), (0.5, "f/exit", "7"))
    cli("an exit of a node without an ack", (0, "g/exit", "0"))
    cli("an exit of 0 from g without an ack, f acks and never ends", (0, "f/ack", ""), (0.3, "g/exit", "0"))
    cli("out before the ack", (0, "f/out/00000", "early\n"), (0.3, "f/ack", ""), (0.3, "f/exit", "0"))
    cli("pieces out of order", (0, "f/ack", ""), (0.3, "f/out/00005", "five\n"), (0.3, "f/out/00001", "one\n"), (0.3, "f/exit", "0"))
    cli("a piece that is written again", *A, (0.4, "f/out/00000", "changed\n"), (0.3, "f/exit", "0"))
    cli("an exit that is no number", *A, (0.3, "f/exit", "abc"))
    cli("an exit of -1 and one of 300", (0, "f/ack", ""), (0.2, "f/exit", "-1"), (0.2, "g/ack", ""), (0.2, "g/exit", "300"))
    cli("keys that mean nothing", (0, "f/ack", ""), (0.2, "f/bogus", "x"), (0.2, "loose", "x"), (0.2, "f/out/zz", "zz\n"), (0.2, "f/out/00001/deep", "deep\n"), (0.2, "f/exit", "0"))
    cli("a text without a line feed, bytes, escapes of a terminal", (0, "f/ack", ""), (0.2, "f/out/00000", b"no end"), (0.2, "f/out/00001", b"a\xff\x00b\n"), (0.2, "f/out/00002", b"\x1b[31mred\x1b[0m\n"), (0.2, "f/exit", "0"))
    cli("names of nodes with a blank and with a slash", (0, "x%20y/ack", ""), (0.2, "x%20y/out/00000", "t\n"), (0.2, "x%20y/exit", "0"), (0.2, "a/b/ack", ""), (0.2, "a/b/out/00000", "t\n"), (0.2, "a/b/exit", "0"))
