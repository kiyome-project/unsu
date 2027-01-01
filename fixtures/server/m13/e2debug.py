"""E2: `consul debug`: which requests it makes and when, what is in the archive, what an agent with a gossip key and tokens gives away.
Usage: e2debug.py RUN. The contents of host.json and of the profiles are not noted: they are of the machine."""
import datetime, json, re, subprocess, sys, time
from ops import KEY, TIMEOUT, Lab, cli, load

RUN = sys.argv[1]
SECRET = "unsu-test-key-agent-token"


def shape(v, depth=2):
    """The keys of a value, with the kind of what is below."""
    if isinstance(v, dict):
        return "{" + ", ".join(f"{k}: {shape(x, depth - 1)}" for k, x in v.items()) + "}" if depth else "{…}"
    if isinstance(v, list):
        return f"[{len(v)} of {shape(v[0], depth)}]" if v else "[]"
    return type(v).__name__


def requests(lab, n, since):
    """What the agent's log says of the requests, in the order in which they ended; the start is the end less the latency."""
    for l in lab.output(n):
        m = re.match(r"(\S+)Z \[DEBUG\] agent\.http: Request finished: method=(\S+) url=(\S+) from=\S+ latency=(\S+)", l)
        if m:
            t = datetime.datetime.fromisoformat(m[1] + "+00:00").timestamp()
            if t >= since and "node/" not in m[3]:
                lab.say(f"   request {m[2]} {m[3]}, took {m[4]}", t)


def content(lab, n, path, tar=False):
    if tar:
        cli(lab, n, "sh", "-c", f"rm -rf /tmp/open; mkdir /tmp/open; tar xzf {path} -C /tmp/open; ls -l {path} | cut -c1-10", sh=True)
        path = "/tmp/open"
    for f in podman_lines(lab, n, f"find {path} -type f | sort"):
        text = podman_text(lab, n, f)
        name = f[len(path):]
        what = f"{len(text)} bytes"
        if f.endswith(".json"):
            try:
                what = shape(json.loads(text), 3 if "host" in f else 2)[:1500]
            except json.JSONDecodeError as e:
                what = f"no single JSON value ({e}), begins " + repr(text[:260])
        elif f.endswith(".log"):
            what += ", begins " + repr(text[:260])
        lab.say(f"   {name}: {what}")
        for k, s in (("the gossip key", KEY[1]), ("the token", SECRET)):
            if s in text:
                lab.say(f"   !! {name} holds {k}: " + "".join("\n           | " + l[:400] for l in text.splitlines() if s in l)[:1500])


def podman_lines(lab, n, cmd):
    return cli(lab, n, "sh", "-c", cmd, sh=True, note=False).stdout.splitlines()


def podman_text(lab, n, f):
    return subprocess.run(["podman", "exec", lab.pre + n, "cat", f], capture_output=True).stdout.decode("utf-8", "replace")


with Lab("e2debug", 213, RUN) as lab:
    load(lab)
    more = [f"-encrypt={KEY[1]}", "-hcl=acl { tokens { agent = \"" + SECRET + "\" default = \"" + SECRET + "\" } }"]
    lab.agent("s1", 11, "-bootstrap-expect=1", "-hcl=enable_debug=true", *more, server=True)
    lab.ready("s1")
    lab.agent("c1", 31, *more, join=[11])
    lab.ready("c1")
    for n, args in (("s1", "-duration=11s -interval=5s -output=/tmp/all"), ("c1", "-duration=11s -interval=5s -output=/tmp/all"), ("s1", "-duration=11s -interval=5s -output=/tmp/dir -archive=false")):
        lab.say(f"=== debug on {n}")
        t = time.time()
        cli(lab, n, "debug", *args.split())
        requests(lab, n, t)
        content(lab, n, "/tmp/dir" if "false" in args else "/tmp/all.tar.gz", "false" not in args)
    for what in ("metrics", "logs", "pprof", "host", "agent", "members"):
        lab.say(f"=== -capture={what} on s1")
        t = time.time()
        cli(lab, "s1", "debug", "-duration=11s", "-interval=5s", f"-capture={what}", f"-output=/tmp/one-{what}", "-archive=false")
        requests(lab, "s1", t)
        lab.say("   files: " + ", ".join(podman_lines(lab, "s1", f"cd /tmp/one-{what} && find . -type f | sort")))
    lab.say("=== without a flag for the output; ended by SIGINT, then by SIGTERM")
    for sig in ("INT", "TERM"):
        cli(lab, "s1", "sh", "-c", f"mkdir -p /tmp/w{sig}; cd /tmp/w{sig}; {TIMEOUT} -s {sig} 7 consul debug -capture=metrics -capture=logs; echo code $?; ls -l | cut -c1-10,45-", sh=True)
    lab.say("=== profiles by hand: on s1 (enable_debug) and on c1")
    for n in ("s1", "c1"):
        for path in ("", "heap", "goroutine", "cmdline", "symbol", "profile?seconds=1", "trace?seconds=1", "nosuch"):
            a = lab.get(n, "/debug/pprof/" + path)
            lab.say(f"{n}: GET /debug/pprof/{path} -> {a.code} {a.head.get('Content-Type')} {a.took:.1f} s, {len(a.raw)} bytes" + (", with the gossip key" if KEY[1].encode() in a.raw else ""))
