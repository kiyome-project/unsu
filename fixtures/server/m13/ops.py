"""What the cases of M13 share, on m9/lab.py: an answer with its headers, the CLI in an agent's container, a stream read as it comes.
With UNSU_ALL all agents are unsu's (operations.sh), and `consul` in their containers is unsu too."""
import base64, json, os, re, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE + "/../m9", HERE + "/../m12"]
import lab as m9  # noqa: E402
from lab import podman  # noqa: E402,F401
from common import config, load, parallel  # noqa: E402,F401

KEY = [base64.b64encode(b"unsu-test-key-not-a-secret-0000%d" % i).decode() for i in range(10)]
UNSU = os.environ.get("UNSU_ALL")
# unsu has no other datacenter yet, so a lab of it has no t1.
DC2 = () if UNSU else ("t1",)
# GNU's says 124 and not what the program said.
TIMEOUT = "timeout --preserve-status" if UNSU else "timeout"
SKIP = {"Date", "Content-Length", "Vary"}


class Lab(m9.Lab):
    """An agent of unsu reads /consul/config as one in Consul's image does."""

    def agent(self, n, ip, *args, files=None, create=(), unsu=UNSU, **kw):
        if unsu:
            args += ("-config-dir=/consul/config",)
            create = (*create, "-v", "/consul/config", "-v", f"{os.path.realpath(unsu)}:/usr/local/bin/consul:ro,z")
            files = {self.path(name): text for name, text in (files or {}).items()}
        super().agent(n, ip, *args, files=files, create=create, unsu=unsu, **kw)

    def path(self, name):
        return name if name[0] == "/" else f"/consul/config/{name}"

    def put(self, n, name, text):
        super().put(n, self.path(name), text)


def ask(lab, n, method, path, body=None, cut=400, **kw):
    """One request, noted with the headers and the body of its answer."""
    a = lab.get(n, path, method=method, body=body, **kw)
    text = a.text if len(a.text) <= cut else a.text[:cut] + f"… ({len(a.text)} bytes)"
    lab.say(f"{n}: {method} {path}" + (f" {json.dumps(body, default=repr)}" if body is not None else "") + f" -> {a.code} {json.dumps({k: v for k, v in a.head.items() if k not in SKIP})}; {a.took:.2f} s; {text!r}", a.at)
    return a


def cli(lab, n, *args, sh=False, note=True, cut=2000):
    """`consul args` in the container of the agent n; its exit code, stdout and stderr."""
    t = time.time()
    r = subprocess.run(["podman", "exec", "-w", "/tmp", lab.pre + n, *(args if sh else ("consul", *args))], capture_output=True, text=True)
    if note:
        out = "".join(f"\n           {k}| {l}" for k, s in (("o", r.stdout), ("e", r.stderr)) for l in s[:cut].splitlines())
        lab.say(f"{n}$ {'' if sh else 'consul '}{' '.join(args)} => {r.returncode}, {time.time() - t:.2f} s{out}", t)
    return r


def self_(lab, n):
    return lab.get(n, "/v1/agent/self").json()


class Stream:
    """stream.py on a path of the agent n; .take() is what has come since the last call: (time, text) pieces."""

    def __init__(self, lab, n, path, seconds, slow=None):
        self.lab, self.pieces, self.done = lab, [], 0
        self.p = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/stream.py", lab.agents[n], path, str(seconds), *([str(slow)] if slow else [])], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        lab.say(f"{n}: GET {path} begins")
        threading.Thread(target=self.loop, daemon=True).start()

    def loop(self):
        for line in self.p.stdout:
            m = json.loads(line)
            self.pieces.append((m["at"], m.get("data", f"[{m.get('end')}]")))

    def take(self, note=True, cut=600):
        new, self.done = self.pieces[self.done:], len(self.pieces)
        for at, text in new if note else ():
            self.lab.say(f"   comes: {text[:cut]!r}" + (f"… ({len(text)})" if len(text) > cut else ""), at)
        return new

    def close(self):
        self.p.stdin.close()
        self.p.wait()
