"""Records what `consul lock` does, from Consul 2.1.1 as a black box (docs/protocol/cli.md, sections 2.1 and 6.5).
Runs in one container (record-more.sh) that holds the agents, a logging proxy of its own for each CLI process, and the CLI.
Usage: more.py OUTDIR f1|f2|f3|CASE...   writes OUTDIR/<case>.txt and the seconds to OUTDIR/times.json."""
import base64
import http.client
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

OUT = sys.argv[1] if __name__ == "__main__" else None
CONSUL = "/consul/consul"
S1, C1 = "127.0.0.11", "127.0.0.31"  # a server agent and a client agent
ENV = {"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": "/tmp"}
CHILD = "/h/child.py"
TIMES = {}


# ---- masks: sessions get a number in the order in which a case shows them; indexes and other clocks are masked

class Mask:
    pinned = False  # True: the node IDs that a recording has chosen itself are shown

    def __init__(self):
        self.ids = {}

    def __call__(self, text):
        text = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", lambda m: m[0] if self.pinned and m[0].startswith("00000000-0000-4000-8000-") else self.ids.setdefault(m[0], f"<id-{len(self.ids) + 1}>"), text)
        text = re.sub(r'("(?:CreateIndex|ModifyIndex)": ?)\d+', r"\1<n>", text)
        text = re.sub(r"([?&;](?:index|cas)=)[1-9]\d*", r"\1<n>", text)
        text = re.sub(r"(wait=)(\d*[1-9]\d|\d*0[1-9])ms", r"\1<rest>ms", text)
        text = re.sub(r"[\x00-\x08\x0b-\x1f\x7f]", lambda m: f"\\x{ord(m[0]):02x}", text)
        text = re.sub(r"((?:Create|Modify)Index +)\d+", r"\1<n>", text)
        text = re.sub(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+(Z|[+-]\d\d:\d\d)", "<time>", text)
        text = re.sub(r"(\.tmp)\d+", r"\1<n>", text)
        text = re.sub(r"(child pid )\d+", r"\1<pid>", text)
        text = re.sub(r"(127\.0\.0\.1:)(\d{5})", r"\1<port>", text)
        return text


def decoded(value):
    """A KV value as text with its bytes shown, or null."""
    return None if value is None else base64.b64decode(value).decode("latin-1")


# ---- the logging proxy

class Proxy:
    """Forwards to an agent and logs. mode: pass, 500 (every answer), hang (no answer); stop() refuses connections from then on."""
    def __init__(self, target=(S1, 8500)):
        self.log, self.mode, self.lock, self.socks = [], "pass", threading.Lock(), set()
        proxy = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do(self):
                if "chunked" in self.headers.get("Transfer-Encoding", ""):
                    body = b""
                    while n := int(self.rfile.readline(), 16):
                        body += self.rfile.read(n)
                        self.rfile.readline()
                    self.rfile.readline()
                else:
                    body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                rec = {"at": time.monotonic(), "method": self.command, "path": self.path, "headers": dict(self.headers), "body": body}
                with proxy.lock:
                    proxy.log.append(rec)
                got = []

                def forward():
                    try:
                        c = http.client.HTTPConnection(*target, timeout=700)
                        c.request(self.command, self.path, body or None, {k: v for k, v in self.headers.items() if k.lower() not in ("host", "content-length", "transfer-encoding", "accept-encoding")})
                        r = c.getresponse()
                        got.append((r.status, r.getheaders(), r.read()))
                    except (OSError, http.client.HTTPException) as e:
                        got.append(e)
                if proxy.mode == "pass":
                    threading.Thread(target=forward, daemon=True).start()
                while proxy.mode == "pass" and not got:  # a change of the mode also ends the requests that wait
                    time.sleep(0.005)
                while proxy.mode == "hang":
                    time.sleep(0.1)
                if proxy.mode == "500":
                    status, hdrs, data = 500, [], b"broken by the proxy"
                elif not got or isinstance(got[0], Exception):
                    rec["status"] = "(connection closed)"
                    self.close_connection = True
                    return
                else:
                    status, hdrs, data = got[0]
                rec.update(status=status, reply=data, done=time.monotonic(), index=dict(hdrs).get("X-Consul-Index"))
                self.send_response_only(status)
                for k, v in hdrs:
                    if k.lower() not in ("content-length", "transfer-encoding", "connection"):
                        self.send_header(k, v)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_PUT = do_DELETE = do_POST = do

            def setup(self):
                super().setup()
                proxy.socks.add(self.connection)

            def log_message(self, *a):
                pass

        class S(ThreadingHTTPServer):
            daemon_threads = True

            def handle_error(self, *a):  # a client that went away
                pass
        self.server = S(("127.0.0.1", 0), H)
        self.addr = f"127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        for s in list(self.socks):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def lines(self, mask):
        """One line for each request: method, target, body, status and the answer. A blocking read of the monitor stands once, since how often it
        wakes is a race. In a KV answer each key stands with its flags, value and session; keys and holders are in the order of the masked IDs."""
        first, monitor, rest, destroy, last = [], [], [], [], None
        for r in list(self.log):
            reply = r.get("reply", b"")
            if r["path"].startswith("/v1/agent/self"):
                text = "(not kept)"
            elif r["path"].startswith("/v1/kv/") and r["method"] == "GET" and r.get("status") == 200 and reply[:2] == b"[{":
                es = [mask(f"{e['Key']} flags={e['Flags']} value={decoded(e['Value'])!r} session={e.get('Session')}") for e in json.loads(reply)]
                text = " | ".join(holders(x) for x in sorted(es))
            else:
                text = reply.decode("latin-1").strip()
            body = "body=" + holders(mask(repr(r["body"].decode("latin-1")))) if r["body"] else ""
            head = mask(" ".join(x for x in (r["method"], r["path"], body, "->", str(r.get("status", "(no answer)"))) if x))
            line = f"{head} {mask(text)}".rstrip()
            if "consistent=" in head and "index=" in head and r.get("status") in (200, 404):
                line = head + " (once or more)"
            if "consistent=" in head or "/session/renew/" in head:
                if monitor and monitor[-1].split(" (x")[0] == line:
                    n = int((re.search(r" \(x(\d+)\)$", monitor[-1]) or [0, "1"])[1]) + 1
                    line = line if "once or more" in line else f"{line} (x{n})"
                    monitor.pop()
                monitor.append(line)
            elif "/session/destroy/" in head:
                if r.get("status") == 200:  # one that fails overlaps the end of the program: it is seen or not
                    destroy.append(line)
            elif monitor:
                rest.append(line)
            else:
                first.append(line)
        # the clean-up, the end of the session and the last read of the monitor overlap: each has its own place here
        return [*first, *(["-- while held"] if monitor else []), *monitor, *(["-- at the end"] if rest or destroy else []), *rest, *destroy]


def holders(text):
    """The holders of a semaphore stand in the order of their IDs, which are random: shown in the order of the masked IDs."""
    return re.sub(r'(?<="Holders":\{)[^}]*', lambda m: ",".join(sorted(m[0].split(","))), text)


# ---- agents and direct requests

def api(method, path, body=None, host=S1, raw=False):
    c = http.client.HTTPConnection(host, 8500, timeout=30)
    c.request(method, path, body if body is None or isinstance(body, bytes) else json.dumps(body))
    r = c.getresponse()
    data = r.read()
    if raw:
        return r.status, data.decode()
    return json.loads(data) if r.status == 200 and data.strip() else None


AGENTS = {}


def agent(name, addr, *flags):
    data = f"/tmp/data-{name}"
    AGENTS[name] = subprocess.Popen([CONSUL, "agent", f"-node={name}", f"-data-dir={data}", f"-bind={addr}", f"-client={addr}", "-datacenter=m7", *flags],
                                    stdout=open(f"/tmp/{name}.log", "a"), stderr=subprocess.STDOUT, env=ENV, start_new_session=True)


def until(test, seconds=60, every=0.1):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            got = test()
            if got:
                return got
        except (OSError, http.client.HTTPException, ValueError):
            pass
        time.sleep(every)
    raise SystemExit(f"waited in vain at line {sys._getframe(1).f_lineno}")


def server_up(host=S1):
    until(lambda: api("GET", "/v1/health/service/consul?passing", host=host))


def start_agents(client=False):
    if "s1" not in AGENTS or AGENTS["s1"].poll() is not None:
        agent("s1", S1, "-server", "-bootstrap-expect=1", "-node-id=00000000-0000-4000-8000-000000000011", "-hcl=performance { raft_multiplier = 1 }")
    server_up()
    if client and ("c1" not in AGENTS or AGENTS["c1"].poll() is not None):
        agent("c1", C1, f"-retry-join={S1}", "-node-id=00000000-0000-4000-8000-000000000031")
    if client:
        server_up(C1)


# ---- running the CLI

class Run:
    """One CLI process with a proxy of its own."""

    def __init__(self, *args, env=None, stdin=None, direct=None, target=(S1, 8500), pipe=False):
        self.args = args
        self.proxy = None if direct else Proxy(target)
        self.begin = time.monotonic()
        self.p = subprocess.Popen([CONSUL, *args], env={**ENV, "CONSUL_HTTP_ADDR": direct or self.proxy.addr, **(env or {})}, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  stdin=subprocess.PIPE if stdin is not None or pipe else subprocess.DEVNULL, start_new_session=True)
        self.out, self.err, self.code, self.end = b"", b"", None, None
        self.readers = [threading.Thread(target=self.read, args=(n,), daemon=True) for n in ("out", "err")]
        for t in self.readers:
            t.start()
        if stdin is not None:
            self.p.stdin.write(stdin)
            self.p.stdin.close()

    def read(self, name):
        f = self.p.stdout if name == "out" else self.p.stderr
        while True:
            part = os.read(f.fileno(), 65536)
            if not part:
                return
            setattr(self, name, getattr(self, name) + part)

    def has(self, method, part, n=1):
        """n answered requests of this method whose path holds the part."""
        return sum(r["method"] == method and part in r["path"] and "status" in r for r in self.proxy.log) >= n

    def wait(self, timeout=90):
        if self.code is not None:
            return self
        try:
            self.code = self.p.wait(timeout)
        except subprocess.TimeoutExpired:
            os.killpg(self.p.pid, signal.SIGKILL)
            self.p.wait()
            self.code = f"(none: still running {timeout} s later, when the recording ended it)"
        self.end = time.monotonic()
        for t in self.readers:
            t.join(2)
        self.err = re.sub(rb"(?s)^Usage:\n.*?(?=^\S|\Z)", b"(usage, not kept)\n", self.err, flags=re.M)
        # clean room: when the program crashes, its report names its own source. Only the message is kept, never the trace.
        self.err = re.sub(rb"(?s)\n*^(\[signal |goroutine \d).*", b"\n(a stack trace, not kept)\n", self.err, flags=re.M)
        return self


def save_times():
    old = {}
    if os.path.exists(f"{OUT}/times.json"):
        old = json.load(open(f"{OUT}/times.json"))
    json.dump({**old, **TIMES}, open(f"{OUT}/times.json", "w"), indent=1, sort_keys=True)


class Case:
    """The files of one case. Everything in it shares one numbering of the IDs."""

    def __init__(self, name):
        self.name, self.mask, self.parts = name, Mask(), []

    def add(self, title, text):
        self.parts.append(f"## {self.mask(title)}\n{self.mask(text).rstrip(chr(10))}\n")

    def state(self, title, prefix, sessions=True):
        """Every key below the prefix and every session, as the API gives them; values are shown decoded, keys in the order of the masked IDs."""
        ss = sorted(api("GET", "/v1/session/list") or [], key=lambda s: s["CreateIndex"])
        for s in ss:
            self.mask(s["ID"])
        text = "".join(sorted(holders(self.mask(json.dumps({**e, "Value": decoded(e["Value"])}).replace('\\"', '"'))) + "\n" for e in api("GET", f"/v1/kv/{prefix}?recurse") or [])) or "no keys\n"
        if sessions:
            text += "".join("session " + json.dumps(s) + "\n" for s in ss) or "no sessions\n"
        self.add(title, text)

    def run(self, title, r, http=True):
        text = f"exit {r.code}\n" + "".join(f"{n}: {x}\n" for n, s in (("stdout", r.out), ("stderr", r.err)) for x in s.decode("utf-8", "backslashreplace").splitlines())
        self.add(f"{title}: consul " + " ".join(json.dumps(a) if re.search(r"[^\w./=:-]", a) or not a else a for a in r.args), text)
        if http and r.proxy:
            self.add(f"{title}: requests", "\n".join(r.proxy.lines(self.mask)))

    def time(self, what, seconds):
        TIMES.setdefault(self.name, {}).setdefault(what, []).append(round(seconds, 2))

    def save(self):
        with open(f"{OUT}/{self.name}.txt", "w") as f:
            f.write("\n".join(self.parts))


def clean():
    for s in api("GET", "/v1/session/list") or []:
        api("PUT", f"/v1/session/destroy/{s['ID']}")
    api("DELETE", "/v1/kv/?recurse")


# ---- lock (F1 to F3)

class Child:
    """`child.py log`: which signals it got, when, and when it was gone."""
    n = 0

    def __init__(self, *more):
        Child.n += 1
        self.file = f"/tmp/child-{Child.n}"
        self.words = ["python3", CHILD, "log", self.file, *more]
        self.gone = None

    def lines(self):
        try:
            return [x.split() for x in open(self.file).read().splitlines()]
        except FileNotFoundError:
            return []

    def started(self, timeout=30):
        self.pid = int(until(self.lines, timeout)[0][2])
        threading.Thread(target=self.watch, daemon=True).start()

    def alive(self):
        try:
            return open(f"/proc/{self.pid}/stat").read().rsplit(")", 1)[1].split()[0] != "Z"
        except OSError:
            return False

    def watch(self):
        while self.alive():
            time.sleep(0.01)
        self.gone = time.monotonic()

    def signals(self):
        return [(x[1], float(x[0])) for x in self.lines()[1:]]


def lock(*args, child=None, **kw):
    r = Run("lock", *args, *(child.words if child else ()), **kw)
    if child:
        child.started()
    return r


def report(c, title, r, child, event, http=False, wait=90):
    """What came of a lock whose child was there when `event` (a time) happened. The order goes to the file of the case, the seconds to times.json."""
    r.wait(wait)
    time.sleep(0.2)
    if isinstance(r.code, str):
        c.run(title, r, http)
        c.add(f"{title}: signals to the child, and what became of it", " ".join([*sorted({n for n, _ in child.signals()}), "still running with its lock"]))
        return
    left = child.alive()
    c.run(title, r, http)
    names = sorted({n for n, _ in child.signals()})  # two at the same moment come in either order, and two that are the same can be one
    if "term" in child.words and names:
        names = ["ended at its first signal,"]
    c.add(f"{title}: signals to the child, and what became of it", " ".join([*names, "still running after the end of consul lock" if left else "gone"]))
    if left:
        os.kill(child.pid, signal.SIGKILL)
    else:
        c.time(f"{title}: child gone", child.gone - event)
    seen = []
    for n, at in child.signals():
        seen.append(n)
        c.time(f"{title}: {n}" + (f" {seen.count(n)}" if seen.count(n) > 1 else ""), at - event)
    c.time(f"{title}: consul lock ended", r.end - event)


def together(c, *jobs):
    """Jobs that wait a long time run at the same time; each gives back a function that writes its part, in the order given."""
    parts = [None] * len(jobs)

    def go(i):
        try:
            parts[i] = jobs[i]()
        except SystemExit as e:  # silent in a thread
            print(f"{c.name}, job {i + 1}: {e}", flush=True)
    ts = [threading.Thread(target=go, args=(i,)) for i in range(len(jobs))]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    for p in parts:
        p()


def held(*args, end="term", http=False, wait=90, title=None, event=None, c=None, **kw):
    """A lock with a child of ours (run without a shell, so signals reach it), one second of quiet, then the event."""
    def job():
        child = Child(*([end] if end else []))
        r = lock("-verbose", "-shell=false", *args, child=child, **kw)
        time.sleep(1)
        at = time.monotonic()
        event(r, child)
        r.wait(wait)
        time.sleep(0.2)
        return lambda: report(c, title, r, child, at, http)
    return job


def session_of(prefix):
    return [s["ID"] for s in api("GET", "/v1/session/list") if s["Name"].endswith(f"at '{prefix}'")][0]


def f1_lock():
    """-n=1: held, somebody waits, handed over, given back."""
    start_agents()
    c = Case("f1-lock")
    a = Run("lock", "-verbose", "one", "sleep", "3")
    until(lambda: a.has("GET", "consistent"))
    c.state("held", "one")
    b = Run("lock", "-verbose", "-name=my name", "one", "sleep", "2")
    until(lambda: b.has("GET", "one/.lock"))
    c.state("held, another waits", "one")
    a.wait()
    until(lambda: b.has("GET", "consistent"))
    c.state("handed over", "one")
    b.wait()
    c.state("given back", "one")
    c.run("the first", a)
    c.run("the one that waited", b)
    c.save()


def f1_names():
    """The default name of the session, and prefixes: from the requests."""
    start_agents()
    c = Case("f1-names")
    for args in (["n", "true"], ["n", "true", "a b", "'c'"], ["n", "true 'a b' \"c\""], ["-shell=false", "n", "true", "a b"], ["-n=2", "n", "true", "x"], ["-name=", "n", "true"], ["-name=ü 'x'", "n", "true"]):
        r = Run("lock", *args).wait()
        c.run("name", r, http=False)
        c.add("name: PUT /v1/session/create", next(x["body"].decode() for x in r.proxy.log if x["path"].startswith("/v1/session/create")))
    for prefix in ("p", "p/", "p//", "/p", "p/q", "p%2F?#", "p q", "pü", "p/.lock", ""):
        for n in ("1", "2"):
            api("DELETE", "/v1/kv/?recurse")
            r = Run("lock", f"-n={n}", "-verbose", "-timeout=2s", prefix, "sleep 0.5").wait()
            c.run(f"prefix {prefix!r}", r)
    c.save()
    clean()


def f1_semaphore():
    """-n=2: one, two and three of them, and one with another -n."""
    start_agents()
    c = Case("f1-semaphore")
    a = Run("lock", "-verbose", "-n=2", "sem", "sleep", "4")
    until(lambda: a.has("GET", "consistent"))
    c.state("one holds", "sem")
    b = Run("lock", "-verbose", "-n=2", "sem", "sleep", "7")
    until(lambda: b.has("GET", "consistent"))
    c.state("two hold", "sem")
    d = Run("lock", "-verbose", "-n=2", "sem", "sleep", "1")
    until(lambda: d.has("GET", "recurse"))
    c.state("two hold, a third waits", "sem")
    a.wait()
    until(lambda: d.has("GET", "consistent"))
    c.state("the first has gone, the third holds", "sem")
    d.wait()
    c.state("the third has gone", "sem")
    e = Run("lock", "-verbose", "-n=3", "sem", "sleep", "1").wait()
    c.state("one with -n=3 has tried: its key and session stay", "sem")
    f = Run("lock", "-verbose", "-n=1", "-timeout=2s", "sem", "true").wait()
    b.wait()
    c.state("all have gone", "sem")
    for title, r in (("the first", a), ("the second", b), ("the third", d), ("with -n=3", e), ("with -n=1", f)):
        c.run(title, r)
    # the order of the holders in the raw bytes, over several pairs
    order = []
    for i in range(6):
        x = Run("lock", "-n=3", f"order{i}", "sleep", "2")
        until(lambda: x.has("GET", "consistent"))
        y = Run("lock", "-n=3", f"order{i}", "sleep", "2")
        until(lambda: y.has("GET", "consistent"))
        raw = decoded(api("GET", f"/v1/kv/order{i}/.lock")[0]["Value"])
        order.append(list(json.loads(raw)["Holders"]))
        x.wait(), y.wait()
    c.add("six pairs of holders: their IDs in the value of .lock", "in the order of the IDs in every one" if all(x == sorted(x) for x in order) else "in some other order")
    c.save()
    clean()


LOCK_FLAGS, SEMAPHORE_FLAGS = 3304740253564472344, 16210313421097356768


def f1_existing():
    """The key is there already."""
    start_agents()
    c = Case("f1-existing")
    clean()

    def one(title, key, value, n="1", flags=0, session=None, then=None, timeout="2s"):
        one.n += 1  # a prefix for each: the lock delay of a session that is gone keeps a key closed for 15 s
        prefix = f"there{one.n}"
        path = f"/v1/kv/{prefix}/{key}?flags={flags}"
        sid = None
        if session is not None:
            sid = api("PUT", "/v1/session/create", session)["ID"]
            c.mask(sid)
            path += f"&acquire={sid}"
        if value is not None:
            value = value.replace("SID", sid or "00000000-0000-4000-8000-0000000000aa").encode()
        api("PUT", path, value)
        c.state(f"{title}: before", prefix, sessions=False)
        r = Run("lock", "-verbose", f"-n={n}", f"-timeout={timeout}", prefix, "sleep 0.5").wait()
        c.run(title, r)
        c.state(f"{title}: after", prefix, sessions=False)
        clean()
    one.n = 0
    one("other flags, no session", ".lock", "v")
    one("other flags, held by a session", ".lock", "v", session={})
    one("the flags, no session, a value", ".lock", "v", flags=LOCK_FLAGS)
    one("the flags, held by a session of somebody else", ".lock", "v", flags=LOCK_FLAGS, session={})
    one("the semaphore's flags", ".lock", '{"Limit":2,"Holders":{}}', flags=SEMAPHORE_FLAGS)
    one("another key below the prefix", "other", "v")
    one("semaphore: .lock with other flags", ".lock", '{"Limit":2,"Holders":{}}', n="2")
    one("semaphore: .lock with the flags of a lock", ".lock", None, n="2", flags=LOCK_FLAGS)
    one("semaphore: .lock without holders", ".lock", '{"Limit":2,"Holders":{}}', n="2", flags=SEMAPHORE_FLAGS)
    one("semaphore: .lock with Holders null", ".lock", '{"Limit":2,"Holders":null}', n="2", flags=SEMAPHORE_FLAGS)
    one("semaphore: .lock is empty", ".lock", "", n="2", flags=SEMAPHORE_FLAGS)
    one("semaphore: .lock is no JSON", ".lock", "junk", n="2", flags=SEMAPHORE_FLAGS)
    one("semaphore: .lock with another limit and no holders", ".lock", '{"Limit":3,"Holders":{}}', n="2", flags=SEMAPHORE_FLAGS)
    one("semaphore: .lock with two holders that have no key", ".lock", '{"Limit":2,"Holders":{"SID":true,"00000000-0000-4000-8000-0000000000bb":true}}', n="2", flags=SEMAPHORE_FLAGS)
    one("semaphore: .lock with more fields and spaces", ".lock", '{ "Holders": {}, "Limit": 2, "Extra": 1 }', n="2", flags=SEMAPHORE_FLAGS)
    one("semaphore: another key below the prefix, other flags", "other", "v", n="2")
    one("semaphore: a key with the flags and no session", "other", "v", n="2", flags=SEMAPHORE_FLAGS)
    c.save()


def session_id(run):
    return next(json.loads(x["reply"])["ID"] for x in run.proxy.log if x["path"].startswith("/v1/session/create"))


def f1_dead():
    """A holder that is killed leaves its session: until when nobody else gets in."""
    start_agents()
    c = Case("f1-dead")

    def job(n, prefix):
        def go():
            args = ["-verbose", f"-n={n}", prefix]
            holders = []
            for _ in range(n):  # one second apart, so that the first ends first
                holders.append(h := Run("lock", *args, "sleep", "1000"))
                until(lambda h=h: h.has("GET", "consistent"))
                time.sleep(1)
            for h in holders:
                os.killpg(h.p.pid, signal.SIGKILL)
            at = time.monotonic()
            for h in holders:
                h.wait()
            w = Run("lock", *args, "true").wait(120)

            def write():
                for h in holders:
                    c.mask(session_id(h))
                c.run(f"-n={n}: waits for the dead ones", w)
                c.time(f"-n={n}: after the kill, the next one was done", w.end - at)
            return write
        return go
    together(c, job(1, "dead1"), job(2, "dead2"))
    c.state("at the end", "dead", sessions=False)
    c.save()
    clean()


def f2_wait():
    """How long a wait lasts and what it asks; renewals; what -timeout bounds."""
    start_agents()
    c = Case("f2-wait")

    def renew(prefix, *flags):
        def go():
            r = Run("lock", "-verbose", *flags, prefix, "sleep", "33").wait()

            def write():
                c.run("33 s held", r)
                at = [x["at"] - r.begin for x in r.proxy.log if "renew" in x["path"]]
                for i, x in enumerate(at):
                    c.time(f"{prefix}: renewal {i + 1} after the start", x)
            return write
        return go

    def waits(title, *flags, wait=60, holder=None):
        def go():
            if holder:
                Run("lock", holder, "sleep", "20")
            time.sleep(1.5)
            r = Run("lock", "-verbose", *flags, "sleep 0.5").wait(wait)

            def write():
                c.run(title, r)
                c.time(f"{title}: ended after", r.end - r.begin)
                for i, x in enumerate(x for x in r.proxy.log if "/v1/kv/" in x["path"] and x["method"] == "GET" and x.get("done", 0) - x["at"] > 0.4):
                    c.time(f"{title}: blocking read {i + 1} took", x["done"] - x["at"])
            return write
        return go
    together(c, renew("ren"), renew("rensem", "-n=2"), waits("-timeout=2s", "-timeout=2s", "ren"), waits("-timeout=20s", "-timeout=20s", "ren"), waits("-timeout=500ms", "-timeout=500ms", "ren"),
             waits("-try=2s", "-try=2s", "ren"), waits("no -timeout", "ren1", holder="ren1"), waits("-timeout=0", "-timeout=0", "ren2", holder="ren2"), waits("-timeout=3s, -n=2 at a lock", "-timeout=3s", "-n=2", "ren"),
             waits("-timeout=-1s", "-timeout=-1s", "ren"), waits("-timeout=5", "-timeout=5", "ren"), waits("-monitor-retry=-1", "-monitor-retry=-1", "free"))
    c.save()
    clean()


def f2_fail():
    """The agent answers 500, does not answer, or is not there: before the lock is held."""
    start_agents()
    c = Case("f2-fail")

    def job(title, mode, *flags, wait=40):
        def go():
            class P(Proxy):
                def __init__(self, target):
                    super().__init__(target)
                    self.mode = mode if mode != "refused" else "pass"
            r = Run.__new__(Run)
            saved = P((S1, 8500))
            if mode == "refused":
                saved.stop()
            Run.__init__(r, "lock", "-verbose", *flags, "nope", "true", direct=saved.addr)
            r.proxy = saved
            r.wait(wait)

            def write():
                c.run(title, r)
                if isinstance(r.code, int):
                    c.time(f"{title}: ended after", r.end - r.begin)
            return write
        return go
    def waiter(title, mode, *flags, seconds=None, wait=45):
        def go():
            prefix = "w" + re.sub(r"\W", "", title)
            holder = Run("lock", *(["-n=1"]), prefix, "sleep", "12")
            until(lambda: holder.has("GET", "consistent"))
            r = Run("lock", "-verbose", *flags, prefix, "true")
            until(lambda: r.has("PUT", "session/create"))
            time.sleep(0.5)
            r.proxy.mode = mode
            at = time.monotonic()
            if seconds:
                time.sleep(seconds)
                r.proxy.mode = "pass"
            r.wait(wait)
            holder.wait()

            def write():
                r.args = [x.replace(prefix, "wfail") for x in r.args]
                for n in ("out", "err"):
                    setattr(r, n, getattr(r, n).replace(prefix.encode(), b"wfail"))
                for x in r.proxy.log:
                    x["path"], x["body"], x["reply"] = x["path"].replace(prefix, "wfail"), x["body"].replace(prefix.encode(), b"wfail"), x.get("reply", b"").replace(prefix.encode(), b"wfail")
                c.run(title, r)
                if isinstance(r.code, int):
                    c.time(f"{title}: ended after the start of the outage", r.end - at)
            return write
        return go
    together(c, waiter("waits, then 500", "500"), waiter("waits, then 500, -monitor-retry=0", "500", "-monitor-retry=0"), waiter("waits, then 500 for 1 s", "500", seconds=1), waiter("waits, then no answer, -timeout=5s", "hang", "-timeout=5s"),
             waiter("waits, then no answer", "hang"),
             job("500 to everything", "500"), job("500, -timeout=2s", "500", "-timeout=2s"), job("no answer", "hang"), job("no answer, -timeout=2s", "hang", "-timeout=2s"),
             job("refused", "refused"), job("refused, -n=2", "refused", "-n=2"))
    c.save()
    clean()


def f3_lost():
    """The lock is lost while the child runs."""
    start_agents()
    c = Case("f3-lost")
    destroy = lambda p: lambda r, ch: api("PUT", f"/v1/session/destroy/{session_of(p)}")

    def release(r, ch):
        api("PUT", f"/v1/kv/l5/.lock?release={session_of('l5')}&flags={LOCK_FLAGS}", b"")

    def sem_out(r, ch):
        api("PUT", "/v1/kv/s4/.lock?flags=%d" % SEMAPHORE_FLAGS, b'{"Limit":2,"Holders":{}}')
    H = lambda title, *a, **k: held(*a, title=title, c=c, http=True, **k)
    together(c, H("session destroyed", "l1", event=destroy("l1")), H("session destroyed, the child ignores SIGTERM", "l2", event=destroy("l2"), end=None),
             H("session destroyed, -child-exit-code", "-child-exit-code", "l3", event=destroy("l3")), H("key deleted", "l4", event=lambda r, ch: api("DELETE", "/v1/kv/l4/.lock")),
             H("key released by somebody else", "l5", event=release), H("key written by somebody else, the session stays", "l6", event=lambda r, ch: api("PUT", f"/v1/kv/l6/.lock?flags={LOCK_FLAGS}", b"x"), wait=5),
             H("semaphore: session destroyed", "-n=2", "s1", event=destroy("s1")), H("semaphore: its key deleted", "-n=2", "s2", event=lambda r, ch: api("DELETE", f"/v1/kv/s2/{session_of('s2')}"), wait=5),
             H("semaphore: .lock deleted", "-n=2", "s3", event=lambda r, ch: api("DELETE", "/v1/kv/s3/.lock"), wait=5), H("semaphore: taken out of the holders", "-n=2", "s4", event=sem_out))
    c.save()
    clean()


def f3_signals():
    """Signals to consul lock. (SIGQUIT is left out: it makes the program print about itself.)"""
    start_agents()
    c = Case("f3-signals")

    def send(*ss, pause=2):
        def go(r, ch):
            for i, s in enumerate(ss):
                if i:
                    time.sleep(pause)
                r.p.send_signal(s)
        return go
    I, T, U = signal.SIGINT, signal.SIGTERM, signal.SIGHUP
    H = lambda title, *a, **k: held(*a, title=title, c=c, http=True, **k)

    def waiting(name, s, *flags):
        def go():
            prefix = f"wait{name}{len(flags)}"
            holder = Run("lock", *flags, prefix, "sleep", "8")
            until(lambda: holder.has("GET", "consistent"))
            ids = [session_id(holder)]
            if flags:
                time.sleep(1)
                second = Run("lock", *flags, prefix, "sleep", "9")
                until(lambda: second.has("GET", "consistent"))
                ids.append(session_id(second))
            w = Run("lock", "-verbose", *flags, prefix, "true")
            until(lambda: w.has("PUT", "session/create"))
            time.sleep(1)
            at = time.monotonic()
            w.p.send_signal(s)
            w.wait(20)
            n = len(api("GET", "/v1/session/list"))

            def write():
                for i in ids:
                    c.mask(i)
                w.proxy.log = [x for x in w.proxy.log if "consistent=" not in x["path"]]  # it ends so soon that this is a race
                c.run(f"{name} while it waits" + (" (semaphore)" if flags else ""), w)
                c.time(f"{name} while it waits{' (semaphore)' if flags else ''}: ended", w.end - at)
            holder.wait()
            return write
        return go
    together(c, H("SIGINT", "i1", event=send(I)), H("SIGTERM", "i2", event=send(T)), H("SIGHUP", "i3", event=send(U)), H("SIGINT, the child ignores SIGTERM", "i4", event=send(I), end=None),
             H("SIGINT twice, the child ignores SIGTERM", "i5", event=send(I, I), end=None), H("SIGTERM, the child ignores SIGTERM", "i7", event=send(T), end=None), H("SIGTERM, -child-exit-code", "-child-exit-code", "i6", event=send(T)),
             waiting("SIGINT", I), waiting("SIGTERM", T), waiting("SIGHUP", U), waiting("SIGINT", I, "-n=2"))
    # with a shell between consul lock and the child
    for title, words in (("SIGTERM, a shell between", lambda f: f"python3 {CHILD} log {f} term; true"), ("SIGTERM, a shell that says exec", lambda f: f"exec python3 {CHILD} log {f} term")):
        ch = Child()
        r = Run("lock", "-verbose", "shell", words(ch.file))
        ch.started()
        time.sleep(0.5)
        at = time.monotonic()
        r.p.send_signal(T)
        report(c, title, r, ch, at)
    c.state("at the end (SIGHUP leaves key and session)", "i", sessions=False)
    c.save()
    clean()


def f3_child():
    """How the child is started, what it sees, and how it can end."""
    start_agents()
    c = Case("f3-child")
    show = ["python3", CHILD, "show"]
    for args in (["w", *show, "a b"], ["w", f"python3 {CHILD} show 'a b' $HOME"], ["w", *show, "$HOME", "", "'q r'", "a;", "echo", "second"], ["-shell=false", "w", *show, "a b", "$HOME", "", "'q r'"],
                 ["-shell=false", "w", f"python3 {CHILD} show"], ["-shell", "w", *show, "a b", "$HOME"], ["w", ""], ["w", "", ""], ["-shell=false", "w", ""], ["w", "/nosuch"], ["-shell=false", "w", "/nosuch"],
                 ["-child-exit-code", "-shell=false", "w", "nosuch"], ["-child-exit-code", "w", "nosuch"], ["w", "kill -9 $$"], ["-child-exit-code", "w", "kill -9 $$"], ["w", "kill -TERM $$"],
                 ["w", "exit 3"], ["-child-exit-code", "w", "exit 3"], ["-child-exit-code", "w", "exit 0"], ["w", "echo out; echo err >&2"], ["w", "--", *show], ["w", *show, "-n=2"]):
        c.run("child", Run("lock", *args).wait(), http=False)
    c.run("-pass-stdin", Run("lock", "-pass-stdin", "w", *show, stdin=b"in\n").wait(), http=False)
    c.run("without -pass-stdin", Run("lock", "w", *show, stdin=b"in\n").wait(), http=False)
    for sh in ("/bin/bash", "bash", "", "/nosuch", "/bin/echo"):
        c.run(f"SHELL={sh}", Run("lock", "w", *show, "a", env={"SHELL": sh}).wait(), http=False)
    c.run("a token in the environment and one as a flag", Run("lock", "-token=flagtoken", "w", "env | grep -c flagtoken; env | grep CONSUL_ | grep -v ADDR | sort", env={"CONSUL_HTTP_TOKEN": "envtoken"}).wait(), http=False)
    c.save()
    clean()


OUTAGES = 3


def f3_outage():
    """The agent goes away while the child runs, OUTAGES times. The time counts from the start of the outage."""
    c = Case("f3-outage")
    clean_after = [0]

    def round_(title, act, back, jobs, target=(S1, 8500), wait=100):
        """jobs: (words, flags, end). All locks run at once, straight at the agent, and see the same outage."""
        for i in range(OUTAGES):
            start_agents(True)
            clean()
            runs = []
            for k, (words, flags, end) in enumerate(jobs):
                ch = Child(*([end] if end else []))
                runs.append((f"{title}, {words}", lock("-verbose", "-shell=false", *flags, f"o{i}{k}", child=ch, direct=f"{target[0]}:{target[1]}"), ch))
            time.sleep(1 + 5 * i)  # other places in the cycle of the renewals
            at = time.monotonic()
            act()
            waits = [threading.Thread(target=r.wait, args=(wait,)) for _, r, _ in runs]
            for t in waits:
                t.start()
            for t in waits:
                t.join()
            for name, r, ch in runs:
                d = c if i == 0 else rest[i - 1]
                report(d, name, r, ch, at)
            back()
    rest = [Case("f3-outage") for _ in range(OUTAGES - 1)]
    P = lambda s, *names: lambda: [AGENTS[n].send_signal(s) for n in names]

    def dead(*names):
        def go():
            for n in names:
                try:
                    AGENTS[n].send_signal(signal.SIGCONT)
                    AGENTS[n].kill()
                    AGENTS[n].wait()
                except ProcessLookupError:
                    pass
        return go
    usual = [("the child ends", [], "term"), ("the child ignores SIGTERM", [], None), ("-monitor-retry=0", ["-monitor-retry=0"], "term"), ("-monitor-retry=10", ["-monitor-retry=10"], "term"), ("-n=2", ["-n=2"], "term"),
             ("-child-exit-code", ["-child-exit-code"], "term")]
    round_("agent killed", P(signal.SIGKILL, "s1"), dead("s1"), usual)
    round_("agent stopped by SIGTERM", P(signal.SIGTERM, "s1"), dead("s1"), usual)
    round_("agent frozen (SIGSTOP)", P(signal.SIGSTOP, "s1"), dead("s1"), usual)
    round_("client agent, its server killed", P(signal.SIGKILL, "s1"), dead("s1"), usual, target=(C1, 8500))
    for other in rest:
        if [re.sub(r"child-\d+|pid \d+|o\d\d", "", p) for p in other.parts] != [re.sub(r"child-\d+|pid \d+|o\d\d", "", p) for p in c.parts]:
            c.add("one of the rounds gave this", "\n".join(p for p, q in zip(other.parts, c.parts) if re.sub(r"child-\d+|pid \d+|o\d\d", "", p) != re.sub(r"child-\d+|pid \d+|o\d\d", "", q)))
    c.save()


def f3_two():
    """The agent of the holder stops to answer, the cluster goes on, and another one waits at a server: two holders at once."""
    c = Case("f3-two")
    for name, flags in (("a lock", []), ("a semaphore", ["-n=2"])):
        start_agents(True)
        clean()
        one, two = Child("term"), Child("term")
        third = Run("lock", *flags, "two", "sleep", "300") if flags else None  # the other place of the semaphore
        if third:
            until(lambda: third.has("GET", "consistent"))
        first = lock("-verbose", "-shell=false", *flags, "two", child=one, direct=f"{C1}:8500")
        at = time.monotonic()
        AGENTS["c1"].send_signal(signal.SIGSTOP)
        second = Run("lock", "-verbose", "-shell=false", *flags, "two", *two.words)
        two.started(120)
        c.time(f"{name}: the second child began, after the agent of the first stopped to answer", time.monotonic() - at)
        time.sleep(20)
        c.add(f"{name}: 20 s after the second child began", f"the first child is {'still running' if one.alive() else 'gone'}, signals to it: {one.signals() or 'none'}; the second child is {'running' if two.alive() else 'gone'}")
        at = time.monotonic()
        AGENTS["c1"].send_signal(signal.SIGCONT)
        report(c, f"{name}: the agent answers again, the first", first, one, at)
        os.kill(two.pid, signal.SIGTERM)
        c.run(f"{name}: the second", second.wait(), http=False)
        if third:
            os.killpg(third.p.pid, signal.SIGKILL)
    c.save()
    clean()


def f3_errors():
    """What the lock asks while the agent answers 500 for a time: through the proxy, which logs it."""
    start_agents()
    c = Case("f3-errors")

    def mode(m, seconds=None):
        def go(r, ch):
            r.proxy.mode = m
            if seconds:
                time.sleep(seconds)
                r.proxy.mode = "pass"
        return go
    H = lambda title, *a, **k: held(*a, title=title, c=c, http=True, **k)
    together(c, H("500 from now on", "m1", event=mode("500")), H("500 from now on, -monitor-retry=0", "-monitor-retry=0", "m2", event=mode("500")),
             H("500 from now on, -monitor-retry=5", "-monitor-retry=5", "m3", event=mode("500")), H("500 for 1.5 s", "m4", event=mode("500", 1.5), wait=8), H("500 for 1.5 s, -monitor-retry=0", "-monitor-retry=0", "m5", event=mode("500", 1.5), wait=8),
             H("500 from now on, -n=2", "-n=2", "m6", event=mode("500")), H("no answer from now on", "m7", event=mode("hang")), H("no answer for 5 s", "m8", event=mode("hang", 5), wait=12),
             H("refused from now on", "m9", event=lambda r, ch: r.proxy.stop()))
    c.save()
    clean()


GROUPS = {"f1": [f1_lock, f1_names, f1_semaphore, f1_existing, f1_dead], "f2": [f2_wait, f2_fail], "f3": [f3_lost, f3_signals, f3_child, f3_errors, f3_two, f3_outage]}

if __name__ == "__main__":
    for name in sys.argv[2:]:
        for f in GROUPS.get(name) or [globals()[name]]:
            print(f.__name__, flush=True)
            f()
            save_times()
