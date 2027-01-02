"""F1, watches of an agent: what each type hands to a script and to an HTTP handler, when it runs again, a slow, a failing and a hanging handler,
a reload, no server, and definitions that are refused. Usage: f1watch.py RUN. The scripts note time, environment and stdin in /tmp/w of c1."""
import json, os, re, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE + "/../m13", HERE + "/../m11"]
from ops import DC2, TIMEOUT, Lab, ask, cli  # noqa: E402
from bench import Bench, answer  # noqa: E402

RUN = sys.argv[1]
NOTE = 'mkdir -p /tmp/w; f=/tmp/w/$0.$(cut -d" " -f1 /proc/uptime).$$; { env | sort; echo ---; cat; } >$f.new; mv $f.new $f'


def script(called, typ, then="", **k):
    return {"type": typ, "handler_type": "script", "args": ["sh", "-c", NOTE + then, called]} | k


def http(lab, called, typ, conf=(), **k):
    return {"type": typ, "handler_type": "http", "http_handler_config": {"path": f"http://{lab.p}1:8001/{called}"} | dict(conf)} | k


def name_of(who):
    return who.split(" ")[1]


class Runs:
    """What the handlers of c1 have noted since the last look."""

    def __init__(self, lab, bench):
        self.lab, self.bench, self.done, self.http, self.full = lab, bench, set(), 0, set()

    def show(self, cut=230):
        out = podman_sh(self.lab, 'cd /tmp/w 2>/dev/null && for f in $(ls | grep -v new$); do echo "@@@ $f"; cat $f; echo; done')
        off = time.time() - float(open("/proc/uptime").read().split()[0])
        rows = []
        for part in out.split("@@@ ")[1:]:
            f, text = part.split("\n", 1)
            if f in self.done:
                continue
            self.done.add(f)
            name, up = re.match(r"(.+?)\.(\d+\.\d\d)\.\d+$", f).groups()
            env, body = text.split("---\n", 1)
            rows.append((float(up) + off, f"script {name}", dict(l.split("=", 1) for l in env.splitlines() if "=" in l), body.removesuffix("\n")))
        new, self.http = self.bench.requests[self.http:], len(self.bench.requests)
        rows += [(m["at"], f"http {m['name']}", m["head"], m["body"]) for m in new if m["what"] == "request"]
        for at, who, env, body in sorted(rows, key=lambda r: r[0]):
            ix = env.get("CONSUL_INDEX") if isinstance(env, dict) else next((h for h in env if "index" in h.lower()), None)
            self.lab.say(f"   {who} runs, index {ix}: {body[:cut]!r}" + (f"… ({len(body)} bytes)" if len(body) > cut else ""), at)
            kind = (type(env), name_of(who), len(body) > 5)
            if kind not in self.full and name_of(who) in ("key", "keyprefix", "services", "nodes", "service", "checks", "event", "put", "e302b"):
                self.full.add(kind)
                self.lab.say(f"      its {'environment' if isinstance(env, dict) else 'request'}: {json.dumps(env)}\n      whole body: {body!r}", at)
        if not rows:
            self.lab.say("   no handler runs")


def podman_sh(lab, text, n="c1"):
    return subprocess.run(["podman", "exec", lab.pre + n, "sh", "-c", text], capture_output=True, text=True).stdout


with Lab("f1watch", 242, RUN) as lab:
    base = [("key", {"key": "k/a"}), ("keyprefix", {"prefix": "k/"}), ("services", {}), ("nodes", {}), ("service", {"service": "web"}), ("checks", {}), ("event", {"name": "ev"})]
    watches = [script(f"{t}", t, **k) for t, k in base] + [http(lab, f"{t}", t, **k) for t, k in base] + [
        script("service-tag", "service", service="web", tag="v1"), script("service-tags", "service", service="web", tag=["v1", "blue"]), script("service-passing", "service", service="web", passingonly=True),
        script("checks-state", "checks", state="critical"), script("checks-service", "checks", service="web"), script("event-all", "event"), script("key-dc2", "key", key="k/a", datacenter="dc2")]
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    for n in DC2:
        lab.agent(n, 21, "-bootstrap-expect=1", "-datacenter=dc2", f"-retry-join-wan={lab.p}11", server=True)
    for n in ("s1", *DC2):
        lab.ready(n)
    ok, plan = [answer("200 OK")], {}
    plan |= {t: [ok] for t, _ in base}
    plan |= {"slow": [[4, ok[0]]], "hang": [[30, ok[0]]], "hang-default": [[30, ok[0]]], "e500": [[answer("500 Internal Server Error", "no\n")]], "e404": [[answer("404 Not Found", "gone\n")]], "e302": [[answer("302 Found", "", "Location: /e302b")]], "put": [ok], "big": [[answer("200 OK", "x" * 9000)]]}
    bench = Bench(lab, {"http": plan})
    lab.agent("c1", 31, join=[11], files={"w.json": json.dumps({"watches": watches})})
    lab.ready("c1")
    runs = Runs(lab, bench)

    def step(text, *puts, wait=2.5, cut=230):
        lab.say(f"=== {text}")
        for method, path, body in puts:
            a = lab.get("c1", path, method=method, body=body)
            assert a.code == 200, a
        time.sleep(wait)
        runs.show(cut)
    step("at the start: no key, no service, no event", wait=4)
    kv = lambda k, v: ("PUT", "/v1/kv/" + k, v)
    reg = lambda **k: ("PUT", "/v1/agent/service/register", {"Name": "web", "Port": 80, "Tags": ["v1"], "Check": {"CheckID": "web", "TTL": "1h", "Status": "critical"}} | k)
    step("k/a = 1", kv("k/a", "1"))
    step("k/a = 1 again: the same value", kv("k/a", "1"))
    step("k/a = 1 with flags 5", kv("k/a?flags=5", "1"))
    step("k/b, which only the prefix has", kv("k/b", "2"))
    step("other/x, which nobody watches", kv("other/x", "2"))
    if DC2:
        step("k/a in dc2", kv("k/a?dc=dc2", "far"))
    step("k/a is deleted", ("DELETE", "/v1/kv/k/a", None))
    step("k/ is deleted", ("DELETE", "/v1/kv/k/?recurse", None))
    step("the service web comes, critical", reg())
    step("its check passes", ("PUT", "/v1/agent/check/pass/web?note=fine", None))
    step("the same check passes with another output", ("PUT", "/v1/agent/check/pass/web?note=other", None))
    step("a tag more", reg(Tags=["v1", "blue"], Check=None), wait=3)
    step("another service", ("PUT", "/v1/agent/service/register", {"Name": "db"}))
    step("web goes", ("PUT", "/v1/agent/service/deregister/web", None))
    step("event ev", ("PUT", "/v1/event/fire/ev", "one"))
    step("event other", ("PUT", "/v1/event/fire/other", "two"))
    step("events ev, three at once", *[("PUT", "/v1/event/fire/ev", str(i)) for i in range(3)])
    step("an event ev for no node here", ("PUT", "/v1/event/fire/ev?node=zz", "no"))

    lab.say("=== a reload with the same file, then one with a changed key watch and without the others")
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    time.sleep(3)
    runs.show(60)

    X = "echo to-stdout; echo to-stderr >&2"
    more = [script("slow", "key", "; sleep 4", key="z"), script("fails", "key", f"; {X}; exit 3", key="z"), script("big", "key", "; head -c 9000 /dev/zero | tr '\\0' x", key="z"), {"type": "key", "key": "z", "args": ["nosuchprogram"]}, {"type": "key", "key": "z", "handler": f"{X}; echo $0 | sed s/^/shell:/"},
            {"type": "key", "key": "z", "args": ["sh", "-c", "echo hangs; sleep 1000"]}, script("cwd", "key", "; pwd; id", key="z")]
    more += [http(lab, n, "key", key="z", **k) for n, k in (("slow", {}), ("e500", {}), ("e404", {}), ("e302", {}), ("big", {}))]
    more += [http(lab, "hang", "key", {"timeout": "2s"}, key="z"), http(lab, "hang-default", "key", key="z"), http(lab, "put", "key", {"method": "PUT", "header": {"X-One": ["a", "b"], "Content-Type": ["text/x"]}}, key="z"),
             http(lab, "tls", "key", {"path": f"https://{lab.p}1:8002/put"}, key="z"), http(lab, "tls-skip", "key", {"path": f"https://{lab.p}1:8002/put", "tls_skip_verify": True}, key="z"), http(lab, "closed", "key", {"path": f"http://{lab.p}1:8009/x"}, key="z")]
    lab.say("=== slow, failing and hanging handlers on the key z; z changes each second, five times")
    lab.put("c1", "w.json", json.dumps({"watches": more}))
    t = time.time()
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    time.sleep(2)
    for i in range(5):
        lab.do("c1", "/v1/kv/z", f"v{i}")
        time.sleep(1)
    time.sleep(28)
    runs.show(60)
    lab.logs("c1", r"watch|Watch", since=t, until=t + 12)
    lab.say(f"   processes of hanging handlers: {podman_sh(lab, 'ps | grep -c [s]leep.1000').strip()}")

    lab.say("=== the watches go with a reload: the hanging handlers")
    lab.put("c1", "w.json", json.dumps({"watches": [script("key", "key", key="z"), script("services", "services"), script("event", "event")]}))
    ask(lab, "c1", "PUT", "/v1/agent/reload")
    time.sleep(3)
    lab.say(f"   processes of hanging handlers: {podman_sh(lab, 'ps | grep -c [s]leep.1000').strip()}")
    runs.show(60)
    lab.say("=== no server for 100 s, then again")
    t = time.time()
    lab.signal("s1", "KILL")
    time.sleep(100)
    lab.start("s1")
    lab.ready("s1")
    lab.say("   s1 is ready")
    lab.do("s1", "/v1/kv/z", "after")
    time.sleep(100)
    runs.show(60)
    lab.logs("c1", r"[wW]atch errored", since=t)

    lab.say("=== c1 is asked over which way: the requests of its watches in its own log")
    lab.logs("c1", r"Request finished: method=GET url=/v1/(kv/z|catalog/services|event/list)", since=t + 30)

    lab.say("=== definitions one by one: `consul validate` and a reload of c2")
    lab.agent("c2", 32, f"-client={lab.p}32", join=[11], files={"w.json": json.dumps({"watches": [script("key", "key", key="z")]})})
    lab.ready("c2")
    time.sleep(9)
    lab.say("   c2 listens on its address alone; its watch has run: " + repr(podman_sh(lab, "tail -n 1 /tmp/w/key*", "c2")))
    lab.logs("c2", r"[wW]atch")
    A = {"args": ["true"]}
    H = {"handler_type": "http"}
    bad = [{}, {"type": "key"}, A, {"type": "key"} | A, {"type": "bogus"} | A, {"type": "key", "key": "z"}, {"type": "key", "key": "z", "args": []}, {"type": "key", "key": "z", "args": "true"}, {"type": "key", "key": 5} | A, {"type": "keyprefix"} | A, {"type": "service"} | A,
           {"type": "checks", "service": "a", "state": "critical"} | A, {"type": "checks", "state": "odd"} | A, {"type": "nodes", "key": "z"} | A, {"type": "nodes", "bogus": 1} | A, {"type": "nodes", "handler": "true", "args": ["true"]}, {"type": "nodes", "handler_type": "odd"} | A,
           {"type": "nodes"} | H, {"type": "nodes", "http_handler_config": {}} | H, {"type": "nodes", "http_handler_config": {"path": ""}} | H, {"type": "nodes", "http_handler_config": {"path": "x"}} | H, {"type": "nodes", "http_handler_config": {"path": "http://x", "timeout": "x"}} | H,
           {"type": "nodes", "http_handler_config": {"path": "http://x", "method": "ODD", "bogus": 1}} | H, {"type": "nodes", "http_handler_config": {"path": "http://x", "header": {"a": "b"}}} | H, {"type": "nodes", "token": "x", "stale": True} | A, {"type": "nodes", "filter": "Node == x"} | A, {"type": "nodes", "filter": "=="} | A,
           {"type": "service", "service": "a", "passingonly": "yes"} | A, {"type": "service", "service": ["a"]} | A, {"type": "connect_roots"} | A, {"type": "connect_leaf", "service": "a"} | A, {"type": "agent_service", "service_id": "a"} | A, {"type": "event", "name": "x"} | A, {"type": "Key", "key": "z"} | A]
    for d in bad:
        lab.put("c2", "w.json", json.dumps({"data_dir": "/consul/data", "watches": [d]}))
        v = cli(lab, "c2", "validate", "/consul/config/w.json", note=False)
        a = lab.get("c2", "/v1/agent/reload", method="PUT")
        lab.say(f"   {json.dumps(d)}: validate {v.returncode} {(v.stderr or v.stdout).strip()[:200]!r}; reload {a.code} {a.text.strip()!r}")
    lab.say("=== the same watch at the start of an agent: a type that is not known; without a port for HTTP")
    lab.agent("c3", 33, join=[11], files={"w.json": json.dumps({"watches": [{"type": "bogus"} | A]})})
    time.sleep(4)
    lab.say(f"   c3: {[l for l in lab.output('c3') if 'gates' not in l and ('ERROR' in l or 'atch' in l)][-4:]}")
    lab.agent("c4", 34, "-hcl=ports { http = -1 }", join=[11], files={"w.json": json.dumps({"watches": [script("key", "key", key="z")]})})
    time.sleep(8)
    lab.say(f"   c4: {[l for l in lab.output('c4') if 'gates' not in l and ('ERROR' in l or 'atch' in l)][-4:]}, its handler: {podman_sh(lab, 'tail -n 1 /tmp/w/key*', 'c4')!r}")

    lab.say("=== consul watch with a program that takes 3 s, z changes each second")
    r = subprocess.Popen(["podman", "exec", lab.pre + "c1", *TIMEOUT.split(), "-s", "INT", "12", "consul", "watch", "-type=key", "-key=z", "sh", "-c", "echo $CONSUL_INDEX; cat; echo; env | grep CONSUL; sleep 3"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(1)
    for i in range(4):
        lab.do("s1", "/v1/kv/z", f"cli{i}")
        time.sleep(1)
    out = r.communicate()[0]
    lab.say(f"   exit code {r.returncode}\n" + "\n".join("           | " + l for l in out.splitlines()))
