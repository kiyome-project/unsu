"""What the cases of M11 share, on m9/lab.py: the target of the checks, a watcher of /v1/agent/checks, and a report for each check."""
import json, os, queue, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE + "/../m9")
from lab import Lab, podman  # noqa: E402,F401

PORTS = {8001: "HTTP", 8002: "HTTPS"}


def answer(code, body="", *head, length=None):
    return f"HTTP/1.1 {code}\r\n" + "".join(h + "\r\n" for h in head) + f"Content-Length: {len(body.encode()) if length is None else length}\r\n\r\n" + body.encode().decode("latin-1")


def short(text, n=500):
    return repr(text) if len(text) <= n else f"{len(text.encode())} bytes: {text[:n // 2]!r} ... {text[-n // 2:]!r}"


class Bench:
    def __init__(self, lab, plan=None):
        self.lab, self.host, self.seen, self.watched, self.answers, self.cut = lab, lab.p + "1", {}, {}, {}, threading.Lock()
        self.requests, self.stop = [], False
        d = self.dir = tempfile.TemporaryDirectory()
        run = lambda *a: subprocess.run(["openssl", *a], check=True, capture_output=True)
        run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", d.name + "/ca.key", "-out", d.name + "/ca.pem", "-days", "2", "-subj", "/CN=unsu-test-ca")
        run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", d.name + "/key", "-out", d.name + "/cert", "-days", "2", "-subj", "/CN=target.test",
            "-addext", f"subjectAltName=DNS:target.test,IP:{self.host}", "-addext", "basicConstraints=critical,CA:FALSE", "-CA", d.name + "/ca.pem", "-CAkey", d.name + "/ca.key")
        self.target = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/target.py", self.host, d.name + "/key", d.name + "/cert", d.name + "/ca.pem"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        lab.helpers.append(self.target)
        self.target.stdin.write(json.dumps({"http": {}, "grpc": {}, "udp": {}} | (plan or {})) + "\n")
        self.target.stdin.flush()
        ready = threading.Event()

        def listen():
            for m in map(json.loads, self.target.stdout):
                if m["what"] == "ready":
                    ready.set()
                self.requests.append(m)
        threading.Thread(target=listen, daemon=True).start()
        assert ready.wait(20)
        threading.Thread(target=self.load, daemon=True).start()

    def load(self):
        """The machine's load, and by how much a sleep of 100 ms was late at worst."""
        while not self.lab.stop:
            late = 0
            for _ in range(100):
                t = time.monotonic()
                time.sleep(0.1)
                late = max(late, time.monotonic() - t - 0.1)
            self.lab.say(f"load {open('/proc/loadavg').read().split()[0]}, a sleep of 100 ms late by up to {late * 1000:.0f} ms")

    def drop(self, n, port=8099):
        """The agent's packets to that port vanish."""
        pid = podman("inspect", "--format", "{{.State.Pid}}", self.lab.pre + n).strip()
        subprocess.run(["podman", "unshare", "nsenter", "-t", pid, "-n", "nft", "-f", "-"], input=f"table ip m11 {{ chain o {{ type filter hook output priority 0;\n tcp dport {port} drop\n }}\n}}\n", text=True, check=True)

    def sh(self, n, text):
        """The output of a shell command in the agent's container."""
        out = podman("exec", self.lab.pre + n, "sh", "-c", text, check=False).rstrip()
        self.lab.say(f"   in {n}: {text}" + "".join("\n           | " + l for l in out.splitlines()))
        return out

    def up(self, n):
        """Until the agent n answers; whether it has a server is no matter for its checks."""
        while self.lab.get(n, "/v1/agent/checks", timeout=5).code != 200:
            time.sleep(0.1)

    def watch(self, *agents, every=0.05):
        """Keeps every status and Output of each check of the agents, with the time."""
        def loop(n):
            while not self.lab.stop:
                a = self.lab.get(n, "/v1/agent/checks", timeout=5)
                if a.code == 200:
                    now = a.json()
                    for k in self.seen.setdefault(n, {}):
                        if k not in now:
                            now[k] = {"Status": "gone", "Output": ""}
                    for k, c in now.items():
                        h = self.seen[n].setdefault(k, [])
                        if not h or h[-1][1:3] != (c["Status"], c["Output"]):
                            h.append((a.at + a.took, c["Status"], c["Output"], c.get("Type"), c.get("Interval"), c.get("Timeout")))
                else:
                    for h in self.seen.get(n, {}).values():
                        if h[-1][1] not in ("no answer", "gone"):
                            h.append((a.at + a.took, "no answer", ""))
                time.sleep(every)
        for n in agents:
            threading.Thread(target=loop, args=(n,), daemon=True).start()

    def away(self, n):
        """To be called between the end of an agent and its start: `watch` itself does not see it if one question waits from before to after, and notes only
        what is new, so that a check that is as before would have no row after the start."""
        for h in self.seen.get(n, {}).values():
            if h[-1][1] not in ("no answer", "gone"):
                h.append((time.time(), "no answer", ""))

    def reg(self, n, name, definition, service=None, q=""):
        """Registers a check, on a service of the same name if service; a definition may hold {T} for the target's address."""
        d = json.loads(json.dumps(definition).replace("{T}", self.host))
        if service is None:
            a = self.lab.get(n, "/v1/agent/check/register" + q, method="PUT", body={"ID": name, "Name": name} | d)
        else:
            a = self.lab.get(n, "/v1/agent/service/register" + q, method="PUT", body={"Name": name, "Check": {"CheckID": name} | d} | service)
        self.answers[name] = (a.at + a.took, a, d)
        return a

    def of(self, name, since=0, until=1e12):
        """The requests with that name in the path, the service or the plan for UDP."""
        return [m for m in self.requests if m.get("name") == name and since <= m["at"] <= until]

    def report(self, n, name, conns=(), requests=True):
        """conns: ports whose connections belong to this check alone."""
        t0, a, d = self.answers[name]
        self.lab.say(f"## {name} {json.dumps(d)[:900]} -> {a}")
        rows = [(t, f"{s}, {short(o)}" + (f" ({', '.join(filter(None, more))})" if i == 0 else "")) for i, (t, s, o, *more) in enumerate(self.seen.get(n, {}).get(name, []))]
        if requests:
            for m in [m for m in self.requests if m.get("name") == name or m.get("port") in conns][:3]:
                rows.append((m["at"], "      target: " + json.dumps({k: v for k, v in m.items() if k not in ("at", "name") and v is not None})[:700]))
        for t, text in sorted(rows, key=lambda x: x[0]):
            self.lab.say(f"   {t - t0:+8.3f} {text}")
