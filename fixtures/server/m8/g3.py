#!/usr/bin/env python3
"""G3 of M8: the DNS answers of a Consul 2.1.1 server that does not have the data yet (docs/protocol/dns.md 15.1). Black box.
  g3.py RUN [WRITES]      writes logs/g3-RUN.txt; 100 000 keys and 100 000 services, each written by a request of its own
Three servers get the data. A fourth one joins (join), is killed and started (restart); then all are killed and one is
started (alone), and the others after it (others). At the server in question five names are asked every 20 ms over UDP, and
an answer is waited for until 25 s after the last question.
Isolation as in raft.py, from which the helpers come.
"""
import datetime, http.client, json, re, select, socket, struct, subprocess, sys, threading, time
from multiprocessing import Process
from raft import HERE, P, podman, http as get, wait_leader

NET, PRE = "unsu_m8raft", "m8raft-"
NAMES = {"first.service.consul": 1, "last.service.consul": 1, "last-node.node.consul": 1, "missing.service.consul": 1, "missing.node.consul": 1}
CODES = {0: "NOERROR", 2: "SERVFAIL", 3: "NXDOMAIN", 5: "REFUSED"}


def load(total, part, parts):
    c = http.client.HTTPConnection(f"{P}{part % 3 + 1}", 8500, timeout=60)

    def put(path, body):
        c.request("PUT", path, body)
        r = c.getresponse()
        text = r.read()
        assert r.status == 200, text
    for i in range(part, total, parts):
        put(f"/v1/kv/load/{i:06}", b"x" * 200)
        put("/v1/catalog/register", json.dumps({"Node": f"n{i % 1000}", "Address": f"10.1.{i % 1000 // 250}.{i % 250}", "Service": {"ID": f"s{i}", "Service": f"svc-{i % 5000}", "Port": 80}}))


def register(node, service):
    c = http.client.HTTPConnection(f"{P}1", 8500, timeout=60)
    c.request("PUT", "/v1/catalog/register", json.dumps({"Node": node, "Address": "10.2.0.1", "Service": {"Service": service, "Port": 80}}))
    assert c.getresponse().status == 200


def ask(n, seconds, t0):
    """Prints for each name how long which answer came."""
    t0, end = float(t0), time.time() + float(seconds)
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setblocking(False)
    addr, sent, got, num = (f"{P}{n[1]}", 8600), {}, {k: [] for k in NAMES}, 0
    states = []

    def state():
        last = None
        while time.time() < end:
            code, text = get(n, "/v1/agent/self", timeout=5)
            r = json.loads(text)["Stats"]["raft"] if code == 200 else None
            now = (f"{r['state']}, term {r['term']}, applied {r['applied_index']} of {r['last_log_index']}, snapshot {r['last_snapshot_index']}", get(n, "/v1/status/leader", timeout=5)[1].strip()) if r else ("no answer", "")
            if now != last:
                last = now
                states.append((time.time() - t0, now))
            time.sleep(0.1)
    th = threading.Thread(target=state)
    th.start()
    nxt = time.time()
    while time.time() < end + 25 and (sent or time.time() < end):
        now = time.time()
        if now >= nxt and now < end:
            nxt += 0.02
            for name in NAMES:
                num = num % 65535 + 1
                q = b"".join(bytes([len(x)]) + x.encode() for x in name.split(".")) + b"\0"
                sent[num] = (now, name)
                try:
                    s.sendto(struct.pack(">HHHHHH", num, 0x100, 1, 0, 0, 0) + q + struct.pack(">HH", 1, 1), addr)
                except OSError as e:
                    got[name].append((now, now, type(e).__name__))
                    del sent[num]
        if select.select([s], [], [], max(0, min(nxt - time.time(), 0.02)))[0]:
            try:
                m = s.recv(4096)
            except OSError:  # an ICMP error: the query stays unanswered
                continue
            i, fl, _, an, ns, _ = struct.unpack(">HHHHHH", m[:12])
            if i in sent:
                at, name = sent.pop(i)
                got[name].append((at, time.time(), f"{CODES.get(fl & 15, fl & 15)}, {an} answers" + (", SOA" if ns else "") + ("" if fl & 0x400 else ", AA=0")))
    for at, name in sent.values():
        got[name].append((at, at, "no answer"))
    th.join()
    for name, rows in got.items():
        rows.sort(key=lambda r: r[1])
        print(f"{name}, by the time of the answer:")
        i = 0
        while i < len(rows):
            j = i
            while j < len(rows) and rows[j][2] == rows[i][2]:
                j += 1
            waits = [1000 * (b - a) for a, b, _ in rows[i:j]]
            print(f"  {rows[i][1] - t0:8.3f} to {rows[j - 1][1] - t0:8.3f}: {rows[i][2]} ({j - i} times" + (f", after {min(waits):.0f} to {max(waits):.0f} ms)" if max(waits) else ")"))
            i = j
    print("the server of itself, and whom it names as leader (10 a second, at most 25 changes):")
    keep = states if len(states) <= 25 else states[:15] + states[-10:]
    for at, (a, b) in keep:
        print(f"  {at:8.3f} {a}; leader {b or 'none'}")


def net(*a, **kw):
    return subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", __file__, "net", *map(str, a)], stdout=subprocess.PIPE, text=True, **kw)


def main(run, total=100000):
    out = []
    servers = ["s1", "s2", "s3", "s4"]
    image = re.search(r"image: (docker.io/hashicorp/consul:\S+)", open(HERE + "/../../../devenv/compose.yaml").read())[1]
    try:
        podman("network", "create", "--internal", "--subnet", "10.92.83.0/24", NET)

        def new(n):
            podman("run", "-d", "--name", PRE + n, "--hostname", n, "--network", NET, "--ip", f"{P}{n[1]}", "--memory", "2g", image, "agent", "-server",
                   *(["-bootstrap-expect=3"] if n != "s4" else []), f"-node={n}", f"-node-id=00000000-0000-4000-8000-0000000000f{n[1]}", "-data-dir=/consul/data", f"-bind={P}{n[1]}",
                   "-client=0.0.0.0", *[f"-retry-join={P}{i}" for i in (1, 2, 3)])
        for n in servers[:3]:
            new(n)
        at = time.time()
        p = net("load", total)
        assert p.wait() == 0
        out.append(f"# g3, run {run}: {total} keys and {total} services written in {time.time() - at:.0f} s; seconds after the start of the server that is asked")

        def phase(title, n, seconds, start):
            t0 = time.time()
            p = net("ask", n, seconds, t0)
            time.sleep(0.3)
            t = time.time() - t0
            start()
            text = p.communicate()[0]
            out.append(f"## {title}: {n}, started at {t:.1f}\n{text.rstrip()}")
            logs = subprocess.run(["podman", "logs", PRE + n], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout.splitlines()
            for l in logs:
                m = re.match(r"(\d{4}-\S+?)Z? +(\[.*)", l)
                if m and re.search(r"snapshot|Started DNS|entering (follower|candidate|leader)|[Rr]estored", m[2]):
                    x = datetime.datetime.fromisoformat(m[1] + "+00:00").timestamp() - t0
                    if 0 < x < seconds and not (out[-1].endswith(m[2][:150])):
                        out.append(f"  log {x:8.3f} {m[2][:200]}")
        phase("join", "s4", 40, lambda: new("s4"))
        podman("kill", PRE + "s4")
        phase("restart", "s4", 30, lambda: podman("start", PRE + "s4"))
        for n in servers:
            podman("kill", PRE + n)
        phase("alone", "s1", 40, lambda: podman("start", PRE + "s1"))
        phase("others", "s1", 30, lambda: podman("start", PRE + "s2", PRE + "s3"))
        with open(f"{HERE}/logs/g3-{run}.txt", "w") as f:
            f.write("\n".join(out) + "\n")
    finally:
        subprocess.run(["podman", "rm", "-f", "-v", "-t", "0", *[PRE + n for n in servers]], capture_output=True)
        subprocess.run(["podman", "network", "rm", NET], capture_output=True)


if __name__ == "__main__":
    if sys.argv[1:3] == ["net", "load"]:
        wait_leader()
        register("first-node", "first")
        ps = [Process(target=load, args=(int(sys.argv[3]), i, 48)) for i in range(48)]
        for p in ps:
            p.start()
        for p in ps:
            p.join()
        register("last-node", "last")
        sys.exit(any(p.exitcode for p in ps))
    elif sys.argv[1] == "net":
        ask(*sys.argv[3:])
    else:
        main(sys.argv[1], *map(int, sys.argv[2:]))
