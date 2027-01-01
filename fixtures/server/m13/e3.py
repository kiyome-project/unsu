"""E3: the four keyring queries of Serf on the wire and the answers of /v1/operator/keyring, with every node there and with one away.
Usage: e3.py RUN. `e3.py tap IFACE` runs in podman's network namespace: the datagrams to ports 8301 and 8302 as JSON lines."""
import base64, json, os, socket, struct, subprocess, sys, threading, time

if sys.argv[1] == "tap":
    s = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)
    s.bind((sys.argv[2], 0))
    s.setsockopt(263, 1, struct.pack("IHH8s", socket.if_nametoindex(sys.argv[2]), 1, 0, b""))  # SOL_PACKET, PACKET_ADD_MEMBERSHIP, promiscuous
    threading.Thread(target=lambda: (sys.stdin.read(), os._exit(0)), daemon=True).start()
    print("{}", flush=True)
    while True:
        p = s.recv(1 << 17)
        if p[12:14] != b"\x08\x00" or p[23] != 17:
            continue
        ip = p[14:14 + struct.unpack(">H", p[16:18])[0]]
        udp = ip[(ip[0] & 15) * 4:]
        sport, dport = struct.unpack(">HH", udp[:4])
        if dport in (8301, 8302):
            print(json.dumps({"at": time.time(), "from": socket.inet_ntoa(ip[12:16]), "to": socket.inet_ntoa(ip[16:20]), "port": dport, "data": udp[8:].hex()}), flush=True)

from ops import HERE, KEY, UNSU, Lab, ask, cli, load  # noqa: E402
sys.path.insert(0, HERE + "/../../wire/gossip/consul-2.1.1-wire")
import gossiplib as g  # noqa: E402

RUN = sys.argv[1]
K16, K24 = (base64.b64encode(k).decode() for k in (b"unsu-test-key-16", b"unsu-test-key-24-bytes-x"))
NAMES = {k: f"K{i}" for i, k in enumerate(KEY)} | {K16: "K16", K24: "K24"}
RING = [base64.b64decode(k) for k in (*KEY[1:4], K16, K24)]


def named(text):
    for k, n in NAMES.items():
        text = text.replace(k, f"<{n}>")
    return text


class Wire:
    def __init__(self, lab):
        self.lab, self.seen, self.first = lab, [], {}
        self.p = subprocess.Popen(["podman", "unshare", "--rootless-netns", "python3", "-B", HERE + "/e3.py", "tap", lab.iface], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        lab.helpers.append(self.p)
        self.p.stdout.readline()
        threading.Thread(target=lambda: [self.seen.append(json.loads(l)) for l in self.p.stdout], daemon=True).start()

    def note(self, since):
        """The queries, answers and relays of Serf since a time: each different one once, with its bytes at its first showing."""
        lab, who, out, ids = self.lab, {a: n for n, a in self.lab.agents.items()}, {}, {}
        for m in [m for m in list(self.seen) if m["at"] >= since]:
            layers, msgs = g.decode_packet(bytes.fromhex(m["data"]), RING)
            for kind, body in msgs:
                if kind != "user" or body[0] not in (4, 5, 9):
                    continue
                relay = ""
                if body[0] == 9:
                    head, i = g.dec(body, 1)
                    relay, body = f"a relay for {head['DestName'].decode()} ({g.show(head['DestAddr'])}) around ", body[i:]
                v = g.dec(body, 1)[0]
                pool = "LAN" if m["port"] == 8301 else "WAN"
                if body[0] == 4:
                    if not v["Name"].startswith(b"_serf_"):
                        continue
                    ids[v["ID"]] = v["Name"]
                    key = (v["ID"], "query")
                    text = f"{pool} query {v['Name'].decode()}: LTime {v['LTime']}, Flags {v['Flags']}, RelayFactor {v['RelayFactor']}, Timeout {v['Timeout'] / 1e9:g} s, Filters {v['Filters']}, SourceNode {v['SourceNode'].decode()}, Payload [{v['Payload'][0]}] {g.dec(v['Payload'], 1)[0]}"
                    raw = v["Name"].decode()
                else:
                    key = (v["ID"], v["From"], relay, m["from"])
                    pay = v["Payload"]
                    text = f"{pool} {relay}answer of {v['From'].decode()}: Flags {v['Flags']}, Payload " + (f"[{pay[0]}] {g.dec(pay, 1)[0]}" if pay else "none")
                    raw = "answer to " + ids.get(v["ID"], b"?").decode() + (" with an error" if pay and not g.dec(pay, 1)[0]["Result"] else "")
                if key in out:
                    out[key][3] += 1
                    continue
                first = "" if raw in self.first else "\n           | bytes: " + body.hex()
                self.first[raw] = True
                out[key] = [m["at"], f"   {who.get(m['from'], m['from'])} -> {who.get(m['to'], m['to'])}: ", text + f" ({len(body)} bytes; {'+'.join(layers)})" + first, 1]
        for at, way, text, n in out.values():
            lab.say(named(way + text.replace("b'", "'")) + (f" (x{n}, others to other nodes)" if n > 1 else ""), at)


with Lab("e3", 222, RUN) as lab:
    load(lab)
    enc = f"-encrypt={KEY[1]}"
    agents = ["s1", "s2", "s3", "c1", "t1"]
    if UNSU:  # which gives the keys to no other machine by itself (M13-Q5), and has no other datacenter yet
        agents.remove("t1")
        enc = f'-hcl=encrypt = "{KEY[1]}" http_config {{ allow_write_http_from = ["{lab.p}0/24", "127.0.0.1/32"] }}'
    for i in (1, 2, 3):
        lab.agent(f"s{i}", 10 + i, "-bootstrap-expect=3", "-hcl=autopilot { cleanup_dead_servers = false }", enc, server=True, join=[11, 12, 13])
    lab.agent("c1", 31, enc, join=[11])
    if "t1" in agents:
        lab.agent("t1", 21, "-bootstrap-expect=1", "-datacenter=dc2", f"-retry-join-wan={lab.p}11", enc, server=True)
    for n in agents:
        lab.ready(n)
    for _ in range(300):
        if sum(m["Status"] == 1 for m in lab.get("s1", "/v1/agent/members?wan=1").json()) == (4 if "t1" in agents else 1) and ("t1" not in agents or lab.get("s1", "/v1/catalog/nodes?dc=dc2").code == 200):
            break
        time.sleep(0.2)
    leader = lab.get("s1", "/v1/status/leader").json()
    lab.say(f"the leader is {next(n for n, a in lab.agents.items() if leader.startswith(a + ':'))}; the keys are <K1> to <K3>, <K16> of 16 and <K24> of 24 bytes")
    wire = Wire(lab)

    def do(n, method, q="", body=None, wire_too=False, rpc=False):
        t = time.time()
        a = lab.get(n, "/v1/operator/keyring" + q, method=method, body=body)
        head = {k: v for k, v in a.head.items() if k not in ("Date", "Content-Length", "Vary", "Connection", "X-Consul-Default-Acl-Policy")}
        lab.say(named(f"{n}: {method} /v1/operator/keyring{q}" + (f" {body if isinstance(body, str) else json.dumps(body)}" if body is not None else "") + f" -> {a.code} {json.dumps(head)}; {a.took:.2f} s; {a.text.strip()!r}"), t)
        if wire_too:
            time.sleep(0.5)
            wire.note(t)
        if rpc:
            for m in list(lab.events):
                if m["kind"] in ("call", "reply") and m["at"] >= t and "Keyring" in m["method"]:
                    lab.say(named(f"   RPC {m['kind']} {m['from']} -> {m['to']} {m['method']} {json.dumps(m['body'] if m['kind'] == 'call' else m['reply'], default=repr)}" + (f": {m['error']}" if m.get("error") else "")), m["at"])
        return a

    def rings():
        for n in agents[:1] + agents[3:]:
            lab.say(named(f"   files of {n}: " + "; ".join(cli(lab, n, "sh", "-c", f"stat -c '%a %n' /consul/data/serf/{f}.keyring && cat /consul/data/serf/{f}.keyring", sh=True, note=False).stdout.replace("\n", " ") for f in ("local", "remote"))))

    lab.say("=== list")
    do("s1", "GET", wire_too=True, rpc=True)
    do("s2", "GET")
    do("c1", "GET", rpc=True)
    if "t1" in agents:
        do("t1", "GET", "?local-only=true", wire_too=True, rpc=True)
    for q in ("?local-only", "?local-only=false", "?local-only=x", "?relay-factor=6", "?relay-factor=x", "?relay-factor=-1", "?dc=dc2", "?dc=nope", "?stale", "?list-primary"):
        do("s1", "GET", q)
    do("s1", "GET", "?relay-factor=2&local-only=true", wire_too=True)
    lab.say("=== install")
    do("s1", "POST", body={"Key": KEY[2]}, wire_too=True, rpc=True)
    do("s1", "POST", body={"Key": KEY[2]})
    for body in (None, "", "{", {}, {"Key": ""}, {"Key": "x"}, {"Key": "c2hvcnQ="}, {"key": KEY[2]}, {"Bogus": 1, "Key": KEY[2]}, {"Key": 5}, [KEY[2]]):
        do("s1", "POST", body=body, wire_too=body == {"Key": "c2hvcnQ="})
    do("s1", "POST", "?relay-factor=6", body={"Key": KEY[2]})
    do("s1", "POST", "?local-only=true", body={"Key": KEY[2]})
    do("s1", "POST", body={"Key": K16})
    do("s1", "POST", body={"Key": K24})
    do("s1", "GET")
    rings()
    lab.say("=== use")
    do("s1", "PUT", body={"Key": KEY[2]}, wire_too=True)
    do("s1", "PUT", body={"Key": KEY[3]}, wire_too=True)
    do("s1", "GET", wire_too=True)
    rings()
    lab.say("=== remove")
    do("s1", "DELETE", body={"Key": KEY[1]}, wire_too=True)
    do("s1", "DELETE", body={"Key": KEY[1]}, wire_too=True)
    do("s1", "DELETE", body={"Key": KEY[2]}, wire_too=True)
    do("s1", "DELETE", f"?key={KEY[2]}")
    for k in (K16, K24):
        do("s1", "DELETE", body={"Key": k})
    do("s1", "PATCH")
    do("s1", "GET")
    rings()

    lab.say("=== c1 does not answer but is not yet failed: list, install <K3>, use <K3>")
    lab.signal("c1", "STOP")
    do("s1", "GET", "?local-only=true", wire_too=True)
    do("s1", "POST", body={"Key": KEY[3]}, wire_too=True)
    status = lambda at, n: next((m["Status"] for m in lab.get(at, "/v1/agent/members").json() if m["Name"] == n), None)
    lab.say(f"   c1 is now {status('s1', 'c1')} (1 alive, 4 failed)")
    while status("s1", "c1") != 4:
        time.sleep(0.2)
    lab.say("=== c1 is failed")
    do("s1", "GET", "?local-only=true", wire_too=True)
    do("s1", "POST", body={"Key": KEY[3]})
    do("s1", "PUT", body={"Key": KEY[3]})
    lab.say("=== c1 goes on: what came while it was stopped still waited in its socket")
    lab.signal("c1", "CONT")
    while status("s1", "c1") != 1:
        time.sleep(0.2)
    time.sleep(1)
    do("s1", "GET", "?local-only=true")
    cli(lab, "s1", "keyring", "-list", "-local-only")
    cli(lab, "s1", "keyring", "-list-primary", "-local-only")
    do("s1", "PUT", body={"Key": KEY[3]}, wire_too=True)
    do("s1", "POST", body={"Key": KEY[3]})
    do("s1", "PUT", body={"Key": KEY[3]})
    do("s1", "GET", "?local-only=true")
    lab.say("=== s3 is killed: list at once, and when it is failed; then <K2> is removed while it is away, and it comes back")
    t = time.time()
    lab.signal("s3", "KILL")
    do("s1", "GET")
    while status("s1", "s3") != 4 or next((m["Status"] for m in lab.get("s1", "/v1/agent/members?wan=1").json() if m["Name"] == "s3.dc1"), 4) != 4:
        time.sleep(0.3)
    lab.say("   s3 is failed in both pools")
    do("s1", "GET")
    do("s1", "POST", body={"Key": KEY[1]})
    do("s1", "PUT", body={"Key": KEY[1]})
    do("s1", "DELETE", body={"Key": KEY[2]})
    do("s1", "DELETE", body={"Key": KEY[3]})
    t = time.time()
    lab.start("s3")
    time.sleep(15)
    lab.say(f"   s3 is {status('s1', 's3')} for s1")
    do("s1", "GET")
    lab.logs("s3", "keyring|decrypt|No installed|encrypt", t, t + 4)
    lab.logs("s1", "decrypt|No installed|encrypt", t, t + 4)
    if "t1" in agents:
        lab.say("=== the datacenter dc2 is away (its server is stopped)")
        lab.signal("t1", "STOP")
        do("s1", "GET")
        lab.signal("t1", "CONT")
