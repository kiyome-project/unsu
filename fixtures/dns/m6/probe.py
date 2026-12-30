"""The cases of run.sh: registers data over HTTP, sends DNS queries (also malformed ones) and prints JSON lines.
Usage: probe.py CASE NAME=IP...    or    probe.py compare RUN1 RUN2
A line has the case, the agent, the query, the bytes of request and reply, their decoded form (query.py's), and the
size of the reply on the wire and without compression. `subset`: which records come is random, so only the counts are
kept. Of a long reply only the first 512 bytes are kept.
"""
import concurrent.futures, http.client as hc, json, os, re, socket, struct, sys, time

here = os.path.dirname(os.path.abspath(__file__))
Q = next(p for p in (here + "/query.py", here + "/../query.py") if os.path.exists(p))  # in the container, in the repository
exec(compile(open(Q).read().removesuffix("main()\n"), Q, "exec"))  # its encoder and decoder; it runs main() on import


# ---- HTTP

def http(ip, method, path, body=None, ok=True):
    c = hc.HTTPConnection(ip, 8500, timeout=20)
    c.request(method, path, None if body is None else json.dumps(body))
    r = c.getresponse()
    text = r.read().decode()
    if ok and r.status != 200:
        raise SystemExit(f"{method} {path}: {r.status} {text}")
    return text if r.status != 200 else (json.loads(text) if text.strip() else None)


def ready(ip, nodes=1):
    for _ in range(120):
        try:
            if len(http(ip, "GET", "/v1/health/service/consul?passing")) >= 1 and len(http(ip, "GET", "/v1/catalog/nodes")) >= nodes:
                return
        except (OSError, SystemExit, hc.HTTPException):
            pass
        time.sleep(0.5)
    raise SystemExit(f"{ip} has no leader")


def reg(ips, node, addr, svc=None, **more):
    """One node; svc is a service name or a whole Service object."""
    body = {"Node": node, "Address": addr, **more}
    if svc:
        body["Service"] = svc if isinstance(svc, dict) else {"Service": svc, "Port": 80}
    for ip in ips:
        http(ip, "PUT", "/v1/catalog/register", body)


# ---- DNS

def opt(size=4096, version=0, flags=0, options=b"", ext=0):
    return b"\0" + struct.pack(">HHBBHH", 41, size, ext, version, flags, len(options)) + options


def query(name, qtype, edns=None, rd=True, cls=1, op=0):
    """name: text, or a list of labels as bytes (for labels with dots or other bytes)."""
    n = enc_name(name) if isinstance(name, str) else b"".join(bytes([len(x)]) + x for x in name) + b"\0"
    t = TYPES.get(qtype, qtype)
    return struct.pack(">HHHHHH", QID, (op << 11) | (0x100 if rd else 0), 1, 0, 0, 1 if edns else 0) + n + struct.pack(">HH", t, cls) + (edns or b"")


def wire(name):
    return 1 if name == "." else len(name) + 1


def uncompressed(b):
    qd, an, ns, ar = struct.unpack(">HHHH", b[4:12])
    off, size = 12, 12
    for _ in range(qd):
        n, off = dec_name(b, off)
        off, size = off + 4, size + wire(n) + 4
    for _ in range(an + ns + ar):
        n, off = dec_name(b, off)
        t, ln = struct.unpack(">H6xH", b[off:off + 10])
        off += 10
        if t in (2, 5, 12):
            data = wire(dec_name(b, off)[0])
        elif t == 33:
            data = 6 + wire(dec_name(b, off + 6)[0])
        elif t == 6:
            m, o = dec_name(b, off)
            data = wire(m) + wire(dec_name(b, o)[0]) + 20
        else:
            data = ln
        size += wire(n) + 10 + data
        off += ln
    return size


def counts(d):
    out = {"rcode": d["rcode"], "tc": d["tc"], "aa": d["aa"], "answer": len(d["answer"]), "authority": len(d["authority"])}
    for r in d["additional"]:
        k = "additional " + str(r["type"])
        out[k] = out.get(k, 0) + 1
    return out


def show(case, agent, text, msg, reply, subset=False, **more):
    """One line. reply: the bytes, or an exception."""
    rec = {"case": case, "agent": agent, "query": text, "request_hex": msg.hex(), **more}
    if isinstance(reply, Exception):
        rec["error"] = type(reply).__name__
    else:
        rec["response_hex"] = reply.hex() if len(reply) <= (800 if subset else 1500) else reply[:512].hex() + "..."
        rec["wire"] = len(reply)
        try:
            d = decode(reply)
            rec["uncompressed"] = uncompressed(reply)
            rec["counts"] = counts(d)
            if subset:
                rec["subset"] = True
            else:
                rec["decoded"] = d
        except Exception as e:
            rec["undecoded"] = type(e).__name__
    print(json.dumps(rec, sort_keys=True), flush=True)
    return reply


def send(ip, proto, msg, timeout=3, port=8600):
    try:
        if proto == "udp":
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                s.settimeout(timeout)
                s.sendto(msg, (ip, port))
                return s.recv(65535)
        with socket.create_connection((ip, port), timeout=timeout) as s:
            s.sendall(struct.pack(">H", len(msg)) + msg)
            return read_tcp(s)
    except Exception as e:  # a timeout is an observation
        return e


def read_tcp(s):
    def exactly(n):
        data = b""
        while len(data) < n:
            part = s.recv(n - len(data))
            if not part:
                raise EOFError
            data += part
        return data
    return exactly(struct.unpack(">H", exactly(2))[0])


def ask(case, agent, name, qtype, proto="udp", edns=None, subset=False, timeout=3, note="", **kw):
    msg = query(name, qtype, edns, **kw)
    shown = name if isinstance(name, str) else ".".join(x.decode("latin-1") for x in name)
    text = " ".join(x for x in (shown, str(qtype), proto, note or ("edns" if edns else "")) if x)
    return show(case, agent, text, msg, send(IPS[agent], proto, msg, timeout), subset)


# ---- the cases

def f1():
    """The cut over UDP without EDNS. The service sLL has 20 instances on nodes with names of LL bytes."""
    ips = list(IPS.values())
    for ln in (1, 10, 20, 40, 63):
        for i in range(20):
            node = chr(97 + i) if ln == 1 else f"n{ln}" + "x" * (ln - 5) + f"{i:02}"
            reg(ips, node, f"10.9.{ln}.{i + 1}", f"s{ln:02}")
    for a in IPS:
        for ln in (1, 10, 20, 40, 63):
            for t in ("SRV", "A", "TXT", "ANY"):
                ask("names", a, f"s{ln:02}.service.consul", t, subset=True)
    # Four instances; size = 16 + q + 4 * (q + 30) + 2 * (4 * 17 + sum of the node names), q = 17 + the service's name
    for s in (3, 4):
        for total in range(64, 76):
            svc = f"{'e' if s == 3 else 'od'}{total}"
            for i in range(4):
                ln = total // 4 + (1 if i < total % 4 else 0)
                reg(ips, f"b{s}{total}{i}" + "y" * (ln - 5), f"10.10.{total + 100 * (s - 3)}.{i + 1}", svc)
            for a in IPS:
                if a != "l3":
                    ask("edge-srv", a, f"{svc}.service.consul", "SRV", subset=True)
    # A records: the name of the service sets the size of each
    for s in range(1, 64, 2):
        svc = "a" * s
        for i in range(20):
            reg(ips, f"a{i}", f"10.11.0.{i + 1}", {"ID": svc, "Service": svc, "Port": 80})
        for a in ("l20", "l20t"):
            ask("edge-a", a, f"{svc}.service.consul", "A", subset=True)
    # Metadata: 20 nodes with one or two pairs, or one that is long
    for svc, meta in (("m1", {"k": "v" * 20}), ("m2", {"k": "v" * 20, "l": "w" * 20}), ("m100", {"k": "v" * 100}), ("m300", {"k": "v" * 300}),
                      ("m500", {"k": "v" * 500}), ("m3x200", {"k": "v" * 200, "l": "v" * 200, "m": "v" * 200})):
        for i in range(20):
            reg(ips, f"{svc}-{i:02}", f"10.12.{len(svc) + len(meta) * 10 + len(meta['k']) % 97}.{i + 1}", svc, NodeMeta=meta)
        for a in IPS:
            for t in ("SRV", "A"):
                ask("meta", a, f"{svc}.service.consul", t, subset=True)
            for t in ("A", "TXT", "ANY"):
                ask("meta-node", a, f"{svc}-00.node.consul", t, subset=True)


def f2():
    """EDNS: sizes against 20 and 200 instances, version, flags, options."""
    ips, d = list(IPS.values()), list(IPS)[0]
    for svc, n in (("big", 20), ("huge", 200)):
        for i in range(n):
            reg(ips, f"{svc}-{i:03}", f"10.9.{'2' if n == 20 else '4'}.{i + 1}", svc)
    for a in IPS:
        for svc in ("big", "huge"):
            for t in ("A", "SRV"):
                for size in (0, 1, 511, 512, 513, 700, 1232, 1400, 4095, 4096, 4097, 8192, 65535):
                    ask("sizes", a, f"{svc}.service.consul", t, edns=opt(size), subset=True, note=f"edns={size}")
    for size in range(560, 580):  # 20 SRV and 20 A; the step from one count to the next
        ask("sizes-step", d, "big.service.consul", "SRV", edns=opt(size), subset=True, note=f"edns={size}")
    for v in range(40, 100):  # five nodes with metadata, for a client of 700 bytes; tcp shows the whole size
        for i in range(5):
            reg(ips, f"r{v}-{i}", f"10.22.{v}.{i + 1}", f"r{v}", NodeMeta={"k": "v" * v})
        ask("sizes-meta", d, f"r{v}.service.consul", "SRV", edns=opt(700), subset=True, note="edns=700")
        ask("sizes-meta", d, f"r{v}.service.consul", "SRV", "tcp", edns=opt(700), subset=True, note="edns=700")
    reg(ips, "one-0", "10.9.5.1")
    cookie = struct.pack(">HH", 10, 8) + b"abcdefgh"
    ecs = struct.pack(">HHHBB", 8, 7, 1, 24, 0) + bytes([10, 9, 5])
    for note, o in (("version=1", opt(version=1)), ("version=255", opt(version=255)), ("do", opt(flags=0x8000)), ("other-flags", opt(flags=0x4001)),
                    ("cookie", opt(options=cookie)), ("nsid", opt(options=struct.pack(">HH", 3, 0))), ("ecs", opt(options=ecs)),
                    ("unknown-option", opt(options=struct.pack(">HH", 65001, 2) + b"xy")), ("ext-rcode", opt(ext=1)),
                    ("owner-not-root", b"\1a" + opt()), ("option-cut", opt(options=b"\0\3\0\5a"))):
        for proto in ("udp", "tcp"):
            for name in ("one-0.node.consul", "nosuch.node.consul", "example.com"):
                ask("opt", d, name, "A", proto, edns=o, note=note)


def f3():
    """TCP above 65535 bytes. 2000 instances on nodes with names of 63 bytes."""
    ips = list(IPS.values())
    for i in range(2000):
        reg(ips, f"n{i:04}".ljust(63, "x"), f"10.30.{i // 250}.{i % 250 + 1}", "vast")
    for i in range(700):
        for svc in ("s400", "s550", "s600", "s700"):
            if i < int(svc[1:]):
                reg(ips, f"n{i:04}".ljust(63, "x"), f"10.30.{i // 250}.{i % 250 + 1}", svc)
    for a in IPS:
        for svc in ("vast", "s400", "s550", "s600", "s700"):
            for t in ("A", "SRV", "ANY"):
                ask("large", a, f"{svc}.service.consul", t, "tcp", subset=True, timeout=20)
                ask("large", a, f"{svc}.service.consul", t, "udp", edns=opt(65535), subset=True, timeout=20, note="edns=65535")
                ask("large", a, f"{svc}.service.consul", t, "udp", subset=True, timeout=20)


def f4():
    """Packets that are no ordinary query. `raw` is the packet; the reply is waited for 1.5 s."""
    ips, a = list(IPS.values()), list(IPS)[0]
    reg(ips, "web-1", "10.9.0.1", {"Service": "web", "Port": 80}, NodeMeta={"rack": "r1"})
    q = query("web-1.node.consul", "A")
    head = lambda flags=0x100, qd=1, an=0, ns=0, ar=0: struct.pack(">HHHHHH", QID, flags, qd, an, ns, ar)
    body = q[12:]
    two = head(qd=2) + body + enc_name("web.service.consul") + struct.pack(">HH", 1, 1)
    rr = enc_name("x.example") + struct.pack(">HHIH", 1, 1, 5, 4) + bytes([1, 2, 3, 4])
    cases = [("empty", b""), ("1-byte", b"\x12"), ("11-bytes", q[:11]), ("header-only-qd1", q[:12]), ("header-only-qd0", head(qd=0)),
             ("qr=1", head(0x8100) + body), ("qr=1-opcode2", head(0x9000) + body), ("questions=0-with-body", head(qd=0) + body), ("questions=2", two),
             ("questions=2-same", head(qd=2) + body + body), ("questions=2-one-there", head(qd=2) + body), ("questions=65535", head(qd=65535) + body)]
    cases += [(f"opcode={o}", head((o << 11) | 0x100) + body) for o in range(1, 16)]
    cases += [("opcode=5-in-domain", head((5 << 11)) + enc_name("consul") + struct.pack(">HH", 6, 1))]
    cases += [(f"class={n}", query("web-1.node.consul", "A", cls=c)) for n, c in (("CH", 3), ("HS", 4), ("NONE", 254), ("ANY", 255), ("0", 0), ("2", 2), ("65535", 65535))]
    cases += [("class=CH-outside", query("example.com", "A", cls=3)), ("class=CH-version.bind", query("version.bind", "TXT", cls=3))]
    cases += [("trailing=1", q + b"x"), ("trailing=20", q + b"\0" * 20), ("trailing=500", q + b"z" * 500),
              ("cut-in-name", q[:20]), ("cut-before-type", q[:-4]), ("cut-in-type", q[:-3]), ("cut-in-class", q[:-1]),
              ("loop-to-itself", head() + b"\xc0\x0c" + body[-4:]), ("loop-of-two", head() + b"\1a\xc0\x0c" + body[-4:]),
              ("pointer-forward", head() + b"\xc0\x40" + body[-4:] + b"\0" * 60), ("pointer-past-the-end", head() + b"\xff\xff" + body[-4:]),
              ("label-type-01", head() + b"\x41a\0" + body[-4:]), ("label-type-10", head() + b"\x81a\0" + body[-4:]),
              ("name-255", head() + (b"\x3f" + b"a" * 63) * 3 + b"\x3d" + b"b" * 61 + b"\0" + body[-4:]), ("name-256", head() + (b"\x3f" + b"a" * 63) * 3 + b"\x3e" + b"b" * 62 + b"\0" + body[-4:]),
              ("root", query(".", "A")), ("root-ns", query(".", "NS")),
              ("records-answer", head(an=1) + body + rr), ("records-authority", head(ns=1) + body + rr), ("records-additional", head(ar=1) + body + rr),
              ("records-counted-not-there", head(an=1, ns=1, ar=1) + body), ("record-cut", head(ar=1) + body + rr[:-2]),
              ("two-opt", head(ar=2) + body + opt(4096) + opt(1232)), ("opt-in-answer", head(an=1) + body + opt()),
              ("flags=aa-tc-ra", head(0x0100 | 0x0400 | 0x0200 | 0x0080) + body), ("flag=z", head(0x0140) + body), ("flag=ad", head(0x0120) + body), ("flag=cd", head(0x0110) + body),
              ("rcode-in-query", head(0x0105) + body)]
    for what, name in (("node", "web-1.node.consul"), ("service", "web.service.consul"), ("missing", "nosuch.node.consul"), ("missing-service", "nosuch.service.consul"), ("outside", "example.com")):
        cases += [(f"type={t}-{what}", query(name, t)) for t in (0, 3, 13, 15, 35, 41, 43, 48, 64, 65, 250, 251, 252, 253, 254, 256, 257, 65280, 65535)]
    for note, raw in cases:
        for proto in ("udp", "tcp"):
            show("raw", a, f"{note} {proto}", raw, send(IPS[a], proto, raw, 1.5))
    ask("alive", a, "web-1.node.consul", "A")


def failing(case, agent, timeout=60):
    """The forms whose lookup can fail, all at once; seconds: how long the client waited."""
    asked = [("web-1.node.consul", "A"), ("web.service.consul", "A"), ("web.service.consul", "SRV"), ("nosuch.node.consul", "A"),
             ("nosuch.service.consul", "A"), ("web-pq.query.consul", "A"), ("nosuch.query.consul", "A"), ("1.0.9.10.in-addr.arpa", "PTR"),
             ("9.9.9.9.in-addr.arpa", "PTR"), ("0a090001.addr.consul", "A"), ("consul", "SOA"), ("consul", "NS"),
             ("web.service.otherdc.consul", "A"), ("example.com", "A")]

    def one(q):
        msg = query(*q)
        start = time.monotonic()
        r = send(IPS[agent], "udp", msg, timeout)
        return msg, r, round(time.monotonic() - start)
    with concurrent.futures.ThreadPoolExecutor(len(asked)) as pool:
        for (name, t), (msg, r, took) in zip(asked, pool.map(one, asked)):
            show(case, agent, f"{name} {t} udp", msg, r, seconds=took)


def f5_data():
    for a, ip in IPS.items():
        ready(ip, 3)
        reg([ip], "web-1", "10.9.0.1", "web")
        http(ip, "POST", "/v1/query", {"Name": "web-pq", "Service": {"Service": "web"}})
    time.sleep(3)
    for a in IPS:
        failing("with-a-leader", a)


def f5_lost(case="no-leader"):
    """The two other servers were killed."""
    for a in IPS:
        for _ in range(60):
            if http(IPS[a], "GET", "/v1/status/leader", ok=False) in ("", None):
                break
            time.sleep(1)
        print(json.dumps({"case": "leader", "agent": a, "leader": http(IPS[a], "GET", "/v1/status/leader", ok=False) or ""}))
        failing(case, a)


def f5_restarted():
    """The same server started again, still alone: it has its data and no leader."""
    time.sleep(5)
    f5_lost("restarted")


def wait_nodes():
    """Until the client sees three servers and itself; prints nothing."""
    for ip in IPS.values():
        ready(ip, 4)


def f6():
    """fixtures/dns/queries.txt against a server and a client of the same three-server cluster (data: setup.sh)."""
    def plain(b):
        if isinstance(b, Exception):
            return type(b).__name__
        return norm(json.dumps({"decoded": decode(b)}))
    differ = total = 0
    for line in open(here + "/queries.txt"):
        words = line.split("#")[0].replace("10.89.240", "10.89.222").replace("240.89.10", "222.89.10").split()
        if not words:
            continue
        msg = build(words[0], words[1], "edns" in words[3:], "rd0" not in words[3:])
        out = [show("queries", a, " ".join(words), msg, send(ip, words[2], msg), "subset" in words) for a, ip in IPS.items()]
        total += 1
        if "subset" not in words and plain(out[0]) != plain(out[1]):
            differ += 1
            print(json.dumps({"case": "server-and-client-differ", "query": " ".join(words)}))
    print(json.dumps({"case": "total", "queries": total, "differ": differ}))


def own_addresses(port=8600):
    """In the agent's own network namespace: which addresses answer, and where the reply comes from."""
    a = list(IPS)[0]
    for to in IPS[a].split(","):
        fam = socket.AF_INET6 if ":" in to else socket.AF_INET
        msg = query("consul", "SOA")
        rec = {"case": "address", "agent": a, "to": to}
        with socket.socket(fam, socket.SOCK_DGRAM) as s:
            s.settimeout(2)
            try:
                s.sendto(msg, (to, port))
                rec["udp"] = "answer from " + s.recvfrom(4096)[1][0]
            except OSError as e:
                rec["udp"] = type(e).__name__
        try:
            with socket.create_connection((to, port), 2) as s:
                s.sendall(struct.pack(">H", len(msg)) + msg)
                read_tcp(s)
            rec["tcp"] = "answer"
        except (OSError, EOFError) as e:
            rec["tcp"] = type(e).__name__
        print(json.dumps(rec, sort_keys=True))


def f7_from():
    """On a host with several addresses, all served by one socket: the source of the reply when the client's address is
    not the one asked. The client is on the same host, bound to one address, and asks another."""
    a = list(IPS)[0]
    all_ = IPS[a].split(",")
    for frm in all_:
        for to in all_:
            if frm == to or (":" in frm) != (":" in to):
                continue
            with socket.socket(socket.AF_INET6 if ":" in to else socket.AF_INET, socket.SOCK_DGRAM) as s:
                s.settimeout(2)
                rec = {"case": "source", "agent": a, "client": frm, "to": to}
                try:
                    s.bind((frm, 0))
                    s.sendto(query("consul", "SOA"), (to, 8600))
                    rec["reply_from"] = s.recvfrom(4096)[1][0]
                except OSError as e:
                    rec["reply_from"] = type(e).__name__
                print(json.dumps(rec, sort_keys=True))


def f7():
    for a, ip in IPS.items():
        cfg = http(ip, "GET", "/v1/agent/self")["DebugConfig"]
        print(json.dumps({"case": "self", "agent": a, "DNSPort": cfg["DNSPort"], "DNSAddrs": cfg["DNSAddrs"]}))
        for port in (8600, 8053):
            for proto in ("udp", "tcp"):
                m = query("consul", "SOA")
                show("reach", a, f"consul SOA {proto} port {port}", m, send(ip, proto, m, 2, port))


def f8():
    ips = list(IPS.values())
    reg(ips, "web-1", "10.9.0.1", {"Service": "web", "Port": 80})
    reg(ips, "web-2", "10.9.0.2", {"Service": "web", "Port": 80, "Address": "10.9.1.2"})
    for a, ip in IPS.items():
        cfg = http(ip, "GET", "/v1/agent/self")["DebugConfig"]
        print(json.dumps({"case": "self", "agent": a, "DNSDomain": cfg["DNSDomain"], "DNSAltDomain": cfg["DNSAltDomain"]}))
        for dom in ("consul", "example.org", "EXAMPLE.ORG", "alt.test", "ALT.test"):
            for n, t in (("web-1.node.", "A"), ("web.service.", "SRV"), ("nosuch.node.", "A"), ("", "SOA"), ("", "NS"), ("web-1.node.m6.", "A"), ("0a090001.addr.", "A")):
                ask("domain", a, n + dom, t)
        for n, t in (("1.0.9.10.in-addr.arpa", "PTR"), ("2.1.9.10.in-addr.arpa", "PTR"), ("9.9.9.9.in-addr.arpa", "PTR"), ("web-1.node", "A"), ("web-1.node.m6", "A"), ("example.com", "A"), (".", "SOA"), (".", "NS")):
            ask("domain", a, n, t)


def resolver():
    """A resolver of our own: what it does is in the first label of the name; it logs each query it gets.
    A name that begins with 1 fails on resolver 1 only. Answers carry 10.60.0.<resolver>."""
    import threading
    me = int(list(IPS)[0])
    lock = threading.Lock()

    def answer(m, proto):
        name, off = dec_name(m, 12)
        t, = struct.unpack(">H", m[off:off + 2])
        flags, _, _, _, ar = struct.unpack(">HHHHH", m[2:12])
        d = decode(m)
        opts = [x for x in d["additional"] if x["type"] == "OPT"]
        with lock:
            print(json.dumps({"case": "resolver-got", "resolver": me, "proto": proto, "name": name.lower(), "type": NAMES.get(t, t), "rd": d["rd"],
                              "edns": opts[0]["udp_size"] if opts else None}), flush=True)
        do = name.split(".")[0].lower()
        if do.startswith("1"):
            do = do[1:] if me == 1 else "ok"
        if do == "slow":
            return None
        code = {"nx": 3, "servfail": 2, "refused": 5, "notimp": 4, "formerr": 1}.get(do, 0)
        fl = 0x8000 | (flags & 0x0100) | (0 if do == "raoff" else 0x0080) | (0x0400 if do == "aa" else 0) | code
        if do == "tc" and proto == "udp":
            fl |= 0x0200
        rrs, soa = [], []
        a = lambda n: enc_name(n) + struct.pack(">HHIH", 1, 1, 77, 4) + bytes([10, 60, 0, me])
        cname = lambda n, to: enc_name(n) + struct.pack(">HHIH", 5, 1, 88, len(enc_name(to))) + enc_name(to)
        if do in ("nx", "empty"):
            rd = enc_name("ns.test") + enc_name("root.test") + struct.pack(">IIIII", 1, 2, 3, 4, 5)
            soa = [enc_name("test") + struct.pack(">HHIH", 6, 1, 66, len(rd)) + rd]
        elif code == 0 and not fl & 0x0200:
            if do == "alias":
                rrs = [cname(name, "ok.alias.test"), a("ok.alias.test")]
            elif do == "half":  # a CNAME without the address it leads to
                rrs = [cname(name, "ok.half.test")]
            elif do == "back":  # leads back into Consul's domain
                rrs = [cname(name, "web-1.node.consul")]
            elif t in (1, 255):
                rrs = [a(name)] * 1
            elif t == 28:
                rrs = [enc_name(name) + struct.pack(">HHIH", 28, 1, 77, 16) + b"\xfd" + bytes(14) + bytes([me])]
        return m[:2] + struct.pack(">HHHHH", fl, 1, len(rrs), len(soa), 0) + m[12:off + 4] + b"".join(rrs + soa)

    def udp(port):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind(("0.0.0.0", port))
        while True:
            m, frm = s.recvfrom(65535)
            r = answer(m, "udp")
            if r:
                s.sendto(r, frm)

    def tcp():
        srv = socket.create_server(("0.0.0.0", 53))
        while True:
            c, _ = srv.accept()

            def one(c=c):
                try:
                    while True:
                        r = answer(read_tcp(c), "tcp")
                        if r:
                            c.sendall(struct.pack(">H", len(r)) + r)
                except (OSError, EOFError, struct.error):
                    c.close()
            threading.Thread(target=one, daemon=True).start()
    threading.Thread(target=udp, args=(5300,), daemon=True).start()
    threading.Thread(target=tcp, daemon=True).start()
    udp(53)


def timed(a, name, t, proto="udp", edns=None, note="", rd=True, raw=None):
    msg = raw or query(name, t, edns, rd=rd)
    start = time.monotonic()
    r = send(IPS[a], proto, msg, 15)
    show("recurse", a, f"{name} {t} {proto} {note}".strip(), msg, r, seconds=round(time.monotonic() - start, 1) if time.monotonic() - start > 0.3 else 0)


def f9():
    ips = list(IPS.values())
    reg(ips, "web-1", "10.9.0.1", "web")
    for n in ("ok", "alias", "half", "nx", "servfail", "slow", "back"):
        for a, ip in IPS.items():
            reg([ip], f"h-{n}", f"{n}.node-{a}.test", f"s-{n}")
    for a, ip in IPS.items():
        reg([ip], "h-consul", "web-1.node.consul", "s-consul")
        reg([ip], "h-gone", "nosuch.node.consul", "s-gone")

    for a in IPS:
        for do in ("ok", "raoff", "aa", "nx", "empty", "servfail", "refused", "notimp", "formerr", "slow", "tc", "alias", "half", "back",
                   "1nx", "1empty", "1servfail", "1refused", "1notimp", "1formerr", "1slow", "1raoff"):
            timed(a, f"{do}.{a}.test", "A")
        for do in ("ok", "servfail", "1slow", "tc"):
            timed(a, f"{do}.{a}-tcp.test", "A", "tcp")
        timed(a, f"ok.{a}-edns.test", "A", edns=opt(1232), note="edns=1232")
        timed(a, f"ok.{a}-rd0.test", "A", rd=False, note="rd0")
        timed(a, f"ok.{a}-type.test", 65)
        timed(a, "9.9.9.9.in-addr.arpa", "PTR")
        timed(a, "1.0.9.10.in-addr.arpa", "PTR")
        timed(a, "web-1.node.consul", "A")
        timed(a, "nosuch.node.consul", "A")
        for n in ("ok", "alias", "half", "nx", "servfail", "slow", "back", "consul", "gone"):
            for t in ("A", "AAAA", "ANY", "CNAME"):
                timed(a, f"h-{n}.node.consul", t)
            for t in ("A", "SRV"):
                timed(a, f"s-{n}.service.consul", t)
    if "random" in IPS:
        got = {decode(send(IPS["random"], "udp", query(f"ok.r{i}.test", "A")))["answer"][0]["rdata"] for i in range(40)}
        print(json.dumps({"case": "random-40-queries", "answered_by": sorted(got)}))


def f10():
    """dns_config: compression, the values 0 and -1 of the count limits, TTLs."""
    ips = list(IPS.values())
    for i in range(20):
        reg(ips, f"big-{i:02}", f"10.9.2.{i + 1}", "big")
        reg(ips, f"six-{i:02}", f"fd00::2:{i + 1:x}", "six")
    for ip in ips:
        http(ip, "POST", "/v1/query", {"Name": "big-pq", "Service": {"Service": "big"}})
    for a in IPS:
        if a.startswith("ttl"):
            continue
        for proto, e in (("udp", None), ("udp", opt()), ("tcp", None)):
            for n, t in (("big.service", "A"), ("big.service", "SRV"), ("big.service", "ANY"), ("big.service", "TXT"), ("six.service", "AAAA"), ("six.service", "ANY"),
                         ("big-pq.query", "A"), ("big-pq.query", "SRV"), ("consul.service", "A")):
                ask("limits", a, f"{n}.consul", t, proto, edns=e, subset=True)
    ttl = [a for a in IPS if a.startswith("ttl")]
    ips = [IPS[a] for a in ttl]
    for i, svc in enumerate(("web", "webapp", "WEB2", "api", "api-v1", "frac", "sub", "neg", "other")):
        reg(ips, f"t-{svc}", f"10.9.3.{i + 1}", {"Service": svc, "Port": 80, "Address": f"10.9.4.{i + 1}"}, NodeMeta={"k": "v"})
        for ip in ips:
            http(ip, "POST", "/v1/query", {"Name": f"q-{svc}", "Service": {"Service": svc}})
    for ip in ips:
        for name, t in (("0s", "0s"), ("1500ms", "1500ms"), ("400ms", "400ms"), ("7s", "7s")):
            http(ip, "POST", "/v1/query", {"Name": f"own-{name}", "Service": {"Service": "web"}, "DNS": {"TTL": t}})
        print(json.dumps({"case": "query-ttl-negative", "refused": isinstance(http(ip, "POST", "/v1/query", {"Name": "own-neg", "Service": {"Service": "web"}, "DNS": {"TTL": "-5s"}}, ok=False), str)}))
    for a in ttl:
        for svc in ("web", "WEB", "webapp", "web2", "api", "api-v1", "frac", "sub", "neg", "other"):
            ask("ttl", a, f"{svc}.service.consul", "A")
            ask("ttl", a, f"{svc}.service.consul", "SRV")
            ask("ttl", a, f"q-{svc}.query.consul", "A")
        for q in ("0s", "1500ms", "400ms", "7s", "neg"):
            ask("ttl", a, f"own-{q}.query.consul", "A")
        for n, t in (("t-web.node.consul", "A"), ("t-web.node.consul", "TXT"), ("0a090301.addr.consul", "A"), ("1.3.9.10.in-addr.arpa", "PTR"), ("1.4.9.10.in-addr.arpa", "PTR"),
                     ("consul", "NS"), ("consul", "SOA"), ("nosuch.node.consul", "A"), ("_web._tcp.service.consul", "SRV")):
            ask("ttl", a, n, t)


def f11():
    """Labels: tags in another case and with dots, several labels before `service`, odd names of nodes and services."""
    ips, a = list(IPS.values()), list(IPS)[0]
    long63, long64 = "l" * 63, "m" * 64
    nodes = ["plain", "dot.ted", "under_score", "-dash-", "sp ace", "UPPER", "\u00fcmlaut", long63, long64, "a" * 200, "star*", "1.2.3.4"]
    for i, n in enumerate(nodes):
        reg(ips, n, f"10.9.6.{i + 1}", {"ID": "on", "Service": f"on{i}", "Port": 80}, NodeMeta={"n": str(i)})
    svcs = ["Mixed", "svc.dot", "under_svc", "\u00fcnicode", "s" * 63, "t" * 64, "_lead", "web"]
    for i, n in enumerate(svcs):
        reg(ips, f"holder-{i}", f"10.9.7.{i + 1}", {"ID": n, "Service": n, "Port": 80, "Address": f"10.9.8.{i + 1}", "Tags": ["Primary", "a.b", "v1", "\u00fctag", "_under", "b"]})
    reg(ips, "tag-x", "10.9.7.99", {"ID": "x", "Service": "web", "Port": 81, "Address": "10.9.8.99", "Tags": ["other"]})
    n = lambda *labels: [x.encode() if isinstance(x, str) else x for x in labels]
    for i, x in enumerate(nodes):
        if len(x.encode()) <= 63:
            ask("node", a, n(x, "node", "consul"), "A")
        ask("node", a, n(*x.split("."), "node", "consul") if len(x) < 64 else n(x[:63], "node", "consul"), "A")
        ask("node-srv", a, f"on{i}.service.consul", "SRV")
        ask("node-ptr", a, f"{i + 1}.6.9.10.in-addr.arpa", "PTR")
    ask("node", a, "upper.node.consul", "A")
    ask("long-node", a, "on8.service.consul", "A")
    for node in ("plain", long64):  # beside an instance on a node that can be named
        reg(ips, node, f"10.9.6.{nodes.index(node) + 1}", {"ID": "beside", "Service": "beside", "Port": 80})
    for t in ("A", "SRV", "ANY"):
        ask("long-node", a, "beside.service.consul", t)
    reg(ips, long64, "10.9.6.9", {"ID": "own", "Service": "ownaddr", "Port": 80, "Address": "10.9.6.77"})
    ask("long-node", a, "ownaddr.service.consul", "SRV")
    ask("node", a, n("\u00dcMLAUT", "node", "consul"), "A")
    ask("node", a, n(b"\xfcmlaut", "node", "consul"), "A")
    ask("node", a, n(b"\xff\xfe", "node", "consul"), "A")
    ask("node", a, n("node", "consul"), "A")
    ask("node", a, n(b"pl\0in", "node", "consul"), "A")
    ask("node", a, n("plain", "node", "m6", "extra", "consul"), "A")
    ask("node", a, n("x", "plain", "node", "consul"), "A")
    for i, x in enumerate(svcs):
        if len(x.encode()) <= 63:
            ask("service", a, n(x, "service", "consul"), "A")
            ask("service", a, n("v1", x, "service", "consul"), "A")
        if "." in x:
            ask("service", a, n(*x.split("."), "service", "consul"), "A")
        ask("service-ptr", a, f"{i + 1}.8.9.10.in-addr.arpa", "PTR")
    for labels in (("mixed",), ("MIXED",), (b"\xc3\x9cNICODE",), (b"\xfcnicode",),
                   ("Primary", "web"), ("primary", "web"), ("PRIMARY", "web"), ("a", "b", "web"), ("a.b", "web"), ("A", "B", "web"), ("b", "web"), ("x", "b", "web"),
                   ("primary", "v1", "web"), ("v1", "primary", "web"), ("x", "y", "z", "web"), ("v1", "svc", "dot"), ("\u00fctag", "web"), (b"\xc3\x9cTAG", "web"),
                   ("_web", "_tcp"), ("_web", "_v1"), ("_web", "_primary"), ("_web", "_Primary"), ("_WEB", "_TCP"), ("_web", "_a.b"), ("_web", "_a", "_b"), ("_web", "_v1", "_tcp"),
                   ("_web", "tcp"), ("web", "_tcp"), ("_web",), ("__lead", "_tcp"), ("_lead",), ("_under", "web"), ("_web", "__under"), ("x", "_web", "_tcp"), ("_", "_tcp"), ("_web", "_"),
                   ("_mixed", "_tcp")):
        ask("tag", a, n(*labels, "service", "consul"), "A")
    ask("tag", a, n("_web", "_tcp", "service", "consul"), "SRV")
    for name in ("web.SERVICE.consul", "web.Service.M6.Consul", "PLAIN.NODE.M6.CONSUL", "0A090601.ADDR.CONSUL", "0a090601.addr.consul", "x.0a090601.addr.consul", "service.consul", "a.service.service.consul"):
        ask("case", a, name, "A")


def f12():
    """Instances that share an address, a node or have a hostname."""
    ips, a = list(IPS.values()), list(IPS)[0]
    s = lambda name, i=0, port=80, **kw: {"ID": f"{name}-{i}", "Service": name, "Port": port, **kw}
    reg(ips, "sa-1", "10.9.9.1", s("same", 1, Address="10.9.9.100"))
    reg(ips, "sa-2", "10.9.9.2", s("same", 2, Address="10.9.9.100"))
    reg(ips, "sa-3", "10.9.9.3", s("sameport", 1, 81, Address="10.9.9.101"))
    reg(ips, "sa-3", "10.9.9.3", s("sameport", 2, 82, Address="10.9.9.101"))
    reg(ips, "tw-1", "10.9.9.4", s("twice", 1, 81), NodeMeta={"k": "v"})
    reg(ips, "tw-1", "10.9.9.4", s("twice", 2, 82))
    reg(ips, "tw-1", "10.9.9.4", s("twiceport", 1, 81))
    reg(ips, "tw-1", "10.9.9.4", s("twiceport", 2, 81))
    for i in range(5):  # five instances with two addresses: what does the limit of three count?
        reg(ips, f"du-{i}", f"10.9.9.{50 + i}", s("dup5", i, Address=f"10.9.9.{120 + i % 2}"))
    reg(ips, "mx-1", "10.9.9.5", s("mixed", 1))
    reg(ips, "mx-2", "host.example.com", s("mixed", 2))
    reg(ips, "ho-1", "one.example.com", s("hosts", 1))
    reg(ips, "ho-2", "two.example.com", s("hosts", 2))
    reg(ips, "ho-3", "two.example.com", s("hosts", 3))
    reg(ips, "sh-1", "10.9.9.6", s("svchost", 1, Address="svc.example.com"))
    reg(ips, "sh-2", "10.9.9.7", s("svcdot", 1, Address="svc.example.com."))
    reg(ips, "sh-3", "10.9.9.8", s("svcself", 1, Address="mx-1.node.consul"))
    reg(ips, "sh-4", "10.9.9.9", s("svcbad", 1, Address="not a name"))
    reg(ips, "sh-5", "10.9.9.10", s("svcport", 1, Address="10.9.9.200:80"))
    reg(ips, "both-4", "10.9.9.11", s("both", 1))
    reg(ips, "both-6", "fd00::9:1", s("both", 2))
    reg(ips, "both-h", "both.example.com", s("bothhost", 3))
    reg(ips, "both-4", "10.9.9.11", s("bothhost", 1))
    reg(ips, "both-6", "fd00::9:1", s("bothhost", 2))
    reg(ips, "map-6", "::ffff:10.9.9.12", s("mapped", 1))
    reg(ips, "tag-6", "10.9.9.13", s("tagged", 1), TaggedAddresses={"lan_ipv6": "fd00::9:2", "lan_ipv4": "10.9.9.14", "wan": "203.0.113.5"})
    http(ips[0], "POST", "/v1/query", {"Name": "mixed-pq", "Service": {"Service": "mixed"}})
    http(ips[0], "POST", "/v1/query", {"Name": "same-pq", "Service": {"Service": "same"}})
    for svc in ("same", "sameport", "twice", "twiceport", "dup5", "svchost", "svcdot", "svcself", "svcbad", "svcport", "both", "mapped", "tagged"):
        for t in ("A", "AAAA", "SRV", "ANY", "CNAME"):
            for proto in ("udp", "tcp"):
                ask("sets", a, f"{svc}.service.consul", t, proto, subset=svc == "dup5" and proto == "udp")
    for q in ("same-pq",):
        for t in ("A", "SRV"):
            ask("sets", a, f"{q}.query.consul", t)
    for n in ("mx-2", "both-6", "map-6", "tag-6", "sh-4"):
        for t in ("A", "AAAA", "ANY", "CNAME", "SRV", "TXT"):
            ask("nodes", a, f"{n}.node.consul", t)
    # What a mixed set answers depends on the order, which is random: the answers seen in 60 queries
    for svc in ("mixed.service", "mixed-pq.query", "hosts.service", "bothhost.service"):
        for t in ("A", "AAAA", "ANY", "CNAME", "SRV"):
            m = query(f"{svc}.consul", t)
            seen = set()
            for _ in range(60):
                r = send(IPS[a], "udp", m)
                d = decode(r)
                seen.add(json.dumps([sorted(f"{x['type']} {x['rdata']['target'] if isinstance(x['rdata'], dict) else x['rdata']}" for x in d["answer"]), len(d["authority"]), sorted(f"{x['type']} {x['rdata']}" for x in d["additional"])]))
            print(json.dumps({"case": "seen-in-60", "agent": a, "query": f"{svc}.consul {t} udp", "request_hex": m.hex(), "last_response_hex": r.hex(), "seen": sorted(json.loads(x) for x in seen)}))


def f13():
    """SRV weight and port."""
    ips, a = list(IPS.values()), list(IPS)[0]
    w = {"Weights": {"Passing": 5, "Warning": 2}}
    check = lambda st, svc="": {"CheckID": "c" + st, "Name": "c", "Status": st, **({"ServiceID": svc} if svc else {})}
    for i, (name, svc, checks) in enumerate((
            ("plain", {}, []), ("passing", w, [check("passing", "x")]), ("warning", w, [check("warning", "x")]), ("node-warning", w, [check("warning")]),
            ("nochecks", w, []), ("both-checks", w, [check("passing", "x"), check("warning", "x")]), ("zero", {"Weights": {"Passing": 0, "Warning": 0}}, []),
            ("zero-warning", {"Weights": {"Passing": 3, "Warning": 0}}, [check("warning", "x")]), ("only-passing", {"Weights": {"Passing": 7}}, []),
            ("big", {"Weights": {"Passing": 65535, "Warning": 1}}, []), ("too-big", {"Weights": {"Passing": 65536, "Warning": 1}}, []), ("huge", {"Weights": {"Passing": 2147483647, "Warning": 1}}, []),
            ("negative", {"Weights": {"Passing": -1, "Warning": 1}}, []), ("port0", {"Port": 0}, []), ("port-big", {"Port": 70000}, []), ("port-neg", {"Port": -1}, []))):
        body = {"Node": f"w-{i:02}", "Address": f"10.9.10.{i + 1}", "Service": {"ID": "x", "Service": name, "Port": 80, **svc}, "Checks": checks}
        print(json.dumps({"case": "register", "service": name, "reply": http(ips[0], "PUT", "/v1/catalog/register", body, ok=False)}))
        ask("weight", a, f"{name}.service.consul", "SRV")
    ask("weight", a, "port0.service.consul", "A")
    http(ips[0], "POST", "/v1/query", {"Name": "w-pq", "Service": {"Service": "warning"}})
    ask("weight", a, "w-pq.query.consul", "SRV")


def f14():
    """PTR of an address that several entries have."""
    ips, a = list(IPS.values()), list(IPS)[0]
    s = lambda name, i=0, **kw: {"ID": f"{name}-{i}", "Service": name, "Port": 80, **kw}
    reg(ips, "zz-first", "10.9.11.1")
    reg(ips, "aa-second", "10.9.11.1")
    reg(ips, "mm-third", "10.9.11.1")
    reg(ips, "n-node", "10.9.11.2", s("other"))
    reg(ips, "n-holder", "10.9.11.3", s("svc-on-node", Address="10.9.11.2"))
    reg(ips, "n-holder", "10.9.11.3", s("zsvc", Address="10.9.11.4"))
    reg(ips, "n-holder2", "10.9.11.5", s("asvc", Address="10.9.11.4"))
    reg(ips, "n-holder2", "10.9.11.5", s("own", Address="10.9.11.5"))
    reg(ips, "h-node", "host.example.com", s("hsvc", Address="10.9.11.6"))
    reg(ips, "h-node2", "10.9.11.7", s("hsvc2", Address="svc.example.com"))
    reg(ips, "Upper-Node", "10.9.11.8", s("Upper-Svc", Address="10.9.11.9"))
    reg(ips, "six", "fd00::b:1", s("sixs", Address="fd00::b:2"))
    reg(ips, "six-long", "fd00:0:0:0:0:0:b:3")
    reg(ips, "crit", "10.9.11.20", s("critsvc", Address="10.9.11.21"), Checks=[{"CheckID": "c", "Name": "c", "Status": "critical"}])
    reg(ips, "tagged", "10.9.11.22", s("tagsvc", TaggedAddresses={"wan": {"Address": "10.9.11.23", "Port": 1}}), TaggedAddresses={"wan": "10.9.11.24"})
    for n in (1, 2, 4, 5, 6, 7, 8, 9, 20, 21, 23, 24):
        for i in range(3):  # the same record each time?
            ask("ptr", a, f"{n}.11.9.10.in-addr.arpa", "PTR")
    rev = lambda x: ".".join(reversed(socket.inet_pton(socket.AF_INET6, x).hex())) + ".ip6.arpa"
    for x in ("fd00::b:1", "fd00::b:2", "fd00::b:3"):
        ask("ptr", a, rev(x), "PTR")
    for name, t in (("1.11.9.10.in-addr.arpa", "ANY"), ("1.11.9.10.in-addr.arpa", "SOA"), ("1.11.9.10.in-addr.arpa", "NS"), ("1.11.9.10.in-addr.arpa", "TXT"), ("99.99.99.99.in-addr.arpa", "SOA"),
                    ("011.11.9.10.in-addr.arpa", "PTR"), ("001.11.9.10.in-addr.arpa", "PTR"), ("300.11.9.10.in-addr.arpa", "PTR"), ("x.1.11.9.10.in-addr.arpa", "PTR"), ("host.example.com", "PTR"),
                    ("zz-first.node.consul", "PTR"), ("web.service.consul", "PTR"), ("in-addr.arpa", "SOA")):
        ask("ptr", a, name, t)
    http(ips[0], "PUT", "/v1/catalog/deregister", {"Node": "aa-second"})
    ask("ptr-after-deregister", a, "1.11.9.10.in-addr.arpa", "PTR")
    # which of several services: by name, by node or by age? The third is the last registered, on the first node, between the two by name
    reg(ips, "a-holder", "10.9.11.30", s("msvc", Address="10.9.11.4"))
    ask("ptr-third-service", a, "4.11.9.10.in-addr.arpa", "PTR")
    reg(ips, "a-holder", "10.9.11.30", s("bsvc", Address="10.9.11.4"))  # two on one node
    ask("ptr-two-on-one-node", a, "4.11.9.10.in-addr.arpa", "PTR")


def ns_sets(case):
    for a in IPS:
        for name, t, proto, e in (("consul", "NS", "udp", None), ("consul", "NS", "tcp", None), ("consul", "NS", "udp", opt()), ("consul", "SOA", "udp", None), ("consul", "SOA", "tcp", None),
                                  ("web-1.node.consul", "NS", "udp", None), ("nosuch.service.consul", "A", "udp", None), ("consul.service.consul", "A", "tcp", None)):
            ask(case, a, name, t, proto, edns=e, timeout=15, subset=a.startswith("v") and t != "A")  # which three of five is random
        ip = IPS[a]
        targets = set()
        if a.startswith("v") and case != "no-leader":
            for _ in range(40):
                targets |= {x["rdata"] for x in decode(send(ip, "udp", query("consul", "NS")))["answer"]}
            print(json.dumps({"case": case + "-in-40-queries", "agent": a, "NS": sorted(targets)}))
        up = [(x["Node"]["Node"], [c["Status"] for c in x["Checks"]]) for x in http(ip, "GET", "/v1/health/service/consul?stale")]
        print(json.dumps({"case": case + "-health", "agent": a, "consul": sorted(up)}))


def f15():
    for ip in IPS.values():
        ready(ip, 5 if ip.endswith("21") else 3)
    time.sleep(3)
    ns_sets("all-up")


def f15_warning():
    """One server's serfHealth is made critical by its death; the wait is for the leader to notice."""
    for ip in IPS.values():
        for _ in range(60):
            if any(c["Status"] == "critical" for x in http(ip, "GET", "/v1/health/service/consul?stale") for c in x["Checks"]):
                break
            time.sleep(1)
    ns_sets("one-stopped")


def f15_lost():
    for ip in IPS.values():
        for _ in range(60):
            if http(ip, "GET", "/v1/status/leader", ok=False) in ("", None):
                break
            time.sleep(1)
    ns_sets("no-leader")


def f15_odd():
    """Servers with node names that are no host names, and one in maintenance."""
    ns_sets("odd-names")
    http(IPS["plain"], "PUT", "/v1/agent/maintenance?enable=true")
    time.sleep(2)
    for a in ("dot", "under", "long", "dash"):
        del IPS[a]
    ns_sets("maintenance")


def f16():
    """TCP connections of one client."""
    a, ip = next(iter(IPS.items()))
    reg([ip], "web-1", "10.9.0.1", "web")
    frame = lambda m: struct.pack(">H", len(m)) + m
    ident = lambda n, name="web-1.node.consul": struct.pack(">H", n) + query(name, "A")[2:]
    say = lambda **kw: print(json.dumps({"agent": a, **kw}), flush=True)

    def closed_after(s, limit=30):
        """Seconds until the server closes, or None."""
        start = time.monotonic()
        s.settimeout(limit)
        try:
            got = s.recv(1)
            return {"closed": True, "bytes": len(got), "seconds": round(time.monotonic() - start)}
        except TimeoutError:
            return {"closed": False, "seconds": limit}
        except OSError as e:
            return {"closed": True, "error": type(e).__name__, "seconds": round(time.monotonic() - start)}

    def conn():
        return socket.create_connection((ip, 8600), timeout=5)
    with conn() as s:  # two and ten queries in one write
        s.sendall(frame(ident(1)) + frame(ident(2)))
        say(case="two-at-once", ids=[struct.unpack(">H", read_tcp(s)[:2])[0] for _ in range(2)])
        s.sendall(b"".join(frame(ident(i)) for i in range(10, 20)))
        ids = [struct.unpack(">H", read_tcp(s)[:2])[0] for _ in range(10)]
        say(case="ten-at-once", all_answered=sorted(ids) == list(range(10, 20)))
        say(case="idle-after-queries", **closed_after(s))
    for gap in (0, 0.01):  # how many queries a connection takes
        with conn() as s:
            n = 0
            try:
                while n < 1000:
                    s.sendall(frame(ident(n)))
                    read_tcp(s)
                    n += 1
                    time.sleep(gap)
            except (OSError, EOFError):
                pass
            say(case="queries-in-turn", gap=gap, answered=n, then="open" if n == 1000 else "closed")
    with conn() as s:
        n = 0
        try:
            s.sendall(b"".join(frame(ident(i)) for i in range(400)))
            while n < 400:
                read_tcp(s)
                n += 1
        except (OSError, EOFError):
            pass
        say(case="400-at-once", answered=n)
    with conn() as s:
        say(case="idle-from-the-start", **closed_after(s))
    with conn() as s:  # a query every 5 s
        n = 0
        for _ in range(4):
            time.sleep(5)
            try:
                s.sendall(frame(ident(1)))
                read_tcp(s)
                n += 1
            except (OSError, EOFError):
                break
        say(case="one-every-5s", answered=n)
    for note, raw in (("length-0", b"\0\0"), ("length-0-then-query", b"\0\0" + frame(ident(7))), ("length-1", b"\0\1x"), ("length-11", frame(ident(7)[:11])),
                      ("length-65535-cut", b"\xff\xff" + ident(7)), ("half-a-length", b"\0"), ("half-a-query", frame(ident(7))[:20]), ("garbage-then-query", frame(b"\xff" * 40) + frame(ident(7)))):
        with conn() as s:
            s.sendall(raw)
            start = time.monotonic()
            try:
                s.settimeout(30)
                r = read_tcp(s)
                say(case=note, reply_id=struct.unpack(">H", r[:2])[0], rcode=r[3] & 15, reply_hex=r.hex())
                say(case=note + "-then", **closed_after(s))
            except (OSError, EOFError) as e:
                say(case=note, closed=not isinstance(e, TimeoutError), how=type(e).__name__, seconds=round(time.monotonic() - start))
    big = ident(9) + b"z" * 60000
    with conn() as s:
        s.sendall(frame(big))
        r = read_tcp(s)
        say(case="query-of-60000-bytes", rcode=r[3] & 15)
    with conn() as s:  # the client sends, closes its half and reads
        s.sendall(frame(ident(3)))
        s.shutdown(socket.SHUT_WR)
        say(case="half-close", reply_id=struct.unpack(">H", read_tcp(s)[:2])[0])
    held, err = [], None  # many connections of one client
    for i in range(1100):
        try:
            c = conn()
            c.sendall(frame(ident(5)))
            read_tcp(c)
            held.append(c)
        except (OSError, EOFError) as e:
            err = type(e).__name__
            break
    say(case="connections", held_and_answered=len(held), then=err)
    m = query("web-1.node.consul", "A")
    say(case="udp-meanwhile", ok=not isinstance(send(ip, "udp", m), Exception))
    for c in held:
        c.close()
    # answers of many slow and fast lookups: is the order kept?
    ids = None
    with conn() as s:
        s.sendall(b"".join(frame(ident(100 + i, "web.service.consul" if i % 2 else "nosuch.node.consul")) for i in range(100)))
        ids = [struct.unpack(">H", read_tcp(s)[:2])[0] for _ in range(100)]
    say(case="hundred-at-once", all_answered=sorted(ids) == list(range(100, 200)))
    print(json.dumps({"case": "order", "agent": a, "in_order": ids == sorted(ids)}))


def f17():
    """Prepared queries: which one wins, Near and failover. dc1 is m6, dc2 is joined over the WAN by address."""
    one, two = IPS["one"], IPS["two"]
    ready(one)
    ready(two)
    for _ in range(60):
        try:
            if len(http(one, "GET", "/v1/catalog/datacenters")) == 2 and http(one, "GET", "/v1/catalog/nodes?dc=m7"):
                break
        except SystemExit:
            pass
        time.sleep(1)
    s = lambda name, **kw: {"ID": name, "Service": name, "Port": 80, **kw}
    marks = ("exact", "longer", "short", "catchall", "regexp", "regexp-other", "session-a")
    for i, m in enumerate(marks):
        reg([one], f"m-{m}", f"10.9.12.{i + 1}", s(f"svc-{m}"))
    pq = lambda name, svc, **kw: http(one, "POST", "/v1/query", {"Name": name, "Service": {"Service": svc, **kw.pop("Svc", {})}, **kw})
    T = lambda **kw: {"Template": {"Type": "name_prefix_match", **kw}}
    pq("geo-db-main", "svc-exact")
    pq("geo-db-", "svc-longer", **T())
    pq("geo-", "svc-short", **T())
    pq("", "svc-catchall", **T())
    pq("re-", "svc-regexp", **T(Regexp="^re-([a-z]+)$"))
    pq("Mix-", "svc-short", **T())
    for name in ("geo-db-main", "GEO-DB-MAIN", "geo-db-mainx", "geo-db-", "geo-db", "geo-x", "geo-", "geo", "zzz", "re-abc", "re-123", "mix-1", "MIX-1", "geo-db.main", "svc-exact"):
        ask("precedence", "one", f"{name}.query.consul", "A")
    http(one, "POST", "/v1/query", {"Name": "geo-db-later", "Service": {"Service": "svc-regexp"}})
    ask("precedence", "one", "geo-db-later.query.consul", "A")
    # Failover: only dc2 has `remote`; `here` is critical in m6 and there in m7
    reg([two], "r-1", "10.9.13.1", s("remote"))
    reg([two], "r-2", "10.9.13.2", s("here"), NodeMeta={"where": "m7"})
    reg([one], "r-0", "10.9.13.9", s("here"), Checks=[{"CheckID": "c", "Name": "c", "Status": "critical", "ServiceID": "here"}])
    for svc in ("remote", "here"):
        pq(f"{svc}-none", svc)
        pq(f"{svc}-dcs", svc, Svc={"Failover": {"Datacenters": ["m7"]}})
        pq(f"{svc}-nearest", svc, Svc={"Failover": {"NearestN": 1}})
        pq(f"{svc}-unknown", svc, Svc={"Failover": {"Datacenters": ["nosuch"]}})
    time.sleep(3)
    for svc in ("remote", "here"):
        for x in ("none", "dcs", "nearest", "unknown"):
            for t in ("A", "SRV"):
                ask("failover", "one", f"{svc}-{x}.query.consul", t, timeout=15)
    for name, t in (("remote.service.m7.consul", "A"), ("remote.service.m7.consul", "SRV"), ("r-2.node.m7.consul", "A"), ("r-2.node.m7.dc.consul", "A"), ("nosuch.node.m7.consul", "A"), ("remote-none.query.m7.consul", "A"),
                    ("m7.consul", "NS"), ("m7.consul", "SOA"), ("remote.service.consul", "A"), ("consul.service.m7.consul", "NS"), ("1.13.9.10.in-addr.arpa", "PTR"), ("0a090d01.addr.m7.consul", "A")):
        ask("remote-dc", "one", name, t)
    # Near: three nodes with coordinates on a line; the probe's address and another belong to nodes at its two ends
    me = IPS["me"]
    coord = lambda x: {"Vec": [x, 0, 0, 0, 0, 0, 0, 0], "Error": 0.1, "Adjustment": 0, "Height": 0.00001}
    for node, addr, x in (("near-me", me, 0.0), ("far-end", "10.9.14.99", 1.0)):
        reg([one], node, addr)
        http(one, "PUT", "/v1/coordinate/update", {"Node": node, "Coord": coord(x)})
    for i in range(3):
        reg([one], f"line-{i}", f"10.9.14.{i + 1}", s("line"))
        http(one, "PUT", "/v1/coordinate/update", {"Node": f"line-{i}", "Coord": coord(0.1 + 0.4 * i)})
    for near in ("", "_agent", "_ip", "far-end", "near-me", "nosuch"):
        pq(f"near-{near or 'unset'}", "line", Svc={"Near": near})
    time.sleep(12)  # coordinates are written in batches
    ecs = lambda ip: opt(options=struct.pack(">HHHBB", 8, 8, 1, 32, 0) + socket.inet_aton(ip))
    for near in ("unset", "_ip", "far-end", "near-me", "nosuch"):
        for note, e in (("", None), ("ecs=far-end", ecs("10.9.14.99")), ("ecs=nobody", ecs("10.9.14.77"))):
            m = query(f"near-{near}.query.consul", "A", e)
            seen = {}
            for _ in range(30):
                r = send(one, "udp", m)
                order = " ".join(x["rdata"] for x in decode(r)["answer"]) if not isinstance(r, Exception) else type(r).__name__
                seen[order] = seen.get(order, 0) + 1
            print(json.dumps({"case": "near", "agent": "one", "query": f"near-{near}.query.consul A udp {note}".strip(), "request_hex": m.hex(), "last_response_hex": r.hex(),
                              "orders_in_30": sorted(seen) if len(seen) < 4 else "more than three"}))


def f18():
    """Names of prepared queries and case, over DNS and over HTTP. Each query goes to a service of its own, so the answer tells which was found."""
    ip, a = list(IPS.values())[0], list(IPS)[0]
    ids = {}
    for i, svc in enumerate(("mixed", "lower", "web", "upper-first", "other"), 1):
        reg([ip], f"q-{svc}", f"10.9.18.{i}", {"ID": svc, "Service": svc, "Port": 80})

    def create(name, svc):
        got = http(ip, "POST", "/v1/query", {"Name": name, "Service": {"Service": svc}}, ok=False)
        if isinstance(got, dict) and "ID" in got:
            ids[name], got = got["ID"], "created"
        print(json.dumps({"case": "create", "name": name, "service": svc, "reply": got}))

    def look(note, *names):
        for name in names:
            for t in ("A", "SRV"):
                ask("dns", a, f"{name}.query.consul", t, note=note)
            for what in ("execute", "explain"):
                got = http(ip, "GET", f"/v1/query/{name}/{what}", ok=False)
                if isinstance(got, dict):
                    got = got["Service"] if what == "execute" else {"Name": got["Query"]["Name"], "Service": got["Query"]["Service"]["Service"]}
                print(json.dumps({"case": what, "note": note, "name": name, "reply": got}))

    def listed(note):
        print(json.dumps({"case": "list", "note": note, "names": sorted(q["Name"] for q in http(ip, "GET", "/v1/query"))}))

    create("My-Q", "mixed")
    create("web-pq", "web")
    look("My-Q and web-pq", "My-Q", "my-q", "MY-Q", "web-pq", "WEB-PQ", "Web-Pq")
    create("My-Q", "other")
    create("my-q", "lower")
    create("MY-Q", "other")
    create("WEB-PQ", "upper-first")
    listed("after the creates")
    look("after the creates", "My-Q", "my-q", "MY-Q", "web-pq", "WEB-PQ")
    # an update that changes nothing but the case, and one that takes the name of another query in another case
    for note, qid, name, svc in (("rename web-pq to Web-PQ", ids["web-pq"], "Web-PQ", "web"), ("rename Web-PQ to MY-q", ids["web-pq"], "MY-q", "web")):
        got = http(ip, "PUT", f"/v1/query/{qid}", {"Name": name, "Service": {"Service": svc}}, ok=False)
        print(json.dumps({"case": "update", "note": note, "reply": got}))
    listed("after the updates")
    look("after the updates", "web-pq", "WEB-PQ", "my-q")


def f19():
    """a_record_limit = 3 with and without enable_truncate: how many records, and TC, over each transport."""
    ips = list(IPS.values())
    for i in range(10):
        reg(ips, f"t-{i:02}", f"10.9.19.{i + 10}", "ten")
        reg(ips, f"x-{i:02}", f"fd00::19:{i + 10}", "tenv6")
        reg(ips, f"d-{i:02}", f"10.9.20.{i + 10}", {"Service": "two-addresses", "Address": f"10.9.21.{i % 2 + 1}", "Port": 80 + i})
        if i < 4:
            reg(ips, f"f-{i:02}", f"10.9.22.{i + 10}", "four")
        if i < 3:
            reg(ips, f"h-{i:02}", f"10.9.23.{i + 10}", "three")
    for ip in ips:
        http(ip, "POST", "/v1/query", {"Name": "ten-pq", "Service": {"Service": "ten"}})
    for a in IPS:
        for name, types in (("ten.service", ("A", "AAAA", "ANY", "TXT", "SRV")), ("tenv6.service", ("A", "AAAA", "ANY", "SRV")), ("ten-pq.query", ("A", "ANY", "SRV")),
                            ("four.service", ("A", "ANY", "SRV")), ("three.service", ("A", "ANY", "SRV")), ("two-addresses.service", ("A", "ANY"))):
            for t in types:
                for proto, edns, note in (("tcp", None, ""), ("tcp", opt(4096), "edns=4096"), ("udp", None, ""), ("udp", opt(512), "edns=512"), ("udp", opt(4096), "edns=4096")):
                    ask("truncate", a, f"{name}.consul", t, proto, edns, subset=True, note=note)


NO_WAIT = ("odd", "f15_odd", "f15_warning", "f15_lost", "f17", "resolver","f5_lost", "f5_restarted", "own_addresses", "f7_from")  # cases whose agents may have no leader or may not run


def f1b():
    """The same cut, by number of instances: which answers come whole, and what a cut one keeps."""
    ips, a = list(IPS.values()), list(IPS)
    for n in range(1, 21):
        for q in (3, 13, 23, 33, 43, 53, 63):
            svc = f"q{n:02}".ljust(q, "x")
            for i in range(n):
                reg(ips, f"c{i:02}", f"10.13.0.{i + 1}", {"ID": svc, "Service": svc, "Port": 80})
            for x in a:
                ask("a-by-n", x, f"{svc}.service.consul", "A", subset=True)
    for n in range(1, 13):
        for ln in (4, 10, 20, 30, 40, 50, 63):
            svc = f"v{n:02}{ln:02}"
            for i in range(n):
                reg(ips, f"v{n:02}{i:02}{ln:02}".ljust(ln, "x")[-ln:] if ln > 6 else f"{n:x}{i:x}{ln:02}", f"10.14.{n}.{ln + i + 1}", svc)
            for x in a:
                ask("srv-by-n", x, f"{svc}.service.consul", "SRV", subset=True)
    for ln in range(6, 64):
        svc = f"w{ln:02}"
        for i in range(12):
            reg(ips, f"w{ln:02}{i:02}".ljust(ln, "x"), f"10.15.{ln}.{i + 1}", svc)
        for x in a:
            ask("srv-by-name", x, f"{svc}.service.consul", "SRV", subset=True)
    for size in (5, 30, 60, 100):
        for n in range(1, 21):
            reg(ips, f"t{size}-{n:02}", "10.16.0.1", None, NodeMeta={f"k{i:02}": "v" * size for i in range(n)})
            for x in a:
                ask("txt-by-n", x, f"t{size}-{n:02}.node.consul", "TXT", subset=True)
                ask("txt-by-n", x, f"t{size}-{n:02}.node.consul", "ANY", subset=True)


def glue(d):
    """SRV: whether the additional section has an address for each target, and only for those."""
    targets = {r["rdata"]["target"] for r in d["answer"] if r["type"] == "SRV"}
    return targets == {r["name"] for r in d["additional"] if r["type"] in ("A", "AAAA")}


def f1c():
    """The exact limits, and metadata in the additional section."""
    ips, a = list(IPS.values()), list(IPS)
    # n TXT records of one node: n <= 8 is measured on the wire, more without compression. Every size around the limits.
    for n, sizes in ((5, range(76, 84)), (9, range(38, 62))):
        for ln in range(8, 14):
            for v in sizes:
                node = f"x{n}{ln:02}{v:02}".ljust(ln, "x")
                reg(ips, node, "10.17.0.1", None, NodeMeta={f"k{i:02}": "v" * v for i in range(n)})
                ask("exact-txt", a[0], f"{node}.node.consul", "TXT", subset=True)
    # A and SRV above eight instances
    for q in range(20, 64):
        svc = f"y{q}".ljust(q, "y")
        for i in range(9):
            reg(ips, f"y{i}", f"10.18.0.{i + 1}", {"ID": svc, "Service": svc, "Port": 80})
        ask("exact-a", a[0], f"{svc}.service.consul", "A", subset=True)
        ask("exact-srv", a[0], f"{svc}.service.consul", "SRV", subset=True)
    # Instances on nodes with metadata
    for pairs, v in ((1, 20), (1, 100), (2, 100), (3, 200), (1, 251), (1, 252)):
        for n in (1, 2, 3, 4, 5, 8, 9):
            svc = f"z{pairs}x{v}-{n}"
            for i in range(n):
                reg(ips, f"{svc}-{i}", f"10.19.{v}.{n * 10 + i}", svc, NodeMeta={f"k{j}": "v" * v for j in range(pairs)})
            for x in a:
                for proto in ("udp", "tcp"):
                    r = ask("srv-meta", x, f"{svc}.service.consul", "SRV", proto, subset=True)
                    if not isinstance(r, Exception):
                        print(json.dumps({"case": "srv-meta-glue", "agent": x, "query": f"{svc} {proto}", "glue": glue(decode(r))}))
        for x in a:
            for t in ("A", "TXT", "SRV"):
                ask("node-meta", x, f"z{pairs}x{v}-1-0.node.consul", t, subset=True)
            ask("node-meta", x, f"z{pairs}x{v}-1-0.node.consul", "TXT", "tcp", subset=True)


def f1d():
    """SRV with metadata: at which size of the whole the TXT records go, and at which an answer goes too."""
    ips, a = list(IPS.values()), list(IPS)
    for n, sizes in ((2, range(60, 256, 3)), (3, range(20, 200, 2)), (4, range(10, 130, 2)), (5, range(4, 80)), (7, range(0, 40))):
        for v in sizes:
            svc = f"u{n}x{v:03}"
            for i in range(n):
                reg(ips, f"{svc}-{i}", f"10.20.{v}.{n * 10 + i}", svc, NodeMeta={"k": "v" * v})
            ask("srv-meta-size", a[0], f"{svc}.service.consul", "SRV", subset=True)
            ask("srv-meta-size", a[0], f"{svc}.service.consul", "SRV", "tcp", subset=True)
    for extra in range(16):
        svc = "u3x" + "s" * extra
        for i in range(3):
            reg(ips, f"uu{extra:02}-{i}", f"10.21.{extra}.{i + 1}", svc, NodeMeta={"k": "v" * 116})
        ask("srv-meta-size", a[0], f"{svc}.service.consul", "SRV", subset=True)
        ask("srv-meta-size", a[0], f"{svc}.service.consul", "SRV", "tcp", subset=True)


# ---- R1 to R9: more on recursors

def odd():
    """A resolver as resolver(), for answers that are not in order. Logs the whole query, its ID as 0."""
    import threading
    me = int(list(IPS)[0])
    port = int(os.environ.get("PORT", 53))
    lock = threading.Lock()

    def answers(m, proto):
        """The replies to send: (bytes, from the usual socket)."""
        name, off = dec_name(m, 12)
        t, c = struct.unpack(">HH", m[off:off + 4])
        d = decode(m)
        with lock:
            print(json.dumps({"case": "odd-got", "resolver": me, "proto": proto, "query": f"{name} {NAMES.get(t, t)} class {c}", "hex": "0000" + m[2:].hex(),
                              "opt": [[x["udp_size"], x["ext_rcode_flags"], x["rdata"]] for x in d["additional"]], **{k: d[k] for k in ("opcode", "rd", "ad", "cd", "z")}}), flush=True)
        do = name.split(".")[0].lower()
        if do.startswith("1") and not name.endswith("arpa."):
            do = do[1:] if me == 1 else "ok"
        if do == "slow":
            return []
        if do == "garbage":
            return [(m[:2] + b"\x81\x80\0", True)]
        code = int(do[2:]) if re.fullmatch(r"rc\d+", do) else 2 if do in ("servfail", "noqfail") else 0
        a = lambda n: enc_name(n) + struct.pack(">HHIH", 1, 1, 77, 4) + bytes([10, 60, 0, me])
        rrs, ar = [], []
        if do == "alias":
            rrs = [enc_name(name) + struct.pack(">HHIH", 5, 1, 88, len(enc_name("ok.alias.test"))) + enc_name("ok.alias.test"), a("ok.alias.test")]
        elif re.fullmatch(r"big\d+", do):  # so many bytes at most, without TC
            rrs = [b"\xc0\x0c" + struct.pack(">HHIHBBH", 1, 1, 77, 4, 10, 60, i) for i in range((int(do[3:]) - off - 4) // 16)]
        elif code == 0 and not (do == "tc" and proto == "udp"):
            data = {1: bytes([10, 60, 0, me]), 255: bytes([10, 60, 0, me]), 28: b"\xfd" + bytes(14) + bytes([me]), 12: enc_name(f"from.resolver-{me}"), 16: b"\x0bfrom-the-rr"}.get(t)
            if data:
                rrs = [enc_name(name) + struct.pack(">HHIH", 1 if t == 255 else t, c, 77, len(data)) + data]
        if code > 15:
            ar = [opt(1232, ext=code >> 4)]
        fl = (0 if do == "qr0" else 0x8000) | (0x1000 if do == "op2" else 0) | 0x0080 | struct.unpack(">H", m[2:4])[0] & 0x0110 | (0x0200 if do == "tc" and proto == "udp" else 0) | code & 15
        q = m[12:off + 4]
        if do == "otherq":
            q = enc_name("other.test") + q[-4:]
        if do == "othertype":
            q = q[:-4] + struct.pack(">HH", 16, 1)
        if do == "upper":
            q = enc_name(name.upper()) + q[-4:]
        if do in ("noq", "noqfail"):
            q = b""
        good = m[:2] + struct.pack(">HHHHH", fl, 1 if q else 0, len(rrs), 0, len(ar)) + q + b"".join(rrs + ar)
        bad = bytes([m[0], m[1] ^ 1]) + good[2:]
        if do == "cut":
            good = good[:-3]
        return {"badid": [(bad, True)], "badidfirst": [(bad, True), (good, True)], "otherport": [(good, False)], "twice": [(good, True)] * 2}.get(do, [(good, True)])

    def tcp():
        srv = socket.create_server(("::", port), family=socket.AF_INET6, dualstack_ipv6=True)
        while True:
            c, _ = srv.accept()

            def one(c=c):
                try:
                    while True:
                        for r, _ in answers(read_tcp(c), "tcp"):
                            c.sendall(struct.pack(">H", len(r)) + r)
                except (OSError, EOFError, struct.error):
                    c.close()
            threading.Thread(target=one, daemon=True).start()
    threading.Thread(target=tcp, daemon=True).start()
    s, other = (socket.socket(socket.AF_INET6, socket.SOCK_DGRAM) for _ in range(2))
    s.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
    other.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
    s.bind(("::", port))
    while True:
        m, frm = s.recvfrom(65535)
        for r, usual in answers(m, "udp"):
            (s if usual else other).sendto(r, frm)


def r1():
    a = list(IPS)[0]
    ecs, cookie = struct.pack(">HHHBB", 8, 7, 1, 24, 0) + bytes([10, 1, 2]), struct.pack(">HH", 10, 8) + b"clientck"
    kinds = {"none": None, **{f"size={n}": opt(n) for n in (0, 100, 511, 512, 513, 1232, 4096, 4097, 8192, 65535)}, "do": opt(1232, flags=0x8000), "z-flags": opt(1232, flags=0x4001),
             "client-subnet": opt(1232, options=ecs), "cookie": opt(1232, options=cookie), "option-65001": opt(1232, options=struct.pack(">HH", 65001, 2) + b"xy"), "version=1": opt(1232, version=1)}
    for proto in ("udp", "tcp"):
        for do in ("ok", "servfail"):
            for note, o in kinds.items():
                timed(a, f"{do}.{note.replace('=', '-')}.{proto}.test", "A", proto, o, note)
    for note, bits in (("cd", 0x0110), ("ad", 0x0120), ("z", 0x0140), ("aa-tc-ra", 0x0780), ("rcode=5", 0x0105)):
        for do in ("ok", "servfail"):
            q = query(f"{do}.{note.replace('=', '-')}.test", "A")
            timed(a, f"{do}.{note.replace('=', '-')}.test", "A", raw=q[:2] + struct.pack(">H", bits) + q[4:], note=note)
    timed(a, "oK.CaSe.tEsT", "A")
    q = query("ok.two-opt.test", "A")
    timed(a, "ok.two-opt.test", "A", raw=q[:10] + struct.pack(">H", 2) + q[12:] + opt(4096) + opt(1232), note="two OPT")
    timed(a, "ok.trailing.test", "A", raw=query("ok.trailing.test", "A") + b"x" * 20, note="20 bytes behind")


def r2():
    a = list(IPS)[0]
    for proto in ("udp", "tcp"):
        for n, c in (("CH", 3), ("HS", 4), ("NONE", 254), ("ANY", 255), ("0", 0), ("2", 2)):
            timed(a, f"ok.class-{n.lower()}.test", "A", proto, raw=query(f"ok.class-{n.lower()}.test", "A", cls=c), note=f"class {n}")
        timed(a, "version.bind", "TXT", proto, raw=query("version.bind", "TXT", cls=3), note="class CH")
        for t in (251, 252, 253, 254, 255, 0, 41, 249, 250):
            timed(a, f"ok.type-{t}.test", t, proto)
        for op in (1, 2, 4, 5):
            timed(a, f"ok.opcode-{op}.test", "A", proto, raw=query(f"ok.opcode-{op}.test", "A", op=op), note=f"opcode {op}")


def r3():
    a = list(IPS)[0]
    for proto in ("udp", "tcp"):
        for do in ("badid", "badidfirst", "otherq", "othertype", "noq", "noqfail", "upper", "otherport", "qr0", "op2", "garbage", "cut", "twice", *(f"rc{n}" for n in (1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 15, 16, 23))):
            if proto == "udp" or do != "otherport":
                timed(a, f"1{do}.{proto}.test", "A", proto)
                timed(a, f"{do}.{proto}.test", "A", proto)
        for size in (512, 513, 1200, 1300, 4096, 4097, 9000):
            for edns in (None, 1232, 4096, 65535):
                timed(a, f"big{size}.edns-{edns}.{proto}.test", "A", proto, edns and opt(edns), note=f"edns={edns}")
    timed(a, "big60000.tcp.test", "A", "tcp")


def r4():
    for a in IPS:
        for proto in ("udp", "tcp"):
            for i in range(3):
                timed(a, f"ok.{a}-{i}-{proto}.test", "A", proto)


def r5():
    a, ips = list(IPS)[0], list(IPS.values())
    for n in ("ok", "tc", "alias", "nx"):
        reg(ips, f"h-{n}", f"{'rc3' if n == 'nx' else n}.node.test", f"s-{n}")
        http(ips[0], "POST", "/v1/query", {"Name": f"q-{n}", "Service": {"Service": f"s-{n}"}})
    for i, h in enumerate(("ok.m1.test", "ok.m2.test", "ok.m2.test", "rc3.m3.test", "alias.m4.test", "web-1.node.consul")):
        reg(ips, f"m-{i}", f"10.9.1.{i}", {"Service": "multi", "Port": 80 + i, "Address": h})
    reg(ips, "web-1", "10.9.0.1", "web")
    for i in range(3):  # each is answered by the second resolver after 2 s
        reg(ips, f"slow-{i}", f"10.9.3.{i}", {"Service": "slow", "Port": 80 + i, "Address": f"1slow.y{i}.test"})
    for i in range(12):
        reg(ips, f"many-{i}", f"10.9.2.{i}", {"Service": "many", "Port": 80 + i, "Address": f"ok.x{i:02}.test"})
    for proto in ("udp", "tcp"):
        for n in ("ok", "tc", "alias", "nx"):
            for t in ("A", "SRV") if n != "ok" else ("A", "AAAA", "SRV", "TXT", "NS", "SOA", "PTR", 15, 65, "ANY"):
                for name in (f"h-{n}.node.consul", f"s-{n}.service.consul", f"q-{n}.query.consul"):
                    timed(a, name, t, proto)
    for proto in ("udp", "tcp"):
        timed(a, "multi.service.consul", "SRV", proto, opt(4096), note="edns=4096")
        timed(a, "many.service.consul", "SRV", proto, opt(4096), note="edns=4096")
        timed(a, "slow.service.consul", "SRV", proto, opt(4096), note="edns=4096")
    timed(a, "h-ok.node.consul", "A", rd=False, note="rd0")
    timed(a, "s-ok.service.consul", "SRV", rd=False, note="rd0")
    timed(a, "h-ok.node.consul", "A", edns=opt(1232, flags=0x8000), note="edns=1232 do")


def r6():
    for a in IPS:
        c = http(IPS[a], "GET", "/v1/agent/self")["DebugConfig"]
        print(json.dumps({"case": "config", "agent": a, **{k: v for k, v in c.items() if "ecursor" in k}}, sort_keys=True))
        timed(a, f"ok.{a}.test", "A")
        timed(a, f"ok.{a}-tcp.test", "A", "tcp")
        timed(a, f"servfail.{a}.test", "A")
        if a.startswith("timeout"):
            timed(a, f"1slow.{a}.test", "A")
            timed(a, f"slow.{a}-tcp.test", "A", "tcp")


def r7():
    a = list(IPS)[0]
    reg([IPS[a]], "web-1", "10.9.0.1", {"Service": "web", "Port": 80, "Address": "10.9.0.2"})
    reg([IPS[a]], "web-6", "fd00::1")
    v6 = lambda s: ".".join(reversed(socket.inet_pton(socket.AF_INET6, s).hex())) + ".ip6.arpa"
    for name in ("9.9.9.9.in-addr.arpa", "1.0.9.10.in-addr.arpa", "2.0.9.10.in-addr.arpa", v6("fd00::9"), v6("fd00::1")):
        for t in ("PTR", "A", "TXT", "SOA", "NS", "ANY", "SRV", 65):
            timed(a, name, t)
    for name in ("9.10.in-addr.arpa", "10.in-addr.arpa", "in-addr.arpa", "arpa", "1.1.0.9.10.in-addr.arpa", "x.0.9.10.in-addr.arpa", "300.0.9.10.in-addr.arpa", "01.0.9.10.in-addr.arpa",
                 "0-127.0.9.10.in-addr.arpa", "0.d.f.ip6.arpa", "ip6.arpa", "1.0.9.10.IN-ADDR.ARPA", "9.9.9.9.In-Addr.Arpa"):
        for t in ("PTR", "NS"):
            timed(a, name, t)
    timed(a, "9.9.9.9.in-addr.arpa", "PTR", "tcp")


def r9():
    reg(list(IPS.values()), "web-1", "10.9.0.1", "web")
    for a in IPS:
        for name, t, proto in (("web-1.node.consul", "A", "udp"), (f"x.{a}.test", "A", "udp"), (f"y.{a}.test", "A", "tcp"), ("9.9.9.9.in-addr.arpa", "PTR", "udp"), ("web-1.node.consul", "A", "udp")):
            timed(a, name, t, proto)
            time.sleep(3)


# ---- the comparison of two runs

def norm(line):
    r = json.loads(line)
    r.pop("response_hex", None)
    r.pop("last_response_hex", None)
    if r.get("subset") and r["case"] == "queries":  # setup.sh's names big-1 to big-20 differ in length
        del r["wire"], r["uncompressed"]
    if isinstance(r.get("seconds"), int) and r["seconds"] > 4:
        r["seconds"] = "some"  # the agent's waits have a random part
    if r["case"] == "recurse":  # which recursor answers with the strategy random; an unreachable one fails after 1 to 2 s over TCP
        if r["agent"] in ("self", "ping") and r["seconds"] <= 2:  # a recursor that asks back
            r["seconds"] = 2
        if r["agent"] == "random":
            r.pop("seconds")
            r = json.loads(re.sub(r"10\.60\.0\.[12]|fd00::[12]\b", "<recursor>", json.dumps(r)))
        elif ".dead-tcp" in r["query"]:
            r.pop("seconds")
        else:
            r["seconds"] = round(r["seconds"] * 2) / 2
    if r["case"] == "resolver-got" and "arpa" in r["name"]:  # all agents ask the same name, one of them at random
        r.pop("times")
    if r["case"] == "config":  # the link-local address of the container
        r["DNSRecursors"] = [re.sub("^fe80:.*", "fe80:", x) for x in r["DNSRecursors"]]
    if r["case"] == "loop-log":  # how often a question went round
        r["lines"] = {k: v > 100 for k, v in r["lines"].items()}
    if r["case"].endswith("-health"):  # a dead server is critical until the leader removes it
        r["consul"] = [x for x in r["consul"] if x[1] != ["critical"]]
    if r["case"] == "start":  # the ports of clients
        r["log"] = sorted({re.sub(r"client=\S+|:\d+->", "", x) for x in r["log"]})
    for sec in ("answer", "authority", "additional"):
        if "decoded" in r:
            r["decoded"][sec].sort(key=lambda x: json.dumps(x, sort_keys=True))
    return re.sub(r'"serial": \d+', '"serial": 0', json.dumps(r, sort_keys=True))


def compare(one, two):
    a, b = ([norm(x) for x in open(f)] for f in (one, two))
    diff = [(x, y) for x, y in zip(a, b) if x != y]
    for x, y in diff[:20]:
        print("differs:", x[:900], "\n    and:", y[:900])
    name = os.path.basename(one)
    if diff or len(a) != len(b) or not a:
        raise SystemExit(f"{name}: {len(diff)} of {len(a)} lines differ ({len(b)} in the other run)")
    print(f"{name}: both runs agree, {len(a)} lines")


if sys.argv[1] == "compare":
    compare(*sys.argv[2:])
else:
    IPS = dict(x.split("=") for x in sys.argv[2:])
    if sys.argv[1] not in NO_WAIT:
        for ip in IPS.values():
            ready(ip)
    globals()[sys.argv[1]]()
