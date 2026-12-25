#!/usr/bin/env python3
"""M5 task 1 probe (docs/protocol/http-api.md section 9): what a Consul 2.1.1 server agent answers over HTTP. Black box,
Python standard library, raw sockets, so that paths and headers go out and are shown byte for byte.

usage: probe.py ITEM [ARGS]     items: the functions registered with @item; the network prefix comes from $P

Each answer is printed as its status, its headers as sent (without Date) and its body; a run of 20 or more equal
characters is printed as <c*N>, a Raft index as N.
"""
import json
import os
import re
import socket
import ssl
import sys
import threading
import time

sys.path.insert(0, "/probe")
P = os.environ["P"]
S1 = f"{P}.11"
ITEMS = {}


def item(f):
    ITEMS[f.__name__.replace("_", "-")] = f
    return f


def short(s, limit=600):
    s = re.sub(r"(.)\1{19,}", lambda m: f"<{m[1]}*{len(m[0])}>", s, flags=re.S)
    s = re.sub(r'(Index":)\d+', r"\1N", s)
    return s if len(s) <= limit else f"{s[:limit]}... ({len(s)} chars)"


class Resp:
    """One HTTP/1.1 answer, read by Content-Length, by chunks or to the end of the connection."""

    def __init__(self, sock, method="GET"):
        self.buf, self.sock = b"", sock
        self.closed = False
        while b"\r\n\r\n" not in self.buf:
            if not self._more():
                self.status, self.headers, self.body = f"no answer, connection closed, {self.buf!r}", [], b""
                return
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        lines = head.decode("latin-1").split("\r\n")
        self.status = lines[0]
        self.headers = [h for h in lines[1:]]
        cl, te = self.get("Content-Length"), self.get("Transfer-Encoding")
        code = self.status.split(" ")[1]
        if method == "HEAD" or code in ("204", "304") or code[0] == "1":
            self.body = b""
        elif te == "chunked":
            self.body = b""
            while True:
                n = int(self._line(), 16)
                self.body += self._take(n)
                self._line()
                if n == 0:
                    break
        elif cl is not None:
            self.body = self._take(int(cl))
        else:
            while self._more():
                pass
            self.body = self.buf

    def _more(self):
        try:
            d = self.sock.recv(65536)
        except ConnectionResetError:
            d = b""
        self.buf += d
        self.closed = not d
        return bool(d)

    def _line(self):
        while b"\r\n" not in self.buf:
            if not self._more():
                raise EOFError(self.buf)
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _take(self, n):
        while len(self.buf) < n:
            if not self._more():
                raise EOFError(f"{len(self.buf)} of {n}")
        d, self.buf = self.buf[:n], self.buf[n:]
        return d

    def get(self, name):
        for h in self.headers:
            k, _, v = h.partition(": ")
            if k.lower() == name.lower():
                return v
        return None

    def code(self):
        return self.status.split(" ")[1] if self.status.startswith("HTTP/") else self.status


def raw(method, path, body=None, headers=(), host=S1, port=8500, timeout=30, hosthdr=None, sock=None):
    """Sends one request exactly as given. path: str (latin-1) or bytes; headers: ["K: v", ...]."""
    if isinstance(path, str):
        path = path.encode("latin-1")
    if isinstance(body, str):
        body = body.encode()
    if isinstance(body, (dict, list)):
        body = json.dumps(body).encode()
    lines = [method.encode() + b" " + path + b" HTTP/1.1"]
    if hosthdr != "":
        lines.append(f"Host: {hosthdr or f'{host}:{port}'}".encode())
    lines += [h.encode("latin-1") for h in headers]
    if body is not None:
        lines.append(f"Content-Length: {len(body)}".encode())
    own = sock is None
    if own:
        sock = socket.create_connection((host, port), timeout)
    sock.settimeout(timeout)
    try:
        sock.sendall(b"\r\n".join(lines) + b"\r\n\r\n" + (body or b""))
    except (BrokenPipeError, ConnectionResetError):
        pass  # answered before the whole body was read
    r = Resp(sock, method)
    if own:
        sock.close()
    return r


def show(label, r, headers=True, limit=600):
    print(f"--- {label}")
    print(f"    {r.status}")
    if headers:
        for h in r.headers:
            if not h.startswith("Date: "):
                print(f"    {re.sub(r'(X-Consul-Index: )[0-9]+', r'\g<1>N', h)}")
    print(f"    body {len(r.body)}: {short(r.body.decode('utf-8', 'backslashreplace'), limit)!r}")
    return r


def put(path, body, want="200", **kw):
    r = raw("PUT", path, body, **kw)
    if r.code() != want:
        print(f"!!! setup PUT {path}: {r.status} {r.body[:300]!r}")
    return r


# ---- F4 --------------------------------------------------------------------------------------------------------
def enc_line(label, r):
    keep = ("content-encoding", "content-type", "content-length", "vary", "transfer-encoding")
    hs = "; ".join(h for h in r.headers if h.split(":")[0].lower() in keep)
    n = ""
    if r.get("Content-Encoding") == "gzip":
        import gzip

        n = f", {len(gzip.decompress(r.body))} decoded, gzip header {r.body[:10].hex()}"
    elif r.get("Content-Encoding"):
        n = f", first bytes {r.body[:8].hex()}"
    print(f"{label:58} {r.code()} body {len(r.body)}{n} | {hs}")


def json_kv(size):
    """Path of a KV entry whose JSON answer has exactly `size` bytes (the key's length makes up the rest)."""
    base = len(raw("GET", "/v1/kv/j/k").body) - len(raw("GET", "/v1/kv/j/k?raw").body) // 3 * 4
    v = max(0, (size - base) // 4 * 3 - 30)
    for pad in range(1, 60):
        k = "j/" + "k" * pad
        put(f"/v1/kv/{k}", b"\x01\x99\x5c" * (v // 3))
        n = len(raw("GET", f"/v1/kv/{k}").body)
        if n == size:
            return f"/v1/kv/{k}"
        if n < size and size - n < 50 and pad == 1:
            continue
    raise SystemExit(f"no key gives {size}")


@item
def f4():
    gz = ["Accept-Encoding: gzip"]
    print("== text/plain, ?raw of a KV value of N bytes, Accept-Encoding: gzip")
    for n in (0, 1, 100, 1000, 1399, 1400, 1401, 1500, 10000, 100000):
        put(f"/v1/kv/raw/{n}", b"a" * n)
        enc_line(f"GET ?raw {n}", raw("GET", f"/v1/kv/raw/{n}?raw", headers=gz))
    print("== the smallest compressed ?raw body (bisected)")
    lo, hi = 0, 10000
    while hi - lo > 1:
        m = (lo + hi) // 2
        put("/v1/kv/raw/b", b"a" * m)
        lo, hi = (lo, m) if raw("GET", "/v1/kv/raw/b?raw", headers=gz).get("Content-Encoding") else (m, hi)
    print(f"not compressed at {lo}, compressed at {hi}")
    print("== ?raw with a value that does not compress (bytes of a counter hash)")
    import hashlib

    noise = b"".join(hashlib.sha256(str(i).encode()).digest() for i in range(400))
    for n in (1000, 1500, 10000):
        put(f"/v1/kv/noise/{n}", noise[:n])
        enc_line(f"GET ?raw noise {n}", raw("GET", f"/v1/kv/noise/{n}?raw", headers=gz))
    print("== JSON of exactly N bytes")
    put("/v1/kv/j/k", "vvv")
    for n in (1000, 1023, 1024, 1025, 1399, 1400, 1401, 1500, 10000):
        enc_line(f"GET kv JSON {n}", raw("GET", json_kv(n), headers=gz))
    enc_line("PUT kv (true)", raw("PUT", "/v1/kv/j/k", b"v", headers=gz))
    enc_line("GET /v1/catalog/datacenters", raw("GET", "/v1/catalog/datacenters", headers=gz))
    enc_line("GET /v1/agent/self", raw("GET", "/v1/agent/self", headers=gz))
    enc_line("GET /v1/agent/self?pretty", raw("GET", "/v1/agent/self?pretty", headers=gz))
    enc_line("GET /v1/snapshot", raw("GET", "/v1/snapshot", headers=gz))
    enc_line("GET /v1/snapshot, no Accept-Encoding", raw("GET", "/v1/snapshot"))
    print("== what a request without the header gets")
    for p in ("raw/1500?raw", "raw/10000?raw"):
        enc_line(f"GET {p}, no Accept-Encoding", raw("GET", f"/v1/kv/{p}"))
    enc_line("GET /v1/agent/self, no Accept-Encoding", raw("GET", "/v1/agent/self"))
    print("== Accept-Encoding values, 10000 byte ?raw body")
    for v in ("gzip", "GZIP", "x-gzip", "deflate", "br", "zstd", "identity", "*", "*;q=0", "gzip;q=0", "gzip;q=0.0", "gzip;q=0.000",
              "gzip;q=0.001", "gzip;q=1", "gzip; q=0.5", "gzip;q=1.5", "gzip;q=-1", "gzip;q=abc", "gzip;q=", "gzip;level=1", "deflate, gzip",
              "gzip, deflate, br", "gzip;q=0, *", "gzip;q=0.1, identity;q=1", "identity;q=0", "gzip;q=0, identity;q=0", "",
              "gzip,", "  gzip  "):
        enc_line(f"Accept-Encoding: {v!r}", raw("GET", "/v1/kv/raw/10000?raw", headers=[f"Accept-Encoding: {v}"]))
    enc_line("two header lines, deflate and gzip", raw("GET", "/v1/kv/raw/10000?raw", headers=["Accept-Encoding: deflate"] + gz))
    print("== errors, Accept-Encoding: gzip; the long ID is echoed in the text")
    for n in (10, 1000, 1300, 1400, 1500, 5000):
        enc_line(f"404 check pass, ID of {n}", raw("PUT", f"/v1/agent/check/pass/{'i' * n}", headers=gz))
    enc_line("404 unknown path", raw("GET", "/v1/nope", headers=gz))
    enc_line("404 unknown path of 5000", raw("GET", "/v1/" + "n" * 5000, headers=gz))
    enc_line("404 KV read", raw("GET", "/v1/kv/none", headers=gz))
    enc_line("405", raw("POST", "/v1/kv/none", headers=gz))
    enc_line("400 ?wait=abc", raw("GET", "/v1/kv/none?wait=abc", headers=gz))
    enc_line("500 session list, bad filter of 5000", raw("GET", "/v1/catalog/nodes?filter=" + "n" * 5000, headers=gz))
    enc_line("409 txn, key of 5000", raw("PUT", "/v1/txn", [{"KV": {"Verb": "get", "Key": "k" * 5000}}], headers=gz))
    enc_line("409 txn, short", raw("PUT", "/v1/txn", [{"KV": {"Verb": "get", "Key": "k"}}], headers=gz))
    enc_line("413 kv", raw("PUT", "/v1/kv/big", b"a" * 524289, headers=gz))
    enc_line("GET /", raw("GET", "/", headers=gz))
    enc_line("HEAD kv", raw("HEAD", "/v1/kv/raw/10000", headers=gz))
    enc_line("OPTIONS kv", raw("OPTIONS", "/v1/kv/raw/10000", headers=gz))
    print("== Content-Length or chunked, no Accept-Encoding")
    for n in (2047, 2048, 2049):
        enc_line(f"GET kv JSON {n}", raw("GET", json_kv(n)))
    for n in (2047, 2048, 2049):
        enc_line(f"404 check pass, text of {n}", raw("PUT", f"/v1/agent/check/pass/{'i' * (n - 76)}"))
    print("== the same for a compressed body: noise of N bytes, ?raw, gzip")
    for n in (2018, 2019, 2020, 2021, 2022):
        put("/v1/kv/noise/n", noise[:n])
        enc_line(f"GET ?raw noise {n}", raw("GET", "/v1/kv/noise/n?raw", headers=gz))
    print("== whole answers")
    show("GET ?raw 10000, gzip", raw("GET", "/v1/kv/raw/10000?raw", headers=gz), limit=40)
    show("GET ?raw 1000, gzip", raw("GET", "/v1/kv/raw/1000?raw", headers=gz), limit=40)
    show("404 of 5000, gzip", raw("PUT", f"/v1/agent/check/pass/{'i' * 5000}", headers=gz), limit=40)
    show("blocking read, gzip, wait=1s", raw("GET", "/v1/kv/raw/10000?raw&wait=1s&index=" + raw("GET", "/v1/kv/raw/10000").get("X-Consul-Index"), headers=gz), limit=40)


# ---- F13 -------------------------------------------------------------------------------------------------------
def keys(prefix=""):
    r = raw("GET", f"/v1/kv/{prefix}?keys")
    return ascii(r.body.decode()) if r.code() == "200" else r.code()


@item
def f13():
    paths = [b"a%2Fb", b"a%2fb", b"/a", b"a//b", b"a/../b", b"../b", b"..", b"a/./b", b"a/", b"a/b/", b"a/..", b"a%20b", b"a b", b"a+b", b"a%2Bb",
             b"%ff", b"a%ffb", b"\xff", b"%c3%a9", b"\xc3\xa9", b"a%0Ab", b"a%00b", b"a%09b", b"a%7Fb", b"a%1Fb", b"%C2%85", b"%E2%80%8B",
             b"%C2%A0", b"%F0%9F%98%80", b"a%252Fb", b"a%2E%2E%2Fb", b"%2E%2E/b", b"a%2F%2E%2E%2Fb", b"a%2F%2E%2Fb", b"a%2F%2Fb", b"a%2F%2F", b"a%2F%2E%2E%2F%2E%2E%2Fb",
             b"a/%2E%2E", b"a/b/%2E%2E", b"a%2F%2E%2E%2Fb%2F", b"%2E%2E", b"%2E", b"%2E/a", b"..a", b"a/..b", b"...", b"%2F%2E%2E%2Fb", b"/a%2Fb", b"%2F", b"%2Fa", b"a%zzb", b"a%2", b"a%3Fb", b"a%23b",
             b"a#b", b"a;b", b"a%3Bb", b"a:b@c", b"%61", b"a\"b", b"a%22b", b"a<b", b"a\\b", b"a|b"]
    for p in paths:
        print(f"=== /v1/kv/ + {p!r}")
        for path, m, body in ((p, "PUT", "v"), (p, "GET", None), (p + b"?raw", "GET", None)):
            r = raw(m, b"/v1/kv/" + path, body)
            loc = f" Location {r.get('Location')!r}" if r.get("Location") else ""
            ct = r.get("Content-Type")
            print(f"  {m:6} {'?raw ' if path != p else ''}{r.code()}{loc} {ct} {short(r.body.decode('utf-8', 'backslashreplace'))!r}")
        print(f"  stored keys: {keys()}")
        r = raw("DELETE", b"/v1/kv/" + p)
        loc = f" Location {r.get('Location')!r}" if r.get("Location") else ""
        print(f"  DELETE {r.code()}{loc} {r.get('Content-Type')} {short(r.body.decode('utf-8', 'backslashreplace'))!r}")
        left = keys()
        if left != "404":
            print(f"  left after DELETE: {left}")
            raw("DELETE", "/v1/kv/?recurse")
    print("=== the bytes of a key that is not UTF-8: what else reads /v1/kv/%ff, and the key over RPC (0x04)")
    from rpc_probe import DC, Session, enc

    put("/v1/kv/%ff", "v")
    for p in ("%ff", "%fe", "%EF%BF%BD"):
        r = raw("GET", f"/v1/kv/{p}")
        print(f"  GET {p}: {r.code()} {short(r.body.decode())!r}")
    sess = Session(S1)
    sess.send(sess.open(), enc({"Seq": 1, "ServiceMethod": "KVS.List"}) + enc({"Datacenter": DC, "Key": ""}))
    time.sleep(1)
    reply = b"".join(bytes(b) for b in sess.bufs.values())
    print(f"  KVS.List reply holds a1 ff: {b'Key' + bytes([0xA1, 0xFF]) in reply}, a3 ef bf bd: {bytes([0xA3, 0xEF, 0xBF, 0xBD]) in reply}")
    raw("DELETE", "/v1/kv/?recurse")
    print("=== whole answers")
    show("PUT /v1/kv//a", raw("PUT", "/v1/kv//a", "v"))
    show("GET /v1/kv//a", raw("GET", "/v1/kv//a"))
    show("GET /v1/kv//a?raw&x=1", raw("GET", "/v1/kv//a?raw&x=1"))
    show("GET /v1/kv/a%0Ab", raw("GET", "/v1/kv/a%0Ab"))
    show("GET /v1/kv/a%zzb", raw("GET", "/v1/kv/a%zzb"))
    show("GET with a space in the target", raw("GET", "/v1/kv/a b"))
    print("=== the same key in a query string or a txn body")
    show("PUT txn, key with a newline", raw("PUT", "/v1/txn", [{"KV": {"Verb": "set", "Key": "n\nl", "Value": "dg=="}}]), headers=False)
    for k in ("../b", "/a", "a//b", "a/../b", ""):
        show(f"PUT txn, key {k!r}", raw("PUT", "/v1/txn", [{"KV": {"Verb": "set", "Key": k, "Value": "dg=="}}]), headers=False)
    show("GET ?recurse", raw("GET", "/v1/kv/?recurse"), headers=False)
    raw("DELETE", "/v1/kv/?recurse")
    show("GET ?filter with %0A", raw("GET", "/v1/catalog/nodes?filter=%0ANode==%22x%22"), headers=False)
    print("=== paths of other routes")
    for m, p in (("GET", "/v1//kv/a"), ("GET", "//v1/kv/a"), ("GET", "/v1/./kv/a"), ("GET", "/v1/catalog/../kv/a"), ("GET", "/v1/catalog/nodes/"),
                 ("GET", "/v1/catalog/node/"), ("GET", "/v1/catalog/node/.."), ("GET", "/v1/catalog/node/%2E%2E"), ("GET", "/v1/catalog/node/a%2Fb"), ("GET", "/v1/catalog/node/a/b"),
                 ("GET", "/v1/catalog/service/a%0Ab"), ("GET", "/v1/catalog/service/"), ("GET", "/v1/health/service/a%2Fb"), ("GET", "/v1/health/service/a/b"),
                 ("GET", "/v1/session/info/"), ("GET", "/v1/session/info/a%20b"), ("GET", "/v1/%6Bv/a"), ("GET", "/v1/KV/a"), ("PUT", "/v1//kv/a"),
                 ("GET", "http://other.example/v1/status/leader"), ("GET", "/v1/status%2Fleader")):
        r = raw(m, p, "v" if m == "PUT" else None)
        loc = f" Location {r.get('Location')!r}" if r.get("Location") else ""
        print(f"  {m} {p}: {r.code()}{loc} {r.get('Content-Type')} {short(r.body.decode())!r}")


# ---- F19 -------------------------------------------------------------------------------------------------------
@item
def f19():
    def reg(n, check=None, service=None, **more):
        b = {"Node": n, "Address": "192.0.2.1", **more}
        if check is not None:
            b["Check"] = {"Node": n, "CheckID": "c", "Name": "c", "Status": "passing", **check}
        if service is not None:
            b["Service"] = service
        return show(f"PUT register {json.dumps(b)}", raw("PUT", "/v1/catalog/register", b), headers=False)

    def get(path):
        show(f"GET {path}", raw("GET", path), headers=False, limit=6000)

    defs = {
        "d1": {"Interval": "10s", "Timeout": "1s", "HTTP": "http://x"},
        "d2": {"Interval": 10000000000, "Timeout": 1000000000, "HTTP": "http://x"},
        "d3": {},
        "d4": None,
        "d5": {"IntervalDuration": "10s", "TimeoutDuration": "1500ms", "DeregisterCriticalServiceAfterDuration": "90m", "TCP": "h:1"},
        "d6": {"HTTP": "https://x", "TLSServerName": "sn", "TLSSkipVerify": True, "Header": {"B": ["b1", "b2"], "A": ["a"]}, "Method": "POST", "Body": "b",
               "DisableRedirects": True, "TCP": "h:1", "TCPUseTLS": True, "UDP": "h:2", "GRPC": "h:3", "GRPCUseTLS": True, "OSService": "o", "H2PING": "h:4", "H2PingUseTLS": True,
               "Interval": "1m30s", "Timeout": "0.5s", "DeregisterCriticalServiceAfter": "72h", "ScriptArgs": ["a"], "DockerContainerID": "dc", "Shell": "sh",
               "AliasNode": "an", "AliasService": "as", "TTL": "10s", "Unknown": 1},
        "d7": {"Interval": "abc"},
        "d8": {"Interval": ""},
        "d9": {"Header": {}, "Interval": "0s"},
    }
    for n, d in defs.items():
        reg(n, {"Definition": d})
        get(f"/v1/health/node/{n}")
    reg("e1", {"Interval": "10s", "Timeout": "1s", "Type": "http", "ExposedPort": 7, "Notes": "n", "Output": "o", "ServiceTags": ["t"]})
    get("/v1/health/node/e1")
    print("== Type of the answer by the one field of Definition (no Type sent)")
    one = [{"HTTP": "http://x"}, {"TCP": "h:1"}, {"UDP": "h:1"}, {"GRPC": "h:1"}, {"H2PING": "h:1"}, {"OSService": "o"}, {"ScriptArgs": ["a"]}, {"DockerContainerID": "d"},
           {"AliasNode": "a"}, {"AliasService": "a"}, {"TTL": "10s"}, {"HTTP": "http://x", "TCP": "h:1"}, {"HTTP": "http://x", "GRPC": "h:1"},
           {"HTTP": "http://x", "TTL": "10s"}]
    one += [{**d, "Interval": "10s"} for d in one] + [{"HTTP": "http://x", "Timeout": "1s"}, {"TCP": "h:1", "UDP": "h:1", "Interval": "10s"}, {"Interval": "10s"}]
    for i, d in enumerate(one):
        put("/v1/catalog/register", {"Node": f"t{i}", "Address": "192.0.2.1", "Check": {"CheckID": "c", "Name": "c", "Definition": d}})
        c = json.loads(raw("GET", f"/v1/health/node/t{i}").body)[0]
        print(f"  {json.dumps(d)}: Type {c['Type']!r}, Status {c['Status']!r}, Definition {json.dumps(c['Definition'])}")
    put("/v1/catalog/register", {"Node": "t", "Address": "192.0.2.1", "Check": {"CheckID": "c", "Name": "c", "Type": "ttl", "Definition": {"HTTP": "http://x"}}})
    print(f"  Type ttl sent with HTTP: Type {json.loads(raw('GET', '/v1/health/node/t').body)[0]['Type']!r}")
    print("== a definition on a service check: every route that shows it")
    reg("s1", {"ServiceID": "web1", "Definition": defs["d1"]}, {"ID": "web1", "Service": "web", "Port": 80})
    for p in ("health/service/web", "health/checks/web", "health/state/passing?filter=Node==%22s1%22"):
        get(f"/v1/{p}")
    print("== the same through a transaction")
    show("txn check set", raw("PUT", "/v1/txn", [{"Check": {"Verb": "set", "Check": {"Node": "s1", "CheckID": "t", "Name": "t", "Status": "passing", "Definition": defs["d1"]}}},
                                                 {"Check": {"Verb": "get", "Check": {"Node": "s1", "CheckID": "t"}}}]), headers=False, limit=6000)
    get("/v1/health/node/s1")
    print("== absent, null and empty Tags, Meta, Weights, TaggedAddresses, NodeMeta")
    forms = {
        "a-absent": ({}, {}),
        "b-null": ({"NodeMeta": None, "TaggedAddresses": None}, {"Tags": None, "Meta": None, "TaggedAddresses": None, "Weights": None}),
        "c-empty": ({"NodeMeta": {}, "TaggedAddresses": {}}, {"Tags": [], "Meta": {}, "TaggedAddresses": {}, "Weights": {}}),
    }
    for n, (node, svc) in forms.items():
        reg(n, {}, {"Service": n, **svc}, **node)
        for p in (f"catalog/service/{n}", f"catalog/node/{n}", f"catalog/node-services/{n}", f"catalog/nodes?filter=Node==%22{n}%22", f"health/service/{n}",
                  f"health/checks/{n}", f"health/node/{n}"):
            get(f"/v1/{p}")
    get("/v1/catalog/services")
    print("== a node without service and without check")
    reg("only")
    for p in ("catalog/node/only", "catalog/node-services/only", "health/node/only"):
        get(f"/v1/{p}")


# ---- F5 --------------------------------------------------------------------------------------------------------
def connect(port, rcvbuf=None):
    s = socket.socket()
    if rcvbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    s.connect((S1, port))
    if port == 8501:
        ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
        ctx.check_hostname, ctx.verify_mode = False, ssl.CERT_NONE
        s = ctx.wrap_socket(s)
    return s


@item
def f5(limit="1000"):
    limit = float(limit)
    lock, lines = threading.Lock(), []
    for i in range(40):
        put(f"/v1/kv/big/{i}", b"a" * 512000)

    def head(m, p, *more):
        return "\r\n".join([f"{m} {p} HTTP/1.1", "Host: x", *more]).encode()

    END = b"\r\n\r\n"

    def drain(s, t0):
        """Reads to the close of the connection: (seconds since t0, bytes read, the last 5 bytes)."""
        n, last = 0, b""
        s.settimeout(limit)
        while True:
            try:
                d = s.recv(1 << 20)
            except (ConnectionResetError, ssl.SSLError, TimeoutError) as e:
                return time.monotonic() - t0, n, f"{type(e).__name__}"
            if not d:
                return time.monotonic() - t0, n, repr(last)
            n, last = n + len(d), (last + d)[-5:]

    def case(name, port, fn):
        def run():
            try:
                out = fn(port)
            except Exception as e:  # noqa: BLE001 (a probe: say what happened)
                out = f"{type(e).__name__}: {e}"
            with lock:
                lines.append(f"{port} {name}: {out}")

        t = threading.Thread(target=run, daemon=True)
        t.start()
        return t

    def sends(*parts):
        """parts: bytes to send, numbers to wait; then reads to the close, timed from the last wait or the start."""

        def fn(port):
            s = connect(port)
            t0 = time.monotonic()
            for x in parts:
                if isinstance(x, bytes):
                    s.sendall(x)
                else:
                    time.sleep(x)
                    s.settimeout(0.1)
                    try:
                        while s.recv(65536):
                            pass
                    except TimeoutError:
                        pass
                    t0 = time.monotonic()
            t, n, last = drain(s, t0)
            return f"closed after {t:.1f} s, {n} bytes {last}"

        return fn

    def dribble(first, byte, every):
        def fn(port):
            s = connect(port)
            t0 = time.monotonic()
            s.sendall(first)
            got = b""
            while time.monotonic() - t0 < limit:
                s.settimeout(every)
                try:
                    d = s.recv(65536)
                    got += d
                    if not d:
                        break
                    continue
                except TimeoutError:
                    pass
                except OSError as e:
                    got += type(e).__name__.encode()
                    break
                try:
                    s.sendall(byte)
                except OSError as e:
                    got += type(e).__name__.encode()
                    break
            return f"closed after {time.monotonic() - t0:.0f} s, got {got[:300]!r}"

        return fn

    def late(wait):
        def fn(port):
            s = connect(port, 4096)
            s.sendall(head("GET", "/v1/kv/big/?recurse") + END)
            time.sleep(wait)
            t, n, last = drain(s, time.monotonic())
            return f"first read after {wait} s: {'whole answer' if last == repr(b'0' + END) else 'cut'}, {'above' if n > 27000000 else 'below'} 27 MB, then closed after {t:.0f} s"

        return fn

    def slow(port):
        s = connect(port, 4096)
        t0 = time.monotonic()
        s.sendall(head("GET", "/v1/kv/big/?recurse") + END)
        n = 0
        s.settimeout(30)
        while True:
            try:
                d = s.recv(8192)
            except OSError as e:
                return f"{type(e).__name__} after {time.monotonic() - t0:.0f} s, {n / 1e6:.0f} MB read"
            if not d:
                return f"end of the stream after {time.monotonic() - t0:.0f} s, {n / 1e6:.0f} MB read"
            n += len(d)
            time.sleep(0.5)

    leader = head("GET", "/v1/status/leader") + END
    todo = []
    for port in (8500, 8501):
        c = lambda name, fn: todo.append(case(name, port, fn))  # noqa: B023, E731 (called in this turn)
        c("A silent", sends())
        c("B header without its end", sends(head("GET", "/v1/status/leader")))
        c("B2 one header byte every 2 s", dribble(b"GET /v1/status/leader HTTP/1.1\r\nX: ", b"x", 2))
        c("C idle after an answer", sends(leader, 1))
        c("C2 50 s idle after an answer, then a header without its end", sends(leader, 50, head("GET", "/v1/status/leader")))
        c("C3 50 s idle, a second request, then silence", sends(leader, 50, leader))
        c("D body of 10, 3 sent (KV)", sends(head("PUT", "/v1/kv/slow", "Content-Length: 10") + END + b"abc"))
        c("D2 the same, one more byte every 60 s of 100 (KV)", dribble(head("PUT", "/v1/kv/slow2", "Content-Length: 100") + END + b"abc", b"x", 60))
        c("D3 body of 100, 10 sent (catalog register)", sends(head("PUT", "/v1/catalog/register", "Content-Length: 100") + END + b'{"Node":"n'))
        for w in (880, 895, 905, 920):
            c("E answer of 27 MB not read", late(w))
        c("E2 the same read at 16 KB/s", slow)
    # the TLS handshake

    def tls(data):
        def fn(_):
            s = socket.create_connection((S1, 8501))
            t0 = time.monotonic()
            s.sendall(data)
            t, n, last = drain(s, t0)
            return f"closed after {t:.1f} s, {n} bytes {last}"

        return fn

    todo.append(case("F handshake: nothing sent", 8501, tls(b"")))
    todo.append(case("F2 handshake: 3 bytes of a ClientHello", 8501, tls(b"\x16\x03\x01")))
    end = time.monotonic() + limit
    for t in todo:
        t.join(max(0, end - time.monotonic()))
    print("\n".join(sorted(lines)))
    print(f"{sum(t.is_alive() for t in todo)} cases without an end after {limit:.0f} s")
    show("does /v1/kv/slow exist", raw("GET", "/v1/kv/slow"), headers=False)
    show("does /v1/kv/slow2 exist", raw("GET", "/v1/kv/slow2"), headers=False)


if __name__ == "__main__":
    ITEMS[sys.argv[1]](*sys.argv[2:])
