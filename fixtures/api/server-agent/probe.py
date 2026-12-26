#!/usr/bin/env python3
"""M5 task 1 probe (docs/protocol/http-api.md section 9): what a Consul 2.1.1 server agent answers over HTTP. Black box,
Python standard library, raw sockets, so that paths and headers go out and are shown byte for byte.

usage: probe.py ITEM [ARGS]     items: the functions registered with @item; the network prefix comes from $P

Each answer is printed as its status, its headers as sent (without Date) and its body; a run of 20 or more equal
characters is printed as <c*N>, a Raft index, a contact age and an Age above 0 as N.
"""
import json
import os
import re
import select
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
    s = re.sub(r'((?<!Op)Index":)\d+', r"\1N", s)
    s = re.sub(r"(?!0{8})[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "<uuid>", s)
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
                print(f"    {re.sub(r'(X-Consul-Index: |X-Consul-Lastcontact: |Age: )[1-9][0-9]*', r'\g<1>N', h)}")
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
def f5(limit="1300"):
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
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
            s.settimeout(limit)
            n, last, t0 = 0, b"", time.monotonic()
            try:
                while (d := s.recv(1 << 20)) and not (last := (last + d)[-5:]) == b"0" + END:
                    n += len(d)
            except OSError as e:
                last = type(e).__name__
            whole = last == b"0" + END
            return f"first read after {wait} s: {'whole answer' if whole else 'cut short'}, {n / 1e6:.0f} MB in {time.monotonic() - t0:.0f} s"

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


# ---- F2, F3: a cluster of three -------------------------------------------------------------------------------------
def roles():
    """(leader, a follower) as addresses."""
    lead = json.loads(raw("GET", "/v1/status/leader").body).split(":")[0]
    return lead, next(a for a in (f"{P}.11", f"{P}.12", f"{P}.13") if a != lead)


KEEP = ("Age", "X-Cache", "X-Consul-Effective-Consistency", "X-Consul-Index", "X-Consul-Knownleader", "X-Consul-Lastcontact", "X-Consul-Query-Backend")


def hline(label, r, t=None):
    hs = "; ".join(re.sub(r"(Index: |Lastcontact: )[1-9][0-9]*", r"\1N", h) for h in r.headers if h.split(":")[0] in KEEP)
    took = "" if t is None else f" after {t:.1f} s"
    print(f"  {label:74} {r.code()}{took} | {hs}")


@item
def f2():
    lead, follow = roles()
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "web"}, "Check": {"CheckID": "c", "Name": "c", "ServiceID": "web", "Status": "passing"}})
    put("/v1/kv/a", "v")
    sid = json.loads(put("/v1/session/create", {"Node": f"server-{lead[-1]}"}).body)["ID"]
    q = json.loads(raw("POST", "/v1/query", {"Name": "q", "Service": {"Service": "web"}}).body)["ID"]
    time.sleep(1)
    routes = ["catalog/datacenters", "catalog/nodes", "catalog/services", "catalog/service/web", "catalog/node/n", "catalog/node-services/n", "health/node/n", "health/checks/web",
              "health/service/web", "health/state/any", "kv/a", "kv/?recurse", "kv/?keys", "session/list", f"session/info/{sid}", "session/node/n", "coordinate/nodes",
              "coordinate/datacenters", "query", f"query/{q}", "query/q/execute", "query/q/explain", "operator/raft/configuration", "operator/autopilot/configuration",
              "operator/autopilot/health", "status/leader", "agent/members", "agent/self"]
    for who, host in (("leader", lead), ("follower", follow)):
        for p in routes:
            j = "&" if "?" in p else "?"
            print(f"== {who} /v1/{p}".replace(sid, "SID").replace(q, "QID"))
            for m in ("", "cached", "cached", "stale", "consistent", "cached&stale"):
                hline(m or "default", raw("GET", f"/v1/{p}{j if m else ''}{m}", host=host))
        print(f"== {who}: Cache-Control on /v1/health/service/web and /v1/catalog/services")
        for p in ("health/service/web", "catalog/services"):
            for cc in ("max-age=60", "max-age=0", "no-cache", "must-revalidate", "stale-if-error=60", "max-age=abc"):
                hline(f"{p}, Cache-Control: {cc}, no ?cached", raw("GET", f"/v1/{p}", headers=[f"Cache-Control: {cc}"], host=host))
                hline(f"{p}, Cache-Control: {cc}, ?cached", raw("GET", f"/v1/{p}?cached", headers=[f"Cache-Control: {cc}"], host=host))
        show("Cache-Control: max-age=abc", raw("GET", "/v1/catalog/services", headers=["Cache-Control: max-age=abc"], host=host))
        for d in ("max-age=", "max-age", "max-age=-1", "max-age=1s", "max-age=60, no-cache", "x-unknown", "stale-if-error=abc", "MAX-AGE=abc"):
            r = raw("GET", "/v1/catalog/services", headers=[f"Cache-Control: {d}"], host=host)
            print(f"  Cache-Control: {d}: {r.code()} {r.body.decode()!r}")
        print(f"== {who}: Age grows; ?cached twice, 3 s apart")
        hline("catalog/services?cached", raw("GET", "/v1/catalog/services?cached", host=host))
        time.sleep(3)
        hline("catalog/services?cached", raw("GET", "/v1/catalog/services?cached", host=host))
        print(f"== {who}: Age, ?cached with nothing but the wait between two reads of an unused route")
        for p in ("catalog/service/nosuch", "health/service/nosuch", "query/q/execute"):
            for wait in (0, 3, 2):
                time.sleep(wait)
                r = raw("GET", f"/v1/{p}?cached", host=host)
                print(f"  {p} after {wait} s: X-Cache {r.get('X-Cache')}, Age {r.get('Age') if p != 'query/q/execute' else ('0' if r.get('Age') == '0' else 'above 0')}")
        print(f"== {who}: blocking reads, wait=1s")
        for p in ("health/service/web", "health/service/none", "health/connect/web", "health/checks/web", "catalog/service/web", "kv/a"):
            idx = raw("GET", f"/v1/{p}", host=host).get("X-Consul-Index")
            for m in (f"index=1&wait=1s", f"index={idx}&wait=1s", f"index={idx}&wait=1s&stale", f"index={idx}&wait=1s&cached"):
                t = time.monotonic()
                r = raw("GET", f"/v1/{p}?{m}", host=host)
                same = "same index" if r.get("X-Consul-Index") == idx else f"another index ({'lower' if int(r.get('X-Consul-Index') or 0) < int(idx) else 'higher'})"
                hline(f"{p}?{m}, {same}".replace(f"index={idx}", "index=CURRENT"), r, time.monotonic() - t)
        print(f"== {who}: whole answers")
        for p in ("catalog/services", "catalog/services?cached", "health/service/web?cached", "kv/a", "session/list", "query/q/execute?cached"):
            show(p, raw("GET", f"/v1/{p}", host=host))


@item
def f3():
    lead, follow = roles()
    put("/v1/kv/a", "v")
    time.sleep(1)
    no = "00000000-0000-4000-8000-0000000000ff"
    cases = [
        ("GET", "/v1/catalog/nodes?filter=Nope==1", None),
        ("GET", "/v1/catalog/nodes?filter=Nope==1&stale", None),
        ("GET", "/v1/catalog/nodes?dc=nope", None),
        ("GET", "/v1/catalog/nodes?dc=nope&stale", None),
        ("GET", "/v1/health/service/x?filter=Nope==1", None),
        ("GET", "/v1/health/service/x?dc=nope", None),
        ("PUT", "/v1/catalog/register", {}),
        ("PUT", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "s", "Meta": {"a.b": "v"}}}),
        ("PUT", "/v1/catalog/register?dc=nope", {"Node": "n", "Address": "192.0.2.1"}),
        ("PUT", "/v1/catalog/deregister", {}),
        ("GET", "/v1/kv/a?dc=nope", None),
        ("GET", "/v1/kv/a?dc=nope&stale", None),
        ("GET", "/v1/kv/?keys&dc=nope", None),
        ("PUT", f"/v1/kv/a?acquire={no}", "v"),
        ("PUT", "/v1/kv/a?acquire=nope", "v"),
        ("PUT", "/v1/kv/a?dc=nope", "v"),
        ("DELETE", "/v1/kv/a?dc=nope", None),
        ("GET", "/v1/session/list?dc=nope", None),
        ("GET", "/v1/session/info/nope", None),
        ("PUT", "/v1/session/create", {"TTL": "1s"}),
        ("PUT", "/v1/session/create", {"Node": "none"}),
        ("PUT", "/v1/session/create", {"Behavior": "x"}),
        ("PUT", "/v1/session/create?dc=nope", {}),
        ("PUT", f"/v1/session/renew/{no}", None),
        ("PUT", "/v1/session/renew/nope", None),
        ("PUT", "/v1/session/destroy/nope", None),
        ("PUT", "/v1/txn", [{"KV": {"Verb": "frob", "Key": "a"}}]),
        ("PUT", "/v1/txn", [{"KV": {"Verb": "cas", "Key": "a", "Value": "dg==", "Index": 1}}]),
        ("PUT", "/v1/txn", [{"KV": {"Verb": "get", "Key": "none"}}]),
        ("PUT", "/v1/txn?dc=nope", [{"KV": {"Verb": "get", "Key": "a"}}]),
        ("PUT", "/v1/txn?dc=nope", [{"KV": {"Verb": "set", "Key": "a", "Value": "dg=="}}]),
        ("GET", "/v1/query/nope", None),
        ("GET", f"/v1/query/{no}", None),
        ("GET", "/v1/query/nope/execute", None),
        ("GET", "/v1/query/nope/execute?dc=nope", None),
        ("GET", "/v1/query?dc=nope", None),
        ("POST", "/v1/query", {"Name": "q", "Service": {}}),
        ("POST", "/v1/query", {"Name": "q", "Service": {"Service": "s"}, "Session": no}),
        ("POST", "/v1/query?dc=nope", {"Name": "q", "Service": {"Service": "s"}}),
        ("PUT", f"/v1/query/{no}", {"Name": "q", "Service": {"Service": "s"}}),
        ("PUT", "/v1/query/nope", {"Name": "q", "Service": {"Service": "s"}}),
        ("DELETE", f"/v1/query/{no}", None),
        ("PUT", "/v1/coordinate/update", {"Node": "x", "Coord": {"Vec": [1], "Error": 1, "Adjustment": 0, "Height": 0}}),
        ("GET", "/v1/coordinate/nodes?dc=nope", None),
        ("GET", "/v1/status/leader?dc=nope", None),
        ("DELETE", "/v1/operator/raft/peer?id=nope", None),
        ("GET", "/v1/operator/raft/configuration?dc=nope", None),
        ("POST", "/v1/operator/raft/transfer-leader?id=nope", None),
        ("PUT", "/v1/operator/autopilot/configuration?dc=nope", {}),
        ("GET", "/v1/operator/autopilot/health?dc=nope", None),
        ("GET", "/v1/snapshot?dc=nope", None),
        ("PUT", "/v1/snapshot", b"x"),
    ]
    for m, p, b in cases:
        print(f"== {m} {p} {json.dumps(b) if isinstance(b, (dict, list)) else b or ''}".replace(no, "UNKNOWN-ID"))
        for who, host in (("leader", lead), ("follower", follow)):
            r = raw(m, p, b, host=host)
            print(f"  {who:8} {r.code()} {short(r.body.decode()).replace(no, 'UNKNOWN-ID')!r}")
    print("== whole answers, follower")
    for m, p, b in (("GET", "/v1/catalog/nodes?dc=nope", None), ("GET", "/v1/kv/a?dc=nope", None), ("PUT", "/v1/kv/a?dc=nope", "v"), ("GET", "/v1/catalog/nodes?filter=Nope==1", None)):
        show(f"{m} {p}", raw(m, p, b, host=follow))


# ---- F11: parameters ------------------------------------------------------------------------------------------------
@item
def f11():
    put("/v1/catalog/register", {"Node": "n1", "Address": "192.0.2.1", "Service": {"Service": "web", "Tags": ["a b", "c"]}, "Check": {"CheckID": "c", "Name": "c", "ServiceID": "web", "Status": "critical"}})
    put("/v1/kv/a", "v")
    put("/v1/kv/p/x", "v")
    put("/v1/kv/p/y/z", "v")
    cur = raw("GET", "/v1/kv/a").get("X-Consul-Index")

    def one(p, m="GET", body=None, timeout=60, headers=()):
        t = time.monotonic()
        r = raw(m, p, body, timeout=timeout, headers=headers)
        took = time.monotonic() - t
        b = short(r.body.decode("utf-8", "backslashreplace").replace('["c","a b"]', '["a b","c"]'), 160)  # their order varies
        eff = f" E={r.get('X-Consul-Effective-Consistency')}" if r.get("X-Consul-Effective-Consistency") else ""
        xc = f" X-Cache={r.get('X-Cache')}" if r.get("X-Cache") else ""
        return f"{m} {p}".replace(f"index={cur}", "index=CURRENT") + f": {r.code()} after {took:.0f} s{eff}{xc} {b!r}"

    print("== index and wait")
    for q in ("index=0&wait=2s", "index=0", "wait=2s", "index=&wait=2s", "index=", "index=abc&wait=1s", "index=-1&wait=1s", "index=1.5", "index=+1", "index=0x10", "index=18446744073709551615&wait=1s",
              "index=18446744073709551616", f"index={cur}&wait=abc", f"index={cur}&wait=1", f"index={cur}&wait=1S", f"index={cur}&wait=+1s", f"index={cur}&wait=%2B1s", f"index={cur}&wait=1s500ms",
              f"index={cur}&wait=.5s", f"index={cur}&wait=1000000us", f"index={cur}&wait=1ns", "wait=abc", f"index={cur}&wait=1s&index=1", f"index=1&index={cur}&wait=1s", f"index={cur}&wait=1s&wait=abc",
              f"index={cur}&wait=abc&wait=1s"):
        print("  " + one(f"/v1/kv/a?{q}"))
    print("== flags with a value")
    for v in ("", "=", "=true", "=false", "=0", "=no"):
        for p in (f"catalog/services?stale{v}", f"catalog/services?consistent{v}", f"catalog/services?cached{v}", f"health/service/web?passing{v}", f"kv/p?recurse{v}", f"kv/p?keys{v}", f"kv/a?raw{v}", f"kv/a?pretty{v}"):
            print("  " + one(f"/v1/{p}"))
    for v in ("=1", "=t", "=abc"):
        print("  " + one(f"/v1/health/service/web?passing{v}"))
    print("== the same flag twice, both flags, another case")
    for q in ("catalog/services?stale&stale", "catalog/services?stale=false&consistent=false", "health/service/web?passing=false&passing=true", "health/service/web?passing=true&passing=false",
              "health/service/web?Passing", "kv/p?Recurse", "kv/p?recurse&keys", "kv/a?raw&keys", "kv/p?recurse&raw", "kv/p/?keys&separator=/", "kv/p/?keys&separator=", "kv/p/?keys&separator", "kv/p/?recurse&separator=/"):
        print("  " + one(f"/v1/{q}"))
    print("== a parameter given twice")
    for q in ("catalog/services?dc=unsu-ref&dc=nope", "catalog/services?dc=nope&dc=unsu-ref", "catalog/nodes?filter=Node==%22x%22&filter=Node==%22n1%22", "catalog/nodes?filter=Node==%22n1%22&filter=Node==%22x%22",
              "health/service/web?tag=a+b&tag=c", "health/service/web?tag=a+b&tag=x", "health/service/web?tag=x&tag=a+b", "health/service/web?tag=", "health/service/web?tag", "catalog/service/web?tag=", "catalog/service/web?tag=c&tag=x"):
        print("  " + one(f"/v1/{q}"))
    print("== + and escapes in a value, odd query strings")
    for q in ("catalog/service/web?tag=a+b", "catalog/service/web?tag=a%20b", "catalog/service/web?tag=a%2Bb", "catalog/nodes?filter=Node+==+%22n1%22", "catalog/nodes?filter=Node%2B==%2B%22n1%22", "catalog/services?dc=%zz",
              "catalog/services?dc=nope%zz&stale", "catalog/services?dc=nope;stale", "catalog/services?dc=nope;x=1&stale", "catalog/services?&&", "catalog/services?=x", "catalog/services?dc=", "catalog/services?dc",
              "catalog/services?unknown=1", "catalog/services?st%61le", "catalog/services?dc=%ff", "catalog/services?filter=", "catalog/services?token=x&token=y", "catalog/services?ns=", "catalog/services?ns", "catalog/services?partition=",
              "catalog/services?ns=default", "catalog/services?partition=default", "kv/a?ns=default", "catalog/services?peer=x", "catalog/service/web?peer=x"):
        print("  " + one(f"/v1/{q}"))
    print("== max_stale on the leader")
    for q in ("max_stale=abc", "stale&max_stale=abc", "stale&max_stale=", "stale&max_stale", "stale&max_stale=10", "stale&max_stale=0", "stale&max_stale=-1s", "stale&max_stale=1ns", "max_stale=1s", "stale&max_stale=1s&max_stale=abc",
              "consistent&max_stale=1s", "stale=false&max_stale=1s"):
        print("  " + one(f"/v1/catalog/services?{q}"))
        print("  " + one(f"/v1/kv/a?{q}"))
    print("== KV writes")
    for m, q, b in (("PUT", "w?flags=", "v"), ("PUT", "w?flags", "v"), ("PUT", "w?flags=7", "v"), ("PUT", "w?flags=-1", "v"), ("PUT", "w?flags=18446744073709551615", "v"), ("PUT", "w?flags=18446744073709551616", "v"), ("PUT", "w?flags=1&flags=2", "v"),
                    ("PUT", "w?cas=", "v"), ("PUT", "w?cas", "v"), ("PUT", "new?cas=", "v"), ("PUT", "new2?cas=0&cas=abc", "v"), ("PUT", "w?acquire=", "v"), ("PUT", "w?acquire", "v"), ("PUT", "w?release=", "v"), ("PUT", "w?acquire=&release=", "v"),
                    ("PUT", "w?acquire=a&release=b", "v"), ("PUT", "w?acquire=a&cas=1", "v"), ("PUT", "w?recurse", "v"), ("DELETE", "w?cas=", None), ("DELETE", "w?cas=abc", None), ("DELETE", "w?cas=0", None), ("DELETE", "p/?recurse=false", None),
                    ("DELETE", "p?recurse&cas=1", None), ("DELETE", "", None), ("DELETE", "?recurse=no", None)):
        print("  " + one(f"/v1/kv/{q}", m, b))
    print("  " + one("/v1/kv/?keys"))
    print("== whole answers: a query string that does not parse")
    show("?dc=%zz", raw("GET", "/v1/catalog/services?dc=%zz"))
    show("PUT ?a;b", raw("PUT", "/v1/kv/w?a;b", "v"))
    print(f"  written: {raw('GET', '/v1/kv/w').code() == '200'}")
    show("?a;b on /v1/status/leader", raw("GET", "/v1/status/leader?a;b"))
    put("/v1/kv/a", "v")
    cur = raw("GET", "/v1/kv/a").get("X-Consul-Index")
    longs = [f"/v1/kv/a?index={cur}&wait={w}" for w in ("0", "0s", "-1s", "-10m", "")] + [f"/v1/kv/a?index={cur}"]
    out = {}

    def run(p):
        out[p] = one(p, timeout=700)

    ts = [threading.Thread(target=run, args=(p,)) for p in longs]
    t0 = time.monotonic()
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    print("== the long waits, side by side: 5 minutes and up to a sixteenth of it (18.75 s)?")
    for p in longs:
        m = re.search(r"after (\d+) s", out[p])
        print("  " + out[p].replace(m[0], f"after {'300 to 319 s' if 300 <= int(m[1]) <= 319 else m[1] + ' s'}"))
    print(f"  all ended within {'320 s' if time.monotonic() - t0 < 320 else 'more than 320 s'}")


@item
def f11_stale(samples="150"):
    """max_stale on a follower: for each bound, what the answers say; LastContact 0 there means the leader answered."""
    lead, follow = roles()
    put("/v1/kv/a", "v")
    put("/v1/session/create", {"Node": f"server-{lead[-1]}"})
    time.sleep(6)
    for q in ("", "stale", "stale&max_stale=0", "stale&max_stale=0s", "stale&max_stale=-1s", "stale&max_stale=1ns", "stale&max_stale=10s", "max_stale=10s", "stale&max_stale=abc"):
        for p in ("catalog/nodes", "health/service/consul", "query", "kv/a", "session/list", "coordinate/nodes"):
            eff, contact = set(), set()
            for _ in range(20):
                r = raw("GET", f"/v1/{p}?{q}", host=follow)
                eff.add(r.get("X-Consul-Effective-Consistency") or "-")
                contact.add("0" if r.get("X-Consul-Lastcontact") == "0" else "none" if r.get("X-Consul-Lastcontact") is None else "above 0")
                time.sleep(0.011)
            print(f"  {p}?{q}: {r.code()}, consistency {sorted(eff)}, contact {'above 0' if 'above 0' in contact else sorted(contact)[0]}{'' if r.code() == '200' else ' ' + repr(r.body.decode())}")
    print("== every route with a bound it cannot meet (1ns), and with one it always meets (10s)")
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "web"}})
    raw("POST", "/v1/query", {"Name": "q", "Service": {"Service": "web"}})
    time.sleep(1)
    for p in ("catalog/services", "catalog/service/web", "catalog/connect/web", "catalog/node/n", "catalog/node-services/n", "health/node/n", "health/checks/web", "health/state/any", "health/service/web", "health/connect/web",
              "query/q/execute", "query/q/explain", "catalog/services?cached", "health/service/web?cached", "health/service/web?index=1", "session/node/n", "kv/?keys", "coordinate/node/server-1"):
        for bound in ("1ns", "10s"):
            seen, ages = set(), []
            for _ in range(25):
                r = raw("GET", f"/v1/{p}{'&' if '?' in p else '?'}stale&max_stale={bound}", host=follow)
                seen.add(f"{r.code()} {r.get('X-Consul-Effective-Consistency') or '-'}{' ' + r.get('X-Consul-Query-Backend') if 'streaming' in (r.get('X-Consul-Query-Backend') or '') else ''}")
                ages.append(int(r.get("X-Consul-Lastcontact") or 0))
                time.sleep(0.011)
            print(f"  {p}, max_stale={bound}: {sorted(seen)}, contact {'above 0' if any(ages) else '0'}")
    print("== the contact ages a follower reports without a bound, then by bound: the largest age still answered as stale")
    ages = [int(raw("GET", "/v1/catalog/nodes?stale", host=follow).get("X-Consul-Lastcontact")) for _ in range(600) if not time.sleep(0.007)]
    print(f"  ages without a bound: from {min(ages)} to {'50 to 110' if 50 <= max(ages) <= 110 else max(ages)} ms")
    for ms in (5, 10, 20, 30, 40):
        st, lead_n = [], 0
        for _ in range(int(samples) * 4):
            r = raw("GET", f"/v1/catalog/nodes?stale&max_stale={ms}ms", host=follow)
            if r.get("X-Consul-Effective-Consistency") == "stale":
                st.append(int(r.get("X-Consul-Lastcontact")))
            else:
                lead_n += 1
            time.sleep(0.007)
        print(f"  max_stale={ms}ms: stale answers with ages up to {'the bound less 1' if max(st, default=0) == ms - 1 else max(st, default=0)} ms; answers from the leader: {'some' if lead_n else 'none'}")
    for ms in (5, 20):
        st = [int(raw("GET", f"/v1/kv/a?stale&max_stale={ms}ms", host=follow).get("X-Consul-Lastcontact")) for _ in range(300) if not time.sleep(0.007)]
        print(f"  KV, max_stale={ms}ms: ages {'above' if max(st) > ms else 'not above'} the bound were answered")


# ---- F6: connections of one address -----------------------------------------------------------------------------------
@item
def f6():
    def drainable(s, wait=2):
        s.settimeout(wait)
        try:
            d = s.recv(65536)
            return f"read {d!r}" if d else "closed by the server without a byte"
        except TimeoutError:
            return f"open, nothing sent within {wait} s"
        except OSError as e:
            return type(e).__name__

    def opened(n, port):
        return [socket.create_connection((S1, port), 10) for _ in range(n)]

    def ask(s):
        try:
            r = raw("GET", "/v1/status/leader", sock=s)
            return r.status
        except OSError as e:
            return type(e).__name__

    held = opened(200, 8500)
    print(f"200 idle connections to 8500, the first: {drainable(held[0], 1)}, the 200th: {drainable(held[199], 1)}")
    for i in (201, 202):
        t = time.monotonic()
        s = socket.create_connection((S1, 8500), 10)
        print(f"connection {i}: accepted by TCP; {drainable(s)}")
        s.close()
        s = socket.create_connection((S1, 8500), 10)
        try:
            s.sendall(b"GET /v1/status/leader HTTP/1.1\r\nHost: x\r\n\r\n")
            time.sleep(0.3)
        except OSError as e:
            print(f"  send: {type(e).__name__}")
        print(f"connection {i} with a request: {drainable(s)}")
        s.close()
    print(f"a request on the 200th: {ask(held[199])}")
    s = socket.create_connection((S1, 8501), 10)
    print(f"HTTPS while HTTP holds 200: before the handshake {drainable(s, 1)}")
    s.close()
    try:
        print(f"HTTPS while HTTP holds 200: handshake {connect(8501).version()}")
    except OSError as e:
        print(f"HTTPS while HTTP holds 200: handshake {type(e).__name__}: {e}")
    held.pop().close()
    time.sleep(0.3)
    print(f"one closed, a new one: {ask(socket.create_connection((S1, 8500), 10))}")
    for s in held:
        s.close()
    time.sleep(1)
    held = opened(200, 8501)
    s = socket.create_connection((S1, 8501), 10)
    print(f"200 idle connections to 8501, the 201st: {drainable(s)}")
    got = {}
    for _ in range(40):
        try:
            c = connect(8501)
            how = f"handshake done, then {ask(c)}"
            c.close()
        except OSError as e:
            how = f"handshake refused: {type(e).__name__}"
        got[how] = got.get(how, 0) + 1
        time.sleep(0.05)
    print(f"40 tries of a 201st to 8501 with a handshake at once: {'; '.join(sorted(got))}")
    took = []
    for _ in range(10):
        s = socket.create_connection((S1, 8501), 10)
        t = time.monotonic()
        drainable(s, 5)
        took.append(time.monotonic() - t)
    print(f"10 silent ones: closed after at most {max(took) * 1000:.0f} ms")
    print(f"  of the 200 idle ones the server has closed {len([x for x in held if select.select([x], [], [], 0)[0]])}")
    print(f"HTTP while HTTPS holds 200: {ask(socket.create_connection((S1, 8500), 10))}")


# ---- F16: a server that stops --------------------------------------------------------------------------------------------
@item
def f16(kill_at, hold="60"):
    """Starts requests, and tells what each client reads after the signal that run.sh sends at the epoch time KILL_AT."""
    kill_at, hold = float(kill_at), float(hold)
    for i in range(30):
        put(f"/v1/kv/big/{i}", b"a" * 512000)
    put("/v1/kv/b", "v")
    idx = raw("GET", "/v1/kv/b").get("X-Consul-Index")
    out, lock = [], threading.Lock()

    def say(t):
        return f"{t - kill_at:+.1f} s"

    def note(order, text):
        with lock:
            out.append((order, text))

    def end(s, name, order, first=b""):
        """Reads to the end of the connection."""
        s.settimeout(hold)
        data, t_first = first, None
        try:
            while True:
                d = s.recv(1 << 20)
                if not d:
                    how = "closed"
                    break
                t_first = t_first or time.time()
                data += d
        except TimeoutError:
            how = "still open"
        except OSError as e:
            how = type(e).__name__
        t = time.time()
        shown = short(data.decode("latin-1"), 700) if len(data) < 2000 else f"{len(data) / 1e6:.0f} MB, ends with {data[-7:]!r}"
        note(order, f"{name}: first byte {say(t_first) if t_first else 'none'}, {how} {say(t)}, read {shown if isinstance(shown, str) and shown.endswith(chr(39)) else repr(shown)}")

    def blocked():
        s = socket.create_connection((S1, 8500))
        s.sendall(f"GET /v1/kv/b?index={idx}&wait=60s HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        end(s, "blocked KV read, wait=60s", 1)

    def blocked_health():
        s = socket.create_connection((S1, 8500))
        i = raw("GET", "/v1/health/service/consul?index=1").get("X-Consul-Index")
        s.sendall(f"GET /v1/health/service/consul?index={i}&wait=60s HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        end(s, "blocked health read (streaming), wait=60s", 2)

    def idle():
        s = socket.create_connection((S1, 8500))
        s.sendall(b"GET /v1/status/leader HTTP/1.1\r\nHost: x\r\n\r\n")
        time.sleep(0.5)
        s.recv(65536)
        end(s, "idle keep-alive connection", 3)

    def fresh():
        time.sleep(max(0, kill_at - 1 - time.time()))
        end(socket.create_connection((S1, 8500)), "connection without a request", 4)

    def upload(delay, order):
        def fn():
            s = socket.create_connection((S1, 8500))
            s.sendall(f"PUT /v1/kv/up{order} HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\n\r\nabc".encode())
            time.sleep(max(0, kill_at + delay - time.time()))
            try:
                s.sendall(b"def")
            except OSError as e:
                note(order, f"PUT whose body ends {delay} s after the signal: send {type(e).__name__}")
            end(s, f"PUT whose body ends {delay} s after the signal", order)

        return fn

    def download():
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        s.connect((S1, 8500))
        s.sendall(b"GET /v1/kv/big?recurse HTTP/1.1\r\nHost: x\r\n\r\n")
        time.sleep(max(0, kill_at + 1 - time.time()))
        end(s, "answer of 20 MB, read from 1 s after the signal", 8)

    def poll():
        """A new connection and a request every 50 ms."""
        last, t_ok, seq = None, None, []
        while time.time() < kill_at + min(hold, 25):
            try:
                r = raw("GET", "/v1/status/leader", timeout=2)
                now = r.status if r.status.startswith("HTTP") else "accepted, closed without an answer"
                if r.code() == "500":
                    now += f" {r.body.decode()}"
            except TimeoutError:
                now = "timeout"
            except OSError as e:
                now = type(e).__name__
            if now != last:
                seq.append(f"{'before the signal' if time.time() < kill_at else say(time.time())} {now}")
                last = now
            time.sleep(0.05)
        note(9, "new connection with GET /v1/status/leader: " + "; ".join(seq))

    def write_poll():
        last, seq = None, []
        while time.time() < kill_at + min(hold, 25):
            try:
                r = raw("PUT", "/v1/kv/w", "v", timeout=9)
                now = f"{r.code()} {r.body.decode()}"
            except TimeoutError:
                now = "timeout"
            except OSError as e:
                now = type(e).__name__
            if now != last:
                seq.append(f"{'before the signal' if time.time() < kill_at else say(time.time())} {now}")
                last = now
            time.sleep(0.05)
        note(10, "new connection with PUT /v1/kv/w: " + "; ".join(seq))

    ts = [threading.Thread(target=f, daemon=True) for f in (blocked, blocked_health, idle, fresh, upload(0.05, 5), upload(2, 6), upload(8, 7), download, poll, write_poll)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(hold + 30)
    for _, line in sorted(out):
        print("  " + line)


@item
def lead1():
    """Makes s1 the leader of the cluster (waits for 3 voters first)."""
    for _ in range(60):
        peers = raw("GET", "/v1/operator/autopilot/health")
        if raw("GET", "/v1/status/leader").body == f'"{S1}:8300"'.encode() and peers.code() == "200":
            print("  s1 leads")
            return
        if peers.code() == "200":
            raw("POST", "/v1/operator/raft/transfer-leader?id=00000000-0000-4000-8000-000000000001")
        time.sleep(1)
    print("!!! s1 does not lead")


# ---- F7: HTTPS -------------------------------------------------------------------------------------------------------
def tls(alpn=None, cert=None, lo=None, hi=None, port=8501, sni=None):
    """A TLS connection, or the exception text."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname, ctx.verify_mode = False, ssl.CERT_NONE
    if alpn:
        ctx.set_alpn_protocols(alpn)
    if cert:
        ctx.load_cert_chain(f"/tls/{cert}.pem", f"/tls/{cert}-key.pem")
    if hi and hi < ssl.TLSVersion.TLSv1_2:
        ctx.set_ciphers("ALL:@SECLEVEL=0")
    if lo:
        ctx.minimum_version = lo
    if hi:
        ctx.maximum_version = hi
    return ctx.wrap_socket(socket.create_connection((S1, port), 10), server_hostname=sni)


def ask_tls(label, **kw):
    try:
        s = tls(**kw)
    except (OSError, ssl.SSLError) as e:
        print(f"  {label}: handshake {type(e).__name__} {getattr(e, 'reason', None) or e}")
        return
    try:
        r = raw("GET", "/v1/status/leader", sock=s)
        print(f"  {label}: {s.version()}, ALPN {s.selected_alpn_protocol()}, {s.cipher()[0]}; GET /v1/status/leader: {r.status} {r.body.decode()}")
    except (OSError, ssl.SSLError) as e:
        print(f"  {label}: {s.version()}, ALPN {s.selected_alpn_protocol()}, handshake done; request: {type(e).__name__} {getattr(e, 'reason', None) or e}")


H2 = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + b"\0\0\0\4\0\0\0\0\0"  # the preface and an empty SETTINGS frame


def h2_get(s, path="/v1/status/leader"):
    """One GET over HTTP/2 with literal headers; returns what the frames were."""
    s.sendall(H2)

    def lit(k, v):
        return b"\0" + bytes([len(k)]) + k + bytes([len(v)]) + v

    block = lit(b":method", b"GET") + lit(b":scheme", b"https") + lit(b":path", path.encode()) + lit(b":authority", b"x")
    s.sendall(len(block).to_bytes(3, "big") + b"\1\5\0\0\0\1" + block)
    s.settimeout(2)
    buf = b""
    try:
        while d := s.recv(65536):
            buf += d
    except TimeoutError:
        pass
    except OSError as e:
        return f"{type(e).__name__}, {buf[:200]!r}"
    if buf.startswith(b"HTTP/"):
        return repr(buf[:300])
    names = {0: "DATA", 1: "HEADERS", 3: "RST_STREAM", 4: "SETTINGS", 7: "GOAWAY", 8: "WINDOW_UPDATE"}
    out, i = [], 0
    while i + 9 <= len(buf):
        n = int.from_bytes(buf[i:i + 3], "big")
        body = buf[i + 9:i + 9 + n]
        text = f" {body!r}" if buf[i + 3] == 0 else f" {[(int.from_bytes(body[j:j + 2], 'big'), int.from_bytes(body[j + 2:j + 6], 'big')) for j in range(0, n, 6)]}" if buf[i + 3] == 4 and n else ""
        out.append(names.get(buf[i + 3], str(buf[i + 3])) + text)
        i += 9 + n
    return ", ".join(out) or "closed without a byte"


@item
def f7():
    print("== ALPN")
    for a in (None, ["http/1.1"], ["h2"], ["h2", "http/1.1"], ["http/1.1", "h2"], ["http/1.0"], ["foo"], ["foo", "http/1.1"]):
        ask_tls(f"offered {a}", alpn=a)
    s = tls(alpn=["h2"])
    print(f"  HTTP/2 request after ALPN {s.selected_alpn_protocol()}: {h2_get(s)}")
    s = tls()
    print(f"  HTTP/2 preface without ALPN: {h2_get(s)}")
    versions()
    print("== a client certificate, verify_incoming off")
    for c in (None, "client", "other"):
        ask_tls(f"certificate {c}", cert=c)
    print("== the certificate the server sends")
    cert(tls())
    f7_port()
    print("== HTTP/2 without TLS on 8500")
    s = socket.create_connection((S1, 8500), 10)
    print(f"  preface (prior knowledge): {h2_get(s)}")
    show("Upgrade: h2c", raw("GET", "/v1/status/leader", headers=["Connection: Upgrade, HTTP2-Settings", "Upgrade: h2c", "HTTP2-Settings: AAMAAABkAAQCAAAAAAIAAAAA"]))
    print("== other protocol versions on 8500")
    for line in (b"GET /v1/status/leader HTTP/1.0\r\n\r\n", b"GET /v1/status/leader HTTP/1.0\r\nConnection: keep-alive\r\n\r\n", b"GET /v1/status/leader HTTP/1.1\r\n\r\n", b"GET /v1/status/leader HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
                 b"GET /v1/status/leader HTTP/3.0\r\nHost: x\r\n\r\n", b"GET /v1/status/leader\r\n\r\n", b"garbage\r\n\r\n", b"\x16\x03\x01\x00\x05hello\r\n\r\n"):
        s = socket.create_connection((S1, 8500), 10)
        s.sendall(line)
        r = Resp(s)
        s.settimeout(1)
        try:
            more = "closed" if r.closed or not s.recv(1) else "more bytes"
        except TimeoutError:
            more = "kept open"
        print(f"  {line!r}: {r.status}; {[h for h in r.headers if h.split(':')[0] in ('Connection', 'Content-Type')]} {r.body.decode()!r}, {more}")


def cert(s):
    """Subject, issuer, names and life of the leaf certificate of a connection."""
    with open("/tmp/leaf.pem", "w") as f:
        f.write(ssl.DER_cert_to_PEM_cert(s.getpeercert(True)))
    c = ssl._ssl._test_decode_cert("/tmp/leaf.pem")
    life = (ssl.cert_time_to_seconds(c["notAfter"]) - ssl.cert_time_to_seconds(c["notBefore"])) / 3600
    chain = s.get_unverified_chain()
    name = lambda rdns: "/".join(v for rdn in rdns for k, v in rdn if k == "commonName")  # noqa: E731
    text = f"  leaf: subject {name(c['subject'])!r}, issuer {name(c['issuer'])!r}, names {c.get('subjectAltName')}, life {life:.0f} h; {len(chain)} certificate(s) sent"
    text = re.sub(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "<uuid>", text)
    print(re.sub(r"pri-\w+", "pri-<id>", re.sub(r"ca\.[0-9a-f]{8}\.", "ca.<id>.", re.sub(r"\d{30,}", "<serial>", text))))


def versions():
    print("== TLS versions")
    v = ssl.TLSVersion
    for one in (v.TLSv1, v.TLSv1_1, v.TLSv1_2, v.TLSv1_3):
        ask_tls(f"only {one.name}", lo=one, hi=one)


@item
def f7_nocert():
    for _ in range(100):
        try:
            tls()
            break
        except ssl.SSLError as e:
            early = e.reason
            time.sleep(0.1)
    else:
        print(f"  no handshake within 10 s: {early}")
        return
    ask_tls("handshake, once the server has a certificate")
    cert(tls())
    ask_tls("handshake with a server name", sni="x.example")
    show("GET /v1/status/leader, plain, on 8501", raw("GET", "/v1/status/leader", port=8501))


@item
def f7_versions():
    versions()


@item
def f7_port():
    print("== plain HTTP to 8501, and a silent TCP connection")
    try:
        s = socket.create_connection((S1, 8501), 5)
    except OSError as e:
        print(f"  8501: {type(e).__name__}")
        return
    s.close()
    show("GET /v1/status/leader, plain", raw("GET", "/v1/status/leader", port=8501))
    s = socket.create_connection((S1, 8501), 5)
    s.sendall(b"PUT /v1/kv/a HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n\r\nv")
    print(f"  PUT, plain: {Resp(s).status}")


@item
def f7_client():
    for c in (None, "client", "other"):
        ask_tls(f"certificate {c}, TLS 1.3", cert=c)
        ask_tls(f"certificate {c}, TLS 1.2", cert=c, hi=ssl.TLSVersion.TLSv1_2)
    r = raw("GET", "/v1/status/leader")
    print(f"  plain HTTP on 8500: {r.status}")


@item
def f7_handshake():
    for name, data in (("nothing sent", b""), ("3 bytes of a ClientHello", b"\x16\x03\x01")):
        s = socket.create_connection((S1, 8501), 5)
        t = time.monotonic()
        s.sendall(data)
        s.settimeout(30)
        d = s.recv(100)
        print(f"  {name}: closed after {time.monotonic() - t:.1f} s, read {d!r}")


# ---- F10: browsers, allow_write_http_from -------------------------------------------------------------------------------
@item
def f10_browser():
    evil = "evil.example"
    for m, p, b in (("GET", "/v1/kv/?keys", None), ("PUT", "/v1/kv/b", "v"), ("POST", "/v1/operator/raft/transfer-leader?id=x", ""), ("DELETE", "/v1/kv/b", None)):
        for label, hosthdr, hs in (("as is", None, []), (f"Host: {evil}", evil, []), (f"Host: {evil}:8500", evil + ":8500", []), ("no Host", "", []), ("Host empty", " ", []), ("Host: a b", "a b", []), ("Host: a/b", "a/b", []),
                                   (f"Origin: http://{evil}", None, [f"Origin: http://{evil}"]), ("Origin: null", None, ["Origin: null"]),
                                   (f"Host and Origin of {evil}", evil, [f"Origin: http://{evil}"]),
                                   ("a cross-site form", None, [f"Origin: http://{evil}", f"Referer: http://{evil}/", "Sec-Fetch-Site: cross-site", "Sec-Fetch-Mode: no-cors", "Content-Type: application/x-www-form-urlencoded"])):
            r = raw(m, p, b, headers=hs, hosthdr=hosthdr)
            print(f"  {m} {p}, {label}: {r.status} {short(r.body.decode())!r}{' ACCESS-CONTROL' if any(h.startswith('Access-Control') for h in r.headers) else ''}")
    show("GET with Origin", raw("GET", "/v1/kv/?keys", headers=[f"Origin: http://{evil}"]))
    for p, m in (("/v1/kv/b", "PUT"), ("/v1/kv/b", "DELETE"), ("/v1/catalog/register", "PUT"), ("/v1/nope", "PUT")):
        show(f"preflight OPTIONS {p} for {m}", raw("OPTIONS", p, headers=[f"Origin: http://{evil}", f"Access-Control-Request-Method: {m}", "Access-Control-Request-Headers: x-consul-token"]))


@item
def f10_write(short_list=None):
    from_ = "the probe (.50)"
    body = {"Node": "n", "Address": "192.0.2.1"}
    cases = [("PUT", "/v1/kv/a", "v"), ("GET", "/v1/kv/a", None), ("DELETE", "/v1/kv/a", None), ("PUT", "/v1/catalog/register", body)]
    if short_list is None:
        cases += [
            ("PUT", "/v1/catalog/deregister", {"Node": "none"}), ("PUT", "/v1/txn", [{"KV": {"Verb": "set", "Key": "t", "Value": "dg=="}}]), ("PUT", "/v1/txn", [{"KV": {"Verb": "get-tree", "Key": ""}}]),
            ("PUT", "/v1/session/create", {}), ("PUT", "/v1/session/renew/x", None), ("PUT", "/v1/session/destroy/x", None), ("GET", "/v1/session/list", None),
            ("POST", "/v1/query", {"Name": "q", "Service": {"Service": "s"}}), ("PUT", "/v1/query/x", {}), ("DELETE", "/v1/query/x", None), ("GET", "/v1/query", None), ("GET", "/v1/query/x/execute", None),
            ("PUT", "/v1/coordinate/update", {"Node": "x", "Coord": {"Vec": [0] * 8, "Error": 1, "Adjustment": 0, "Height": 0}}),
            ("PUT", "/v1/agent/service/register", {"Name": "s"}), ("PUT", "/v1/agent/service/deregister/s", None), ("PUT", "/v1/agent/service/maintenance/s?enable=true", None), ("PUT", "/v1/agent/maintenance?enable=false", None),
            ("PUT", "/v1/agent/check/register", {"Name": "c", "TTL": "10s"}), ("PUT", "/v1/agent/check/pass/c", None), ("PUT", "/v1/agent/check/warn/c", None), ("PUT", "/v1/agent/check/fail/c", None), ("PUT", "/v1/agent/check/update/c", {}),
            ("PUT", "/v1/agent/check/deregister/c", None), ("PUT", "/v1/agent/reload", None), ("PUT", "/v1/agent/join/192.0.2.9", None), ("PUT", "/v1/agent/force-leave/x", None), ("PUT", "/v1/agent/token/default", {}),
            ("GET", "/v1/agent/self", None), ("GET", "/v1/agent/members", None),
            ("PUT", "/v1/operator/autopilot/configuration", {}), ("DELETE", "/v1/operator/raft/peer?id=x", None), ("POST", "/v1/operator/raft/transfer-leader?id=x", None), ("GET", "/v1/operator/raft/configuration", None),
            ("PUT", "/v1/snapshot", b"x"), ("GET", "/v1/snapshot", None), ("PUT", "/v1/internal/service-virtual-ip", {}), ("PUT", "/v1/event/fire/e", "x"), ("PUT", "/v1/config", {"Kind": "service-defaults", "Name": "s"}), ("DELETE", "/v1/config/service-defaults/s", None),
            ("PUT", "/v1/acl/token", {}), ("PUT", "/v1/connect/ca/configuration", {}), ("PUT", "/v1/connect/intentions/exact?source=a&destination=b", {"SourceType": "consul", "Action": "allow"}), ("PUT", "/v1/nope", "v"), ("POST", "/v1/kv/a", "v"), ("OPTIONS", "/v1/kv/a", None), ("PUT", "/v1/status/leader", None),
        ]
    for m, p, b in cases:
        r = raw(m, p, b)
        print(f"  {m} {p}, from {from_}: {r.code()} {short(r.body.decode('utf-8', 'backslashreplace'), 110) if r.get('Content-Type') != 'application/x-gzip' else '(archive)'!r}")
    if short_list is None:
        show("PUT /v1/kv/a", raw("PUT", "/v1/kv/a", "v"))
        show("PUT /v1/kv/a with X-Forwarded-For of an allowed address", raw("PUT", "/v1/kv/a", "v", headers=["X-Forwarded-For: 192.0.2.7"]))


# ---- F20: http_config --------------------------------------------------------------------------------------------------
def debug(*names):
    c = json.loads(raw("GET", "/v1/agent/self").body).get("DebugConfig", {})
    print("    DebugConfig: " + ", ".join(f"{n} {json.dumps(c.get(n))}" for n in names))


@item
def f20_headers():
    for label, r in (("200 read", raw("GET", "/v1/catalog/services")), ("200 write", raw("PUT", "/v1/kv/a", "v")), ("400", raw("GET", "/v1/kv/a?wait=x")), ("404 KV", raw("GET", "/v1/kv/none")), ("404 path", raw("GET", "/v1/nope")),
                     ("404 /v2", raw("GET", "/v2/x")), ("405", raw("POST", "/v1/kv/a")), ("OPTIONS", raw("OPTIONS", "/v1/kv/a")), ("500", raw("GET", "/v1/catalog/nodes?dc=nope")), ("307", raw("GET", "/v1//kv/a")),
                     ("400 unprintable path", raw("GET", "/v1/kv/a%0A")), ("400 malformed", raw("GET", "/v1/kv/a%zz")), ("/", raw("GET", "/")), ("403 of block_endpoints", raw("GET", "/v1/agent/self")), ("block_endpoints, another method", raw("PUT", "/v1/agent/self")),
                     ("block_endpoints is a prefix", raw("GET", "/v1/agent/selfx"))):
        show(label, r)


@item
def f20_one():
    show("GET /v1/status/leader", raw("GET", "/v1/status/leader"))


@item
def f20_headersize():
    def ok(n):
        return raw("GET", "/v1/status/leader", headers=["X-A: " + "a" * n]).code() == "200"

    lo, hi = 0, 4 << 20
    if ok(hi):
        print("  4 MiB accepted")
        return
    while hi - lo > 1:
        m = (lo + hi) // 2
        lo, hi = (m, hi) if ok(m) else (lo, m)
    base = len(f"GET /v1/status/leader HTTP/1.1\r\nHost: {S1}:8500\r\nX-A: \r\n\r\n")
    print(f"  largest header value accepted: {lo} bytes, a request head of {lo + base}")
    show("one byte more", raw("GET", "/v1/status/leader", headers=["X-A: " + "a" * hi]))
    r = raw("GET", "/v1/kv/" + "k" * (hi + 100))
    print(f"  a path of {hi + 100} bytes: {r.status} {r.body[:80]!r}")
    n = 100 if hi < 10000 else 20000
    r = raw("GET", "/v1/status/leader", headers=[f"X-{i}: a" for i in range(n)])
    print(f"  {n} header lines: {r.status}")


@item
def f20_cache():
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "web"}})
    for p in ("catalog/services", "catalog/service/web", "health/service/web", "catalog/datacenters"):
        for _ in range(2):
            hline(f"/v1/{p}?cached", raw("GET", f"/v1/{p}?cached"))
    hline("/v1/health/service/web?index=1", raw("GET", "/v1/health/service/web?index=1"))


@item
def f20_timeouts():
    debug("HTTPReadTimeout", "HTTPReadHeaderTimeout", "HTTPWriteTimeout", "HTTPIdleTimeout")

    def closes(label, *parts):
        s = socket.create_connection((S1, 8500))
        s.settimeout(60)
        for x in parts:
            s.sendall(x)
        t, data = time.monotonic(), b""
        while d := s.recv(65536):
            data += d
        print(f"  {label}: closed after {time.monotonic() - t:.1f} s, read {data[:60]!r}")

    get = b"GET /v1/status/leader HTTP/1.1\r\nHost: x\r\n"
    closes("header without its end (read_header_timeout 1s)", get)
    closes("nothing sent", b"")
    closes("body without its end (read_timeout 2s)", b"PUT /v1/kv/a HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc")
    closes("idle after an answer (idle_timeout 10s)", get + b"\r\n")
    put("/v1/kv/a", "v")
    i = raw("GET", "/v1/kv/a").get("X-Consul-Index")
    closes("blocked read of 5 s (write_timeout 3s)", f"GET /v1/kv/a?index={i}&wait=5s HTTP/1.1\r\nHost: x\r\n\r\n".encode())


# ---- F8: size of a body -------------------------------------------------------------------------------------------------
NONE = "00000000-0000-4000-8000-0000000000ff"


def f8_routes():
    q = json.loads(raw("POST", "/v1/query", {"Name": "q", "Service": {"Service": "s"}}).body or b"{}").get("ID", NONE)
    raw("PUT", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "SkipNodeUpdate": False})
    return q, [
        ("PUT", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1"}),
        ("PUT", "/v1/catalog/deregister", {"Node": "none"}),
        ("PUT", "/v1/session/create", {"Node": "n", "NodeChecks": []}),
        ("PUT", "/v1/coordinate/update", {"Node": "n", "Coord": {"Vec": [0] * 8, "Error": 1, "Adjustment": 0, "Height": 0}}),
        ("POST", "/v1/query", {"Name": "q2", "Service": {"Service": "s"}}),
        ("PUT", f"/v1/query/{q}", {"Name": "q", "Service": {"Service": "s"}}),
        ("PUT", "/v1/operator/autopilot/configuration", {}),
        ("PUT", "/v1/internal/service-virtual-ip", {}),
        ("PUT", "/v1/agent/service/register", {"Name": "s"}),
        ("PUT", "/v1/txn", []),
        ("PUT", "/v1/kv/k", None),
        ("PUT", f"/v1/session/renew/{NONE}", {}),
        ("PUT", f"/v1/session/destroy/{NONE}", {}),
        ("DELETE", "/v1/kv/none", {}),
        ("PUT", "/v1/snapshot", None),
    ]


def sized(b, n):
    """`b` as JSON, filled with spaces to n bytes; the letter x n times without b."""
    if b is None:
        return b"x" * n
    j = json.dumps(b).encode()
    return j[:-1] + b" " * (n - len(j)) + j[-1:]


@item
def f8(*caps):
    caps = [int(c) for c in caps] or [524288]
    q, routes = f8_routes()
    for m, p, b in routes:
        for n in sorted({x for c in caps for x in (c, c + 1)}):
            r = raw(m, p, sized(b, n))
            print(f"  {m} {p}, {n} bytes: {r.code()} {short(r.body.decode(), 260)!r}".replace(q, "QID"))
            if p == "/v1/query" and r.code() == "200":
                raw("DELETE", f"/v1/query/{json.loads(r.body)['ID']}")
    if len(caps) > 1:
        return
    n = caps[0]
    print("== the KV value of the cap is stored whole")
    put("/v1/kv/k", b"y" * n)
    print(f"  {len(raw('GET', '/v1/kv/k?raw').body)} bytes")
    print("== one byte too many: whole answers")
    for m, p, b in (("PUT", "/v1/kv/k", b"x" * (n + 1)), ("PUT", "/v1/txn", sized([], n + 1)), ("PUT", "/v1/session/create", sized({}, n + 1))):
        show(f"{m} {p}", raw(m, p, b))
    print("== is the connection kept after a 413, is the body read")
    for n2 in (n + 1, 10 * n):
        s = socket.create_connection((S1, 8500), 10)
        r = raw("PUT", "/v1/kv/k", b"x" * n2, sock=s)
        try:
            again = raw("GET", "/v1/status/leader", sock=s).status
        except OSError as e:
            again = type(e).__name__
        print(f"  {n2} bytes: {r.status}, Connection: {r.get('Connection')}; a second request on it: {again}")
    print("== a header that promises too much, no body sent")
    for p in ("/v1/kv/k", "/v1/txn", "/v1/catalog/register"):
        s = socket.create_connection((S1, 8500), 10)
        s.sendall(f"PUT {p} HTTP/1.1\r\nHost: x\r\nContent-Length: {n + 1}\r\n\r\n".encode())
        s.settimeout(3)
        try:
            d = s.recv(65536)
        except TimeoutError:
            d = b"nothing within 3 s"
        print(f"  {p}: {short(d.decode(), 400)!r}")
    print("== chunked, no Content-Length")
    for p, b in (("/v1/kv/k", b"x" * n), ("/v1/kv/k", b"x" * (n + 1)), ("/v1/txn", sized([], n + 1)), ("/v1/catalog/register", sized({"Node": "n", "Address": "192.0.2.1"}, n + 1))):
        s = socket.create_connection((S1, 8500), 10)
        s.sendall(f"PUT {p} HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n{len(b):x}\r\n".encode() + b + b"\r\n0\r\n\r\n")
        r = Resp(s)
        print(f"  {p}, {len(b)} bytes: {r.code()} {r.body.decode()!r}")
    s = socket.create_connection((S1, 8500), 10)
    s.sendall(b"PUT /v1/kv/k HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nExpect: 100-continue\r\n\r\n")
    first = Resp(s).status
    s.sendall(b"v")
    print(f"== Expect: 100-continue: {first}, then {Resp(s).status}")
    print("== the cap against other checks")
    big = b"x" * (n + 1)
    for m, p in (("POST", "/v1/kv/k"), ("PUT", "/v1/kv/"), ("PUT", "/v1/kv/k?cas=abc"), ("PUT", "/v1/kv/k?dc=nope"), ("PUT", "/v1/catalog/register"), ("PUT", "/v1/nope")):
        r = raw(m, p, big)
        print(f"  {m} {p} with {n + 1} bytes that are no JSON: {r.code()} {r.body.decode()!r}")
    print("== operations in a transaction, by kind")
    kinds = {
        "Node set": lambda i: {"Node": {"Verb": "set", "Node": {"Node": f"x{i}", "Address": "192.0.2.1"}}},
        "Service set": lambda i: {"Service": {"Verb": "set", "Node": "n", "Service": {"ID": f"s{i}", "Service": "s"}}},
        "Check set": lambda i: {"Check": {"Verb": "set", "Check": {"Node": "n", "CheckID": f"c{i}", "Name": "c", "Status": "passing"}}},
        "KV get": lambda i: {"KV": {"Verb": "get", "Key": "k0"}},
        "Service get": lambda i: {"Service": {"Verb": "get", "Node": "n", "Service": {"ID": "s0", "Service": "s"}}},
    }
    put("/v1/kv/k0", "v")
    for k, f in kinds.items():
        for c in (128, 129):
            r = raw("PUT", "/v1/txn", [f(i) for i in range(c)])
            print(f"  {c} x {k}: {r.code()} {short(r.body.decode(), 100) if r.code() != '200' else str(len(json.loads(r.body)['Results'])) + ' results'}")


# ---- F9: JSON bodies ----------------------------------------------------------------------------------------------------
@item
def f9():
    put("/v1/catalog/register", {"Node": "base", "Address": "192.0.2.1", "Check": {"CheckID": "serfHealth", "Name": "s", "Status": "passing"}})
    q = json.loads(raw("POST", "/v1/query", {"Name": "upd", "Service": {"Service": "s"}}).body)["ID"]
    n = [0]

    def node(name):
        r = raw("GET", f"/v1/catalog/node/{name}")
        v = json.loads(r.body)
        if not v:
            return "no such node"
        return short(json.dumps({"Node": {k: x for k, x in v["Node"].items() if k not in ("CreateIndex", "ModifyIndex")}, "Services": {k: {a: b for a, b in x.items() if a in ("Service", "Port", "Tags", "Meta")} for k, x in v["Services"].items()}}))

    def reg(text, name=None, qs=""):
        n[0] += 1
        name = name or f"r{n[0]}"
        r = raw("PUT", f"/v1/catalog/register{qs}", text.replace("$N", name))
        print(f"  register{qs} {text}: {r.code()} {r.body.decode()!r}{'; ' + node(name) if r.code() == '200' else ''}")

    A = '"Address": "192.0.2.1"'
    print("== PUT /v1/catalog/register")
    for t in (f'{{"Node": "$N", {A}, "Nope": 1}}', f'{{"node": "$N", "address": "192.0.2.9"}}', f'{{"NODE": "$N", "aDDress": "192.0.2.9", "service": {{"service": "s", "PORT": 7}}}}', f'{{"Node": "other", "Node": "$N", {A}}}',
              f'{{"Node": "$N", "node": "other", {A}}}', f'{{"node": "other", "Node": "$N", {A}}}', f'{{"Node": "$N", {A}}} x', f'{{"Node": "$N", {A}}}{{"Node": "z"}}', f'{{"Node": "$N", {A}}}\n\n', f'  {{"Node": "$N", {A}}}',
              f'{{"Node": "$N", {A},}}', f"{{'Node': '$N', {A}}}", f'{{"Node": null, {A}}}', f'{{"Node": "$N", "Address": null}}', f'{{"Node": 5, {A}}}', f'{{"Node": true, {A}}}', f'{{"Node": "$N", {A}, "ID": null, "NodeMeta": null, "Service": null, "Check": null, "Checks": null}}',
              f'{{"Node": "$N", {A}, "NodeMeta": {{"a": 1}}}}', f'{{"Node": "$N", {A}, "NodeMeta": {{"a": null}}}}', f'{{"Node": "$N", {A}, "NodeMeta": [1]}}', f'{{"Node": "$N", {A}, "NodeMeta": {{"a": "1", "a": "2"}}}}',
              f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Port": "80"}}}}', f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Port": 80.0}}}}', f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Port": 80.5}}}}', f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Port": 8e1}}}}',
              f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Port": 99999999999999999999}}}}', f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Port": -1}}}}', f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Port": 70000}}}}', f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Tags": "a"}}}}',
              f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "Tags": [null, "b"]}}}}', f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "EnableTagOverride": "true"}}}}', f'{{"Node": "$N", {A}, "Service": {{"Service": "s", "EnableTagOverride": 1}}}}', f'{{"Node": "$N", {A}, "Service": []}}',
              f'{{"Node": "$N", {A}, "SkipNodeUpdate": "true"}}', f'{{"Node": "$N", {A}, "Check": {{"Name": "c", "Status": null}}}}', f'{{"Node": "$N", {A}, "Checks": [null]}}', f'{{"Node": "$N", {A}, "Node\\u0061": 1, "\\u004eodeMeta": {{"k": "\\u00e9\\ud83d"}}}}', "null", "[]", '"x"', "1", "", "   ", "{", "{}", "\ufeff{}", "true"):
        reg(t)
    reg(f'{{"Node": "$N", {A}, "Datacenter": "nope"}}')
    reg(f'{{"Node": "$N", {A}, "Datacenter": "unsu-ref"}}', qs="?dc=nope")
    reg(f'{{"Node": "$N", {A}, "Datacenter": "nope"}}', qs="?dc=unsu-ref")
    reg(f'{{"Node": "$N", {A}}}', qs="?dc=nope")
    reg(f'{{"Node": "$N", {A}, "Datacenter": ""}}', qs="?dc=nope")
    reg(f'{{"Node": "$N", {A}, "WriteRequest": {{"Token": "x"}}, "Token": "x", "EnterpriseMeta": {{}}, "Namespace": "default", "Partition": "default", "PeerName": "p"}}')
    reg(f'{{"Node": "$N", {A}, "Namespace": "other"}}')
    reg(f'{{"Node": "$N", {A}, "Partition": "other"}}')

    def plain(m, p, text, after=None):
        r = raw(m, p, text)
        b = r.body.decode()
        more = f"; {after(b)}" if after and r.code() == "200" else ""
        print(f"  {m} {p} {text}: {r.code()} {short(b)!r}{more}".replace(q, "QID"))

    for route, good in (("/v1/catalog/deregister", '"Node": "none"'), ("/v1/session/create", '"Node": "base", "NodeChecks": []'), ("/v1/coordinate/update", '"Node": "none", "Coord": {"Vec": [0,0,0,0,0,0,0,0], "Error": 1, "Adjustment": 0, "Height": 0}'),
                        (f"/v1/query/{q}", '"Name": "upd", "Service": {"Service": "s"}'), ("/v1/operator/autopilot/configuration", '"MaxTrailingLogs": 300'), ("/v1/internal/service-virtual-ip", '"Service": "none"'), ("/v1/agent/service/register", '"Name": "s"')):
        print(f"== PUT {route}".replace(q, "QID"))
        key = good.split('"')[1]
        rest = good.split(",", 1)[1] if "," in good and route != "/v1/coordinate/update" else good.split(",", 1)[1] if route == "/v1/coordinate/update" else ""
        for t in (f"{{{good}}}", f'{{{good}, "Nope": 1}}', "{" + good.replace(key, key.lower(), 1) + "}", f"{{{good}}} x", f"{{{good}}}{{}}", f'{{"{key}": null{", " + rest if rest else ""}}}', f'{{"{key}": [1]{", " + rest if rest else ""}}}', "null", "[]", '"x"', "", "  ", "{bad"):
            plain("PUT", route, t)
        plain("PUT", route + "?dc=nope", f'{{{good}, "Datacenter": "unsu-ref"}}')
        plain("PUT", route, f'{{{good}, "Datacenter": "nope"}}')

    print("== PUT /v1/session/create: LockDelay, TTL, Behavior, Checks")

    def sess(b):
        i = json.loads(b)["ID"]
        v = json.loads(raw("GET", f"/v1/session/info/{i}").body)[0]
        raw("PUT", f"/v1/session/destroy/{i}")
        return ", ".join(f"{k} {json.dumps(v[k])}" for k in ("Name", "Node", "LockDelay", "Behavior", "TTL", "NodeChecks", "ServiceChecks"))

    for t in ('"LockDelay": "5s"', '"LockDelay": 5', '"LockDelay": 0', '"LockDelay": "0"', '"LockDelay": "0s"', '"LockDelay": 5000000000', '"LockDelay": 999', '"LockDelay": 1000', '"LockDelay": 1001', '"LockDelay": "5"', '"LockDelay": ""', '"LockDelay": null', '"LockDelay": 1.5', '"LockDelay": 5e9', '"LockDelay": -1', '"LockDelay": "-1s"',
              '"LockDelay": "60s"', '"LockDelay": "61s"', '"LockDelay": 61', '"LockDelay": true', '"LockDelay": [1]', '"lockdelay": "5s"', '"TTL": 15', '"TTL": "15s"', '"TTL": "15000ms"', '"TTL": "15"', '"TTL": "0s"', '"TTL": null', '"TTL": "24h"', '"TTL": "24h1s"', '"Behavior": ""', '"Behavior": "Release"', '"Behavior": "delete"',
              '"NodeChecks": null', '"NodeChecks": ["none"]', '"Checks": []', '"Checks": null', '"Checks": ["none"]', '"ServiceChecks": [{"ID": "none"}]', '"ServiceChecks": ["none"]', '"ServiceChecks": []', '"ID": "x"', '"Name": 1', '"Node": "base", "Node": "none"'):
        plain("PUT", "/v1/session/create", "{" + ("" if '"Checks"' in t or '"NodeChecks"' in t else '"NodeChecks": [], ') + t + "}", sess)

    print("== POST /v1/query")

    def query(b):
        i = json.loads(b)["ID"]
        v = json.loads(raw("GET", f"/v1/query/{i}").body)[0]
        raw("DELETE", f"/v1/query/{i}")
        return f"ID {'as sent' if i == NONE else 'made'}, " + json.dumps({k: v[k] for k in ("Name", "Service", "DNS")}).replace(" ", "")

    for t in ('{"Name": "a", "Service": {"Service": "s"}, "Nope": 1}', '{"name": "a", "service": {"SERVICE": "s"}}', '{"Name": "a", "Service": {"Service": "s"}, "DNS": {"TTL": "10s"}}', '{"Name": "a", "Service": {"Service": "s"}, "DNS": {"TTL": 10}}',
              '{"Name": "a", "Service": {"Service": "s"}, "DNS": {"TTL": "abc"}}', '{"Name": "a", "Service": {"Service": "s"}, "DNS": {"TTL": "-1s"}}', '{"Name": "a", "Service": {"Service": "s"}, "DNS": null}', '{"Name": "a", "Service": null}', '{"Name": "a", "Service": {"Service": "s", "Tags": "x"}}',
              '{"Name": "a", "Service": {"Service": "s", "Failover": {"NearestN": "1"}}}', f'{{"ID": "{NONE}", "Name": "a", "Service": {{"Service": "s"}}}}', '{"Name": "a", "Service": {"Service": "s"}} x', '{"Name": null, "Service": {"Service": "s"}}', "null", "[]", "", "{bad"):
        plain("POST", "/v1/query", t, query)
    plain("POST", "/v1/query?dc=nope", '{"Name": "a", "Service": {"Service": "s"}, "Datacenter": "unsu-ref"}')
    plain("POST", "/v1/query", '{"Name": "a", "Service": {"Service": "s"}, "Datacenter": "nope"}', query)

    print("== PUT /v1/operator/autopilot/configuration")

    def ap(_):
        v = json.loads(raw("GET", "/v1/operator/autopilot/configuration").body)
        return ", ".join(f"{k} {json.dumps(v[k])}" for k in ("CleanupDeadServers", "LastContactThreshold", "MaxTrailingLogs", "MinQuorum", "ServerStabilizationTime"))

    for t in ('{"LastContactThreshold": 1000000000}', '{"LastContactThreshold": "1s"}', '{"LastContactThreshold": 5}', '{"LastContactThreshold": "5"}', '{"LastContactThreshold": null}', '{"lastcontactthreshold": "3s"}', '{"MaxTrailingLogs": "5"}', '{"MaxTrailingLogs": -1}', '{"MaxTrailingLogs": 1.5}', '{"MinQuorum": -1}',
              '{"CleanupDeadServers": "false"}', '{"CleanupDeadServers": null}', '{"ServerStabilizationTime": -1}', '{"ServerStabilizationTime": "-1s"}'):
        plain("PUT", "/v1/operator/autopilot/configuration", t, ap)

    print("== PUT /v1/txn")
    for t in ('[{"KV": {"Verb": "set", "Key": "a", "Value": "dg==", "Nope": 1}}]', '[{"kv": {"verb": "set", "key": "a", "value": "dg=="}}]', '[{"KV": {"Verb": "SET", "Key": "a"}}]', '[{"KV": {"Verb": "set", "Key": "a"}}]', '[{"KV": {"Verb": "set", "Key": "a", "Value": null}}]', '[{"KV": {"Verb": "set", "Key": "a", "Value": ""}}]',
              '[{"KV": {"Verb": "set", "Key": "a", "Value": "dg"}}]', '[{"KV": {"Verb": "set", "Key": "a", "Value": "d g="}}]', '[{"KV": {"Verb": "set", "Key": "a", "Value": "-_8="}}]', '[{"KV": {"Verb": "set", "Key": "a", "Value": "+/8="}}]', '[{"KV": {"Verb": "set", "Key": "a", "Value": 5}}]', '[{"KV": {"Verb": "set", "Key": "a", "Flags": "5"}}]',
              '[{"KV": {"Verb": "set", "Key": "a", "Flags": -5}}]', '[{"KV": {"Verb": null, "Key": "a"}}]', '[{"KV": {"Key": "a"}}]', "[{}]", "[null]", '[{"KV": null}]', '[{"Nope": {}}]', '[{"KV": {"Verb": "get", "Key": "a"}, "Node": {"Verb": "get", "Node": {"Node": "base"}}}]', "[] x", "null", "{}", '"x"', "", "  ", "[bad"):
        plain("PUT", "/v1/txn", t)
    plain("PUT", "/v1/txn?dc=nope", "[]")


# ---- F12: what a registration stores ------------------------------------------------------------------------------------
@item
def f12():
    from rpc_probe import DC, Session, enc

    sess = Session(S1)
    seq = [0]

    def call(method, body):
        seq[0] += 1
        h, b, _ = sess.call(sess.open(), method, enc({"Datacenter": DC, **body}), seq[0])
        if h.get("Error"):
            return h["Error"]

        def clean(v):
            if isinstance(v, dict):
                return {k: ("N" if k in ("CreateIndex", "ModifyIndex") else clean(x)) for k, x in sorted(v.items())}
            return [clean(x) for x in v] if isinstance(v, list) else v

        return clean(b)

    A = {"Address": "192.0.2.1"}
    put("/v1/catalog/register", {"Node": "http-bare", **A, "Service": {"Service": "http-bare"}, "Check": {"Name": "c"}})
    put("/v1/catalog/register", {"Node": "http-dc", "Datacenter": DC, **A, "NodeMeta": {}, "TaggedAddresses": {}, "Service": {"Service": "http-dc", "Meta": {}, "Tags": [], "Weights": {"Passing": 1, "Warning": 1}}, "Check": {"Name": "c", "Definition": {"HTTP": "http://x", "Interval": "10s", "TTL": "5s"}}})
    put("/v1/txn", [{"Node": {"Verb": "set", "Node": {"Node": "txn-bare", **A}}}, {"Service": {"Verb": "set", "Node": "txn-bare", "Service": {"Service": "txn-bare", "ID": "txn-bare"}}}, {"Check": {"Verb": "set", "Check": {"Node": "txn-bare", "Name": "c", "CheckID": "c"}}}])
    print("Catalog.Register over 0x04 for rpc-bare:", call("Catalog.Register", {"Node": "rpc-bare", **A, "Service": {"Service": "rpc-bare"}, "Check": {"Name": "c"}}))
    put("/v1/agent/service/register", {"Name": "agent-bare"})
    time.sleep(2)
    nodes = {x["Node"]: x for x in call("Catalog.ListNodes", {})["Nodes"]}
    for n in ("http-bare", "http-dc", "txn-bare", "rpc-bare", "server-1"):
        svc = n if n != "server-1" else "agent-bare"
        print(f"== {n}")
        print("  Catalog.ListNodes:   ", json.dumps(nodes[n]))
        print("  Catalog.ServiceNodes:", json.dumps(call("Catalog.ServiceNodes", {"ServiceName": svc})["ServiceNodes"][0]))
        ns = call("Catalog.NodeServices", {"Node": n})["NodeServices"]
        print("  Catalog.NodeServices:", json.dumps({"Node": ns["Node"], "Service": ns["Services"][svc]}))
        print("  Health.NodeChecks:   ", json.dumps(call("Health.NodeChecks", {"Node": n})["HealthChecks"][:1]))
        csn = call("Health.ServiceNodes", {"ServiceName": svc})["Nodes"][0]
        print("  Health.ServiceNodes: ", json.dumps({"Node": csn["Node"], "Service": csn["Service"]}))
        print("  HTTP catalog/service:", short(raw("GET", f"/v1/catalog/service/{svc}").body.decode(), 2000))
        print("  HTTP health/service: ", short(raw("GET", f"/v1/health/service/{svc}").body.decode(), 2000))


# ---- F14: metadata of a txn answer --------------------------------------------------------------------------------------
@item
def f14():
    put("/v1/kv/a", "v")
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "s"}, "Check": {"Name": "c", "CheckID": "c"}})
    kv = lambda verb, key="a", **m: {"KV": {"Verb": verb, "Key": key, **m}}  # noqa: E731
    node = lambda verb, name="n", **m: {"Node": {"Verb": verb, "Node": {"Node": name, "Address": "192.0.2.1", **m}}}  # noqa: E731
    svc = lambda verb, name="s", **m: {"Service": {"Verb": verb, "Node": "n", "Service": {"ID": name, "Service": name, **m}}}  # noqa: E731
    chk = lambda verb, name="c", **m: {"Check": {"Verb": verb, "Check": {"Node": "n", "CheckID": name, "Name": name, **m}}}  # noqa: E731
    V = {"Value": "dg=="}
    cases = [
        ("empty", []), ("KV get", [kv("get")]), ("KV get-tree", [kv("get-tree")]), ("KV get, missing", [kv("get", "none")]), ("KV get-tree, nothing", [kv("get-tree", "none")]), ("KV check-index, wrong", [kv("check-index", Index=1)]),
        ("KV check-session, wrong", [kv("check-session", Session=NONE)]), ("KV check-not-exists, exists", [kv("check-not-exists")]), ("KV check-not-exists, true", [kv("check-not-exists", "none")]), ("KV get-or-empty, missing", [kv("get-or-empty", "none")]),
        ("Node get", [node("get")]), ("Node get, missing", [node("get", "none")]), ("Service get, missing", [svc("get", "none")]), ("Check get, missing", [chk("get", "none")]), ("Service get", [svc("get")]), ("Check get", [chk("get")]),
        ("unknown KV verb", [kv("frob")]), ("unknown Node verb", [node("frob")]), ("unknown Service verb", [svc("frob")]), ("unknown Check verb", [chk("frob")]), ("unknown KV verb with a set", [kv("set", "b", **V), kv("frob")]), ("no operation in the entry", [{}]),
        ("KV set", [kv("set", "b", **V)]), ("KV cas, wrong", [kv("cas", Index=1, **V)]), ("KV delete-cas, wrong", [kv("delete-cas", Index=1)]), ("KV lock, unknown session", [kv("lock", Session=NONE, **V)]), ("KV unlock, wrong", [kv("unlock", Session=NONE)]),
        ("set, then get of a missing key", [kv("set", "b", **V), kv("get", "none")]), ("get of a missing key, then set", [kv("get", "none"), kv("set", "b", **V)]), ("get, then get of a missing key", [kv("get"), kv("get", "none")]), ("two that fail, reads", [kv("get", "x"), kv("get", "y")]), ("two that fail, writes", [kv("cas", Index=1), kv("cas", Index=1)]),
        ("Node set", [node("set")]), ("Node cas, wrong", [node("cas", ModifyIndex=1)]), ("Node delete, missing", [node("delete", "none")]), ("Service set on a missing node", [{"Service": {"Verb": "set", "Node": "none", "Service": {"Service": "s"}}}]), ("Check set for a missing service", [chk("set", "c2", ServiceID="none")]),
        ("Node set, empty name", [node("set", "")]), ("KV set and Node get, missing", [kv("set", "b", **V), node("get", "none")]), ("KV get and Node get", [kv("get"), node("get")]),
    ]
    for label, ops in cases:
        r = raw("PUT", "/v1/txn", ops)
        try:
            v = json.loads(r.body)
        except ValueError:
            print(f"  {label}: {r.code()} {r.body.decode()!r}")
            continue
        meta = {k: x for k, x in v.items() if k not in ("Results", "Errors", "Index")}
        hs = "; ".join(re.sub(r"(Index: )\d+", r"\1N", h) for h in r.headers if h.startswith("X-Consul-") and "Acl" not in h)
        res = "null" if v["Results"] is None else f"{len(v['Results'])}"
        print(f"  {label}: {r.code()}, Results {res}, Errors {re.sub('<uuid>', 'ID', json.dumps(v['Errors']))}, {'metadata ' + json.dumps(meta) + (' Index 0' if v.get('Index') == 0 else ' Index above 0') if meta else 'no metadata'} | {hs or 'no X-Consul headers'}")
    print("== consistency of a read-only transaction")
    for q in ("stale", "consistent", "cached", "index=1&wait=1s"):
        r = raw("PUT", f"/v1/txn?{q}", [kv("get")])
        v = json.loads(r.body)
        print(f"  ?{q}: {r.code()} ConsistencyLevel {v.get('ConsistencyLevel')!r} KnownLeader {v.get('KnownLeader')} | {[h for h in r.headers if h.startswith('X-C') and 'Acl' not in h and 'Index' not in h]}")
    show("KV get", raw("PUT", "/v1/txn", [kv("get")]))
    show("KV get, missing", raw("PUT", "/v1/txn", [kv("get", "none")]))
    show("KV cas, wrong", raw("PUT", "/v1/txn", [kv("cas", Index=1, **V)]))


# ---- F15 ----------------------------------------------------------------------------------------------------------------
@item
def f15():
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "web"}})
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "native", "Port": 1, "Connect": {"Native": True}}})
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "web-proxy", "Kind": "connect-proxy", "Port": 1, "Proxy": {"DestinationServiceName": "web"}}})
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "plain"}})
    p = "/v1/internal/service-virtual-ip"
    for b in ("{}", '{"Service": ""}', '{"Service": "none"}', '{"Service": "none", "ManualVIPs": []}', '{"Service": "none", "ManualVIPs": ["240.9.9.9"]}', '{"Service": "plain"}', '{"Service": "plain", "ManualVIPs": ["240.9.9.1"]}', '{"Service": "web"}', '{"Service": "web", "ManualVIPs": ["240.9.9.2"]}',
              '{"Service": "web", "ManualVIPs": ["240.9.9.2"]}', '{"Service": "native", "ManualVIPs": ["240.9.9.2"]}', '{"Service": "web", "ManualVIPs": ["x"]}', '{"Service": "web", "ManualVIPs": ["2001:db8::1"]}', '{"Service": "web", "ManualVIPs": "240.9.9.2"}', '{"Service": "web", "ManualVIPs": null}', '{"Service": "web", "Nope": 1}',
              '{"service": "web"}', '{"Service": 1}', "null", "[]", "", "  ", "{bad", '{"Service": "web"} x'):
        r = raw("PUT", p, b)
        print(f"  PUT {b!r}: {r.code()} {r.get('Content-Type')} {r.body.decode()!r}")
    for m, q in (("PUT", "?dc=nope"), ("GET", ""), ("POST", ""), ("OPTIONS", "")):
        show(f"{m} {q}", raw(m, p + q, "{}" if m != "GET" else None))
    for q in ("rpc/methods",):
        r = raw("GET", f"/v1/internal/{q}")
        v = json.loads(r.body)
        print(f"  GET /v1/internal/{q}: {r.code()} {r.get('Content-Type')}, a list of {len(v)}, for example {sorted(v)[:3]}")


# ---- asked for later: headers of error answers (F3), no connection limit (F6), discovery_max_stale (F11) ----------------
@item
def f3_headers():
    lead, follow = roles()
    for who, host in (("leader", lead), ("follower", follow)):
        for p in ("session/list", "session/info/nope", "session/node/n", "coordinate/nodes", "coordinate/node/n", "coordinate/datacenters", "catalog/nodes", "catalog/services", "catalog/service/s", "catalog/connect/s", "catalog/node/n",
                  "catalog/node-services/n", "health/node/n", "health/checks/s", "health/service/s", "health/connect/s", "health/state/any", "kv/a", "kv/?recurse", "kv/?keys", "query", "query/nope", "query/nope/execute", "query/nope/explain",
                  "operator/raft/configuration", "operator/autopilot/configuration", "operator/autopilot/health", "operator/autopilot/state", "status/leader"):
            j = "&" if "?" in p else "?"
            for q in ("dc=nope", "filter=("):
                r = raw("GET", f"/v1/{p}{j}{q}", host=host)
                if r.code() != "200":
                    hs = "; ".join(h for h in r.headers if h.split(":")[0] not in ("Date", "Content-Length", "Vary", "X-Consul-Default-Acl-Policy"))
                    print(f"  {who} /v1/{p}{j}{q}: {r.code()} {short(r.body.decode(), 250)!r} | {hs}")
        for p in ("status/leader?ns=default", "status/leader?partition=default", "status/leader?ns=", "status/peers?ns=default", "status/leader?index=abc", "status/leader?dc=nope", "status/leader?stale&consistent"):
            r = raw("GET", f"/v1/{p}", host=host)
            print(f"  {who} /v1/{p}: {r.code()} {r.body.decode()!r}")


@item
def f6_limit(n="300"):
    held = []
    for _ in range(int(n)):
        s = socket.create_connection((S1, 8500), 10)
        s.settimeout(0.02)
        try:
            d = s.recv(100)
            break
        except TimeoutError:
            held.append(s)
    else:
        d = b""
    print(f"  {len(held)} idle connections held of {n}; the next read {d[:35]!r}; a request on the last one held: {raw('GET', '/v1/status/leader', sock=held[-1]).status if held else '-'}")


@item
def f11_discovery():
    lead, follow = roles()
    put("/v1/kv/a", "v")
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "web"}})
    raw("POST", "/v1/query", {"Name": "q", "Service": {"Service": "web"}})
    time.sleep(1)
    for who, host in (("leader", lead), ("follower", follow)):
        print(f"  {who} DebugConfig DiscoveryMaxStale: {json.loads(raw('GET', '/v1/agent/self', host=host).body)['DebugConfig'].get('DiscoveryMaxStale')}")
        for p in ("catalog/datacenters", "catalog/nodes", "catalog/services", "catalog/service/web", "catalog/connect/web", "catalog/node/n", "catalog/node-services/n", "health/node/n", "health/checks/web", "health/service/web", "health/connect/web", "health/state/any",
                  "query", "query/q/execute", "query/q/explain", "kv/a", "kv/?keys", "session/list", "session/node/n", "coordinate/nodes", "coordinate/node/n", "operator/raft/configuration", "status/leader"):
            j = "&" if "?" in p else "?"
            for q in ("", "consistent", "stale", "cached", "max_stale=0s", "max_stale=1ns", "index=1&wait=1s"):
                seen, ages = set(), []
                for _ in range(8):
                    r = raw("GET", f"/v1/{p}{j if q else ''}{q}", host=host)
                    seen.add(f"{r.code()} {r.get('X-Consul-Effective-Consistency') or '-'}")
                    ages.append(int(r.get("X-Consul-Lastcontact") or 0))
                    time.sleep(0.011)
                print(f"  {who} /v1/{p}{j if q else ''}{q}: {sorted(seen)}, contact {'above 0' if any(ages) else '0'}")
        r = raw("PUT", "/v1/txn", [{"KV": {"Verb": "get", "Key": "a"}}], host=host)
        print(f"  {who} read-only txn: {r.code()}, KnownLeader {r.get('X-Consul-Knownleader')}, contact {'0' if r.get('X-Consul-Lastcontact') == '0' else 'above 0'}")


@item
def f20_raw():
    """The bytes of an answer as sent, one short and one long body, each on a connection of its own; read to the close or 1 s."""
    try:
        put("/v1/kv/long", b"y" * 3000)
    except EOFError as e:  # a configured Content-Length above the body
        print(f"  PUT /v1/kv/long: the body ends after {e} bytes")
    for req in ("GET /v1/status/leader", "GET /v1/kv/none", "GET /v1/kv/long", "GET /v1/nope", "PUT /v1/session/destroy/x"):
        s = socket.create_connection((S1, 8500), 10)
        s.sendall(f"{req} HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n".encode())
        s.settimeout(1)
        d, end = b"", "closed by the server"
        try:
            while x := s.recv(65536):
                d += x
        except TimeoutError:
            end = "kept open"
        except OSError as e:
            end = type(e).__name__
        h, _, b = d.partition(b"\r\n\r\n")
        lines = [x for x in h.decode().split("\r\n") if x.split(":")[0] in ("Content-Length", "Transfer-Encoding", "Connection", "Content-Encoding", "Date") or x.startswith("HTTP/")]
        lines = [re.sub(r"Date: \w+, .*", "Date: <now>", x) for x in lines]
        print(f"  {req}: {lines}, body {len(b)} bytes {short(b.decode(), 40)!r}, {end}")


# ---- F17: the RPC port --------------------------------------------------------------------------------------------------
@item
def f17_header(limit="180"):
    from rpc_probe import DC, Session, enc

    head = enc({"Seq": 1, "ServiceMethod": "Status.Leader"})
    body = enc({"Datacenter": DC})
    limit = float(limit)

    def reply(s, sid):
        h = s.read_value(sid, 5)
        return f"reply {json.dumps(h)} {json.dumps(s.read_value(sid, 1))}" if h else f"no reply within 5 s, {s.stream_end(sid) or 'stream open'}"

    def stall(label, first, before=False, drip=0, rest=None, after=None):
        s = Session(S1)
        sid = s.open()
        if before:
            s.send(sid, head + body)
            s.read_value(sid, 5)
            s.read_value(sid, 1)
        t = time.monotonic()
        s.send(sid, first)
        n = 0
        end = None
        while time.monotonic() - t < (after or limit):
            with s.cv:
                s.cv.wait(1)
            end = s.stream_end(sid)
            if end:
                break
            if drip and n < len(rest) and time.monotonic() - t > (n + 1) * drip:
                s.send(sid, rest[n : n + 1])
                n += 1
        out = f"ended after {time.monotonic() - t:.1f} s: {re.sub(r'[0-9.]+s ', '', '; '.join(end))}" if end else f"stream still open after {time.monotonic() - t:.0f} s"
        if not end and rest is not None:
            s.send(sid, rest[n:])
            out += f"; the rest sent: {reply(s, sid)}"
        other = s.open()
        try:
            s.send(other, enc({"Seq": 2, "ServiceMethod": "Status.Leader"}) + body)
            out += f"; another stream of the session: {'answers' if s.read_value(other, 5) else 'no answer'}"
        except OSError as e:
            out += f"; another stream: {type(e).__name__}"
        return f"  {label}: {out}"

    cases = [
        ("1 byte of the header", head[:1], {"rest": head[1:] + body}),
        ("half of the header", head[: len(head) // 2], {"rest": head[len(head) // 2 :] + body}),
        ("all but the last byte of the header", head[:-1], {"rest": head[-1:] + body}),
        ("a header, one byte every 2 s", head[:1], {"rest": head[1:] + body, "drip": 2}),
        ("nothing on a new stream", b"", {"rest": head + body}),
        ("a call answered, then 1 byte of the next header", head[:1], {"before": True, "rest": head[1:] + body}),
        ("a call answered, then nothing", b"", {"before": True, "rest": head + body}),
        ("a whole header, no body", head, {"rest": body}),
        ("a whole header, half of the body", head + body[: len(body) // 2], {"rest": body[len(body) // 2 :]}),
        ("a body, one byte every 2 s", head, {"rest": body, "drip": 2}),
        ("1 byte of the header, the rest after 60 s", head[:1], {"rest": head[1:] + body, "after": 60}),
    ]
    got = {}

    def one(c):
        got[c[0]] = stall(c[0], c[1], **c[2])

    ts = [threading.Thread(target=one, args=(c,)) for c in cases]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    for c in cases:
        print(got.get(c[0], f"  {c[0]}: the probe failed"))
    s = Session(S1)
    sids = [s.open() for _ in range(300)]
    for sid in sids:
        s.send(sid, head[:1])
    time.sleep(1)
    sid = s.open()
    s.send(sid, head + body)
    print(f"  300 streams stalled after 1 byte, then a call on a 301st: {reply(s, sid)}; events {[x for _, x in s.events][:3]}")


@item
def f17_split():
    """Header and body each finish within 5 s of their own start, but not of the first byte."""
    from rpc_probe import DC, Session, enc

    head = enc({"Seq": 1, "ServiceMethod": "Status.Leader"})
    body = enc({"Datacenter": DC})
    for label, parts in (
        ("header in two parts 3 s apart, no body", [(0, head[:1]), (3, head[1:])]),
        ("header in two parts 3 s apart, the body 3 s later", [(0, head[:1]), (3, head[1:]), (6, body)]),
        ("header in two parts 3 s apart, the body 3 s later in two parts 1 s apart", [(0, head[:1]), (3, head[1:]), (6, body[:1]), (7, body[1:])]),
        ("header in two parts 4 s apart with half the body, the rest 4 s later", [(0, head[:1]), (4, head[1:] + body[:5]), (8, body[5:])]),
    ):
        s = Session(S1)
        sid = s.open()
        t0 = time.monotonic()
        for at, part in parts:
            while time.monotonic() - t0 < at and not s.stream_end(sid):
                time.sleep(0.02)
            if s.stream_end(sid):
                break
            s.send(sid, part)
        while not s.stream_end(sid) and time.monotonic() - t0 < 12 and not (len(parts) > 2 and time.monotonic() - t0 > parts[-1][0] + 0.5):
            time.sleep(0.02)
        if s.stream_end(sid):
            print(f"  {label}: stream ended {time.monotonic() - t0:.1f} s after the first byte")
        else:
            h = s.read_value(sid, 2)
            print(f"  {label}: {'answered' if h else 'no answer'} {json.dumps(h)}")


# ---- reads: what the catalog and health reads left open -----------------------------------------------------------------
@item
def reads_filter():
    A = {"Node": "n", "Address": "192.0.2.1"}
    put("/v1/catalog/register", {**A, "Service": {"Service": "s"}, "Checks": [
        {"Name": "ten", "ServiceID": "s", "Interval": "7s", "Definition": {"HTTP": "http://x", "Interval": "10s", "Timeout": "500ms", "DeregisterCriticalServiceAfter": "1m"}},
        {"Name": "ttl", "ServiceID": "s", "Definition": {"Interval": "20s", "TTL": "5s"}},
        {"Name": "none", "ServiceID": "s"}]})
    fields = ["Interval", "Timeout", "DeregisterCriticalServiceAfter", "TTL"]
    exprs = [f"Definition.Interval {x}" for x in ('== "10s"', "== 10s", "== 10000000000", '== "10000000000"', '!= "10s"', "!= 10000000000", "is empty", "is not empty", 'contains "10"', 'matches "10"')]
    exprs += [f"Definition.{f}{x}" for f in fields[1:] for x in (' == "10s"', " == 10000000000", ' != "10s"', " is empty")]
    exprs += [f"Definition.{f}Duration{x}" for f in fields for x in (' == "10s"', " == 10000000000", ' == "10000000000"', " is empty")]
    exprs += ['Definition.HTTP == "http://x"', "Definition is empty", "Definition.Nope == 1", "Nope == 1"]
    # the fields beside Definition, and how a literal or an operator that does not fit is refused
    exprs += ['Interval == "7s"', 'Interval != "7s"', 'Interval contains "7"', 'Interval matches "7"', "Interval is empty", "Interval == 7", 'Timeout == ""', 'Type == "http"', "ExposedPort == 0", 'ExposedPort == "0"', 'ExposedPort == "abc"', "ExposedPort is empty", "ServiceTags is empty", 'Name == "ten"', "CreateIndex > 0", "Output == \"\" and Nope == 1"]
    from urllib.parse import quote

    def ask(route, e, extra=""):
        r = raw("GET", f"{route}?filter={quote(e, safe='')}{extra}")
        if r.code() != "200":
            return f"{r.code()} {r.body.decode()!r}"
        v = json.loads(r.body)
        return "matches " + json.dumps([c["Name"] for c in v] if "/service/" not in route else [x["Service"]["Service"] for x in v])

    for e in exprs:
        got = {route: ask(route, e) for route in ("/v1/health/node/n", "/v1/health/checks/s", "/v1/health/state/any")}
        first = got["/v1/health/node/n"]
        # server-1 has checks of its own on state/any
        same = all(g.replace(', "Serf Health Status"', "").replace('"Serf Health Status", ', "").replace('"Serf Health Status"', "") == first for g in got.values())
        print(f"  {e}: " + (first if same else json.dumps(got)))
    print("== /v1/health/service/s")
    for pre, post in (("Checks.", ""), ("any Checks as c { c.", " }")):
        for e in ["Definition.HTTP == \"http://x\"", 'Name == "ten"', "Status == critical"] + [x for x in exprs if x.startswith("Definition.") and "HTTP" not in x and not (pre != "Checks." and "Interval ==" not in x)]:
            print(f"  {pre}{e}{post}: {ask('/v1/health/service/s', pre + e + post)}")
    for e in ('all Checks as c { c.Definition.Interval != "30s" }', "Checks is empty", "Checks is not empty", "Nope == 1", "Checks.Nope == 1", "any Checks as c { c.Nope == 1 }", "Service.Nope == 1"):
        print(f"  {e}: {ask('/v1/health/service/s', e)}")
        print(f"    with ?cached: {ask('/v1/health/service/s', e, '&cached')}")
    print("== the same over 0x04, Health.NodeChecks with Filter")
    from rpc_probe import DC, Session, enc

    sess = Session(S1)
    for n, e in enumerate(x for x in exprs if "Interval" in x or "TTL" in x or "Nope" in x):
        h, b, _ = sess.call(sess.open(), "Health.NodeChecks", enc({"Datacenter": DC, "Node": "n", "Filter": e}), n + 1)
        print(f"  {e}: {h['Error']!r}" if h.get("Error") else f"  {e}: matches {json.dumps([c['Name'] for c in b['HealthChecks']])}")


@item
def reads_dc():
    DC = json.loads(raw("GET", "/v1/catalog/datacenters").body)[0]
    for q in ("", "?dc=", f"?dc={DC}", "?dc=nope", "?dc=nope&cached", "?dc=nope&stale", "?ns=x", "?index=abc", "?stale&consistent"):
        show(f"GET /v1/catalog/datacenters{q}", raw("GET", f"/v1/catalog/datacenters{q}"))


@item
def reads_cache():
    put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "s"}})
    bad = "Nope%20%3D%3D%201"
    for route, good in (("/v1/catalog/services", "ServiceName%20%3D%3D%20s"), ("/v1/catalog/service/s", "ServiceName%20%3D%3D%20s"), ("/v1/health/service/s", "Service.Service%20%3D%3D%20s"), ("/v1/catalog/datacenters", bad)):
        for q in (*(("dc=nope", "index=1&wait=1s&dc=nope") if "health" in route else ()), f"filter={bad}", f"cached&filter={bad}", f"cached&filter={bad}", "cached&filter=%28", "cached&dc=nope", "cached&dc=nope", "cached", "cached", f"cached&filter={bad}", f"cached&filter={good}", f"cached&filter={good}", f"cached&stale&filter={bad}", f"cached&index=1&wait=1s&filter={bad}"):
            t = time.monotonic()
            try:
                show(f"GET {route}?{q}", raw("GET", f"{route}?{q}", timeout=150))
            except TimeoutError:
                print(f"--- GET {route}?{q}\n    no answer")
            if time.monotonic() - t > 0.9:
                print(f"    after {time.monotonic() - t:.1f} s")


@item
def reads_checkid():
    from rpc_probe import DC, Session, enc

    sess = Session(S1)
    seq = [0]

    def call(method, body):
        seq[0] += 1
        h, b, _ = sess.call(sess.open(), method, enc({"Datacenter": DC, **body}), seq[0])
        return h.get("Error") or b

    A = {"Address": "192.0.2.1"}
    cases = [
        ("Name alone", {"Check": {"Name": "c x"}}),
        ("CheckID alone", {"Check": {"CheckID": "id"}}),
        ("neither", {"Check": {"Status": "passing"}}),
        ("an empty Check", {"Check": {}}),
        ("both empty", {"Check": {"Name": "", "CheckID": ""}}),
        ("Name of spaces", {"Check": {"Name": " "}}),
        ("in Checks, Name alone", {"Checks": [{"Name": "a"}, {"Name": "b"}]}),
        ("in Checks, neither", {"Checks": [{"Name": "a"}, {"Output": "o"}]}),
        ("in Checks, neither, twice", {"Checks": [{"Output": "1"}, {"Output": "2"}]}),
        ("in Checks, the same Name twice", {"Checks": [{"Name": "a", "Output": "1"}, {"Name": "a", "Output": "2"}]}),
        ("with a service, neither", {"Service": {"Service": "s"}, "Check": {"ServiceID": "s"}}),
        ("with a service it does not name, Name alone", {"Service": {"Service": "s"}, "Check": {"Name": "c"}}),
        ("Node of the check left out against another", {"Check": {"Name": "c", "Node": "other"}}),
        ("ServiceID unknown", {"Check": {"Name": "c", "ServiceID": "none"}}),
    ]
    show_c = lambda c: {k: v for k, v in sorted(c.items()) if k in ("CheckID", "Name", "Node", "Output", "ServiceID", "ServiceName", "Status")}  # noqa: E731
    for i, (label, extra) in enumerate(cases):
        print(f"== {label}: {json.dumps(extra)}")
        r = raw("PUT", "/v1/catalog/register", {"Node": f"h{i}", **A, **extra})
        ans = f"{r.code()} {r.body.decode()!r}"
        rpc = call("Catalog.Register", {"Node": f"r{i}", **A, **extra})
        print(f"  HTTP answer: {ans}\n  RPC answer:  {rpc!r}")
        stored = []
        for how, n in (("HTTP", f"h{i}"), ("RPC", f"r{i}")):
            b = call("Health.NodeChecks", {"Node": n})
            stored.append([{**c, "Node": "<node>" if c["Node"] == n else c["Node"], "CreateIndex": 0, "ModifyIndex": 0} for c in b["HealthChecks"] or []])
            node = call("Catalog.NodeServices", {"Node": n})["NodeServices"]
            print(f"  sent by {how}, stored: node {'yes' if node else 'no'}, checks {json.dumps([show_c(c) for c in b['HealthChecks'] or []])}")
        print(f"  the two stored alike in every field: {stored[0] == stored[1]}")
        print(f"  on /v1/health/node: {json.dumps([show_c(c) for c in json.loads(raw('GET', f'/v1/health/node/h{i}').body)])}")
    r = raw("PUT", "/v1/txn", [{"Check": {"Verb": "set", "Check": {"Node": "h0", "Name": "t"}}}])
    print(f"== the same in a txn, Name alone: {r.code()} {short(r.body.decode())!r}")
    r = raw("PUT", "/v1/txn", [{"Check": {"Verb": "set", "Check": {"Node": "h0"}}}])
    print(f"== the same in a txn, neither: {r.code()} {short(r.body.decode())!r}")


# ---- W1 to W20, W23: what the write routes left open -----------------------------------------------------------------------
NODE = {"Address": "192.0.2.1"}


def say(label, r, more="", limit=900):
    """One line: status, the headers that tell something, body, and what is stored."""
    hs = "; ".join(re.sub(r"(Index: |Lastcontact: )[1-9]\d*", r"\1N", h) for h in r.headers if re.match(r"X-Consul-(?!Default-Acl)|Allow|Connection|Location", h))
    print(f"  {label}: {r.code()}{' [' + hs + ']' if hs else ''} {short(r.body.decode('utf-8', 'backslashreplace'), limit)!r}{'; ' + more if more else ''}")
    return r


def kv_state(key):
    r = raw("GET", f"/v1/kv/{key}?raw")
    return f"stored {short(r.body.decode('utf-8', 'backslashreplace'), 60)!r}" if r.code() == "200" else "not stored"


def node_state(name):
    v = json.loads(raw("GET", f"/v1/catalog/node/{name}").body)
    return "stored" if v else "not stored"


def rpc(method, body):
    from rpc_probe import DC, Session, enc

    s = Session(S1)
    h, b, _ = s.call(s.open(), method, enc({"Datacenter": DC, **body}), 1)
    s.close()
    return h.get("Error") or b


@item
def w1():
    """Parameters and headers that belong to reads, on writes."""
    params = [("", ()), ("index=abc", ()), ("wait=abc", ()), ("stale&consistent", ()), ("max_stale=abc", ()), ("max_stale=1s&consistent", ()), ("near=x&cached", ()), ("ns=x", ()), ("ns=default", ()), ("ns=", ()), ("partition=x", ()), ("", ("Cache-Control: max-age=abc",))]
    put("/v1/catalog/register", {"Node": "sess", **NODE})
    sid = lambda: json.loads(put("/v1/session/create", {"Node": "sess", "NodeChecks": []}).body)["ID"]  # noqa: E731
    qid = lambda name: json.loads(raw("POST", "/v1/query", {"Name": name, "Service": {"Service": "s"}}).body)["ID"]  # noqa: E731
    count = lambda p: len(json.loads(raw("GET", p).body))  # noqa: E731
    keep = sid()
    late = []

    def ask(label, method, path, body, state):
        print(f"== {method} {label}")
        for i, (qs, hs) in enumerate(params):
            p, b, before = path(i) if callable(path) else path, body(i) if callable(body) else body, state(i, None)[0]
            r = raw(method, f"{p}?{qs}" if qs else p, b, headers=hs)
            say(qs or (hs[0] if hs else "nothing"), r, state(i, before)[1])

    def kv(i, before):
        return None, kv_state(f"p{i}")

    def dele(i, before):
        if before is None:
            put(f"/v1/kv/d{i}", "x")
            return "x", ""
        return None, "still there" if kv_state(f"d{i}") != "not stored" else "deleted"

    def counted(path):
        def f(i, before):
            n = count(path)
            return n, "" if before is None else ("carried out" if n != before else "not carried out")

        return f

    ask("/v1/kv/<key>", "PUT", lambda i: f"/v1/kv/p{i}", "v", kv)
    ask("/v1/kv/<key>", "DELETE", lambda i: f"/v1/kv/d{i}", None, dele)
    ask("/v1/catalog/register", "PUT", "/v1/catalog/register", lambda i: {"Node": f"n{i}", **NODE}, lambda i, b: (None, node_state(f"n{i}")))

    def dereg(i, before):
        if before is None:
            put("/v1/catalog/register", {"Node": f"g{i}", **NODE})
            return 1, ""
        return None, "still there" if node_state(f"g{i}") == "stored" else "gone"

    ask("/v1/catalog/deregister", "PUT", "/v1/catalog/deregister", lambda i: {"Node": f"g{i}"}, dereg)
    ask("/v1/session/create", "PUT", "/v1/session/create", {"Node": "sess", "NodeChecks": []}, counted("/v1/session/list"))
    ask("/v1/session/renew/<id>", "PUT", f"/v1/session/renew/{keep}", None, lambda i, b: (None, ""))
    ask("/v1/session/destroy/<id>", "PUT", lambda i: f"/v1/session/destroy/{sid()}", None, counted("/v1/session/list"))
    ask("/v1/txn, a set", "PUT", "/v1/txn", lambda i: [{"KV": {"Verb": "set", "Key": f"t{i}", "Value": "dg=="}}], lambda i, b: (None, kv_state(f"t{i}")))
    ask("/v1/txn, a get", "PUT", "/v1/txn", [{"KV": {"Verb": "get", "Key": "p0"}}], lambda i, b: (None, ""))
    ask("/v1/query", "POST", "/v1/query", lambda i: {"Name": f"q{i}", "Service": {"Service": "s"}}, counted("/v1/query"))
    ask("/v1/query/<id>", "PUT", lambda i: f"/v1/query/{qid(f'u{i}')}", lambda i: {"Name": f"changed{i}", "Service": {"Service": "s"}}, lambda i, b: (None, "changed" if f'"changed{i}"' in raw("GET", "/v1/query").body.decode() else "unchanged"))
    ask("/v1/query/<id>", "DELETE", lambda i: f"/v1/query/{qid(f'x{i}')}", None, counted("/v1/query"))
    ask("/v1/operator/autopilot/configuration", "PUT", "/v1/operator/autopilot/configuration", lambda i: {"MaxTrailingLogs": 300 + i}, lambda i, b: (None, "stored" if f'"MaxTrailingLogs":{300 + i},' in raw("GET", "/v1/operator/autopilot/configuration").body.decode() else "not stored"))
    print("== PUT /v1/coordinate/update")
    coord = {"Vec": [0] * 8, "Error": 1.5, "Adjustment": 0, "Height": 1e-5}
    for i, (qs, hs) in enumerate(params):
        put("/v1/catalog/register", {"Node": f"c{i}", **NODE})
        late.append((qs or (hs[0] if hs else "nothing"), raw("PUT", f"/v1/coordinate/update{'?' + qs if qs else ''}", {"Node": f"c{i}", "Coord": coord}, headers=hs), f"c{i}"))
    time.sleep(12)
    for label, r, name in late:
        say(label, r, "stored" if raw("GET", f"/v1/coordinate/node/{name}").code() == "200" else "not stored")
    print("== what is refused first, PUT /v1/kv with 524289 bytes")
    big = b"x" * 524289
    for qs in ("", "ns=x", "flags=abc", "cas=1&acquire=x", "acquire=", "cas=abc", "dc=nope", "index=abc", "flags=abc&cas=1&acquire=x", "cas=1&acquire=x&ns=x", "flags=abc&ns=x"):
        say(f"PUT /v1/kv/big?{qs}, 524289 bytes", raw("PUT", f"/v1/kv/big?{qs}", big), kv_state("big"))
        say(f"PUT /v1/kv/big?{qs}, 1 byte", raw("PUT", f"/v1/kv/big?{qs}", b"x"), kv_state("big"))
        raw("DELETE", "/v1/kv/big")
    for m, p in (("PUT", "/v1/kv/?ns=x"), ("DELETE", "/v1/kv/?ns=x"), ("PUT", "/v1/kv/%2Fa?ns=x"), ("PUT", "/v1/kv/%2Fa?flags=abc"), ("PUT", "/v1/kv/%2Fa?cas=1&acquire=x"), ("PUT", "/v1/kv/k?ns=x&partition=y"), ("POST", "/v1/kv/k?ns=x"), ("PUT", "/v1/catalog/nodes?ns=x"), ("PUT", "/v1/nope?ns=x")):
        say(f"{m} {p}", raw(m, p, b"x"))
    for p, b in (("/v1/catalog/register?ns=x", b"{"), ("/v1/catalog/register?ns=x", b" " * 524289), ("/v1/session/create?ns=x", b"{"), ("/v1/session/create?dc=nope", b"{"), ("/v1/txn?ns=x", b"{"), ("/v1/txn?dc=nope", b"{"), ("/v1/session/renew/x?ns=x", b""), ("/v1/session/renew/?ns=x", b"")):
        say(f"PUT {p}, body {short(b.decode())!r}", raw("PUT", p, b))


@item
def w2():
    """A value of the wrong type under every key of the bodies: the Go names in the text."""
    n = [0]

    def reg(path, bad):
        """path: keys down to the bad value; a number stands for a list around the next."""
        n[0] += 1
        body = bad
        for k in reversed(path):
            body = [body] if k == 0 else {k: body}
        base = {"Node": f"n{n[0]}", **NODE}
        if path[0] == "Service" and isinstance(body["Service"], dict):
            body["Service"] = {"Service": "s", **body["Service"]}
        if path[0] == "Check" and isinstance(body["Check"], dict):
            body["Check"] = {"Name": "c", **body["Check"]}
        r = raw("PUT", "/v1/catalog/register", {**base, **body})
        name = ".".join("[]" if k == 0 else k for k in path)
        ans = r.body.decode()
        print(f"  {name} = {json.dumps(bad)}: {r.code()} {ans!r}{'; ' + node_state(base['Node']) if r.code() == '200' or 'cannot unmarshal' not in ans else ''}")

    print("== PUT /v1/catalog/register, the cases of the question")
    for path, bad in ((["ID"], 5), (["Checks"], {}), (["Checks", 0, "Name"], 5), (["Check", "CheckID"], 5), (["Check", "Definition"], 5), (["Check", "Definition", "HTTP"], 5), (["Check", "Definition", "Interval"], True), (["Check", "Definition", "Interval"], 1.5),
                      (["Check", "Definition", "OutputMaxSize"], "1"), (["Check", "Definition", "Header"], {"a": "b"}), (["Service", "Kind"], 5), (["Service", "Tags"], [1]), (["Service", "Weights", "Passing"], "1"), (["Service", "TaggedAddresses", "lan", "Port"], "1"),
                      (["Service", "Proxy", "Mode"], 5), (["Service", "Proxy", "Upstreams", 0, "LocalBindPort"], "1")):
        reg(path, bad)
    print("== PUT /v1/catalog/register, the other keys")
    S, N, B, L, M = 5, "1", "x", {}, 5  # wrong for a string, a number, a bool, a list, a map or struct
    top = [("Node", S), ("Address", S), ("Datacenter", S), ("TaggedAddresses", M), ("NodeMeta", M), ("Service", M), ("Check", M), ("Checks", M), ("SkipNodeUpdate", B)]
    chk = [("Node", S), ("Name", S), ("Status", S), ("Notes", S), ("Output", S), ("ServiceID", S), ("ServiceName", S), ("ServiceTags", L), ("Type", S), ("Interval", S), ("Timeout", S), ("ExposedPort", N)]
    defi = [("Timeout", True), ("DeregisterCriticalServiceAfter", True), ("TTL", True), ("TTL", 1.5), ("TTL", "x"), ("Interval", []), ("Interval", {}), ("TLSServerName", S), ("TLSSkipVerify", B), ("Header", M), ("Header", {"a": [1]}), ("Method", S), ("Body", S), ("DisableRedirects", B), ("TCP", S), ("TCPUseTLS", B), ("UDP", S), ("H2PING", S),
            ("H2PingUseTLS", B), ("OSService", S), ("ScriptArgs", L), ("ScriptArgs", [1]), ("DockerContainerID", S), ("Shell", S), ("GRPC", S), ("GRPCUseTLS", B), ("AliasNode", S), ("AliasService", S), ("SessionName", S)]
    svc = [("ID", S), ("Service", S), ("Address", S), ("Port", N), ("SocketPath", S), ("Meta", M), ("Meta", {"a": 1}), ("Tags", L), ("TaggedAddresses", M), ("Weights", M), ("EnableTagOverride", B), ("Connect", M), ("Proxy", M), ("Locality", M), ("Ports", M)]
    prox = [("DestinationServiceName", S), ("DestinationServiceID", S), ("LocalServiceAddress", S), ("LocalServicePort", N), ("LocalServiceSocketPath", S), ("Config", M), ("Upstreams", L), ("MeshGateway", M), ("Expose", M), ("TransparentProxy", M), ("AccessLogs", M), ("EnvoyExtensions", L), ("MutualTLSMode", S)]
    ups = [("DestinationType", S), ("DestinationName", S), ("DestinationNamespace", S), ("Datacenter", S), ("LocalBindAddress", S), ("LocalBindSocketPath", S), ("Config", M), ("MeshGateway", M), ("CentrallyConfigured", B)]
    for k, v in top:
        reg([k], v)
    for k, v in chk:
        reg(["Check", k], v)
    for k, v in chk[:3]:
        reg(["Checks", 0, k], v)
    for k, v in defi:
        reg(["Check", "Definition", k], v)
    for k, v in svc:
        reg(["Service", k], v)
    for path, v in ((["TaggedAddresses", "lan"], 5), (["TaggedAddresses", "lan", "Address"], 5), (["Weights", "Warning"], "1"), (["Connect", "Native"], "x"), (["Connect", "SidecarService"], 5), (["Locality", "Region"], 5)):
        reg(["Service", *path], v)
    for k, v in prox:
        reg(["Service", "Proxy", k], v)
    for k, v in ups:
        reg(["Service", "Proxy", "Upstreams", 0, k], v)
    for path, v in ((["MeshGateway", "Mode"], 5), (["Expose", "Checks"], "x"), (["Expose", "Paths"], {}), (["Expose", "Paths", 0, "ListenerPort"], "1"), (["Expose", "Paths", 0, "Path"], 5), (["TransparentProxy", "OutboundListenerPort"], "1"), (["TransparentProxy", "DialedDirectly"], "x"), (["AccessLogs", "Enabled"], "x")):
        reg(["Service", "Proxy", *path], v)

    def other(method, path, bodies):
        print(f"== {method} {path}")
        for b in bodies:
            say(b, raw(method, path, b))

    other("PUT", "/v1/coordinate/update", ('{"Coord":5}', '{"Coord":{"Vec":["x"]}}', '{"Coord":{"Vec":5}}', '{"Coord":{"Error":"x"}}', '{"Coord":{"Height":true}}', '{"Node":5}', '{"Segment":5}', '{"Datacenter":5}'))
    other("PUT", "/v1/txn", ("[5]", "5", "{}", '"x"', '[{"KV":5}]', '[{"KV":{"Verb":5}}]', '[{"KV":{"Verb":"set","Key":5}}]', '[{"KV":{"Verb":"set","Key":"k","Value":5}}]', '[{"KV":{"Verb":"set","Key":"k","Flags":"1"}}]', '[{"KV":{"Verb":"set","Key":"k","Flags":-1}}]', '[{"KV":{"Verb":"set","Key":"k","Index":"1"}}]', '[{"KV":{"Verb":"set","Key":"k","Session":5}}]',
                             '[{"Node":5}]', '[{"Node":{"Verb":5}}]', '[{"Node":{"Node":5}}]', '[{"Node":{"Node":{"Address":5}}}]', '[{"Node":{"Node":{"ID":5}}}]', '[{"Node":{"Node":{"Meta":5}}}]', '[{"Service":5}]', '[{"Service":{"Node":5}}]', '[{"Service":{"Service":5}}]', '[{"Service":{"Service":{"Port":"1"}}}]', '[{"Service":{"Service":{"Tags":[1]}}}]', '[{"Service":{"Service":{"Weights":{"Passing":"1"}}}}]',
                             '[{"Check":5}]', '[{"Check":{"Check":5}}]', '[{"Check":{"Check":{"Name":5}}}]', '[{"Check":{"Check":{"CheckID":5}}}]', '[{"Check":{"Check":{"Definition":5}}}]', '[{"Check":{"Check":{"Definition":{"HTTP":5}}}}]', '[{"Check":{"Check":{"Definition":{"Interval":true}}}}]', '[{"Check":{"Check":{"Definition":{"Interval":"x"}}}}]'))
    other("PUT", "/v1/session/create", ("5", '{"Name":5}', '{"Node":5}', '{"NodeChecks":5}', '{"NodeChecks":[5]}', '{"ServiceChecks":5}', '{"ServiceChecks":[5]}', '{"ServiceChecks":[{"ID":5}]}', '{"Checks":5}', '{"Behavior":5}', '{"TTL":5}', '{"LockDelay":"x"}'))
    other("PUT", "/v1/catalog/deregister", ('{"Node":5}', '{"ServiceID":5}', '{"CheckID":5}', '{"Datacenter":5}', "[]", "5"))
    other("POST", "/v1/query", ('{"Name":5}', '{"Session":5}', '{"Token":5}', '{"Template":5}', '{"Template":{"Type":5}}', '{"Template":{"RemoveEmptyTags":"x"}}', '{"Service":5}', '{"Service":{"Service":5}}', '{"Service":{"Failover":5}}', '{"Service":{"Failover":{"NearestN":"1"}}}', '{"Service":{"Failover":{"Datacenters":5}}}', '{"Service":{"OnlyPassing":"x"}}', '{"Service":{"Tags":5}}', '{"Service":{"NodeMeta":5}}', '{"Service":{"IgnoreCheckIDs":5}}', '{"Service":{"IgnoreCheckIDs":[5]}}', '{"DNS":5}', '{"DNS":{"TTL":5}}', "[]"))
    other("PUT", "/v1/operator/autopilot/configuration", ('{"CleanupDeadServers":"x"}', '{"LastContactThreshold":true}', '{"LastContactThreshold":"x"}', '{"LastContactThreshold":1.5}', '{"MaxTrailingLogs":"1"}', '{"MaxTrailingLogs":-1}', '{"MinQuorum":"1"}', '{"MinQuorum":-1}', '{"ServerStabilizationTime":[]}', "[]"))


@item
def w3():
    """Keys that the msgpack form of a registration has."""
    cases = [('"Token":"x"', None), ('"CreateIndex":1', None), ('"ModifyIndex":1', None), ('"RaftIndex":{}', None), ('"PeerName":"p"', None), ('"SkipNodeUpdate":true', None), ('"EntMeta":{}', None), ('"EnterpriseMeta":{}', None), ('"AllowStale":true', None), ('"Locality":{"Region":"r"}', None), ('"NodeName":"x"', None),
             (None, '"LocallyRegisteredAsSidecar":true'), (None, '"Proxy":{"destination_service_name":"x"}'), (None, '"Proxy":{"DestinationServiceName":"x"}'), (None, '"Proxy":{"Config":{"a_b":1}}'), (None, '"CreateIndex":1'), (None, '"ModifyIndex":1'), (None, '"PeerName":"p"'), (None, '"Datacenter":"unsu-ref"'), (None, '"ContentHash":"x"'),
             (None, '"Namespace":"default"'), (None, '"Partition":"default"'), (None, '"Nope":1'), (None, '"Name":"x"'), (None, '"tagged_addresses":{}'), (None, '"TaggedAddresses":{"lan":{"address":"192.0.2.2","port":7}}'), (None, '"TaggedAddresses":{"lan":{"Address":"192.0.2.2","Nope":7}}'), (None, '"Weights":{"Passing":3}'), (None, '"Weights":{"Nope":3}'), (None, '"Weights":null'), (None, '"Weights":{}'),
             (None, '"Connect":{"Native":true}'), (None, '"Connect":{"native":true}'), (None, '"Connect":{"Nope":true}'), (None, '"Connect":{"SidecarService":{}}'), (None, '"Port":1,"Connect":{"native":true}'), (None, '"Connect":{"sidecar_service":{"Nope":1}}'), (None, '"Connect":{"SidecarService":{"Nope":1}}'), (None, '"Ports":[]'), (None, '"Locality":{"Region":"r"}'), (None, '"Locality":{"Nope":"r"}')]
    cases += [(None, f'"Proxy":{{{c}}}') for c in ('"Nope":1', '"MutualTLSMode":"x"', '"DestinationServiceName":"a","destination_service_name":"b"', '"destination_service_name":"b","DestinationServiceName":"a"', '"local_service_port":5', '"mesh_gateway":{"mode":"local"}', '"MeshGateway":{"Nope":1}', '"Expose":{"Nope":1}', '"Expose":{"Paths":[{"Nope":1}]}', '"Expose":{"Paths":[{"listener_port":5,"LocalPathPort":6}]}', '"Upstreams":[{"Nope":1}]',
                                                   '"Upstreams":[{"destination_name":"u","local_bind_port":1}]', '"upstreams":[{"DestinationName":"u"}]', '"TransparentProxy":{"Nope":1}', '"TransparentProxy":{"outbound_listener_port":5}', '"transparent_proxy":{"OutboundListenerPort":5}', '"AccessLogs":{"Nope":1}', '"Config":{"A":{"Nope":1}}')]
    cases += [("CHECK", c) for c in ('"CreateIndex":1', '"PeerName":"p"', '"Datacenter":"unsu-ref"', '"Namespace":"default"', '"Partition":"default"', '"Nope":1', '"id":"x"', '"Definition":{"Nope":1}', '"Definition":{"IntervalDuration":5}', '"Definition":{"interval":"10s"}', '"Definition":{"tls_skip_verify":true}', '"Definition":{"OutputMaxSize":1}', '"Definition":{"Interval":true}', '"Definition":{"Interval":1.5}', '"Definition":{"Interval":[]}', '"Definition":{"Interval":{},"HTTP":"http://x"}', '"Definition":{"TTL":true,"Timeout":1.5}')]
    for i, (top, svc) in enumerate(cases):
        name = f"n{i}"
        base = f'"Node":"{name}","Address":"192.0.2.1"'
        inner = '"Service":{"Service":"s"%s}' % ("," + svc if svc and top != "CHECK" else "")
        body = "{%s,%s%s}" % (base, f'"Check":{{"Name":"c",{svc}}}' if top == "CHECK" else inner, "," + top if top and top != "CHECK" else "")
        r = raw("PUT", "/v1/catalog/register", body)
        say(top + ": " + svc if top == "CHECK" else (top or "Service: " + svc), r, "" if r.code() == "200" else node_state(name))
        if r.code() == "200":
            peer = {"PeerName": "p"} if "PeerName" in body else {}
            ns = rpc("Catalog.NodeServices", {"Node": name, **peer})["NodeServices"]
            if not ns:
                print("      the node is not there without a peer:", node_state(name))
                continue

            def keep(d):
                """d without the fields that hold nothing."""
                if not isinstance(d, dict):
                    return [keep(x) for x in d] if isinstance(d, list) else d
                d = {k: keep(v) for k, v in sorted(d.items())}
                return {k: v for k, v in d.items() if v not in (None, "", 0, False, [], {})}

            print("      node   ", short(json.dumps(keep(ns["Node"])), 400))
            if top == "CHECK":
                print("      check  ", short(json.dumps([keep(c) for c in rpc("Health.NodeChecks", {"Node": name})["HealthChecks"]]), 900))
            else:
                print("      service", short(json.dumps({k: keep(s) for k, s in ns["Services"].items()}), 900))
    print("== what CreateIndex and ModifyIndex became")
    v = rpc("Catalog.NodeServices", {"Node": "n15"})["NodeServices"]
    print("  a service sent with CreateIndex 1 has CreateIndex", "1" if v["Services"]["s"]["CreateIndex"] == 1 else "of its own write")


@item
def w4():
    """Keys of the objects in a transaction."""
    put("/v1/catalog/register", {"Node": "n", **NODE, "Service": {"Service": "s"}})
    n = [0]

    def one(kind, extra, wrap=""):
        n[0] += 1
        i = n[0]
        ident = {"Service": f'"Service":"s{i}","ID":"s{i}"', "Node": f'"Node":"t{i}","Address":"192.0.2.1"', "Check": f'"Node":"n","CheckID":"c{i}","Name":"c{i}"', "KV": f'"Verb":"set","Key":"k{i}","Value":"dg=="'}[kind]
        head = '"Verb":"set","Node":"n",' if kind == "Service" else '"Verb":"set",'
        ex = "," + extra if extra else ""
        obj = f'{{"{kind}":{{{ident}{ex}}}}}' if kind == "KV" else f'{{"{kind}":{{{head}"{kind}":{{{ident}{ex}}}{"," + wrap if wrap else ""}}}}}'
        r = raw("PUT", "/v1/txn", f'[{{"KV":{{"Verb":"set","Key":"with{i}","Value":"dg=="}}}},{obj}]')
        say(f"{kind} with {extra or 'nothing'}{' and beside it ' + wrap if wrap else ''}", r, f"the set beside it {kv_state(f'with{i}')}", 1500)

    for k in ("", '"Datacenter":"unsu-ref"', '"Datacenter":"nope"', '"ContentHash":"x"', '"Namespace":"default"', '"Namespace":""', '"Partition":"default"', '"Partition":""', '"CreateIndex":1', '"ModifyIndex":1', '"Nope":1', '"Kind":"typical"', '"PeerName":"p"', '"LocallyRegisteredAsSidecar":true', '"Proxy":{"destination_service_name":"x"}', '"Proxy":{"Nope":1}', '"Proxy":{"Config":{"Nope":1}}', '"Connect":{"Native":true}', '"Weights":{"Nope":1}', '"Locality":{"Region":"r"}', '"Meta":null', '"Tags":null'):
        one("Service", k)
    for k in ("", '"Partition":"default"', '"Locality":{"Region":"r"}', '"Nope":1', '"Datacenter":"unsu-ref"', '"Datacenter":"nope"', '"PeerName":"p"', '"CreateIndex":1', '"ModifyIndex":1', '"TaggedAddresses":{"lan":"192.0.2.1"}', '"Meta":{"a":"b"}', '"NodeMeta":{"a":"b"}', '"ID":"x"', '"Namespace":"default"'):
        one("Node", k)
    for k in ("", '"Type":"ttl"', '"Namespace":"default"', '"Partition":"default"', '"Nope":1', '"PeerName":"p"', '"Datacenter":"unsu-ref"', '"CreateIndex":1', '"ModifyIndex":1', '"Interval":"5s"', '"ExposedPort":5', '"ServiceTags":["x"]', '"ServiceName":"zzz"', '"ServiceID":"s"', '"Definition":{"Nope":1}', '"Definition":{"IntervalDuration":5}', '"Definition":{"HTTP":"http://x","Interval":"10s"}', '"Definition":null', '"Output":null'):
        one("Check", k)
    for k in ("", '"Nope":1', '"CreateIndex":1', '"ModifyIndex":1', '"LockIndex":1', '"Namespace":"default"', '"Partition":"default"', '"RaftIndex":{}', '"EnterpriseMeta":{}', '"Flags":7', '"Session":""'):
        one("KV", k)
    for kind in ("Service", "Node", "Check"):
        one(kind, "", '"Nope":1')
    one("Service", "", '"Namespace":"default"')
    for text in ('[{"Session":{}}]', '[{"Session":null}]', '[{"Session":{"Verb":"delete","Session":{"ID":"x"}}}]', '[{"Session":5}]', '[{"Intention":{}}]', '[{"Intention":null}]', '[{"Nope":{}}]', '[{"kv":{"verb":"set","key":"lower","value":"dg=="}}]', '[{"Node":{}}]', '[{"Service":{}}]', '[{"Check":{}}]', '[{"KV":{}}]', '[{"Node":{"Verb":"set"}}]', '[{"Node":{"Verb":"get"}}]',
                 '[{"Service":{"Verb":"set","Node":"n"}}]', '[{"Service":{"Verb":"set","Service":{"Service":"s"}}}]', '[{"Service":{"Verb":"set","Node":"n","Service":{"Service":"onlyname"}}}]', '[{"Service":{"Verb":"set","Node":"n","Service":{"ID":"onlyid"}}}]', '[{"Service":{"Verb":"get","Node":"n","Service":{"Service":"s"}}}]', '[{"Service":{"Verb":"get","Node":"n","Service":{"ID":"s"}}}]', '[{"Service":{"Verb":"delete","Node":"n","Service":{"ID":"none"}}}]',
                 '[{"Check":{"Verb":"set"}}]', '[{"Check":{"Verb":"set","Check":{"Node":"n","CheckID":"onlyid"}}}]', '[{"Check":{"Verb":"set","Check":{"CheckID":"x","Name":"x"}}}]', '[{"Check":{"Verb":"get","Check":{"Node":"n","Name":"c1"}}}]', '[{"KV":{"Verb":"set","Key":"both","Value":"dg=="},"Node":{"Verb":"set","Node":{"Node":"both","Address":"192.0.2.1"}}}]', '[{"Node":{"Verb":"set","Node":{"Node":"both2","Address":"192.0.2.1"}},"Service":{"Verb":"set","Node":"n","Service":{"Service":"both2","ID":"both2"}}}]'):
        say(text, raw("PUT", "/v1/txn", text), limit=1500)
    print("== what is stored of what the answers do not show, over 0x04")
    ns = rpc("Catalog.NodeServices", {"Node": "n"})["NodeServices"]["Services"]
    for i, keys in ((3, ("PeerName",)), (17, ("Proxy",)), (18, ("Connect",)), (20, ("Locality",))):
        print(f"  service s{i}:", short(json.dumps({k: ns[f"s{i}"].get(k) for k in keys}), 900))
    for n_ in ("t25", "t28"):
        v = rpc("Catalog.NodeServices", {"Node": n_})["NodeServices"]
        print(f"  node {n_}:", short(json.dumps({k: v["Node"].get(k) for k in ("Datacenter", "Locality")}) if v else "none"))
    full = {"ID": "full", "Service": "full", "Kind": "connect-proxy", "Port": 1, "SocketPath": "/s", "Address": "192.0.2.3", "Tags": ["t"], "Meta": {"a": "b"}, "TaggedAddresses": {"lan": {"Address": "192.0.2.4", "Port": 2}}, "Weights": {"Passing": 3, "Warning": 2}, "EnableTagOverride": True, "Locality": {"Region": "r", "Zone": "z"},
            "Proxy": {"DestinationServiceName": "d", "DestinationServiceID": "i", "LocalServiceAddress": "192.0.2.2", "LocalServicePort": 7, "LocalServiceSocketPath": "/l", "Mode": "transparent", "TransparentProxy": {"OutboundListenerPort": 9, "DialedDirectly": True}, "MeshGateway": {"Mode": "local"}, "Expose": {"Checks": True}, "Config": {"a": 5}, "EnvoyExtensions": [{"Name": "x"}], "AccessLogs": {"Enabled": True}, "Upstreams": [{"DestinationName": "u", "LocalBindPort": 1}]}}
    node = {"ID": "00000000-0000-4000-8000-0000000000f1", "Node": "fulln", "Address": "192.0.2.1", "TaggedAddresses": {"lan": "192.0.2.5"}, "Meta": {"a": "b"}, "Locality": {"Region": "r", "Zone": "z"}}
    chk = {"Node": "fulln", "CheckID": "fullc", "Name": "fullc", "Status": "passing", "Notes": "n", "Output": "o", "ServiceID": "full", "ServiceName": "other", "ServiceTags": ["x"], "Type": "http", "ExposedPort": 4, "Definition": {"HTTP": "http://x", "Header": {"a": ["b"]}, "Method": "GET", "Body": "b", "TLSServerName": "t", "TLSSkipVerify": True, "TCP": "x:1", "UDP": "x:2", "GRPC": "x:3", "GRPCUseTLS": True, "OSService": "o", "Interval": "10s", "Timeout": "5s", "DeregisterCriticalServiceAfter": "1m"}}
    say("a node, a service and a check with many fields", raw("PUT", "/v1/txn", [{"Node": {"Verb": "set", "Node": node}}, {"Service": {"Verb": "set", "Node": "fulln", "Service": full}}, {"Check": {"Verb": "set", "Check": chk}}]), limit=2500)
    v = rpc("Catalog.NodeServices", {"Node": "fulln"})["NodeServices"]
    print("      node over 0x04:", short(json.dumps(v["Node"]), 900))
    print("      service over 0x04:", short(json.dumps(v["Services"]["full"]), 2500))
    print("      check:", short(raw("GET", "/v1/health/node/fulln").body.decode(), 1500))
    print("  the entry with KV and Node:", kv_state("both"), "/ node", node_state("both"))
    print("  the entry with Node and Service: node", node_state("both2"), "/ service", "stored" if json.loads(raw("GET", "/v1/catalog/service/both2").body) else "not stored")


@item
def w5():
    """Verbs of a transaction."""
    put("/v1/catalog/register", {"Node": "n", **NODE, "Service": {"Service": "s"}, "Check": {"Name": "c"}})

    def index(kind):
        v = json.loads(raw("PUT", "/v1/txn", [get(kind)]).body)
        return v["Results"][0][kind]["ModifyIndex"]

    def obj(kind, missing, **m):
        return {"Node": {"Node": {"Node": "none" if missing else "n", **NODE, **m}}, "Service": {"Node": "n", "Service": {"ID": "none" if missing else "s", "Service": "none" if missing else "s", **m}}, "Check": {"Check": {"Node": "n", "CheckID": "none" if missing else "c", "Name": "none" if missing else "c", **m}}}[kind]

    def get(kind):
        return {kind: {"Verb": "get", **obj(kind, False)}}

    def op(label, *ops):
        return say(label, raw("PUT", "/v1/txn", list(ops)), limit=1500)

    def fresh():
        put("/v1/catalog/register", {"Node": "n", **NODE, "Service": {"Service": "s"}, "Check": {"Name": "c"}})

    for kind in ("Node", "Service", "Check"):
        print(f"== {kind}")
        change = {"Node": {"Meta": {"a": "b"}}, "Service": {"Port": 7}, "Check": {"Status": "passing"}}[kind]
        op("get", get(kind))
        op("cas, right ModifyIndex", {kind: {"Verb": "cas", **obj(kind, False, ModifyIndex=index(kind), **change)}})
        op("cas, wrong ModifyIndex", {kind: {"Verb": "cas", **obj(kind, False, ModifyIndex=1, **change)}})
        op("cas, ModifyIndex 0 on an object that exists", {kind: {"Verb": "cas", **obj(kind, False, **change)}})
        op("cas, ModifyIndex 5 on a missing object", {kind: {"Verb": "cas", **obj(kind, True, ModifyIndex=5)}})
        op("get of it", {kind: {"Verb": "get", **obj(kind, True)}})
        op("cas, ModifyIndex 0 on a missing object", {kind: {"Verb": "cas", **obj(kind, True)}})
        op("get of it", {kind: {"Verb": "get", **obj(kind, True)}})
        op("delete of it", {kind: {"Verb": "delete", **obj(kind, True)}})
        op("delete of a missing object", {kind: {"Verb": "delete", **obj(kind, True)}})
        op("delete-cas, wrong ModifyIndex", {kind: {"Verb": "delete-cas", **obj(kind, False, ModifyIndex=1)}})
        op("delete-cas, ModifyIndex 0", {kind: {"Verb": "delete-cas", **obj(kind, False)}})
        op("delete-cas, right ModifyIndex", {kind: {"Verb": "delete-cas", **obj(kind, False, ModifyIndex=index(kind))}})
        op("get of it", get(kind))
        op("delete-cas, ModifyIndex 5 on a missing object", {kind: {"Verb": "delete-cas", **obj(kind, True, ModifyIndex=5)}})
        op("delete-cas, ModifyIndex 0 on a missing object", {kind: {"Verb": "delete-cas", **obj(kind, True)}})
        fresh()
    print("== one failing cas after a set")
    op("KV set, then a node cas that fails", {"KV": {"Verb": "set", "Key": "rolled", "Value": "dg=="}}, {"Node": {"Verb": "cas", **obj("Node", False, ModifyIndex=1)}})
    print("  the key is", kv_state("rolled"))
    print("== KV")
    s1, s2 = (json.loads(put("/v1/session/create", {"Node": "n", "Checks": []}).body)["ID"] for _ in range(2))
    names = {s1: "S1", s2: "S2"}

    def kv(label, *ops):
        r = raw("PUT", "/v1/txn", [{"KV": o} for o in ops])
        for s, name in names.items():
            r.body = r.body.replace(s.encode(), name.encode())
        say(label, r, limit=1500)
        if label.startswith(("get-or-empty", "check-not", "lock")) and r.code() == "200":
            print("      indexes as sent:", re.findall(r'"(LockIndex|CreateIndex|ModifyIndex)":(\d+)', r.body.decode()))

    V = {"Value": "dg=="}
    put("/v1/kv/k", "v", headers=())
    kv("get-or-empty of a missing key", {"Verb": "get-or-empty", "Key": "none"})
    kv("get-or-empty of a missing key, Flags, Session and Value sent", {"Verb": "get-or-empty", "Key": "none", "Flags": 3, "Session": s1, **V})
    kv("get-or-empty of a key", {"Verb": "get-or-empty", "Key": "k"})
    kv("get of a key with an empty value", {"Verb": "set", "Key": "e"}, {"Verb": "get", "Key": "e"})
    print("  the same over GET /v1/kv/e:", short(raw("GET", "/v1/kv/e").body.decode()))
    kv("lock by S1", {"Verb": "lock", "Key": "l", "Session": s1, "Flags": 5, **V})
    kv("lock again by S1, another value", {"Verb": "lock", "Key": "l", "Session": s1, "Value": "dw=="})
    kv("lock by S2", {"Verb": "lock", "Key": "l", "Session": s2, **V})
    kv("lock without a session", {"Verb": "lock", "Key": "l", **V})
    kv("check-session, right", {"Verb": "check-session", "Key": "l", "Session": s1})
    kv("check-session, S2", {"Verb": "check-session", "Key": "l", "Session": s2})
    kv("check-session, none sent, key held", {"Verb": "check-session", "Key": "l"})
    kv("check-session, none sent, key free", {"Verb": "check-session", "Key": "k"})
    kv("check-session of a missing key", {"Verb": "check-session", "Key": "none", "Session": s1})
    kv("check-session of a missing key, none sent", {"Verb": "check-session", "Key": "none"})
    i = json.loads(raw("GET", "/v1/kv/k").body)[0]["ModifyIndex"]
    kv("check-index, right", {"Verb": "check-index", "Key": "k", "Index": i})
    kv("check-index, wrong", {"Verb": "check-index", "Key": "k", "Index": 1})
    kv("check-index 0 of a key", {"Verb": "check-index", "Key": "k"})
    kv("check-index of a missing key", {"Verb": "check-index", "Key": "none", "Index": 1})
    kv("check-index 0 of a missing key", {"Verb": "check-index", "Key": "none"})
    kv("check-not-exists of a missing key", {"Verb": "check-not-exists", "Key": "none"})
    kv("check-not-exists of a key", {"Verb": "check-not-exists", "Key": "k"})
    kv("set on a key that S1 holds", {"Verb": "set", "Key": "l", **V})
    kv("get of it", {"Verb": "get", "Key": "l"})
    kv("unlock by S2", {"Verb": "unlock", "Key": "l", "Session": s2, **V})
    kv("unlock without a session", {"Verb": "unlock", "Key": "l", **V})
    kv("unlock of a missing key", {"Verb": "unlock", "Key": "none", "Session": s1})
    kv("unlock by S1, another value and Flags", {"Verb": "unlock", "Key": "l", "Session": s1, "Value": "dw==", "Flags": 9})
    kv("get of it", {"Verb": "get", "Key": "l"})
    kv("cas 0 on a missing key", {"Verb": "cas", "Key": "new", **V})
    kv("cas 0 on a key", {"Verb": "cas", "Key": "new", **V})
    kv("cas 5 on a missing key", {"Verb": "cas", "Key": "none", "Index": 5, **V})
    kv("delete-cas 0 on a key", {"Verb": "delete-cas", "Key": "new"})
    kv("delete-cas 5 on a missing key", {"Verb": "delete-cas", "Key": "none", "Index": 5})
    kv("delete of a missing key", {"Verb": "delete", "Key": "none"})
    kv("delete-tree of nothing", {"Verb": "delete-tree", "Key": "none"})
    kv("get-tree of nothing", {"Verb": "get-tree", "Key": "none"})
    kv("set with Index and Session", {"Verb": "set", "Key": "si", "Index": 5, "Session": s1, **V})


@item
def w6():
    """Index in the answer of a transaction that reads, beside the indexes of the server. Shown as they are."""
    # the writes of a fresh server (autopilot, coordinates, its own registration) land in the first seconds
    time.sleep(20)
    put("/v1/kv/a", "v")

    def line(label):
        raft = lambda: json.loads(raw("GET", "/v1/agent/self").body)["Stats"]["raft"]  # noqa: E731
        t = lambda ops: json.loads(raw("PUT", "/v1/txn", ops).body)["Index"]  # noqa: E731
        ix = lambda p: raw("GET", p).get("X-Consul-Index")  # noqa: E731
        before = raft()["applied_index"]
        got = {"[]": t([]), "get a": t([{"KV": {"Verb": "get", "Key": "a"}}]), "get none": t([{"KV": {"Verb": "get", "Key": "none"}}]), "get-tree of nothing": t([{"KV": {"Verb": "get-tree", "Key": "zz"}}]), "Node get": t([{"Node": {"Verb": "get", "Node": {"Node": "server-1"}}}])}
        print(f"  {label}: applied_index {before} to {raft()['applied_index']}; txn {json.dumps(got)}; /v1/kv/a {ix('/v1/kv/a')}, /v1/kv/?recurse {ix('/v1/kv/?recurse')}, /v1/kv/none {ix('/v1/kv/none')}, /v1/catalog/nodes {ix('/v1/catalog/nodes')}")

    line("after a write of a")
    line("again")
    put("/v1/kv/b", "v")
    line("after a write of b")
    put("/v1/catalog/register", {"Node": "n", **NODE})
    line("after a register")
    raw("DELETE", "/v1/kv/b")
    line("after a delete of b")
    put("/v1/kv/a", "v")
    line("after the same value for a (no change)")
    sid = json.loads(put("/v1/session/create", {"Node": "n", "Checks": []}).body)["ID"]
    line("after a session")
    put(f"/v1/session/destroy/{sid}", None)
    line("after its destroy")
    r = raw("PUT", "/v1/txn", [{"KV": {"Verb": "cas", "Key": "a", "Index": 1, "Value": "dg=="}}])
    line(f"after a transaction that failed ({r.code()})")


@item
def w7():
    """What a transaction checks first."""
    good = lambda i: {"KV": {"Verb": "set", "Key": f"o{i}", "Value": "dg=="}}  # noqa: E731
    k = lambda key, v="dg==": {"KV": {"Verb": "set", "Key": key, "Value": v}}  # noqa: E731
    many = [good(i) for i in range(129)]
    cases = [("129 operations", "", many), ("129 operations, the first with the key /a", "", [k("/a"), *many[1:]]), ("129 operations, the last with the key /a", "", [*many[:-1], k("/a")]), ("129 operations, one with an empty key", "", [*many[:-1], k("")]), ("129 operations", "dc=nope", many), ("the key /a", "dc=nope", [k("/a")]), ("the key /a", "ns=x", [k("/a")]), ("a good operation", "dc=nope", [k("ok1")]),
             ("129 operations", "ns=x", many), ("the key /a in operation 1, bad base64 in operation 2", "", [k("/a"), k("b", "!")]), ("bad base64 in operation 1, the key /a in operation 2", "", [k("b", "!"), k("/a")]), ("129 operations, one with bad base64", "", [*many[:-1], k("b", "!")]), ("129 operations, one with an unknown key", "", [*many[:-1], {"KV": {"Verb": "set", "Key": "x", "Nope": 1}}]),
             ("the key /a, then an unknown key", "", [k("/a"), {"KV": {"Verb": "set", "Key": "x", "Nope": 1}}]), ("the key /a, then an empty key", "", [k("/a"), k("")]), ("an empty key, then the key /a", "", [k(""), k("/a")]), ("the key /a with an unknown verb", "", [{"KV": {"Verb": "frob", "Key": "/a"}}]), ("the key /a in a get", "", [{"KV": {"Verb": "get", "Key": "/a"}}]), ("the key /a in a delete-tree", "", [{"KV": {"Verb": "delete-tree", "Key": "/a"}}]),
             ("an empty key in a get-tree", "", [{"KV": {"Verb": "get-tree", "Key": ""}}]), ("an empty key in a delete-tree", "", [{"KV": {"Verb": "delete-tree", "Key": ""}}]), ("an empty key in a get", "", [{"KV": {"Verb": "get", "Key": ""}}]), ("128 empty entries and one more", "", [{}] * 129), ("a wrong type of KV Flags and an unknown key after it", "", [{"KV": {"Verb": "set", "Key": "x", "Flags": "1", "Nope": 1}}]),
             ("an unknown key and a wrong type after it", "", [{"KV": {"Verb": "set", "Nope": 1, "Key": "x", "Flags": "1"}}]), ("bad base64 and a wrong type after it", "", [{"KV": {"Verb": "set", "Key": "x", "Value": "!", "Flags": "1"}}]), ("a wrong type and bad base64 after it", "", [{"KV": {"Verb": "set", "Key": 5, "Value": "!"}}])]
    for label, qs, ops in cases:
        say(f"{label}{', ?' + qs if qs else ''}", raw("PUT", f"/v1/txn{'?' + qs if qs else ''}", ops))
    print("  keys stored:", raw("GET", "/v1/kv/?keys").body.decode())
    big = b"[" + b" " * 524287 + b"]"
    say("524289 bytes, ?ns=x", raw("PUT", "/v1/txn?ns=x", big))
    say("524289 bytes, ?dc=nope", raw("PUT", "/v1/txn?dc=nope", big))


@item
def w8():
    """Base64 of a KV value in a transaction."""
    for i, v in enumerate(("YWJj", "YWJjdg", "YWJj!g==", "dg==\n", "\ndg==", "YW\nJj", "YW\r\nJj", "d\ng=\n=", "dg==dg==", "dg=", "dg===", "dh==", "dgA=", "dgB=", "dg", "d", "YWJjZ", "=", "==", "====", "=dg=", "d===", "d=g=", "YWJj=", "YWJj====", " dg==", "dg== ", "YW Jj", "dg==x", "dg=x", "dg=\nx", "-_8=", "+/8=", "YWJjd!==", "YWJjdg=!", "é", "YWJj\x00", "YWJj" * 2 + "Y")):
        r = raw("PUT", "/v1/txn", [{"KV": {"Verb": "set", "Key": f"b{i}", "Value": v}}])
        got = raw("GET", f"/v1/kv/b{i}?raw")
        print(f"  {v!r}: {r.code()} " + (f"stored {got.body!r}" if r.code() == "200" else repr(r.body.decode())))


@item
def w9():
    """Numbers in a free-form map, as JSON and as msgpack (types after decoding; the bytes of the value)."""
    from rpc_probe import enc

    conf = '{"a":5,"b":5.0,"c":9007199254740993,"d":-5,"e":1e2,"f":0.1,"g":18446744073709551615,"h":1e300,"i":-0,"j":[1,2.5,"x"],"k":{"l":1,"m":null},"n":null,"o":true,"p":9223372036854775807,"q":1.0e0,"r":"5","s":123456789,"t":1e21,"u":0.000001,"v":0.0000001,"w":[],"x":{},"y":100000000000000000000}'

    def read(name, svc):
        for p in (f"/v1/catalog/node/{name}", f"/v1/health/service/{svc}", f"/v1/catalog/service/{svc}"):
            body = raw("GET", p).body.decode()
            i = body.find('"Config":')
            print(f"      {p}: {body[i:body.find('}}', i) + 60][:760]}")
        ns = rpc("Catalog.NodeServices", {"Node": name})["NodeServices"]["Services"][svc]
        types = lambda v: {k: types(x) for k, x in v.items()} if isinstance(v, dict) else [types(x) for x in v] if isinstance(v, list) else f"{type(v).__name__} {v!r}"  # noqa: E731
        print("      0x04:", json.dumps(types(ns["Proxy"]["Config"]), sort_keys=True))

    say("register with Proxy.Config", raw("PUT", "/v1/catalog/register", f'{{"Node":"n1","Address":"192.0.2.1","Service":{{"Service":"s1","Proxy":{{"Config":{conf}}}}}}}'))
    read("n1", "s1")
    say("a connect-proxy with Proxy.Config", raw("PUT", "/v1/catalog/register", f'{{"Node":"n2","Address":"192.0.2.1","Service":{{"Kind":"connect-proxy","Port":1,"Service":"s2","Proxy":{{"DestinationServiceName":"s1","Config":{conf},"Upstreams":[{{"DestinationName":"u","LocalBindPort":1,"Config":{{"a":5,"b":5.5}}}}]}}}}}}'))
    read("n2", "s2")
    say("in a transaction", raw("PUT", "/v1/txn", f'[{{"Service":{{"Verb":"set","Node":"n1","Service":{{"ID":"s3","Service":"s3","Proxy":{{"Config":{conf}}}}}}}}}]'), limit=1500)
    read("n1", "s3")
    say("in a transaction, a connect-proxy", raw("PUT", "/v1/txn", [{"Service": {"Verb": "set", "Node": "n1", "Service": {"ID": "s6", "Service": "s6", "Kind": "connect-proxy", "Port": 1, "Proxy": {"DestinationServiceName": "s1", "DestinationServiceID": "s1", "LocalServiceAddress": "192.0.2.2", "LocalServicePort": 7, "Mode": "direct", "MeshGateway": {"Mode": "local"}, "Expose": {"Checks": True}, "Config": {"a": 5}, "Upstreams": [{"DestinationName": "u", "LocalBindPort": 1, "Config": {"a": 5}}]}}}}]), limit=1500)
    print("      0x04, Proxy:", json.dumps(rpc("Catalog.NodeServices", {"Node": "n1"})["NodeServices"]["Services"]["s6"]["Proxy"]))
    say("an integer sent as msgpack", raw("GET", "/v1/status/leader"))
    print("      Catalog.Register over 0x04:", rpc("Catalog.Register", {"Node": "n4", **NODE, "Service": {"Service": "s4", "Proxy": {"Config": {"a": 5, "b": 5.0, "c": 9007199254740993, "d": -5}}}}), enc(5).hex(), enc(5.0).hex())
    read("n4", "s4")
    for bad in ("1e400", "05", "+5", ".5", "5.", "0x5", "NaN", "-"):
        say(f"Config a = {bad}", raw("PUT", "/v1/catalog/register", f'{{"Node":"n5","Address":"192.0.2.1","Service":{{"Service":"s5","Proxy":{{"Config":{{"a":{bad}}}}}}}}}'))


@item
def w10():
    """Bodies that end early or are no valid chunked body."""
    reg = b'{"Node":"%s","Address":"192.0.2.1"}'
    n = [0]

    def cut(label, path, head, data, how="half-close", state=None):
        n[0] += 1
        s = socket.create_connection((S1, 8500), 10)
        s.sendall(f"PUT {path} HTTP/1.1\r\nHost: x\r\n{head}\r\n\r\n".encode() + data)
        if how == "half-close":
            s.shutdown(socket.SHUT_WR)
        elif how == "reset":
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\0\0\0\0\0\0\0")
            s.close()
            time.sleep(1)
            print(f"  {label}, {path}, reset by the client: {state()}")
            return
        s.settimeout(3)
        t, d, end = time.monotonic(), b"", "closed by the server"
        try:
            while x := s.recv(65536):
                d += x
        except TimeoutError:
            end = "still open after 3 s"
        except OSError as e:
            end = type(e).__name__
        d = re.sub(rb"Date: [^\r]*\r\n", b"", d)
        d = re.sub(rb"X-Consul-Default-Acl-Policy: allow\r\n|Vary: Accept-Encoding\r\n", b"", d)
        print(f"  {label}, {path}, {how}: {d.decode('latin-1')!r}, {end} ({'at once' if time.monotonic() - t < 1 else 'later'}); {state()}")
        s.close()

    CH = "Transfer-Encoding: chunked"
    for how in ("half-close", "reset"):
        cut("Content-Length 10, 5 bytes", f"/v1/kv/cl-{how}", "Content-Length: 10", b"hello", how, lambda: kv_state(f"cl-{how}"))
        cut("Content-Length 10, no byte", f"/v1/kv/cl0-{how}", "Content-Length: 10", b"", how, lambda: kv_state(f"cl0-{how}"))
        cut("chunked, no last chunk", f"/v1/kv/ch-{how}", CH, b"5\r\nhello\r\n", how, lambda: kv_state(f"ch-{how}"))
        body = reg % f"reg-{how}".encode()
        cut("a whole object, Content-Length one more", "/v1/catalog/register", f"Content-Length: {len(body) + 1}", body, how, lambda: node_state(f"reg-{how}"))
        body = reg % f"half-{how}".encode()
        cut("an object without its last byte", "/v1/catalog/register", f"Content-Length: {len(body)}", body[:-1], how, lambda: node_state(f"half-{how}"))
        tx = b'[{"KV":{"Verb":"set","Key":"tx-%s","Value":"dg=="}}]' % how.encode()
        cut("a whole transaction, Content-Length one more", "/v1/txn", f"Content-Length: {len(tx) + 1}", tx, how, lambda: kv_state(f"tx-{how}"))
    for label, data in (("bad chunk size zz", b"zz\r\nhello\r\n0\r\n\r\n"), ("bad size of the second chunk", b"5\r\nhello\r\nzz\r\nx\r\n0\r\n\r\n"), ("no CRLF after a chunk", b"5\r\nhelloXX0\r\n\r\n"), ("chunk size with an extension", b"5;a=b\r\nhello\r\n0\r\n\r\n"), ("chunk size with leading zeros", b"0005\r\nhello\r\n0\r\n\r\n"), ("empty chunk size", b"\r\nhello\r\n0\r\n\r\n"), ("negative chunk size", b"-5\r\nhello\r\n0\r\n\r\n"),
                        ("chunk size above 64 bits", b"fffffffffffffffff\r\nhello\r\n0\r\n\r\n"), ("a trailer", b"5\r\nhello\r\n0\r\nX-A: b\r\n\r\n"), ("a good chunked body", b"5\r\nhello\r\n0\r\n\r\n"), ("bare line feeds", b"5\nhello\n0\n\n")):
        key = f"c{n[0]}"
        cut(label, f"/v1/kv/{key}", CH, data, "kept open", lambda: kv_state(key))
    body = reg % b"reg-bad"
    cut("a whole object in a chunk, then the bad size zz", "/v1/catalog/register", CH, b"%x\r\n%s\r\nzz\r\n" % (len(body), body), "kept open", lambda: node_state("reg-bad"))
    cut("bad chunk size zz", "/v1/catalog/register", CH, b"zz\r\n" + body.replace(b"reg-bad", b"reg-bad2"), "kept open", lambda: node_state("reg-bad2"))
    cut("bad chunk size zz", "/v1/txn", CH, b"zz\r\n[]", "kept open", lambda: "")
    for head in ("Transfer-Encoding: gzip", "Transfer-Encoding: chunked, chunked", "Transfer-Encoding: chunked\r\nContent-Length: 3", "Content-Length: 5\r\nContent-Length: 6", "Content-Length: 5\r\nContent-Length: 5", "Content-Length: -5", "Content-Length: x", "Content-Length: +5", "Content-Length: 5, 5"):
        key = f"h{n[0]}"
        cut(repr(head), f"/v1/kv/{key}", head, b"5\r\nhello\r\n0\r\n\r\n" if "Transfer" in head else b"hello", "kept open", lambda: kv_state(key))


@item
def w11():
    """http_config.block_endpoints: ["/v1/kv/a", "/v1/nope", "/v1/kv/b/", "/v1/status/leader/", "v1/status/peers", "/v1/kv/C", "/v1/kv/s%2Fx", "/v1/agent"]"""
    big = b"x" * 524289
    for m, p, b in (("GET", "/v1/kv/a", None), ("GET", "/v1/kv/%61", None), ("GET", "/v1/kv/a?raw", None), ("GET", "/v1/kv/a?%zz", None), ("GET", "/v1/kv/a?ns=x", None), ("GET", "/v1/kv/a/", None), ("GET", "/v1/kv//a", None), ("GET", "/v1/kv/./a", None), ("GET", "/v1/kv/x%2F..%2Fa", None), ("GET", "/v1/kv/a%0A", None), ("GET", "/v1/%6Bv/a", None),
                    ("OPTIONS", "/v1/kv/a", None), ("HEAD", "/v1/kv/a", None), ("POST", "/v1/kv/a", b"x"), ("PATCH", "/v1/kv/a", b"x"), ("PUT", "/v1/kv/a", b"x"), ("PUT", "/v1/kv/a", big), ("DELETE", "/v1/kv/a", None), ("GET", "/v1/nope", None), ("PUT", "/v1/nope", b"x"), ("GET", "/v1/nope2", None), ("GET", "/v1/kv/b", None), ("GET", "/v1/kv/b/", None), ("GET", "/v1/kv/b/c", None),
                    ("GET", "/v1/status/leader", None), ("GET", "/v1/status/peers", None), ("GET", "/v1/kv/C", None), ("GET", "/v1/kv/c", None), ("GET", "/v1/kv/s%2Fx", None), ("GET", "/v1/kv/s/x", None), ("GET", "/v1/agent/self", None), ("GET", "/v1/agent", None), ("PUT", "/v1/kv/free", b"x"), ("POST", "/v1/kv/free", b"x"), ("PUT", "/v1/kv/free?%zz", b"x"), ("PUT", "/v1/kv/free", big), ("PUT", "/v1/kv/?ns=x", b"x"), ("PUT", "/v1/nope3", b"x"),
                    ("GET", "/v1/kv/ab", None), ("GET", "/v1/nope?%zz", None), ("POST", "/v1/kv/free?%zz", b"x"), ("POST", "/v1/kv/free?ns=x", b"x")):
        say(f"{m} {p}{', 524289 bytes' if b is big else ''}", raw(m, p, b), limit=100)
    r = raw("PUT", "/v1/txn", [{"KV": {"Verb": "set", "Key": "a", "Value": "dg=="}}])
    say("PUT /v1/txn, a set of the key a", r)


@item
def w12():
    """Small ones."""
    print("== DELETE with a body, then a second request on the connection")
    for label, head, data in (("1 KiB", "Content-Length: 1024", b"x" * 1024), ("300 KiB", "Content-Length: 307200", b"x" * 307200), ("600 KiB", "Content-Length: 614400", b"x" * 614400), ("chunked", "Transfer-Encoding: chunked", b"5\r\nhello\r\n0\r\n\r\n")):
        put("/v1/kv/k", "v")
        s = socket.create_connection((S1, 8500), 10)
        s.settimeout(5)
        try:
            s.sendall(f"DELETE /v1/kv/k HTTP/1.1\r\nHost: x\r\n{head}\r\n\r\n".encode() + data)
        except OSError as e:
            print("  sending:", type(e).__name__)
        say(f"DELETE /v1/kv/k, {label}", Resp(s), kv_state("k"))
        try:
            say("  the second request, GET /v1/status/leader", raw("GET", "/v1/status/leader", sock=s))
        except OSError as e:
            print("  the second request:", type(e).__name__)
    s = socket.create_connection((S1, 8500), 10)
    s.settimeout(5)
    s.sendall(b"DELETE /v1/kv/k HTTP/1.1\r\nHost: x\r\nContent-Length: 1024\r\n\r\n")
    try:
        say("DELETE /v1/kv/k, 1024 announced, none sent", Resp(s))
    except TimeoutError:
        print("  DELETE /v1/kv/k, 1024 announced, none sent: no answer within 5 s")
    print("== acquire and release with flags")
    put("/v1/catalog/register", {"Node": "n", **NODE})
    a, b = (json.loads(put("/v1/session/create", {"Node": "n", "Checks": []}).body)["ID"] for _ in range(2))
    show_k = lambda: re.sub(r'"((?:Create|Modify)Index)":\d+', r'"\1":N', raw("GET", "/v1/kv/l").body.decode().replace(a, "S1").replace(b, "S2"))  # noqa: E731
    for label, p, v in (("acquire by S1, flags=5", f"acquire={a}&flags=5", "one"), ("again by S1, flags=6", f"acquire={a}&flags=6", "two"), ("again by S1, no flags", f"acquire={a}", "three"), ("by S2", f"acquire={b}&flags=7", "four"), ("plain, flags=8", "flags=8", "five"), ("plain, no flags", "", "six"), ("release by S2, flags=9", f"release={b}&flags=9", "seven"), ("release by S1, flags=9", f"release={a}&flags=9", "eight"), ("release again", f"release={a}", "nine"), ("cas=0 on a key", "cas=0&flags=1", "ten")):
        say(label, raw("PUT", f"/v1/kv/l?{p}", v))
        print("     ", show_k())
    say("release of a missing key", raw("PUT", f"/v1/kv/none?release={a}", "x"), kv_state("none"))
    say("acquire with an unknown session", raw("PUT", "/v1/kv/none?acquire=00000000-0000-4000-8000-0000000000ff", "x"), kv_state("none"))
    say("acquire with a session that is no UUID", raw("PUT", "/v1/kv/none?acquire=x", "x"), kv_state("none"))
    print("== prepared queries")
    put("/v1/catalog/register", {"Node": "n", **NODE, "Service": {"ID": "p1", "Service": "s"}})
    put("/v1/catalog/register", {"Node": "n", **NODE, "Service": {"ID": "p2", "Service": "s"}})
    put("/v1/catalog/register", {"Node": "n", **NODE, "Service": {"ID": "p3", "Service": "s", "Port": 1, "Connect": {"Native": True}}})
    qid = json.loads(raw("POST", "/v1/query", {"Name": "q", "Service": {"Service": "s"}}).body)["ID"]
    cid = json.loads(raw("POST", "/v1/query", {"Name": "qc", "Service": {"Service": "s", "Connect": True}}).body)["ID"]
    say("GET /v1/query/", raw("GET", "/v1/query/"), limit=200)
    for m, p in (("PUT", "/v1/query/"), ("DELETE", "/v1/query/"), ("POST", "/v1/query/"), ("OPTIONS", "/v1/query/"), ("OPTIONS", "/v1/query"), ("PUT", "/v1/query"), ("GET", "/v1/query/a/b/execute"), ("GET", "/v1/query/a/b/explain"), ("GET", "/v1/query/a/b"), ("GET", "/v1/query//execute"), ("GET", "/v1/query/execute"), ("GET", "/v1/query/explain"), ("GET", f"/v1/query/{qid}/execute/"), ("GET", f"/v1/query/{qid}/"), ("GET", f"/v1/query/{qid}%2Fexecute"),
                 ("OPTIONS", f"/v1/query/{qid}/execute"), ("OPTIONS", f"/v1/query/{qid}/explain"), ("OPTIONS", f"/v1/query/{qid}"), ("PUT", f"/v1/query/{qid}/execute"), ("PUT", f"/v1/query/{qid}/explain"), ("DELETE", f"/v1/query/{qid}/explain"), ("POST", f"/v1/query/{qid}")):
        r = raw(m, p, b"{}" if m in ("PUT", "POST") else None)
        r.body = r.body.replace(qid.encode(), b"QID")
        say(f"{m} {p.replace(qid, 'QID')}", r, limit=200)
    for name, q in (("q", qid), ("qc, stored with Connect true", cid)):
        for qs in ("", "limit=", "limit=0", "limit=1", "limit=-1", "limit=1.5", "limit=99999999999999999999", "limit=%2B1", "connect", "connect=true", "connect=false", "connect=0", "connect=x", "connect=", "near=none"):
            r = raw("GET", f"/v1/query/{q}/execute?{qs}")
            ans = sorted(x["Service"]["ID"] for x in json.loads(r.body)["Nodes"] or []) if r.code() == "200" else r.body.decode()
            if qs in ("limit=1",):
                ans = f"{len(ans)} node"
            print(f"  execute {name}, ?{qs}: {r.code()} {ans}")
    print("== a check whose Node differs from the request's in case only")
    for node, cnode, where in (("case1", "CASE1", "Check"), ("CASE2", "case2", "Check"), ("case3", "Case3", "Checks"), ("case4", "case4 ", "Check"), ("cäse5", "CÄSE5", "Check")):
        c = {"Name": "c", "Node": cnode}
        r = raw("PUT", "/v1/catalog/register", {"Node": node, **NODE, where: c if where == "Check" else [c]})
        from urllib.parse import quote

        say(f"Node {node!r}, {where} Node {cnode!r}", r, short(json.dumps([(x["Node"], x["CheckID"]) for x in json.loads(raw("GET", f"/v1/health/node/{quote(node)}").body)])))
    for text in ({"Node": "case1", **NODE, "NodeMeta": {"a": "b"}}, {"Node": "CASE1", **NODE, "NodeMeta": {"a": "c"}}):
        r = raw("PUT", "/v1/catalog/register", text)
        say(f"register {json.dumps(text)}", r, short(json.dumps([(x["Node"], x["Meta"]) for x in json.loads(raw("GET", "/v1/catalog/nodes").body) if x["Node"].lower() == "case1"])))
    say("GET /v1/health/node/CASE1", raw("GET", "/v1/health/node/CASE1"))
    r = raw("PUT", "/v1/txn", [{"Check": {"Verb": "set", "Check": {"Node": "CASE1", "CheckID": "t", "Name": "t"}}}])
    say("a transaction with a check of node CASE1", r)


@item
def w13():
    """Regular expressions in a filter: which one-character outputs match."""
    from urllib.parse import quote

    outs = ["a", "_", "5", "\u00e9", "\u0663", " ", "\u00a0", "\v", "\u212a", "k", "\u00e9a"]
    for i, o in enumerate(outs):
        r = put("/v1/catalog/register", {"Node": "n", **NODE, "Check": {"CheckID": f"c{i:02}", "Name": "c", "Status": "passing", "Output": o}})
        assert r.code() == "200", r.body
    # the outputs as the server holds them; serfHealth of server-1 and any other check is left out below
    mine = lambda body: [c["Output"] for c in sorted(json.loads(body), key=lambda c: c["CheckID"]) if c["Node"] == "n"]  # noqa: E731
    print("  stored:", ascii(mine(raw("GET", "/v1/health/state/any").body)))
    for rx in (r"^\w$", r"^\W$", r"^\d$", r"^\D$", r"^\s$", r"^\S$", r"^[\w]$", r"^[^\w]$", r"^[\d_]$", r"\ba", r"\Ba", "(?i)^k$", "^[[:alpha:]]$", r"^\pL$", "^.$", "^[[]$", "^[a[]$", r"\Qa.b\E", "(?P<x>a)", "(?<x>a)", "a{1001}", "(a{100}){100}", r"\C", r"\z", r"\Z", "a(", "a{1000}", "(a{10}){100}", "(a{11}){100}"):
        r = raw("GET", "/v1/health/state/any?filter=" + quote(f"Output matches `{rx}`", safe=""))
        print(f"  {rx}: {r.code()} " + (ascii(mine(r.body)) if r.code() == "200" else repr(r.body.decode())))


@item
def w14():
    """Lists of ports, checks of a sidecar, keys sent twice, long values in a refusal; all on PUT /v1/catalog/register."""
    from rpc_probe import DC, Session, enc

    n = [0]
    one = Session(S1)  # one connection for all reads: a connection each runs into the limit of the server
    rpc = lambda method, body: one.call(one.open(), method, enc({"Datacenter": DC, **body}), 1)[1]  # noqa: E731

    def keep(d):
        """d without the fields that hold nothing, and without the indexes."""
        if not isinstance(d, dict):
            return [keep(x) for x in d] if isinstance(d, list) else d
        return {k: v for k, v in ((k, keep(v)) for k, v in sorted(d.items())) if v not in (None, "", 0, False, [], {}) and not k.endswith("Index")}

    def reg(rest, base='"Address":"192.0.2.1",', ports=False):
        """Registers a node of its own with the keys rest; shows what is stored, over HTTP and over 0x04."""
        n[0] += 1
        name = f"d{n[0]}"
        r = raw("PUT", "/v1/catalog/register", '{"Node":"%s",%s%s}' % (name, base, rest))
        if r.code() != "200":
            left = raw("GET", f"/v1/catalog/node/{name}").body
            say(rest, r, "not stored" if json.loads(left) is None else "stored")
            return
        say(rest, r)
        node = json.loads(raw("GET", f"/v1/catalog/node/{name}").body)
        rn = rpc("Catalog.NodeServices", {"Node": name})["NodeServices"]
        http, wire = [{"node": keep(v["Node"]), "services": keep(v["Services"])} for v in (node, rn)]
        for v, checks in ((http, json.loads(raw("GET", f"/v1/health/node/{name}").body)), (wire, rpc("Health.NodeChecks", {"Node": name})["HealthChecks"])):
            v["checks"] = keep(checks or [])
        # a check's durations are text on HTTP and numbers on 0x04
        print("      HTTP:", json.dumps(keep(http)))
        print("      0x04:", "the same" if http == wire else json.dumps(keep(wire)))
        if ports:
            def named(d):
                """The keys of d that name ports, as sent, below Proxy too."""
                return {k: named(v) if k.endswith("Proxy") else v for k, v in d.items() if "Port" in k or k.endswith("Proxy")}

            print("      all keys with Port: catalog/node", json.dumps(named(node["Services"]["s"])))
            print("        catalog/service", json.dumps([named(x) for x in json.loads(raw("GET", "/v1/catalog/service/s").body) if x["Node"] == name]))
            print("        health/service", json.dumps([named(x["Service"]) for x in json.loads(raw("GET", "/v1/health/service/s").body) if x["Node"]["Node"] == name]))
            print("        0x04", json.dumps(named(rn["Services"]["s"])))

    lists = ('[{"Name":"a","Port":80,"Default":true}]', '[{"name":"a","port":80,"default":true}]', '[{"Name":"a","Port":80,"Default":true,"Nope":1}]', '[{"Name":"a","Port":"80","Default":true}]', '[{"Name":"a","Port":80.5,"Default":true}]',
             '[{"Name":5,"Port":80}]', '[{"Name":"a","Port":80,"Default":"x"}]', "[5]", "[null]", "[]", "null", "{}", '[{"Name":"a","Port":80,"Default":true},{"Name":"a","Port":81}]', '[{"Name":"a","Port":80,"Default":true},{"Name":"b","Port":81,"Default":true}]',
             '[{"Name":"a","Port":80,"Default":true},{"Name":"b","Port":81}]', '[{"Name":"a","Port":80}]', '[{"Name":"a","Port":80},{"Name":"b","Port":81}]', '[{"Port":80,"Default":true}]', '[{"Name":"a","Default":true}]', '[{"Name":"a","Port":70000,"Default":true},{"Name":"A","Port":80}]')
    print("== 1. Service.Ports")
    for v in lists:
        reg('"Service":{"Service":"s","Ports":%s}' % v, ports=True)
    reg('"Service":{"Service":"s","Port":70,"Ports":%s}' % lists[0], ports=True)
    reg('"Service":{"Service":"s","Port":80,"Ports":%s}' % lists[0], ports=True)
    reg('"Service":{"Service":"s","Port":70,"Ports":[]}', ports=True)
    print("== 1. Service.Proxy.LocalServicePorts")
    for v in lists:
        reg('"Service":{"Service":"s","Proxy":{"LocalServicePorts":%s}}' % v, ports=True)
    reg('"Service":{"Service":"s","Proxy":{"LocalServicePort":70,"LocalServicePorts":%s}}' % lists[0], ports=True)
    reg('"Service":{"Service":"s","Proxy":{"local_service_ports":%s}}' % lists[0], ports=True)
    print("== 1. both, in a connect-proxy")
    reg('"Service":{"Service":"s","Kind":"connect-proxy","Ports":%s,"Proxy":{"DestinationServiceName":"x","LocalServicePorts":%s}}' % (lists[0], lists[0]), ports=True)
    reg('"Service":{"Service":"s","Kind":"connect-proxy","Port":1,"Proxy":{"DestinationServiceName":"x","LocalServicePorts":%s}}' % lists[0], ports=True)

    print("== 2. checks of Connect.SidecarService")
    for c in ('{"Nope":1}', '{"Interval":"1s","Nope":1}', '{"SuccessBeforePassing":"1s"}', '{"Interval":5}', '{"Interval":true}', '{"Interval":"x"}', '{"TTL":5}', '{"HTTP":5}', '{"Interval":"1s","HTTP":"http://x"}', '{"http":"http://x","interval":"1s"}', "5", "null"):
        reg('"Service":{"Service":"s","Connect":{"SidecarService":{"Check":%s}}}' % c)
        reg('"Service":{"Service":"s","Connect":{"SidecarService":{"Checks":[%s]}}}' % c)
    reg('"Service":{"Service":"s","Connect":{"SidecarService":{"Checks":{}}}}')

    print("== 3. a fault in a value that a later equal key replaces")
    reg('"Address":5,"Address":"192.0.2.1"', base="")
    for rest in ('"Service":{"Nope":1},"Service":{"Service":"s"}', '"Service":{"Port":"x"},"service":{"Service":"s"}', '"Service":5,"Service":{"Service":"s"}', '"Service":{"Service":"s","Port":"x","Port":1}', '"Service":{"Service":"s","Weights":{"Nope":1},"Weights":{"Passing":2}}',
                 '"Service":{"Service":"s","Proxy":{"Nope":1},"Proxy":{"LocalServicePort":1}}', '"Service":{"Service":"s","Proxy":{"LocalServicePort":"x"},"Proxy":{"LocalServicePort":1}}', '"Check":{"Name":"c","Definition":{"HTTP":5},"Definition":{"HTTP":"http://x"}}', '"Check":{"Name":"c","Definition":{"Interval":"x"},"Definition":{"Interval":"1s"}}',
                 '"Check":{"Name":"c","Definition":{"Interval":"x","Interval":"1s"}}', '"NodeMeta":{"a":5},"NodeMeta":{"a":"1"}', '"NodeMeta":{"a":5,"a":"1"}', '"Service":{"Port":"x"},"Service":{"Nope":1}'):
        reg(rest)

    print("== 4. the same key twice with good values")
    pairs = [("Service", '{"Service":"s","Port":1}', '{"Address":"a"}'), ("Check", '{"Name":"c","Notes":"n"}', '{"Output":"o"}'), ("Checks", '[{"Name":"c","Notes":"n"},{"Name":"d"}]', '[{"Name":"e"}]'), ("NodeMeta", '{"a":"1"}', '{"b":"2"}'), ("TaggedAddresses", '{"lan":"192.0.2.7"}', '{"wan":"192.0.2.8"}'), ("Locality", '{"Region":"r"}', '{"Zone":"z"}')]
    svc = [("Tags", '["a","b"]', '["c"]'), ("Weights", '{"Passing":3}', '{"Warning":2}'), ("Meta", '{"a":"1"}', '{"b":"2"}'), ("TaggedAddresses", '{"lan":{"Address":"192.0.2.7"}}', '{"lan":{"Port":7}}'), ("Ports", '[{"Name":"a","Port":80,"Default":true},{"Name":"b","Port":81}]', '[{"Name":"c","Default":true}]'),
           ("Proxy", '{"LocalServicePort":1}', '{"LocalServiceAddress":"192.0.2.7"}')]
    prox = [("Config", '{"a":1,"c":{"x":1}}', '{"b":2,"c":{"y":1}}'), ("MeshGateway", '{"Mode":"local"}', "{}"), ("Expose", '{"Checks":true}', '{"Paths":[{"Path":"/"}]}'), ("Upstreams", '[{"DestinationName":"u","LocalBindPort":1},{"DestinationName":"v","LocalBindPort":2}]', '[{"Datacenter":"d"}]')]
    defs = [("Header", '{"a":["1","2"]}', '{"b":["3"]}'), ("HTTP", '"http://x"', '""')]
    for rows, wrap in ((pairs, "%s"), (svc, '"Service":{"Service":"s",%s}'), ([("Connect", '{"Native":true}', "{}")], '"Service":{"Service":"s","Port":1,%s}'), (prox, '"Service":{"Service":"s","Proxy":{%s}}'), ([("Definition", '{"HTTP":"http://x"}', '{"Method":"GET"}')], '"Check":{"Name":"c",%s}'), (defs, '"Check":{"Name":"c","Definition":{%s}}')):
        for key, a, b in rows:
            for second in dict.fromkeys((b, "null", "[]" if a[0] == "[" else "{}" if a[0] == "{" else "null")):
                reg(wrap % f'"{key}":{a},"{key}":{second}')
    reg('"Service":{"Service":"s","Port":1},"Service":{"Service":"t"}')
    reg('"Service":{"Service":"s","Port":1},"service":{"Address":"a"}')
    reg('"Service":{"Service":"s","Port":1},"Service":null,"Service":{"Address":"a"}')
    reg('"Service":{"Service":"s","Port":1,"Port":null}')
    say("PUT /v1/txn, Service twice", raw("PUT", "/v1/txn", '[{"Service":{"Verb":"set","Node":"d1","Service":{"Service":"tx","Port":1,"Meta":{"a":"1"}},"Service":{"Address":"a","Meta":{"b":"2"}}}}]'))
    print("  null once")
    for rest in ('"Proxy":null', '"Connect":null', '"Connect":{"SidecarService":null}', '"Weights":null'):
        reg('"Service":{"Service":"s",%s}' % rest)

    print("== 5. long values (<x*N>: N times x)")
    for size in (2000, 100000):
        for path, body in (("/v1/catalog/register", '{"%s":1}'), ("/v1/txn", '[{"KV":{"%s":1}}]'), ("/v1/catalog/register", '{"Node":"long","Address":"192.0.2.1","Check":{"Name":"c","ServiceID":"%s"}}')):
            r = raw("PUT", path, body % ("x" * size))
            say(f"PUT {path} {short(body % ('x' * size))}", r, f"{len(r.body)} bytes, Content-Length {r.get('Content-Length')}")
    one.close()


@item
def w15():
    """The keys of a service definition (Connect.SidecarService) and of its checks, on PUT /v1/catalog/register."""
    from rpc_probe import DC, Session, enc

    n = [0]
    one = Session(S1)

    def keys(v):
        """v without the fields that hold nothing, on every level."""
        if not isinstance(v, dict):
            return [keys(x) for x in v] if isinstance(v, list) else v
        return {k: x for k, x in ((k, keys(x)) for k, x in v.items()) if x not in (None, "", 0, False, [], {})}

    def reg(service):
        """Registers a node of its own with the text service; gives the answer and, stored, the service over HTTP and over 0x04."""
        n[0] += 1
        name = f"k{n[0]}"
        r = raw("PUT", "/v1/catalog/register", '{"Node":"%s","Address":"192.0.2.1","Service":%s}' % (name, service))
        if r.code() != "200":
            return r, None, None
        wire = one.call(one.open(), "Catalog.NodeServices", enc({"Datacenter": DC, "Node": name}), 1)[1]["NodeServices"]["Services"]
        return r, json.loads(raw("GET", f"/v1/catalog/node/{name}").body)["Services"]["s"], wire["s"]

    side = '{"Service":"s","Connect":{"SidecarService":%s}}'

    def table(where, wrap, get, rows):
        """Per key: the answer to a value of a wrong type, and what a good value leaves."""
        print(f"== keys of {where}: a wrong value, then a good one")
        for key, bad, good in rows:
            r, http, wire = reg(wrap % f'{{"{key}":{bad}}}')
            print(f"  {key} = {bad}: {r.code()} {short(r.body.decode(), 1200)}" + ("" if wire is None else f"; stored {json.dumps(keys(get(wire)))}"))
            if "unknown field" in r.body.decode():
                continue
            r, http, wire = reg(wrap % f'{{"{key}":{good}}}')
            print(f"      {good}: {r.code()} " + (short(r.body.decode(), 1200) if wire is None else f"HTTP {json.dumps(keys(get(http)))}, 0x04 {json.dumps(keys(get(wire)))}"))

    TEXT, BOOL, INT, DUR, LIST = ('5', '"v"'), ('"x"', "true"), ('"x"', "3"), ('"x"', '"3s"'), ('{}', '["v","w"]')
    of = lambda kind, names: [(k, *kind) for k in names.split()]  # noqa: E731
    check = (of(TEXT, "CheckID Name Status Notes HTTP H2PING Method Body TCP UDP AliasNode AliasService DockerContainerID Shell GRPC OSService TLSServerName ProxyHTTP ProxyGRPC ServiceID SessionName docker_container_id tls_server_name service_id")
             + of(BOOL, "H2PingUseTLS DisableRedirects TCPUseTLS GRPCUseTLS TLSSkipVerify tls_skip_verify tcp_use_tls grpc_use_tls h2ping_use_tls") + of(INT, "SuccessBeforePassing FailuresBeforeWarning FailuresBeforeCritical OutputMaxSize")
             + of(DUR, "Interval Timeout TTL DeregisterCriticalServiceAfter deregister_critical_service_after") + of(LIST, "ScriptArgs Args script_args args") + [("Header", "5", '{"a":["v"]}')]
             # names that a check has elsewhere, and other spellings
             + of(TEXT, "ID Token Type Output Node ServiceName ServiceTags ExposedPort Script Datacenter Namespace Partition EnterpriseMeta PeerName CreateIndex Definition Nope check_id session_name os_service alias_node alias_service")
             + of(TEXT, "disable_redirects output_max_size success_before_passing failures_before_warning failures_before_critical proxy_http proxy_grpc h2_ping_use_tls tls_skipverify service_name ArgsSnake ScriptArgsSnake"))
    table("Connect.SidecarService.Check", side % '{"Check":%s}', lambda s: s["Connect"].get("SidecarService", {}).get("Check", {}), check)

    print("== the same keys in Checks: what differs from Check")
    differs = 0
    for key, bad, good in check:
        for v in (bad, good):
            a, _, wa = reg(side % f'{{"Check":{{"{key}":{v}}}}}')
            b, _, wb = reg(side % f'{{"Checks":[{{"{key}":{v}}}]}}')
            same = a.code() == b.code() and a.body.replace(b".Check of", b".Checks of").replace(b".Check.", b".Checks.") == b.body and (wa is None or wa["Connect"]["SidecarService"]["Check"] == wb["Connect"]["SidecarService"]["Checks"][0])
            if not same:
                differs += 1
                print(f"  {key} = {v}: Check {a.code()} {a.body.decode()!r}, Checks {b.code()} {b.body.decode()!r}")
    print(f"  {differs} of {2 * len(check)} differ")

    print("== both spellings in one check, over 0x04")
    for a, va, b, vb in (("TLSServerName", '"plain"', "tls_server_name", '"snake"'), ("DockerContainerID", '"plain"', "docker_container_id", '"snake"'), ("ServiceID", '"plain"', "service_id", '"snake"'), ("DeregisterCriticalServiceAfter", '"1s"', "deregister_critical_service_after", '"2s"'), ("TLSSkipVerify", "false", "tls_skip_verify", "true"), ("TCPUseTLS", "false", "tcp_use_tls", "true"),
                         ("ScriptArgs", '["plain"]', "script_args", '["snake"]'), ("ScriptArgs", '["plain"]', "args", '["args"]'), ("ScriptArgs", '["plain"]', "Args", '["Args"]'), ("script_args", '["snake"]', "args", '["args"]'), ("TLSServerName", '""', "tls_server_name", '"snake"'),
                         ("H2PING", '"v"', "H2PingUseTLS", "false"), ("H2PING", '"v"', "h2ping_use_tls", "false"), ("H2PING", '""', "H2PingUseTLS", "false")):
        for text in (f'"{a}":{va},"{b}":{vb}', f'"{b}":{vb},"{a}":{va}'):
            r, _, wire = reg(side % f'{{"Check":{{{text}}}}}')
            print(f"  {text}: {r.code()} " + (r.body.decode() if wire is None else json.dumps(keys(wire["Connect"]["SidecarService"]["Check"]))))

    PORTS = ("5", '[{"Name":"a","Port":80,"Default":true}]')
    table("Connect.SidecarService", side, lambda s: s["Connect"].get("SidecarService", {}),
          of(TEXT, "Kind ID Name Address SocketPath Token") + of(BOOL, "EnableTagOverride enable_tag_override") + of(INT, "Port") + of(LIST, "Tags") + of(PORTS, "Ports") + of(("5", '{"a":{"Address":"v","Port":3}}'), "TaggedAddresses tagged_addresses") + of(("5", '{"a":"v"}'), "Meta")
          + of(("5", '{"Passing":3}'), "Weights") + of(("5", '{"Region":"v"}'), "Locality") + of(("5", '{"LocalServicePort":3}'), "Proxy") + of(("5", '{"Native":true}'), "Connect") + of(("5", "{}"), "AI Check") + of(("5", "[{}]"), "Checks")
          + of(TEXT, "Service Datacenter Namespace Partition EnterpriseMeta PeerName ContentHash LocallyRegisteredAsSidecar CreateIndex ModifyIndex Nope socket_path ports sidecar_service"))
    table("Service", '%s', lambda s: s, [(k, "5", "{}") for k in ("Check", "Checks", "check")])
    for v in ("5", '{"Nope":1}', "{}", "null"):
        r, http, wire = reg('{"Service":"s","AI":%s}' % v)
        print(f"  Service.AI = {v}: {r.code()} " + (short(r.body.decode(), 1200) if wire is None else f"HTTP {json.dumps(http.get('AI', 'no key'))}, 0x04 {json.dumps(wire['AI'])}"))

    for v in ('{"InferenceModel":{},"MCPServer":{}}', '{"inference_model":{},"mcp_server":{}}', '{"InferenceModel":5}', '{"MCPServer":5}', '{"InferenceModel":{"Nope":1}}', '{"MCPServer":{"Nope":1}}'):
        r, http, wire = reg(side % '{"AI":%s}' % v)
        print(f"  SidecarService.AI = {v}: {r.code()} " + (short(r.body.decode(), 1200) if wire is None else f"HTTP {json.dumps(http['Connect']['SidecarService'].get('AI', 'no key'))}, 0x04 {json.dumps(wire['Connect']['SidecarService']['AI'])}"))
    up = lambda s: s["Proxy"].get("Upstreams", [{}])[0]  # noqa: E731
    table("Proxy.Upstreams", '{"Service":"s","Proxy":{"Upstreams":[%s]}}', up, of(TEXT, "DestinationPort destination_port DestinationPeer DestinationPartition LocalBindSocketMode Nope"))
    table("Proxy.Upstreams of a connect-proxy", '{"Service":"s","Kind":"connect-proxy","Port":1,"Proxy":{"DestinationServiceName":"x","Upstreams":[%s]}}', up, [("DestinationPort", "5", '"v","DestinationName":"u","LocalBindPort":1')])

    print("== every key and value on 0x04, and on HTTP, of objects that hold nothing")
    full = ('{"Service":"s","Port":1,"TaggedAddresses":{"a":{}},"Weights":{"Passing":1},"Locality":{},"Ports":[],"Proxy":{"Upstreams":[{}],"Expose":{"Paths":[{}]},"EnvoyExtensions":[{}],"LocalServicePorts":[{}],"MeshGateway":{},"TransparentProxy":{},"AccessLogs":{}},'
            '"Connect":{"SidecarService":{"Check":{},"Checks":[{}],"Proxy":{},"Connect":{},"Weights":{},"Locality":{},"TaggedAddresses":{"a":{}}}}}')
    r, http, wire = reg(full)
    print(f"  {full}: {r.code()} {r.body.decode()!r}")
    flat = lambda v: v if isinstance(v, str) else short(json.dumps({k: ("{...}" if isinstance(x, dict) and x else "[...]" if isinstance(x, list) and x else x) for k, x in v.items()}), 1600)  # noqa: E731
    walk = (("NodeService", lambda s: s), ("ServiceAddress", lambda s: s["TaggedAddresses"]["a"]), ("Weights", lambda s: s["Weights"]), ("Locality", lambda s: s["Locality"]), ("ConnectProxyConfig", lambda s: s["Proxy"]), ("Upstream", lambda s: s["Proxy"]["Upstreams"][0]), ("ExposeConfig", lambda s: s["Proxy"]["Expose"]), ("ExposePath", lambda s: s["Proxy"]["Expose"]["Paths"][0]),
            ("EnvoyExtension", lambda s: s["Proxy"]["EnvoyExtensions"][0]), ("ServicePort", lambda s: s["Proxy"]["LocalServicePorts"][0]), ("MeshGatewayConfig", lambda s: s["Proxy"]["MeshGateway"]), ("TransparentProxyConfig", lambda s: s["Proxy"]["TransparentProxy"]), ("AccessLogsConfig", lambda s: s["Proxy"]["AccessLogs"]), ("ServiceConnect", lambda s: s["Connect"]),
            ("ServiceDefinition", lambda s: s["Connect"]["SidecarService"]), ("CheckType", lambda s: s["Connect"]["SidecarService"]["Check"]), ("CheckType in Checks", lambda s: s["Connect"]["SidecarService"]["Checks"][0]))
    for what, get in walk if wire else ():
        for how, s in (("0x04", wire), ("HTTP", http)):
            try:
                v = get(s)
            except (KeyError, TypeError):
                v = "no such key"
            print(f"  {what} {how}: {flat(v)}")
    # objects of the other write routes whose type errors are in w2
    call = lambda method, body: one.call(one.open(), method, enc({"Datacenter": DC, **body}), 1)[1]  # noqa: E731
    put("/v1/catalog/register", {"Node": "n", **NODE, "Check": {"Name": "c", "Definition": {}}, "Service": {"Service": "s"}})
    put("/v1/coordinate/update", {"Node": "n", "Coord": {"Vec": [0] * 8, "Error": 1, "Adjustment": 0, "Height": 0}})
    sid = json.loads(put("/v1/session/create", {"Node": "n", "Checks": []}).body)["ID"]
    qid = json.loads(raw("POST", "/v1/query", {"Name": "q", "Service": {"Service": "s", "Failover": {"Targets": [{"Peer": "p"}]}}}).body)["ID"]
    c = call("Health.NodeChecks", {"Node": "n"})["HealthChecks"][0]
    q = call("PreparedQuery.Get", {"QueryID": qid})["Queries"][0]
    time.sleep(7)  # coordinates are written in batches
    for what, v in (("Node", call("Catalog.NodeServices", {"Node": "n"})["NodeServices"]["Node"]), ("HealthCheck", c), ("HealthCheckDefinition", c["Definition"]), ("Session", call("Session.Get", {"SessionID": sid})["Sessions"][0]), ("PreparedQuery", q), ("ServiceQuery", q["Service"]), ("QueryFailoverOptions", q["Service"]["Failover"]),
                    ("QueryFailoverTarget", q["Service"]["Failover"]["Targets"][0]), ("QueryTemplateOptions", q["Template"]), ("QueryDNSOptions", q["DNS"]), ("AutopilotConfig", call("Operator.AutopilotGetConfiguration", {})), ("Coordinate", [x for x in call("Coordinate.ListNodes", {})["Coordinates"] if x["Node"] == "n"][0])):
        print(f"  {what} 0x04: {flat(v)}")
    one.close()


@item
def w16():
    """A service with Ports: from an agent to the leader, and sent to the leader itself; a connect-proxy without a port."""
    from rpc_probe import DC, Session, enc

    ports = lambda d, *names: json.dumps({k: d.get(k, "no key") for k in names})  # noqa: E731
    proxy = '"Kind":"connect-proxy","Proxy":{"DestinationServiceName":"x"}'
    a, b = '{"Name":"a","Port":80,"Default":true}', '{"Name":"b","Port":81}'

    def catalog(name):
        for x in json.loads(raw("GET", f"/v1/catalog/service/{name}").body) or [None]:
            print(f"      /v1/catalog/service/{name}:", ports(x, "Node", "ServicePort", "ServicePorts") if x else "[]")

    print("== 1. PUT /v1/agent/service/register on an agent, which syncs to the leader s1")
    cases = [("one", f'"Ports":[{a}]'), ("two", f'"Ports":[{b},{a}]'), ("nodefault", f'"Ports":[{b}]'), ("nodefault2", f'"Ports":[{b},{{"Name":"c","Port":82}}]'), ("same", f'"Port":80,"Ports":[{a}]'), ("other", f'"Port":70,"Ports":[{a}]'),
             ("empty", '"Port":70,"Ports":[]'), ("null", '"Port":70,"Ports":null'), ("plain", '"Port":70'), ("proxyports", f'{proxy},"Ports":[{a}]'), ("proxynone", proxy), ("proxysocket", f'{proxy},"SocketPath":"/s"'),
             ("sidecar", f'"Ports":[{a},{b}],"Connect":{{"SidecarService":{{}}}}')]
    for who, host in (("client", f"{P}.31"), ("follower", f"{P}.12"), ("leader", S1)):
        print(f"-- the agent is the {who}")
        for case, rest in cases if who == "client" else cases[:2] + [cases[8]]:
            name = f"{who}-{case}"
            say(f"{name} {rest}", raw("PUT", "/v1/agent/service/register", '{"Name":"%s",%s}' % (name, rest), host=host))
            time.sleep(1.5)
            for i in (name, f"{name}-sidecar-proxy")[: 1 + (case == "sidecar")]:
                r = raw("GET", f"/v1/agent/service/{i}", host=host)
                print(f"      /v1/agent/service/{i}:", ports(json.loads(r.body), "Port", "Ports", "Proxy") if r.code() == "200" else r.code())
                catalog(i)

    one = Session(S1)

    def rpc(method, body):
        h, v, _ = one.call(one.open(), method, enc({"Datacenter": DC, **body}), 1)
        return h["Error"], v

    def both(rest):
        """The same service over 0x04 and over HTTP, each on a node of its own."""
        n[0] += 1
        print(f"  {rest}")
        for how in ("0x04", "HTTP"):
            name = f"{how.lower()}-{n[0]}"
            body = {"Node": name, "Address": "192.0.2.1", "Service": {"ID": name, "Service": name, **json.loads("{%s}" % rest)}}
            if how == "0x04":
                err, _ = rpc("Catalog.Register", body)
                print("    0x04: Error", json.dumps(err))
            else:
                r = raw("PUT", "/v1/catalog/register", json.dumps(body))
                print(f"    HTTP: {r.code()} {r.body!r}")
            _, v = rpc("Catalog.NodeServices", {"Node": name})
            got = ((v["NodeServices"] or {}).get("Services") or {}).get(name)
            print("      Catalog.NodeServices:", ports(got, "Kind", "Port", "Ports") if got else "not stored")
            if got:
                catalog(name)

    n = [0]
    print("== 2. Catalog.Register at the leader")
    for rest in (f'"Ports":[{a}]', f'"Port":80,"Ports":[{a}]', f'"Port":70,"Ports":[{a}]', f'"Port":81,"Ports":[{a},{b}]', f'"Port":80,"Ports":[{b},{a}]', f'"Ports":[{b}]', f'"Port":81,"Ports":[{b}]', f'"Port":70,"Ports":[{b}]', '"Port":70,"Ports":[]',
                 f'"Port":80,"Ports":[{a},{a.replace("80", "81")}]', f'"Port":80,"Ports":[{a},{a.replace("80", "81").replace(chr(34) + "a", chr(34) + "b")}]', f'"Port":80,"Ports":[{a},{{"Port":81}}]', f'"Port":80,"Ports":[{a},{{"Name":"b"}}]'):
        both(rest)
    print("== 3. a connect-proxy at the leader")
    for rest in (proxy, f'{proxy},"SocketPath":"/s"', f'{proxy},"Port":1', f'{proxy},"Ports":[]', f'{proxy},"Ports":[{a}]', f'{proxy},"Port":80,"Ports":[{a}]', '"Kind":"connect-proxy"', '"Kind":"connect-proxy","Port":1'):
        both(rest)
    print("== 4. how often ModifyIndex of a service rises within four minutes in which nobody registers anything")
    rose, last, end = {}, {}, time.monotonic() + 240
    while time.monotonic() < end:
        for name in [f"{who}-{case}" for who in ("client", "follower", "leader") for case in ("one", "two", "plain")] + ["client-empty", "client-null", "client-proxysocket"]:
            i = json.loads(raw("GET", f"/v1/catalog/service/{name}").body)[0]["ModifyIndex"]
            rose[name] = rose.get(name, -1) + (last.get(name) != i)
            last[name] = i
        time.sleep(1)
    print("  ", json.dumps(rose))


@item
def w17():
    """Deregister with bad types and a PeerName; two spellings of a key with a fault; AI, a sidecar's ID and Ports on 0x04 and in a transaction; Namespace in other cases."""
    from rpc_probe import DC, Session, enc

    n, one = [0], [Session(S1)]
    ai, sid, two = '"AI":{}', '"Connect":{"SidecarService":{"ID":"i"}}', '"Port":70,"Ports":[{"Name":"a","Port":80,"Default":true}]'
    ports = two.split(",", 1)[1]

    def rpc(method, body):
        """Error and body of the reply; a new connection when the server closed the last one."""
        for _ in range(2):
            h, v, _ = one[0].call(one[0].open(), method, enc({"Datacenter": DC, **body}), 1, timeout=8)
            if h is not None:
                return h["Error"], v
            why, one[0] = one[0].closed or "none", Session(S1)
            if method not in ("Catalog.NodeServices",):
                return f"NO REPLY ({why})", None

    def left():
        """What is there of the node n."""
        v = json.loads(raw("GET", "/v1/catalog/node/n").body)
        if v is None:
            return "node gone"
        return f"node, services {sorted(v['Services'])}, checks {sorted(c['CheckID'] for c in json.loads(raw('GET', '/v1/health/node/n').body))}"

    def dereg(rest, wire=True):
        """The body rest over HTTP and over 0x04, each against a fresh node n."""
        for how in ("HTTP", "0x04")[: 1 + wire]:
            r = put("/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "s"}, "Checks": [{"CheckID": "sc", "Name": "sc", "ServiceID": "s"}, {"CheckID": "nc", "Name": "nc"}]})
            assert r.code() == "200", r.body
            if how == "HTTP":
                say(rest, raw("PUT", "/v1/catalog/deregister", rest), left())
            else:
                e, v = rpc("Catalog.Deregister", json.loads(rest))
                print("      0x04: Error", json.dumps(e), json.dumps(v) + ";", left())

    print("== 1. PUT /v1/catalog/deregister and Catalog.Deregister of a node n with a service s and the checks sc (of s) and nc (of n)")
    for rest in ('{"Node":"n"}', '{"Node":"n","Address":"192.0.2.9"}', '{"node":"n","ServiceID":"s"}'):
        dereg(rest)
    for key in ("Address", "address", "ADDRESS", "Node", "ServiceID", "CheckID", "checkid", "PeerName", "Datacenter"):
        for v in ("5", "{}", "[]", "true", "null") if key in ("Address", "Node", "CheckID") else ("5", '"x"', "null"):
            dereg(('{"%s":%s}' if key == "Node" else '{"Node":"n","%s":%s}') % (key, v), wire=key[0].isupper())
    dereg('{"Address":5,"Node":"n","Address":"192.0.2.1"}', wire=False)
    for v in ('"p"', '""', '"local"'):
        for rest in ("", ',"ServiceID":"s"', ',"CheckID":"nc"', ',"CheckID":"sc"', ',"ServiceID":"s","CheckID":"sc"'):
            dereg('{"Node":"n","PeerName":%s%s}' % (v, rest))
    dereg('{"PeerName":"p"}')
    dereg('{"Node":"n","PeerName":"p","Datacenter":"x"}')
    dereg('{"Node":"n","peername":"p"}', wire=False)

    def stored(name):
        v = (rpc("Catalog.NodeServices", {"Node": name})[1] or {}).get("NodeServices")
        return (v or {}).get("Services", {}).get(name) if v else None

    def reg(rest, pick):
        """A service of its own node with the keys rest; pick takes what to show from what is stored."""
        n[0] += 1
        name = f"d{n[0]}"
        r = raw("PUT", "/v1/catalog/register", '{"Node":"%s","Address":"192.0.2.1","Service":{"Service":"%s","ID":"%s",%s}}' % (name, name, name, rest))
        s = stored(name)
        return r, "not stored" if s is None else "stored " + json.dumps(pick(s))

    # place, the service around the object, the object as stored, pairs: plain key, other key, two good values, an empty one, wrong ones
    places = [("a check of the sidecar", '"Connect":{"SidecarService":{"Check":%s}}', lambda s: s["Connect"]["SidecarService"]["Check"],
               [("ScriptArgs", "args", '["a"]', '["b"]', "[]", ("[5]", '"x"')), ("args", "script_args", '["a"]', '["b"]', "[]", ("[5]",)), ("TLSServerName", "tls_server_name", '"x"', '"s"', '""', ("5",)), ("TLSSkipVerify", "tls_skip_verify", "true", "true", "false", ("5",)),
                ("DeregisterCriticalServiceAfter", "deregister_critical_service_after", '"1s"', '"2s"', '"0s"', ('"x"', "[]"))]),
              ("Proxy", '"Proxy":%s', lambda s: s["Proxy"],
               [("LocalServicePort", "local_service_port", "1", "2", "0", ('"x"', "80.5")), ("DestinationServiceName", "destination_service_name", '"x"', '"s"', '""', ("5",)), ("MeshGateway", "mesh_gateway", '{"Mode":"local"}', '{"Mode":"remote"}', "{}", ("5", '{"Mode":5}', '{"Nope":1}')),
                ("LocalServicePorts", "local_service_ports", '[{"Name":"x"}]', '[{"Name":"s"}]', "[]", ("5", '[{"Nope":1}]'))]),
              ("an upstream", '"Proxy":{"Upstreams":[%s]}', lambda s: s["Proxy"]["Upstreams"][0],
               [("LocalBindPort", "local_bind_port", "1", "2", "0", ('"x"', "80.5")), ("DestinationName", "destination_name", '"x"', '"s"', '""', ("5",)), ("Config", "config", '{"a":1}', '{"b":2}', "{}", ("5",))]),
              ("a path of Expose", '"Proxy":{"Expose":{"Paths":[%s]}}', lambda s: s["Proxy"]["Expose"]["Paths"][0], [("ListenerPort", "listener_port", "1", "2", "0", ('"x"', "80.5"))])]
    print("== 2. two spellings of one key")
    for place, around, get, pairs in places:
        for plain, other, a, b, empty, bad in pairs:
            print(f"-- {place}: {plain}, {other}")
            field = {"args": "ScriptArgs"}.get(plain, plain)
            objs = [f'"{k1}":{v1},"{k2}":{v2}' for w in bad for k1, v1, k2, v2 in ((plain, a, other, w), (other, w, plain, a), (plain, w, other, b), (other, b, plain, w))]
            objs += [f'"{k}":{v},"{k}":{w}' for w in bad[:1] for k, v in ((other, b),)]
            objs += [f'"{plain}":{a},"{other}":{b},"{plain}":{e}' for e in (empty, "null")] + [f'"{plain}":{a},"{plain}":{e},"{other}":{b}' for e in (empty, "null")] + [f'"{other}":{b},"{plain}":{a},"{other}":{e}' for e in (empty, "null")]
            objs += [f'"{plain}":{e},"{other}":{b}' for e in (empty, "null")] + [f'"{plain}":{a},"{other}":{e}' for e in (empty, "null")]
            if empty == '"0s"':
                objs += [f'"{plain}":{e},"{other}":"x"' for e in (empty, "null")]
            for o in objs:
                r, what = reg(around % ("{" + o + "}"), lambda s: {field: get(s).get(field, "no key")})
                print(f"  {{{o}}}: {r.code()}", what if r.code() == "200" else f"{r.body.decode()!r}; {what}")

    def show(s):
        """Of a stored service what this item asks for; of a sidecar definition only what is not empty."""
        side = s["Connect"]["SidecarService"]
        return {"Port": s["Port"], "Ports": s["Ports"], "AI": s["AI"], "Native": s["Connect"]["Native"], "SidecarService": side and {k: side[k] for k in ("ID", "Port", "Ports") if side[k]}}

    combos = [ai, '"AI":null', '"AI":{"MCPServer":{"Path":"/m"}}', '"AI":{"Role":"x"}', sid, two, ports, f"{ai},{sid}", f"{ai},{two}", f"{sid},{two}", f"{ai},{sid},{two}", f"{two},{sid},{ai}", f'{ai},{sid},"Port":70,"Ports":[{{"Name":"b","Port":81}}]',
              f'"Kind":"connect-proxy",{ai},{sid}', f'"Kind":"connect-proxy",{ai},{sid},{ports}', f'{ai},"Connect":{{"Native":true,"SidecarService":{{"ID":"i"}}}}', f'"Kind":"connect-proxy",{ai}', f'"Kind":"connect-proxy",{ai},{ports}', f'"Kind":"connect-proxy",{sid}', f'"Kind":"connect-proxy",{sid},{ports}', '"Connect":{"SidecarService":{}}', f'{ports},"Connect":{{"SidecarService":{{}}}}',
              f'{ports},"Connect":{{"Native":true}}', '"Ports":[{"Name":"b","Port":81}],"Connect":{"Native":true}', '"Ports":[{"Name":"b","Port":81}]', '"Kind":"connect-proxy","Proxy":{"DestinationServiceName":"x"}']

    print("== 3. Catalog.Register and /v1/catalog/register, 4. a set in PUT /v1/txn and in Txn.Apply")
    put("/v1/catalog/register", {"Node": "t", **NODE})
    for rest in combos:
        print(f"  {rest}")
        for how in ("0x04 register", "HTTP register", "0x04 txn", "HTTP txn"):
            n[0] += 1
            name = f"e{n[0]}"
            node = "t" if "txn" in how else name
            svc = json.loads('{"ID":"%s","Service":"%s",%s}' % (name, name, rest))
            body = {"Node": name, "Address": "192.0.2.1", "Service": svc}
            ops = [{"Service": {"Verb": "set", "Node": "t", "Service": svc}}]
            if how == "0x04 register":
                e, _ = rpc("Catalog.Register", body)
                got = "Error " + json.dumps(e)
            elif how == "0x04 txn":
                e, v = rpc("Txn.Apply", {"Ops": ops})
                got = f"Error {json.dumps(e)}, Errors {json.dumps((v or {}).get('Errors'))}"
            else:
                r = raw("PUT", *(("/v1/txn", json.dumps(ops)) if "txn" in how else ("/v1/catalog/register", json.dumps(body))))
                got = f"{r.code()} {short(r.body.decode(), 900)!r}"
            v = (rpc("Catalog.NodeServices", {"Node": node})[1] or {}).get("NodeServices")
            s = v["Services"].get(name) if v else None
            print(f"    {how}: {got}; " + ("not stored" if s is None else "stored " + short(json.dumps(show(s)), 1500)))
            if s is not None and "Ports" in rest:
                for x in json.loads(raw("GET", f"/v1/catalog/service/{name}").body):
                    print("      /v1/catalog/service:", json.dumps({k: x.get(k, "no key") for k in ("ServicePort", "ServicePorts")}))

    print("== 4. are the values of these keys looked at in PUT /v1/txn")
    for rest in ('"AI":5', '"AI":{"Nope":1}', '"Ports":5', '"Ports":[{"Nope":1}]', '"Connect":5', '"Connect":{"SidecarService":5}', '"Connect":{"SidecarService":{"Nope":1}}', '"Connect":{"Nope":1}'):
        say(rest, raw("PUT", "/v1/txn", '[{"Service":{"Verb":"set","Node":"t","Service":{"Service":"u",%s}}}]' % rest))
    print("== 5. Namespace in other cases")
    for key in ("Namespace", "namespace", "NAMESPACE", "nameSpace"):
        for v in ('"x"', '""', "null"):
            print(f"  {key}: {v}")
            for path, body in (("register", '{"Node":"ns","Address":"192.0.2.1",%s}'), ("register", '{"Node":"ns","Address":"192.0.2.1","Service":{"Service":"s",%s}}'), ("register", '{"Node":"ns","Address":"192.0.2.1","Check":{"Name":"c",%s}}'), ("deregister", '{"Node":"ns",%s}')):
                say(f"  {path} {body % '...'}", raw("PUT", f"/v1/catalog/{path}", body % f'"{key}":{v}'))


@item
def w18():
    """LockIndex, Session, Flags and the indexes of a key through locks, writes, transactions and the end of a session; whether an error text repeats the token."""
    from rpc_probe import DC, Session, enc

    n, one = [0], Session(S1)
    put("/v1/catalog/register", {"Node": "n", **NODE})
    new = lambda behavior="release": json.loads(put("/v1/session/create", {"Node": "n", "Checks": [], "LockDelay": "0s", "Behavior": behavior}).body)["ID"]  # noqa: E731

    def scenario(start, steps, behavior="release"):
        """Brings a new key into the state start, then runs the steps; after each what the key shows."""
        n[0] += 1
        key, ids, old = f"k{n[0]}", {"S1": new(behavior), "S2": new()}, {}

        def fill(text):
            for name, i in ids.items():
                text = text.replace(name, i)
            return text.replace("MOD", str(old.get("ModifyIndex", 0))).replace("KEY", key)

        def show(before):
            r = raw("GET", f"/v1/kv/{key}")
            if r.code() == "404":
                old.clear()
                return "no key"
            e = json.loads(r.body)[0]
            moved = [k for k in ("CreateIndex", "ModifyIndex") if before and e[k] != before.get(k)]
            old.clear()
            old.update(e)
            sess = {v: k for k, v in ids.items()}.get(e.get("Session"), e.get("Session", "no key"))
            return f"LockIndex {e['LockIndex']}, Session {sess}, Flags {e['Flags']}, Value {e['Value']}" + (f"; moved: {', '.join(moved) or 'nothing'}" if before else "")

        for q in {"no key": [], "held 1": ["acquire=S1"], "held 2": ["acquire=S1", "release=S1", "acquire=S1"], "released 1": ["acquire=S1", "release=S1"], "released 2": ["acquire=S1", "release=S1", "acquire=S1", "release=S1"]}[start]:
            put(f"/v1/kv/{key}?flags=3&{fill(q)}", "v")
        print(f"  {start}{'' if behavior == 'release' else ', behaviour ' + behavior}: {show(None)}")
        for step in steps:
            kind, _, rest = step.partition(" ")
            before = dict(old)
            if kind == "PUT":
                r = raw("PUT", f"/v1/kv/{key}?{fill(rest)}", "w")
            elif kind == "SAME":  # the value and the flags it has
                r = raw("PUT", f"/v1/kv/{key}?flags={old['Flags']}&{fill(rest)}", {"dg==": "v", "dw==": "w"}[old["Value"]])
            elif kind == "DELETE":
                r = raw("DELETE", f"/v1/kv/{key}")
            elif kind == "destroy":
                r = raw("PUT", f"/v1/session/destroy/{ids[rest]}")
            elif kind == "txn":
                r = raw("PUT", "/v1/txn", fill(rest))
            else:  # kvs or rtxn: 0x04
                op, _, ent = rest.partition(" ")
                ent = {"Key": key, "Value": "w", **json.loads(fill(ent or "{}"))}
                m, body = ("KVS.Apply", {"Op": op, "DirEnt": ent}) if kind == "kvs" else ("Txn.Apply", {"Ops": [{"KV": {"Verb": op, "DirEnt": ent}}]})
                h, v, _ = one.call(one.open(), m, enc({"Datacenter": DC, **body}), 1)
                r = f"Error {json.dumps(h['Error'])}, " + (json.dumps(v) if kind == "kvs" or not isinstance(v, dict) else f"Errors {json.dumps(v['Errors'])}")
            text = r if isinstance(r, str) else f"{r.code()} {r.body.decode()}"
            for name, i in ids.items():
                text = text.replace(i, name)
            text = re.sub(r'((?:Create|Modify)Index":)\d+', r"\1N", text)  # not LockIndex, as short() does
            print(f"    {step}: {text}\n        {show(before)}")

    held, released = ("held 1", "held 2"), ("released 1", "released 2")
    print("== 1. a held key")
    for start in held:
        for steps in (["PUT cas=MOD", "PUT acquire=S1", "PUT release=S1", "PUT acquire=S2"], ["PUT cas=1", "PUT cas=0"], ["PUT acquire=S1&flags=5", "SAME acquire=S1"], ["PUT ", "PUT acquire=S1", "PUT acquire=S1", "PUT release=S1", "PUT acquire=S2"], ["PUT ", "PUT release=S1", "PUT acquire=S2"], ["SAME ", "SAME "], ["PUT acquire=S2", "PUT release=S2"],
                      ["PUT release=S1", "PUT acquire=S2"], ["DELETE", "PUT ", "PUT acquire=S2"], ["DELETE", "PUT acquire=S2"]):
            scenario(start, steps)
    print("== 2. a key released before")
    for start in released:
        for steps in (["PUT ", "PUT acquire=S2"], ["PUT cas=MOD", "PUT acquire=S2"], ["PUT cas=1", "PUT acquire=S2"], ["SAME ", "SAME "], ["PUT acquire=S1"], ["PUT acquire=S2"], ["PUT release=S1", "PUT acquire=S1"]):
            scenario(start, steps)
    print("== 3. in PUT /v1/txn")
    op = lambda verb, more="": f'{{"KV":{{"Verb":"{verb}","Key":"KEY","Value":"dw=="{more}}}}}'  # noqa: E731
    s1, s2 = ',"Session":"S1"', ',"Session":"S2"'
    for start in held + released:
        for verb, more in (("set", ""), ("set", ',"Flags":5'), ("set", s1), ("set", s2), ("cas", ',"Index":MOD'), ("cas", ',"Index":MOD' + s1), ("cas", ',"Index":MOD' + s2), ("cas", ',"Index":1'), ("lock", s1 + ',"Flags":5'), ("lock", s2), ("lock", s1 + ',"Index":1'), ("unlock", s1 + ',"Flags":5'), ("unlock", s2), ("set", ',"LockIndex":7'), ("lock", s1 + ',"LockIndex":7')):
            scenario(start, [f"txn [{op(verb, more)}]", "PUT acquire=S1"])
        scenario(start, [f"txn [{op('lock', s1)},{op('set')},{op('lock', s1)},{op('unlock', s1)},{op('lock', s2)}]"])
    print("== 3. on 0x04, with fields that HTTP does not take")
    for start in ("held 2", "released 2"):
        for kind in ("kvs", "rtxn"):
            for o, ent in (("set", '{"LockIndex":7}'), ("set", '{"Session":"S1"}'), ("set", '{"Session":"S2","LockIndex":7,"CreateIndex":7}'), ("cas", '{"ModifyIndex":MOD,"LockIndex":7,"Session":"S2"}'), ("lock", '{"Session":"S1","LockIndex":7}'), ("unlock", '{"Session":"S1","LockIndex":7}')):
                scenario(start, [f"{kind} {o} {ent}", "PUT acquire=S1"])
    for step in (f"txn [{op('set', s1)}]", f"txn [{op('cas', ',\"Index\":0' + s1)}]", 'kvs set {"Session":"S1","LockIndex":7,"CreateIndex":7}', 'rtxn set {"Session":"S1","LockIndex":7,"CreateIndex":7}', 'kvs lock {"Session":"S1","LockIndex":7}'):
        scenario("no key", [step, "PUT acquire=S2", "destroy S1"])
    print("== 4. the session is destroyed")
    for behavior in ("release", "delete"):
        for start in held + ("released 1",):
            for steps in (["destroy S1", "PUT ", "PUT acquire=S2"], ["destroy S1", "PUT acquire=S2"], ["PUT ", "destroy S1", "PUT acquire=S2"]):
                scenario(start, steps, behavior)

    print("== 5. token=secret beside a fault")
    put("/v1/kv/k", "v")
    for m, path in (("PUT", "/v1/kv/k?cas=1&acquire=x"), ("PUT", "/v1/kv/k?token=secret&release=x&acquire=y"), ("PUT", "/v1/kv/k?cas=1&acquire=x&token=secret"), ("PUT", "/v1/kv/k?cas=1&acquire=x&token=secret&token=second&foo=bar&flags=5&dc=unsu-ref&empty"), ("PUT", "/v1/kv/k?cas=1&acquire=x&token=a%20b%26c%2Fd&foo=%C3%A4+%3Cb%3E"),
                    ("PUT", "/v1/kv/k?cas=1&acquire=x&Token=secret"), ("DELETE", "/v1/kv/k?recurse&cas=1&token=secret"), ("PUT", "/v1/kv/k?flags=abc&token=secret"), ("PUT", "/v1/kv/k?cas=abc&token=secret"), ("PUT", "/v1/kv/k?acquire=x&token=secret"), ("PUT", "/v1/kv/k?acquire=&token=secret"), ("PUT", "/v1/kv/k?ns=x&token=secret"), ("PUT", "/v1/kv/k?index=abc&token=secret"), ("PUT", "/v1/kv/k?dc=nope&token=secret"),
                    ("DELETE", "/v1/kv/?token=secret"), ("GET", "/v1/kv/k?index=abc&token=secret"), ("GET", "/v1/kv/k?wait=abc&token=secret"), ("GET", "/v1/kv/k?max_stale=abc&token=secret"), ("GET", "/v1/kv/k?stale&consistent&token=secret"), ("GET", "/v1/health/service/s?passing=x&token=secret"), ("GET", "/v1/catalog/nodes?filter=x&token=secret"), ("GET", "/v1/catalog/nodes?partition=x&token=secret"), ("GET", "/v1/nope?token=secret"), ("GET", "/v1/kv/k?a=%zz&token=secret")):
        say(f"{m} {path}", raw(m, path, "w" if m == "PUT" else None))


@item
def w19():
    """Checks, NodeChecks and ServiceChecks of a session: what is stored, and which check ends it."""
    from rpc_probe import DC, Session, enc

    one, n, s2 = Session(S1), [0], f"{P}.12"

    def rpc(method, body):
        h, v, _ = one.call(one.open(), method, enc({"Datacenter": DC, **body}), 1)
        return h["Error"], v

    def register(node="base", skip=(), **status):
        """The node with its checks, passing but for status. Before each case: the leader removes a node with a serfHealth that is no member, once a minute."""
        checks = [{"CheckID": c, "Name": c, "Status": status.get(c, "passing"), **({"ServiceID": "svc"} if c == "svc1" else {})} for c in ("serfHealth", "chk1", "chk2", "svc1") if c not in skip]
        put("/v1/catalog/register", {"Node": node, **NODE, "Service": {"Service": "svc"}, "Checks": checks})

    def create(fields, node="base", host=S1, name=""):
        """(ID or None, text): fields is a JSON text without braces; host None is Session.Apply on 0x04."""
        text = '{"Node":"%s","Name":"%s","LockDelay":"0s"%s}' % (node, name, "," * bool(fields) + fields)
        if host is None:
            e, v = rpc("Session.Apply", {"Op": "create", "Session": {**json.loads(text), "LockDelay": 0}})
            return (None, f"Error {json.dumps(e)}") if e else (v, "stored")
        r = raw("PUT", "/v1/session/create", text, host=host)
        return (json.loads(r.body)["ID"], "200") if r.code() == "200" else (None, f"{r.code()} {r.body.decode()!r}")

    def stored(sid):
        s = json.loads(raw("GET", f"/v1/session/info/{sid}").body)[0]
        w = rpc("Session.Get", {"SessionID": sid})[1]["Sessions"][0]
        pick = lambda d: json.dumps({k: d.get(k, "NO KEY") for k in ("Checks", "NodeChecks", "ServiceChecks")})  # noqa: E731
        return f"info {pick(s)}" + ("" if pick(s) == pick(w) else f"; Session.Get {pick(w)}")

    def case(fields):
        """The body on the leader and on the follower."""
        n[0] += 1
        got = []
        for host in (S1, s2):
            register()
            sid, text = create(fields, host=host, name=str(n[0]))
            got.append(f"{text}; {stored(sid)}" if sid else text)
        print(f"  {n[0]}. {{{fields}}}: {got[0]}" + ("" if got[0] == got[1] else f"\n       on the follower: {got[1]}"))

    lists = ('["chk1"]', '["serfHealth"]', '["serfHealth","chk1"]', '["chk1","serfHealth"]', '["chk1","chk2"]', '["svc1"]', "[]", "null", '["none"]', '["CHK1"]', '["chk1","chk1"]', '[""]')
    print("== 0. the whole answer of /v1/session/info for the body {} but for Node, Name and LockDelay")
    register()
    print(" ", short(raw("GET", f"/v1/session/info/{create('')[0]}").body.decode()))
    print("== 1. Checks alone")
    case("")
    for v in lists:
        case(f'"Checks":{v}')
    for v in ('["serfHealth","serfHealth"]', '["SERFHEALTH"]'):
        case(f'"Checks":{v}')
    print("== 2. NodeChecks alone")
    for v in lists:
        case(f'"NodeChecks":{v}')
    print("== 3. both")
    for c, m in (('["chk1"]', '["chk2"]'), ('["chk1"]', '["serfHealth"]'), ('["chk1"]', '["chk1"]'), ('["chk1"]', "[]"), ('["chk1"]', "null"), ("[]", '["chk1"]'), ("null", '["chk1"]'), ('["serfHealth"]', '["chk1"]'), ("[]", "[]"), ("null", "null"), ("[]", "null"), ("null", "[]"), ('["none"]', '["chk1"]'), ('["chk1"]', '["none"]')):
        case(f'"Checks":{c},"NodeChecks":{m}')
        case(f'"NodeChecks":{m},"Checks":{c}')
    print("== 4. ServiceChecks")
    svc = '"ServiceChecks":[{"ID":"svc1"}]'
    for f in (svc, f'{svc},"Checks":["chk1"]', f'{svc},"Checks":[]', f'{svc},"NodeChecks":[]', f'{svc},"NodeChecks":["chk1"]', '"ServiceChecks":[{"ID":"svc1","Namespace":"default"}]', '"ServiceChecks":[{"ID":"svc1","Namespace":""}]', '"ServiceChecks":[{"ID":"svc1","Namespace":"x"}]', '"ServiceChecks":[{"ID":"none"}]', '"ServiceChecks":[{"ID":"chk1"}]', '"ServiceChecks":[{"ID":"svc1"},{"ID":"svc1"}]', '"ServiceChecks":[{}]', '"ServiceChecks":[{"id":"svc1","Nope":1}]', '"ServiceChecks":[]', '"ServiceChecks":null', '"ServiceChecks":[null]', '"ServiceChecks":["svc1"]'):
        case(f)

    print("== 5. which check ends the session: one check of the node is registered as critical; the key that the session held, 1 s later")

    def created(node):
        """CreateIndex of the node: another one says that the leader removed the node meanwhile, and its sessions with it."""
        return next((x["CreateIndex"] for x in json.loads(raw("GET", "/v1/catalog/nodes").body) if x["Node"] == node), None)

    def ends(fields, host=S1):
        out, todo = [], ["serfHealth", "chk1", "chk2", "svc1"]
        while todo:
            c = todo.pop(0)
            n[0] += 1
            node, key = f"m{n[0]}", f"lock{n[0]}"
            register(node)
            before = created(node)
            sid, text = create(fields, node, host)
            if not sid:
                out = [text]
                break
            if raw("PUT", f"/v1/kv/{key}?acquire={sid}", "v").body != b"true":
                out.append("!!! no lock")
            register(node, **{c: "critical"})
            time.sleep(1)
            gone = json.loads(raw("GET", f"/v1/session/info/{sid}").body) == []
            free = "Session" not in json.loads(raw("GET", f"/v1/kv/{key}").body)[0]
            if created(node) != before:
                todo.insert(0, c)
                continue
            out.append(f"{c}: {'gone' if gone else 'alive'}, lock {'released' if free else 'held'}")
        print(f"  {'0x04 ' if host is None else ''}{{{fields}}}: " + "; ".join(out))

    main = ("", '"Checks":["chk1"]', '"Checks":["serfHealth"]', '"Checks":["chk1","chk2"]', '"Checks":["CHK1"]', '"Checks":["svc1"]', '"Checks":[]', '"NodeChecks":["chk1"]', '"NodeChecks":["svc1"]', '"NodeChecks":[]', '"Checks":["chk1"],"NodeChecks":["chk2"]', '"Checks":["chk1"],"NodeChecks":["serfHealth"]', '"Checks":["chk1"],"NodeChecks":[]', '"Checks":[],"NodeChecks":["chk1"]', svc, f'{svc},"NodeChecks":[]')
    for f in main:
        ends(f)
    for f in ("", '"Checks":["chk1"]', '"Checks":["chk1"],"NodeChecks":["chk2"]', '"NodeChecks":["chk1"]', svc):
        ends(f, None)
    print("== 6. Session.Apply on 0x04")
    for f in main + ('"Checks":null,"NodeChecks":null', '"Checks":["chk1"],"NodeChecks":null', '"Checks":["none"]', '"NodeChecks":["none"]', '"ServiceChecks":[{"ID":"none"}]', '"ServiceChecks":[{"ID":"svc1","Namespace":"x"}]', '"Checks":[""]', '"Checks":["chk1","chk1"]', '"Checks":["chk1"],"NodeChecks":["chk1"]'):
        register()
        sid, text = create(f, host=None)
        print(f"  {{{f}}}: {text}" + (f"; {stored(sid)}" if sid else ""))
    print("== 7. the create when the node has no serfHealth, and when a check is critical")
    for label, kw in (("no serfHealth", {"skip": ("serfHealth",)}), ("serfHealth critical", {"serfHealth": "critical"}), ("chk1 critical", {"chk1": "critical"}), ("svc1 critical", {"svc1": "critical"})):
        for f in ("", '"Checks":["chk1"]', '"Checks":["chk1"],"NodeChecks":["chk2"]', '"Checks":["chk2"],"NodeChecks":["chk1"]', '"NodeChecks":[]', svc, f'{svc},"NodeChecks":[]'):
            for how, host in (("HTTP", S1), ("0x04", None)):
                n[0] += 1
                register(f"m{n[0]}", **kw)
                print(f"  {label}, {how} {{{f}}}: {create(f, f'm{n[0]}', host)[1]}")


@item
def w20():
    """Namespaces on reads, the ID of a node, two spellings of a duration in a transaction, a delete with cas of nothing, the order of the checks of a transaction that reads, Session.* on a follower."""
    from rpc_probe import DC, Session, enc

    one = Session(S1)

    def rpc(method, body):
        h, v, _ = one.call(one.open(), method, enc({"Datacenter": DC, **body}), 1)
        return h["Error"], v

    print("== 1. ns and partition on GET")
    qid = json.loads(raw("POST", "/v1/query", {"Name": "q", "Service": {"Service": "consul"}}).body)["ID"]
    for path in ("/v1/query", "/v1/query/QID", "/v1/query/QID/execute", "/v1/query/QID/explain", "/v1/query/q/execute", "/v1/operator/autopilot/configuration", "/v1/operator/autopilot/health", "/v1/operator/autopilot/state", "/v1/operator/raft/configuration"):
        for qs in ("", "ns=x", "ns=default", "ns=", "partition=x", "partition=default", "ns=x&partition=x", "index=abc"):
            r = raw("GET", f"{path.replace('QID', qid)}?{qs}")
            print(f"  {path}?{qs}: {r.code()}", "the usual answer" if r.code() == "200" else repr(r.body.decode()))

    print("== 2. the ID of a node")
    up = "ABCDEF01-2345-4678-9ABC-DEF012345678"
    ids = ["x", "", up[:35].lower(), "g" * 36, "abcdef01-2345-4678-9abc-def01234567g", "abcdef0123454678-9abc-def012345678--", up.lower() + "0", up.lower().replace("-", ""), "{" + up.lower() + "}", up, "aBCDEF01-2345-4678-9abc-def012345679"]
    for how in ("HTTP", "0x04", "HTTP txn"):
        for k, i in enumerate(ids):
            name = f"{how.replace(' ', '')}-{k}"
            if len(i) == 36 and i.lower() != i:
                i = i[:-3] + f"{how[1]}{k}".replace("T", "0").replace("x", "1").rjust(3, "2")  # its own ID for each node
                i = i if how != "HTTP txn" else i[:-4] + "F" + i[-3:]
            body = {"Node": name, "Address": "192.0.2.1", "ID": i}
            if how == "0x04":
                got = "Error " + json.dumps(rpc("Catalog.Register", body)[0])
            else:
                r = raw("PUT", *(("/v1/txn", [{"Node": {"Verb": "set", "Node": body}}]) if "txn" in how else ("/v1/catalog/register", body)))
                got = f"{r.code()} " + ("" if r.code() == "200" else repr(r.body.decode()))
            v = json.loads(raw("GET", f"/v1/catalog/node/{name}").body)
            w = rpc("Catalog.NodeServices", {"Node": name})[1]["NodeServices"]
            print(f"  {how} ID {i!r}: {got}; " + (f"HTTP shows {v['Node']['ID']!r}, 0x04 {w['Node']['ID']!r}" if v else "not stored"))
    print("-- the same ID in small and in capital letters")
    for name, i in (("same", up), ("same", up.lower()), ("same", "BBCDEF01-2345-4678-9ABC-DEF012345678"), ("other", up.lower()), ("other2", up)):
        r = raw("PUT", "/v1/catalog/register", {"Node": name, "Address": "192.0.2.1", "ID": i})
        print(f"  {name} with {i}: {r.code()} {r.body.decode()!r}; the nodes with it:", [(x["Node"], x["ID"]) for x in json.loads(raw("GET", "/v1/catalog/nodes").body) if x["ID"].lower()[1:] == up.lower()[1:]])

    print("== 3. two spellings of a duration in the Definition of a check, in a transaction")
    put("/v1/catalog/register", {"Node": "n", **NODE})
    n = 0
    for plain in ("Interval", "Timeout", "DeregisterCriticalServiceAfter"):
        other = plain + "Duration"
        for o in [f'"{plain}":"10s"', f'"{other}":"20s"', f'"{other}":20000000000', f'"{plain}":10000000000'] + [x for a, b in (('"10s"', '"20s"'), ('"10s"', "20000000000"), ('""', '"20s"'), ('"0s"', '"20s"'), ("0", '"20s"'), ("null", '"20s"'), ('"10s"', '"0s"'), ('"10s"', "0"), ('"10s"', '""'), ('"10s"', "null"), ('"x"', '"20s"'), ('"10s"', '"x"')) for x in (f'"{plain}":{a},"{other}":{b}', f'"{other}":{b},"{plain}":{a}')]:
            n += 1
            r = raw("PUT", "/v1/txn", '[{"Check":{"Verb":"set","Check":{"Node":"n","CheckID":"c%d","Name":"c","Definition":{%s}}}}]' % (n, o))
            if r.code() != "200":
                print(f"  {{{o}}}: {r.code()} {r.body.decode()!r}")
                continue
            c = next(x for x in json.loads(raw("GET", "/v1/health/node/n").body) if x["CheckID"] == f"c{n}")
            w = next(x for x in rpc("Health.NodeChecks", {"Node": "n"})[1]["HealthChecks"] if x["CheckID"] == f"c{n}")
            print(f"  {{{o}}}: 200, the answer {json.dumps(json.loads(r.body)['Results'][0]['Check']['Definition'])}; /v1/health/node {json.dumps(c['Definition'])}; 0x04 {plain} {w['Definition'][plain]}")

    print("== 4. a delete with cas of a key that is missing")

    def indexes():
        return {p: int(raw("GET", p).get("X-Consul-Index")) for p in ("/v1/kv/none", "/v1/kv/keep", "/v1/kv/?recurse", "/v1/kv/?keys")}

    def log():
        return int(json.loads(raw("GET", "/v1/agent/self").body)["Stats"]["raft"]["last_log_index"])

    put("/v1/kv/keep", "v")
    put("/v1/kv/gone", "v")
    raw("DELETE", "/v1/kv/gone")
    for m, path, body in (("GET", "/v1/kv/keep?raw", None), ("DELETE", "/v1/kv/none?cas=5", None), ("DELETE", "/v1/kv/none?cas=0", None), ("DELETE", "/v1/kv/none", None), ("DELETE", "/v1/kv/none?recurse", None), ("DELETE", "/v1/kv/gone?cas=5", None), ("DELETE", "/v1/kv/gone?cas=0", None), ("DELETE", "/v1/kv/keep?cas=5", None), ("DELETE", "/v1/kv/keep?cas=0", None),
                          ("PUT", "/v1/txn", '[{"KV":{"Verb":"delete-cas","Key":"none","Index":5}}]'), ("PUT", "/v1/txn", '[{"KV":{"Verb":"delete-cas","Key":"none","Index":0}}]'), ("PUT", "/v1/txn", '[{"KV":{"Verb":"delete-cas","Key":"none"}}]'), ("PUT", "/v1/txn", '[{"KV":{"Verb":"delete-cas","Key":"gone","Index":5}}]'), ("PUT", "/v1/txn", '[{"KV":{"Verb":"delete","Key":"none"}}]'),
                          ("PUT", "/v1/txn", '[{"KV":{"Verb":"delete-cas","Key":"keep","Index":5}}]'), ("DELETE", "/v1/kv/keep", None)):
        a, la = indexes(), log()
        r = raw(m, path, body)
        lb, b = log(), indexes()
        print(f"  {m} {path} {body or ''}: {r.code()} {r.body.decode()!r}; X-Consul-Index moved: {[p for p in a if a[p] != b[p]] or 'nowhere'}; Raft log grew: {'yes' if lb > la else 'no'}")
    print("  X-Consul-Index is the same on none, keep, ?recurse and ?keys:", len(set(indexes().values())) == 1)

    print("== 5. PUT /v1/txn with a bad parameter and another fault")
    get, write = '{"KV":{"Verb":"get","Key":"KEY"}}', '{"KV":{"Verb":"set","Key":"KEY","Value":"dg=="}}'
    for label, body in (("a get", f"[{get}]"), ("a get of /a", f"[{get.replace('KEY', '/a')}]"), ("129 gets", "[" + ",".join([get] * 129) + "]"), ("malformed", "[{"), ("malformed after a get", f"[{get},"), ("an unknown key", '[{"KV":{"Verb":"get","Key":"k","Nope":1}}]'), ("a body of 600000 bytes", f"[{get}]" + " " * 600000), ("no operation", "[]"), ("an unknown verb", f"[{get.replace('get', 'nope')}]"),
                        ("a set", f"[{write}]"), ("a set of /a", f"[{write.replace('KEY', '/a')}]"), ("129 sets", "[" + ",".join([write] * 129) + "]")):
        for qs in ("", "index=abc", "wait=abc", "stale&consistent", "index=abc&dc=nope", "dc=nope"):
            say(f"{label}, ?{qs}", raw("PUT", f"/v1/txn?{qs}", body), limit=130)

    print("== 6. sessions on a follower")
    s2 = f"{P}.12"
    sid = json.loads(put("/v1/session/create", {"NodeChecks": [], "TTL": "600s"}).body)["ID"]
    time.sleep(2)  # s2 has it too: the stale read
    for m, path in (("GET", f"/v1/session/info/{sid}"), ("PUT", f"/v1/session/renew/{sid}"), ("GET", f"/v1/session/info/{sid}?consistent"), ("GET", f"/v1/session/info/{sid}?stale"), ("GET", f"/v1/session/info/{sid}?index=1&wait=1s"), ("PUT", "/v1/session/renew/00000000-0000-4000-8000-0000000000ff"), ("GET", "/v1/session/info/00000000-0000-4000-8000-0000000000ff"), ("GET", "/v1/session/info/x"), ("PUT", "/v1/session/renew/x"), ("GET", "/v1/session/list"), ("GET", "/v1/session/node/server-1")):
        r = raw(m, path, host=s2)
        print(f"  {m} {path.replace(sid, 'SID')}: {r.code()} {short(r.body.decode().replace(sid, 'SID'), 250)!r}")
    print(f"  SID is {sid}")


@item
def w20_members(count, status):
    """Waits until s1 shows this many members with this status (alive, failed)."""
    want = {"alive": 1, "failed": 4}[status]
    for _ in range(90):
        if sum(m["Status"] == want for m in json.loads(raw("GET", "/v1/agent/members").body)) == int(count):
            time.sleep(3)
            return
        time.sleep(1)
    print("!!! the members did not get there")


@item
def w20_leave():
    """The push/pull state of a client agent while it leaves; client-2 left before, client-3 failed. The probe asks with an empty push/pull (Join false) on port 8301."""
    from gossiplib import boolean, dec, mmap, uncompress_msg

    def state(host):
        with socket.create_connection((host, 8301), 2) as s:
            s.settimeout(2)
            s.sendall(b"\x06" + mmap([("Join", boolean(False)), ("Nodes", b"\x00"), ("UserStateLen", b"\x00")]))
            data = b""
            while d := s.recv(65536):
                data += d
        p = uncompress_msg(data) if data[0] == 9 else data
        h, i = dec(p, 1)
        nodes = {}
        for _ in range(h["Nodes"]):
            x, i = dec(p, i)
            nodes[x["Name"].decode()] = ("alive", "suspect", "dead", "left")[x["State"]]
        u, _ = dec(p, i + 1)
        return {"nodes": dict(sorted(nodes.items())), "StatusLTimes": sorted(u["StatusLTimes"]), "LeftMembers": [x.decode() for x in u["LeftMembers"] or []]}, u["StatusLTimes"], u["LTime"]

    def members(host):
        return {m["Name"]: {1: "alive", 2: "leaving", 3: "left", 4: "failed"}[m["Status"]] for m in json.loads(raw("GET", "/v1/agent/members", host=host, timeout=2).body)}

    def watch(label, host, until):
        """Asks host every 50 ms and prints each new answer, with the seconds since the start and the status that host's own /v1/agent/members gives it."""
        t0, last = time.monotonic(), None
        while time.monotonic() - t0 < until:
            try:
                st, times, ltime = state(host)
                now = f"{json.dumps(st)}; times {json.dumps(dict(sorted(times.items())))}, LTime {ltime}"
            except (OSError, IndexError) as e:
                now = f"no answer: {type(e).__name__}"
            try:
                now = f"itself {members(host)[label]}; {now}"
            except (OSError, ValueError, AttributeError):
                now = f"no HTTP; {now}"
            if now != last:
                print(f"  {label} +{time.monotonic() - t0:.1f} s: {now}", flush=True)
                last = now
            time.sleep(0.05)

    c1, c2 = f"{P}.31", f"{P}.32"
    print("== 7. push/pull states; before anybody leaves, client-3 failed")
    print("  members of client-1:", json.dumps(members(c1)))
    print("  client-1:", json.dumps(state(c1)[0]))
    for who, host in (("client-2", c2), ("client-1", c1)):
        print(f"-- {who} leaves")
        th = threading.Thread(target=raw, args=("PUT", "/v1/agent/leave"), kwargs={"host": host})
        th.start()
        watch(who, host, 15)
        th.join()
        for name, h in (("client-1", c1), ("s1", S1))[who == "client-1":]:
            print(f"  then members of {name}:", json.dumps(members(h)))
            print(f"  then {name}:", json.dumps(state(h)[0]))


PARAMS = [("", ()), ("ns=x", ()), ("ns=default", ()), ("ns=", ()), ("partition=x", ()), ("partition=default", ()), ("partition=", ()), ("ns=x&partition=x", ()), ("index=abc", ()), ("wait=abc", ()), ("stale&consistent", ()), ("max_stale=abc", ()), ("stale", ()), ("consistent", ()), ("dc=nope", ()), ("index=abc&dc=nope", ()), ("ns=x&dc=nope", ()), ("", ("Cache-Control: max-age=abc",))]
SERVER = "00000000-0000-4000-8000-00000000000"  # + the number


def leader():
    """The number of the server that s1 to s3 name as the leader; None while they do not agree on one."""
    seen = set()
    for n in (1, 2, 3):
        try:
            seen.add(raw("GET", "/v1/status/leader", host=f"{P}.1{n}", timeout=3).body)
        except OSError:
            pass
    one = seen.pop() if len(seen) == 1 else b""
    m = re.fullmatch(rb'"[0-9.]+\.1(\d):8300"', one)
    return int(m[1]) if m else None


def lead(n):
    """Moves the leadership to server n and waits until all know it."""
    for _ in range(60):
        have = leader()
        if have == n:
            time.sleep(1)
            return
        if have:
            raw("POST", f"/v1/operator/raft/transfer-leader?id={SERVER}{n}", host=f"{P}.1{have}")
        time.sleep(1)
    print(f"!!! server {n} does not lead")


def archive():
    """A new archive of the leader s1."""
    r = raw("GET", "/v1/snapshot")
    if r.code() != "200":
        print(f"!!! no archive: {r.code()} {r.body!r}")
    return r.body


@item
def w23():
    """Parameters of the snapshot, operator, agent and internal routes; autopilot; members; the types in agent/host."""
    lead(1)
    follow = f"{P}.12"

    def ask(method, path, body=None, host=S1):
        print(f"== {method} {path}{' on a follower' if host != S1 else ''}, with")
        for qs, hs in PARAMS:
            r = raw(method, path + ("&" if "?" in path else "?") * bool(qs) + qs, body, headers=hs, host=host)
            t = r.body.decode("utf-8", "replace")
            usual = "the usual answer" if r.code() == "200" else repr(t)
            print(f"  {qs or (hs[0] if hs else 'nothing')}: {r.code()} {usual}")

    print("==== 1. parameters")
    ask("GET", "/v1/snapshot")
    ask("GET", "/v1/snapshot", host=follow)
    ask("DELETE", "/v1/operator/raft/peer?id=nope")
    ask("DELETE", "/v1/operator/raft/peer")
    ask("POST", "/v1/operator/raft/transfer-leader?id=nope")
    for p in ("self", "members", "host"):
        ask("GET", f"/v1/agent/{p}")
    ask("PUT", "/v1/internal/service-virtual-ip", {"Service": "s"})

    print("==== 5. headers of GET /v1/snapshot")
    for who, host in (("leader", S1), ("follower", follow)):
        for qs in ("", "?stale", "?dc=nope", "?stale&consistent", "?ns=x"):
            r = raw("GET", f"/v1/snapshot{qs}", host=host)
            if r.code() == "200":
                r.body = b"(an archive)" if r.body[:2] == b"\x1f\x8b" else r.body
            show(f"GET /v1/snapshot{qs}, {who}", r)

    print("==== 6. PUT /v1/operator/autopilot/configuration")
    conf = "/v1/operator/autopilot/configuration"
    cfg = lambda: raw("GET", conf).body.decode()  # noqa: E731
    mask = lambda t: re.sub(r'((?:Create|Modify)Index":)[1-9]\d*', r"\1N", t)  # noqa: E731
    big_ok, big_bad = b'{"MaxTrailingLogs":300}' + b" " * 524289, b"x" * 524289
    for label, body in (("{}", b"{}"), ("bad JSON x", b"x"), ("good JSON over the limit", big_ok), ("bad JSON over the limit", big_bad), ("a bad duration", b'{"LastContactThreshold":"xx"}'), ("an unknown key", b'{"Nope":1}')):
        for qs in ("", "?cas=abc", "?cas=0", "?dc=nope", "?cas=abc&dc=nope", "?cas="):
            put(conf, {"MaxTrailingLogs": 777})
            r = raw("PUT", conf + qs, body)
            print(f"  {label}, {qs or 'no parameter'}: {r.code()} {mask(r.body.decode())!r}; {'unchanged' if ':777,' in cfg() else 'written'}")
    print("-- the answer of the GET sent back, and other bodies; before each: MaxTrailingLogs 777, CleanupDeadServers false")
    for label, change in (("as it is", lambda c: c), ("with MaxTrailingLogs 778", lambda c: {**c, "MaxTrailingLogs": 778}), ("with ModifyIndex 1", lambda c: {**c, "MaxTrailingLogs": 778, "ModifyIndex": 1}), ("with ModifyIndex and CreateIndex 99999", lambda c: {**c, "MaxTrailingLogs": 778, "CreateIndex": 99999, "ModifyIndex": 99999}), ("with CreateIndex \"x\"", lambda c: {**c, "CreateIndex": "x"})):
        for cas in (False, True):
            put(conf, {"MaxTrailingLogs": 777, "CleanupDeadServers": False})
            old = json.loads(cfg())
            r = raw("PUT", conf + (f"?cas={old['ModifyIndex']}" if cas else ""), change(old))
            new = json.loads(cfg())
            print(f"  {label}{', cas of the GET' if cas else ''}: {r.code()} {r.body.decode()!r}; MaxTrailingLogs {new['MaxTrailingLogs']}, CreateIndex {'kept' if new['CreateIndex'] == old['CreateIndex'] else 'changed'}, ModifyIndex {'kept' if new['ModifyIndex'] == old['ModifyIndex'] else 'moved up' if old['ModifyIndex'] < new['ModifyIndex'] < 90000 else 'the one sent'}")
    for body in ("null", "{}", "", " ", "[]", '""', "1", "true", "null null", "{} x", '{"CleanupDeadServers":null,"MaxTrailingLogs":null,"LastContactThreshold":null}'):
        put(conf, {"MaxTrailingLogs": 777, "CleanupDeadServers": False})
        r = raw("PUT", conf, body)
        print(f"  body {body!r}: {r.code()} {r.body.decode()!r}; then {mask(cfg())}")
    put(conf, {})

    print("==== 7. empty id and address")
    for qs in ("", "?id=", "?id", "?address=", "?id=&address=", "?id=nope&address=", "?id=&address=192.0.2.1:8300", "?id=nope&address=192.0.2.1:8300", "?id=nope&id=", "?id=%20"):
        say(f"DELETE /v1/operator/raft/peer{qs}", raw("DELETE", f"/v1/operator/raft/peer{qs}"))
    for qs in ("?id=", "?id", "?id=%20", "?address=192.0.2.1:8300"):
        lead(1)
        r = raw("POST", f"/v1/operator/raft/transfer-leader{qs}")
        time.sleep(3)
        say(f"POST /v1/operator/raft/transfer-leader{qs}", r, f"s1 leads: {leader() == 1}")
    lead(1)

    print("==== 8. /v1/agent/members")
    from urllib.parse import quote

    n1, w1n = quote('Name == "server-1"'), quote('Name == "server-1.unsu-ref"')
    for qs in ("", "segment=x", "segment=", "segment=_all", "segment=x&wan", "wan", "wan=", "wan=0", "wan=false", "wan=1", "wan=true", "wan=x", "WAN=1", f"filter={n1}", f"filter={n1}&segment=x", f"wan=1&filter={n1}", f"wan=1&filter={w1n}", "wan=1&filter=Port==8302", "wan=1&filter=Nope==1", "wan=1&segment=x", "filter=Nope==1", "filter=Name==", "filter="):
        r = raw("GET", f"/v1/agent/members?{qs}")
        t = r.body.decode()
        if t.startswith("[{"):
            t = "members " + ", ".join(sorted(f"{m['Name']}:{m['Port']}" for m in json.loads(t)))
        print(f"  ?{qs}: {r.code()} {t}")

    print("==== 9. /v1/agent/host: names and types")
    text = raw("GET", "/v1/agent/host").body.decode()

    def types(v):
        if isinstance(v, dict):
            return {k: types(x) for k, x in v.items()}
        if isinstance(v, list):
            kinds = []
            for x in v:
                if types(x) not in kinds:
                    kinds.append(types(x))
            return ["list of", *kinds]
        return {str: "string", int: "integer", float: "number with a point", bool: "bool", type(None): "null"}[type(v)]

    for k, v in json.loads(text).items():
        print(f"  {k}: {json.dumps(types(v))}")
    ct = json.loads(text)["CollectionTime"]
    print(f"  CollectionTime is the time in nanoseconds since 1970: {isinstance(ct, int) and abs(ct / 1e9 - time.time()) < 60}")


@item
def w23_health(alive, seconds="25", cleanup=""):
    """What autopilot answers from now on, as often as it changes: Healthy, both tolerances, voters; ALIVE for the title."""
    if cleanup:
        put("/v1/operator/autopilot/configuration", {"CleanupDeadServers": cleanup == "true"})
    print(f"-- {alive}")
    last, t0 = None, time.monotonic()
    while time.monotonic() - t0 < float(seconds):
        s, h = json.loads(raw("GET", "/v1/operator/autopilot/state").body), raw("GET", "/v1/operator/autopilot/health")
        b = json.loads(h.body)
        now = f"state: Healthy {s['Healthy']}, FailureTolerance {s['FailureTolerance']}, OptimisticFailureTolerance {s['OptimisticFailureTolerance']}, {len(s['Voters'])} voters, NodeStatus {sorted(x['Name'] + ' ' + x['NodeStatus'] for x in s['Servers'].values())}; health: {h.code()}, Healthy {b['Healthy']}, FailureTolerance {b['FailureTolerance']}"
        if now != last:
            print(f"  {now}")
            last = now
        time.sleep(0.3)


@item
def w23_lead(n):
    lead(int(n))


@item
def w23_noleader(who):
    """Both methods on s1, whose two peers are dead."""
    print(f"-- s1, before that {who}")
    for _ in range(60):
        if raw("GET", "/v1/status/leader").body == b'""':
            break
        time.sleep(0.5)
    else:
        print("!!! s1 still names a leader")
    stale = raw("GET", "/v1/snapshot?stale")
    good = stale.body
    for m, p, b in (("GET", "/v1/snapshot", None), ("GET", "/v1/snapshot?consistent", None), ("GET", "/v1/snapshot?stale", None), ("GET", "/v1/snapshot?dc=nope", None), ("PUT", "/v1/snapshot", good), ("PUT", "/v1/snapshot?stale", good), ("PUT", "/v1/snapshot", b""), ("PUT", "/v1/snapshot", b"x" * 100), ("GET", "/v1/kv/a", None), ("POST", "/v1/operator/raft/transfer-leader", None), ("DELETE", "/v1/operator/raft/peer?id=nope", None), ("GET", "/v1/operator/autopilot/configuration", None), ("GET", "/v1/operator/autopilot/health", None), ("GET", "/v1/operator/autopilot/state", None), ("GET", "/v1/operator/raft/configuration", None), ("PUT", "/v1/operator/autopilot/configuration", b"{}")):
        t = time.monotonic()
        r = raw(m, p, b)
        t = time.monotonic() - t
        if r.body[:2] == b"\x1f\x8b":
            r.body = b"(an archive)"
        show(f"{m} {p}{' with an archive' if b is good else f' with {len(b)} bytes' if b is not None else ''}: after {'less than 1 s' if t < 1 else f'{t:.0f} s'}", r)


@item
def w23_restore():
    """PUT /v1/snapshot: parameters, broken archives, bodies that end early. s1 leads, s2 follows."""
    import gzip
    import hashlib
    import io
    import tarfile

    from rpc_probe import dec, enc

    lead(1)
    follow = f"{P}.12"
    put("/v1/catalog/register", {"Node": "early", **NODE})
    good = archive()
    n = [0]

    def fresh():
        """A node that is not in the archive."""
        n[0] += 1
        for _ in range(20):
            r = raw("PUT", "/v1/catalog/register", {"Node": f"late{n[0]}", **NODE})
            if r.code() == "200":
                return
            time.sleep(0.5)
        print(f"!!! no node: {r.code()} {r.body!r}")

    def restored():
        time.sleep(0.3)
        names = [x["Node"] for x in json.loads(raw("GET", "/v1/catalog/nodes").body)]
        return "not restored" if f"late{n[0]}" in names else "RESTORED" if "early" in names else f"!!! nodes {names}"

    print("==== 1, 2. parameters, with a good archive")
    for who, host in (("leader", S1), ("follower", follow)):
        for qs, hs in PARAMS + [("stale=false", ()), ("max_stale=1s", ()), ("cached", ())]:
            fresh()
            r = raw("PUT", "/v1/snapshot" + "?" * bool(qs) + qs, good, headers=hs, host=host)
            print(f"  {who}, {qs or (hs[0] if hs else 'nothing')}: {r.code()} {r.body.decode()!r}; {restored()}")

    print("==== 3. archives that are none")
    members = [(m.name, tarfile.open(fileobj=io.BytesIO(good)).extractfile(m).read()) for m in tarfile.open(fileobj=io.BytesIO(good))]

    def pack(ms, tail=b""):
        out = io.BytesIO()
        with tarfile.open(fileobj=out, mode="w", format=tarfile.USTAR_FORMAT) as t:
            for name, data in ms:
                i = tarfile.TarInfo(name)
                i.size, i.mode = len(data), 0o600
                t.addfile(i, io.BytesIO(data))
        end = sum(512 + (len(d) + 511) // 512 * 512 for _, d in ms) + 1024
        return gzip.compress(out.getvalue()[:end] + tail)  # without the padding of tarfile, which is refused

    d = dict(members)
    sums = d["SHA256SUMS"]
    bad = lambda name: re.sub(rb"(?m)^(.)(.*  " + name + rb")$", lambda m: (b"1" if m[1] == b"0" else b"0") + m[2], sums)  # noqa: E731
    flip = lambda b, i: b[:i] + bytes([b[i] ^ 0xFF]) + b[i + 1 :]  # noqa: E731
    half = len(good) // 2
    cases = [("repacked, unchanged (control)", pack(members)), ("wrong sum of state.bin", pack([(k, bad(rb"state\.bin") if k == "SHA256SUMS" else v) for k, v in members])), ("wrong sum of meta.json", pack([(k, bad(rb"meta\.json") if k == "SHA256SUMS" else v) for k, v in members])),
             ("both sums wrong", pack([(k, bad(rb"(?:state\.bin|meta\.json)") if k == "SHA256SUMS" else v) for k, v in members])), ("a byte of state.bin changed", pack([(k, flip(v, len(v) // 2) if k == "state.bin" else v) for k, v in members])),
             ("without SHA256SUMS", pack([m for m in members if m[0] != "SHA256SUMS"])), ("without state.bin", pack([m for m in members if m[0] != "state.bin"])), ("without meta.json", pack([m for m in members if m[0] != "meta.json"])), ("SHA256SUMS without the line of state.bin", pack([(k, sums.splitlines(True)[0] if k == "SHA256SUMS" else v) for k, v in members])), ("one more file", pack([*members, ("x", b"x")])),
             ("gzip cut in the middle", good[:half]), ("gzip cut after 10 bytes", good[:10]), ("gzip cut after 100 bytes", good[:100]), ("gzip without its last byte", good[:-1]), ("gzip without its last 8 bytes", good[:-8]), ("gzip with a wrong CRC", flip(good, len(good) - 8)), ("a byte in the middle of the gzip changed", flip(good, half)),
             ("the archive and one byte x", good + b"x"), ("the archive and 100 bytes x", good + b"x" * 100), ("the archive twice", good + good), ("gzip of nothing", gzip.compress(b"")), ("gzip of 100 bytes x", gzip.compress(b"x" * 100)), ("gzip of 1024 bytes x", gzip.compress(b"x" * 1024)), ("0 bytes", b""), ("1f 8b", b"\x1f\x8b")]
    cases += [(f"{k} bytes {name}", c * k) for k in (1, 9, 10, 11, 100, 1000) for name, c in (("x", b"x"), ("00", b"\0"))]

    def port(body):
        with socket.create_connection((S1, 8300), 10) as s:
            s.sendall(b"\x05" + enc({"AllowStale": False, "Datacenter": "unsu-ref", "Op": 1, "Token": ""}) + body)
            s.shutdown(socket.SHUT_WR)
            got = b""
            while x := s.recv(65536):
                got += x
        return dec(got)[0]["Error"]

    for label, body in cases:
        for who, host in (("leader", S1), ("follower", follow)):
            fresh()
            r = raw("PUT", "/v1/snapshot", body, host=host)
            print(f"  {label}, {who}: {r.code()} {r.body.decode()!r}; {restored()}")
        fresh()
        print(f"  {label}, 0x05 on the leader: Error {port(body)!r}; {restored()}")
    for who, host in (("leader", S1), ("follower", follow)):
        show(f"all of a failed PUT, {who}", raw("PUT", "/v1/snapshot", b"", host=host))
        show(f"all of a good PUT, {who}", raw("PUT", "/v1/snapshot", good, host=host))

    print("==== 4. bodies that end early")
    CH = "Transfer-Encoding: chunked"
    size = len(good)
    chunk = b"%x\r\n%s\r\n" % (size, good)
    for who, host in (("leader", S1), ("follower", follow)):
        for label, head, data in (("Content-Length 10 more than the whole archive", f"Content-Length: {size + 10}", good), ("Content-Length 1 more than the whole archive", f"Content-Length: {size + 1}", good), ("Content-Length of the archive, half of it", f"Content-Length: {size}", good[:half]), ("Content-Length of the archive, without its last byte", f"Content-Length: {size}", good[:-1]), ("Content-Length of the archive, no byte", f"Content-Length: {size}", b""),
                                  ("the whole archive in a chunk, no last chunk", CH, chunk), ("the whole archive in a chunk, then a chunk of 10 with 5 bytes", CH, chunk + b"a\r\nxxxxx"), ("the whole archive in a chunk, then the bad size zz", CH, chunk + b"zz\r\n"), ("half of the archive in a chunk, no last chunk", CH, b"%x\r\n%s\r\n" % (half, good[:half])), ("a chunk of the archive's size with half of it", CH, b"%x\r\n%s" % (size, good[:half])),
                                  ("a whole chunked archive (control)", CH, chunk + b"0\r\n\r\n")):
            for how in ("half-close", "reset", "kept open"):
                fresh()
                s = socket.create_connection((host, 8500), 10)
                s.sendall(f"PUT /v1/snapshot HTTP/1.1\r\nHost: x\r\n{head}\r\n\r\n".encode() + data)
                if how == "reset":
                    time.sleep(0.5)
                    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\0\0\0\0\0\0\0")
                    s.close()
                    time.sleep(2)
                    print(f"  {who}, {label}, reset by the client after 0.5 s: {restored()}")
                    continue
                if how == "half-close":
                    s.shutdown(socket.SHUT_WR)
                s.settimeout(5)
                got, end = b"", "closed by the server"
                try:
                    while x := s.recv(65536):
                        got += x
                except TimeoutError:
                    end = "still open after 5 s"
                except OSError as e:
                    end = type(e).__name__
                got = re.sub(rb"(Date|X-Consul-Default-Acl-Policy|Vary): [^\r]*\r\n", b"", got).decode("latin-1")
                got = re.sub(r"(\.12:)\d+->", r"\1PORT->", got)
                while_open = restored() if how == "kept open" else ""
                s.close()
                time.sleep(1 if how == "kept open" else 0)
                print(f"  {who}, {label}, {how}: {got!r}, {end}; {while_open + ', after the close: ' if while_open else ''}{restored()}")


# ---- F18: a 2.1.1 client agent against an unsu server -------------------------------------------------------------------
@item
def f18(streaming):
    host = f"{P}.31"

    def get(path, note=""):
        t = time.monotonic()
        r = raw("GET", path, host=host, timeout=40)
        names = r.body.decode()
        if r.code() == "200" and names.startswith("["):
            names = json.dumps([x.get("Service", {}).get("ID") or x.get("CheckID") for x in json.loads(names)])
        hline(f"GET {path}{note}", r, time.monotonic() - t)
        print(f"    {short(names, 200)}")
        return r

    def reg(i, status="passing"):
        r = raw("PUT", "/v1/catalog/register", {"Node": "n", "Address": "192.0.2.1", "Service": {"Service": "web", "ID": i}, "Check": {"CheckID": f"c-{i}", "Name": "c", "ServiceID": i, "Status": status}}, host=host)
        return f"{r.code()} {r.body.decode()}"

    print(f"  DebugConfig: UseStreamingBackend {json.loads(raw('GET', '/v1/agent/self', host=host).body)['DebugConfig'].get('UseStreamingBackend')}")
    print(f"  register web-1 through the client agent: {reg('web-1')}")
    for q in ("", "?stale", "?consistent", "?cached", "?cached", "?passing", "?index=1&wait=2s", "?cached&index=1&wait=2s"):
        get(f"/v1/health/service/web{q}")
    for p in ("health/checks/web", "health/node/n", "health/state/any", "health/connect/web", "catalog/service/web"):
        get(f"/v1/{p}")
    for q in ("", "&cached"):
        idx = get(f"/v1/health/service/web").get("X-Consul-Index")
        out = {}
        th = threading.Thread(target=lambda: out.update(r=get(f"/v1/health/service/web?index={idx}&wait=20s{q}", " (woken by a write after 2 s)"), t=time.monotonic()))
        th.start()
        time.sleep(2)
        reg("web-2" if not q else "web-3")
        t = time.monotonic()
        th.join()
        print(f"    answered {out['t'] - t:.1f} s after the write")
    idx = raw("GET", "/v1/health/service/web", host=host).get("X-Consul-Index")
    get(f"/v1/health/service/web?index={idx}&wait=3s", " (no write)")
    r = raw("PUT", "/v1/agent/service/register", {"Name": "local", "Check": {"TTL": "60s"}}, host=host)
    print(f"  a service of the client agent: {r.code()}")
    time.sleep(3)
    get("/v1/health/service/local")


if __name__ == "__main__":
    ITEMS[sys.argv[1]](*sys.argv[2:])
