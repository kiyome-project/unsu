"""Records the CLI facts F4 to F17 of M7. The harness is more.py; the usage and the files are the same."""
import gzip
import hashlib
import io
import json
import os
import re
import select
import shutil
import socket
import socketserver
import ssl
import subprocess
import sys
import tarfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote

import more
from more import AGENTS, C1, CONSUL, ENV, S1, Case, Proxy, Run, agent, api, clean, server_up, start_agents, until

W = "/tmp/w"  # files of the cases
os.makedirs(W, exist_ok=True)


def write(name, data, mode=None):
    path = f"{W}/{name}"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data if isinstance(data, bytes) else data.encode())
    if mode is not None:
        os.chmod(path, mode)
    return path


class Fake:
    """A server of ours: logs the request (secrets of the recording included) and gives a fixed answer. how: plain, tls, mtls, unix, or a proxy for HTTP."""

    def __init__(self, answer=(200, {}, b"[]"), how="plain", host="127.0.0.1"):
        self.log, fake = [], self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def address_string(self):
                return "x"

            def do(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                keep = {k: v for k, v in self.headers.items() if k not in ("User-Agent", "Accept-Encoding", "Content-Length", "Host")}
                fake.log.append(f"{self.command} {self.path}" + (f" {json.dumps(keep, sort_keys=True)}" if keep else "") + (f" body={body.decode('latin-1')!r}" if body else ""))
                got = answer(self) if callable(answer) else answer
                if got is None:
                    self.close_connection = True
                    return
                status, headers, data = got
                self.send_response_only(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                if "Content-Length" not in headers:
                    self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                if "Content-Length" in headers:
                    self.close_connection = True

            do_GET = do_PUT = do_POST = do_DELETE = do_CONNECT = do

            def log_message(self, *a):
                pass

        class S(ThreadingHTTPServer):
            daemon_threads = True

            def handle_error(self, *a):
                pass

        if how == "unix":
            class U(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
                daemon_threads = True

                def handle_error(self, *a):
                    pass
            self.addr = f"unix://{W}/http.sock"
            self.server = U(f"{W}/http.sock", H)
        else:
            self.server = S((host, 0), H)
            self.port = self.server.server_port
            self.addr = f"{host}:{self.port}"
        if how in ("tls", "mtls"):
            certs()
            x = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            x.load_cert_chain(f"{W}/tls/dc1-server-consul-0.pem", f"{W}/tls/dc1-server-consul-0-key.pem")
            if how == "mtls":
                x.load_verify_locations(f"{W}/tls/consul-agent-ca.pem")
                x.verify_mode = ssl.CERT_REQUIRED
            self.server.socket = x.wrap_socket(self.server.socket, server_side=True)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def take(self):
        got, self.log = self.log, []
        return got


def certs():
    """A CA, a server and a client certificate (names: server.dc1.consul, localhost; 127.0.0.1), and a second CA."""
    if os.path.exists(f"{W}/tls"):
        return
    for d, more_ in (("tls", True), ("tls2", False)):
        os.makedirs(f"{W}/{d}")
        run = lambda *a: subprocess.run([CONSUL, "tls", *a], cwd=f"{W}/{d}", check=True, capture_output=True)
        run("ca", "create")
        if more_:
            run("cert", "create", "-server")
            run("cert", "create", "-client")
    os.makedirs(f"{W}/capath")
    os.link(f"{W}/tls/consul-agent-ca.pem", f"{W}/capath/ca.pem")
    os.makedirs(f"{W}/tls-empty")


KV = json.dumps([{"LockIndex": 0, "Key": "k", "Flags": 0, "Value": "dg==", "CreateIndex": 1, "ModifyIndex": 1}]).encode()


def settle(c, title, args, env=None, fakes=(), names=(), timeout=20, **kw):
    """One command against servers of ours: what it printed and who got what. Ports are shown by the name of the server."""
    r = Run(*args, env=env, direct="x", **kw)
    r.wait(timeout)
    shown = dict(env or {})

    def sub(text):
        for f, n in zip(fakes, names):
            if hasattr(f, "port"):
                text = re.sub(rf"(?<!\d){f.port}(?!\d)", f"<{n}>", text)
        text = text.replace(os.environ["MY_IP"], "<ip>")
        text = re.sub(r"(127\.0\.0\.1|\[::1\]):\d+->", r"\1:<port>->", text)
        text = re.sub(r"(?m)^\d{4}-\d\d-\d\dT\S+ ", "<time> ", text)
        text = re.sub(r"(read|write) (tcp \S+: )(read|write)(: connection reset|: broken)", r"<read or write> \2<read or write>\4", text)
        return re.sub(r" on \d\S+:53", " on <resolver>", text)
    r.args = [sub(a) for a in r.args]
    r.out, r.err = (sub(x.decode("utf-8", "backslashreplace")).encode() for x in (r.out, r.err))
    if shown:
        c.add(f"{title}: environment", sub("\n".join(f"{k}={v!r}" for k, v in sorted(shown.items()))))
    c.run(title, r, http=False)
    for f, n in zip(fakes, names):
        got = f.take()
        if got:
            c.add(f"{title}: {n} got", sub("\n".join(got)))
    return r


def f4():
    """Settings: flags against variables, tokens, TLS, forms of the address."""
    certs()
    c = Case("f4-settings")
    a, b = Fake((200, {}, KV)), Fake((200, {}, KV))
    F, N = (a, b), ("A", "B")
    A = {"CONSUL_HTTP_ADDR": a.addr}
    get = ["kv", "get"]
    do = lambda title, *flags, **env: settle(c, title, [*get, *flags, "k"], env, F, N)
    do("address from the variable", CONSUL_HTTP_ADDR=a.addr)
    do("flag over variable", f"-http-addr={b.addr}", CONSUL_HTTP_ADDR=a.addr)
    do("empty flag", "-http-addr=", CONSUL_HTTP_ADDR=a.addr)
    do("no address", CONSUL_HTTP_ADDR="")
    do("datacenter and stale", "-datacenter=dc9", "-stale", **A)
    t1, t2 = write("t1", "file1\n"), write("t2", "  file2 \n\n")
    empty = write("t0", "")
    for title, flags, env in (
            ("-token", ["-token=flag"], {}), ("variable", [], {"CONSUL_HTTP_TOKEN": "var"}), ("-token-file", [f"-token-file={t1}"], {}), ("file variable", [], {"CONSUL_HTTP_TOKEN_FILE": t2}),
            ("-token and variable", ["-token=flag"], {"CONSUL_HTTP_TOKEN": "var"}), ("-token and -token-file", ["-token=flag", f"-token-file={t1}"], {}),
            ("variable and file variable", [], {"CONSUL_HTTP_TOKEN": "var", "CONSUL_HTTP_TOKEN_FILE": t2}), ("-token and file variable", ["-token=flag"], {"CONSUL_HTTP_TOKEN_FILE": t2}),
            ("-token-file and variable", [f"-token-file={t1}"], {"CONSUL_HTTP_TOKEN": "var"}), ("-token-file and file variable", [f"-token-file={t1}"], {"CONSUL_HTTP_TOKEN_FILE": t2}),
            ("empty -token and variable", ["-token="], {"CONSUL_HTTP_TOKEN": "var"}), ("empty variables", [], {"CONSUL_HTTP_TOKEN": "", "CONSUL_HTTP_TOKEN_FILE": ""}),
            ("empty file", [f"-token-file={empty}"], {}), ("empty file and variable", [f"-token-file={empty}"], {"CONSUL_HTTP_TOKEN": "var"}), ("file that is not there", ["-token-file=/nofile"], {}),
            ("file variable that is not there", [], {"CONSUL_HTTP_TOKEN_FILE": "/nofile"}), ("file variable that is not there, and -token", ["-token=flag"], {"CONSUL_HTTP_TOKEN_FILE": "/nofile"})):
        do(f"token: {title}", *flags, **A, **env)
    for v in ("user:pass", "user", ":", "", "user:pa:ss"):
        do(f"CONSUL_HTTP_AUTH={v}", CONSUL_HTTP_AUTH=v, **A)
    do("a user in the address", CONSUL_HTTP_ADDR=f"http://user:pass@{a.addr}")
    u = Fake((200, {}, KV), "unix")
    port = a.port
    for addr in (f"http://{a.addr}", f"http://{a.addr}/", f"http://{a.addr}/base", f"http://{a.addr}/base/", f"{a.addr}/base", f"HTTP://{a.addr}", f"localhost:{port}", f":{port}", "127.0.0.1", f"tcp://{a.addr}", f"ftp://{a.addr}",
                 f"://{a.addr}", f"[::1]:{port}", f" {a.addr}", "nosuch.test:8500", u.addr, "unix:///nosuch", f"{W}/http.sock"):
        settle(c, f"address {addr}".replace(str(port), "<A>"), [*get, "k"], {"CONSUL_HTTP_ADDR": addr}, (*F, u), (*N, "the socket"))
    for k, v in (("CONSUL_GRPC_ADDR", "127.0.0.1:1"), ("CONSUL_GRPC_CACERT", "/nofile"), ("CONSUL_GRPC_CAPATH", "/nofile"), ("CONSUL_NAMESPACE", "ns1"), ("CONSUL_PARTITION", "p1"), ("CONSUL_DATACENTER", "dc9"), ("CONSUL_STALE", "true")):
        do(k, **{k: v}, **A)
    c.save()

    c = Case("f4-tls")
    T, M = Fake((200, {}, KV), "tls"), Fake((200, {}, KV), "mtls")
    F, N = (a, T, M), ("A", "T", "M")
    ca, ca2 = f"{W}/tls/consul-agent-ca.pem", f"{W}/tls2/consul-agent-ca.pem"
    crt, key = f"{W}/tls/dc1-client-consul-0.pem", f"{W}/tls/dc1-client-consul-0-key.pem"
    do = lambda title, *flags, **env: settle(c, title, [*get, *flags, "k"], env, F, N)
    for scheme in ("", "http://", "https://"):
        for v in (None, "true", "false", "1", "0", "T", "yes", ""):
            for s, n in ((T, "T"), (a, "A")) if v in (None, "true", "false") else ((T, "T"),):
                do(f"{scheme or 'no scheme'}, CONSUL_HTTP_SSL={v}, server {n}", CONSUL_HTTP_ADDR=scheme + s.addr, CONSUL_CACERT=ca, **({} if v is None else {"CONSUL_HTTP_SSL": v}))
    TA = {"CONSUL_HTTP_ADDR": f"https://{T.addr}"}
    do("no CA", **TA)
    for v in ("false", "0", "true", "no", ""):
        do(f"no CA, CONSUL_HTTP_SSL_VERIFY={v}", CONSUL_HTTP_SSL_VERIFY=v, **TA)
    do("another CA", CONSUL_CACERT=ca2, **TA)
    do("-ca-file over the variable", f"-ca-file={ca}", CONSUL_CACERT=ca2, **TA)
    do("-ca-path", f"-ca-path={W}/capath", **TA)
    do("CONSUL_CAPATH", CONSUL_CAPATH=f"{W}/capath", **TA)
    do("an empty directory", f"-ca-path={W}/tls-empty", **TA)
    do("both, only the directory is right", CONSUL_CACERT=ca2, CONSUL_CAPATH=f"{W}/capath", **TA)
    do("a CA file that is not there", CONSUL_CACERT="/nofile", **TA)
    do("a CA file that is not there, plain http", CONSUL_CACERT="/nofile", CONSUL_HTTP_ADDR=a.addr)
    do("a CA file that is no PEM", CONSUL_CACERT=write("junk.pem", "junk"), **TA)
    do("CONSUL_TLS_SERVER_NAME that fits", CONSUL_TLS_SERVER_NAME="server.dc1.consul", CONSUL_CACERT=ca, **TA)
    do("CONSUL_TLS_SERVER_NAME that does not", CONSUL_TLS_SERVER_NAME="x.test", CONSUL_CACERT=ca, **TA)
    do("-tls-server-name over the variable", "-tls-server-name=localhost", CONSUL_TLS_SERVER_NAME="x.test", CONSUL_CACERT=ca, **TA)
    MA = {"CONSUL_HTTP_ADDR": f"https://{M.addr}", "CONSUL_CACERT": ca}
    do("client certificate wanted, none given", **MA)
    do("client certificate from the variables", CONSUL_CLIENT_CERT=crt, CONSUL_CLIENT_KEY=key, **MA)
    do("client certificate from the flags", f"-client-cert={crt}", f"-client-key={key}", **MA)
    do("client certificate without its key", CONSUL_CLIENT_CERT=crt, **MA)
    do("a key without its certificate", CONSUL_CLIENT_KEY=key, **MA)
    c.save()


def f5():
    """Proxies and redirects."""
    certs()
    me = os.environ["MY_IP"]
    c = Case("f5-proxies")
    a, r = Fake((200, {}, KV)), Fake((200, {}, KV), host=me)
    p, t = Fake((200, {}, KV)), Fake((200, {}, KV), "tls", host=me)
    F, N = (a, r, p, t), ("A", "R", "PROXY", "T")
    P = f"http://{p.addr}"

    def do(title, target, method=("kv", "get", "k"), **env):
        settle(c, title, [*method], {"CONSUL_HTTP_ADDR": target, "CONSUL_HTTP_TOKEN": "secret", **env}, F, N)
    do("HTTP_PROXY, loopback", a.addr, HTTP_PROXY=P)
    do("HTTP_PROXY, another address", r.addr, HTTP_PROXY=P)
    do("http_proxy, another address", r.addr, http_proxy=P)
    do("HTTP_PROXY, a write", r.addr, ("kv", "put", "k", "v"), HTTP_PROXY=P)
    do("NO_PROXY names the address", r.addr, HTTP_PROXY=P, NO_PROXY=me)
    do("NO_PROXY names the network", r.addr, HTTP_PROXY=P, NO_PROXY="10.0.0.0/8")
    do("NO_PROXY=*", r.addr, HTTP_PROXY=P, NO_PROXY="*")
    do("HTTPS_PROXY for http", r.addr, HTTPS_PROXY=P)
    do("HTTPS_PROXY for https", f"https://{t.addr}", HTTPS_PROXY=P, CONSUL_HTTP_SSL_VERIFY="false")
    do("ALL_PROXY", r.addr, ALL_PROXY=P)
    do("a proxy that is not there", r.addr, HTTP_PROXY="http://127.0.0.1:1")
    do("a name that a proxy could resolve", "nosuch.test:8500", HTTP_PROXY=P)
    c.save()

    c = Case("f5-redirects")
    b = Fake((200, {}, KV))
    for status in (301, 302, 303, 307, 308):
        def answer(h, status=status):
            if "moved" in h.path:
                return 200, {}, KV if h.command == "GET" else b"true"
            return status, {"Location": "/v1/kv/moved"}, b"go there"
        x = Fake(answer)
        for method in (("kv", "get", "k"), ("kv", "put", "k", "v")):
            settle(c, f"{status} to another path, {method[1]}", method, {"CONSUL_HTTP_ADDR": x.addr, "CONSUL_HTTP_TOKEN": "secret"}, (x,), ("A",))
    x = Fake((307, {"Location": f"http://{b.addr}/v1/kv/k"}, b""))
    y = Fake((307, {"Location": f"http://localhost:{b.port}/v1/kv/k"}, b""))
    z = Fake((307, {"Location": "/v1/kv/k"}, b""))
    env = lambda s: {"CONSUL_HTTP_ADDR": s.addr, "CONSUL_HTTP_TOKEN": "secret", "CONSUL_HTTP_AUTH": "user:pass"}
    settle(c, "307 to another port", ["kv", "get", "k"], env(x), (x, b), ("A", "B"))
    settle(c, "307 to another host name", ["kv", "get", "k"], env(y), (y, b), ("A", "B"))
    w = Run("kv", "get", "k", env=env(z), direct="x").wait()
    w.err = w.err.replace(str(z.port).encode(), b"<A>")
    c.run("307 in a circle", w, http=False)
    c.add("307 in a circle: requests", str(len(z.take())))
    settle(c, "307 without a Location", ["kv", "get", "k"], env(v := Fake((307, {}, b"x"))), (v,), ("A",))
    c.save()


COMMANDS = (["members"], ["info"], ["catalog", "datacenters"], ["catalog", "nodes"], ["catalog", "services"], ["catalog", "services", "-node=x"], ["services", "register", "-name=x"], ["services", "deregister", "-id=x"],
            ["kv", "get", "k"], ["kv", "get", "-recurse", "k"], ["kv", "get", "-keys", "k"], ["kv", "put", "k", "v"], ["kv", "put", "-cas", "k", "v"], ["kv", "put", "-acquire", "-session=s", "k", "v"], ["kv", "delete", "k"],
            ["kv", "delete", "-recurse", "k"], ["kv", "delete", "-cas", "-modify-index=1", "k"], ["kv", "export"], ["kv", "import", '[{"key":"a","flags":0,"value":""}]'], ["lock", "l", "true"], ["operator", "raft", "list-peers"],
            ["operator", "raft", "remove-peer", "-id=x"], ["operator", "raft", "remove-peer", "-address=x"], ["operator", "raft", "transfer-leader"], ["operator", "autopilot", "get-config"], ["operator", "autopilot", "set-config"],
            ["operator", "autopilot", "state"], ["snapshot", "save", f"{W}/s.snap"], ["snapshot", "restore", f"{W}/any"])


def f6():
    """The agent refuses, answers with an error, with nonsense or not at all, or has another certificate."""
    certs()
    write("any", "any")
    c = Case("f6-errors")
    s = socket.create_server(("127.0.0.1", 0))
    dead = s.getsockname()[1]
    s.close()

    class D:
        port = dead

        def take(self):
            return []
    ways = [("refused", D(), "127.0.0.1:%d" % dead), ("500", Fake((500, {}, b"boom\n")), None), ("403", Fake((403, {}, b"Permission denied")), None), ("404", Fake((404, {}, b"")), None),
            ("no JSON", Fake((200, {}, b"<html>")), None), ("empty", Fake((200, {}, b"")), None), ("null", Fake((200, {}, b"null")), None), ("closed", Fake(lambda h: None), None)]
    for args in COMMANDS:
        for name, f, addr in ways:
            if os.path.exists(f"{W}/s.snap"):
                os.remove(f"{W}/s.snap")
            got = settle(c, f"{name}", args, {"CONSUL_HTTP_ADDR": addr or f.addr}, (f,), ("A",))
            del c.parts[-2 if not isinstance(f, Fake) else -3 if len(c.parts) > 2 and "got" in c.parts[-1].split("\n")[0] else -2]  # the environment says nothing here
            assert got
    tls = Fake((200, {}, b"[]"), "tls")
    plain = Fake((200, {}, b"[]"))
    for args in (["members"], ["kv", "get", "k"], ["kv", "put", "k", "v"], ["snapshot", "save", f"{W}/s.snap"], ["operator", "raft", "list-peers"], ["lock", "l", "true"]):
        settle(c, "another CA", args, {"CONSUL_HTTP_ADDR": f"https://{tls.addr}"}, (tls,), ("A",))
        settle(c, "https to a plain port", args, {"CONSUL_HTTP_ADDR": f"https://{plain.addr}"}, (plain,), ("A",))
        settle(c, "http to a TLS port", args, {"CONSUL_HTTP_ADDR": tls.addr}, (tls,), ("A",))
    long = Fake((500, {}, b"x" * 9000 + b"\x1b[31mred\x00end"))
    got = Run("kv", "get", "k", direct=long.addr).wait()
    c.add("500 with 9000 bytes and control characters in the body: stderr", f"{len(got.err)} bytes, the end {got.err[-24:]!r}")
    # does anything give up by itself? 100 s with no answer
    hang = Fake(lambda h: time.sleep(3600))
    runs = [Run(*args, direct=hang.addr) for args in COMMANDS]
    time.sleep(100)
    c.add("no answer for 100 s", "\n".join(" ".join(r.args) + ": " + ("still waiting" if r.p.poll() is None else f"exit {r.wait().code} {r.err.decode()}") for r in runs))
    for r in runs:
        r.p.kill()
    # nothing at the address: packets that are lost look like this too
    c.save()


def f7():
    """Enterprise flags."""
    c = Case("f7-enterprise")
    start_agents()
    api("PUT", "/v1/kv/k", b"v")
    for args in (["kv", "get", "-namespace=x", "k"], ["kv", "get", "-partition=x", "k"], ["kv", "get", "-namespace=default", "-partition=default", "k"], ["kv", "get", "-namespace=", "-partition=", "k"], ["kv", "put", "-namespace=x", "k2", "v"],
                 ["kv", "put", "-partition=x", "k2", "v"], ["catalog", "nodes", "-namespace=x"], ["catalog", "nodes", "-partition=x"], ["catalog", "services", "-namespace=x"], ["services", "register", "-namespace=x", "-name=s"],
                 ["services", "register", "-partition=x", "-name=s"], ["lock", "-namespace=x", "l", "true"], ["lock", "-partition=x", "l", "true"], ["members", "-partition=x"], ["members", "-partition=default"], ["members", "-segment=x"],
                 ["members", "-segment=_all"], ["members", "-segment="], ["operator", "autopilot", "set-config", "-disable-upgrade-migration=true", "-redundancy-zone-tag=zone", "-upgrade-version-tag=v"],
                 ["operator", "autopilot", "get-config"], ["operator", "autopilot", "set-config", "-disable-upgrade-migration=false", "-redundancy-zone-tag=", "-upgrade-version-tag="], ["operator", "autopilot", "get-config"]):
        r = Run(*args).wait()
        for x in r.proxy.log:  # long lists that say nothing here
            if x["path"].startswith(("/v1/agent/members", "/v1/catalog/nodes")) and x.get("status") == 200:
                x["reply"] = b"(a list of %d)" % len(json.loads(x["reply"]) or [])
        c.run("run", r)
    c.save()
    clean()


def kv_dump(c, title):
    c.state(title, "", sessions=False)


def f8():
    """kv put and kv delete."""
    start_agents()
    clean()
    c = Case("f8-put")
    sid = api("PUT", "/v1/session/create", {"LockDelay": "0s"})["ID"]
    sid2 = api("PUT", "/v1/session/create", {"LockDelay": "0s"})["ID"]
    c.mask(sid), c.mask(sid2)
    nope = "00000000-0000-4000-8000-00000000000a"
    S, S2 = f"-session={sid}", f"-session={sid2}"
    run = lambda title, *args, **kw: c.run(title, Run("kv", *args, **kw).wait())
    run("acquire", "put", "-acquire", S, "lock", "v")
    run("acquire again, the same session", "put", "-acquire", S, "lock", "v2")
    run("acquire, held by another", "put", "-acquire", S2, "lock", "v3")
    run("a plain put on a held key", "put", "lock", "v4")
    run("release by another", "put", "-release", S2, "lock", "v5")
    run("release", "put", "-release", S, "lock", "v6")
    run("release again", "put", "-release", S, "lock", "v7")
    run("acquire, a session that is not there", "put", "-acquire", f"-session={nope}", "lock", "v")
    run("acquire, a session that is no UUID", "put", "-acquire", "-session=x", "lock", "v")
    run("acquire without a session", "put", "-acquire", "lock", "v")
    run("release without a session", "put", "-release", "lock", "v")
    run("a session alone", "put", S, "alone", "v")
    run("acquire and release", "put", "-acquire", "-release", S, "both", "v")
    run("acquire and cas", "put", "-acquire", "-cas", "-modify-index=0", S, "both", "v")
    run("a modify-index without cas", "put", "-modify-index=1", "both", "v")
    run("flags of 64 bits", "put", "-flags=18446744073709551615", "flags", "v")
    run("flags that are negative", "put", "-flags=-1", "flags", "v")
    run("base64", "put", "-base64", "b64", "AP/+Cg==")
    run("base64 without its end", "put", "-base64", "b64", "AP/+Cg")
    run("base64 that is none", "put", "-base64", "b64", "%%%")
    run("base64 from stdin with a newline", "put", "-base64", "b64in", "-", stdin=b"dmFs\n")
    run("three arguments", "put", "a", "b", "c")
    run("a flag after the key", "put", "after", "-flags=3")
    run("no stdin", "put", "none", "-")
    run("@ and a file that is not there", "put", "none", "@/nofile")
    run("@ alone", "put", "at", "@")
    run("a value that begins with a dash", "put", "dash", "-x")
    run("a value that begins with a backslash and @", "put", "at", "\\@x")
    os.environ["LC_ALL"] = "C.UTF-8"
    r = Run("kv", "put", "bytes", b"\xff\xfe".decode("utf-8", "surrogateescape")).wait()
    r.args = ("kv", "put", "bytes", "(the bytes ff fe)")
    c.run("a value that is no UTF-8", r)
    for n in (512 * 1024, 512 * 1024 + 1):
        r = Run("kv", "put", "big", "@" + write("big", b"x" * n)).wait()
        c.run(f"{n} bytes", r, http=False)
    kv_dump(c, "the store") if api("DELETE", "/v1/kv/big") else None
    c.save()
    clean()

    c = Case("f8-keys")
    for key in ("a b", "a%b", "a%2Fb", "a?b", "a#b", "a&b=c", "a+b", "a//b", "/lead", "//lead", "trail/", "a/./b", "a/../b", "..", "ü/ß", "a\tb", "a\nb", "a\"b", "a'b", " lead", "trail ", "a:b", "a;b", "a\\b", "", "/", ".", "a,b", "a*b()", "~a!$@", "[x]{y}<z>|^`"):
        for verb in ("put", "get", "delete"):
            run = Run("kv", verb, key, *(["v"] if verb == "put" else [])).wait()
            c.run(f"{key!r}", run)
            if verb == "put" and run.code == 0:
                c.add(f"{key!r}: the store", json.dumps(api("GET", "/v1/kv/?keys"), ensure_ascii=False))
        api("DELETE", "/v1/kv/?recurse")
    c.save()

    c = Case("f8-delete")
    fill = lambda: [api("PUT", f"/v1/kv/{k}", b"v") for k in ("a", "ab", "a/b", "c")]
    for args in (["-recurse", "a"], ["-recurse", "a/"], ["-recurse", "/a"], ["-recurse", ""], ["-recurse"], [""], [], ["-recurse", "-cas", "-modify-index=1", "a"], ["-cas", "a"], ["-modify-index=1", "a"], ["-cas", "-modify-index=0", "a"], ["a", "c"], ["-recurse", "/"]):
        fill()
        c.run("delete", Run("kv", "delete", *args).wait())
        c.add("what is left", json.dumps(api("GET", "/v1/kv/?keys")))
        api("DELETE", "/v1/kv/?recurse")
    c.save()


def f9():
    """kv get, export and import."""
    start_agents()
    clean()
    c = Case("f9-get")
    put = lambda k, v, flags=0: api("PUT", f"/v1/kv/{k}?flags={flags}", v)
    put("raw", b"\xff\x00\x1b[31m\n")
    for args in (["raw"], ["-detailed", "raw"], ["-recurse", "raw"], ["-base64", "raw"], ["-base64", "-detailed", "raw"], ["-base64", "-recurse", "raw"]):
        r = Run("kv", "get", *args).wait()
        c.add("kv get " + " ".join(args) + ": stdout as bytes", c.mask(repr(re.sub(rb"(Index +)\d+", rb"\1<n>", r.out))))
    put("d/a/x", b"1"), put("d/a/y", b"2"), put("d/b", b""), put("d/c/z", b"3", 7), put("da", b"5"), put("d", b"6")
    for args in (["-keys", "d/"], ["-keys", "d"], ["-keys", "-separator=/", "d/"], ["-keys", "-separator=/", "d"], ["-keys", "-separator=", "d/"], ["-keys", "-separator=a", ""], ["-keys", ""], ["-keys"], ["-keys", "nokey"], ["-separator=/", "d"],
                 ["-recurse", "d/"], ["-recurse", ""], ["-recurse"], ["-recurse", "nokey"], ["-recurse", "-keys", "d/"], ["-detailed", "d/b"], ["-detailed", "d/c/z"], ["-recurse", "-detailed", "d/a"], ["-keys", "-detailed", "d/"],
                 [""], [], ["d", "da"], ["d/"], ["/d"], ["-base64", "d/b"]):
        c.run("get", Run("kv", "get", *args).wait())
    sid = api("PUT", "/v1/session/create", {})["ID"]
    api("PUT", f"/v1/kv/held?acquire={sid}", b"v")
    c.run("a held key", Run("kv", "get", "-detailed", "held").wait())
    for args in (["d/"], ["d"], [""], ["nokey"], ["/d/"], ["d/", "raw"]):
        c.run("export", Run("kv", "export", *args).wait())
    c.save()
    clean()

    c = Case("f9-import")
    good = '[{"key":"a","flags":1,"value":"MQ=="},{"key":"b","value":"Mg=="},{"key":"c","flags":0,"value":""}]'
    for title, args, stdin in (("a file", ["@" + write("in.json", good)], None), ("a file that is not there", ["@/nofile"], None), ("stdin", ["-"], good.encode()), ("no argument", [], None), ("two arguments", ["[]", "[]"], None), ("empty stdin", ["-"], b""),
                               ("the third has a bad value", ['[{"key":"a","flags":0,"value":"MQ=="},{"key":"b","flags":0,"value":"Mg=="},{"key":"c","flags":0,"value":"%%"},{"key":"d","flags":0,"value":"MQ=="}]'], None),
                               ("the third has a bad key", ['[{"key":"a","flags":0,"value":"MQ=="},{"key":"b","flags":0,"value":"Mg=="},{"key":"/c","flags":0,"value":"MQ=="},{"key":"d","flags":0,"value":"MQ=="}]'], None),
                               ("no key", ['[{"flags":0,"value":"MQ=="}]'], None), ("no value", ['[{"key":"a"}]'], None), ("flags as text", ['[{"key":"a","flags":"1","value":""}]'], None), ("null", ["null"], None), ("an object", ["{}"], None),
                               ("more fields", ['[{"key":"a","flags":0,"value":"MQ==","namespace":"x","other":1}]'], None), ("upper case", ['[{"Key":"a","Flags":3,"Value":"MQ=="}]'], None), ("text behind it", ["[] x"], None),
                               ("a prefix without a slash", ["-prefix=p", '[{"key":"a","flags":0,"value":"MQ=="}]'], None), ("a prefix with slashes", ["-prefix=/p//", '[{"key":"/a","flags":0,"value":"MQ=="}]'], None),
                               ("the same key twice", ['[{"key":"a","flags":0,"value":"MQ=="},{"key":"a","flags":0,"value":"Mg=="}]'], None)):
        c.run(title, Run("kv", "import", *args, stdin=stdin).wait())
        kv_dump(c, f"{title}: the store")
        api("DELETE", "/v1/kv/?recurse")
    c.save()


def f10():
    """Standard output is closed early, or full."""
    start_agents()
    clean()
    c = Case("f10-output")
    for i in range(300):
        api("PUT", f"/v1/kv/big/{i:03}", b"x" * 3000)
    entries = json.dumps([{"key": f"in/{i:03}", "flags": 0, "value": "MQ=="} for i in range(300)])

    def early(title, args, read, **kw):
        p = Proxy()
        q = subprocess.Popen([CONSUL, *args], env={**ENV, "CONSUL_HTTP_ADDR": p.addr}, stdout=subprocess.PIPE, stderr=subprocess.PIPE, stdin=subprocess.DEVNULL, **kw)
        if read:
            q.stdout.read(read)
        q.stdout.close()
        err = q.stderr.read()
        code = q.wait()
        return f"{title}: exit {code} (negative: ended by that signal), stderr {err.decode()!r}"
    out = [early("kv export, one byte read", ["kv", "export", "big/"], 1), early("kv export, nothing read", ["kv", "export", "big/"], 0), early("kv get, nothing read", ["kv", "get", "big/000"], 0), early("kv get -recurse, one byte read", ["kv", "get", "-recurse", "big/"], 1),
           early("members, nothing read", ["members"], 0), early("kv put, nothing read", ["kv", "put", "one", "v"], 0)]
    out.append(f"after kv put: {api('GET', '/v1/kv/?keys&separator=/')}")
    out.append(early("kv import of 300 entries, nothing read", ["kv", "import", "@" + write("300.json", entries)], 0))
    n = len(api("GET", "/v1/kv/in/?keys") or [])
    out.append("after kv import: " + ("all 300 keys" if n == 300 else "none" if not n else "the first key only" if n == 1 else f"{n} keys"))
    out.append(early("lock -verbose, nothing read", ["lock", "-verbose", "l", "touch /tmp/w/child-ran; sleep 1; touch /tmp/w/child-ended"], 0))
    out.append(f"the child of lock: ran {os.path.exists('/tmp/w/child-ran')}, ended {os.path.exists('/tmp/w/child-ended')}; sessions left {len(api('GET', '/v1/session/list') or [])}, keys left {api('GET', '/v1/kv/l/?keys')}")
    for args in (["kv", "export", "big/"], ["kv", "get", "big/000"], ["members"], ["version"], ["-h"]):
        with open("/dev/full", "w") as full:
            q = subprocess.run([CONSUL, *args], env={**ENV, "CONSUL_HTTP_ADDR": f"{S1}:8500"}, stdout=full, stderr=subprocess.PIPE)
        out.append(f"{' '.join(args)} into a full disk: exit {q.returncode}, stderr {q.stderr.decode()[:300]!r}")
    c.add("closed and full", "\n".join(out))
    c.save()
    clean()


V = {"sc": "127.0.0.51", "sa": "127.0.0.52", "sb": "127.0.0.53"}
G = {"zeta": "127.0.0.61", "alpha": "127.0.0.62", "Mid": "127.0.0.63", "gone": "127.0.0.64", "dead": "127.0.0.65"}


def cluster():
    """Three servers and five clients, names and addresses in different orders."""
    for i, (n, ip) in enumerate(V.items()):
        agent(n, ip, "-server", "-bootstrap-expect=3", *[f"-retry-join={x}" for x in V.values()], f"-node-id=00000000-0000-4000-8000-0000000000{ip[-2:]}", "-hcl=performance { raft_multiplier = 1 }")
    server_up(V["sc"])
    for n, ip in G.items():
        agent(n, ip, *[f"-retry-join={x}" for x in V.values()], f"-node-id=00000000-0000-4000-8000-0000000000{ip[-2:]}")
        time.sleep(0.5)
    until(lambda: len(api("GET", "/v1/agent/members", host=V["sc"])) == 8)
    until(lambda: len(api("GET", "/v1/catalog/nodes", host=V["sc"])) == 8)
    peers(3)


def peers(n):
    def ok():
        p = api("GET", "/v1/operator/raft/configuration", host=V["sa"])["Servers"]
        return len(p) == n and sum(x["Leader"] for x in p) == 1 and all(x["Voter"] for x in p)
    until(ok)


def f11():
    """members: words, patterns, order; the order of other tables. f13 goes on with the same cluster."""
    cluster()
    c = Case("f11-tables")
    at = lambda *args, host="sc", **kw: c.run(f"at {host}", Run(*args, target=(V.get(host) or G[host], 8500), **kw).wait(), http=False)
    subprocess.run([CONSUL, "leave", f"-http-addr={G['gone']}:8500"], env=ENV, capture_output=True)
    AGENTS["dead"].kill()
    until(lambda: {m["Name"]: m["Status"] for m in api("GET", "/v1/agent/members", host=V["sc"])}.get("dead") == 4, 90)
    until(lambda: {m["Name"]: m["Status"] for m in api("GET", "/v1/agent/members", host=V["sc"])}.get("gone") == 3, 90)
    for f in ([], ["-status=alive"], ["-status=left"], ["-status=failed"], ["-status=ail"], ["-status=^ail"], ["-status=ALIVE"], ["-status=left|failed"], ["-status="], ["-status=("], ["-status=nothing"], ["-detailed", "-status=failed"], ["-filter=Name == dead"],
              ["-filter=Name == nosuch"], ["-filter=Bogus == x"], ["-wan"], ["-wan", "-status=failed"], ["x"]):
        at("members", *f)
    at("members", "-wan", host="alpha")
    at("members", host="alpha")
    for svc, tags in (("zz", ["b", "a"]), ("aa", []), ("Mm", ["x"])):
        for i in (2, 1):
            api("PUT", "/v1/agent/service/register", {"ID": f"{svc}{i}", "Name": svc, "Tags": tags + [str(i)]}, host=G["zeta" if i == 1 else "alpha"])
    until(lambda: len(api("GET", "/v1/catalog/services", host=V["sc"])) == 4 and len(api("GET", "/v1/catalog/service/Mm", host=V["sc"])) == 2 and len(api("GET", "/v1/catalog/service/zz", host=V["sc"])) == 2)
    time.sleep(2)
    for args in (["catalog", "nodes"], ["catalog", "nodes", "-service=zz"], ["catalog", "nodes", "-node-meta=a=b"], ["catalog", "nodes", "-filter=Node == alpha"], ["catalog", "nodes", "-near=zeta", "-service=nosuch"], ["catalog", "services"], ["catalog", "services", "-tags"],
                 ["catalog", "services", "-node=alpha", "-tags"], ["catalog", "datacenters"], ["catalog", "nodes", "x"]):
        at(*args)
    # list-peers with each server as the leader
    ids = {n: f"00000000-0000-4000-8000-0000000000{ip[-2:]}" for n, ip in V.items()}
    lead = lambda: next(x["Node"] for x in api("GET", "/v1/operator/raft/configuration", host=V["sa"])["Servers"] if x["Leader"])
    same, steady, first = [], [], []
    for n in V:
        until(lambda n=n: lead() == n or (api("POST", f"/v1/operator/raft/transfer-leader?id={ids[n]}", host=V["sa"]) and False), 60, 2)
        time.sleep(2)
        def order():
            return [x["Node"] for x in api("GET", "/v1/operator/raft/configuration", host=V["sc"])["Servers"]]
        orders = []
        for _ in range(10):
            before, r, after = order(), Run("operator", "raft", "list-peers", target=(V["sc"], 8500)).wait(), order()
            rows = [x.split() for x in r.out.decode().splitlines()]
            orders.append([x[0] for x in rows[1:]])
            same.append(before == orders[-1] == after)
        steady.append(all(o == orders[0] for o in orders))
        first.append(orders[0][0] == n)
        c.add(f"list-peers, {n} leads: the header, and the rows by name", "\n".join([" ".join(rows[0]), *sorted(" ".join([x[0], *x[3:6]]) for x in rows[1:])]))
    c.add("list-peers, 10 times with each server as the leader", f"rows in the order of the API: {all(same)}\nthe same order each time with one leader: {all(steady)}\nthe leader first with every leader: {all(first)}")
    c.save()

    c = Case("f13-operator")
    c.mask.pinned = True

    def table(r):
        """The rows of list-peers by name, since their order is the server's and varies; the numbers of the log are masked."""
        head, *rows = r.out.decode().splitlines()
        rows = [re.sub(r"\b\d+ commits?$", lambda m: "<n> commits" if len(m[0]) < 20 else m[0][:14] + "<n> commits", re.sub(r"(true +3 +)\d+( +)", r"\1<index>\2", x)) for x in sorted(rows)]
        r.out = "\n".join([re.sub(r"  +", "  ", x) for x in [head, *rows]]).encode()
        return r
    show = lambda title, *args, http=True, host="sc", **kw: c.run(title, Run(*args, target=(V[host], 8500), **kw).wait(), http)
    until(lambda: lead() == "sc" or (api("POST", f"/v1/operator/raft/transfer-leader?id={ids['sc']}", host=V["sa"]) and False), 60, 2)
    show("both flags", "operator", "raft", "remove-peer", f"-id={ids['sb']}", f"-address={V['sb']}:8300")
    c.run("an argument", table(Run("operator", "raft", "list-peers", "x", target=(V["sc"], 8500)).wait()), http=False)
    # the configuration was changed between the read and the write: a server of ours says false to the write
    conf = json.dumps(api("GET", "/v1/operator/autopilot/configuration", host=V["sc"])).encode()
    f = Fake(lambda h: (200, {}, conf if h.command == "GET" else b"false"))
    c.run("set-config, somebody else was faster", Run("operator", "autopilot", "set-config", "-min-quorum=3", direct=f.addr).wait(), http=False)
    c.add("set-config, somebody else was faster: requests", "\n".join(x.split(" ")[0] + " " + x.split(" ")[1] for x in f.take()))
    api("PUT", "/v1/operator/autopilot/configuration", {"CleanupDeadServers": False, "LastContactThreshold": "200ms", "MaxTrailingLogs": 250, "ServerStabilizationTime": "10s"}, host=V["sc"])
    for f in ("-last-contact-threshold=5", "-max-trailing-logs=-1", "-min-quorum=x", "-server-stabilization-time=1h", "-cleanup-dead-servers=T"):
        show("set-config", "operator", "autopilot", "set-config", f)
    api("PUT", "/v1/operator/autopilot/configuration", {"CleanupDeadServers": False, "LastContactThreshold": "200ms", "MaxTrailingLogs": 250, "ServerStabilizationTime": "10s"}, host=V["sc"])
    AGENTS["sb"].kill()
    until(lambda: not next(s for s in api("GET", "/v1/operator/autopilot/state", host=V["sc"])["Servers"].values() if s["Name"] == "sb")["Healthy"], 60)
    time.sleep(3)
    for f in ("pretty", "json"):
        r = Run("operator", "autopilot", "state", f"-format={f}", target=(V["sc"], 8500)).wait()
        r.out = re.sub(rb'((?:Last Contact|Last Term|Last Index):\s+|"(?:LastTerm|LastIndex|LastContact|StableSince)": )("?)[^",\n]+', rb"\1\2<v>", r.out)
        r.out = re.sub(rb"(?s)(Voters\"?: ?\[?\n)(.*?)(\nServers|\n    \])", lambda m: m[1] + b"\n".join(x + (b"," if f == "json" and x is not s[-1] else b"") for s in [sorted(x.rstrip(b",") for x in m[2].split(b"\n"))] for x in s) + m[3], r.out)
        c.run("a failed server", r, http=False)
    c.run("a failed server", table(Run("operator", "raft", "list-peers", target=(V["sc"], 8500)).wait()), http=False)
    show("remove by address", "operator", "raft", "remove-peer", f"-address={V['sb']}:8300")
    until(lambda: len(api("GET", "/v1/operator/raft/configuration", host=V["sc"])["Servers"]) == 2)
    cells = set()
    for _ in range(80):  # until a follower trails by one entry and by none
        api("PUT", "/v1/kv/x", b"y", host=V["sc"])
        cells |= set(re.findall(r"\b[01] commits?$", Run("operator", "raft", "list-peers", target=(V["sc"], 8500)).wait().out.decode(), re.M))
        if len(cells) == 2:
            break
    c.add("Trails Leader By: the cells for none and for one entry", "\n".join(sorted(cells)))
    AGENTS["sa"].kill()
    time.sleep(4)
    until(lambda: "No cluster leader" in api("GET", "/v1/operator/raft/configuration", host=V["sc"], raw=True)[1] or not any(x["Leader"] for x in api("GET", "/v1/operator/raft/configuration?stale", host=V["sc"])["Servers"]), 60)
    time.sleep(2)
    for args in (["operator", "raft", "list-peers"], ["operator", "raft", "list-peers", "-stale"], ["operator", "autopilot", "state"], ["operator", "autopilot", "get-config"], ["members"], ["kv", "get", "x"], ["kv", "get", "-stale", "x"], ["catalog", "nodes"], ["snapshot", "save", f"{W}/noleader.snap"], ["snapshot", "save", "-stale", f"{W}/noleader2.snap"]):
        r = Run(*args, target=(V["sc"], 8500)).wait(60)
        if "list-peers" in args and r.out:
            table(r)
        r.out = re.sub(rb"index \d+", b"index <n>", r.out)
        c.run("without a leader", r, http=False)
    c.save()
    for n in (*V, *G):
        AGENTS[n].kill()


def f12():
    """services register and deregister."""
    start_agents(True)
    c = Case("f12-services")

    def go(title, *args):
        r = Run("services", *args, target=(C1, 8500)).wait()
        c.run(title, r)
        got = api("GET", "/v1/agent/services", host=C1)
        c.add(f"{title}: /v1/agent/services", "\n".join(json.dumps({k: v for k, v in s.items() if k not in ("Datacenter", "EnableTagOverride", "ContentHash")}) for s in got.values()) or "none")
        for i in got:
            api("PUT", f"/v1/agent/service/deregister/{i}", host=C1)
    go("-kind and -socket", "register", "-name=a", "-kind=connect-proxy", "-socket=/s.sock")
    go("an unknown -kind", "register", "-name=a", "-kind=nothing")
    go("-kind=mesh-gateway", "register", "-name=a", "-kind=mesh-gateway", "-port=443")
    go("-socket", "register", "-name=a", "-socket=/s.sock")
    go("-socket and -port", "register", "-name=a", "-socket=/s.sock", "-port=1")
    go("-tagged-address", "register", "-name=a", "-port=80", "-tagged-address=lan=10.0.0.1:81", "-tagged-address=wan=1.2.3.4", "-tagged-address=v6=[::1]:9")
    for v in ("lan", "lan=", "=1.2.3.4:5", "lan=1.2.3.4:x", "lan=::1"):
        go(f"-tagged-address={v}", "register", "-name=a", f"-tagged-address={v}")
    go("-meta without =", "register", "-name=a", "-meta=x")
    go("the same -meta twice, = in the value", "register", "-name=a", "-meta=k=1", "-meta=k=2=3")
    go("-tag with a comma, twice", "register", "-name=a", "-tag=a,b", "-tag=c")
    go("a port out of range", "register", "-name=a", "-port=70000")
    go("flags and a file", "register", "-name=flag", write("one.hcl", 'service { name = "file" port = 1 }'))
    go("HCL with checks and more", "register", write("full.hcl", '''service {
  name = "web"
  id = "web-1"
  port = 80
  address = "10.0.0.1"
  tags = ["b", "a"]
  meta { k = "v" }
  enable_tag_override = true
  weights { passing = 5 warning = 2 }
  tagged_addresses { lan { address = "10.0.0.2" port = 81 } }
  check { ttl = "10s" status = "passing" }
  checks = [ { id = "t" tcp = "127.0.0.1:1" interval = "10s" timeout = "1s" } ]
}'''))
    two = write("two.hcl", 'services { name = "s1" }\nservices { name = "s2" }')
    go("two services in a file", "register", two)
    go("service and services in one file", "register", write("mix.json", '{"service":{"name":"s0"},"services":[{"name":"s1"},{"name":"s2"}]}'))
    go("two files", "register", two, write("three.json", '{"service":{"name":"s3"}}'))
    bad = write("bad.hcl", 'service { name = ')
    go("two files, the second does not parse", "register", two, bad)
    go("two files, the second has a wrong duration", "register", two, write("refused.json", '{"service":{"name":"s9","check":{"ttl":"x"}}}'), write("four.json", '{"service":{"name":"s4"}}'))
    go("two files, the second does not pass the checks", "register", two, write("refused2.json", '{"service":{"name":"s9","kind":"connect-proxy"}}'), write("four.json", '{"service":{"name":"s4"}}'))
    go("a file with other keys", "register", write("other.hcl", 'datacenter = "x"\nservice { name = "s1" }'))
    go("a file with unknown keys", "register", write("unknown.hcl", 'service { name = "s1" bogus = 1 }'))
    go("a file without a service", "register", write("none.hcl", 'datacenter = "x"'))
    go("an empty file", "register", write("empty.json", ""))
    go("a service without a name", "register", write("noname.json", '{"service":{"id":"x"}}'))
    go("three files, the agent refuses the second", "register", two, f"{W}/noname.json", f"{W}/four.json")
    go("a directory", "register", os.path.dirname(write("dir/a.hcl", 'service { name = "in-a" }')))
    go("stdin", "register", "-")
    go("a name without an extension", "register", write("noext", '{"service":{"name":"s1"}}'))
    go("a token in the file", "register", write("token.hcl", 'service { name = "s1" token = "tok" }'))
    for title, args in (("-id and a file", ["-id=x", two]), ("a file with a name alone", [two]), ("a file with an id", [write("full.hcl", 'service { name = "web" id = "web-1" }')]), ("two files", [two, write("three.json", '{"service":{"name":"s3"}}')]), ("a word that is no file", ["web"])):
        for s in ("s1", "s2", "s3"):
            api("PUT", "/v1/agent/service/register", {"Name": s}, host=C1)
        api("PUT", "/v1/agent/service/register", {"Name": "web", "ID": "web-1"}, host=C1)
        go(f"deregister: {title}", "deregister", *args)
    c.save()


def snap_dir(name):
    d = f"{W}/{name}"
    os.makedirs(d, exist_ok=True)
    for f in os.listdir(d):
        os.remove(f"{d}/{f}")
    return d


def f14():
    """snapshot save and restore: the file."""
    start_agents()
    c = Case("f14-save")
    sums = lambda d: "\n".join(f"{f} {oct(os.lstat(f'{d}/{f}').st_mode & 0o7777)} {'link' if os.path.islink(f'{d}/{f}') else 'file'} " + ("a snapshot" if open(f"{d}/{f}", "rb").read(2) == b"\x1f\x8b" else f"{os.path.getsize(f'{d}/{f}')} bytes, no snapshot") for f in sorted(os.listdir(d))) or "nothing"

    def go(title, args, prepare=None, proxy=None, http=False):
        d = snap_dir("snap")
        if prepare:
            prepare(d)
        r = Run("snapshot", "save", *[a.replace("DIR", d) for a in args], **({"direct": proxy} if proxy else {})).wait()
        r.out, r.err = (re.sub(rb"index \d+", b"index <n>", re.sub(rb"127\.0\.0\.1:\d+", b"127.0.0.1:<port>", x)) for x in (r.out, r.err))
        if r.proxy:
            for x in r.proxy.log:
                x["reply"] = b"(%s)" % (b"a snapshot" if x.get("reply", b"")[:2] == b"\x1f\x8b" else x.get("reply", b"")[:200])
        if proxy:
            r.args = [a for a in r.args]
        c.run(title, r, http)
        c.add(f"{title}: files", sums(d))
        return r
    put = lambda name, data, mode=0o644: lambda d: (open(f"{d}/{name}", "wb").write(data), os.chmod(f"{d}/{name}", mode))
    go("a new file", ["DIR/a.snap"], http=True)
    go("-stale", ["-stale", "DIR/a.snap"], http=True)
    go("over a file with mode 0640", ["DIR/a.snap"], put("a.snap", b"old", 0o640))
    go("over a file that is read-only", ["DIR/a.snap"], put("a.snap", b"old", 0o400))
    go("an old .unverified", ["DIR/a.snap"], put("a.snap.unverified", b"old" * 100000, 0o644))
    go("over a link", ["DIR/a.snap"], lambda d: (put("t", b"target")(d), os.symlink(f"{d}/t", f"{d}/a.snap")))
    go(".unverified is a link", ["DIR/a.snap"], lambda d: (put("t", b"target")(d), os.symlink(f"{d}/t", f"{d}/a.snap.unverified")))
    go("a directory that is not there", ["DIR/no/a.snap"])
    go("two arguments", ["DIR/a.snap", "DIR/b.snap"])
    for name in ("a", "a.b.snap", "a.snap", ".snap", "a."):
        go(f"-append-filename=version,dc on {name}", ["-append-filename=version,dc", f"DIR/{name}"])
    for v in ("dc", "dc,version", "version,version", "node", "status", "version,dc,node,status", "bogus", "", "version, dc"):
        go(f"-append-filename={v}", [f"-append-filename={v}", "DIR/a.snap"], http=True)
    go("-append-filename=node over -stale", ["-append-filename=node,status", "-stale", "DIR/a.snap"], http=True)
    whole = Run("snapshot", "save", f"{snap_dir('whole')}/w.snap").wait() and open(f"{W}/whole/w.snap", "rb").read()
    old = put("a.snap", b"old")
    for title, answer in (("cut in the middle, the length said", (200, {"Content-Length": str(len(whole))}, whole[:len(whole) // 2])), ("half a file, whole by its length", (200, {}, whole[:len(whole) // 2])), ("an empty answer", (200, {}, b"")),
                          ("a wrong checksum", (200, {}, archive(whole, flip=True))), ("500", (500, {}, b"boom"))):
        f = Fake(answer)
        go(f"{title}, a file is there", ["DIR/a.snap"], old, proxy=f.addr)
    for title, data in (("a snapshot cut in the middle", whole[:len(whole) // 2]), ("no snapshot", b"junk"), ("an empty file", b""), ("a wrong checksum", archive(whole, flip=True))):
        r = Run("snapshot", "restore", write("r.snap", data)).wait()
        c.run(f"restore: {title}", r, http=False)
        c.add(f"restore: {title}: requests", "\n".join(f"{x['method']} {x['path']} {'the whole file' if x['body'] == data else 'another body'} -> {x.get('status')} {x.get('reply', b'').decode()}" for x in r.proxy.log) or "none")
    c.run("restore -stale", Run("snapshot", "restore", "-stale", write("r.snap", whole)).wait(), http=False)
    c.save()


def parts(data):
    t = tarfile.open(fileobj=io.BytesIO(data), mode="r:gz")
    return {m.name: t.extractfile(m).read() for m in t.getmembers()}


def tar(padded, files):
    """tar.gz with the two empty blocks at its end, or padded to 10240 bytes as many programs do."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as t:
        for n, x in files:
            i = tarfile.TarInfo(n)
            i.size, i.mode = len(x), 0o600
            t.addfile(i, io.BytesIO(x))
        end = t.offset + 1024
    return gzip.compress(out.getvalue() if padded else out.getvalue()[:end])


def archive(data, extra=b"", flip=False, padded=False):
    """The same snapshot with more records behind its state, or with a state that its checksum does not fit."""
    p = parts(data)
    state = p["state.bin"] + extra
    meta = re.sub(rb'"Size":\d+', b'"Size":%d' % len(state), p["meta.json"])
    sums = b"".join(hashlib.sha256(x).hexdigest().encode() + b"  " + n + b"\n" for n, x in ((b"meta.json", meta), (b"state.bin", state)))
    if flip:
        state = state[:-1] + bytes([state[-1] ^ 1])
    return tar(padded, (("meta.json", meta), ("state.bin", state), ("SHA256SUMS", sums)))


def msgpack(v):
    if isinstance(v, dict):
        return bytes([0x80 | len(v)]) + b"".join(msgpack(k) + msgpack(x) for k, x in v.items())
    if isinstance(v, str):
        b = v.encode()
        return (bytes([0xA0 | len(b)]) if len(b) < 32 else b"\xda" + len(b).to_bytes(2, "big")) + b
    if isinstance(v, bytes):
        return b"\xdb" + len(v).to_bytes(4, "big") + v
    return b"\xcf" + v.to_bytes(8, "big")


def f15():
    """snapshot inspect. The input is the committed snapshot of fixtures/snapshot, with records of ours behind it."""
    c = Case("f15-inspect")
    base = open("/snap/snapshot.snap", "rb").read()
    kv = lambda key, n: b"\x02" + msgpack({"Key": key, "Value": b"x" * n, "Flags": 0, "LockIndex": 0, "CreateIndex": 1, "ModifyIndex": 1})

    def go(title, data, *flags, keep=None):
        r = Run("snapshot", "inspect", *flags, write("i.snap", data), direct="x").wait()
        if keep:
            r.out = b"\n".join(x for x in r.out.split(b"\n") if re.search(keep, x))
        c.run(title, r, http=False)
    rows = rb"^ *(Type|KVS|Tombstone|Total|Size)"
    empty = len(kv("k", 0))
    for total in (1023, 1024, 1025, 1075, 1076, 1126, 10188, 10240, 102400, 1048575, 1048576, 1100000, 1572864, 10485760):
        # one record type that the base does not hold: 4000 free slots of type 6 would do too, KVS needs the base's own bytes
        go(f"records of {total} bytes in all", archive(stripped(base), kv("k", total - empty)), keep=rows)
    # the first record counts the 12 bytes in front of it too
    for order in ((2, 5, 4), (5, 4, 2), (4, 5, 2), (2, 4, 5)):
        go(f"equal sizes, the types in the order {order}", archive(stripped(base), b"".join(bytes([t]) + kv("k", 100 - (0 if i else 12))[1:] for i, t in enumerate(order))), keep=rb"^ *(Type|KVS|Tombstone|ACL|Total|Size)")
        go(f"equal sizes, the keys {'d a c b' if order[0] == 2 else 'b c a d'}", archive(stripped(base), b"".join(kv(k, 100 - (0 if i else 12)) for i, k in enumerate("dacb" if order[0] == 2 else "bcad"))), "-kvdetails", keep=rb"^ *(Key|[abcd] )")
    for t in (4, 34, 37, 41, 43, 44, 63, 64, 127, 128, 255):
        go(f"a record of type {t}", archive(stripped(base), bytes([t]) + msgpack({"Key": "k"})))
    keys = b"".join(kv(k, n) for k, n in (("a/b/c", 10), ("a/b/d", 20), ("a/x", 30), ("b", 40), ("c/", 50), ("/lead/x", 60), ("a/b", 5), ("z/y/x/w", 70)))
    data = archive(stripped(base), keys)
    for f in ([], ["-kvdepth=1"], ["-kvdepth=3"], ["-kvdepth=0"], ["-kvdepth=-1"], ["-kvfilter=a/"], ["-kvfilter=a"], ["-kvfilter=nosuch"], ["-kvfilter=a/", "-kvdepth=3"], ["-format=json"], ["-format=json", "-kvfilter=a/"], ["-format=json", "-kvfilter=nosuch"]):
        go("details", data, "-kvdetails", *f)
    go("-kvfilter alone", data, "-kvfilter=a/")
    go("-format=json alone", data, "-format=json")
    n = len(base)
    for title, x in (("cut in the middle", base[:n // 2]), ("cut by one byte", base[:-1]), ("cut after 10 bytes", base[:10]), ("a wrong checksum", archive(base, flip=True)), ("whole, packed by us", archive(base)), ("the tar padded to 10240 bytes", archive(base, padded=True)), ("bytes behind the end", base + b"xx"), ("an empty file", b""),
                     ("a record that ends too early", archive(stripped(base), kv("k", 100)[:-5])), ("gzip of something else", gzip.compress(b"hello")), ("no state.bin", without(base, "state.bin")), ("no SHA256SUMS", without(base, "SHA256SUMS")), ("no meta.json", without(base, "meta.json"))):
        go(title, x)
    c.run("two files", Run("snapshot", "inspect", f"{W}/i.snap", f"{W}/i.snap", direct="x").wait(), http=False)
    c.run("a directory", Run("snapshot", "inspect", W, direct="x").wait(), http=False)
    c.save()


def without(data, name):
    return tar(False, [(n, x) for n, x in parts(data).items() if n != name])


def stripped(data):
    """The snapshot with its header alone: no records. The header is a map of one key and a small number."""
    p = parts(data)
    head = re.match(rb"\x81\xa9LastIndex(?:[\x00-\x7f]|\xcc.|\xcd..|\xce....)", p["state.bin"], re.S)[0]
    p["state.bin"] = head
    return tar(False, p.items())


def f16():
    """validate."""
    c = Case("f16-validate")

    def go(title, files, *flags):
        d = snap_dir("cfg")
        for n, x in files.items():
            write(f"cfg/{n}", x)
        c.add(f"{title}: files", "\n".join(f"{n}: {x}" for n, x in files.items()) or "none")
        c.run(title, Run("validate", *flags, *[f"{d}/{n}" for n in files], direct="x").wait(), http=False)
    one = lambda title, text, *flags: go(title, {"a.hcl": text}, *flags)
    srv = 'server = true\ndata_dir = "/tmp/x"\n'
    one("only data_dir", 'data_dir = "/tmp/x"')
    one("a server without data_dir", "server = true")
    one("bootstrap_expect without server", 'data_dir = "/tmp/x"\nbootstrap_expect = 3')
    one("bootstrap_expect = 1", srv + "bootstrap_expect = 1")
    one("bootstrap_expect = 2", srv + "bootstrap_expect = 2")
    one("bootstrap and bootstrap_expect", srv + "bootstrap = true\nbootstrap_expect = 3")
    one("a warning, -quiet", srv + "bootstrap_expect = 2", "-quiet")
    one("a deprecated key", srv + "enable_acl_replication = true")
    one("deprecated ACL keys", srv + 'acl_datacenter = "dc1"\nacl_master_token = "x"')
    one("a warning and an error", srv + 'acl_datacenter = "dc1"\nbootstrap_expect = 2\nnode_name = "a b"\nadvertise_addr = "0.0.0.0"')
    one("two errors", srv + 'advertise_addr = "0.0.0.0"\nencrypt = "x"\nlog_level = "bogus"')
    one("two unknown keys", srv + "bogus = 1\nother { x = 1 }")
    one("two wrong types", srv + 'ports { http = "x" dns = "y" }')
    one("an unknown key and a wrong type", srv + 'bogus = 1\nports { http = "x" }')
    one("disable_coordinates", srv + "disable_coordinates = true")
    one("two ports that are the same", srv + "ports { http = 8500 dns = 8500 }")
    one("a port out of range", srv + "ports { http = 70000 }")
    one("a datacenter with a bad name", srv + 'datacenter = "a b"')
    one("a node name with a dot", srv + 'node_name = "a.b"')
    one("encrypt that is too short", srv + 'encrypt = "MTIzNA=="')
    one("a certificate that is not there", srv + 'tls { defaults { ca_file = "/nofile" cert_file = "/nofile" key_file = "/nofile" } }\nports { https = 8501 }')
    one("verify_incoming without a CA", srv + "tls { defaults { verify_incoming = true } }")
    one("a service with an error", srv + 'service { name = "" }')
    one("two services with one ID", srv + 'service { name = "a" }\nservice { name = "a" }')
    one("a key twice", srv + 'datacenter = "a"\ndatacenter = "b"')
    one("retry_join as a word", srv + 'retry_join = "10.0.0.1"')
    one("a duration without a unit", srv + 'dns_config { node_ttl = "5" }')
    one("a data_dir that is not there and cannot be", 'server = true\ndata_dir = "/dev/null/x"')
    one("a data_dir that is a file", f'server = true\ndata_dir = "{write("afile", "x")}"')
    one("bind_addr on another host", srv + 'bind_addr = "10.99.99.99"')
    one("an empty file", "")
    one("a wrong extension", "server = true")
    go("a file of an unknown extension", {"a.txt": "bogus = 1"})
    go("a file of an unknown extension beside a good one", {"a.txt": "bogus = 1", "b.hcl": 'data_dir = "/tmp/x"'})
    go("JSON", {"a.json": '{"data_dir":"/tmp/x","bogus":1}'})
    go("JSON with -config-format=hcl", {"a.json": '{"data_dir":"/tmp/x"}'}, "-config-format=hcl")
    go("a bad -config-format", {"a.json": '{"data_dir":"/tmp/x"}'}, "-config-format=yaml")
    go("two files, the error is in the merge", {"a.hcl": 'data_dir = "/tmp/x"\nbootstrap_expect = 3', "b.hcl": "server = false"})
    go("two files that make one server", {"a.hcl": "bootstrap_expect = 3", "b.hcl": 'server = true\ndata_dir = "/tmp/x"'})
    c.save()


STARTS = 12


def f17():
    """The catalog right after the start; the bytes of `kv export`; keys that a transaction takes."""
    c = Case("f17-catalog")
    c.mask.pinned = True
    seen = set()
    for i in range(STARTS):  # each from nothing: how long the first state lasts is a race
        if "s1" in AGENTS:
            AGENTS["s1"].kill()
            AGENTS.pop("s1").wait()
            shutil.rmtree("/tmp/data-s1")
        starter = threading.Thread(target=start_agents)
        starter.start()
        first = full = None
        while full is None or time.monotonic() < full + (10 if i == STARTS - 1 else 0):
            try:
                status, body = api("GET", "/v1/catalog/nodes", raw=True)
            except OSError:
                continue
            nodes = json.loads(body) if status == 200 else []
            if nodes:
                seen.add(c.mask(body))
                first = first or time.monotonic()
                if full is None and nodes[0]["TaggedAddresses"]:
                    full = time.monotonic()
        starter.join()
        c.time("from the first answer with a node to the first with tagged addresses", full - first)
    c.add(f"GET /v1/catalog/nodes: the different answers with a node, over {STARTS} starts from nothing and 10 s after the last, by length", "\n".join(sorted(seen, key=len)))
    api("PUT", "/v1/catalog/register", {"Node": "x", "Address": "192.0.2.1", "NodeMeta": {"consul-version": "2.1.1"}})
    c.run("the server, and a node registered without tagged addresses", Run("catalog", "nodes", "-detailed").wait())
    c.save()
    api("PUT", "/v1/catalog/deregister", {"Node": "x"})

    c = Case("f17-export")
    clean()
    keys = ["k<", "k>", "k&", "k\u2028", "k\u2029", 'k"', "k\\", "k\x01", "k\b", "k\t", "k\n", "k\f", "k\r", "k\x1f", "k\x7f", "k\u0080", "kü", "k\U0001f600", b"k\xff", "k/", "k'"]
    for k in keys:
        status, body = api("PUT", "/v1/kv/" + quote(k, safe="/"), b"v", raw=True)
        line = f"PUT {status} {body.strip()}"
        if status != 200:
            line += f", txn {api('PUT', '/v1/txn', [{'KV': {'Verb': 'set', 'Key': k, 'Value': 'dg=='}}], raw=True)[0]}"
        c.add(f"{ascii(k)}: set", line)
    index = lambda b: re.sub(rb'(Index"?[ :]+)\d+', rb"\1<n>", b)
    for args in (["export", ""], ["export", "k<"], ["get", "-detailed", "-recurse", "k"], ["get", "-keys", "k"], ["get", "-recurse", "k"]):
        r = Run("kv", *args).wait()
        c.add("consul kv " + " ".join(a or '""' for a in args) + f": exit {r.code}, stdout as bytes", repr(index(r.out)))
    api("PUT", "/v1/kv/value", b"a\tb\fc\vd\r")
    c.add(r"consul kv get -detailed value (a\tb\fc\vd\r): stdout as bytes", repr(index(Run("kv", "get", "-detailed", "value").wait().out)))
    api("DELETE", "/v1/kv/value")
    for path in ("/v1/kv/?keys", "/v1/kv/?recurse"):
        c.add(f"GET {path} as bytes", repr(index(api("GET", path, raw=True)[1].encode())))
    c.save()

    c = Case("f17-txn")
    clean()
    for k in (" lead", "trail ", " ", "\tlead", "x//y", "x//", "/lead", "//lead", "x/"):
        status, body = api("PUT", "/v1/txn", [{"KV": {"Verb": "set", "Key": k, "Value": "dg=="}}], raw=True)
        c.add(f"PUT /v1/txn, set {k!r}", f"{status} {body}")
        c.add(f"{k!r}: the store", api("GET", "/v1/kv/?keys", raw=True)[1])
        clean()
    c.save()


GROUPS = {f"f{n}": globals().get(f"f{n}") for n in range(4, 18)}

if __name__ == "__main__":
    more.OUT = sys.argv[1]
    for name in sys.argv[2:]:
        if GROUPS.get(name):  # f13 is part of f11: one cluster
            print(name, flush=True)
            GROUPS[name]()
            more.save_times()
