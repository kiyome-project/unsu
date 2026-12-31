#!/usr/bin/env python3
"""C1: each check type against targets that answer, refuse, hang and answer late (docs/protocol/checks.md 2 to 7). c1.py RUN, 3 minutes
One server agent with all checks at once, an interval of 5 s and a timeout of 2 s; target.py answers as the plan says."""
import sys, time

from bench import Bench, Lab, answer

IT = {"Interval": "5s", "Timeout": "2s"}
U = "http://{T}:8001/"
BIG = "".join(f"{i:07}\n" for i in range(1000))  # 8000 bytes that say where they are
UML = "x" + "\u00e4" * 4000
CODES = ("200 OK", "201 Created", "204 No Content", "206 Partial Content", "299 Odd", "300 Multiple Choices", "302 Found", "304 Not Modified", "400 Bad Request", "401 Unauthorized", "404 Not Found", "418 Teapot", "428 Precondition Required",
         "429 Too Many Requests", "430 Odd", "499 Odd", "500 Internal Server Error", "503 Service Unavailable", "600 Odd", "99 Odd")
HTTP = {f"code-{c.split()[0]}": ([answer(c, "" if c[0] in "23" and c[:3] in ("204", "304") else "body\n")], {}) for c in CODES} | {
    "empty": ([answer("200 OK")], {}), "no-reason": ([answer("200 ", "x")], {}), "own-reason": ([answer("200 Fine by me", "x")], {}), "big": ([answer("200 OK", BIG)], {}), "big-500": ([answer("500 Internal Server Error", BIG)], {}),
    "exact-4096": ([answer("200 OK", BIG[:4096])], {}), "one-more-4097": ([answer("200 OK", BIG[:4097])], {}), "output-max-10": ([answer("200 OK", BIG)], {"OutputMaxSize": 10}), "output-max-9000": ([answer("200 OK", BIG * 2)], {"OutputMaxSize": 9000}),
    "output-max-0": ([answer("200 OK", BIG)], {"OutputMaxSize": 0}), "umlauts": ([answer("200 OK", UML)], {}), "bytes": (["HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\na\xff\x00\xfeb"], {}), "chunked": (["HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n"], {}),
    "gzip": (["HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 4\r\n\r\nabcd"], {}), "late-1": ([1, answer("200 OK", "late")], {}), "late-3": ([3, answer("200 OK", "late")], {}), "silent": ([600], {}),
    "head-then-silent": (["HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nstart", 600], {}), "drip": (["HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\n"] + ["ab", 0.3] * 20, {}), "cut": (["HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nonly this", "CLOSE"], {}),
    "closes": (["CLOSE"], {}), "resets": (["RESET"], {}), "no-http": (["hello\r\n\r\n", "CLOSE"], {}), "http-1.0": (["HTTP/1.0 200 OK\r\n\r\nold", "CLOSE"], {}), "with-100": (["HTTP/1.1 100 Continue\r\n\r\n", answer("200 OK", "x")], {}),
    "redirect": ([answer("302 Found", "", "Location: /code-200")], {}), "redirect-off": ([answer("302 Found", "moved", "Location: /code-200")], {"DisableRedirects": True}), "redirect-500": ([answer("301 Moved Permanently", "", "Location: /code-500")], {}),
    "redirect-loop": ([answer("302 Found", "", "Location: /redirect-loop")], {}), "redirect-307": ([answer("307 Temporary Redirect", "", "Location: /seen-307")], {"Method": "POST", "Body": "again"}), "redirect-post": ([answer("302 Found", "", "Location: /seen-302")], {"Method": "POST", "Body": "again"}),
    "redirect-nowhere": ([answer("302 Found", "x")], {}), "redirect-closed": ([answer("302 Found", "", "Location: http://TARGET:8009/")], {}), "turns": ([[answer("200 OK", "one")], [answer("500 Internal Server Error", "two")], [answer("200 OK", "three")], ["CLOSE"], [answer("200 OK", "five")]], {}),
    "same-code-other-body": ([[answer("200 OK", f"beat {i}")] for i in range(9)], {}),
    "post": ([answer("200 OK", "x")], {"Method": "POST", "Body": "a body", "Header": {"Content-Type": ["text/x"], "X-Two": ["a", "b"], "User-Agent": ["mine"], "Accept": ["x/y"], "Host": ["other.test"]}}),
    "get-with-body": ([answer("200 OK", "x")], {"Body": "a body"}), "head": (["HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\n"], {"Method": "HEAD"}), "lower-put": ([answer("200 OK", "x")], {"Method": "put"}), "own-method": ([answer("200 OK", "x")], {"Method": "PURGE"}),
    "bad-method": ([answer("200 OK", "x")], {"Method": "A B"}), "small-header": ([answer("200 OK", "x")], {"Header": {"x-lower": ["a"], "host": ["small.test"], "connection": ["close"]}}), "bad-header": ([answer("200 OK", "x")], {"Header": {"a b": ["c"]}}),
    "empty-headers": ([answer("200 OK", "x")], {"Header": {"User-Agent": [""], "Accept": []}}), "query": ([answer("200 OK", "x")], {"HTTP": U + "query/a%20b/../c?x=1&y=a%2Fb#frag"}), "userinfo": ([answer("200 OK", "x")], {"HTTP": "http://me:unsu-test-key@{T}:8001/userinfo"}),
}
URLS = {"url-closed": "http://{T}:8009/x", "url-hangs": "http://{T}:8003/", "url-resets": "http://{T}:8005/", "url-rubbish": "http://{T}:8007/", "url-dropped": "http://{T}:8099/", "url-nobody": "http://NOBODY:80/", "url-no-name": "http://nope.invalid/", "url-no-scheme": "{T}:8001/x",
        "url-ftp": "ftp://{T}/x", "url-no-host": "http:///x", "url-bad": "http://[::1/x", "url-only-host": "http://{T}:8001", "url-tls-to-plain": "https://{T}:8001/x", "url-plain-to-tls": "http://{T}:8002/x"}
S = "https://{T}:8002/"
TLS = {"tls": {}, "tls-skip": {"TLSSkipVerify": True}, "tls-name": {"TLSServerName": "target.test"}, "tls-name-skip": {"TLSServerName": "wrong.test", "TLSSkipVerify": True}, "tls-name-wrong": {"TLSServerName": "wrong.test"}}
TCP = {"tcp-open": "{T}:8003", "tcp-closed": "{T}:8009", "tcp-closes": "{T}:8004", "tcp-resets": "{T}:8005", "tcp-banner": "{T}:8006", "tcp-dropped": "{T}:8099", "tcp-nobody": "NOBODY:80", "tcp-no-port": "{T}", "tcp-no-name": "nope.invalid:80", "tcp-bad-port": "{T}:x", "tcp-empty-port": "{T}:", "tcp-port-0": "{T}:0"}
UDP = {"udp-answers": [["hello"]], "udp-empty": [[""]], "udp-late-1": [[1, "late"]], "udp-late-3": [[3, "late"]], "udp-silent": [[0]], "udp-big": [[BIG]]}
GRPC = {"g-1": ["1"], "g-2": ["2"], "g-0": ["0"], "g-3": ["3"], "g-7": ["7"], "g-late-1": [1, "1"], "g-late-3": [3, "1"], "g-silent": [600], "g-5": ["5:not here"], "g-12": ["12:unimplemented here"], "g-14": ["14:away"], "g-ok-empty": ["0:"], "g-closes": ["CLOSE"], "": ["1"]}
G = "{T}:8010"
MORE = {"tls-to-h2": {"HTTP": "https://{T}:8011/x", "TLSSkipVerify": True}} | {name: {"GRPC": f"{G}/{name}"} for name in GRPC if name} | {
    "grpc-no-service": {"GRPC": G}, "grpc-slash": {"GRPC": G + "/"}, "grpc-two-slashes": {"GRPC": G + "/a/b"}, "grpc-closed": {"GRPC": "{T}:8009/x"}, "grpc-hangs": {"GRPC": "{T}:8003/x"}, "grpc-to-http": {"GRPC": "{T}:8001/x"}, "grpc-resets": {"GRPC": "{T}:8005/x"}, "grpc-dropped": {"GRPC": "{T}:8099/x"},
    "grpc-no-port": {"GRPC": "{T}"}, "grpc-tls": {"GRPC": "{T}:8011/g-1", "GRPCUseTLS": True}, "grpc-tls-skip": {"GRPC": "{T}:8011/g-1", "GRPCUseTLS": True, "TLSSkipVerify": True}, "grpc-tls-name": {"GRPC": "{T}:8011/g-1", "GRPCUseTLS": True, "TLSSkipVerify": True, "TLSServerName": "wrong.test"},
    "grpc-tls-no-alpn": {"GRPC": "{T}:8013/g-1", "GRPCUseTLS": True, "TLSSkipVerify": True}, "grpc-tls-to-plain": {"GRPC": "{T}:8010/g-1", "GRPCUseTLS": True, "TLSSkipVerify": True}, "grpc-plain-to-tls": {"GRPC": "{T}:8011/g-1"},
    "h2-plain": {"H2PING": G, "H2PingUseTLS": False}, "h2-default": {"H2PING": G}, "h2-tls": {"H2PING": "{T}:8011"}, "h2-tls-skip": {"H2PING": "{T}:8011", "TLSSkipVerify": True}, "h2-tls-no-alpn": {"H2PING": "{T}:8013", "TLSSkipVerify": True}, "h2-no-ack": {"H2PING": "{T}:8012", "H2PingUseTLS": False},
    "h2-hangs": {"H2PING": "{T}:8003", "H2PingUseTLS": False}, "h2-closed": {"H2PING": "{T}:8009", "H2PingUseTLS": False}, "h2-closes": {"H2PING": "{T}:8004", "H2PingUseTLS": False}, "h2-to-http": {"H2PING": "{T}:8001", "H2PingUseTLS": False}, "h2-dropped": {"H2PING": "{T}:8099", "H2PingUseTLS": False},
    "tcp-tls": {"TCP": "{T}:8011", "TCPUseTLS": True}, "tcp-tls-skip": {"TCP": "{T}:8011", "TCPUseTLS": True, "TLSSkipVerify": True}, "tcp-tls-name": {"TCP": "{T}:8011", "TCPUseTLS": True, "TLSSkipVerify": True, "TLSServerName": "wrong.test"}, "tcp-tls-to-plain": {"TCP": "{T}:8006", "TCPUseTLS": True, "TLSSkipVerify": True},
    "tcp-tls-hangs": {"TCP": "{T}:8003", "TCPUseTLS": True}, "tcp-tls-closed": {"TCP": "{T}:8009", "TCPUseTLS": True}, "udp-closed": {"UDP": "{T}:8009"}, "udp-no-port": {"UDP": "{T}"}, "udp-no-name": {"UDP": "nope.invalid:1"},
    "both-http-tcp": {"HTTP": U + "both-http-tcp", "TCP": "{T}:8009"}, "both-tcp-grpc": {"TCP": "{T}:8009", "GRPC": G}, "os-service": {"OSService": "sshd"}, "docker-refused": {"DockerContainerID": "abc", "ScriptArgs": ["true"]}}

with Lab("c1", 131, sys.argv[1]) as lab:
    fix = lambda s: [fix(x) if isinstance(x, list) else x.replace("TARGET", lab.p + "1") if isinstance(x, str) else x for x in s]
    many = lambda s: fix(s) if isinstance(s[0], list) else [fix(s)]
    http = {n: many(s) for n, (s, _) in HTTP.items()} | {n: [[answer("200 OK", "x")]] for n in ("seen-307", "seen-302", "both-http-tcp", *TLS)}
    lab.agent("s1", 11, "-bootstrap-expect=1", server=True)
    lab.ready("s1")
    b = Bench(lab, {"http": http, "grpc": {n: [s] for n, s in GRPC.items()}, "udp": UDP})
    b.drop("s1")
    b.watch("s1", every=0.1)
    todo = {n: {"HTTP": U + n} | d for n, (_, d) in HTTP.items()} | {n: {"HTTP": u} for n, u in URLS.items()} | {n: {"HTTP": S + n} | d for n, d in TLS.items()} | {n: {"TCP": a} for n, a in TCP.items()} | {
        n: {"UDP": "{T}:" + str(8021 + i)} for i, n in enumerate(UDP)} | MORE
    for n, d in todo.items():
        b.reg("s1", n, IT | {k: v.replace("NOBODY", lab.p + "99") if isinstance(v, str) else v for k, v in d.items()})
    time.sleep(40)
    for n in todo:
        b.report("s1", n)
    lab.say("## connections on ports that belong to no name")
    for port in (8003, 8004, 8006, 8011, 8012, 8013):
        for m in [m for m in b.requests if m.get("port") == port and m["what"] != "connection"][:8]:
            lab.say(f"      {m}"[:400])
    lab.say("## where the redirects led")
    for m in [*b.of("seen-307")[:1], *b.of("seen-302")[:1], *[m for m in b.of("code-200") if "Referer" in str(m["head"])][:1]]:
        lab.say(f"      {m['head']} {m['body']!r}")
    lab.logs("s1", r"(WARN|ERROR).*agent: (?!\[core)", 0)
