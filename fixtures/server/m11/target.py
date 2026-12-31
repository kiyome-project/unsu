#!/usr/bin/env python3
"""What the checks of M11 are pointed at: target.py HOST KEY CERT CA, plans as one line of JSON on stdin: {"http": {name: STEPS}, "grpc": ..., "udp": ...}.
STEPS are the answers to the first, second, ... request of that name, the last one goes on; an answer is a list of texts to send, seconds to wait,
"CLOSE" and "RESET". Every request goes to stdout as a line of JSON. Runs in podman's network namespace. Needs `hpack` from PyPI.
8001 HTTP, 8002 HTTPS (both by the first part of the path), 8003 takes connections and says nothing, 8004 closes them, 8005 resets them,
8006 sends a banner, 8007 answers rubbish, 8010 HTTP/2 with gRPC and PING, 8011 the same with TLS and ALPN, 8012 HTTP/2 that answers no PING,
8013 a second gRPC with TLS without ALPN, 8021 to 802n UDP by the order of the plan. 8009 is closed."""
import json, socket, ssl, struct, sys, threading, time

import hpack

host, key, cert, ca = sys.argv[1:5]
plan = json.loads(sys.stdin.readline())
count, lock = {}, threading.Lock()


def emit(**m):
    with lock:
        print(json.dumps({"at": time.time()} | m, default=repr), flush=True)


def steps(kind, name):
    with lock:
        n = count[kind, name] = count.get((kind, name), 0) + 1
    s = plan[kind].get(name)
    return s and s[min(n, len(s)) - 1]


def act(s, answer):
    """True if the connection is to stay."""
    for x in answer:
        if x == "CLOSE":
            return False
        if x == "RESET":
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            return False
        time.sleep(x) if isinstance(x, (int, float)) else s.sendall(x.encode("latin-1"))
    return True


def quietly(f):
    """An answer to somebody who has left is no error."""
    def run():
        try:
            f()
        except OSError:
            pass
    threading.Thread(target=run, daemon=True).start()


def http(s, conn, port, sni=None):
    buf = b""
    while True:
        while b"\r\n\r\n" not in buf:
            d = s.recv(65536)
            if not d:
                return emit(port=port, conn=conn, what="the agent closes")
            buf += d
        head, _, buf = buf.partition(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        n = next((int(l.split(":")[1]) for l in lines if l.lower().startswith("content-length:")), 0)
        while len(buf) < n:
            buf += s.recv(65536)
        body, buf = buf[:n], buf[n:]
        name = (lines[0].split(" ") + ["/"])[1].strip("/").split("/")[0].split("?")[0]
        emit(port=port, conn=conn, name=name, what="request", head=lines, body=body.decode("latin-1"), sni=sni)
        if not act(s, steps("http", name) or ["HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"]):
            return


def h2(s, conn, port, sni=None, ack=True):
    frame = lambda typ, flags, sid, d=b"": s.sendall(struct.pack(">I", len(d))[1:] + bytes([typ, flags]) + struct.pack(">I", sid) + d)
    dec, enc, buf, head = hpack.Decoder(), hpack.Encoder(), b"", {}
    frame(4, 0, 0)
    while d := s.recv(65536):
        buf += d
        if buf.startswith(b"PRI"):
            if len(buf) < 24:
                continue
            buf = buf[24:]
            emit(port=port, conn=conn, what="preface", sni=sni)
        while len(buf) >= 9 and len(buf) >= 9 + (n := int.from_bytes(buf[:3], "big")):
            typ, flags, sid, d, buf = buf[3], buf[4], int.from_bytes(buf[5:9], "big"), buf[9:9 + n], buf[9 + n:]
            if typ == 4 and not flags & 1:
                frame(4, 1, 0)
            elif typ == 6 and not flags & 1:
                emit(port=port, conn=conn, what="PING", data=d.hex())
                if ack:
                    frame(6, 1, 0, d)
            elif typ == 1:
                head[sid] = [f"{k}: {v}" for k, v in dec.decode(d)]
            elif typ == 0 and n >= 5:
                name = d[7:].decode() if n > 5 else ""
                emit(port=port, conn=conn, name=name, what="request", head=head.get(sid), body=d.hex(), sni=sni)

                def answer(sid=sid, name=name):
                    for x in steps("grpc", name) or ["5:unknown service"]:
                        if isinstance(x, (int, float)):
                            time.sleep(x)
                        elif x == "CLOSE":
                            s.shutdown(socket.SHUT_RDWR)
                        elif ":" in x:  # status and text
                            c, _, t = x.partition(":")
                            frame(1, 5, sid, enc.encode([(":status", "200"), ("content-type", "application/grpc"), ("grpc-status", c), ("grpc-message", t)]))
                        else:  # the number of HealthCheckResponse.status
                            m = b"" if x == "0" else bytes([8, int(x)])
                            frame(1, 4, sid, enc.encode([(":status", "200"), ("content-type", "application/grpc")]))
                            frame(0, 0, sid, b"\0" + struct.pack(">I", len(m)) + m)
                            frame(1, 5, sid, enc.encode([("grpc-status", "0")]))
                quietly(answer)
            elif typ in (3, 7):
                emit(port=port, conn=conn, what="RST_STREAM" if typ == 3 else "GOAWAY", data=d.hex())
    emit(port=port, conn=conn, what="the agent closes")


def quiet(s, conn, port):
    d = s.recv(65536)
    emit(port=port, conn=conn, what="request" if d else "the agent closes", body=d.hex()[:400])
    while d:
        if not (d := s.recv(65536)):
            emit(port=port, conn=conn, what="the agent closes")


def listen(port, serve, alpn=None, tls=False):
    ls = socket.create_server((host, port), backlog=200)

    def one(s, conn):
        try:
            emit(port=port, conn=conn, what="connection")
            args = ()
            if tls:
                sni = []
                c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                c.load_cert_chain(cert, key)
                c.load_verify_locations(ca)
                c.verify_mode = ssl.CERT_OPTIONAL
                if alpn:
                    c.set_alpn_protocols(alpn)
                c.sni_callback = lambda _s, n, _c: sni.append(n)
                s = c.wrap_socket(s, server_side=True)
                args = (f"{(sni or [None])[0]} {s.version()} ALPN {s.selected_alpn_protocol()}" + (f", shows a certificate {p['subject'][0][0][1]}" if (p := s.getpeercert()) else ""),)
            serve(s, conn, port, *args)
        except (OSError, ValueError) as e:
            emit(port=port, conn=conn, what=f"{type(e).__name__}: {getattr(e, 'reason', None) or e}")
        s.close()
    while True:
        s, a = ls.accept()
        threading.Thread(target=one, args=(s, a[1]), daemon=True).start()


def udp(port, name):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind((host, port))
    while True:
        d, a = s.recvfrom(65536)
        emit(port=port, conn=a[1], name=name, what="request", body=d.decode("latin-1"))

        def answer():
            for x in steps("udp", name):
                time.sleep(x) if isinstance(x, (int, float)) else s.sendto(x.encode(), a)
        quietly(answer)


def send(*what):
    return lambda s, conn, port: act(s, what) and quiet(s, conn, port)


for a in ((8001, http), (8002, http, ["http/1.1"], True), (8003, quiet), (8004, send("CLOSE")), (8005, send("RESET")), (8006, send("220 hello\r\n")), (8007, send("rubbish\r\n\r\n")),
          (8010, h2), (8011, h2, ["h2"], True), (8012, lambda s, c, p: h2(s, c, p, ack=False)), (8013, h2, None, True), *((8021 + i, None, n) for i, n in enumerate(plan["udp"]))):
    threading.Thread(target=(lambda a=a: udp(a[0], a[2]) if a[1] is None else listen(*a)), daemon=True).start()
time.sleep(0.5)
emit(what="ready")
sys.stdin.read()
