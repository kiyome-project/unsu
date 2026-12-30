#!/usr/bin/env python3
"""The RPC ports of servers that do not exist, for B5: feed.py HOST PORT... 0x04 is answered by m9/stub.py; on 0x08 it answers
Subscribe for a key as CASES says, counting the tries of a key over all ports. A line of JSON for each request, PING, RST_STREAM and
GOAWAY of the agent. Reached through members of m9/fake.py. Needs `hpack` from PyPI. Runs in podman's network namespace."""
import os, socket, struct, sys, threading, time

host, ports = sys.argv[1], sys.argv[2:]
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../m9")
sys.argv = ["stub.py", host, "0", "nobody", "node-unknown"]
import hpack  # noqa: E402
import stub  # noqa: E402
from lab import emit, message, proto  # noqa: E402

MIB = 1 << 20
RESET = "subscription closed by server, client must reset state and resubscribe"
frame = lambda typ, flags, sid, d=b"": struct.pack(">I", len(d))[1:] + bytes([typ, flags]) + struct.pack(">I", sid) + d
end = lambda i: message((1, i), (2, 1))
forget = message((3, 1))


def instance(i, key, server, port, size=0, name="n1"):
    """An event with one instance; its address says which server sent it. size: of the whole message, filled up in the Output of its check."""
    at = message((1, i), (2, i))
    node = message((2, name), (3, f"192.0.2.{server}"), (4, "dc1"), (7, at))
    svc = message((2, "x"), (3, key), (7, port), (8, message((1, 1), (2, 1))), (11, message((7, b""), (8, b""), (10, b""), (13, b""))), (12, b""), (14, at), (16, b""))

    def build(n):
        check = message((1, name), (2, "c"), (3, "c"), (4, "passing"), (6, "o" * n), (7, "x"), (8, key), (10, b""), (11, at), (13, b""))
        return message((1, i), (10, message((2, message((1, node), (2, svc), (3, check))))))
    n = max(0, size - 200)
    while size and (d := size - len(build(n))):
        n += d
    return build(n)


def well(key, server, port=1, size=0):
    return [instance(10, key, server, port, size), end(10)]


# What a try gets: "close", a status, or a function that yields messages, seconds to wait, and a status to end with. After the last: well.
# A request with an index gets "forget all" first, but for the key not-reset.
def mixed(key, server):
    yield from well(key, server) + [2, 8]


def silent(key, server):
    yield 20
    yield from well(key, server)


def never(key, server):
    yield 10000


def forgets(key, server):
    yield from well(key, server) + [15, forget, 15, instance(30, key, server, 2), end(30)]


def forgets_lower(key, server):
    yield from well(key, server) + [15, forget, instance(5, key, server, 2), end(5)]


def one_index(key, server):
    yield from well(key, server) + [15, instance(20, key, server, 2), 10, instance(20, key, server, 3)]


def lower_index(key, server):
    yield from [instance(20, key, server, 1), end(20), 15, instance(15, key, server, 2)]


def halves(key, server):
    yield from [instance(10, key, server, 1), 10, instance(10, key, server, 2, name="n2"), end(10)]


def mute(key, server):
    yield from well(key, server) + ["mute"]


def big(size):
    return lambda key, server: iter(well(key, server, 1, size))


CASES = {f"close-{n}": ["close"] * n for n in (1, 5, 20, 60)} | {f"s{s}-{n}": [s] * n for s, ns in {2: (10,), 8: (1, 10, 60), 10: (1, 10), 12: (10,), 14: (1, 10, 60)}.items() for n in ns} | {
    "s12-idle": [12] * 10, "s12-9-ok-9": [12] * 9 + [mixed] + [12] * 9, "not-reset": [mixed], "silent": [silent], "never": [never], "forgets": [forgets], "forgets-lower": [forgets_lower],
    "one-index": [one_index], "lower-index": [lower_index], "halves": [halves], "mute": [mute], "cut": [],
    "1-mib": [big(MIB)] * 99, "4-mib": [big(4 * MIB)] * 99, "5-mib": [big(5 * MIB)] * 99, "8-mib": [big(8 * MIB)] * 99, "8-mib-1": [big(8 * MIB + 1)] * 99, "20-mib": [big(20 * MIB)] * 99}
tries, lock = {}, threading.Lock()


class Conn:
    def __init__(self, s, server):
        self.s, self.server, self.send, self.window = s, server, threading.Lock(), threading.Condition()
        self.initial, self.left, self.gone, self.enc, self.who = 65535, {0: 65535}, set(), hpack.Encoder(), s.getpeername()
        self.mute = False

    def put(self, *a):
        with self.send:
            self.s.sendall(frame(*a))

    def headers(self, sid, last, *h):
        with self.send:
            self.s.sendall(frame(1, 5 if last else 4, sid, self.enc.encode(list(h))))

    def data(self, sid, d):
        while d:
            with self.window:
                self.window.wait_for(lambda: sid in self.gone or min(self.left[0], self.left[sid]) > 0)
                if sid in self.gone:
                    return
                n = min(len(d), 16384, self.left[0], self.left[sid])
                self.left[0] -= n
                self.left[sid] -= n
            self.put(0, 0, sid, d[:n])
            d = d[n:]

    def answer(self, sid, raw):
        req = dict(proto(raw))
        key = dict(req[10])[1]
        with lock:
            n = tries[key] = tries.get(key, 0) + 1
        case = CASES[key.removeprefix("o-")]
        what = case[n - 1] if n <= len(case) else lambda key, server: iter(well(key, server))
        emit({"at": time.time(), "what": "try", "agent": self.who[0], "conn": self.who[1], "server": self.server, "key": key, "n": n, "index": req.get(4),
              "answer": "the connection is closed" if what == "close" else f"status {what}" if isinstance(what, int) else "messages"})
        if what == "close":
            self.s.shutdown(socket.SHUT_RDWR)
            return
        status = lambda s: [("grpc-status", str(s)), ("grpc-message", RESET if s == 10 else f"text of status {s}")]
        start = [(":status", "200"), ("content-type", "application/grpc")]
        if isinstance(what, int):
            return self.headers(sid, True, *start, *status(what))
        self.headers(sid, False, *start)
        if 4 in req and key != "not-reset":
            self.data(sid, b"\0" + struct.pack(">I", len(forget)) + forget)
        for x in what(key, self.server):
            if isinstance(x, bytes):
                self.data(sid, b"\0" + struct.pack(">I", len(x)) + x)
            elif x == "mute":
                self.mute = True  # from now on no PING is answered
            elif x in (8, 14):
                return self.headers(sid, True, *status(x))
            else:
                time.sleep(x)

    def run(self):
        s, buf, half = self.s, bytearray(), {}
        try:
            s.recv(1)
            self.put(4, 0, 0)
            while d := s.recv(65536):
                buf += d
                if buf.startswith(b"PRI"):
                    if len(buf) < 24:
                        continue
                    del buf[:24]
                while len(buf) >= 9 and len(buf) >= 9 + (n := int.from_bytes(buf[:3], "big")):
                    typ, flags, sid, d = buf[3], buf[4], int.from_bytes(buf[5:9], "big"), bytes(buf[9:9 + n])
                    del buf[:9 + n]
                    if typ == 4 and not flags & 1:
                        for i in range(0, n, 6):
                            k, v = struct.unpack(">HI", d[i:i + 6])
                            if k == 4:
                                self.initial = v
                        self.put(4, 1, 0)
                    elif typ == 6 and not flags & 1:
                        emit({"at": time.time(), "what": "PING", "agent": self.who[0], "conn": self.who[1], "server": self.server})
                        if not self.mute:
                            self.put(6, 1, 0, d)
                    elif typ == 8:
                        with self.window:
                            self.left[sid] = self.left.get(sid, self.initial) + int.from_bytes(d, "big")
                            self.window.notify_all()
                    elif typ == 1:
                        self.left.setdefault(sid, self.initial)
                    elif typ == 0 and n:
                        half[sid] = half.get(sid, b"") + d
                        if len(half[sid]) >= 5 + int.from_bytes(half[sid][1:5], "big"):
                            threading.Thread(target=self.safe, args=(sid, half.pop(sid)[5:]), daemon=True).start()
                    elif typ in (3, 7):
                        emit({"at": time.time(), "what": "RST_STREAM" if typ == 3 else "GOAWAY", "agent": self.who[0], "conn": self.who[1], "server": self.server, "stream": sid, "value": d.hex()})
                        with self.window:
                            self.gone.add(sid)
                            self.window.notify_all()
        except OSError:
            pass
        if self.mute:
            emit({"at": time.time(), "what": "the agent has closed the connection", "agent": self.who[0], "conn": self.who[1], "server": self.server})
        s.close()

    def safe(self, *a):
        try:
            self.answer(*a)
        except OSError:
            pass


def listen(server, port):
    ls = socket.create_server((host, int(port)))
    while True:
        s = ls.accept()[0]
        first = s.recv(1, socket.MSG_PEEK)
        threading.Thread(target=Conn(s, server).run if first == b"\x08" else lambda s=s: stub.serve(s), daemon=True).start()


assert len(instance(10, "k", 1, 1, 4 * MIB)) == 4 * MIB
for i, p in enumerate(ports):
    threading.Thread(target=listen, args=(i + 1, p), daemon=True).start()
sys.stdin.read()
