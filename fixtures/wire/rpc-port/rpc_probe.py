#!/usr/bin/env python3
"""Black-box msgpack-RPC and yamux probe for a Consul server's RPC port (docs/protocol/rpc.md section 9).

usage: rpc_probe.py HOST SCENARIO [ARGS...]     (no unsu code; hand-built bytes, Python standard library only)

Scenarios (each prints one line per observation, times in seconds from the start of the call):
  errors            error replies for bad ServiceMethod values and bad bodies; does the stream stay open
  calls CALL...     CALL = METHOD or METHOD=JSON-body (json object; QueryOptions keys welcome); one call each, timed
  block METHOD JSON MQT MIN [N]   N sequential blocking reads (MaxQueryTime MQT ns, MinQueryIndex MIN; MIN=current = use the reply's Index)
  restore SNAPSHOT MODE   snapshot restore: MODE halfclose | nohalfclose | truncated
"""
import json
import os
import queue
import socket
import struct
import sys
import threading
import time

DC = "unsu-ref"
ERRORS = os.environ.get("RPC_PROBE_ERRORS", "replace")  # surrogateescape keeps the bytes of a text that is none


# ---- minimal msgpack (old spec: raw strings, unsigned forms for non-negative ints) -------------
def enc(v):
    if v is None:
        return b"\xc0"
    if v is True:
        return b"\xc3"
    if v is False:
        return b"\xc2"
    if isinstance(v, int):
        if v < 0:
            return b"\xd3" + struct.pack(">q", v)
        if v < 128:
            return bytes([v])
        for code, fmt, lim in ((0xCC, ">B", 1 << 8), (0xCD, ">H", 1 << 16), (0xCE, ">I", 1 << 32)):
            if v < lim:
                return bytes([code]) + struct.pack(fmt, v)
        return b"\xcf" + struct.pack(">Q", v)
    if isinstance(v, float):
        return b"\xcb" + struct.pack(">d", v)
    if isinstance(v, (str, bytes)):
        b = v.encode("utf-8", "surrogateescape") if isinstance(v, str) else v
        if len(b) < 32:
            return bytes([0xA0 | len(b)]) + b
        if len(b) < 65536:
            return b"\xda" + struct.pack(">H", len(b)) + b
        return b"\xdb" + struct.pack(">I", len(b)) + b
    if isinstance(v, list):
        n = len(v)
        h = bytes([0x90 | n]) if n < 16 else b"\xdc" + struct.pack(">H", n)
        return h + b"".join(enc(x) for x in v)
    if isinstance(v, dict):
        n = len(v)
        h = bytes([0x80 | n]) if n < 16 else b"\xde" + struct.pack(">H", n)
        return h + b"".join(enc(k) + enc(x) for k, x in sorted(v.items()))
    raise TypeError(v)


class Incomplete(Exception):
    pass


def dec(b, i=0):
    """Returns (value, next index); raises Incomplete."""
    def need(n):
        if i + n > len(b):
            raise Incomplete
    need(1)
    c = b[i]
    i += 1
    if c < 0x80:
        return c, i
    if c >= 0xE0:
        return c - 256, i
    if 0xA0 <= c <= 0xBF:
        n = c & 0x1F
        need(n)
        return bytes(b[i:i + n]).decode("utf-8", ERRORS), i + n
    if 0x90 <= c <= 0x9F or c == 0xDC:
        if c == 0xDC:
            need(2)
            n = struct.unpack(">H", b[i:i + 2])[0]
            i += 2
        else:
            n = c & 0xF
        out = []
        for _ in range(n):
            x, i = dec(b, i)
            out.append(x)
        return out, i
    if 0x80 <= c <= 0x8F or c == 0xDE:
        if c == 0xDE:
            need(2)
            n = struct.unpack(">H", b[i:i + 2])[0]
            i += 2
        else:
            n = c & 0xF
        out = {}
        for _ in range(n):
            k, i = dec(b, i)
            x, i = dec(b, i)
            out[k] = x
        return out, i
    fixed = {0xC0: (0, lambda d: None), 0xC2: (0, lambda d: False), 0xC3: (0, lambda d: True),
             0xCC: (1, lambda d: d[0]), 0xCD: (2, lambda d: struct.unpack(">H", d)[0]),
             0xCE: (4, lambda d: struct.unpack(">I", d)[0]), 0xCF: (8, lambda d: struct.unpack(">Q", d)[0]),
             0xD0: (1, lambda d: struct.unpack(">b", d)[0]), 0xD1: (2, lambda d: struct.unpack(">h", d)[0]),
             0xD2: (4, lambda d: struct.unpack(">i", d)[0]), 0xD3: (8, lambda d: struct.unpack(">q", d)[0]),
             0xCA: (4, lambda d: struct.unpack(">f", d)[0]), 0xCB: (8, lambda d: struct.unpack(">d", d)[0])}
    if c in fixed:
        n, f = fixed[c]
        need(n)
        return f(bytes(b[i:i + n])), i + n
    if c in (0xDA, 0xDB, 0xD9, 0xC4, 0xC5, 0xC6):
        w = {0xD9: 1, 0xC4: 1, 0xDA: 2, 0xC5: 2, 0xDB: 4, 0xC6: 4}[c]
        need(w)
        n = int.from_bytes(b[i:i + w], "big")
        i += w
        need(n)
        return bytes(b[i:i + n]).decode("utf-8", ERRORS), i + n
    raise ValueError(f"unsupported msgpack byte {c:#x}")


# ---- yamux client ---------------------------------------------------------------------------
class Session:
    """One TCP connection, type byte 0x04, yamux. Stream ids 1, 3, 5, ..."""

    def __init__(self, host, port=8300, first=b"\x04"):
        self.t0 = time.monotonic()
        self.sock = socket.create_connection((host, port), timeout=10)
        self.sock.settimeout(None)
        self.lock = threading.Lock()
        self.bufs = {}
        self.events = []  # (time, text)
        self.next_id = 1
        self.closed = None
        self.credit = {}  # send window per stream (yamux initial window 262144)
        self.cv = threading.Condition()
        self.sock.sendall(first)
        threading.Thread(target=self._reader, daemon=True).start()

    def now(self):
        return time.monotonic() - self.t0

    def _note(self, text):
        with self.cv:
            self.events.append((self.now(), text))
            self.cv.notify_all()

    def _frame(self, typ, flags, sid, length, payload=b""):
        with self.lock:
            self.sock.sendall(struct.pack(">BBHII", 0, typ, flags, sid, length) + payload)

    def _reader(self):
        buf = b""
        try:
            while True:
                d = self.sock.recv(65536)
                if not d:
                    self.closed = "TCP closed by server (FIN)"
                    self._note(self.closed)
                    return
                buf += d
                while len(buf) >= 12:
                    _, typ, flags, sid, length = struct.unpack(">BBHII", buf[:12])
                    pay = b""
                    if typ == 0:
                        if len(buf) < 12 + length:
                            break
                        pay = buf[12:12 + length]
                        buf = buf[12 + length:]
                    else:
                        buf = buf[12:]
                    if typ == 0 and pay:
                        with self.cv:
                            self.bufs.setdefault(sid, bytearray()).extend(pay)
                            self.cv.notify_all()
                    if typ == 1:
                        with self.cv:
                            self.credit[sid] = self.credit.get(sid, 262144) + length
                            self.cv.notify_all()
                    if typ == 2 and flags & 1:  # ping: answer with ACK
                        self._frame(2, 2, 0, length)
                    if typ == 3:
                        self._note(f"GoAway code {length}")
                    if flags & 4:
                        self._note(f"stream {sid} FIN")
                    if flags & 8:
                        self._note(f"stream {sid} RST")
        except OSError as e:
            self.closed = f"TCP error: {e.strerror or e}"
            self._note(self.closed)

    def open(self):
        sid = self.next_id
        self.next_id += 2
        self._frame(1, 1, sid, 0)  # window update with SYN
        return sid

    def send(self, sid, data):
        while data:
            with self.cv:
                while self.credit.get(sid, 262144) <= 0 and not self.closed:
                    if any(t.startswith(f"stream {sid} ") for _, t in self.events):
                        return  # the server ended the stream: stop sending
                    self.cv.wait(1)
                n = min(len(data), self.credit.get(sid, 262144), 65536)
                self.credit[sid] = self.credit.get(sid, 262144) - n
            self._frame(0, 0, sid, n, data[:n])
            data = data[n:]

    def half_close(self, sid):
        self._frame(1, 4, sid, 0)  # window update with FIN

    def read_value(self, sid, timeout):
        """Next msgpack value from the stream, or None on timeout / stream end."""
        end = time.monotonic() + timeout
        with self.cv:
            while True:
                b = self.bufs.get(sid, bytearray())
                try:
                    v, n = dec(bytes(b))
                    del b[:n]
                    return v
                except Incomplete:
                    pass
                if self.closed or any(t.startswith(f"stream {sid} ") for _, t in self.events):
                    return None
                left = end - time.monotonic()
                if left <= 0:
                    return None
                self.cv.wait(left)

    def stream_end(self, sid):
        return [f"{t:.2f}s {x}" for t, x in self.events if x.startswith(f"stream {sid} ") or x.startswith(("Go", "TCP"))]

    def call(self, sid, method, body, seq, timeout=30, raw_header=None):
        t = time.monotonic()
        hdr = raw_header if raw_header is not None else enc({"Seq": seq, "ServiceMethod": method})
        self.send(sid, hdr + (body if isinstance(body, bytes) else enc(body)))
        h = self.read_value(sid, timeout)
        if h is None:
            return None, None, time.monotonic() - t
        b = self.read_value(sid, 5)
        return h, b, time.monotonic() - t

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def qopts(extra=None):
    d = {"Datacenter": DC, "Token": ""}
    d.update(extra or {})
    return d


def show(v, limit=300):
    s = json.dumps(v, sort_keys=True)
    return s if len(s) <= limit else s[:limit] + f"... ({len(s)} chars)"


# ---- scenarios -------------------------------------------------------------------------------
def errors(host):
    leader_body = qopts()
    cases = [
        ("unknown service", enc({"Seq": 1, "ServiceMethod": "Foo.Bar"}), leader_body),
        ("known service, unknown method", enc({"Seq": 1, "ServiceMethod": "Status.Nope"}), leader_body),
        ("known service, unknown method (KVS.Nope)", enc({"Seq": 1, "ServiceMethod": "KVS.Nope"}), leader_body),
        ("ServiceMethod without a dot", enc({"Seq": 1, "ServiceMethod": "StatusLeader"}), leader_body),
        ("ServiceMethod empty string", enc({"Seq": 1, "ServiceMethod": ""}), leader_body),
        ("ServiceMethod ends with a dot (Status.)", enc({"Seq": 1, "ServiceMethod": "Status."}), leader_body),
        ("ServiceMethod starts with a dot (.Leader)", enc({"Seq": 1, "ServiceMethod": ".Leader"}), leader_body),
        ("ServiceMethod two dots (Status.Leader.X)", enc({"Seq": 1, "ServiceMethod": "Status.Leader.X"}), leader_body),
        ("ServiceMethod lower case (status.leader)", enc({"Seq": 1, "ServiceMethod": "status.leader"}), leader_body),
        ("ServiceMethod missing from the header", enc({"Seq": 1}), leader_body),
        ("ServiceMethod is an integer", enc({"Seq": 1, "ServiceMethod": 7}), leader_body),
        ("ServiceMethod is nil", enc({"Seq": 1, "ServiceMethod": None}), leader_body),
        ("Seq missing from the header", enc({"ServiceMethod": "Status.Leader"}), leader_body),
        ("Seq is a string", enc({"Seq": "x", "ServiceMethod": "Status.Leader"}), leader_body),
        ("body is a string", enc({"Seq": 1, "ServiceMethod": "Status.Leader"}), enc("hello")),
        ("body is an integer", enc({"Seq": 1, "ServiceMethod": "Status.Leader"}), enc(5)),
        ("body is nil", enc({"Seq": 1, "ServiceMethod": "Status.Leader"}), enc(None)),
        ("body is an array", enc({"Seq": 1, "ServiceMethod": "Status.Leader"}), enc([1, 2])),
        ("body field of the wrong type (Datacenter: 5)", enc({"Seq": 1, "ServiceMethod": "Status.Leader"}), enc({"Datacenter": 5})),
        ("body truncated (map header says 4, one pair)", enc({"Seq": 1, "ServiceMethod": "Status.Leader"}), b"\x84" + enc("Datacenter") + enc(DC)),
        ("body is 0xc1 (never-used byte)", enc({"Seq": 1, "ServiceMethod": "Status.Leader"}), b"\xc1"),
        ("KVS.Get body with a wrong field type (Key: 5)", enc({"Seq": 1, "ServiceMethod": "KVS.Get"}), enc({"Datacenter": DC, "Key": 5})),
        ("header is not a map (a string)", enc("hello"), leader_body),
        ("header is an array", enc([1, 2]), leader_body),
        ("header is 0xc1", b"\xc1", leader_body),
        ("header is a map with nil key", b"\x81\xc0\xc0", leader_body),
    ]
    for label, hdr, body in cases:
        s = Session(host)
        sid = s.open()
        h, b, dt = s.call(sid, None, body, 1, timeout=8, raw_header=hdr)
        out = f"{label}: reply header {show(h)} body {show(b)} after {dt:.3f} s"
        if h is None:
            out += f"; no reply, stream/session events: {s.stream_end(sid)}"
        # does the stream stay open? send a valid call on the same stream, then on a new stream
        h2, b2, dt2 = s.call(sid, "Status.Leader", qopts(), 2, timeout=5)
        out += f"; next call on the same stream: {'answered ' + show(h2.get('Error') if isinstance(h2, dict) else h2) if h2 is not None else 'NO REPLY'}"
        if h2 is None:
            sid2 = s.open()
            h3, b3, _ = s.call(sid2, "Status.Leader", qopts(), 3, timeout=5)
            out += f"; on a new stream of the same session: {'answered' if h3 is not None else 'NO REPLY'}; events {s.stream_end(sid)}"
        print(out, flush=True)
        s.close()


def limits(host, *specs):
    """Sizes the server accepts: a long ServiceMethod, and a long Datacenter string in the body."""
    def one(label, hdr, body, wait=20):
        s = Session(host)
        sid = s.open()
        h, b, dt = s.call(sid, None, body, 1, timeout=wait, raw_header=hdr)
        h2, _, _ = s.call(sid, "Status.Leader", qopts(), 2, timeout=3)
        print(f"{label}: {dt:.3f} s; reply header {show(h, 160)}; body {show(b, 100)}; then Status.Leader on the same stream: "
              f"{'answered' if h2 is not None else 'no reply'}; events {s.stream_end(sid)}", flush=True)
        s.close()
    # specs: hN = ServiceMethod of N bytes; bN = Datacenter string of N bytes in the body
    for sp in specs or ["h100", "h400", "h500", "h1000", "h1048576", "b65536", "b4194304", "b16777216", "b67108864"]:
        n = int(sp[1:])
        if sp[0] == "h":
            one(f"header with ServiceMethod of {n} bytes (header {len(enc({'Seq': 1, 'ServiceMethod': 'S' * n}))} bytes)",
                enc({"Seq": 1, "ServiceMethod": "S" * n}), qopts())
        else:
            one(f"Status.Leader with Datacenter of {n} bytes", enc({"Seq": 1, "ServiceMethod": "Status.Leader"}), {"Datacenter": "d" * n, "Token": ""})


def slow(host):
    """Idle before the header, and a pause between header and body: when does the server give up."""
    for idle, gap in ((8, 0), (0, 3), (0, 4.5), (0, 6), (3, 3)):
        s = Session(host)
        sid = s.open()
        time.sleep(idle)
        t = time.monotonic()
        s.send(sid, enc({"Seq": 1, "ServiceMethod": "Status.Leader"}))
        time.sleep(gap)
        s.send(sid, enc(qopts()))
        h = s.read_value(sid, 15)
        b = s.read_value(sid, 1) if h else None
        print(f"idle {idle} s on the new stream, header, {gap} s pause, body: reply after {time.monotonic() - t:.2f} s from the header; "
              f"header {show(h, 120)} body {show(b, 60)}; events {s.stream_end(sid)}", flush=True)
        s.close()


def mix(host, key="mix"):
    """One session, three streams at once: a blocking default read (forwarded), writes, and plain reads."""
    s = Session(host)
    a, b, c = s.open(), s.open(), s.open()
    res = {}

    def blocker():
        h, body, dt = s.call(a, "KVS.Get", qopts({"Key": key + "/none", "MinQueryIndex": 1 << 40, "MaxQueryTime": 4_000_000_000}), 1, timeout=30)
        res["block"] = (dt, show(h, 60), body.get("Index") if isinstance(body, dict) else body)

    t = threading.Thread(target=blocker)
    t.start()
    time.sleep(0.5)
    out = []
    for i in range(3):
        h, body, dt = s.call(b, "KVS.Apply", qopts({"Op": "set", "DirEnt": {"Key": f"{key}/w{i}", "Value": "dg=="}}), 10 + i)
        out.append(f"write {i}: {dt:.3f} s Error={h.get('Error') if h else None!r}")
    for i in range(2):
        h, body, dt = s.call(c, "KVS.Get", qopts({"Key": f"{key}/w0"}), 20 + i)
        out.append(f"read {i}: {dt:.3f} s Error={h.get('Error') if h else None!r}")
    t.join()
    print("; ".join(out) + f"; blocking read on its own stream (stream {a}) while the writes ran on stream {b}: {res.get('block')}", flush=True)
    s.close()


def par(host, n="20", key="par"):
    """n sessions at once, one write each."""
    n = int(n)
    out = []

    def one(i):
        s = Session(host)
        sid = s.open()
        h, body, dt = s.call(sid, "KVS.Apply", qopts({"Op": "set", "DirEnt": {"Key": f"{key}/{i}", "Value": "dg=="}}), 1, timeout=30)
        out.append((dt, h.get("Error") if h else None))
        s.close()
    ts = [threading.Thread(target=one, args=(i,)) for i in range(n)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    print(f"{n} parallel sessions, one write each: max {max(d for d, _ in out):.3f} s; errors {sorted({e for _, e in out})}", flush=True)


def calls(host, *specs):
    s = Session(host)
    sid = s.open()
    for n, spec in enumerate(specs, 1):
        method, _, js = spec.partition("=")
        body = qopts(json.loads(js) if js else {})
        h, b, dt = s.call(sid, method, body, n, timeout=40)
        print(f"{method} {js}: {dt:.3f} s; header {show(h, 120)}; body {show(b)}", flush=True)
        if h is None:
            print(f"  events: {s.stream_end(sid)}", flush=True)
    s.close()


def block(host, method, js, mqt, minidx, n=1):
    n = int(n)
    base = json.loads(js)
    for k in range(n):
        s = Session(host)
        sid = s.open()
        mi = minidx
        if minidx == "current":
            h, b, _ = s.call(sid, method, qopts(base), 1)
            mi = (b or {}).get("Index", 0) if isinstance(b, dict) else 0
        else:
            mi = int(minidx)
        body = qopts(dict(base, MinQueryIndex=mi, MaxQueryTime=int(mqt)))
        h, b, dt = s.call(sid, method, body, 2, timeout=int(int(mqt) / 1e9) + 900 if int(mqt) else 900)
        print(f"{method} MinQueryIndex={mi} MaxQueryTime={mqt}: {dt:.3f} s; Error={h.get('Error') if h else None!r}; "
              f"Index={b.get('Index') if isinstance(b, dict) else b!r}; NotModified={b.get('NotModified') if isinstance(b, dict) else '-'}; "
              f"KnownLeader={b.get('KnownLeader') if isinstance(b, dict) else '-'}; payload nil: "
              f"{[k for k, v in b.items() if v is None] if isinstance(b, dict) else '-'}; body {show(b, 120)}", flush=True)
        s.close()


def restore(host, snap, mode):
    data = open(snap, "rb").read()
    t0 = time.monotonic()
    sock = socket.create_connection((host, 8300), timeout=10)
    sock.settimeout(None)
    hdr = enc({"AllowStale": False, "Datacenter": DC, "Op": 1, "Token": ""})
    sock.sendall(b"\x05" + hdr)
    if mode == "truncated":
        sock.sendall(data[: len(data) // 2])
    else:
        sock.sendall(data)
    sent = time.monotonic() - t0
    if mode in ("halfclose", "truncated"):
        sock.shutdown(socket.SHUT_WR)
    sock.settimeout(float(__import__("os").environ.get("HOLD", 25)))
    got = bytearray()
    ended = "server still silent / open when the probe gave up"
    try:
        while True:
            d = sock.recv(65536)
            if not d:
                ended = "server closed"
                break
            got += d
            try:
                dec(bytes(got))
                ended = "reply complete (connection left open for 3 s more)"
                sock.settimeout(3)
            except Incomplete:
                pass
    except socket.timeout:
        pass
    except OSError as e:
        ended = f"error {e.strerror or e}"
    dt = time.monotonic() - t0
    v = None
    try:
        v, _ = dec(bytes(got))
    except Exception:
        pass
    print(f"restore {mode}: archive {len(data)} bytes (sent {len(data) if mode != 'truncated' else len(data) // 2}), "
          f"all sent after {sent:.3f} s; {len(got)} reply bytes after {dt:.2f} s; {ended}; reply {show(v)}", flush=True)


if __name__ == "__main__":
    host, scen, *rest = sys.argv[1:]
    {"errors": errors, "limits": limits, "slow": slow, "calls": calls, "mix": mix, "par": par, "block": block, "restore": restore}[scen](host, *rest)
