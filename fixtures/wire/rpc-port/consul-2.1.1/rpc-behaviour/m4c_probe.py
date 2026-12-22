#!/usr/bin/env python3
"""M4c task 1 probes (docs/protocol/rpc.md section 9.10). Black box, Python standard library, no unsu code.
Builds on rpc_probe.py (mounted beside this file as /probe/rpc_probe.py).

usage: m4c_probe.py HOST SCENARIO [ARGS...]
  calls CALL...                    like rpc_probe.py calls, but prints the whole reply header and body
  snap OP STALE FILE [PAD]         one 0x05 request: OP 0 save (archive written to FILE; env HC=1 half-closes after
                                   the header) or 1 restore (FILE sent, then half-close); STALE 0/1 is AllowStale;
                                   PAD pads Token to make the header longer
  snaphdr SIZE...                  0x05 save requests whose header is exactly SIZE bytes (Token padded); no archive kept
  stub UPSTREAM LISTEN FAIL        server stub for a client agent: relays msgpack-RPC to UPSTREAM:8300 but answers
                                   Operator.FeatureGateGet itself with the unknown-method error when FAIL is 1;
                                   any first byte other than 0x04 is piped through unchanged
"""
import json
import os
import socket
import struct
import sys
import threading
import time

sys.path.insert(0, "/probe")
from rpc_probe import DC, Incomplete, Session, dec, enc, qopts  # noqa: E402


def full(v):
    return json.dumps(v, sort_keys=True)


def calls(host, *specs):
    s = Session(host)
    sid = s.open()
    for n, spec in enumerate(specs, 1):
        method, _, js = spec.partition("=")
        body = qopts(json.loads(js) if js else {})
        h, b, dt = s.call(sid, method, body, n, timeout=40)
        print(f"{method} {js}: {dt:.3f} s; header {full(h)}; body {full(b)}", flush=True)
        if h is None or (isinstance(h, dict) and h.get("Error")):
            sid = s.open()  # an error reply of the RPC layer ends the stream (section 9.2); use a new one
    s.close()


def snap_header(stale, op, pad):
    return enc({"AllowStale": bool(stale), "Datacenter": DC, "Op": op, "Token": "t" * pad})


def snap(host, op, stale, path, pad="0"):
    op, stale, pad = int(op), int(stale), int(pad)
    hdr = snap_header(stale, op, pad)
    t0 = time.monotonic()
    sock = socket.create_connection((host, 8300), timeout=10)
    sock.sendall(b"\x05" + hdr)
    if op == 1:
        data = open(path, "rb").read()
        sock.sendall(data)
    if op == 1 or os.environ.get("HC") == "1":
        sock.shutdown(socket.SHUT_WR)
    sock.settimeout(float(os.environ.get("HOLD", 60)))
    got, t_hdr, ended, reply = bytearray(), None, "probe gave up (no close)", None
    try:
        while True:
            d = sock.recv(65536)
            if not d:
                ended = "server closed"
                break
            got += d
            if reply is None:
                try:
                    reply, n = dec(bytes(got))
                    t_hdr = time.monotonic() - t0
                    del got[:n]
                except Incomplete:
                    pass
    except socket.timeout:
        pass
    except OSError as e:
        ended = f"error {e.strerror or e}"
    dt = time.monotonic() - t0
    sock.close()
    if op == 0 and reply is not None and got:
        open(path, "wb").write(got)
    what = ("save" + (" (half-closed after the header)" if os.environ.get("HC") == "1" else "")) if op == 0 \
        else f"restore of {os.path.getsize(path)} bytes"
    print(f"{what} AllowStale={bool(stale)} header {len(hdr)} bytes: reply header after "
          f"{'-' if t_hdr is None else f'{t_hdr:.2f}'} s, {len(got)} bytes after it, {ended} after {dt:.2f} s; "
          f"archive starts {bytes(got[:3]).hex() or '-'}; reply {full(reply)}", flush=True)


def snaphdr(host, *sizes):
    for size in map(int, sizes):
        base = len(snap_header(0, 0, 0))
        pad = next(p for p in range(max(0, size - base - 8), size) if len(snap_header(0, 0, p)) >= size)
        n = len(snap_header(0, 0, pad))
        t0 = time.monotonic()
        sock = socket.create_connection((host, 8300), timeout=10)
        sock.sendall(b"\x05" + snap_header(0, 0, pad))
        sock.settimeout(20)
        got, ended = bytearray(), "probe gave up after 20 s"
        try:
            while True:
                d = sock.recv(65536)
                if not d:
                    ended = "server closed"
                    break
                got += d
        except socket.timeout:
            pass
        except ConnectionResetError:
            ended = "connection reset"
        try:
            reply = dec(bytes(got))[0]
        except (Incomplete, ValueError):
            reply = None
        print(f"save with a header of {n} bytes (Token {pad} bytes): {len(got)} bytes back, {ended} after "
              f"{time.monotonic() - t0:.2f} s; reply header {full(reply)}", flush=True)
        sock.close()


# ---- stub ------------------------------------------------------------------------------------
def skip(b, i):
    """Index after the msgpack value at b[i] (any type, ext included); raises Incomplete."""
    if i >= len(b):
        raise Incomplete
    c = b[i]
    i += 1
    if c < 0x80 or c >= 0xE0 or c in (0xC0, 0xC2, 0xC3):
        return i
    if 0xA0 <= c <= 0xBF:
        n = c & 0x1F
    elif 0x90 <= c <= 0x9F or 0x80 <= c <= 0x8F:
        n = (c & 0x0F) * (2 if c < 0x90 else 1)
        for _ in range(n):
            i = skip(b, i)
        return i
    elif c in (0xDC, 0xDD, 0xDE, 0xDF):
        w = 2 if c in (0xDC, 0xDE) else 4
        if i + w > len(b):
            raise Incomplete
        n = int.from_bytes(b[i:i + w], "big") * (2 if c >= 0xDE else 1)
        i += w
        for _ in range(n):
            i = skip(b, i)
        return i
    elif c in (0xCC, 0xD0):
        n = 1
    elif c in (0xCD, 0xD1):
        n = 2
    elif c in (0xCE, 0xD2, 0xCA):
        n = 4
    elif c in (0xCF, 0xD3, 0xCB):
        n = 8
    elif c in (0xD4, 0xD5, 0xD6, 0xD7, 0xD8):
        n = 1 + {0xD4: 1, 0xD5: 2, 0xD6: 4, 0xD7: 8, 0xD8: 16}[c]
    elif c in (0xD9, 0xDA, 0xDB, 0xC4, 0xC5, 0xC6, 0xC7, 0xC8, 0xC9):
        w = {0xD9: 1, 0xC4: 1, 0xC7: 1, 0xDA: 2, 0xC5: 2, 0xC8: 2, 0xDB: 4, 0xC6: 4, 0xC9: 4}[c]
        if i + w > len(b):
            raise Incomplete
        n = int.from_bytes(b[i:i + w], "big") + (1 if c >= 0xC7 and c <= 0xC9 else 0)
        i += w
    else:
        raise ValueError(f"byte {c:#x}")
    if i + n > len(b):
        raise Incomplete
    return i + n


T0 = time.monotonic()


def log(msg):
    print(f"{time.monotonic() - T0:8.2f} {msg}", flush=True)


def pipe(a, b):
    try:
        while True:
            d = a.recv(65536)
            if not d:
                break
            b.sendall(d)
    except OSError:
        pass
    finally:
        try:
            b.shutdown(socket.SHUT_WR)
        except OSError:
            pass


class Downstream:
    """yamux server side of one client connection. shortcut: no send-window accounting (replies here are small)."""

    def __init__(self, sock, upstream, fail, cn):
        self.sock, self.fail, self.cn = sock, fail, cn
        self.up = Session(upstream)
        self.lock = threading.Lock()
        self.cv = threading.Condition()
        self.bufs, self.ended = {}, set()

    def frame(self, typ, flags, sid, length, payload=b""):
        with self.lock:
            self.sock.sendall(struct.pack(">BBHII", 0, typ, flags, sid, length) + payload)

    def run(self):
        buf = b""
        while True:
            d = self.sock.recv(65536)
            if not d:
                log(f"conn {self.cn}: client closed")
                return
            buf += d
            while len(buf) >= 12:
                _, typ, flags, sid, length = struct.unpack(">BBHII", buf[:12])
                if typ == 0 and len(buf) < 12 + length:
                    break
                pay = buf[12:12 + length] if typ == 0 else b""
                buf = buf[12 + len(pay):]
                if flags & 1 and typ in (0, 1):
                    self.frame(1, 2, sid, 0)  # ACK the new stream
                    with self.cv:
                        self.bufs[sid] = bytearray()
                    threading.Thread(target=self.serve, args=(sid,), daemon=True).start()
                if typ == 0 and pay:
                    with self.cv:
                        self.bufs.setdefault(sid, bytearray()).extend(pay)
                        self.cv.notify_all()
                    self.frame(1, 0, sid, len(pay))  # give the credit back at once
                if typ == 2 and flags & 1:
                    self.frame(2, 2, 0, length)
                if typ == 3:
                    log(f"conn {self.cn}: GoAway {length}")
                if flags & 12:
                    with self.cv:
                        self.ended.add(sid)
                        self.cv.notify_all()

    def take(self, sid):
        """Raw bytes of the next header and body on a client stream, or None when the stream ended."""
        with self.cv:
            while True:
                b = self.bufs[sid]
                try:
                    n = skip(b, skip(b, 0))
                    raw = bytes(b[:n])
                    del b[:n]
                    return raw
                except Incomplete:
                    if sid in self.ended:
                        return None
                    self.cv.wait()

    def upstream_reply(self, usid):
        s = self.up
        with s.cv:
            while True:
                b = s.bufs.get(usid, bytearray())
                try:
                    n = skip(b, skip(b, 0))
                    raw = bytes(b[:n])
                    del b[:n]
                    return raw
                except Incomplete:
                    if s.closed or any(t.startswith(f"stream {usid} ") for _, t in s.events):
                        return None
                    s.cv.wait(1)

    def serve(self, sid):
        usid = None
        while True:
            raw = self.take(sid)
            if raw is None:
                self.frame(1, 4, sid, 0)
                return
            hdr = dec(raw)[0]
            method, seq = hdr.get("ServiceMethod"), hdr.get("Seq")
            body = dec(raw, skip(raw, 0))[0]
            extra = {k: body.get(k) for k in ("MinQueryIndex", "MaxQueryTime", "AllowStale")} if isinstance(body, dict) else {}
            if method == "Operator.FeatureGateGet" and self.fail:
                log(f"conn {self.cn} stream {sid} seq {seq} {method} {full(extra)}: answered by the stub with the unknown-method error")
                err = enc({"Error": f"rpc: can't find method {method}", "Seq": seq, "ServiceMethod": method}) + b"\x80"
                self.frame(0, 0, sid, len(err), err)
                self.frame(1, 4, sid, 0)  # a real server ends the stream after this error (rpc.md 9.2, kind 1)
                return
            t = time.monotonic()
            if usid is None:
                usid = self.up.open()
            self.up.send(usid, raw)
            rep = self.upstream_reply(usid)
            if rep is None:
                log(f"conn {self.cn} stream {sid} seq {seq} {method}: upstream ended the stream")
                self.frame(1, 4, sid, 0)
                return
            rh = dec(rep)[0]
            log(f"conn {self.cn} stream {sid} seq {seq} {method} {full(extra)}: relayed, {time.monotonic() - t:.2f} s, "
                f"Error {rh.get('Error')!r}")
            self.frame(0, 0, sid, len(rep), rep)


def stub(_host, upstream, listen, fail):
    ls = socket.socket()
    ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    ls.bind(("0.0.0.0", int(listen)))
    ls.listen(64)
    log(f"stub on :{listen}, upstream {upstream}:8300, FeatureGateGet {'refused' if fail == '1' else 'relayed'}")
    cn = 0
    while True:
        c, peer = ls.accept()
        cn += 1
        first = c.recv(1)
        log(f"conn {cn} from {peer[0]}: first byte {first.hex()}")
        if first == b"\x04":
            d = Downstream(c, upstream, fail == "1", cn)
            threading.Thread(target=d.run, daemon=True).start()
        else:
            u = socket.create_connection((upstream, 8300))
            u.sendall(first)
            threading.Thread(target=pipe, args=(c, u), daemon=True).start()
            threading.Thread(target=pipe, args=(u, c), daemon=True).start()


if __name__ == "__main__":
    host, scen, *rest = sys.argv[1:]
    {"calls": calls, "snap": snap, "snaphdr": snaphdr, "stub": stub}[scen](host, *rest)
