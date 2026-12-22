#!/usr/bin/env python3
"""M4c task 1 probes (docs/protocol/rpc.md section 9.10). Black box, Python standard library, no unsu code.
Builds on rpc_probe.py (mounted beside this file as /probe/rpc_probe.py).

usage: m4c_probe.py HOST SCENARIO [ARGS...]
  calls CALL...                    like rpc_probe.py calls, but prints the whole reply header and body
  snap OP STALE FILE [PAD]         one 0x05 request: OP 0 save (archive written to FILE; env HC=1 half-closes after
                                   the header) or 1 restore (FILE sent, then half-close); STALE 0/1 is AllowStale;
                                   PAD pads Token to make the header longer
  snaphdr SIZE...                  0x05 save requests whose header is exactly SIZE bytes (Token padded); no archive kept
  meta MODE CALL...                M4c-2 (g): like calls, but prints only Error and the query meta of each reply;
                                   MODE default | stale | consistent sets AllowStale / RequireConsistent
  sized METHOD JSON SIZE...        M4c-2 (i): one call per SIZE whose msgpack body is exactly SIZE bytes (the string
                                   "@fill" in JSON is padded with "x")
  conns C2S S2C [METHOD]           M4c-2 (g, m): decodes a recorded yamux msgpack-RPC connection (no network); lists
                                   the query meta of every reply, and dumps METHOD's replies with msgpack types
  In CALL JSON (calls, meta, sized) a key "-K" removes K from the body, and a string "@pad:N" is N bytes of "x".
  M4c-2b (task 20):
  CALL may also be sleep=SECONDS (a pause between calls); env FRESH=1 sends each call on a new stream
  (the probe gives no receive window back, so one stream holds at most 256 KiB of replies)
  block METHOD JSON MQT MIN [N]    rpc_probe.py's block (MIN=current takes the Index of a first call)
  firstleader HOST CALL...         polls Status.Leader on HOST every 0.1 s until it names a leader, then sends CALLs to it
  order CALL...                    like calls (a new stream per call), but prints Error, Index and the node names of the
                                   reply's Nodes / ServiceNodes / Coordinates list, in order
  typedcalls CALL...               like calls (a new stream per call), but prints the reply body with msgpack formats
  untilset FIELD CALL1 CALL2       sends CALL1, then CALL2 every 0.25 s (each on a new stream) until FIELD of its reply is
                                   not nil, or 20 s; prints the time of each change of the reply's Index and the end
  mkbad SRC OUTDIR                 writes the refused 0x05 archives of item r, built from the archive SRC, to OUTDIR
  snap: env SNAPDC (when not empty) sets the header's Datacenter; OP other than 0 sends FILE as a restore does
  (m4c-probes.sh passes HOLD, HC, SNAPDC and FRESH into the probe container; nothing else reaches it)
  stub UPSTREAM LISTEN FAIL [H2]   server stub for a client agent: relays msgpack-RPC to UPSTREAM:8300 but answers
                                   Operator.FeatureGateGet itself with the unknown-method error when FAIL is 1;
                                   any first byte other than 0x04 is piped through unchanged, except that with H2
                                   (HOST:PORT, task 31 item x) a 0x08 connection is piped without its first byte to
                                   m4c_h2stub.go there
"""
import json
import os
import re
import socket
import struct
import sys
import threading
import time

sys.path.insert(0, "/probe")
from rpc_probe import DC, Incomplete, Session, block, dec, enc, qopts  # noqa: E402


def short(v):  # long strings print as their length, so padded values stay readable
    if isinstance(v, str) and len(v) > 200:
        return f"<{len(v)} bytes>"
    if isinstance(v, dict):
        return {k: short(x) for k, x in v.items()}
    if isinstance(v, list):
        return [short(x) for x in v]
    return v


def full(v):
    return json.dumps(short(v), sort_keys=True)


def expand(v):
    if isinstance(v, str) and v.startswith("@pad:"):
        return "x" * int(v[5:])
    if isinstance(v, dict):
        return {k: expand(x) for k, x in v.items()}
    if isinstance(v, list):
        return [expand(x) for x in v]
    return v


def body_of(js, extra=None):
    body = qopts(expand(json.loads(js)) if js else {})
    body.update(extra or {})
    for k in [k for k in body if k.startswith("-")]:
        del body[k]
        body.pop(k[1:], None)
    return body


def calls(host, *specs):
    s = Session(host)
    sid = s.open()
    for n, spec in enumerate(specs, 1):
        method, _, js = spec.partition("=")
        if method == "sleep":
            time.sleep(float(js))
            print(f"(slept {js} s)", flush=True)
            continue
        if os.environ.get("FRESH") == "1" and n > 1:
            sid = s.open()
        body = body_of(js)
        h, b, dt = s.call(sid, method, body, n, timeout=40)
        print(f"{method} {js}: {dt:.3f} s; header {full(h)}; body {full(b)}", flush=True)
        if h is None or (isinstance(h, dict) and h.get("Error")):
            sid = s.open()  # an error reply of the RPC layer ends the stream (section 9.2); use a new one
    s.close()


def snap_header(stale, op, pad):
    return enc({"AllowStale": bool(stale), "Datacenter": os.environ.get("SNAPDC") or DC, "Op": op, "Token": "t" * pad})


def snap(host, op, stale, path, pad="0"):
    op, stale, pad = int(op), int(stale), int(pad)
    hdr = snap_header(stale, op, pad)
    t0 = time.monotonic()
    sock = socket.create_connection((host, 8300), timeout=10)
    sock.sendall(b"\x05" + hdr)
    if op != 0:
        data = open(path, "rb").read()
        sock.sendall(data)
    if op != 0 or os.environ.get("HC") == "1":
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
        else f"restore{'' if op == 1 else f' (Op {op})'} of {os.path.getsize(path)} bytes"
    print(f"{what} AllowStale={bool(stale)} header {len(hdr)} bytes: reply header after "
          f"{'-' if t_hdr is None else f'{t_hdr:.2f}'} s, {len(got)} bytes after it, {ended} after {dt:.2f} s; "
          f"archive starts {bytes(got[:3]).hex() or '-'}; reply {full(reply)}", flush=True)
    if reply is None and got:
        print(f"  undecoded bytes: {bytes(got).hex()}", flush=True)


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


META = ("Index", "KnownLeader", "LastContact", "ConsistencyLevel", "Backend", "NotModified")


def meta_line(h, b):
    err = h.get("Error") if isinstance(h, dict) else "(no reply)"
    if isinstance(b, dict) and "KnownLeader" in b:
        m = " ".join(f"{k}={json.dumps(b.get(k))}" for k in META)
    else:
        m = f"no query meta (body {type(b).__name__}{', keys ' + ','.join(sorted(b)) if isinstance(b, dict) else ''})"
    return f"Error {err!r}; {m}"


def meta(host, mode, *specs):
    extra = {"default": {}, "stale": {"AllowStale": True}, "consistent": {"RequireConsistent": True}}[mode]
    s = Session(host)
    sid = s.open()
    for n, spec in enumerate(specs, 1):
        method, _, js = spec.partition("=")
        h, b, dt = s.call(sid, method, body_of(js, extra), n, timeout=40)
        print(f"{mode} {method} {js}: {dt:.3f} s; {meta_line(h, b)}", flush=True)
        if h is None or (isinstance(h, dict) and h.get("Error")):
            sid = s.open()
    s.close()


def sized(host, method, js, *sizes):
    s = Session(host)
    sid = s.open()
    for n, size in enumerate(map(int, sizes), 1):
        def mk(k):
            return body_of(js.replace('"@fill"', json.dumps("x" * k)))
        k = max(0, size - len(enc(mk(0))) - 5)
        while len(enc(mk(k))) < size:
            k += 1
        body = enc(mk(k))
        h, b, dt = s.call(sid, method, body, n, timeout=40)
        print(f"{method} body {len(body)} bytes (wanted {size}; fill {k}): {dt:.3f} s; header {full(h)}; body {full(b)}",
              flush=True)
        if h is None or (isinstance(h, dict) and h.get("Error")):
            sid = s.open()
    s.close()


def typed(b, i=0):
    """Like dec, but every scalar becomes "<msgpack format> <value>", maps and arrays keep their shape."""
    c = b[i]
    if c <= 0x7F:
        return f"positive fixint {c}", i + 1
    if c >= 0xE0:
        return f"negative fixint {c - 256}", i + 1
    if 0xA0 <= c <= 0xBF or c in (0xD9, 0xDA, 0xDB, 0xC4, 0xC5, 0xC6):
        name = {0xD9: "str8", 0xDA: "str16 (raw16)", 0xDB: "str32 (raw32)", 0xC4: "bin8", 0xC5: "bin16",
                0xC6: "bin32"}.get(c, "fixstr")
        v, j = dec(b, i)
        if not v.isprintable():  # bytes, not text: show them as hex
            n = {0xD9: 1, 0xDA: 2, 0xDB: 4, 0xC4: 1, 0xC5: 2, 0xC6: 4}.get(c, 0)
            return f"{name} hex {bytes(b[i + 1 + n:j]).hex()} ({j - i - 1 - n} bytes)", j
        return f"{name} {json.dumps(v)}", j
    if 0x90 <= c <= 0x9F or c == 0xDC or 0x80 <= c <= 0x8F or c == 0xDE:
        is_map = 0x80 <= c <= 0x8F or c == 0xDE
        if c in (0xDC, 0xDE):
            n, j = struct.unpack(">H", b[i + 1:i + 3])[0], i + 3
        else:
            n, j = c & 0xF, i + 1
        if is_map:
            out = {}
            for _ in range(n):
                k, j = dec(b, j)
                out[k], j = typed(b, j)
            return {"(fmt)": "fixmap" if c != 0xDE else "map16", **out}, j
        out = ["(fmt) " + ("fixarray" if c != 0xDC else "array16")]
        for _ in range(n):
            x, j = typed(b, j)
            out.append(x)
        return out, j
    names = {0xC0: "nil", 0xC2: "false", 0xC3: "true", 0xCC: "uint8", 0xCD: "uint16", 0xCE: "uint32", 0xCF: "uint64",
             0xD0: "int8", 0xD1: "int16", 0xD2: "int32", 0xD3: "int64", 0xCA: "float32", 0xCB: "float64"}
    v, j = dec(b, i)
    return f"{names[c]} {json.dumps(v)}", j


def conns(_host, c2s, s2c, method=""):
    def streams(path, skip):
        b, out, i = open(path, "rb").read()[skip:], {}, 0
        while i + 12 <= len(b):
            _, typ, _, sid, ln = struct.unpack(">BBHII", b[i:i + 12])
            i += 12
            if typ == 0:
                out.setdefault(sid, bytearray()).extend(b[i:i + ln])
                i += ln
        return out

    def values(buf):  # (header, body, raw body bytes) pairs
        i, out = 0, []
        while i < len(buf):
            h, i = dec(buf, i)
            j = i
            v, i = dec(buf, i)
            out.append((h, v, bytes(buf[j:i])))
        return out

    req = {}
    for sid, buf in streams(c2s, 1).items():
        for h, v, _ in values(buf):
            req[h.get("Seq")] = (h.get("ServiceMethod"), v)
    rows = []
    for sid, buf in streams(s2c, 0).items():
        for h, v, raw in values(buf):
            rows.append((h.get("Seq"), h.get("ServiceMethod"), h.get("Error"), v, raw))
    for seq, m, err, v, raw in sorted(rows, key=lambda r: r[0]):
        r = req.get(seq, (None, {}))[1]
        mode = ",".join(k for k in ("AllowStale", "RequireConsistent") if isinstance(r, dict) and r.get(k)) or "default"
        print(f"Seq {seq} {m} (request {mode}): {meta_line({'Error': err}, v)}")
        if m == method:
            print(json.dumps(typed(raw)[0], indent=1))


def stub(_host, upstream, listen, fail, h2=""):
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
        elif first == b"\x08" and h2:
            host, port = h2.rsplit(":", 1)
            u = socket.create_connection((host, int(port)))
            log(f"conn {cn}: 0x08 piped to the h2 stub {h2}")
            threading.Thread(target=pipe, args=(c, u), daemon=True).start()
            threading.Thread(target=pipe, args=(u, c), daemon=True).start()
        else:
            u = socket.create_connection((upstream, 8300))
            u.sendall(first)
            threading.Thread(target=pipe, args=(c, u), daemon=True).start()
            threading.Thread(target=pipe, args=(u, c), daemon=True).start()


# ---- M4c-2b (task 20) ----------------------------------------------------------------------------
def firstleader(host, *specs):
    t0 = time.monotonic()
    while True:
        b = None
        try:
            s = Session(host)
            b = s.call(s.open(), "Status.Leader", qopts(), 1, timeout=2)[1]
            s.close()
        except OSError:
            pass
        if b:
            break
        time.sleep(0.1)
    print(f"Status.Leader on {host} named {b} after {time.monotonic() - t0:.2f} s of polling", flush=True)
    calls(b.rsplit(":", 1)[0], *specs)


def names(b):
    for k in ("Nodes", "ServiceNodes", "Coordinates"):
        if isinstance(b, dict) and isinstance(b.get(k), list):
            return [x["Node"].get("Node") if isinstance(x.get("Node"), dict) else x.get("Node") for x in b[k]]
    return None


def order(host, *specs):
    s = Session(host)
    for n, spec in enumerate(specs, 1):
        method, _, js = spec.partition("=")
        h, b, dt = s.call(s.open(), method, body_of(js), n, timeout=40)
        err = h.get("Error") if isinstance(h, dict) else "(no reply)"
        idx = b.get("Index") if isinstance(b, dict) else "-"
        print(f"{method} {js}: {dt:.3f} s; Error {err!r}; Index {idx}; nodes {json.dumps(names(b))}", flush=True)
    s.close()


def typedcalls(host, *specs):
    s = Session(host)
    for n, spec in enumerate(specs, 1):
        method, _, js = spec.partition("=")
        sid, t = s.open(), time.monotonic()
        s.send(sid, enc({"Seq": n, "ServiceMethod": method}) + enc(body_of(js)))
        raw = None
        with s.cv:
            while raw is None and time.monotonic() - t < 40 and not s.closed:
                b = s.bufs.get(sid, bytearray())
                try:
                    i = skip(b, 0)
                    raw = (bytes(b[:i]), bytes(b[i:skip(b, i)]))
                except Incomplete:
                    s.cv.wait(1)
        if raw is None:
            print(f"{method} {js}: no reply after {time.monotonic() - t:.3f} s", flush=True)
            continue
        print(f"{method} {js}: {time.monotonic() - t:.3f} s; header {full(dec(raw[0])[0])}; body with msgpack formats:")
        print(json.dumps(typed(raw[1])[0], indent=1), flush=True)
    s.close()


def untilset(host, field, first, then):
    s = Session(host)
    method, _, js = first.partition("=")
    h, b, dt = s.call(s.open(), method, body_of(js), 1, timeout=10)
    print(f"{method} {js}: {dt:.3f} s; header {full(h)}; body {full(b)}", flush=True)
    t0, last, n = time.monotonic(), None, 1
    method, _, js = then.partition("=")
    while True:
        n += 1
        h, b, _ = s.call(s.open(), method, body_of(js), n, timeout=10)
        el = time.monotonic() - t0
        idx = b.get("Index") if isinstance(b, dict) else None
        val = b.get(field) if isinstance(b, dict) else None
        if idx != last:
            print(f"{el:6.2f} s after the reply: {method} Index {idx}, {field} {'set' if val is not None else 'nil'}", flush=True)
            last = idx
        if val is not None or el > 20:
            print(f"{el:6.2f} s after the reply: {method} {js}: {'set' if val is not None else 'still nil, gave up'}; "
                  f"body {full(b)}", flush=True)
            break
        time.sleep(0.25)
    s.close()


def mkbad(_host, src, out):
    """Archives for item r: empty, 100 zero bytes, a gzip of 1 KiB that is no tar, SRC with one hex digit of the state.bin
    line of SHA256SUMS changed, SRC with a type-99 record (byte 0x63, value {}) after the last record of state.bin
    (meta.json Size and both sums made to match), SRC repacked unchanged (control for the repacking), and SRC repacked
    with tarfile's padding of the tar to a 10 KiB record."""
    import gzip
    import hashlib
    import io
    import tarfile
    open(f"{out}/r-empty.bin", "wb").close()
    open(f"{out}/r-zero100.bin", "wb").write(bytes(100))
    open(f"{out}/r-gzip-notar.bin", "wb").write(gzip.compress(b"x" * 1024))
    with tarfile.open(src, "r:gz") as t:
        members = [(m, t.extractfile(m).read()) for m in t.getmembers()]
    d = {m.name: data for m, data in members}

    def write(name, files):
        with tarfile.open(f"{out}/{name}", "w:gz", format=tarfile.USTAR_FORMAT) as t:
            for m, data in files:
                m.size = len(data)
                t.addfile(m, io.BytesIO(data))
        print(f"{name}: members {[m.name for m, _ in files]}", flush=True)

    write("r-padded.snap", members)  # tarfile pads the tar to a 10 KiB record
    tarfile.RECORDSIZE = tarfile.BLOCKSIZE  # from here on: no record padding, only the two end blocks
    write("r-repack.snap", members)
    lines = d["SHA256SUMS"].decode().splitlines(True)
    k = next(i for i, ln in enumerate(lines) if ln.rstrip().endswith("state.bin"))
    lines[k] = ("1" if lines[k][0] == "0" else "0") + lines[k][1:]
    print(f"r-badsum.snap: SHA256SUMS {''.join(lines)!r}")
    write("r-badsum.snap", [(m, "".join(lines).encode() if m.name == "SHA256SUMS" else x) for m, x in members])
    state = d["state.bin"] + b"\x63\x80"
    meta = re.sub(rb'"Size":\d+', b'"Size":%d' % len(state), d["meta.json"])
    sums = "".join(f"{hashlib.sha256(x).hexdigest()}  {nm}\n" for nm, x in (("meta.json", meta), ("state.bin", state)))
    new = {"meta.json": meta, "state.bin": state, "SHA256SUMS": sums.encode()}
    print(f"r-type99.snap: state.bin {len(d['state.bin'])} -> {len(state)} bytes, meta.json {meta.decode()!r}")
    write("r-type99.snap", [(m, new[m.name]) for m, _ in members])


if __name__ == "__main__":
    host, scen, *rest = sys.argv[1:]
    {"calls": calls, "snap": snap, "snaphdr": snaphdr, "stub": stub, "meta": meta, "sized": sized,
     "conns": conns, "block": block, "firstleader": firstleader, "order": order, "typedcalls": typedcalls,
     "mkbad": mkbad, "untilset": untilset}[scen](host, *rest)
