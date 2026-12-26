#!/usr/bin/env python3
"""Shows every Catalog.Register request that names a service, every Session.Apply that creates one, and every other Session.* request, with the reply, on the 0x04 connections to port 8300 of the
container whose network namespace it shares (items w16, w19 and w20 of run.sh). Reads packets only (AF_PACKET); must run before the
other side connects, since yamux cannot be read from the middle. Python standard library."""
import json
import re
import socket
import struct
import sys

sys.path.insert(0, "/probe")
from rpc_probe import Incomplete, dec  # noqa: E402

flows = {}  # (src, sport, dst, dport) -> [next seq, bytes, segments that came early]
calls = {}  # (client, stream) -> requests without a reply yet
streams = {}  # (flow, stream) -> bytes


def values(buf):
    """The whole msgpack values at the start of buf, which are taken out."""
    out, i = [], 0
    while i < len(buf):
        try:
            v, i = dec(bytes(buf), i)
        except Incomplete:
            break
        out.append(v)
    del buf[:i]
    return out


def keep(d):
    """d without the fields that hold nothing."""
    return {k: v for k, v in ((k, keep(v) if isinstance(v, dict) else v) for k, v in d.items()) if v not in (None, "", 0, False, [], {})}


def value(flow, sid, v, state={}):
    """Header and body follow each other on a stream, in both directions."""
    key = (flow, sid)
    if key not in state:
        state[key] = v
        return
    header, client = state.pop(key), flow[:2] if flow[3] == 8300 else flow[2:]
    if flow[3] == 8300:
        calls.setdefault((client, sid), []).append((header["ServiceMethod"], v))
        return
    method, body = calls[client, sid].pop(0)
    if method == "Session.Apply" and body["Op"] == "create":
        print(f"from {client[0]}: {json.dumps(body['Session'], sort_keys=True)}; reply Error {json.dumps(header['Error'])}", flush=True)
    if method.startswith("Session.") and method != "Session.Apply":
        print(f"from {client[0]}: {method} {json.dumps(body, sort_keys=True)}; reply Error {json.dumps(header['Error'])}", flush=True)
    s = body.get("Service") if method == "Catalog.Register" else None
    if not s:
        return
    full = {**keep(body), "Service": {**keep(s), **{k: s[k] for k in ("Port", "Ports") if k in s}}}
    text = json.dumps(full, sort_keys=True)
    text = re.sub(r"(?!0{8})[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "<uuid>", text)
    print(f"from {client[0]}: {text}; reply Error {json.dumps(header['Error'])}", flush=True)


def stream_bytes(flow, buf):
    if len(buf) > 0 and flow[3] == 8300 and flow not in kind:
        kind[flow] = buf[0]
        del buf[:1]
    if kind.get(flow if flow[3] == 8300 else flow[2:] + flow[:2]) != 4:
        buf.clear()
        return
    while len(buf) >= 12:
        _, typ, _, sid, n = struct.unpack(">BBHII", buf[:12])
        size = 12 + (n if typ == 0 else 0)
        if len(buf) < size:
            break
        s = streams.setdefault((flow, sid), bytearray())
        s += buf[12:size]
        del buf[:size]
        for v in values(s):
            value(flow, sid, v)


kind = {}  # flow to 8300 -> its first byte
sock = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)
sock.bind(("eth0", 0))
print("tap ready", flush=True)
while True:
    p = sock.recv(1 << 18)
    if p[12:14] != b"\x08\x00" or p[23] != 6:
        continue
    ip = p[14:14 + struct.unpack(">H", p[16:18])[0]] if p[16:18] != b"\0\0" else p[14:]
    t = ip[(ip[0] & 15) * 4:]
    sport, dport, seq = struct.unpack(">HHI", t[:8])
    if 8300 not in (sport, dport):
        continue
    flow = (socket.inet_ntoa(ip[12:16]), sport, socket.inet_ntoa(ip[16:20]), dport)
    if t[13] & 2:  # SYN
        flows[flow] = [seq + 1 & 0xFFFFFFFF, bytearray(), {}]
        kind.pop(flow, None)
        continue
    data = t[(t[12] >> 4) * 4:]
    if not data or flow not in flows:
        continue
    f = flows[flow]
    f[2][seq] = data
    more = True
    while more:
        more = False
        for s in list(f[2]):
            off = f[0] - s & 0xFFFFFFFF
            if off < 1 << 31:  # not ahead of what was read
                d = f[2].pop(s)[off:]
                f[1] += d
                f[0] = f[0] + len(d) & 0xFFFFFFFF
                more = True
    stream_bytes(flow, f[1])
