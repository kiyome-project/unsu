#!/usr/bin/env python3
"""A client for the RPC port's gRPC (first byte 0x08): sub.py HOST HEX... One connection for each HEX, a request message of
/subscribe.StateChangeSubscription/Subscribe; every message, header block and end is a JSON line, until stdin ends. Needs `hpack` from PyPI. Runs in
podman's network namespace."""
import json, socket, struct, sys, threading, time

import hpack
from lab import H2, emit

host, requests = sys.argv[1], sys.argv[2:]
frame = lambda typ, flags, sid, d=b"": struct.pack(">I", len(d))[1:] + bytes([typ, flags]) + struct.pack(">I", sid) + d


def one(i, message):
    s = socket.create_connection((host, 8300), 5)
    s.settimeout(None)
    head = hpack.Encoder().encode([(":method", "POST"), (":scheme", "http"), (":path", "/subscribe.StateChangeSubscription/Subscribe"), (":authority", "x"), ("content-type", "application/grpc"), ("te", "trailers")])
    s.sendall(b"\x08PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + frame(4, 0, 0, struct.pack(">HI", 4, 1 << 30)) + frame(8, 0, 0, struct.pack(">I", 1 << 30))
              + frame(1, 4, 1, head) + frame(0, 1, 1, b"\0" + struct.pack(">I", len(message)) + message))
    h2 = H2(lambda sid, what, v: emit({"i": i, "at": time.time(), "what": what, "value": v}), False)
    try:
        buf, seen = bytearray(), bytearray()
        while d := s.recv(65536):
            buf += d
            seen += d
            while len(seen) >= 9 and len(seen) >= 9 + (n := int.from_bytes(seen[:3], "big")):  # SETTINGS and PING want an answer
                if seen[3] in (4, 6) and not seen[4] & 1:
                    s.sendall(frame(seen[3], 1, 0, bytes(seen[9:9 + n]) if seen[3] == 6 else b""))
                del seen[:9 + n]
            h2.data(buf)
    except OSError as e:
        emit({"i": i, "at": time.time(), "what": "error", "value": str(e)})
    emit({"i": i, "at": time.time(), "what": "closed", "value": None})


for i, r in enumerate(requests):
    threading.Thread(target=one, args=(i, bytes.fromhex(r)), daemon=True).start()
sys.stdin.read()
