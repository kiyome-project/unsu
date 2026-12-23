#!/usr/bin/env python3
"""M4d task 1 probes (docs/protocol/rpc.md 9.19, 8.7). Black box, Python standard library, no unsu code.
Builds on fixtures/wire/rpc-port/rpc_probe.py and .../rpc-behaviour/m4c_probe.py (mounted beside it in /probe).

usage: m4d_probe.py HOST SCENARIO [ARGS...]
  raw METHOD=HEX...   one call per argument, each on a new yamux stream of one 0x04 connection: the header
                      {Seq, ServiceMethod} and then the body bytes HEX exactly as given (c0 is nil, 80 is {});
                      prints the request bytes, the reply header and body bytes, and the body with msgpack formats
  listen PORT         (HOST is the address to bind) accepts TCP; per connection prints the time, the peer, and
                      every byte received within 2 s (at most 64 KiB), then closes it
"""
import json
import socket
import sys
import threading
import time

sys.path.insert(0, "/probe")
from rpc_probe import Incomplete, Session, dec, enc  # noqa: E402
from m4c_probe import skip, typed  # noqa: E402


def raw(host, *specs):
    s = Session(host)
    for n, spec in enumerate(specs, 1):
        method, _, hexbody = spec.partition("=")
        sid, t = s.open(), time.monotonic()
        req = enc({"Seq": n, "ServiceMethod": method}) + bytes.fromhex(hexbody)
        s.send(sid, req)
        got = None
        with s.cv:
            while got is None and time.monotonic() - t < 20 and not s.closed:
                b = s.bufs.get(sid, bytearray())
                try:
                    i = skip(b, 0)
                    got = (bytes(b[:i]), bytes(b[i:skip(b, i)]))
                except Incomplete:
                    s.cv.wait(0.5)
        print(f"== {method} body {hexbody}", flush=True)
        print(f"request hex {req.hex()}")
        if got is None:
            print(f"no reply after {time.monotonic() - t:.3f} s; events {s.stream_end(sid)}", flush=True)
            continue
        print(f"reply after {time.monotonic() - t:.3f} s")
        print(f"reply header hex {got[0].hex()}")
        print(f"reply header {json.dumps(dec(got[0])[0])}")
        print(f"reply body hex {got[1].hex()}")
        print(f"reply body {json.dumps(dec(got[1])[0], sort_keys=True)}")
        print("reply body with msgpack formats:")
        print(json.dumps(typed(got[1])[0], indent=1), flush=True)
    s.close()


def listen(host, port):
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, int(port)))
    srv.listen(64)
    count = 0

    def one(c, peer, k):
        c.settimeout(0.2)
        data, end = b"", time.monotonic() + 2
        while time.monotonic() < end and len(data) < 65536:
            try:
                d = c.recv(65536)
            except socket.timeout:
                continue
            except OSError:
                break
            if not d:
                break
            data += d
        c.close()
        ts = time.strftime("%H:%M:%S", time.gmtime())
        print(f"{ts} conn {k} from {peer[0]}:{peer[1]} {len(data)} bytes: {data.hex()}", flush=True)

    print(f"listening on {host}:{port}", flush=True)
    while True:
        c, peer = srv.accept()
        count += 1
        threading.Thread(target=one, args=(c, peer, count), daemon=True).start()


if __name__ == "__main__":
    host, scen, *rest = sys.argv[1:]
    {"raw": raw, "listen": listen}[scen](host, *rest)
