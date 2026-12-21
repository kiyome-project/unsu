#!/usr/bin/env python3
"""Decodes tapproxy logs: yamux frames and msgpack-RPC requests/replies with times.
usage: decode_tap.py FILE.log... ; prints one line per connection summary and (with -v) every frame"""
import struct
import sys
sys.path.insert(0, __import__("os").path.dirname(__file__))
from rpc_probe import dec, Incomplete  # noqa: E402

verbose = "-v" in sys.argv
for path in [a for a in sys.argv[1:] if a != "-v"]:
    chunks = []
    for line in open(path):
        p = line.split()
        if len(p) == 3:
            chunks.append((float(p[0]), p[1], bytes.fromhex(p[2])))
    if not chunks:
        continue
    first = chunks[0][2][:1]
    if first != b"\x04":
        print(f"{path}: first byte {first.hex()} (not yamux msgpack-RPC); {len(chunks)} chunks; last {chunks[-1][0]:.2f} s")
        continue
    bufs = {"c2s": bytearray(chunks[0][2][1:] if chunks[0][1] == "c2s" else b""), "s2c": bytearray()}
    if chunks[0][1] == "s2c":
        bufs["s2c"] = bytearray(chunks[0][2])
    ev = []  # (t, dir, stream, kind, detail)
    sbuf = {"c2s": {}, "s2c": {}}
    t_of = {}
    pos = {"c2s": 0, "s2c": 0}
    # re-run chunk by chunk so frame times are the arrival time of the chunk that completed the frame
    buf = {"c2s": bytearray(), "s2c": bytearray()}
    for i, (t, d, b) in enumerate(chunks):
        if i == 0 and d == "c2s":
            b = b[1:]
        buf[d].extend(b)
        while len(buf[d]) >= 12:
            _, typ, flags, sid, ln = struct.unpack(">BBHII", buf[d][:12])
            if typ == 0:
                if len(buf[d]) < 12 + ln:
                    break
                pay = bytes(buf[d][12:12 + ln])
                del buf[d][:12 + ln]
                sb = sbuf[d].setdefault(sid, bytearray())
                sb.extend(pay)
                while sb:
                    try:
                        v, n = dec(bytes(sb))
                    except Incomplete:
                        break
                    except ValueError:
                        sb.clear()
                        break
                    del sb[:n]
                    if isinstance(v, dict) and ("ServiceMethod" in v):
                        ev.append((t, d, sid, "msg", f"{v.get('ServiceMethod')} Seq={v.get('Seq')} Error={v.get('Error')!r}" if d == "s2c" else f"{v.get('ServiceMethod')} Seq={v.get('Seq')}"))
                    elif isinstance(v, dict) and d == "c2s" and verbose:
                        ev.append((t, d, sid, "body", f"MaxQueryTime={v.get('MaxQueryTime')} MinQueryIndex={v.get('MinQueryIndex')} AllowStale={v.get('AllowStale')} keys={len(v)}"))
            else:
                del buf[d][:12]
                ev.append((t, d, sid, ["data", "window", "ping", "goaway"][typ] + f" flags={flags}", f"len={ln}"))
    syn = sorted({sid for t, d, sid, k, _ in ev if d == "c2s" and k.startswith("window") and "flags=1" in k})
    reqs = [e for e in ev if e[1] == "c2s" and e[3] == "msg"]
    reps = [e for e in ev if e[1] == "s2c" and e[3] == "msg"]
    # concurrency: requests sent and not yet answered, by Seq order of events
    inflight = peak = 0
    for t, d, sid, k, det in sorted(ev):
        if k == "msg" and d == "c2s":
            inflight += 1
            peak = max(peak, inflight)
        elif k == "msg" and d == "s2c":
            inflight -= 1
    print(f"{path}: first byte {first.hex()}; streams opened (SYN) {len(syn)}; requests {len(reqs)}; replies {len(reps)}; peak requests without a reply {peak}; "
          f"first {chunks[0][0]:.2f} s last {chunks[-1][0]:.2f} s")
    if verbose:
        for t, d, sid, k, det in ev:
            print(f"  {t:8.4f} {d} stream {sid} {k} {det}")
