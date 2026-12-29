#!/usr/bin/env python3
"""Watches one server from its own network namespace: which gossip packets it sends (AF_PACKET), and what its
/v1/agent/members answers for WAN and LAN, asked every 50 ms. Prints lines `EPOCH NODE TEXT` when SECONDS_TO_RUN are over.
`tap.py merge T0 FILE...` puts the lines of several taps in the order of time, in seconds since T0. Standard library only."""
import collections
import http.client
import json
import os
import socket
import struct
import subprocess
import sys
import threading
import time

if sys.argv[1:2] == ["merge"]:
    t0 = float(sys.argv[2])
    lines = sorted((float(a), rest) for f in sys.argv[3:] for a, _, rest in (x.partition(" ") for x in open(f).read().splitlines()))
    print("\n".join(f"{t - t0:8.3f} {rest}" for t, rest in lines))
    sys.exit()

ME = socket.gethostbyname(socket.gethostname())
if not ME.startswith("10.92.79."):
    sys.exit(f"own address is {ME}")
NODE = "s" + ME[-1]
END = time.time() + int(os.environ["SECONDS_TO_RUN"])
GOSSIP = {8301, 8302, 9302}
out = []


def say(text, at=None):
    out.append(f"{at or time.time():.3f} {NODE} {text}")


def poll():
    """Prints an answer when it differs from the one before, without regard to the order; counts the orders."""
    last, orders, body = {}, {"wan": collections.Counter(), "lan": collections.Counter()}, {}
    while time.time() < END - 1:
        for pool, path in (("wan", "/v1/agent/members?wan=1"), ("lan", "/v1/agent/members")):
            try:
                c = http.client.HTTPConnection("127.0.0.1", 8500, timeout=5)
                c.request("GET", path)
                r = c.getresponse()
                body[pool] = r.read().decode()
                c.close()
            except OSError:
                continue
            try:
                rows = [f"{m['Name']}={m['Addr']}:{m['Port']}/{m['Status']}" for m in json.loads(body[pool]) or []]
                now = f"{r.status} " + (" ".join(sorted(rows)) or body[pool].strip())
                orders[pool][" ".join(x.split("=")[0] for x in rows)] += 1
            except ValueError:
                now = f"{r.status} {body[pool].strip()}"
            if last.get(pool) != now:
                last[pool] = now
                say(f"http {pool}: {now}")
        time.sleep(0.05)
    for pool in body:
        say(f"http {pool}, orders of the rows and how often: {dict(orders[pool])}")
        say(f"http {pool}, the last body: {body[pool]}")


def pushpull(data):
    """The header, nodes and join flag of a push/pull stream, by the decoder of the other gossip fixtures."""
    if not data:
        return "no data"
    open("/tmp/pp", "w").write(data.hex())
    r = subprocess.run([sys.executable, "-I", "/m7/decode-pushpull.py", "/tmp/pp"], capture_output=True, text=True)
    lines = r.stdout.splitlines()
    if r.returncode or not lines:
        return f"first byte {data[0]:#04x}, {len(data)} bytes"
    return lines[0] + " " + " ".join(f"{d['Name']}/{d['State']}" for d in map(eval, (x for x in lines if x.startswith("{'") and "'Name'" in x)))


threading.Thread(target=poll, daemon=True).start()
sock = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)
sock.bind(("eth0", 0))
sock.settimeout(0.5)
conns, udp = {}, {}  # (sport, dst, dport) -> [time of the SYN, seq, data out, seq back, data back, refused]; the same key -> [first time, count]
first8300 = collections.Counter()
while time.time() < END:
    try:
        p = sock.recv(1 << 18)
    except TimeoutError:
        continue
    now = time.time()
    if p[12:14] != b"\x08\x00":
        continue
    ip = p[14:14 + struct.unpack(">H", p[16:18])[0]] if p[16:18] != b"\0\0" else p[14:]
    src, dst, t = socket.inet_ntoa(ip[12:16]), socket.inet_ntoa(ip[16:20]), ip[(ip[0] & 15) * 4:]
    sport, dport = struct.unpack(">HH", t[:4])
    if ip[9] == 17 and dport in GOSSIP and src == ME:
        udp.setdefault((sport, dst, dport), [now, 0])[1] += 1
    if ip[9] != 6:
        continue
    seq, flags, data = struct.unpack(">I", t[4:8])[0], t[13], t[(t[12] >> 4) * 4:]
    if src == ME and dport in GOSSIP | {8300}:
        if flags & 0x12 == 2:
            conns.setdefault((sport, dst, dport), [now, seq + 1, {}, None, {}, False])
        elif (c := conns.get((sport, dst, dport))) and data:
            c[2][seq - c[1] & 0xFFFFFFFF] = data
    elif dst == ME and (c := conns.get((dport, src, sport))):
        if flags & 2:
            c[3] = seq + 1
        elif flags & 4 and c[3] is None:
            c[5] = True
        elif data and c[3] is not None:
            c[4][seq - c[3] & 0xFFFFFFFF] = data


def joined(parts):
    b = b""
    for off in sorted(parts):
        if off <= len(b):
            b = b[:off] + parts[off] if off + len(parts[off]) > len(b) else b
    return b


for (sport, dst, dport), (at, _, a, back, b, refused) in conns.items():
    a, b = joined(a), joined(b)
    if dport == 8300:
        first8300[f"{a[:1].hex() or 'nothing'} to {dst}"] += 1
        continue
    state = "refused" if refused else "no answer" if back is None else f"sent [{pushpull(a)}], got [{pushpull(b)}]"
    say(f"tcp to {dst}:{dport}: {state}", at)
for (sport, dst, dport), (at, n) in udp.items():
    say(f"udp from port {sport} to {dst}:{dport}: first of {n}", at)
say(f"tcp to port 8300, first byte of each connection: {dict(sorted(first8300.items()))}")
print("\n".join(out), flush=True)
time.sleep(600)  # its network namespace is the server's: run.sh ends both
