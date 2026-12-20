"""Minimal DNS client for the recordings: sends one query per line of a queries file and prints
JSON lines with the request/response bytes (hex) and a decoded form.
Usage: query.py HOST PORT QUERIES [REPEAT]
Query line: <name> <type> <udp|tcp> [edns] [rd0] [subset]   (subset: only recognised by normalise.py)
"""
import json, socket, struct, sys

TYPES = {"A": 1, "NS": 2, "CNAME": 5, "SOA": 6, "PTR": 12, "TXT": 16, "AAAA": 28, "SRV": 33, "OPT": 41, "ANY": 255}
NAMES = {v: k for k, v in TYPES.items()}
QID = 0x1234  # fixed transaction ID: the response echoes it, nothing to normalise


def enc_name(n):
    out = b""
    for lab in n.rstrip(".").split("."):
        if lab:
            out += bytes([len(lab)]) + lab.encode()
    return out + b"\0"


def build(name, qtype, edns, rd):
    flags = 0x0100 if rd else 0
    msg = struct.pack(">HHHHHH", QID, flags, 1, 0, 0, 1 if edns else 0)
    msg += enc_name(name) + struct.pack(">HH", TYPES[qtype], 1)
    if edns:
        msg += b"\0" + struct.pack(">HHIH", 41, 4096, 0, 0)
    return msg


def dec_name(b, off):
    labels, jumped, end = [], False, off
    while True:
        n = b[off]
        if n == 0:
            off += 1
            break
        if n & 0xC0 == 0xC0:
            ptr = ((n & 0x3F) << 8) | b[off + 1]
            if not jumped:
                end = off + 2
            jumped, off = True, ptr
            continue
        labels.append(b[off + 1:off + 1 + n].decode("latin-1"))
        off += 1 + n
    return ".".join(labels) + ".", (end if jumped else off)


def rdata(b, t, off, ln):
    if t == 1:
        return socket.inet_ntop(socket.AF_INET, b[off:off + 4])
    if t == 28:
        return socket.inet_ntop(socket.AF_INET6, b[off:off + 16])
    if t in (2, 5, 12):
        return dec_name(b, off)[0]
    if t == 33:
        p, w, port = struct.unpack(">HHH", b[off:off + 6])
        return {"priority": p, "weight": w, "port": port, "target": dec_name(b, off + 6)[0]}
    if t == 6:
        m, o = dec_name(b, off)
        r, o = dec_name(b, o)
        s, ref, ret, exp, mn = struct.unpack(">IIIII", b[o:o + 20])
        return {"mname": m, "rname": r, "serial": s, "refresh": ref, "retry": ret, "expire": exp, "minimum": mn}
    if t == 16:
        out, o = [], off
        while o < off + ln:
            out.append(b[o + 1:o + 1 + b[o]].decode("latin-1"))
            o += 1 + b[o]
        return out
    return b[off:off + ln].hex()


def decode(b):
    qid, fl, qd, an, ns, ar = struct.unpack(">HHHHHH", b[:12])
    d = {"id": qid, "qr": fl >> 15, "opcode": (fl >> 11) & 15, "aa": (fl >> 10) & 1, "tc": (fl >> 9) & 1,
         "rd": (fl >> 8) & 1, "ra": (fl >> 7) & 1, "z": (fl >> 6) & 1, "ad": (fl >> 5) & 1, "cd": (fl >> 4) & 1,
         "rcode": fl & 15}
    off = 12
    d["question"] = []
    for _ in range(qd):
        n, off = dec_name(b, off)
        t, c = struct.unpack(">HH", b[off:off + 4])
        off += 4
        d["question"].append({"name": n, "type": NAMES.get(t, t), "class": c})
    for sec, cnt in (("answer", an), ("authority", ns), ("additional", ar)):
        d[sec] = []
        for _ in range(cnt):
            n, off = dec_name(b, off)
            t, c, ttl, ln = struct.unpack(">HHIH", b[off:off + 10])
            off += 10
            rec = {"name": n, "type": NAMES.get(t, t), "class": c, "ttl": ttl, "rdata": rdata(b, t, off, ln)}
            if t == 41:
                rec = {"name": n, "type": "OPT", "udp_size": c, "ext_rcode_flags": ttl, "rdata": b[off:off + ln].hex()}
            d[sec].append(rec)
            off += ln
    return d


def exchange(host, port, proto, msg):
    if proto == "udp":
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(3)
        s.sendto(msg, (host, port))
        return s.recv(65535)
    s = socket.create_connection((host, port), timeout=3)
    s.sendall(struct.pack(">H", len(msg)) + msg)
    ln = struct.unpack(">H", s.recv(2))[0]
    data = b""
    while len(data) < ln:
        data += s.recv(ln - len(data))
    return data


def main():
    host, port, qfile = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    repeat = int(sys.argv[4]) if len(sys.argv) > 4 else 1
    for line in open(qfile):
        line = line.split("#")[0].split()
        if not line:
            continue
        name, qtype, proto = line[:3]
        msg = build(name, qtype, "edns" in line[3:], "rd0" not in line[3:])
        for i in range(repeat):
            try:
                resp = exchange(host, port, proto, msg)
                rec = {"query": " ".join(line), "request_hex": msg.hex(), "response_hex": resp.hex(), "decoded": decode(resp)}
            except Exception as e:  # a timeout is itself an observation
                rec = {"query": " ".join(line), "request_hex": msg.hex(), "error": type(e).__name__}
            print(json.dumps(rec, sort_keys=True))


main()
