#!/usr/bin/env python3
"""The records of Consul snapshots (docs/protocol/snapshot.md 4), by name.
  records.py list SNAP          one line for each record, in the order of the file: type, name, the names of its fields
  records.py diff SNAP SNAP     which records are only in one of the two or differ, and in which fields
Values are shown only for fields that hold no secret (HIDE). Standard library only."""
import json
import os
import sys
import tarfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../wire/rpc-port"))
from rpc_probe import dec  # noqa: E402

TYPES = {0: "Register", 2: "KVS", 3: "Session", 5: "Tombstone", 6: "Coordinate", 7: "PreparedQuery", 9: "Autopilot", 13: "ConnectCA", 14: "ConnectCAProviderState",
         15: "ConnectCAConfig", 16: "Index", 17: "ACLToken", 19: "ACLPolicy", 22: "ConfigEntry", 23: "ACLRole", 25: "ACLBindingRule", 27: "ACLAuthMethod",
         29: "ChunkingState", 30: "FederationState", 31: "SystemMetadata"}
HIDE = {"SecretID", "PrivateKey", "SigningKey", "RootCert", "PEM", "Config", "Serialized"}


def name(t, v):
    if t == 0:
        s, c = v.get("Service"), v.get("Check")
        return v["Node"] + (f" service {s['ID']}" if s else f" check {c['CheckID']}" if c else "")
    if t == 6:
        return v[0]["Node"]
    if t in (17, 25):
        return v["Description"]
    for k in ("Name", "Key"):
        if t not in (13, 14, 15, 29) and isinstance(v, dict) and v.get(k):
            return v[k]
    return ""


def read(path):
    with tarfile.open(path) as t:
        b = t.extractfile("state.bin").read()
    header, i = dec(b)
    out = []
    while i < len(b):
        t = b[i]
        v, i = dec(b, i + 1)
        out.append((TYPES.get(t, str(t)), name(t, v), v))
    return header, out


def flat(v, at=""):
    if isinstance(v, dict) and v:
        for k, x in v.items():
            yield from flat(x, f"{at}.{k}" if at else str(k))
    elif isinstance(v, list) and v:
        for n, x in enumerate(v):
            yield from flat(x, f"{at}[{n}]")
    else:
        yield at, v


def show(rec, at, v):
    return "(not shown)" if rec == ("SystemMetadata", "server-management-token") and at == "Value" or v and set(at.replace("[", ".").split(".")) & HIDE else json.dumps(v, default=repr)


if sys.argv[1] == "list":
    header, records = read(sys.argv[2])
    print("header", header)
    for t, n, v in records:
        print(f"{t} {n!r}: {' '.join(sorted(v)) if isinstance(v, dict) else type(v).__name__}")
else:
    (h1, a), (h2, b) = read(sys.argv[2]), read(sys.argv[3])
    a, b = ({(t, n): dict(flat(v)) for t, n, v in x} for x in (a, b))
    print(f"header {h1} -> {h2}; {len(a)} records -> {len(b)}")
    for k in sorted(a.keys() | b.keys()):
        if k not in b:
            print(f"gone   {k[0]} {k[1]!r}")
        elif k not in a:
            print(f"new    {k[0]} {k[1]!r}")
        elif a[k] != b[k]:
            d = [f for f in sorted(a[k].keys() | b[k].keys()) if a[k].get(f, "(no field)") != b[k].get(f, "(no field)")]
            print(f"changed {k[0]} {k[1]!r}: " + (f"{len(d)} numbers of Coord" if k[0] == "Coordinate" else "; ".join(f"{f} {show(k, f, a[k].get(f, '(no field)'))} -> {show(k, f, b[k].get(f, '(no field)'))}" for f in d)))
