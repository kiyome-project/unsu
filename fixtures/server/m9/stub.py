#!/usr/bin/env python3
"""The RPC port of a server that does not exist, for A7: stub.py HOST PORT NODE CASE. Reached through a member of fake.py that calls
itself a server. It answers a client agent's calls on 0x04 (docs/protocol/rpc.md 2 and 3) from its own small catalog of the node:
services `own-1` (as the agent has it), `foreign`, `foreign-2`; checks `serfHealth`, `foreign-check`. CASE says what goes wrong. It
prints every call. Runs in podman's network namespace."""
import json, os, socket, struct, sys, threading, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../../wire/rpc-port")
from rpc_probe import Incomplete, dec, enc  # noqa: E402

host, port, node, case = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
META = {"Index": 7, "LastContact": 0, "KnownLeader": True, "ConsistencyLevel": "leader", "NotModified": False, "Backend": 0, "ResultsFilteredByACLs": False}
count = {}


def service(i):
    return {"ID": i, "Service": i, "Tags": [], "Address": "", "Port": 0, "Meta": {}, "Weights": {"Passing": 1, "Warning": 1}, "EnableTagOverride": False, "CreateIndex": 5, "ModifyIndex": 5}


def check(i):
    return {"Node": node, "CheckID": i, "Name": i, "Status": "passing", "Notes": "", "Output": "", "ServiceID": "", "ServiceName": "", "CreateIndex": 5, "ModifyIndex": 5}


SERVICES = {"NodeServices": {"Node": {"Node": node, "Address": "192.0.2.1", "Datacenter": "dc1"}, "Services": [service(s) for s in ("own-1", "foreign", "foreign-2")]}, **META}
CHECKS = {"HealthChecks": [check(c) for c in ("serfHealth", "foreign-check")], **META}


def answer(method, body):
    """(error, reply), or None to close the connection."""
    n = count[method] = count.get(method, 0) + 1
    if method == "Catalog.NodeServiceList":
        if case == "services-error":
            return "No cluster leader", {}
        return "", ({"NodeServices": None, **META} if case == "node-unknown" else SERVICES)
    if method == "Health.NodeChecks":
        if case == "checks-close":
            return None
        return ("No cluster leader", {}) if case == "checks-error" else ("", {"HealthChecks": [], **META} if case == "node-unknown" else CHECKS)
    if method in ("Catalog.Register", "Catalog.Deregister"):
        what = (body.get("Service") or {}).get("ID") or body.get("ServiceID") or (body.get("Check") or {}).get("CheckID") or body.get("CheckID") or "the node"
        if case == "refuses-one" and what in ("own-2", "foreign"):
            return "rpc error: refused by the stub", {}
        if case == "refuses-all":
            return "rpc error: refused by the stub", {}
        if case == "close-at-second-write" and sum(count.get(m, 0) for m in ("Catalog.Register", "Catalog.Deregister")) == 2:
            return None
        return "", {}
    return ("", {}) if method in ("Status.Ping", "Coordinate.Update") else ("no such thing here", {})


def serve(c):
    buf, streams, heads = bytearray(), {}, {}
    send = lambda typ, flags, sid, n, data=b"": c.sendall(struct.pack(">BBHII", 0, typ, flags, sid, n) + data)
    try:
        if c.recv(1) != b"\x04":
            return
        while d := c.recv(65536):
            buf += d
            while len(buf) >= 12:
                _, typ, flags, sid, n = struct.unpack(">BBHII", buf[:12])
                size = 12 + (n if typ == 0 else 0)
                if len(buf) < size:
                    break
                data = bytes(buf[12:size])
                del buf[:size]
                if typ == 2:
                    if flags & 1:
                        send(2, 2, 0, n)
                    continue
                if flags & 1:
                    streams[sid] = bytearray()
                    send(1, 2, sid, 0)
                if data:
                    send(1, 0, sid, len(data))
                    streams[sid] += data
                while sid in streams and streams[sid]:
                    try:
                        v, i = dec(bytes(streams[sid]))
                    except Incomplete:
                        break
                    del streams[sid][:i]
                    if sid not in heads:
                        heads[sid] = v
                        continue
                    h = heads.pop(sid)
                    got = answer(h["ServiceMethod"], v)
                    if h["ServiceMethod"] not in ("Coordinate.Update", "Status.Ping", "Operator.FeatureGateGet"):
                        print(json.dumps({"at": time.time(), "method": h["ServiceMethod"], "body": v, "answer": "the connection is closed" if got is None else got[0] or "ok"}) + "\n", end="", flush=True)
                    if got is None:
                        return
                    msg = enc({"Error": got[0], "Seq": h["Seq"], "ServiceMethod": h["ServiceMethod"]}) + enc(got[1])
                    send(0, 0, sid, len(msg), msg)
                if flags & 12 and sid in streams:
                    del streams[sid]
    except OSError:
        pass
    finally:
        c.close()


if __name__ == "__main__":
    ls = socket.create_server((host, port))
    while True:
        threading.Thread(target=serve, args=(ls.accept()[0],), daemon=True).start()
