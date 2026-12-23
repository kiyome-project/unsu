#!/usr/bin/env python3
"""A node name that comes back with another node ID (docs/protocol/server.md 5.6). Black box against Consul 2.1.1, Python
standard library, no unsu code; builds on fixtures/wire/rpc-port/rpc_probe.py.

usage: m4d3_probe.py HOST register               the catalog cases, over HTTP and over RPC
       m4d3_probe.py HOST watch NODE SECONDS     print what members, catalog, health and Raft show for NODE, on change
In `watch`, the file /probe-stop/stop ends the run early. An ID is printed as ~ and its last three characters.
"""
from http.client import HTTPConnection
import json
import sys
import time

sys.path.insert(0, "/probe")
from rpc_probe import DC, Session, enc  # noqa: E402

HOST = sys.argv[1]


def now():
    t = time.time()
    return time.strftime("%H:%M:%S", time.gmtime(t)) + f".{int(t * 1000) % 1000:03d}"


def http(method, path, body=None):
    c = HTTPConnection(HOST, 8500, timeout=5)
    c.request(method, path, None if body is None else json.dumps(body).encode())
    r = c.getresponse()
    out = r.status, r.read().decode()
    c.close()
    return out


def get(path):
    st, tx = http("GET", path)
    return json.loads(tx) if st == 200 else f"HTTP {st} {tx.strip()[:120]}"


def short(i):
    return "~" + i[-3:] if i else "(none)"


def state(node):
    """One line: the catalog's view of one node."""
    c = get(f"/v1/catalog/node/{node}")
    if c is None:
        cat = "absent"
    elif isinstance(c, str):
        cat = c
    else:
        n = c["Node"]
        cat = f"ID {short(n['ID'])} addr {n['Address']} services [{', '.join(sorted(c['Services']))}]"
    h = get(f"/v1/health/node/{node}")
    checks = h if isinstance(h, str) else ", ".join(sorted(f"{x['CheckID']}={x['Status']}" for x in h))
    return f"catalog {node}: {cat}; checks [{checks}]"


# ---- register -------------------------------------------------------------------------------
def register():
    sess = Session(HOST)
    seq = [0]

    def write(path, body):
        if path == "http":
            st, tx = http("PUT", "/v1/catalog/register", body)
            return f"HTTP {st} {tx.strip()}"
        seq[0] += 1
        h, b, _ = sess.call(sess.open(), "Catalog.Register", enc({"Datacenter": DC, **body}), seq[0], timeout=10)
        if h is None:
            return "RPC no reply"
        return f"RPC Error {h['Error']!r}" if h.get("Error") else f"RPC ok {json.dumps(b)}"

    def uid(n):
        return f"00000000-0000-4000-8000-000000000{n:03d}"

    def check(cid, status, svc=""):
        return {"CheckID": cid, "Name": cid, "Status": status, "ServiceID": svc}

    serf_p, serf_c = check("serfHealth", "passing"), check("serfHealth", "critical")
    oth_p, oth_c = check("other", "passing"), check("other", "critical")
    svcchk = check("service:osvc", "passing", "osvc")
    # label, old node has an ID, old checks (besides the service osvc), checks sent by the new registration
    cases = [
        ("a  serfHealth passing", True, [serf_p, oth_p, svcchk], []),
        ("a2 serfHealth passing, other checks critical", True, [serf_p, oth_c], []),
        ("a3 serfHealth passing, the new request carries serfHealth passing", True, [serf_p], [serf_p]),
        ("a4 serfHealth warning", True, [check("serfHealth", "warning"), oth_p], []),
        ("b  serfHealth critical", True, [serf_c, oth_p, svcchk], []),
        ("b2 serfHealth critical, other check critical", True, [serf_c, oth_c, svcchk], []),
        ("c  no check at all", True, [], []),
        ("d1 another check only, passing", True, [oth_p, svcchk], []),
        ("d2 another check only, critical", True, [oth_c, svcchk], []),
        ("e1 old node without ID, no check", False, [], []),
        ("e2 old node without ID, serfHealth passing", False, [serf_p, oth_p, svcchk], []),
        ("e3 old node without ID, serfHealth critical", False, [serf_c, oth_p, svcchk], []),
    ]
    k = 100
    for path in ("http", "rpc"):
        for label, has_id, old, new in cases:
            k += 1
            node = f"{path}-{label.split()[0]}"
            print(f"\n## {now()} [{path}] {label}: node {node}")
            body = {"Node": node, "Address": "192.0.2.1", "Service": {"ID": "osvc", "Service": "osvc"}, "Checks": old}
            if has_id:
                body["ID"] = uid(k)
            print(f"old registered: {write(path, body)}")
            print(f"  {state(node)}")
            req = {"Node": node, "ID": uid(k + 400), "Address": "192.0.2.2"}
            if new:
                req["Checks"] = new
            print(f"{now()} new ID {short(uid(k + 400))}, address 192.0.2.2: {write(path, req)}")
            print(f"  {state(node)}")
        k += 1
        node = f"{path}-f"
        print(f"\n## {now()} [{path}] f  the new registration has no ID, old serfHealth passing: node {node}")
        print(f"old registered: {write(path, {'Node': node, 'ID': uid(k), 'Address': '192.0.2.1', 'Checks': [serf_p]})}")
        print(f"{now()} no ID, address 192.0.2.2: {write(path, {'Node': node, 'Address': '192.0.2.2'})}")
        print(f"  {state(node)}")
        # renaming: the same ID under a new name
        for label, old, addr in (
            ("r1 rename, serfHealth passing", [serf_p, oth_p, svcchk], "192.0.2.1"),
            ("r2 rename, serfHealth critical", [serf_c, oth_p, svcchk], "192.0.2.1"),
            ("r3 rename, no check", [], "192.0.2.1"),
            ("r4 rename, another check only, passing", [oth_p, svcchk], "192.0.2.1"),
            ("r5 rename to a new address, serfHealth critical", [serf_c, oth_p], "192.0.2.2"),
        ):
            k += 1
            old_name = f"{path}-{label.split()[0]}-old"
            new_name = old_name[:-3] + "new"
            print(f"\n## {now()} [{path}] {label}: ID {short(uid(k))}, {old_name} -> {new_name}")
            body = {"Node": old_name, "ID": uid(k), "Address": "192.0.2.1",
                    "Service": {"ID": "osvc", "Service": "osvc"}, "Checks": old}
            print(f"old registered: {write(path, body)}")
            print(f"  {state(old_name)}")
            print(f"{now()} same ID, new name, address {addr}: {write(path, {'Node': new_name, 'ID': uid(k), 'Address': addr})}")
            print(f"  {state(old_name)}")
            print(f"  {state(new_name)}")


# ---- watch ----------------------------------------------------------------------------------
STATUS = {0: "none", 1: "alive", 2: "leaving", 3: "left", 4: "failed"}


def view(node):
    try:
        m = [f"{x['Addr']} {STATUS.get(x['Status'], x['Status'])} id {short(x['Tags'].get('id'))}"
             for x in get("/v1/agent/members") if x["Name"] == node]
        out = {"members": f"members {node}: {'; '.join(m) or 'absent'}", "catalog": state(node)}
        r = get("/v1/operator/raft/configuration")
        out["raft"] = "raft " + (r if isinstance(r, str) else ", ".join(sorted(
            f"{s['Node']}{short(s['ID'])} {s['Address']} {'voter' if s['Voter'] else 'NONVOTER'}{' leader' if s['Leader'] else ''}"
            for s in r["Servers"])))
        return out
    except OSError as e:
        return {"error": f"poll failed: {e}"}


def watch(node, seconds):
    last, end = {}, time.time() + float(seconds)
    while time.time() < end:
        for k, v in view(node).items():
            if last.get(k) != v:
                last[k] = v
                print(f"{now()} {v}", flush=True)
        time.sleep(0.25)
    print(f"{now()} watch ends", flush=True)


if sys.argv[2] == "register":
    register()
else:
    watch(*sys.argv[3:])
