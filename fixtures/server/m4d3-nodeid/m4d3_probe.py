#!/usr/bin/env python3
"""A node name that comes back with another node ID (docs/protocol/server.md 5.6). Black box against Consul 2.1.1, Python
standard library, no unsu code; builds on fixtures/wire/rpc-port/rpc_probe.py.

usage: m4d3_probe.py HOST names                  node names in mixed case: archive records and list orders (snapshot.md 6)
       m4d3_probe.py HOST register               the catalog cases, over HTTP and over RPC
       m4d3_probe.py HOST extra                  further catalog cases over HTTP (and txn), sessions, coordinates
       m4d3_probe.py HOST watch NODE SECONDS     print what members, catalog, health and Raft show for NODE, on change
An ID is printed as ~ and its last three characters.
"""
from http.client import HTTPConnection
import gzip
import io
import json
import sys
import tarfile
import time

sys.path.insert(0, "/probe")
from rpc_probe import DC, Session, dec, enc  # noqa: E402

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


# ---- extra ----------------------------------------------------------------------------------
def extra():
    def uid(n):
        return f"00000000-0000-4000-8000-000000000{n:03d}"

    def put(path, body):
        st, tx = http("PUT", path, body)
        return f"HTTP {st} {tx.strip()}"

    def reg(node, ident, addr="192.0.2.1", **kw):
        body = {"Node": node, "Address": addr, **kw}
        if ident:
            body["ID"] = uid(ident)
        return put("/v1/catalog/register", body)

    def check(cid, status, svc=""):
        return {"CheckID": cid, "Name": cid, "Status": status, "ServiceID": svc}

    def serf(status):
        return [check("serfHealth", status)] if status else []

    def old(node, ident, status, addr="192.0.2.1", tag="o"):
        svc = f"{tag}svc"
        checks = serf(status) + [check(f"{tag}check", "passing"), check(f"service:{svc}", "passing", svc)]
        print(f"old registered: {reg(node, ident, addr, Service={'ID': svc, 'Service': svc}, Checks=checks)}")
        print(f"  {state(node)}")

    def case(label):
        print(f"\n## {now()} {label}")

    def names():
        print("  nodes: " + ", ".join(f"{n['Node']}{short(n['ID'])}" for n in get("/v1/catalog/nodes")
                                      if n["Node"].lower().startswith("e")))

    new_svc = {"Service": {"ID": "nsvc", "Service": "nsvc"},
               "Checks": [check("ncheck", "passing"), check("service:nsvc", "passing", "nsvc")]}

    # start just after one of the leader's 60 s reconciles, which remove a catalog-only node that has a serfHealth
    reg("canary", 999, Checks=serf("passing"))
    while get("/v1/catalog/node/canary") is not None:
        time.sleep(0.2)
    print(f"{now()} the canary node was removed by the reconcile: the cases start")

    k = 100
    for status in ("passing", "critical", None):
        k += 2
        case(f"a  register name M with the ID {short(uid(k))} of node N; M's serfHealth {status or 'absent'}")
        n, m = f"a-n-{status}", f"a-m-{status}"
        old(n, k, "passing", tag="n")
        old(m, k + 1, status, "192.0.2.2", tag="m")
        print(f"{now()} {m} with ID {short(uid(k))}, address 192.0.2.3: {reg(m, k, '192.0.2.3')}")
        print(f"  {state(n)}\n  {state(m)}")
    for status in ("passing", "critical"):
        for label, extra_body in (("bare", {}), ("with a check", {"Checks": [check("ncheck", "passing")]})):
            k += 2
            node = f"b-{status}-{label.split()[0]}"
            case(f"b  SkipNodeUpdate, another ID, {label}; old serfHealth {status}")
            old(node, k, status)
            print(f"{now()} ID {short(uid(k + 1))}, address 192.0.2.2: "
                  f"{reg(node, k + 1, '192.0.2.2', SkipNodeUpdate=True, **extra_body)}")
            print(f"  {state(node)}")
    k += 2
    case("c1 accepted ID change that carries a service and checks; old serfHealth critical")
    old("c-id", k, "critical")
    print(f"{now()} ID {short(uid(k + 1))}: {reg('c-id', k + 1, '192.0.2.2', **new_svc)}")
    print(f"  {state('c-id')}")
    for status in ("passing", "critical"):
        k += 2
        case(f"c2 rename that carries a service and checks; old serfHealth {status}")
        old(f"c-{status}-old", k, status)
        print(f"{now()} same ID, name c-{status}-new: {reg(f'c-{status}-new', k, **new_svc)}")
        print(f"  {state(f'c-{status}-old')}\n  {state(f'c-{status}-new')}")
    for label, extra_body in (("d1", {}), ("d2", {"SkipNodeUpdate": True})):
        k += 2
        case(f"{label} another ID, the request's serfHealth critical, stored passing{', SkipNodeUpdate' if extra_body else ''}")
        old(label, k, "passing")
        print(f"{now()} ID {short(uid(k + 1))}: {reg(label, k + 1, '192.0.2.2', Checks=serf('critical'), **extra_body)}")
        print(f"  {state(label)}")
    for status in ("passing", "critical"):
        for label, step in (("same ID", 0), ("another ID", 1)):
            k += 2
            low, up = f"e-{status}-{step}", f"E-{status.upper()}-{step}"
            case(f"e  name differing only in case, {label}; old serfHealth {status}")
            old(low, k, status)
            print(f"{now()} name {up}, ID {short(uid(k + step))}, address 192.0.2.2: {reg(up, k + step, '192.0.2.2')}")
            print(f"  {state(low)}\n  {state(up)}")
            names()
    for status in ("passing", "critical"):
        for label, step, newname in (("ID change", 1, ""), ("rename", 0, "-new")):
            k += 2
            node = f"f-{status}-{step}"
            case(f"f  PUT /v1/txn node set, {label}; old serfHealth {status}")
            old(node, k, status)
            body = [{"Node": {"Verb": "set", "Node": {"Node": node + newname, "ID": uid(k + step), "Address": "192.0.2.2"}}}]
            st, tx = http("PUT", "/v1/txn", body)
            print(f"{now()} set {node + newname}, ID {short(uid(k + step))}: HTTP {st} {tx.strip()}")
            print(f"  {state(node)}")
            if newname:
                print(f"  {state(node + newname)}")
    for label, status, addr in (("h1 rename, serfHealth warning", "warning", "192.0.2.1"),
                                ("h2 rename to a new address, serfHealth passing", "passing", "192.0.2.2")):
        k += 2
        case(label)
        node = label.split()[0]
        old(f"{node}-old", k, status)
        print(f"{now()} same ID, name {node}-new, address {addr}: {reg(f'{node}-new', k, addr)}")
        print(f"  {state(f'{node}-old')}\n  {state(f'{node}-new')}")

    # g: a session holding a key, and a coordinate, on the old node
    def coord(node):
        st, tx = http("GET", f"/v1/coordinate/node/{node}")
        return f"coordinate {node}: " + (f"Vec[0] {json.loads(tx)[0]['Coord']['Vec'][0]}" if st == 200 else f"HTTP {st}")

    def session(node, sid, key):
        info = get(f"/v1/session/info/{sid}")
        of_node = [x["ID"] == sid for x in get(f"/v1/session/node/{node}")]
        kv = get(f"/v1/kv/{key}")
        holder = kv if isinstance(kv, str) else ("held by it" if kv[0].get("Session") == sid else
                                                  f"Session {kv[0].get('Session')!r}")
        return (f"session: {'Node ' + info[0]['Node'] if info else 'gone'}; listed under {node}: {any(of_node)}; "
                f"key {key}: {holder}")

    cases = []
    for label, status, checks, step, newname in (
        ("g1 ID change, no serfHealth, session without node checks", None, [], 1, ""),
        ("g2 ID change, serfHealth critical, session without node checks", "critical", [], 1, ""),
        ("g3 rename, serfHealth passing, session with the default checks", "passing", None, 0, "-new"),
        ("g4 rename, no serfHealth, session without node checks", None, [], 0, "-new"),
    ):
        k += 2
        node = label.split()[0]
        case(f"setup {label}: node {node}")
        old(node, k, status)
        body = {"Node": node, "LockDelay": "0s"}
        if checks is not None:
            body["NodeChecks"] = checks
        st, tx = http("PUT", "/v1/session/create", body)
        print(f"session create: HTTP {st} {tx.strip()}")
        sid = json.loads(tx)["ID"]
        print(f"acquire: {put(f'/v1/kv/{node}?acquire={sid}', 'v')}")
        c = {"Node": node, "Coord": {"Vec": [0.001 * k] + [0] * 7, "Error": 1.5, "Adjustment": 0, "Height": 0.00001}}
        print(f"coordinate update: {put('/v1/coordinate/update', c)}")
        cases.append((label, node, node + newname, k + step, sid))
    time.sleep(8)  # the coordinate batch
    for label, node, to, ident, sid in cases:
        case(label)
        print(f"before: {coord(node)}; {session(node, sid, node)}")
        print(f"{now()} register {to} with ID {short(uid(ident))}: {reg(to, ident, '192.0.2.2')}")
        for n in dict.fromkeys((node, to)):
            print(f"  {state(n)}\n  {coord(n)}; {session(n, sid, node)}")
    time.sleep(8)
    print(f"\n## {now()} 8 s later")
    for label, node, to, ident, sid in cases:
        for n in dict.fromkeys((node, to)):
            print(f"  {coord(n)}; {session(n, sid, node)}")


# ---- names ----------------------------------------------------------------------------------
def archive():
    """The records of state.bin of a saved archive, as (type, value) in file order."""
    c = HTTPConnection(HOST, 8500, timeout=20)
    c.request("GET", "/v1/snapshot")
    raw = c.getresponse().read()
    c.close()
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(raw))) as t:
        b = t.extractfile("state.bin").read()
    _, i = dec(b)
    out = []
    while i < len(b):
        typ = b[i]
        v, i = dec(b, i + 1)
        out.append((typ, v))
    return out


def show_state(label):
    print(f"\n## {now()} {label}")
    print("  /v1/catalog/nodes: " + ", ".join(n["Node"] for n in get("/v1/catalog/nodes")))
    for svc in ("web", "Web"):
        print(f"  /v1/catalog/service/{svc}: " + ", ".join(f"{x['Node']}/{x['ServiceName']}/{x['ServiceID']}"
                                                          for x in get(f"/v1/catalog/service/{svc}")))
    print("  /v1/health/state/any: " + ", ".join(f"{x['Node']}/{x['CheckID']}" for x in get("/v1/health/state/any")))
    print("  /v1/coordinate/nodes: " + ", ".join(x["Node"] for x in get("/v1/coordinate/nodes")))
    print("  /v1/session/list: " + ", ".join(f"{x['Name']} on {x['Node']}" for x in get("/v1/session/list")))
    print("  /v1/catalog/services: " + ", ".join(get("/v1/catalog/services")))
    print("  archive, records in file order:")
    for typ, v in archive():
        if typ == 0:
            what = f"Node {v['Node']}"
            if v.get("Service"):
                what += f" Service ID {v['Service']['ID']} name {v['Service']['Service']}"
            if v.get("Check"):
                k = v["Check"]
                what += f" Check {k['CheckID']} (Check.Node {k['Node']}, ServiceID {k['ServiceID']!r})"
            print(f"    0 Register: {what}")
        elif typ == 3:
            print(f"    3 Session: {v['Name']} Node {v['Node']}")
        elif typ == 6:
            print(f"    6 Coordinate: {', '.join(x['Node'] for x in v)}")
        elif typ == 16:
            print(f"   16 Index: {v['Key']} = {v['Value']}")


def names():
    def put(path, body):
        st, tx = http("PUT", path, body)
        print(f"  PUT {path}: HTTP {st} {tx.strip()[:80]}")
        return tx

    def reg(node, n, addr, **kw):
        put("/v1/catalog/register", {"Node": node, "ID": f"00000000-0000-4000-8000-000000000{n:03d}",
                                     "Address": addr, **kw})

    print("## registrations, in this order: Bb, aa, Cc (no serfHealth, so no reconcile removes them)")
    for n, node in ((101, "Bb"), (102, "aa"), (103, "Cc")):
        sid = f"web-{node}"
        reg(node, n, f"192.0.2.{n}", Service={"ID": sid, "Service": "web"}, Checks=[
            {"CheckID": f"n-{node}", "Name": "n", "Status": "passing"},
            {"CheckID": f"s-{node}", "Name": "s", "Status": "passing", "ServiceID": sid}])
        put("/v1/coordinate/update", {"Node": node, "Coord": {"Vec": [0.001] * 8, "Error": 1.5, "Adjustment": 0,
                                                              "Height": 0.00001}})
        put("/v1/session/create", {"Node": node, "Name": f"on-{node}", "NodeChecks": [], "LockDelay": "0s"})
    time.sleep(8)  # the coordinate batch
    show_state("three nodes")
    print("\n## the same IDs under another spelling: BB (was Bb) and AA (was aa), new addresses, nothing else in the request")
    reg("BB", 101, "192.0.2.201")
    reg("AA", 102, "192.0.2.202")
    time.sleep(2)
    show_state("after the change of case")
    for spelling in ("Bb", "BB"):
        h = get(f"/v1/health/node/{spelling}")
        c = get(f"/v1/coordinate/node/{spelling}")
        s = get(f"/v1/session/node/{spelling}")
        print(f"  lookup {spelling}: health Node fields {sorted({x['Node'] for x in h})}; coordinate "
              f"{[x['Node'] for x in c] if isinstance(c, list) else c}; sessions {[x['Node'] for x in s]}")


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


if sys.argv[2] == "names":
    names()
elif sys.argv[2] == "register":
    register()
elif sys.argv[2] == "extra":
    extra()
else:
    watch(*sys.argv[3:])
