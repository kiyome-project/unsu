#!/usr/bin/env python3
"""A node name that comes back with another node ID (docs/protocol/server.md 5.6). Black box against Consul 2.1.1, Python
standard library, no unsu code; builds on fixtures/wire/rpc-port/rpc_probe.py.

usage: m4d3_probe.py HOST names                  node names in mixed case: archive records and list orders (snapshot.md 6)
       m4d3_probe.py HOST more                   Task 25 items 2 to 6: change of case, folding, renames, SkipNodeUpdate, sessions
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
from urllib.parse import quote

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
    restore_names()


# ---- more: Task 25 items 2 to 6 ---------------------------------------------------------------
def uid(n):
    return f"00000000-0000-4000-8000-000000000{n:03d}"


def call(method, path, body=None, raw=False):
    c = HTTPConnection(HOST, 8500, timeout=20)
    c.request(method, quote(path, safe="/?=&"), body if raw or body is None else json.dumps(body).encode())
    r = c.getresponse()
    out = r.status, r.read()
    c.close()
    return out


def put(path, body):
    st, tx = call("PUT", path, body)
    return f"HTTP {st} {tx.decode().strip()}"


def qget(path):
    st, tx = call("GET", path)
    return json.loads(tx) if st == 200 else f"HTTP {st} {tx.decode().strip()[:120]}"


def reg(node, n=0, addr="192.0.2.1", **kw):
    return put("/v1/catalog/register", {"Node": node, "Address": addr, **({"ID": uid(n)} if n else {}), **kw})


def chk(cid, status="passing", svc=""):
    return {"CheckID": cid, "Name": cid, "Status": status, "ServiceID": svc}


def one(node):
    """The catalog's view of one node: its spelling, ID, address, services, and checks with their Node field."""
    c = qget(f"/v1/catalog/node/{node}")
    if not isinstance(c, dict):
        return f"{node}: {'absent' if c is None else c}"
    n = c["Node"]
    h = qget(f"/v1/health/node/{node}")
    return (f"{node}: Node {n['Node']} ID {short(n['ID'])} addr {n['Address']} services [{', '.join(sorted(c['Services']))}] "
            f"checks [{', '.join(sorted(x['CheckID'] + '=' + x['Status'] + ' on ' + x['Node'] for x in h))}]")


def case(label):
    print(f"\n## {now()} {label}")


def session(node, name, **kw):
    st, tx = call("PUT", "/v1/session/create", {"Node": node, "Name": name, "NodeChecks": [], "LockDelay": "0s", **kw})
    print(f"  session {name} on {node}: HTTP {st} {tx.decode().strip()}")
    return json.loads(tx)["ID"] if st == 200 else None


def coordinate(node, x=0.001):
    print(f"  coordinate update for {node}: " + put("/v1/coordinate/update", {
        "Node": node, "Coord": {"Vec": [x] + [0] * 7, "Error": 1.5, "Adjustment": 0, "Height": 0.00001}}))


def spellings(label, nodes):
    print(f"  -- {label}")
    for n in nodes:
        print(f"    {one(n)}")
    print("    /v1/catalog/service/web Node: " + ", ".join(x["Node"] for x in qget("/v1/catalog/service/web")))
    print("    sessions: " + ", ".join(sorted(f"{x['Name']} Node {x['Node']}" for x in qget("/v1/session/list"))))
    print("    /v1/coordinate/nodes: " + ", ".join(f"{x['Node']} {x['Coord']['Vec'][0]:.3f}"
                                                   for x in qget("/v1/coordinate/nodes")))


def item2():
    nodes = ["cs-bare", "cs-req", "cs-skip", "cs-id"]
    for k, node in enumerate(nodes):
        case(f"item 2 setup {node}")
        extra = [chk("serfHealth", "critical")] if node == "cs-id" else []
        print("  " + reg(node, 110 + k, Service={"ID": "w", "Service": "web"},
                         Checks=extra + [chk("nc"), chk("sc", svc="w")]))
        session(node, f"on-{node}")
        coordinate(node)
    time.sleep(8)
    spellings("before", nodes)
    case("item 2: CS-BARE, same ID, nothing else")
    print("  " + reg("CS-BARE", 110, "192.0.2.2"))
    case("item 2: CS-REQ, same ID, the request re-sends service w and check nc (warning) and adds check new")
    print("  " + reg("CS-REQ", 111, "192.0.2.2", Service={"ID": "w", "Service": "web"},
                     Checks=[chk("nc", "warning"), chk("new")]))
    case("item 2: CS-SKIP, SkipNodeUpdate, same ID, one new check")
    print("  " + reg("CS-SKIP", 112, "192.0.2.2", SkipNodeUpdate=True, Checks=[chk("new")]))
    case("item 2: CS-ID, another ID, old serfHealth critical")
    print("  " + reg("CS-ID", 119, "192.0.2.2"))
    time.sleep(2)
    spellings("after the change of case", nodes)
    case("item 2: a session and a coordinate update written under a third spelling, Cs-Bare")
    session("Cs-Bare", "third")
    coordinate("Cs-Bare", 0.005)
    time.sleep(8)
    spellings("after them", nodes[:1])
    case("item 2: the archive saved and restored into the same server")
    st, raw = call("GET", "/v1/snapshot")
    st2, tx = call("PUT", "/v1/snapshot", raw, raw=True)
    print(f"  save HTTP {st}, restore HTTP {st2} {tx.decode().strip()}")
    time.sleep(3)
    spellings("after the restore", nodes)


def item3():
    for k, (a, b) in enumerate((("É1", "é1"), ("Σ2", "σ2"), ("Σ3", "ς3"), ("\u212a4", "k4"), ("İ5", "i5"), ("Ü-6", "ü-6"))):
        case(f"item 3: node {a!r} then {b!r}, other ID, other address")
        print("  " + reg(a, 130 + 2 * k, Checks=[chk("first")]))
        print("  " + reg(b, 131 + 2 * k, "192.0.2.2"))
        print("  nodes with these IDs: " + ", ".join(
            f"{n['Node']!r} {short(n['ID'])}" for n in qget("/v1/catalog/nodes")
            if n["ID"] in (uid(130 + 2 * k), uid(131 + 2 * k))))
        print(f"  {one(a)}\n  {one(b)}")

    def show(node):
        c = qget(f"/v1/catalog/node/{node}")
        h = qget(f"/v1/health/node/{node}")
        print("  services: " + ", ".join(sorted(f"ID {s['ID']!r} name {s['Service']!r} port {s['Port']}"
                                                for s in c["Services"].values())))
        print("  checks: " + ", ".join(sorted(f"{x['CheckID']!r}={x['Status']} ServiceID {x['ServiceID']!r} "
                                              f"ServiceName {x['ServiceName']!r}" for x in h)))

    case("item 3: services web/Web and é/É by ID on one node, checks chk/CHK and é/É")
    for body in ({"Service": {"ID": "svc", "Service": "web", "Port": 1}, "Checks": [chk("chk")]},
                 {"Service": {"ID": "SVC", "Service": "Web", "Port": 2}, "Checks": [chk("CHK", "warning")]},
                 {"Service": {"ID": "é", "Service": "é", "Port": 3}, "Checks": [chk("é")]},
                 {"Service": {"ID": "É", "Service": "É", "Port": 4}, "Checks": [chk("É", "warning")]}):
        print("  " + reg("n3", 160, **body))
    show("n3")
    print("  /v1/catalog/services: " + ", ".join(qget("/v1/catalog/services")))
    for name in ("web", "Web", "WEB", "é", "É"):
        print(f"  /v1/catalog/service/{name}: " + ", ".join(
            f"ID {x['ServiceID']} name {x['ServiceName']}" for x in qget(f"/v1/catalog/service/{name}")))
    print("  check svcchk with ServiceID Svc: " + reg("n3", 160, Checks=[chk("svcchk", svc="Svc")]))
    show("n3")
    print("  deregister CheckID Chk: " + put("/v1/catalog/deregister", {"Node": "n3", "CheckID": "Chk"}))
    print("  deregister ServiceID Svc: " + put("/v1/catalog/deregister", {"Node": "n3", "ServiceID": "Svc"}))
    show("n3")
    case("item 3: service names api and API on two nodes")
    print("  " + reg("n3a", 161, Service={"ID": "a", "Service": "api"}))
    print("  " + reg("n3b", 162, Service={"ID": "b", "Service": "API"}))
    print("  /v1/catalog/services: " + ", ".join(qget("/v1/catalog/services")))
    print("  /v1/catalog/service/Api: " + ", ".join(
        f"{x['Node']} name {x['ServiceName']}" for x in qget("/v1/catalog/service/Api")))


def item6():
    print("  " + reg("other", 179))
    setups = {}
    for k, (node, label) in enumerate((("q-ren-old", "rename"), ("q-dereg", "deregister the node (control)"))):
        case(f"item 6 setup for {label}: {node}")
        print("  " + reg(node, 170 + k))
        s = {"del": session(node, f"{node}-del", Behavior="delete", LockDelay="20s"),
             "rel": session(node, f"{node}-rel", LockDelay="20s"),
             "q": session(node, f"{node}-q")}
        for key in ("del", "rel"):
            print(f"  acquire {node}/{key}: " + put(f"/v1/kv/{node}/{key}?acquire={s[key]}", "v"))
        st, tx = call("POST", "/v1/query", {"Name": f"{node}-query", "Session": s["q"], "Service": {"Service": "web"}})
        print(f"  prepared query bound to {node}-q: HTTP {st} {tx.decode().strip()}")
        setups[node] = json.loads(tx)["ID"]

    def look(node):
        kv = {k: qget(f"/v1/kv/{node}/{k}") for k in ("del", "rel")}
        kv = {k: v if isinstance(v, str) else f"LockIndex {v[0]['LockIndex']} Session {v[0].get('Session')!r}"
              for k, v in kv.items()}
        st, tx = call("GET", f"/v1/query/{setups[node]}")
        print(f"    sessions of the node: {[x['Name'] for x in qget('/v1/session/list') if x['Name'].startswith(node)]}")
        print(f"    keys: {kv}")
        print(f"    query: HTTP {st} {tx.decode().strip()[:80]}")

    other = session("other", "taker")
    for node, label in (("q-ren-old", "rename to q-ren-new"), ("q-dereg", "PUT /v1/catalog/deregister")):
        case(f"item 6: {label}")
        look(node)
        t0 = time.time()
        if node == "q-ren-old":
            print(f"  {now()} " + reg("q-ren-new", 170))
        else:
            print(f"  {now()} " + put("/v1/catalog/deregister", {"Node": node}))
        look(node)
        for wait in (0, 10, 18, 22):
            time.sleep(max(0, t0 + wait - time.time()))
            print(f"    {now()} {wait} s after: " + ", ".join(
                f"acquire {k}: " + put(f"/v1/kv/{node}/{k}?acquire={other}", "w") for k in ("del", "rel")))
        st, raw = call("GET", "/v1/snapshot")
        print("    archive tombstones: " + ", ".join(v["Key"] for t, v in archive() if t == 5) or "none")


def item45():
    reg("canary", 999, Checks=[chk("serfHealth")])
    while qget("/v1/catalog/node/canary") is not None:
        time.sleep(0.2)
    print(f"{now()} the canary node was removed by the reconcile: the cases start")

    def serf(status):
        return [chk("serfHealth", status)] if status else []

    def old(node, n, status):
        print(f"  old {node}: {reg(node, n, Service={'ID': 'o-' + node, 'Service': 'o'}, Checks=serf(status) + [chk('c-' + node)])}")

    def txn(node, n, addr="192.0.2.9"):
        body = {"Node": node, "Address": addr, **({"ID": uid(n)} if n else {})}
        print(f"  {now()} txn set {node} ID {short(uid(n)) if n else '(none)'}: " + put("/v1/txn", [{"Node": {"Verb": "set", "Node": body}}]))

    k = 200
    for path in ("register", "txn"):
        for mid, mstatus in ((False, "passing"), (False, "critical"), (False, "warning"), (False, None),
                             (True, "warning"), (True, "passing"), (True, "critical"), (True, None)):
            if path == "register" and mid and mstatus != "warning":
                continue  # recorded before (X-a)
            k += 2
            tag = f"{path}-{'id' if mid else 'noid'}-{mstatus}"
            case(f"item 4: {path}: rename {tag}-n (ID, serfHealth passing) onto {tag}-m, {'with' if mid else 'without'} ID, serfHealth {mstatus}")
            old(f"{tag}-n", k, "passing")
            old(f"{tag}-m", k + 1 if mid else 0, mstatus)
            if path == "register":
                print(f"  {now()} register {tag}-m with ID {short(uid(k))}: " + reg(f"{tag}-m", k, "192.0.2.9"))
            else:
                txn(f"{tag}-m", k)
            print(f"  {one(tag + '-n')}\n  {one(tag + '-m')}")
    for status in ("passing", "critical", "warning"):
        for label, step in (("same ID", 0), ("another ID", 1)):
            k += 2
            low = f"tc-{status}-{step}"
            case(f"item 4: txn: change of case, {label}, serfHealth {status}")
            old(low, k, status)
            txn(low.upper(), k + step)
            print(f"  {one(low)}")
    for status in ("passing", "critical", "warning", None):
        k += 2
        case(f"item 4: txn: set with an ID on a node without one, serfHealth {status}")
        old(f"tn-{status}", 0, status)
        txn(f"tn-{status}", k)
        print(f"  {one(f'tn-{status}')}")
    for label, step, to in (("another ID", 1, ""), ("rename", 0, "-new"), ("no ID in the request", None, "")):
        k += 2
        node = f"ts-{step}"
        case(f"item 4: txn: {label}, old node without serfHealth")
        old(node, k, None)
        txn(node + to, 0 if step is None else k + step)
        print(f"  {one(node)}" + (f"\n  {one(node + to)}" if to else ""))

    for status in ("passing", "critical", None):
        for label, extra in (("bare", {}), ("with a service and a check", {"Service": {"ID": "s5", "Service": "five"}, "Checks": [chk("c5")]})):
            k += 2
            tag = f"sk-{status}-{'svc' if extra else 'bare'}"
            case(f"item 5: SkipNodeUpdate creates {tag}-m with the ID of {tag}-n (serfHealth {status}), {label}")
            old(f"{tag}-n", k, status)
            print(f"  {now()} " + reg(f"{tag}-m", k, "192.0.2.9", SkipNodeUpdate=True, **extra))
            print(f"  {one(tag + '-n')}\n  {one(tag + '-m')}")
    for status in ("passing", "critical"):
        k += 2
        node = f"sk2-{status}"
        case(f"item 5: SkipNodeUpdate on {node} with another ID and a service, serfHealth {status}")
        old(node, k, status)
        print(f"  {now()} " + reg(node, k + 1, "192.0.2.9", SkipNodeUpdate=True,
                                  Service={"ID": "s5", "Service": "five"}, Checks=[chk("c5", svc="s5")]))
        print(f"  {one(node)}")


def restore_names():
    print("\n## the archive of this state saved and restored into the same server")
    st, raw = call("GET", "/v1/snapshot")
    st2, tx = call("PUT", "/v1/snapshot", raw, raw=True)
    print(f"  save HTTP {st}, restore HTTP {st2} {tx.decode().strip()}")
    time.sleep(3)
    show_state("after the restore")
    print(f"  /v1/health/node/BB, check: Node: " + ", ".join(
        f"{x['CheckID']}: {x['Node']}" for x in qget("/v1/health/node/BB")))
    print("  /v1/catalog/service/web, entry: Node: " + ", ".join(x["Node"] for x in qget("/v1/catalog/service/web")))


def more():
    item2()
    item3()
    item6()
    item45()


# ---- fold: controls for item 3 ----------------------------------------------------------------
def fold():
    case("item 3: check ServiceID in another spelling, and in the stored one")
    print("  " + reg("f1", 301, Service={"ID": "SVC", "Service": "web"}))
    for sid in ("svc", "Svc", "SVC"):
        print(f"  check c-{sid} with ServiceID {sid}: " + reg("f1", 301, Checks=[chk("c-" + sid, svc=sid)]))
    print("  service svc and a check with ServiceID svc in one request: "
          + reg("f1", 301, Service={"ID": "svc", "Service": "web"}, Checks=[chk("c-both", svc="svc")]))
    print("  " + one("f1"))
    case("item 3: a session listing the check in another spelling")
    session("F1", "upper", NodeChecks=["C-SVC"])
    case("item 3: service names é and É on two nodes")
    print("  " + reg("f2", 302, Service={"ID": "a", "Service": "é"}))
    print("  " + reg("f3", 303, Service={"ID": "b", "Service": "É"}))
    print("  /v1/catalog/services: " + ", ".join(qget("/v1/catalog/services")))
    for name in ("é", "É"):
        print(f"  /v1/catalog/service/{name}: " + ", ".join(
            f"{x['Node']} name {x['ServiceName']}" for x in qget(f"/v1/catalog/service/{name}")))
    case("item 3: deregister node É9 by the name é9")
    print("  " + reg("É9", 309))
    print("  deregister é9: " + put("/v1/catalog/deregister", {"Node": "é9"}))
    print("  " + one("É9"))


# ---- index: CreateIndex of a renamed node, and an ID in upper case -----------------------------
def index():
    def entry(node):
        c = qget(f"/v1/catalog/node/{node}")
        if not isinstance(c, dict):
            return f"{node}: absent"
        n = c["Node"]
        return (f"{node}: Node {n['Node']} ID {n['ID']} addr {n['Address']} CreateIndex {n['CreateIndex']} "
                f"ModifyIndex {n['ModifyIndex']}")

    def write(path, node, n, addr):
        if path == "register":
            return reg(node, n, addr)
        return put("/v1/txn", [{"Node": {"Verb": "set", "Node": {"Node": node, "ID": uid(n), "Address": addr}}}])[:8]

    def gap():
        put("/v1/kv/gap", "x")

    k = 400
    for path in ("register", "txn"):
        for label, to, step, taken in (("rename to a free name", "-new", 0, False), ("rename onto a taken name", "-m", 0, True),
                                       ("change of case", "", 0, False), ("ID change", "", 1, False)):
            k += 2
            node = f"{path}-{k}"
            new = node.upper() if label == "change of case" else node + to
            case(f"index: {path}: {label}")
            gap()
            reg(node, k, "192.0.2.1")
            print("  " + entry(node))
            gap()
            if taken:
                reg(new, k + 1, "192.0.2.2")
                print("  " + entry(new))
                gap()
            print(f"  {path} {new} with ID {short(uid(k + step))}, address 192.0.2.3: {write(path, new, k + step, '192.0.2.3')}")
            print("  " + entry(node))
            if new != node:
                print("  " + entry(new))

    low, up = "00000000-0000-4000-8000-0000000abcde", "00000000-0000-4000-8000-0000000ABCDE"
    for path in ("register", "txn"):
        for label, name in (("the same name", ""), ("another name", "-new")):
            node = f"up-{path}{name and '-r'}"
            ident = low[:-6] + ("1" if path == "txn" else "0") + ("1" if name else "0") + "abcd"
            case(f"index: ID in upper case, {path}, {label}; old serfHealth passing")
            print("  old: " + put("/v1/catalog/register", {"Node": node, "ID": ident, "Address": "192.0.2.1",
                                                           "Checks": [chk("serfHealth")]}))
            body = {"Node": node + name, "ID": ident.upper(), "Address": "192.0.2.3"}
            if path == "register":
                print(f"  ID {ident.upper()} as {node + name}: " + put("/v1/catalog/register", body))
            else:
                print(f"  ID {ident.upper()} as {node + name}: " + put("/v1/txn", [{"Node": {"Verb": "set", "Node": body}}]))
            print("  " + entry(node))
            if name:
                print("  " + entry(node + name))
    case("index: a new node registered with an ID in upper case")
    print("  " + put("/v1/catalog/register", {"Node": "up-new", "ID": up, "Address": "192.0.2.1"}))
    print("  " + entry("up-new"))


# ---- held: SkipNodeUpdate with an ID another node holds; delete sessions and lock delay across an ID change ----
def held():
    case("delete and release sessions with a lock delay, and a prepared query, across an ID change (no serfHealth)")
    print("  " + reg("other", 501))
    print("  " + reg("q-id", 502))
    s = {"del": session("q-id", "q-id-del", Behavior="delete", LockDelay="20s"),
         "rel": session("q-id", "q-id-rel", LockDelay="20s"), "q": session("q-id", "q-id-q")}
    for key in ("del", "rel"):
        print(f"  acquire q-id/{key}: " + put(f"/v1/kv/q-id/{key}?acquire={s[key]}", "v"))
    st, tx = call("POST", "/v1/query", {"Name": "q-id-query", "Session": s["q"], "Service": {"Service": "web"}})
    query = json.loads(tx)["ID"]
    print(f"  prepared query bound to q-id-q: HTTP {st}")
    other = session("other", "taker")

    def look():
        print(f"    sessions of q-id: {sorted(x['Name'] for x in qget('/v1/session/node/q-id'))}")
        for key in ("del", "rel"):
            v = qget(f"/v1/kv/q-id/{key}")
            print(f"    key {key}: " + (v if isinstance(v, str) else f"Session {v[0].get('Session')!r}"))
        print(f"    query: HTTP {call('GET', f'/v1/query/{query}')[0]}")
        print("    " + ", ".join(f"acquire {k} by another: " + put(f"/v1/kv/q-id/{k}?acquire={other}", "w")
                                 for k in ("del", "rel")))

    print(f"  {now()} ID change to ~503: " + reg("q-id", 503, "192.0.2.2"))
    print(f"  {one('q-id')}")
    look()
    time.sleep(22)
    print(f"  {now()} 22 s later")
    look()

    reg("canary", 999, Checks=[chk("serfHealth")])
    while qget("/v1/catalog/node/canary") is not None:
        time.sleep(0.2)
    print(f"{now()} the canary node was removed by the reconcile: the cases start")
    k = 510
    for holder in ("passing", "critical"):
        for target in ("passing", "critical"):
            k += 2
            n, m = f"h-{holder}-{target}-n", f"h-{holder}-{target}-m"
            case(f"SkipNodeUpdate on {m} (serfHealth {target}) with the ID ~{k} that {n} (serfHealth {holder}) holds, "
                 "a service and a check")
            for node, ident, status in ((n, k, holder), (m, k + 1, target)):
                print("  old: " + reg(node, ident, Service={"ID": "o-" + node, "Service": "o"},
                                      Checks=[chk("serfHealth", status), chk("c-" + node)]))
            print(f"  {now()} " + reg(m, k, "192.0.2.9", SkipNodeUpdate=True,
                                      Service={"ID": "s5", "Service": "five"}, Checks=[chk("c5", svc="s5")]))
            print(f"  {one(n)}\n  {one(m)}")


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


def pair(case_name, seconds):
    """Item 10: members and catalog of CASE-old and CASE-new, on change."""
    last, end = {}, time.time() + float(seconds)
    while time.time() < end:
        for node in (f"{case_name}-old", f"{case_name}-new"):
            v = view(node)
            v.pop("raft", None)
            for k, val in v.items():
                if last.get((node, k)) != val:
                    last[(node, k)] = val
                    print(f"{now()} {val}", flush=True)
        time.sleep(0.25)
    print(f"{now()} watch ends", flush=True)


def watch(node, seconds):
    last, end = {}, time.time() + float(seconds)
    while time.time() < end:
        for k, v in view(node).items():
            if last.get(k) != v:
                last[k] = v
                print(f"{now()} {v}", flush=True)
        time.sleep(0.25)
    print(f"{now()} watch ends", flush=True)


if sys.argv[2] == "pair":
    pair(*sys.argv[3:])
elif sys.argv[2] == "fold":
    fold()
elif sys.argv[2] == "held":
    held()
elif sys.argv[2] == "index":
    index()
elif sys.argv[2] == "more":
    more()
elif sys.argv[2] == "names":
    names()
elif sys.argv[2] == "register":
    register()
elif sys.argv[2] == "extra":
    extra()
else:
    watch(*sys.argv[3:])
