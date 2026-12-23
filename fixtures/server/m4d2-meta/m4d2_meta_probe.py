#!/usr/bin/env python3
"""M4d-2 task 18b probe (docs/protocol/http-api.md 4.3.1): which limits does Consul 2.1.1 put on the catalog data a client
writes. Black box, Python standard library, no unsu code; builds on fixtures/wire/rpc-port/rpc_probe.py.

usage: m4d2_meta_probe.py HOST limits | pernode

Write paths:  catalog  PUT /v1/catalog/register      txn   PUT /v1/txn, a Node or a Service operation (verb set)
              rpc      Catalog.Register over 0x04    agent PUT /v1/agent/service/register (service fields only, control)
In `limits` every write is read back and compared, so "accepted" means "stored as sent"; `pernode` reads back which entries
are there. A run of 20 or more equal
characters in an answer is printed as <c*N>.
"""
from http.client import HTTPConnection
import json
import re
import sys

sys.path.insert(0, "/probe")
from rpc_probe import DC, Session, enc  # noqa: E402

HOST = sys.argv[1]
ADDR = "192.0.2.1"
MAX = 1 << 20  # largest string tried, bytes
MAXPAIRS = 1 << 15  # the probe's msgpack encoder writes maps of at most 2^16-1 pairs
SESS = Session(HOST)  # one for every call: with a new connection per call, sending broke after about 100 of them
seq = 0


def short(s):
    return re.sub(r"(.)\1{19,}", lambda m: f"<{m[1]}*{len(m[0])}>", s.strip())


def http(method, path, body=None):
    c = HTTPConnection(HOST, 8500, timeout=60)
    data = None if body is None else json.dumps(body).encode()
    try:
        c.request(method, path, data)
    except (BrokenPipeError, ConnectionResetError):
        pass  # the server answered before it read the whole body
    r = c.getresponse()
    out = r.status, r.read().decode()
    c.close()
    return out


def rpc(method, body):
    global seq
    seq += 1
    h, b, _ = SESS.call(SESS.open(), method, enc({"Datacenter": DC, **body}), seq, timeout=60)
    if h is None:
        return "no reply", ""
    return ("RPC ok", json.dumps(b)) if not h.get("Error") else ("RPC Error", h["Error"])


def write(path, node, svc):
    """node: {Node, Address, Meta, TaggedAddresses}; svc: None or {ID, Service, Meta}. Returns (accepted, status, answer)."""
    if path == "agent":
        st, tx = http("PUT", "/v1/agent/service/register", {"ID": svc["ID"], "Name": svc["Service"], "Meta": svc["Meta"]})
        return st == 200, f"HTTP {st}", tx
    if path == "txn":
        op = {"Node": {"Verb": "set", "Node": node}}
        if svc:
            http("PUT", "/v1/catalog/register", {"Node": node["Node"], "Address": ADDR})
            op = {"Service": {"Verb": "set", "Node": node["Node"], "Service": svc}}
        st, tx = http("PUT", "/v1/txn", [op])
        return st == 200, f"HTTP {st}", tx
    reg = {("NodeMeta" if k == "Meta" else k): v for k, v in node.items()}
    if svc:
        reg["Service"] = svc
    if path == "catalog":
        st, tx = http("PUT", "/v1/catalog/register", reg)
        return st == 200, f"HTTP {st}", tx
    st, tx = rpc("Catalog.Register", reg)
    return st == "RPC ok", st, tx


def stored(path, node, svc):
    """'as sent', 'absent' (for a service: no node either), 'service absent, node present' or 'DIFFERENT' for the fields of this case."""
    if path == "agent":
        got = json.loads(http("GET", "/v1/agent/services")[1]).get(svc["ID"])
        return "absent" if got is None else "as sent" if got["Meta"] == svc["Meta"] else "DIFFERENT"
    row = [n for n in json.loads(http("GET", "/v1/catalog/nodes")[1]) if n["Node"] == node["Node"]]
    if not row:
        return "absent"
    if svc:
        got = json.loads(http("GET", "/v1/catalog/node/" + node["Node"])[1])["Services"].get(svc["ID"])
        return "service absent, node present" if got is None else "as sent" if got["Meta"] == svc["Meta"] else "DIFFERENT"
    same = all((row[0][k] or {}) == v if isinstance(v, dict) else row[0][k] == v for k, v in node.items())
    return "as sent" if same else "DIFFERENT"


def attempt(path, field, value):
    """One write with one field set to value on a node of its own; the node or service is removed afterwards."""
    node, svc = {"Node": "n1", "Address": ADDR}, None
    if field == "ServiceMeta":
        svc = {"ID": "s1", "Service": "s1", "Meta": value}
    else:
        node[field] = value
    ok, st, tx = write(path, node, svc)
    where = stored(path, node, svc)
    if path == "agent":
        http("PUT", "/v1/agent/service/deregister/s1")
    else:
        rpc("Catalog.Deregister", {"Node": node["Node"]})
    if ok != (where == "as sent"):
        st += f" (UNEXPECTED: stored {where})"
    return ok, st, short(tx)[:400], where


def bisect(path, field, dim, make, top):
    """Doubles from 1 to top until a refusal, then bisects; prints both sides of the edge."""
    seen, good, bad, n = {}, 0, None, 1
    while n <= top:
        seen[n] = attempt(path, field, make(n))
        if not seen[n][0]:
            bad = n
            break
        good, n = n, n * 2
    while bad and bad - good > 1:
        n = (good + bad) // 2
        seen[n] = attempt(path, field, make(n))
        good, bad = (n, bad) if seen[n][0] else (good, n)
    print(f"== {path} {field} {dim}: accepted up to {good}, " + (f"refused from {bad}" if bad else "no refusal (largest tried)")
          + f"; tried {sorted(seen)}")
    for n in (good, bad):
        if n:
            _, st, tx, where = seen[n]
            print(f"   {n}: {st}, stored {where}: {tx}", flush=True)


def pairs(n):
    return {f"k{i}": "v" for i in range(n)}


def chars(path, field, make, what="key characters"):
    """Every printable ASCII character, some control and non-ASCII ones, in the middle of a key or value."""
    good, bad = "", {}
    for c in [chr(i) for i in range(32, 127)] + ["\t", "\n", "\x00", "\x7f", "é", "日"]:
        ok, st, tx, _ = attempt(path, field, make(f"a{c}b"))
        if ok:
            good += c
        else:
            bad[c] = f"{st}: {tx}"
    print(f"== {path} {field} {what} a?b: accepted {good!r}\n   refused {''.join(bad)!r}")
    for c in [c for c in " ./é\n" if c in bad]:
        print(f"   {c!r}: {bad[c]}")
    sys.stdout.flush()


def cases(path, field, rows):
    for label, value in rows:
        _, st, tx, where = attempt(path, field, value)
        print(f"== {path} {field} {label}\n   {st}, stored {where}: {tx}", flush=True)


SINGLE = [("empty key", {"": "v"}), ("empty value", {"a": ""}), ("key consul-x", {"consul-x": "v"}),
          ("key consul-", {"consul-": "v"}), ("key consul-version", {"consul-version": "v"}), ("key consul", {"consul": "v"}),
          ("key consul_x", {"consul_x": "v"}), ("key Consul-x", {"Consul-x": "v"}), ("key rfc1035-x", {"rfc1035-x": "v"}),
          ("value of 512 e-acute (1024 bytes)", {"a": "é" * 512}), ("value of 256 e-acute (512 bytes)", {"a": "é" * 256}),
          ("value of 257 e-acute (514 bytes)", {"a": "é" * 257}), ("value with newline and NUL", {"a": "x\n\x00y"}),
          ("65 pairs, one with a bad key", {**pairs(64), "a.b": "v"}),
          ("bad key of 129 characters", {"a." + "k" * 127: "v"}), ("bad key, value of 513", {"a.b": "v" * 513}),
          ("reserved key of 129 characters", {"consul-" + "k" * 122: "v"}),
          ("reserved key with a bad character", {"consul-a.b": "v"}),
          ("reserved key, value of 513", {"consul-x": "v" * 513})]


def limits():
    for field, paths in (("Meta", ("catalog", "txn", "rpc")), ("ServiceMeta", ("catalog", "txn", "rpc", "agent"))):
        for p in paths:
            bisect(p, field, "pairs", pairs, MAXPAIRS)
            bisect(p, field, "key length", lambda n: {"k" * n: "v"}, MAX)
            bisect(p, field, "value length", lambda n: {"k": "v" * n}, MAX)
            chars(p, field, lambda k: {k: "v"})
            cases(p, field, SINGLE)
    for p in ("catalog", "txn", "rpc"):
        bisect(p, "TaggedAddresses", "pairs", pairs, MAXPAIRS)
        bisect(p, "TaggedAddresses", "key length", lambda n: {"k" * n: ADDR}, MAX)
        bisect(p, "TaggedAddresses", "value length", lambda n: {"lan": "v" * n}, MAX)
        chars(p, "TaggedAddresses", lambda k: {k: ADDR})
        chars(p, "TaggedAddresses", lambda v: {"lan": v}, "value characters")
        cases(p, "TaggedAddresses", SINGLE)
        bisect(p, "Node", "length", lambda n: "n" * n, MAX)
        bisect(p, "Address", "length", lambda n: "h" * n, MAX)
        for field in ("Node", "Address"):
            chars(p, field, lambda v: v, "characters")
            cases(p, field, [("empty", ""), ("one space", " "), ("quoted", '"a"')])


def pernode():
    n = 1000
    for i in range(n):
        ok, st, tx = write("catalog", {"Node": "many", "Address": ADDR}, {"ID": f"s{i}", "Service": f"s{i}", "Meta": {}})
        if not ok:
            print(f"service {i + 1}: {st}: {tx}")
            break
    print(f"services on one node after {i + 1} catalog registers: "
          f"{len(json.loads(http('GET', '/v1/catalog/node/many')[1])['Services'])}", flush=True)
    # a new node with one good and one bad write in one request: does the good one stay
    st, tx = http("PUT", "/v1/txn", [{"Node": {"Verb": "set", "Node": {"Node": "both", "Address": ADDR}}}, {"Service": {
        "Verb": "set", "Node": "both", "Service": {"ID": "s1", "Service": "s1", "Meta": {"a.b": "v"}}}}])
    print(f"txn of a new node and its service with a bad Meta key: HTTP {st}: {tx.strip()}; stored "
          + stored("txn", {"Node": "both"}, None), flush=True)
    st, tx = http("PUT", "/v1/catalog/register", {"Node": "many", "Address": ADDR, "Checks": [
        {"Node": "many", "CheckID": f"c{i}", "Name": f"c{i}", "Status": "passing"} for i in range(n)]})
    print(f"one catalog register with {n} Checks: HTTP {st}: {tx.strip()}; checks on the node: "
          f"{len(json.loads(http('GET', '/v1/health/node/many')[1]))}", flush=True)
    node = lambda k, i: {"Node": {"Verb": "set", "Node": {"Node": f"t{k}-{i}", "Address": ADDR}}}  # noqa: E731
    kv = lambda k, i: {"KV": {"Verb": "set", "Key": f"t{k}-{i}", "Value": "dg=="}}  # noqa: E731
    for label, ops in (("Node", [node]), ("KV", [kv]), ("Node and KV", [node, kv])):  # the last: alternating
        for k in (64, 65, 128, 129):
            st, tx = http("PUT", "/v1/txn", [ops[i % len(ops)](f"{len(label)}-{k}", i) for i in range(k)])
            pre = f"t{len(label)}-{k}-"
            got = [n["Node"] for n in json.loads(http("GET", "/v1/catalog/nodes")[1]) if n["Node"].startswith(pre)]
            got += json.loads(http("GET", f"/v1/kv/{pre}?keys")[1] or "[]")
            print(f"txn of {k} {label} operations: HTTP {st}, stored {len(got)}: {tx.strip()[:200]}", flush=True)
    for size in (524288, 524289):  # the same body size on both HTTP paths
        for path, body in (("/v1/catalog/register", {"Node": "", "Address": ADDR}),
                           ("/v1/txn", [{"Node": {"Verb": "set", "Node": {"Node": "", "Address": ADDR}}}])):
            node = body if isinstance(body, dict) else body[0]["Node"]["Node"]
            node["Node"] = "n" * (size - len(json.dumps(body)))
            st, tx = http("PUT", path, body)
            print(f"{path} with a body of {len(json.dumps(body))} bytes: HTTP {st}, stored "
                  f"{stored(path, node, None)}: {short(tx)[:300]}", flush=True)


{"limits": limits, "pernode": pernode}[sys.argv[2]]()
