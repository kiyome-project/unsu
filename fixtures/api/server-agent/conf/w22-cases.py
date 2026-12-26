#!/usr/bin/env python3
"""The cases of item w22 of run.sh.
usage: w22-cases.py DIR          writes DIR/<s|c>-NN/{title,flags,c.json} for a server or client agent, and DIR/register.json
       w22-cases.py text         masks long texts of stdin: 20 or more equal characters are <c*N>
       w22-cases.py node [FILE]  shows a /v1/catalog/node answer on stdin, compared with the node_meta of FILE
"""
import json
import pathlib
import re
import sys


def mask(s):
    return re.sub(r"(.)\1{19,}", lambda m: f"<{m[1]}*{len(m[0])}>", s)


def pairs(n):
    return {f"k{i:02}": "v" for i in range(1, n + 1)}


def cases(out):
    n = 0

    def case(title, conf=None, flags=(), who="s"):
        nonlocal n
        n += 1
        d = out / f"{who}-{n:02}"
        d.mkdir()
        (d / "title").write_text(title)
        (d / "flags").write_text("".join(f + "\n" for f in flags))
        if conf is not None:
            (d / "c.json").write_text(json.dumps(conf))

    long = [(f"a key of {k} bytes", {"k" * k: "v"}) for k in (128, 129)] + [(f"a value of {k} bytes", {"k": "v" * k}) for k in (512, 513)]
    odd = [("a value of 256 times e acute, 512 bytes", {"k": "é" * 256}), ("257 times, 514 bytes", {"k": "é" * 257}), ("an empty value", {"k": ""}), ("65 pairs, one key a.b", {**pairs(64), "a.b": "v"})]
    keys = [(f"the key {json.dumps(k, ensure_ascii=False)}", {k: "v"}) for k in ("", "a.b", "a b", "é", "a_b-C", "consul-x", "consul-version", "consul-network-segment", "Consul-x", "rfc1035-x")]
    for title, meta in [(f"{k} pairs", pairs(k)) for k in (64, 65)] + long + odd + keys:
        case(f"node_meta in a file: {title}", {"node_meta": meta})
    for title, meta in [(f"{k} pairs", pairs(k)) for k in (64, 65)] + long:
        case(f"-node-meta: {title}", None, [f"-node-meta={k}:{v}" for k, v in meta.items()])
    for f in (":v", "k", "k:", "k:a:b", "a.b:v", "consul-x:v"):
        case(f"-node-meta={f}", None, [f"-node-meta={f}"])
    case("64 pairs in a file and one more with -node-meta", {"node_meta": pairs(64)}, ["-node-meta=x:v"])
    case("64 pairs in a file and one of them again with -node-meta", {"node_meta": pairs(64)}, ["-node-meta=k01:flag"])
    for title, t in (("an unknown name", {"x": "192.0.2.1"}), ("a value that is no address", {"x": "nope"}), ("an empty name and an empty value", {"": "192.0.2.1", "y": ""}), ("the names a.b, consul-x and a b", {"a.b": "1", "consul-x": "2", "a b": "3"}),
                     ("lan and wan", {"lan": "192.0.2.1", "wan": "192.0.2.2"}), ("lan as nope", {"lan": "nope"}), ("lan_ipv4 and wan_ipv4", {"lan_ipv4": "192.0.2.3", "wan_ipv4": "192.0.2.4"}), ("1000 names", {f"t{i:04}": "192.0.2.1" for i in range(1000)}), ("a name and a value of 10000 bytes", {"n" * 10000: "a" * 10000})):
        case(f"tagged_addresses in a file: {title}", {"tagged_addresses": t})
    for title, meta in (("64 pairs", pairs(64)), ("65 pairs", pairs(65)), ("a value of 513 bytes", {"k": "v" * 513}), ("the key \"consul-x\"", {"consul-x": "v"})):
        case(f"node_meta in a file: {title}", {"node_meta": meta}, (), "c")
    case("tagged_addresses in a file: an unknown name and lan", {"tagged_addresses": {"x": "nope", "lan": "192.0.2.1"}}, (), "c")
    (out / "register.json").write_text(json.dumps({"Node": "ext", "Address": "192.0.2.9", "NodeMeta": {**pairs(65), "k01": "v" * 513}}))


def node(sent):
    t = sys.stdin.read()
    if not t.startswith("{"):
        print("    not in the catalog:", t.strip())
        return
    v = json.loads(t)["Node"]
    own = {k: x for k, x in v["Meta"].items() if k.startswith("consul-")}
    rest = {k: x for k, x in v["Meta"].items() if k not in own}
    print(f"    the catalog has {len(rest)} pairs: {mask(json.dumps(dict(sorted(rest.items())), ensure_ascii=False)) if len(rest) < 5 else 'k01 is ' + mask(json.dumps(rest['k01']))}, and {json.dumps(dict(sorted(own.items())))}", end="")
    if sent and "node_meta" in sent:
        print(f"; the file's pairs as they were: {'yes' if sent['node_meta'].items() <= v['Meta'].items() else 'no'}")
    else:
        print()
    a = v["TaggedAddresses"] or {}
    if len(sys.argv) == 2 or sent and "tagged_addresses" in sent:
        new = {k: x for k, x in sorted(a.items()) if not k.startswith("t0")}
        print(f"    TaggedAddresses, {len(a)} names, those not t0...: {mask(json.dumps(new))}")
    if sent and "tagged_addresses" in sent:
        print(f"    Address {v['Address']}")


if sys.argv[1] == "text":
    for line in mask(sys.stdin.read()).splitlines():
        if line.strip():
            print("    " + line)
elif sys.argv[1] == "node":
    f = pathlib.Path(sys.argv[2]) if len(sys.argv) > 2 else None
    node(json.loads(f.read_text()) if f and f.exists() else None)
else:
    cases(pathlib.Path(sys.argv[1]))
