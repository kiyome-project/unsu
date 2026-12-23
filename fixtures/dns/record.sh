#!/bin/sh
# Records the DNS fixtures twice against fresh reference clusters and checks that both agree.
# Besides the reference client (queries.txt, shuffle.txt) it records variants.txt against one extra client agent
# per variants/NAME.hcl (a dns_config change), started here as a container on unsu_ref only (static IP from the
# file's bind_addr, no published ports) and removed again.
# Usage: fixtures/dns/record.sh [OUTDIR]   (default fixtures/dns/recorded)
# Requires podman; the reference cluster must not be running (it is taken down at the end).
set -eu
HERE=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
ROOT=$(CDPATH='' cd -- "$HERE/../.." && pwd)
OUT=${1:-$HERE/recorded}
# python:3.15-slim, pinned by digest (the DNS client runs from this image)
IMAGE=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d
# consul 2.1.1, the digest of devenv/compose.yaml
CONSUL=docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04
TMP=$(mktemp -d)
rmvar() { for f in "$HERE"/variants/*.hcl; do podman rm -f -v "unsu-dnsvar-$(basename "$f" .hcl)" >/dev/null 2>&1 || true; done; }
trap 'rmvar; "$ROOT/dev" compose --profile reference down -v >/dev/null 2>&1; rm -rf "$TMP"' EXIT
trap 'exit 1' INT TERM # so the EXIT trap also runs when interrupted
mkdir -p "$OUT"

run() { # $1 = run number
    rmvar
    "$ROOT/dev" compose --profile reference down -v >/dev/null 2>&1 || true
    "$ROOT/dev" compose --profile reference up -d >/dev/null 2>&1
    "$ROOT/devenv/reference/ready.sh" --timeout 120
    sh "$HERE/setup.sh"
    sleep 2
    for set in queries:1 shuffle:60; do
        name=${set%:*}; n=${set#*:}
        podman run --rm --network unsu_ref -v "$HERE:/d:ro,Z" "$IMAGE" \
            python -I /d/query.py 10.89.240.31 8600 "/d/$name.txt" "$n" > "$TMP/$name.$1.raw"
    done
    for f in "$HERE"/variants/*.hcl; do
        v=$(basename "$f" .hcl)
        ip=$(sed -n 's/^bind_addr *= *"\([0-9.]*\)".*/\1/p' "$f")
        podman run -d --rm --name "unsu-dnsvar-$v" --network unsu_ref --ip "$ip" -v "$f:/consul/config/c.hcl:ro,Z" "$CONSUL" \
            agent "-node=variant-$v" "-node-id=$(printf '00000000-0000-4000-8000-%012d' "${ip##*.}")" -config-file=/consul/config/c.hcl >/dev/null
    done
    for f in "$HERE"/variants/*.hcl; do
        v=$(basename "$f" .hcl); ip=$(sed -n 's/^bind_addr *= *"\([0-9.]*\)".*/\1/p' "$f")
        n=0
        until podman exec "unsu-dnsvar-$v" consul catalog nodes 2>/dev/null | grep -q "variant-$v"; do
            n=$((n + 1)); [ $n -le 60 ] || { echo "record: variant $v did not join" >&2; exit 1; }; sleep 1
        done
        podman run --rm --network unsu_ref -v "$HERE:/d:ro,Z" "$IMAGE" \
            python -I /d/query.py "$ip" 8600 /d/variants.txt 1 > "$TMP/var-$v.$1.raw"
        python3 "$HERE/normalise.py" recorded < "$TMP/var-$v.$1.raw" > "$TMP/var-$v.$1"
    done
    rmvar
    python3 "$HERE/normalise.py" recorded < "$TMP/queries.$1.raw" > "$TMP/queries.$1"
    python3 "$HERE/normalise.py" ordering < "$TMP/shuffle.$1.raw" > "$TMP/ordering.$1"
}
run 1
run 2
python3 - "$TMP" <<'PY'
import json, sys
t = sys.argv[1]
def load(f): return [json.loads(l) for l in open(f"{t}/{f}")]
a, b = load("queries.1"), load("queries.2")
assert len(a) == len(b)
same_hex = 0
for x, y in zip(a, b):
    same_hex += x.get("response_hex") == y.get("response_hex")
    x.pop("response_hex", None); y.pop("response_hex", None)
    assert x == y, f"recordings differ for {x['query']}"
import glob, os
for f in sorted(glob.glob(f"{t}/var-*.1")):
    va, vb = load(os.path.basename(f)), load(os.path.basename(f)[:-1] + "2")
    assert len(va) == len(vb)
    for x, y in zip(va, vb):
        x.pop("response_hex", None); y.pop("response_hex", None)
        assert x == y, f"variant recordings differ for {os.path.basename(f)}: {x['query']}"
    print(f"{os.path.basename(f)[4:-2]}: {len(va)} records agree")
assert load("ordering.1") == load("ordering.2"), "orderings differ"
print(f"queries: {len(a)} records agree after normalisation; {same_hex} byte-identical raw responses")
PY
cp "$TMP/queries.1" "$OUT/queries.jsonl"
cp "$TMP/ordering.1" "$OUT/ordering.jsonl"
for f in "$TMP"/var-*.1; do cp "$f" "$OUT/variant-$(basename "$f" .1 | sed 's/^var-//').jsonl"; done
