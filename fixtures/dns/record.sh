#!/bin/sh
# Records the DNS fixtures twice against fresh reference clusters and checks that both agree.
# Usage: fixtures/dns/record.sh [OUTDIR]   (default fixtures/dns/recorded)
# Requires podman; the reference cluster must not be running (it is taken down at the end).
set -eu
HERE=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
ROOT=$(CDPATH='' cd -- "$HERE/../.." && pwd)
OUT=${1:-$HERE/recorded}
# python:3.15-slim, pinned by digest (the DNS client runs from this image)
IMAGE=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d
TMP=$(mktemp -d)
trap '"$ROOT/dev" compose --profile reference down -v >/dev/null 2>&1; rm -rf "$TMP"' EXIT
mkdir -p "$OUT"

run() { # $1 = run number
    "$ROOT/dev" compose --profile reference down -v >/dev/null 2>&1 || true
    "$ROOT/dev" compose --profile reference up -d >/dev/null 2>&1
    "$ROOT/devenv/reference/ready.sh" --timeout 120
    sh "$HERE/setup.sh"
    sleep 2
    for set in queries:1 shuffle:60; do
        name=${set%:*}; n=${set#*:}
        podman run --rm --network unsu_default -v "$HERE:/d:ro,Z" "$IMAGE" \
            python -I /d/query.py consul-client 8600 "/d/$name.txt" "$n" > "$TMP/$name.$1.raw"
    done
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
assert load("ordering.1") == load("ordering.2"), "orderings differ"
print(f"queries: {len(a)} records agree after normalisation; {same_hex} byte-identical raw responses")
PY
cp "$TMP/queries.1" "$OUT/queries.jsonl"
cp "$TMP/ordering.1" "$OUT/ordering.jsonl"
