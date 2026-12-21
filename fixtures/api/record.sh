#!/bin/sh
# Records API scenarios against a fresh Consul 2.1.1 reference cluster each, so
# that no state from an earlier scenario leaks into a recording.
#   fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]
# OUTDIR defaults to fixtures/api/recorded; scenarios default to all.
# The recorder joins the compose network: the cluster publishes ports on loopback only.
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:-fixtures/api/recorded}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- "$ROOT"/fixtures/api/scenarios/*.toml
down() { "$ROOT/dev" compose --profile reference down -v >/dev/null 2>&1 || true; }
trap down EXIT
trap 'exit 130' INT TERM
# Compose project `unsu` (name: in devenv/compose.yaml) names the internal network unsu_ref;
# the client agent is 10.89.240.31 there (static, so no name lookup can leave the host).
NET=$(sed -n 's/^name: *//p' "$ROOT/devenv/compose.yaml")_ref
for scenario in "$@"; do
    file="fixtures/api/scenarios/$(basename "$scenario")"
    down
    "$ROOT/dev" compose --profile reference up -d >/dev/null
    sh "$ROOT/devenv/reference/ready.sh"
    NETWORK=$NET "$ROOT/dev" cargo xtask fixtures record --target http://10.89.240.31:8500 \
        --out "$OUT" "$file"
    down
done
