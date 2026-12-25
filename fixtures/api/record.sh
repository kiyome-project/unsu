#!/bin/sh
# Records API scenarios against a fresh Consul 2.1.1 reference cluster each, so
# that no state from an earlier scenario leaks into a recording.
#   fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]
# OUTDIR defaults to fixtures/api/recorded; scenarios default to all.
# TARGET=server asks server-1 (10.89.240.11) while it leads, instead of the client agent; OUTDIR then defaults to
# fixtures/api/recorded-server.
# The recorder joins the compose network: the cluster publishes ports on loopback only.
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
case ${TARGET:-client} in
    client) ADDR=10.89.240.31 DEFAULT=fixtures/api/recorded ;;
    server) ADDR=10.89.240.11 DEFAULT=fixtures/api/recorded-server ;;
    *) echo "record.sh: TARGET is client or server" >&2; exit 2 ;;
esac
OUT=${1:-$DEFAULT}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- "$ROOT"/fixtures/api/scenarios/*.toml
api() { podman run --rm --network "$NET" --entrypoint curl "$IMAGE" -s "$@"; }
# Moves the leadership to server-1 and waits until the target says so.
lead() {
    n=0
    until [ "$(api http://$ADDR:8500/v1/status/leader)" = "\"$ADDR:8300\"" ]; do
        [ $((n % 10)) -ne 0 ] || api -X POST "http://$ADDR:8500/v1/operator/raft/transfer-leader?id=00000000-0000-4000-8000-000000000001" >/dev/null
        n=$((n + 1))
        [ $n -le 60 ] || { echo "record.sh: server-1 does not lead" >&2; exit 1; }
        sleep 1
    done
}
down() { "$ROOT/dev" compose --profile reference down -v >/dev/null 2>&1 || true; }
trap down EXIT
trap 'exit 130' INT TERM
# Compose project `unsu` (name: in devenv/compose.yaml) names the internal network unsu_ref;
# the client agent is 10.89.240.31 there (static, so no name lookup can leave the host).
NET=$(sed -n 's/^name: *//p' "$ROOT/devenv/compose.yaml")_ref
IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
for scenario in "$@"; do
    file="fixtures/api/scenarios/$(basename "$scenario")"
    down
    "$ROOT/dev" compose --profile reference up -d >/dev/null
    sh "$ROOT/devenv/reference/ready.sh"
    [ "$ADDR" = 10.89.240.31 ] || lead
    NETWORK=$NET "$ROOT/dev" cargo xtask fixtures record --target "http://$ADDR:8500" \
        --out "$OUT" "$file"
    down
done
