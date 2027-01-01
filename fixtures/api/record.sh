#!/bin/sh
# Records API scenarios against a fresh Consul 2.1.1 reference cluster each, so
# that no state from an earlier scenario leaks into a recording.
#   fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]
# OUTDIR defaults to fixtures/api/recorded; scenarios default to all.
# TARGET=server asks server-1 while it leads, instead of the client agent; OUTDIR then defaults to
# fixtures/api/recorded-server.
# The cluster is the profile `reference` in a compose project and a subnet of its own, `unsu-record` and
# 10.92.240.0/24, without the ports on loopback: a cluster of `./dev compose --profile reference` can run
# beside it, and `down -v` does not touch it. The recordings have the addresses of the profile, 10.89.240.0/24.
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
case ${TARGET:-client} in
    client) ADDR=10.92.240.31 DEFAULT=fixtures/api/recorded ;;
    server) ADDR=10.92.240.11 DEFAULT=fixtures/api/recorded-server ;;
    *) echo "record.sh: TARGET is client or server" >&2; exit 2 ;;
esac
OUT=${1:-$DEFAULT}
[ $# -gt 0 ] && shift
cd "$ROOT"
[ $# -gt 0 ] || set -- fixtures/api/scenarios/*.toml
PROJECT=unsu-record
SERVER_1=${PROJECT}_consul-server-1_1
# Else `down` would take away the cluster of another run.
[ -z "$(podman ps -q --filter "name=^${PROJECT}_")" ] || {
    echo "record.sh: containers of $PROJECT are running: another run, or one that was killed" >&2
    exit 1
}
# A copy of the profile with the other addresses, in a directory that ./dev sees too.
COPY=target/record
rm -rf "$COPY"
mkdir -p "$COPY/reference" "$COPY/scenarios"
there() { sed 's/10\.89\.240\./10.92.240./g' "$1" >"$COPY/$2"; }
there devenv/compose.yaml compose.yaml
there devenv/reference/server.hcl reference/server.hcl
there devenv/reference/client.hcl reference/client.hcl

compose() { podman compose --file "$ROOT/$COPY/compose.yaml" -p "$PROJECT" --profile reference "$@"; }
on_server() { podman exec -i "$SERVER_1" "$@"; }
# Moves the leadership to server-1 and waits until the target says so.
lead() {
    n=0
    until [ "$(on_server curl -s http://$ADDR:8500/v1/status/leader)" = "\"$ADDR:8300\"" ]; do
        [ $((n % 10)) -ne 0 ] || on_server curl -s -X POST "http://$ADDR:8500/v1/operator/raft/transfer-leader?id=00000000-0000-4000-8000-000000000001" >/dev/null
        n=$((n + 1))
        [ $n -le 60 ] || { echo "record.sh: server-1 does not lead" >&2; exit 1; }
        sleep 1
    done
}
down() { compose down -v >/dev/null 2>&1 || true; }
trap down EXIT
trap 'exit 130' INT TERM
for scenario in "$@"; do
    name=$(basename "$scenario" .toml)
    there "fixtures/api/scenarios/$name.toml" "scenarios/$name.toml"
    down
    compose up -d consul-server-1 consul-server-2 consul-server-3 consul-client >/dev/null
    on_server sh -s <devenv/reference/ready.sh
    [ "$ADDR" = 10.92.240.31 ] || lead
    NETWORK=${PROJECT}_ref ./dev cargo xtask fixtures record --target "http://$ADDR:8500" \
        --out "$COPY/recorded" "$COPY/scenarios/$name.toml"
    down
    # In the container, as OUTDIR can be one of its directories.
    # shellcheck disable=SC2016 # expanded there
    ./dev sh -c 'mkdir -p "$1" && sed "s/10\.92\.240\./10.89.240./g" "$2" >"$1/$3"' sh \
        "$OUT" "$COPY/recorded/$name.json" "$name.json"
done
