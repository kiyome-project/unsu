#!/bin/sh
# compat-api: replays the API scenarios against a fresh cluster of unsu servers each and compares
# them with the recordings of a Consul 2.1.1 server that leads (fixtures/api/recorded-server/).
#   fixtures/api/compat.sh [SCENARIO ...]       such as `status kv`; all without a name
# With CLIENT=unsu in the environment it asks a client agent of unsu beside them instead, and compares with
# the recordings of a Consul client agent (fixtures/api/recorded/).
# What may differ is in compat-known-failures.txt and compat-known-failures-client.txt. The
# recordings, and the agents' logs of each scenario in logs/, stay in target/compat/. Never beside the profile `reference`, which
# record.sh starts: the addresses are the same.
set -eu
cd "$(dirname "$0")/../.."
OUT=target/compat
PROFILE=compat
CONTAINER=compat-client
API=http://10.89.240.11:8500
RECORDED=fixtures/api/recorded-server
KNOWN=compat-known-failures.txt
if [ "${CLIENT:-}" = unsu ]; then
    PROFILE=compat-client
    CONTAINER=compat-client-unsu
    API=http://10.89.240.31:8500
    RECORDED=fixtures/api/recorded
    KNOWN=compat-known-failures-client.txt
fi
if [ $# -eq 0 ]; then
    for file in fixtures/api/scenarios/*.toml; do set -- "$@" "$(basename "$file" .toml)"; done
fi
# A compose project of its own: `down -v` removes every volume and network of its project, those of
# the other profiles too.
PROJECT=unsu-compat
# Runs a command in the container of server-1, whose localhost:8500 is unsu's.
on_server() { podman exec -i "${PROJECT}_compat-server-1_1" "$@"; }
down() { ./dev compose -p "$PROJECT" --profile "$PROFILE" down -v >/dev/null 2>&1 || true; }
# Else `down` would take away the cluster of another run.
[ -z "$(podman ps -q --filter "name=^${PROJECT}_")" ] || {
    echo "compat.sh: containers of $PROJECT are running: another run, or \`./dev compose -p $PROJECT --profile $PROFILE down -v\`" >&2
    exit 1
}
trap down EXIT
trap 'exit 130' INT TERM

leads() { [ "$(on_server curl -s "$API/v1/status/leader")" = '"10.89.240.11:8300"' ]; }
# A new cluster with a leader, four members and four passing serfHealth, led by server-1.
# `?id=` does not decide who leads next (M4c-Q139): it is the server that waits least for a
# leader, and it draws that time once, at its start. So a cluster gets one transfer.
start() {
    down
    ./dev compose -p "$PROJECT" --profile "$PROFILE" up -d >>"$OUT/logs/compose" 2>&1
    on_server sh -s <devenv/reference/ready.sh || return 1
    leads || on_server curl -s -X POST "$API/v1/operator/raft/transfer-leader?id=00000000-0000-4000-8000-000000000001" >/dev/null
    for _ in 1 2 3 4 5; do
        ! leads || return 0
        sleep 1
    done
    echo "compat.sh: server-1 does not lead, so again" >&2
    return 1
}
keep_logs() {
    mkdir -p "$OUT/logs/$name"
    for i in 1 2 3; do cp "$OUT/server-$i/log" "$OUT/logs/$name/server-$i"; done
    podman logs "${PROJECT}_${CONTAINER}_1" >"$OUT/logs/$name/client-1" 2>&1
    [ "$CONTAINER" = compat-client ] || cp "$OUT/client-1/log" "$OUT/logs/$name/client-1"
}
fail() {
    echo "compat.sh: $name: $1" >&2
    keep_logs || true
    exit 1
}
coordinates() { on_server curl -s "$API/v1/coordinate/nodes" | grep -o '"Node":' | wc -l; }

# conf/ stays empty: fixtures/dns/compat.sh puts the dns_config of a variant there.
rm -rf "$OUT/recorded" "$OUT/scenarios" "$OUT/logs" "$OUT/conf"
mkdir -p "$OUT/recorded" "$OUT/scenarios" "$OUT/logs" "$OUT/conf"
./dev sh -c "cargo build -p unsu -p xtask && install -D /cache/target/debug/unsu $OUT/bin/unsu"
lost=
for name in "$@"; do
    n=1
    until start; do
        n=$((n + 1))
        [ $n -le 15 ] || fail "no cluster that server-1 leads"
    done
    n=0
    until [ "$name" != coordinate-cluster ] || [ "$(coordinates)" -eq 4 ]; do
        n=$((n + 1))
        [ $n -le 60 ] || fail "not every node has a coordinate"
        sleep 1
    done
    # The recorder gives up at the first status that is not the expected one. So it is not told:
    # the comparison sees each status, and the steps after it.
    sed '/^expect_status *=/d' "fixtures/api/scenarios/$name.toml" >"$OUT/scenarios/$name.toml"
    # The others go on after one that cannot be recorded.
    NETWORK=${PROJECT}_ref ./dev cargo xtask fixtures record --target "$API" \
        --out "$OUT/recorded" "$OUT/scenarios/$name.toml" || lost="$lost $name"
    keep_logs
done
down
./dev cargo xtask fixtures compat --recorded "$RECORDED" --actual "$OUT/recorded" \
    --known "fixtures/api/$KNOWN" "$@" || lost="$lost (comparison)"
[ -z "$lost" ] || { echo "compat.sh: failed:$lost" >&2; exit 1; }
