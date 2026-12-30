#!/bin/sh
# compat-cli: runs the cases of record.sh with `unsu` against three unsu servers and a Consul client agent
# (compose profile `compat`) and compares the output with fixtures/cli/golden/.
#   fixtures/cli/compat.sh
# The agent is asked as in the recording, so `services` and `info` are compared too. Then a fresh cluster
# gets the commands that a server answers as well (ruling M7-Q37), and these must give the same files. Not
# `members -wan`, as only a server knows members there.
# What may differ is in compat-known-failures.txt. The output, and the agents' logs in cli-logs/, stay in
# target/compat/. Never beside the profile `reference`, nor beside fixtures/api/compat.sh and
# fixtures/dns/compat.sh: the addresses are the same.
set -eu
cd "$(dirname "$0")/../.."
OUT=target/compat
AGENT=10.89.240.31
SERVER=10.89.240.11
IMAGE=$(sed -n 's/^image = "\(.*\)"$/\1/p' devenv/image.lock)@$(sed -n 's/^digest = "\(.*\)"$/\1/p' devenv/image.lock)
# A compose project of its own, as in fixtures/api/compat.sh.
PROJECT=unsu-compat-cli
on_server() { podman exec -i "${PROJECT}_compat-server-1_1" "$@"; }
down() { ./dev compose -p "$PROJECT" --profile compat down -v >/dev/null 2>&1 || true; }
# Else `down` would take away the cluster of another run.
[ -z "$(podman ps -q --filter "name=^${PROJECT}_")" ] || {
    echo "compat.sh: containers of $PROJECT are running: another run, or \`./dev compose -p $PROJECT --profile compat down -v\`" >&2
    exit 1
}
trap down EXIT
trap 'exit 130' INT TERM

keep_logs() {
    mkdir -p "$OUT/cli-logs/$name"
    for i in 1 2 3; do cp "$OUT/server-$i/log" "$OUT/cli-logs/$name/server-$i"; done
    podman logs "${PROJECT}_compat-client_1" >"$OUT/cli-logs/$name/client-1" 2>&1
}
fail() {
    echo "compat.sh: $name: $1" >&2
    keep_logs || true
    exit 1
}
# The cases with a name like $3, asked of agent $2 in a new cluster, into $OUT/$1.
run() {
    name=$1
    down
    ./dev compose -p "$PROJECT" --profile compat up -d >>"$OUT/cli-logs/compose" 2>&1 || fail "no cluster"
    on_server sh -s <devenv/reference/ready.sh || fail "the cluster is not ready"
    # The client writes its addresses into the catalog up to some seconds after its health check is there.
    # shellcheck disable=SC2016
    on_server sh -c 'for i in $(seq 60); do curl -sf "$1" | grep -q lan_ipv4 && exit; sleep 1; done; exit 1' \
        sh "http://$SERVER:8500/v1/catalog/node/client-1" || fail "the client is not in the catalog as a whole"
    # --foreground: else Ctrl-C does not reach record.sh. -k: its trap waits for a `podman exec` that hangs,
    # which `down` ends with its container.
    CLUSTER=running CONTAINER="${PROJECT}_compat-server-1_1" PROGRAM=/opt/unsu/unsu ADDR="http://$2:8500" ONLY=$3 \
        VALIDATE="-v $PWD/$OUT/bin:/opt/unsu:ro,z $IMAGE /opt/unsu/unsu" \
        timeout --foreground -k 10 900 fixtures/cli/record.sh "$PWD/$OUT/$1" >>"$OUT/cli-logs/record" 2>&1 || fail "the cases did not end"
    # Each cluster has a random one.
    sed -i 's/unsu_group=[0-9a-f]*/unsu_group=<id>/' "$OUT/$1/members-detailed.stdout"
    keep_logs
}

rm -rf "$OUT/cli" "$OUT/cli-server" "$OUT/cli-logs" "$OUT/conf"
mkdir -p "$OUT/cli-logs" "$OUT/conf"
./dev sh -c "cargo build -p unsu -p xtask && install -D /cache/target/debug/unsu $OUT/bin/unsu"
run cli "$AGENT" .
run cli-server "$SERVER" '^(members($|-[^w])|catalog-(datacenters|nodes|services($|-tags|-node|-unknown))|kv|autopilot|raft)'
down
failed=
./dev cargo xtask fixtures compat-cli --recorded fixtures/cli/golden --actual "$OUT/cli" \
    --known fixtures/cli/compat-known-failures.txt --least 94 || failed="$failed (comparison)"
[ -n "$(ls "$OUT/cli-server")" ] || failed="$failed (no second pass)"
for file in "$OUT"/cli-server/*; do
    # An error has this prefix unless the server that is asked leads, which is a matter of chance.
    sed -i 's/rpc error making call: //' "$file"
    sed 's/rpc error making call: //' "$OUT/cli/${file##*/}" |
        diff -u --label "asked of the agent" --label "asked of a server" - "$file" ||
        failed="$failed ${file##*/}"
done
[ -z "$failed" ] || { echo "compat.sh: failed:$failed" >&2; exit 1; }
