#!/bin/sh
# compat-dns: asks a cluster of unsu servers the queries of the recordings (fixtures/dns/recorded/) and
# compares the answers: one fresh cluster for the default dns_config and one for each variants/NAME.hcl.
#   fixtures/dns/compat.sh
# With CLIENT=unsu in the environment it asks a client agent of unsu beside them, as the recorder asked one of
# Consul.
# What may differ is in compat-known-failures.txt and compat-known-failures-client.txt. The answers, and
# the agents' logs of each cluster in logs/, stay in target/compat/. Never beside the profile `reference`, which record.sh starts, nor beside
# fixtures/api/compat.sh: the addresses are the same.
set -eu
cd "$(dirname "$0")/../.."
OUT=target/compat
PROFILE=compat
CONTAINER=compat-client
ASKED=10.89.240.11
KNOWN=compat-known-failures.txt
if [ "${CLIENT:-}" = unsu ]; then
    PROFILE=compat-client
    CONTAINER=compat-client-unsu
    ASKED=10.89.240.31
    KNOWN=compat-known-failures-client.txt
fi
# The Python that recorded, from its one pin.
IMAGE=$(sed -n 's/^IMAGE=//p' fixtures/dns/record.sh)
# A compose project of its own, as in fixtures/api/compat.sh.
PROJECT=unsu-compat-dns
on_server() { podman exec -i "${PROJECT}_compat-server-1_1" "$@"; }
down() { ./dev compose -p "$PROJECT" --profile "$PROFILE" down -v >/dev/null 2>&1 || true; }
# Else `down` would take away the cluster of another run.
[ -z "$(podman ps -q --filter "name=^${PROJECT}_")" ] || {
    echo "compat.sh: containers of $PROJECT are running: another run, or \`./dev compose -p $PROJECT --profile $PROFILE down -v\`" >&2
    exit 1
}
trap down EXIT
trap 'exit 130' INT TERM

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
# A new cluster with the dns_config block of file $1, or the default without one, and the recorded data.
start() {
    down
    rm -rf "$OUT/conf"
    mkdir "$OUT/conf"
    [ -z "$1" ] || sed -n '/^dns_config {/,$p' "$1" >"$OUT/conf/dns.hcl"
    ./dev compose -p "$PROJECT" --profile "$PROFILE" up -d >>"$OUT/logs/compose" 2>&1 || fail "no cluster"
    on_server sh -s <devenv/reference/ready.sh || fail "the cluster is not ready"
    on_server sh -s "http://$ASKED:8500" <fixtures/dns/setup.sh || fail "the data is not registered"
    sleep 2 # as record.sh; a PTR answer may be a second old
}
# Asks the queries of $1.txt $2 times and normalises the answers in mode $3 into $4.jsonl. The comparison
# names what is missing when this fails. A server that is silent costs 3 s for each query, hence the timeout:
# the job has to end by itself, with logs.
ask() {
    # shellcheck disable=SC2016 # expanded in the container
    podman run --rm --timeout 600 --network "${PROJECT}_ref" -v "$PWD/fixtures/dns:/d:ro,z" "$IMAGE" sh -c \
        'python -I /d/query.py "$1" 8600 "/d/$2.txt" "$3" | python -I /d/normalise.py "$4"' \
        ask "$ASKED" "$1" "$2" "$3" >"$OUT/recorded/$4.jsonl" || lost="$lost $4"
}

rm -rf "$OUT/recorded" "$OUT/logs"
mkdir -p "$OUT/recorded" "$OUT/logs"
./dev sh -c "cargo build -p unsu -p xtask && install -D /cache/target/debug/unsu $OUT/bin/unsu"
lost=
name=queries
start ""
ask queries 1 recorded queries
ask shuffle 60 ordering ordering
# 60 repeats miss one of 6 orders about once in 2000 runs, so a difference is asked again before it counts.
# The first answers stay in logs/. After a failure nothing is asked again: the run fails anyway.
if [ -z "$lost" ] && ! cmp -s "$OUT/recorded/ordering.jsonl" fixtures/dns/recorded/ordering.jsonl; then
    echo "compat.sh: ordering differs, so it is asked again; the first answers are in $OUT/logs/ordering-first.jsonl" >&2
    cp "$OUT/recorded/ordering.jsonl" "$OUT/logs/ordering-first.jsonl"
    ask shuffle 60 ordering ordering
fi
keep_logs
for file in fixtures/dns/variants/*.hcl; do
    name=variant-$(basename "$file" .hcl)
    start "$file"
    ask variants 1 recorded "$name"
    keep_logs
done
down
./dev cargo xtask fixtures compat-dns --recorded fixtures/dns/recorded --actual "$OUT/recorded" \
    --known "fixtures/dns/$KNOWN" || lost="$lost (comparison)"
[ -z "$lost" ] || { echo "compat.sh: failed:$lost" >&2; exit 1; }
