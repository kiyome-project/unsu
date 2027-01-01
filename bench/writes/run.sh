#!/bin/sh
# Writes at the leader of three unsu servers whose disks take SYNC_US for each sync, and the syncs of each
# server. The data is on a tmpfs, so the disk of the host is not in the figures.
#   bench/writes/run.sh SYNC_US CLIENTS PER_SECOND SECONDS kv|register
# The program is $UNSU, by default target/compat/bin/unsu, as fixtures/api/compat.sh builds it (not optimised).
set -eu
[ $# -eq 5 ] || { sed -n 's/^#   //p' "$0" >&2; exit 2; }
cd "$(dirname "$0")/../.."
UNSU=$(realpath "${UNSU:-target/compat/bin/unsu}")
NAME=unsu-bench-writes
NET=10.92.241
OUT=target/bench-writes
IMAGE=$(sed -n 's/.*image: \(ghcr.io[^ ]*\).*/\1/p' devenv/compose.yaml | head -n 1)
on() { i=$1; shift; podman exec "$NAME-$i" "$@"; }
down() {
    for i in 1 2 3; do podman rm -fv "$NAME-$i" >/dev/null 2>&1 || true; done
    podman network rm "$NAME" >/dev/null 2>&1 || true
}
syncs() { for i in 1 2 3; do on "$i" sh -c 'wc -c </consul/syncs'; done | tr '\n' ' '; }
[ -z "$(podman ps -q --filter "name=^$NAME-")" ] || { echo "run.sh: another run is there" >&2; exit 1; }
trap down EXIT
trap 'exit 130' INT TERM
mkdir -p "$OUT"
./dev cc -O2 -Wall -shared -fPIC -o "$OUT/slow_sync.so" bench/writes/slow_sync.c
sed "s/10\.89\.240\./$NET./g" devenv/reference/server.hcl >"$OUT/server.hcl"
cp bench/writes/load.py "$OUT/"
down
podman network create --internal --subnet "$NET.0/24" "$NAME" >/dev/null
for i in 1 2 3; do
    podman run -d --init --name "$NAME-$i" --network "$NAME" --ip "$NET.1$i" --dns-search . \
        --tmpfs /consul:rw,mode=1777 -e "SLOW_US=$1" -v "./$OUT:/bench:ro,z" -v "$UNSU:/unsu:ro,z" "$IMAGE" \
        sh -c "LD_PRELOAD=/bench/slow_sync.so exec /unsu agent -node=server-$i -config-file=/bench/server.hcl 2>/consul/log" >/dev/null
done
n=0
until LEADER=$(on 1 curl -s "http://$NET.11:8500/v1/status/leader" | sed -n 's/^"\(.*\):8300"$/\1/p') && [ -n "$LEADER" ]; do
    n=$((n + 1))
    [ $n -le 60 ] || { echo "run.sh: no leader" >&2; exit 1; }
    sleep 1
done
# The servers' own first writes.
sleep 5
i=${LEADER#"$NET.1"}
before=$(syncs)
on "$i" python3 -I /bench/load.py "$LEADER" "$2" "$3" "$4" "$5"
echo "syncs of $1 us; the leader is server $i; before: $before after: $(syncs)"
echo "elections seen: $(on "$i" grep -c 'new Raft leader' /consul/log)"
