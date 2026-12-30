#!/usr/bin/env bash
# Leadership transfers of unsu servers in containers of their own (rulings M8-Q7, Q20): `transfer.sh UNSU [SERVERS [MULTIPLIER]]`
# Each server is named in turn, ten times in all, beside a client that writes all the time. Then a server that is frozen is named.
# An internal network with static addresses, no port published; needs rootless podman, curl, jq. Goes to logs/transfer-SERVERS.txt.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
UNSU=$(realpath "$1") SERVERS=${2:-3} MULTIPLIER=${3:-5}
NET=unsu_m8transfer PRE=m8transfer- P=10.92.97.1 # s1 is 10.92.97.11
IMAGE=$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")
TMP=$(mktemp -d)
cd "$TMP" # conmon leaves a file `oom` where it is started
all=$(seq "$SERVERS")
clean() {
    touch "$TMP/stop" && wait || true
    for n in $all; do podman rm -f -v -t 0 "$PRE$n" >/dev/null 2>&1 || true; done
    podman network rm "$NET" >/dev/null 2>&1 || true
    rm -rf "$TMP"
}
trap clean EXIT
podman network create --internal --subnet 10.92.97.0/24 "$NET" >/dev/null
http() { podman unshare --rootless-netns curl -s --max-time 60 "$@" || true; }
url() { echo "http://$P$1:8500$2"; }
for n in $all; do
    mkdir "$TMP/$n"
    cat >"$TMP/$n/c.hcl" <<HCL
server = true
node_name = "s$n"
bootstrap_expect = $SERVERS
data_dir = "/d/data"
bind_addr = "$P$n"
client_addr = "$P$n"
retry_join = [$(for i in $all; do printf '"%s%s", ' "$P" "$i"; done)]
ports { dns = -1 serf_wan = -1 }
performance { raft_multiplier = $MULTIPLIER }
HCL
    podman run -d --name "$PRE$n" --network "$NET" --ip "$P$n" -v "$TMP/$n:/d:z" -v "$UNSU:/unsu:ro,z" "$IMAGE" \
        /unsu agent -config-file /d/c.hcl >/dev/null
done
leader() { http "$(url "$1" /v1/status/leader)" | sed -n "s/^\"$P\([0-9]\):8300\"$/\1/p"; }
until L=$(leader 1) && [ -n "$L" ] && [ "$(http "$(url 1 /v1/operator/raft/configuration)" | jq '[.Servers[] | select(.Voter)] | length')" = "$SERVERS" ]; do
    sleep 1
done
id() { http "$(url "$L" /v1/operator/raft/configuration)" | jq -r --arg n "s$1" '.Servers[] | select(.Node == $n).ID'; }
transfer() { # the answer, its code and time
    http -w ' %{http_code} %{time_total} s' -X POST "$(url "$1" "/v1/operator/raft/transfer-leader?id=$2")"
}
# One key after the other through server 1, each a create only; the longest time between two that were done. One process, as podman
# itself can take seconds to start one.
cat >"$TMP/writer" <<'SH'
n=0 longest=0 last=$(date +%s%3N)
while [ ! -e "$1/stop" ]; do
    n=$((n + 1))
    [ "$(curl -s --max-time 60 -X PUT "$2/v1/kv/w/$n?cas=0" -d "$n")" = true ] || continue
    echo "w/$n" >>"$1/done"
    t=$(date +%s%3N)
    [ $((t - last)) -le "$longest" ] || longest=$((t - last))
    last=$t
    echo "$longest" >"$1/longest"
done
SH
sleep $((2 * MULTIPLIER))
echo "$SERVERS servers, raft_multiplier $MULTIPLIER, the leader is s$L"
podman unshare --rootless-netns bash "$TMP/writer" "$TMP" "$(url 1 "")" &
hits=0
for trial in $(seq 10); do
    x=$((L % SERVERS + 1))
    said=$(transfer "$L" "$(id "$x")")
    L=$(leader "$x")
    [ "$L" != "$x" ] || hits=$((hits + 1))
    echo "$trial: named s$x, s$L leads: $said"
    until [ "$(leader 1)" = "$L" ]; do sleep 0.1; done
done
echo "$hits of 10; the longest time without a write: $(cat "$TMP/longest") ms"
sleep $((2 * MULTIPLIER))
x=$((L % SERVERS + 1))
[ "$x" != 1 ] || x=2
[ "$x" != "$L" ] || x=3
X=$(id "$x")
podman pause "$PRE$x" >/dev/null
said=$(transfer "$L" "$X")
echo "frozen s$x named, s$(leader "$L") leads: $said; the longest time without a write since the start: $(cat "$TMP/longest") ms"
podman unpause "$PRE$x" >/dev/null
touch "$TMP/stop"
wait
sleep 2
http "$(url "$(leader 1)" '/v1/kv/w/?keys&consistent')" | jq -r '.[]' | sort >"$TMP/there"
echo "$(wc -l <"$TMP/done") writes acknowledged, $(sort "$TMP/done" | comm -23 - "$TMP/there" | wc -l) of them lost"
