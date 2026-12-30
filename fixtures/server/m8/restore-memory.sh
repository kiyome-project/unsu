#!/usr/bin/env bash
# What a restore does to servers with a memory limit (ruling M8-Q6). Three unsu servers in containers of their own.
#   restore-memory.sh UNSU make BACKUP            a backup of 200 MB of random values and 600 000 small checks
#   restore-memory.sh UNSU peak BACKUP [MEM]      into an empty and then into a full cluster: the peak of each server
#   restore-memory.sh UNSU leader BACKUP LOW      all three have LOW: it is the leader's check that ends the leader
#   restore-memory.sh UNSU apply BACKUP LOW [MEM] the leader has MEM (4g) and the others LOW, so the kernel ends them in the
#                                                 apply; then all three with LOW, then all three with MEM
#   restore-memory.sh UNSU back BACKUP LOW [MEM]  as apply, but then new servers with LOW and the newest snapshot from before
#   restore-memory.sh UNSU damaged BACKUP [MEM]   an archive that is damaged after the leader's check stops all three (ruling
#                                                 M8-Q5); then new servers, with the newest snapshot from before, then BACKUP.
#                                                 For this one UNSU is a build with two more lines after the check in
#                                                 `Server::restore_in`: with M8_DAMAGE set, `archive[len / 2] ^= 0x10`
# UNSU is a release build. An internal network with static addresses, no port published; needs rootless podman, curl, jq.
# What each item said is in logs/restore-memory-ITEM.txt.
# The directories of the servers are in $TMPDIR, which must be on a disk (a tmpfs counts as their memory), and go at the end.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
UNSU=$(realpath "$1") ITEM=$2 BACKUP=$(realpath -m "$3")
NET=unsu_m8mem PRE=m8mem- P=10.92.85.1 # s1 is 10.92.85.11
IMAGE=$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")
TMP=$(mktemp -d)
cd "$TMP" # conmon leaves a file `oom` where it is started
clean() {
    for n in 1 2 3; do podman rm -f -v -t 0 "$PRE$n" >/dev/null 2>&1 || true; done
    podman network rm "$NET" >/dev/null 2>&1 || true
    rm -rf "$TMP"
}
trap clean EXIT
podman network create --internal --subnet 10.92.85.0/24 "$NET" >/dev/null
T0=$(date +%s)
say() { printf '%4d s  %s\n' $(($(date +%s) - T0)) "$*"; }
http() { podman unshare --rootless-netns curl -s --max-time "${WAIT:-20}" "$@" || true; }
url() { echo "http://$P$1:8500$2"; }

# start N MEMORY: a server with its data in $TMP/N
start() {
    mkdir -p "$TMP/$1"
    podman rm -f -v -t 0 "$PRE$1" >/dev/null 2>&1 || true
    cat >"$TMP/$1/c.hcl" <<HCL
server = true
node_name = "s$1"
bootstrap_expect = ${SERVERS:-3}
data_dir = "/d/data"
bind_addr = "$P$1"
client_addr = "$P$1"
retry_join = ["${P}1", "${P}2", "${P}3"]
ports { dns = -1 serf_wan = -1 }
${EXTRA:-}
limits { restore_max_bytes = 4294967296 http_max_request_body_size = 4194304 }
HCL
    podman run -d --name "$PRE$1" ${DAMAGE:+-e M8_DAMAGE=1} --network "$NET" --ip "$P$1" --memory "$2" --memory-swap "$2" \
        -v "$TMP/$1:/d:z" -v "$UNSU:/unsu:ro,z" "$IMAGE" /unsu agent -config-file /d/c.hcl >/dev/null
}
running() { [ "$(podman inspect -f '{{.State.Running}}' "$PRE$1" 2>/dev/null)" = true ]; }
# The largest resident size of a server since its start; it is process 1 of its container.
peak() { awk '/VmHWM/ {printf "%d MiB", $2 / 1024}' "/proc/$(podman inspect -f '{{.State.Pid}}' "$PRE$1")/status"; }
peaks() { for n in 1 2 3; do echo -n " s$n $(peak "$n")"; done; }
ended() { podman inspect -f "s$1: running {{.State.Running}}, killed for memory {{.State.OOMKilled}}, exit code {{.State.ExitCode}}" "$PRE$1"; }
leader() {
    for _ in $(seq "${1:-240}"); do
        for n in 1 2 3; do
            running "$n" || continue
            L=$(http "$(url "$n" /v1/status/leader)" | sed -n "s/^\"$P\([123]\):8300\"$/\1/p")
            [ -z "$L" ] || ! running "$L" || return 0
        done
        sleep 0.5
    done
    L=
    return 1
}
put() { until [ "$(http -X PUT "$(url "$L" "/v1/kv/$1")" --data-binary "$2")" = true ]; do sleep 0.5 && leader; done; }
inspect() { podman run --rm --network none -v "$1:/s:ro,z" -v "$UNSU:/unsu:ro,z" "$IMAGE" /unsu snapshot inspect -format=json /s; }
# What server N has: the records of its own state, and what it answers for the keys and the checks.
state() {
    WAIT=600 http -o "$TMP/state" "$(url "$1" '/v1/snapshot?stale')"
    inspect "$TMP/state" | jq -j '[.Stats[] | select(.Name | test("KVS|Register")) | "\(.Name) \(.Count)"] | join(", ")'
    for path in kv/big?recurse health/state/passing?; do
        printf ', %s %s' "${path%\?*}" "$(WAIT=600 http "$(url "$1" "/v1/$path&stale")" | sha256sum | cut -c1-12)"
    done
}
marks() { echo "before=$(http "$(url "$1" '/v1/kv/before?raw&stale')") after=$(http "$(url "$1" '/v1/kv/after?raw&stale')")"; }
restore() { WAIT=600 http -w ' %{http_code}' -X PUT "$(url "$L" /v1/snapshot)" -T "$BACKUP" || true; }
# docs/operating.md, "A restore that a server cannot take", "A new cluster": new servers with MEMORY and the newest snapshot of the old
# ones, by index.
fresh() {
    for n in 1 2 3; do podman rm -f -v -t 0 "$PRE$n" >/dev/null && mv "$TMP/$n" "$TMP/old$n"; done
    local f i newest='' index=0
    for f in "$TMP"/old?/data/raft/snapshots/*.snap; do
        # This one has finished the restore, and its state is too large again.
        [[ $ITEM = back && $f = */old$L/* ]] && continue
        i=$(inspect "$f" | jq .Meta.Index)
        say "${f#"$TMP/"}: index $i"
        [ "$i" -le "$index" ] || { index=$i && newest=$f; }
    done
    for n in 1 2 3; do start "$n" "$1"; done
    leader
    say "three new servers with $1, restore of ${newest#"$TMP/"}: $(cli "$newest")"
    put after 1
    everywhere
}
cli() {
    podman run --rm --network "$NET" --ip "${P}9" -v "$1:/s:ro,z" -v "$UNSU:/unsu:ro,z" "$IMAGE" \
        /unsu snapshot restore "-http-addr=$(url "$L" "")" /s 2>&1
}
everywhere() {
    sleep 3
    for n in 1 2 3; do say "s$n: $(state "$n"), $(marks "$n")"; done
}

if [ "$ITEM" = make ]; then
    SERVERS=1 start 1 8g
    leader
    for i in $(seq 200); do
        head -c 500000 /dev/urandom >"$TMP/v"
        put "big/$i" "@$TMP/v"
        head -c 500000 /dev/urandom >"$TMP/v"
        put "big/x$i" "@$TMP/v"
    done
    for n in $(seq 1200); do
        jq -nc --arg n "$n" '{Node: "n\($n)", Address: "192.0.2.1", Checks: [range(500) | {Node: "n\($n)", CheckID: "check-\(.)", Name: "small", Status: "passing"}]}' >"$TMP/v"
        [ "$(http -X PUT "$(url "$L" /v1/catalog/register)" --data-binary "@$TMP/v")" = true ]
    done
    http -o "$BACKUP" "$(url "$L" /v1/snapshot)"
    gzip -t "$BACKUP"
    say "$(stat -c %s "$BACKUP") bytes; the server took $(peak 1); $(state 1)"
    exit
fi

LOW=${4:-4g} MEM=${5:-4g}
[ "$ITEM" != back ] && [ "$ITEM" != damaged ] || EXTRA='raft_snapshot_threshold = 20'
[ "$ITEM" != peak ] && [ "$ITEM" != damaged ] || MEM=$LOW
[ "$ITEM" != damaged ] || DAMAGE=1
for n in 1 2 3; do start "$n" "$MEM"; done
leader
put before 1
say "three servers with $MEM, the leader is s$L:$(peaks)"
if [ "$ITEM" = peak ]; then
    for into in empty full full; do
        say "restore into the $into cluster: $(restore)"
        sleep 20 # the snapshot after it
        say "peaks since the start:$(peaks)"
    done
    everywhere
    exit
fi
old() { for i in $(seq 50); do put "old/$i" "$i"; done; }
if [ "$ITEM" = damaged ]; then
    old
    put before 2
    halts() { for n in 1 2 3; do say "$(ended "$n"); $(podman logs "$PRE$n" 2>&1 | grep -m1 'is damaged' || echo "no such line")"; done; }
    say "restore: $(restore)"
    sleep 10
    halts
    for n in 1 2 3; do start "$n" "$MEM"; done
    sleep 20
    say "all three started again:"
    halts
    DAMAGE=
    fresh "$MEM"
    say "restore of the backup itself: $(cli "$BACKUP")"
    put after 2
    everywhere
    exit
fi

lows() { for n in 1 2 3; do [ "$n" = "$L" ] && [ "$ITEM" != leader ] || echo "$n"; done; }
LOWS=$(lows | tr '\n' ' ')
for n in $LOWS; do start "$n" "$LOW"; done
sleep 25
leader
[ "$ITEM" != back ] || old
put before 2
say "$LOW for $LOWS; the leader is s$L:$(peaks)"
if [ "$ITEM" != leader ] && [[ " $LOWS" == *" $L "* ]]; then
    say "another leader, start again"
    exit 1
fi
say "restore: $(restore)"
sleep 20
all() { for n in 1 2 3; do say "$(ended "$n")"; done; }
all
if [ "$ITEM" = leader ]; then
    leader
    say "the leader is s$L"
    for n in 1 2 3; do running "$n" || start "$n" "$LOW"; done
    put after 1
    everywhere
    exit
fi
say "the leader says: $(http "$(url "$L" '/v1/kv/before?raw')"), and ?stale $(marks "$L")"
for n in 1 2 3; do podman stop -t 5 "$PRE$n" >/dev/null 2>&1 || true; done
for n in 1 2 3; do start "$n" "$LOW"; done
sleep 60
say "all three started with $LOW:"
all
for n in 1 2 3; do podman logs --tail 1 "$PRE$n" 2>&1 | cut -c1-200 | sed "s/^/        s$n log: /"; done
if [ "$ITEM" = back ]; then
    fresh "$LOW"
    exit
fi
for n in 1 2 3; do start "$n" "$MEM"; done
leader
say "all three started with $MEM, the leader is s$L"
put after 1
sleep 30
say "peaks since the start:$(peaks)"
everywhere
