#!/usr/bin/env bash
# M4d-2 task 16 runs of Consul 2.1.1 servers (docs/protocol/rpc.md 9.19, server.md 9.1 and 9.3, http-api.md 7.4).
# Black box, as fixtures/server/m4d/run.sh: one podman `--internal` network, static addresses, joins by address, nothing
# published, no container on a network with egress, every container named m4d2-* (teardown.sh).
#   run.sh ITEM RUN     ITEM a | bc; RUN a name (1, 2); writes logs/ITEM-RUN.txt beside this file
# Nothing is built, so no WORK directory is needed (fixtures/server/m4d/run.sh keeps its mimic build in one).
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
RB=$ROOT/fixtures/wire/rpc-port/consul-2.1.1/rpc-behaviour
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
PROBE_IMAGE=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d # 3.15-slim
NET=unsu_m4d2 P=10.89.254
ITEM=$1
RUN=${2:-1}

# the range must be free: stop if another network than ours holds it
if podman network ls --format '{{.Name}}' | grep -vx "$NET" |
    while read -r n; do podman network inspect "$n" --format '{{range .Subnets}}{{.Subnet}} {{end}}'; done |
    grep -qw "$P.0/24"; then
    echo "run.sh: $P.0/24 is taken by another podman network" >&2
    exit 2
fi

cleanup() { sh "$HERE/teardown.sh" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null

note() { echo "# $(date -u +%T.%3N) $*"; }
server() { # NAME LASTOCTET AGENT-ARGS...  (created and started on $NET; conf/common.hcl, then the arguments)
    local n=$1 o=$2
    shift 2
    podman run -d --name "m4d2-$n" --network "$NET" --ip "$P.$o" -v "$HERE/conf:/m4d2:ro,z" "$CONSUL_IMAGE" agent \
        -config-file=/m4d2/common.hcl -bind="$P.$o" -node="$n" -node-id="00000000-0000-4000-8000-0000000000$o" \
        "$@" >/dev/null
}
servers3() {
    local i
    for i in 1 2 3; do server "s$i" "1$i" -config-file=/m4d2/cluster.hcl -bootstrap-expect=3; done
}
leader_wait() { # NAME
    local _
    for _ in $(seq 1 90); do
        podman exec "m4d2-$1" consul operator raft list-peers 2>/dev/null | grep -q leader && break
        sleep 1
    done
    sleep 3
}
peers() { podman exec "m4d2-$1" consul operator raft list-peers || true; }
leader_name() { peers "$1" | awk '$4=="leader"{print $1}'; }
follower_name() { peers "$1" | awk '$4=="follower"{print $1; exit}'; }
ip_of() { echo "$P.$((${1#s} + 10))"; } # s2 -> 10.89.254.12
members() { podman exec "m4d2-$1" consul members || true; }
raft_info() { podman exec "m4d2-$1" consul info | sed -n '/^raft:/,/^[a-z]/p'; }
probe() { # IP SCENARIO ARGS...
    podman run --rm --name m4d2-probe --network "$NET" --ip "$P.50" \
        -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
        -v "$RB/m4c_probe.py:/probe/m4c_probe.py:ro,z" -v "$ROOT/fixtures/server/m4d/m4d_probe.py:/probe/m4d_probe.py:ro,z" \
        -v "$HERE/m4d2_probe.py:/probe/m4d2_probe.py:ro,z" \
        --entrypoint python3 "$PROBE_IMAGE" -I /probe/m4d2_probe.py "$@" || echo "(probe exit $?)"
}
at() { echo "$1 + $2" | bc; }
sleep_until() { local d; d=$(echo "$1 - $(date +%s.%N)" | bc); [ "${d#-}" != "$d" ] || sleep "$d"; }

item_a() {
    note "a1. lone server solo at $P.21, bootstrap_expect 3, no join: Status.RaftStats (nil body) 3, 10, 30 and 75 s after start"
    local t0
    t0=$(date +%s.%N)
    server solo 21 -bootstrap-expect=3
    probe "$P.21" at "$(at "$t0" 3),$(at "$t0" 10),$(at "$t0" 30),$(at "$t0" 75)" Status.RaftStats=c0
    note "a1. solo, the same call with body 80, and its raft section of consul info"
    probe "$P.21" raw Status.RaftStats=80
    raft_info solo
    note "a1. solo's log lines (no DEBUG)"
    podman logs m4d2-solo 2>&1 | grep -v '\[DEBUG\]' || true
    podman rm -f -v -t 0 m4d2-solo >/dev/null

    note "a2. three servers s1 to s3, bootstrap_expect 3"
    servers3
    leader_wait s1
    peers s1
    local L F T
    L=$(leader_name s1)
    F=$(follower_name s1)
    T=$(at "$(date +%s.%N)" 5)
    note "leader $L, follower $F; pause of $L planned from $(date -u -d "@$T" +%T.%3N) for 4 s"
    note "a2. calls to $F (nil body) 1 s before the pause, 1.5 s and 3 s into it, 0.5 s and 3 s after it ends"
    probe "$(ip_of "$F")" at "$(at "$T" -1),$(at "$T" 1.5),$(at "$T" 3),$(at "$T" 4.5),$(at "$T" 7)" Status.RaftStats=c0 &
    local bg=$!
    sleep_until "$T"
    podman pause "m4d2-$L" >/dev/null
    note "paused $L"
    sleep_until "$(at "$T" 4)"
    podman unpause "m4d2-$L" >/dev/null
    note "unpaused $L"
    wait "$bg"
    note "a2. raft peers and $F's raft section after the pause"
    peers s1
    raft_info "$F"
    note "a2. log lines of $F and $L since the start (no DEBUG)"
    podman logs "m4d2-$F" 2>&1 | grep -v '\[DEBUG\]' | sed "s/^/$F | /" || true
    podman logs "m4d2-$L" 2>&1 | grep -v '\[DEBUG\]' | sed "s/^/$L | /" || true
}

watch() { # LABEL SECONDS
    note "$1: autopilot state, health, raft configuration and Operator.ServerHealth on s1 for $2 s"
    probe "$P.11" watch "$2"
    note "$1: members on s1"
    members s1
}

item_bc() {
    servers3
    leader_wait s1
    local t0
    t0=$(date +%s.%N)
    peers s1
    note "b0. autopilot configuration on s1: ServerStabilizationTime 300s, CleanupDeadServers false"
    probe "$P.11" http 'PUT:/v1/operator/autopilot/configuration={"ServerStabilizationTime": "300s", "CleanupDeadServers": false}' \
        GET:/v1/operator/autopilot/configuration
    # server.md 9.5: while the leader's autopilot is younger than the stabilisation time it counts as 0, so s4 and s5
    # would be promoted at once; they join 310 s after the leader was seen, so they stay non-voters
    note "b0. waiting until 310 s after the leader was seen"
    sleep_until "$(at "$t0" 310)"
    peers s1
    note "b1. s4 ($P.14) and s5 ($P.15) join"
    server s4 14 -config-file=/m4d2/cluster.hcl
    server s5 15 -config-file=/m4d2/cluster.hcl
    watch "b1 all five up" 40
    peers s1
    note "b2. podman kill m4d2-s5 (a non-voter, SIGKILL: no leave)"
    podman kill m4d2-s5 >/dev/null
    watch "b2 s5 killed" 30
    local V L
    L=$(leader_name s1)
    V=s3
    [ "$L" != s3 ] || V=s2
    note "b3/c1. podman kill m4d2-$V (a voter, not the leader $L)"
    podman kill "m4d2-$V" >/dev/null
    watch "b3/c1 $V killed" 30
    peers s1
    note "c2: autopilot state, health, raft configuration and Operator.ServerHealth on s1 for 30 s, force-leave 3 s in"
    probe "$P.11" watch 30 &
    local bg=$!
    sleep 3
    note "c2. consul force-leave -prune $V on s1"
    podman exec m4d2-s1 consul force-leave -prune "$V" || true
    note "c2. force-leave returned"
    wait "$bg"
    note "c2: members on s1"
    members s1
    peers s1
    note "log lines of s1 and $L (the leader) since the start (no DEBUG)"
    podman logs m4d2-s1 2>&1 | grep -v '\[DEBUG\]' | sed 's/^/s1 | /' || true
    [ "$L" = s1 ] || podman logs "m4d2-$L" 2>&1 | grep -v '\[DEBUG\]' | sed "s/^/$L | /" || true
    local s
    for s in s2 s3 s4; do # the followers still running: their own health polls (server.md 9.1)
        [ "$s" != "$L" ] && [ "$s" != "$V" ] || continue
        note "lines of $s (a follower) about server health polls"
        podman logs "m4d2-$s" 2>&1 | grep 'error getting server health' | sed "s/^/$s | /" || true
    done
}

"item_$ITEM" 2>&1 | tee "$HERE/logs/$ITEM-$RUN.txt"
