#!/usr/bin/env bash
# M4d-3 runs of Consul 2.1.1 (docs/protocol/server.md 5.6, rpc.md 9.12): a node name that comes back with a new node ID.
# Black box, as fixtures/server/m4d2/run.sh: one podman `--internal` network, static addresses, joins by address, nothing
# published, no container on a network with egress, every container named m4d3n-* (teardown.sh). Nothing is built.
#   run.sh ITEM RUN     ITEM names | register | extra | client | server-quick | server-failed; RUN a name (1, 2); writes logs/ITEM-RUN.txt beside this file
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
PROBE_IMAGE=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d # 3.15-slim
NET=unsu_m4d3n P=10.89.253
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
agent() { # CONTAINER NODE LASTOCTET ID3 AGENT-ARGS...
    local c=$1 n=$2 o=$3 id=$4
    shift 4
    podman run -d --name "m4d3n-$c" --network "$NET" --ip "$P.$o" -v "$HERE/conf:/m4d3:ro,z" "$CONSUL_IMAGE" agent \
        -config-file=/m4d3/common.hcl -bind="$P.$o" -node="$n" -node-id="00000000-0000-4000-8000-000000000$id" \
        "$@" >/dev/null
}
server() { agent "$1" "$2" "$3" "$4" -config-file=/m4d3/server.hcl -bootstrap-expect=3; } # CONTAINER NODE OCTET ID3
client() { agent "$1" "$2" "$3" "$4" -config-file=/m4d3/client.hcl -config-file="/m4d3/svc-$5.hcl"; } # ... old|new
probe() { # NAME IP ARGS...
    local n=$1
    shift
    podman run --rm --name "m4d3n-$n" --network "$NET" --ip "$P.50" \
        -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
        -v "$HERE/m4d3_probe.py:/probe/m4d3_probe.py:ro,z" \
        --entrypoint python3 "$PROBE_IMAGE" -u -I /probe/m4d3_probe.py "$@" || echo "(probe exit $?)"
}
leader_wait() {
    local _
    for _ in $(seq 1 90); do
        podman exec m4d3n-s1 consul operator raft list-peers 2>/dev/null | grep -q leader && break
        sleep 1
    done
    sleep 3
}
peers() { podman exec m4d3n-s1 consul operator raft list-peers || true; }
logs() { # CONTAINER SINCE PATTERN: log lines since SINCE (epoch), cut at 300 characters
    podman logs --since "$2" "m4d3n-$1" 2>&1 | grep -E "$3" | cut -c1-300 | sed -n 1,60p | sed "s/^/$1 | /" || true
}
SERVER_LINES='\[(WARN|ERROR)\]|EventMember|member joined|marking health|deregistering|[Rr]emov|[Aa]dding|[Pp]romot|name conflict|Refuting'

item_names() { solo names; }
item_register() { solo register; }
item_extra() { solo extra; }

solo() { # PROBE-MODE
    agent solo solo 11 011 -config-file=/m4d3/common.hcl -server -bootstrap-expect=1
    local _
    for _ in $(seq 1 60); do
        podman exec m4d3n-solo consul operator raft list-peers 2>/dev/null | grep -q leader && break
        sleep 1
    done
    sleep 3
    probe probe "$P.11" "$1"
    note "WARN and ERROR lines of solo (the leader), and its deregistrations"
    logs solo 0 '\[(WARN|ERROR)\]|deregistering'
}

# one client scenario on the running cluster: NODE OLDOCTET NEWOCTET MODE (quick | failed | leave) WATCH_SECONDS
client_case() {
    local node=$1 o=$2 o2=$3 mode=$4 secs=$5 n=${1#c} t0 bg
    note "=== $node: old agent at $P.$o, new agent at $P.$o2, mode $mode"
    client "$node-old" "$node" "$o" "1${n}1" old
    sleep 8
    t0=$(date +%s)
    probe watch "$P.11" watch "$node" "$secs" &
    bg=$!
    sleep 3
    case $mode in
        leave)
            note "consul leave on $node (ID ~1${n}1)"
            podman exec "m4d3n-$node-old" consul leave
            sleep 3
            ;;
        *) note "podman kill $node (ID ~1${n}1)"; podman kill "m4d3n-$node-old" >/dev/null ;;
    esac
    if [ "$mode" = failed ]; then
        sleep 20
    fi
    podman rm -f -v -t 0 "m4d3n-$node-old" >/dev/null
    note "start new $node (ID ~1${n}2, empty data directory) at $P.$o2"
    client "$node-new" "$node" "$o2" "1${n}2" new
    wait "$bg"
    note "$node: lines of the servers (leader: see the raft line above) since the start of the case"
    local s
    for s in s1 s2 s3; do logs "$s" "$t0" "($SERVER_LINES).*|agent\.fsm"; done
    note "$node: WARN and ERROR lines of the new agent"
    logs "$node-new" 0 '\[(WARN|ERROR)\]'
    podman rm -f -v -t 0 "m4d3n-$node-new" >/dev/null
}

cluster() {
    local i
    for i in 1 2 3; do server "s$i" "s$i" "1$i" "01$i"; done
    leader_wait
    peers
}

item_client() {
    cluster
    client_case c1 21 21 quick 200
    client_case c2 22 22 failed 200
    client_case c3 23 33 quick 200
    client_case c4 24 34 failed 200
    client_case c5 25 25 leave 100
}

server_case() { # MODE (quick | failed) OLDID3 NEWID3 WATCH_SECONDS
    local mode=$1 t0 bg v vo
    peers
    v=$(peers | awk '$4=="follower" && $1!="s1"{print $1; exit}')
    vo=1${v#s}
    note "=== server $v (a follower) at $P.$vo, mode $mode: ID ~$2 -> ~$3"
    t0=$(date +%s)
    probe watch "$P.11" watch "$v" "$4" &
    bg=$!
    sleep 3
    note "podman kill $v"
    podman kill "m4d3n-$v" >/dev/null
    if [ "$mode" = failed ]; then
        sleep 20
    fi
    podman rm -f -v -t 0 "m4d3n-$v" >/dev/null
    note "start new $v (ID ~$3, empty data directory) at $P.$vo"
    server "$v" "$v" "$vo" "$3"
    wait "$bg"
    peers
    note "lines of the servers since the start of the case ($v: the new one)"
    local s
    for s in s1 s2 s3; do logs "$s" "$t0" "$SERVER_LINES|agent\.fsm"; done
}

item_server() { # MODE from the run name: server-quick-N, server-failed-N
    cluster
    sleep 15 # past the leader's first reconcile and Autopilot's start
    server_case "$MODE" "0$(peers | awk '$4=="follower" && $1!="s1"{sub("s","1",$1); print $1; exit}')" 0"9$([ "$MODE" = quick ] && echo 1 || echo 2)" 300
}

case $ITEM in server-*) MODE=${ITEM#server-} FN=item_server ;; *) FN=item_$ITEM ;; esac
{
    echo "# $(date -u +%FT%T) item $ITEM run $RUN, $CONSUL_IMAGE"
    $FN
} 2>&1 | tee "$HERE/logs/$ITEM-$RUN.txt"
