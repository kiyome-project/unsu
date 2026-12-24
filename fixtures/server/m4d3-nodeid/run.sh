#!/usr/bin/env bash
# M4d-3 runs of Consul 2.1.1 (docs/protocol/server.md 5.6, rpc.md 9.12): a node name that comes back with a new node ID.
# Black box, as fixtures/server/m4d2/run.sh: one podman `--internal` network, static addresses, joins by address, nothing
# published, no container on a network with egress, every container named m4d3n-* (teardown.sh). Nothing is built.
#   run.sh ITEM RUN     ITEM names | more | index | held | follower_quick | follower_removed | fold | config | nodeid | nodeid3 | client_id | loglevel | rename | register | extra | client | server-quick | server-failed; RUN a name (1, 2); writes logs/ITEM-RUN.txt beside this file
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
PROBE_IMAGE=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d # 3.15-slim
NET=unsu_m4d3n P=10.89.253
P_OCTET=50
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
# an idle container keeps the rootless network namespace up, so that removing the last agent does not tear it down
podman run -d --name m4d3n-keep --network "$NET" --ip "$P.49" --entrypoint sleep "$PROBE_IMAGE" 3600 >/dev/null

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
    podman run --rm --name "m4d3n-$n" --network "$NET" --ip "$P.$P_OCTET" \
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
item_more() { solo more; }
item_index() { solo index; }
item_held() { solo held; }
item_fold() { solo fold; }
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

# ---- Task 25 item 9: config files that do not load. Both streams apart, the agent killed after 10 s if it starts.
attempt() { # AGENT-ARGS...: run for at most 10 s, the two streams apart
    local out err rc=0
    out=$(mktemp) err=$(mktemp)
    timeout 10 podman run --name m4d3n-cfg --network "$NET" --ip "$P.11" -v "$HERE/conf/broken:/c:ro,z" "$CONSUL_IMAGE" \
        agent "$@" -data-dir=/consul/data -bind="$P.11" >"$out" 2>"$err" || rc=$?
    podman rm -f -v -t 0 m4d3n-cfg >/dev/null 2>&1 || true
    echo "exit code $rc (124: still running after 10 s)"
    echo "--- stdout, $(wc -l <"$out") lines, the first 25"
    head -n 25 "$out" | cut -c1-300
    echo "--- stderr, $(wc -l <"$err") lines, the first 25"
    head -n 25 "$err" | cut -c1-300
    echo "--- levels in both streams: $(cat "$out" "$err" | grep -oE '\[(TRACE|DEBUG|INFO|WARN|ERROR)\]' | sort | uniq -c | tr '\n' ' ')"
    rm -f "$out" "$err"
}
item_config() {
    local c
    for c in "syntax.hcl" "syntax.json" "unknown.hcl" "unknown.json" "unknown-block.hcl" "good.hcl syntax.hcl" "good.hcl unknown.hcl"; do
        local args=() f
        for f in $c; do args+=("-config-file=/c/$f"); done
        note "=== consul agent ${args[*]}"
        for f in $c; do sed "s/^/  $f | /" "$HERE/conf/broken/$f"; done
        attempt "${args[@]}"
    done
}
item_loglevel() { # Task 25 item 11
    local a
    for a in -log-level=info -log-level=DEBUG -log-level=Warn -config-file=/c/level-upper.hcl -log-level=nonsense \
        -config-file=/c/level-unknown.hcl; do
        note "=== consul agent -server -bootstrap-expect=1 $a"
        case $a in -config-file=*) sed 's/^/  | /' "$HERE/conf/broken/${a##*/}" ;; esac
        attempt -server -bootstrap-expect=1 "$a"
    done
}

# ---- Task 25 items 8 and 10: a data directory (a named volume) that outlives its container
vol() { podman volume exists "m4d3n-$1" || podman volume create "m4d3n-$1" >/dev/null; }
start() { # CONTAINER NODE OCTET VOLUME AGENT-ARGS... (no -node-id unless given)
    local c=$1 n=$2 o=$3 v=$4
    shift 4
    vol "$v"
    podman run -d --name "m4d3n-$c" --network "$NET" --ip "$P.$o" -v "$HERE/conf:/m4d3:ro,z" -v "m4d3n-$v:/consul/data" \
        "$CONSUL_IMAGE" agent -config-file=/m4d3/common.hcl -bind="$P.$o" -node="$n" "$@" >/dev/null
}
stop() { # CONTAINER
    note "podman stop $1 (SIGTERM)"
    podman stop -t 20 "m4d3n-$1" >/dev/null
    podman rm "m4d3n-$1" >/dev/null
}
ID_LINES='Node ID|node[ _-]?id|\[(WARN|ERROR)\]|[Rr]emoveServer|[Aa]dding|removed server|removing server|election|entering'
nodeid_file() { # VOLUME: its node-id file
    podman run --rm --network none -v "m4d3n-$1:/d:ro" --entrypoint sh "$CONSUL_IMAGE" \
        -c 'if [ -f /d/node-id ]; then cat /d/node-id; else echo "(absent)"; fi; echo "  [data dir: $(ls /d | tr "\n" " ")]"'
}
show() { # CONTAINER: state of the agent and, if it runs, what it shows
    echo "  state: $(podman inspect "m4d3n-$1" --format '{{.State.Status}} exit {{.State.ExitCode}}')"
    echo "  node-id file: $(nodeid_file "$2")"
    podman exec "m4d3n-$1" consul operator raft list-peers 2>&1 | sed 's/^/  /' || true
    podman exec "m4d3n-$1" consul catalog nodes -detailed 2>&1 | cut -c1-140 | sed 's/^/  /' || true
    podman logs "m4d3n-$1" 2>&1 | grep -E "$ID_LINES" | grep -vE "feature gates|No servers available|leaf-certs|cert-manager|auto_config|bootstrap" |
        awk '{m=$0; sub(/^[^ ]+ /,"",m)} !seen[m]++' | cut -c1-300 | sed -n 1,40p | sed "s/^/  $1 | /" || true
}
A=00000000-0000-4000-8000-0000000000aa B=00000000-0000-4000-8000-0000000000bb
SOLO=(-config-file=/m4d3/server.hcl -bootstrap-expect=1 -retry-join="$P.11")
single() { start "$1" solo 11 "$2" "${SOLO[@]}" "${@:3}"; sleep 15; show "$1" "$2"; } # CONTAINER VOLUME ARGS...

item_nodeid() {
    note "=== 8a one server with Raft data: -node-id A, then B, then none"
    single a1 va -node-id=$A
    podman exec m4d3n-a1 consul kv put k v1
    stop a1
    note "start with -node-id B on the same data"
    single a2 va -node-id=$B
    note "  kv: $(podman exec m4d3n-a2 consul kv get k 2>&1)"
    stop a2
    note "start with no -node-id"
    single a3 va
    stop a3
    note "=== 8b one server with Raft data: generated ID, then -node-id B"
    single b1 vb
    podman exec m4d3n-b1 consul kv put k v1
    stop b1
    single b2 vb -node-id=$B
    note "  kv: $(podman exec m4d3n-b2 consul kv get k 2>&1)"
    stop b2
    note "start with no -node-id again"
    single b3 vb
    note "  kv: $(podman exec m4d3n-b3 consul kv get k 2>&1)"
    stop b3
    note "=== 8c one server whose raft/ directory is removed, node-id kept: -node-id A, then B"
    single c1 vc -node-id=$A
    podman exec m4d3n-c1 consul kv put k v1
    stop c1
    podman run --rm --name m4d3n-rmraft --network none -v m4d3n-vc:/consul/data --entrypoint sh "$CONSUL_IMAGE" \
        -c 'ls /consul/data; rm -rf /consul/data/raft; echo "after rm:"; ls /consul/data'
    single c2 vc -node-id=$B
    note "  kv: $(podman exec m4d3n-c2 consul kv get k 2>&1)"
    stop c2
}
item_nodeid3() {
    note "=== 8d three servers: follower restarted with another -node-id on its Raft data; then a client without Raft data"
    local i
    for i in 1 2 3; do start "s$i" "s$i" "1$i" "s$i" -config-file=/m4d3/server.hcl -bootstrap-expect=3 -node-id="00000000-0000-4000-8000-00000000001$i"; done
    leader_wait
    sleep 10
    peers
    local v
    v=$(peers | awk '$4=="follower" && $1!="s1"{print $1; exit}')
    stop "$v"
    sleep 5
    note "start $v again with -node-id B on the same data"
    start "$v" "$v" "1${v#s}" "$v" -config-file=/m4d3/server.hcl -bootstrap-expect=3 -node-id=$B
    sleep 45
    show "$v" "$v"
    note "on s1, 45 s after"
    peers
    logs s1 0 'agent\.fsm|[Rr]emov|[Aa]dding|duplicate|00000000-0000-4000-8000-0000000000bb'
    note "client, no Raft data: -node-id A"
    start k1 cl 21 cl -config-file=/m4d3/client.hcl -node-id=$A
    sleep 12
    show k1 cl
    stop k1
    note "start the client with -node-id B on the same data"
    start k2 cl 21 cl -config-file=/m4d3/client.hcl -node-id=$B
    sleep 15
    show k2 cl
    note "on s1: members and catalog"
    podman exec m4d3n-s1 consul members
    podman exec m4d3n-s1 consul catalog nodes -detailed | cut -c1-140
    logs s1 0 '(agent\.fsm|conflict|[Mm]ember).*cl[^a-z]'
}

item_client_id() { # 8e: a client (no Raft data) restarted on its data directory with the same, then with another -node-id
    start s1 solo 11 s1 "${SOLO[@]}" -node-id=00000000-0000-4000-8000-000000000011
    sleep 15
    local id k=0
    for id in $A $A $B; do
        k=$((k + 1))
        note "=== client start $k: -node-id $id"
        start "k$k" cl 21 cl -config-file=/m4d3/client.hcl -node-id="$id" -log-level=debug
        sleep 15
        echo "  node-id file: $(nodeid_file cl)"
        podman logs "m4d3n-k$k" 2>&1 | grep -E -A3 "Node ID|[Jj]oin|[Ff]ailed to|conflict" | grep -vE "feature gates|No servers|leaf|cert" | cut -c1-300 | sed -n 1,25p | sed "s/^/  k$k | /"
        note "  members and catalog on the server"
        podman exec m4d3n-s1 consul members | sed 's/^/  /'
        podman exec m4d3n-s1 consul catalog nodes -detailed | cut -c1-70 | sed 's/^/  /'
        logs s1 0 'conflict|cl[^a-z].*([Ff]ail|[Rr]efus)|member=cl ' | tail -n 4
        stop "k$k"
        sleep 3
    done
}

# 8d with a fixed order: a follower restarted with another -node-id before (quick) or after (removed) its old Raft entry is gone
follower() { # quick | removed
    local i v old
    for i in 1 2 3; do start "s$i" "s$i" "1$i" "s$i" -config-file=/m4d3/server.hcl -bootstrap-expect=3 -node-id="00000000-0000-4000-8000-00000000001$i"; done
    leader_wait
    sleep 15
    peers
    v=$(peers | awk '$4=="follower" && $1!="s1"{print $1; exit}')
    old="00000000-0000-4000-8000-00000000001${v#s}"
    stop "$v"
    if [ "$1" = removed ]; then
        for i in $(seq 1 60); do
            peers | grep -q "$old" || break
            sleep 1
        done
        sleep 3
        note "old Raft entry gone; raft list and catalog before the restart"
        peers
        podman exec m4d3n-s1 consul catalog nodes -detailed | cut -c1-70
    fi
    note "start $v again with -node-id B on the same data"
    start "$v" "$v" "1${v#s}" "$v" -config-file=/m4d3/server.hcl -bootstrap-expect=3 -node-id=$B
    sleep 90
    note "90 s after: raft list, catalog, members"
    peers
    podman exec m4d3n-s1 consul catalog nodes -detailed | cut -c1-70
    podman exec m4d3n-s1 consul members
    note "servers' lines"
    for i in s1 s2 s3; do
        [ "$i" = "$v" ] || logs "$i" 0 "(agent\\.fsm|autopilot|raft: (updating|removed|added)|member (failed|joined|left)|deregist|serf: EventMember(Failed|Join|Leave))"
    done
}
item_follower_quick() { follower quick; }
item_follower_removed() { follower removed; }

# Item 10: a client restarted on its data directory under a new -node; four cases side by side in one cluster
item_rename() {
    cluster
    local i
    local -A O=([f]=21 [m]=22 [q]=23 [l]=24) N=([f]=21 [m]=32 [q]=23 [l]=24)
    for i in f m q l; do
        start "$i-old" "$i-old" "${O[$i]}" "$i" -config-file=/m4d3/client.hcl -node-id="00000000-0000-4000-8000-0000000001${O[$i]}" -config-file=/m4d3/svc-old.hcl
    done
    sleep 12
    note "members before"
    podman exec m4d3n-s1 consul members
    for i in f m; do podman kill "m4d3n-$i-old" >/dev/null; done
    note "f, m: killed; 20 s wait until both are failed"
    sleep 20
    podman exec m4d3n-s1 consul members
    note "q: kill and start q-new at once (same address); l: stop with SIGTERM (leave), then start l-new"
    podman kill m4d3n-q-old >/dev/null
    podman stop -t 20 m4d3n-l-old >/dev/null
    for i in f m q l; do podman rm "m4d3n-$i-old" >/dev/null; done
    local t0 pids=()
    t0=$(date +%s)
    for i in f m q l; do
        # the ID is given again: a configured node_id is not written to the data directory (item 8)
        start "$i-new" "$i-new" "${N[$i]}" "$i" -config-file=/m4d3/client.hcl -node-id="00000000-0000-4000-8000-0000000001${O[$i]}" -config-file=/m4d3/svc-new.hcl
    done
    for i in f m q l; do
        probe "w-$i" "$P.11" pair "$i" 240 >"$HERE/logs/.pair-$i" 2>&1 &
        pids+=($!)
        P_OCTET=$((P_OCTET + 1))
    done
    wait "${pids[@]}"
    for i in f m q l; do
        note "=== case $i: $i-old at $P.${O[$i]}, $i-new at $P.${N[$i]} (ID ~1${O[$i]})"
        cat "$HERE/logs/.pair-$i"
        rm "$HERE/logs/.pair-$i"
        note "$i-new: node-id file $(nodeid_file "$i"); WARN and ERROR lines"
        logs "$i-new" 0 '\[(WARN|ERROR)\]' | sed -n 1,8p
        note "$i: servers' lines"
        local s
        for s in s1 s2 s3; do logs "$s" "$t0" "($SERVER_LINES|agent\.fsm).*$i-(old|new)" | sed -n 1,20p; done
    done
}

case $ITEM in server-*) MODE=${ITEM#server-} FN=item_server ;; *) FN=item_$ITEM ;; esac
{
    echo "# $(date -u +%FT%T) item $ITEM run $RUN, $CONSUL_IMAGE"
    $FN
} 2>&1 | tee "$HERE/logs/$ITEM-$RUN.txt"
