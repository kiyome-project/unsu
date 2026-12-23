#!/usr/bin/env bash
# M4c task 1 probes of Consul 2.1.1 servers (docs/protocol/rpc.md section 9.10, http-api.md 3.4.3), and the M4c-2
# probes (task 14, items g to n: rpc.md section 9.16).
# Black box, as rpc-behaviour.sh: a private `--internal` podman network, static addresses, joins by address,
# nothing published, no agent with egress; the probe container sits only on that network.
# Runs on the host because it starts containers:
#   m4c-probes.sh ITEM RUN     ITEM a | b | c | d | ef | g ... x; RUN a name (1, 2); writes M4c-ITEM-RUN.txt beside this file
# M4c-2 runs use NET=unsu-m4c2 P=10.89.234 PFX=m4c2, M4c-2b runs (items o to w) NET=unsu-m4c3 P=10.89.235 PFX=m4c3
# The M4c-2b2 run (item x, task 31 Step 0) uses NET=unsu-m4c4 P=10.89.238 PFX=m4c4.
# (any free private subnet works).
# WORK (default: a new temp dir) keeps the snapshot archives and the raw tap logs; they are not committed
# (archives hold the cluster's throwaway CA key, as in rpc/consul-2.1.1-phase1).
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../../../.." && pwd)
RP=$ROOT/fixtures/wire/rpc-port
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
PROBE_IMAGE=${PROBE_IMAGE:-docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d}
DEV_IMAGE=$(sed -n 's/^image = "\(.*\)"/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"/\1/p' "$ROOT/devenv/image.lock")
NET=${NET:-unsu-m4c1}
P=${P:-10.89.233}
PFX=${PFX:-m4c1}
DC=unsu-ref
ITEM=$1
RUN=$2
WORK=${WORK:-$(mktemp -d)}
mkdir -p "$WORK"

cleanup() {
    # shellcheck disable=SC2046 # one name per line
    podman rm -f -v -t 0 $(podman ps -a --format '{{.Names}}' | grep "^$PFX-" || true) >/dev/null 2>&1 || true
    podman network rm -f "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup
podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null

agent() { # NAME LASTOCTET AGENT-ARGS...  (created and started)
    local n=$1 o=$2
    shift 2
    podman run -d --name "$PFX-$n" --network "$NET" --ip "$P.$o" "$CONSUL_IMAGE" agent -datacenter=$DC \
        -bind="$P.$o" -client=0.0.0.0 "$@" >/dev/null
}
tapped() { # NAME LASTOCTET AGENT-ARGS...: as agent, but TCP 8300 from .31/.11/.12/.13 goes through tapproxy.py
    local n=$1 o=$2 rules="" src
    shift 2
    for src in 31 11 12 13; do [ "$src" = "$o" ] || rules+="ip saddr $P.$src tcp dport 8300 redirect to :84$src; "; done
    podman create --name "$PFX-$n" --network "$NET" --ip "$P.$o" "$CONSUL_IMAGE" agent -datacenter=$DC \
        -bind="$P.$o" -client=0.0.0.0 "$@" >/dev/null
    podman init "$PFX-$n" >/dev/null
    echo "table ip m4c { chain pre { type nat hook prerouting priority dstnat; $rules}; }" |
        podman run -i --rm --network "container:$PFX-$n" --cap-add NET_ADMIN --entrypoint nft "$CONSUL_IMAGE" -f -
    for src in 31 11 12 13; do
        [ "$src" = "$o" ] && continue
        podman run -d --name "$PFX-$n-tap$src" --network "container:$PFX-$n" -v "$RP/tapproxy.py:/tap.py:ro,z" \
            -v "$WORK:/work:z" --entrypoint python3 "$PROBE_IMAGE" -I /tap.py "84$src" "$P.$o" 8300 "/work/tap-$n-from-$src" >/dev/null
    done
    podman start "$PFX-$n" >/dev/null
}
servers3() { # [tapped]
    local i mk=${1:-agent}
    for i in 1 2 3; do
        $mk "s$i" "1$i" -server -bootstrap-expect=3 -node="server-$i" -node-id="00000000-0000-4000-8000-00000000000$i" \
            -retry-join="$P.11" -retry-join="$P.12" -retry-join="$P.13"
    done
}
leader_wait() { # NAME
    local _
    for _ in $(seq 1 90); do
        podman exec "$PFX-$1" consul operator raft list-peers 2>/dev/null | grep -q leader && break
        sleep 1
    done
    sleep 5
}
peers() { podman exec "$PFX-$1" consul operator raft list-peers; }
leader_ip() { peers "$1" | awk '$4=="leader"{split($3,a,":"); print a[1]}'; }
follower_ip() { peers "$1" | awk '$4=="follower"{split($3,a,":"); print a[1]; exit}'; }
probe() { # IP SCENARIO ARGS...; the probe's own variables HOLD HC SNAPDC FRESH are passed into the container
    podman run --rm --network "$NET" --ip "$P.50" -e HOLD="${HOLD:-60}" -e HC="${HC:-0}" -e SNAPDC="${SNAPDC:-}" \
        -e FRESH="${FRESH:-0}" -v "$RP/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
        -v "$HERE/m4c_probe.py:/probe/m4c_probe.py:ro,z" -v "$WORK:/work:z" --entrypoint python3 "$PROBE_IMAGE" \
        -I /probe/m4c_probe.py "$@" || echo "(probe exit $?)"
}
note() { echo "# $(date -u +%T) $*"; }
indexes() { # NAME: X-Consul-Index of each table read over HTTP on the server itself, and its Raft indexes
    local u
    for u in kv/?recurse catalog/nodes catalog/services session/list query health/state/any coordinate/nodes; do
        printf '%s X-Consul-Index %s\n' "/v1/$u" "$(podman exec "$PFX-$1" curl -s -D - -o /dev/null "http://127.0.0.1:8500/v1/$u" |
            sed -n 's/^X-Consul-Index: *//Ip' | tr -d '\r')"
    done
    podman exec "$PFX-$1" consul info | grep -E '^\s+(last_log_index|commit_index|applied_index|last_snapshot_index|term) ' | tr -s ' \t' ' '
}

item_a() {
    note "a. source cluster: one server that bootstraps itself, then 300 KV writes"
    agent src 21 -server -bootstrap-expect=1 -node=src
    leader_wait src
    podman exec "$PFX-src" sh -c 'for i in $(seq 1 300); do curl -s -X PUT -d v http://127.0.0.1:8500/v1/kv/a/$i >/dev/null; done'
    indexes src
    note "save the source's archive over 0x05"
    probe "$P.21" snap 0 0 "/work/a-$RUN.snap"
    podman run --rm --network none -v "$WORK:/work:z" "$CONSUL_IMAGE" snapshot inspect "/work/a-$RUN.snap"
    podman rm -f -v -t 0 "$PFX-src" >/dev/null
    note "target: a fresh one-server cluster"
    agent dst 22 -server -bootstrap-expect=1 -node=dst
    leader_wait dst
    note "target before the restore"
    indexes dst
    note "restore the source's archive into the target over 0x05 (half-close)"
    probe "$P.22" snap 1 0 "/work/a-$RUN.snap"
    sleep 2
    note "target after the restore"
    indexes dst
    note "one KV write on the target (HTTP PUT on the server), then read the key"
    podman exec "$PFX-dst" curl -s -X PUT -d w http://127.0.0.1:8500/v1/kv/after-restore; echo
    podman exec "$PFX-dst" curl -s -D - http://127.0.0.1:8500/v1/kv/after-restore | grep -iE '^X-Consul-Index|^\[' ; echo
    note "target after the write"
    indexes dst
    note "a second write, over msgpack-RPC KVS.Apply, then the key"
    probe "$P.22" calls 'KVS.Apply={"Op":"set","DirEnt":{"Key":"after-restore-2","Value":"dw=="}}' 'KVS.Get={"Key":"after-restore-2"}'
    indexes dst
    podman logs "$PFX-dst" 2>&1 | grep -iE 'snapshot|restore' || true
}

item_b() {
    servers3
    leader_wait s1
    peers s1
    local L F
    L=$(leader_ip s1)
    F=$(follower_ip s1)
    note "leader $L, follower $F"
    note "b1. save and restore on the leader and on a follower (archive saved from each first)"
    probe "$L" snap 0 0 "/work/b-leader-$RUN.snap"
    HOLD=30 probe "$F" snap 0 0 "/work/b-follower-$RUN.snap"
    HC=1 probe "$F" snap 0 0 "/work/b-follower-$RUN.snap"
    HC=1 probe "$L" snap 0 0 "/work/b-leader-hc-$RUN.snap"
    probe "$F" snap 1 0 "/work/b-leader-$RUN.snap"
    probe "$L" snap 1 0 "/work/b-leader-$RUN.snap"
    note "b2. AllowStale true: restore on the leader and on a follower, save on a follower"
    probe "$L" snap 1 1 "/work/b-leader-$RUN.snap"
    probe "$F" snap 1 1 "/work/b-leader-$RUN.snap"
    HOLD=30 probe "$F" snap 0 1 "/work/b-follower-stale-$RUN.snap"
    HC=1 probe "$F" snap 0 1 "/work/b-follower-stale-$RUN.snap"
    note "b3. header size: save requests whose 0x05 header is exactly N bytes, on the leader"
    probe "$L" snaphdr 511 512 513 1024 4096 65536 1048576 4194304
    podman logs --since 2m "$PFX-s${L##*.1}" 2>&1 | grep -iE 'snapshot|header|exceed' | tail -n 20 || true
    note "b4. no leader after a loss: stop the leader and one follower, wait 60 s, probe the last server"
    local last
    for i in 1 2 3; do [ "$P.1$i" = "$F" ] || podman stop -t 10 "$PFX-s$i" >/dev/null; done
    last=$F
    sleep 60
    peers "s${F##*.1}" || true
    for k in 1 2; do
        probe "$last" snap 0 0 "/work/b-noleader-$RUN.snap"
        probe "$last" snap 1 0 "/work/b-leader-$RUN.snap"
    done
    note "b5. no leader, never elected: a server alone with bootstrap_expect 2"
    agent solo 29 -server -bootstrap-expect=2 -node=solo
    sleep 8
    for k in 1 2; do
        probe "$P.29" snap 0 0 "/work/b-solo-$RUN.snap"
        probe "$P.29" snap 1 0 "/work/b-leader-$RUN.snap"
    done
}

item_c() {
    servers3
    leader_wait s1
    local L since
    L=$(leader_ip s1)
    note "leader $L; one request per write method that the state refuses, sent to the leader"
    since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    probe "$L" calls \
        'KVS.Apply={"Op":"lock","DirEnt":{"Key":"c/lock","Session":"00000000-0000-4000-8000-0000000000bb","Value":"dg=="}}' \
        'Session.Apply={"Op":"create","Session":{"Node":"no-such-node","Behavior":"release"}}' \
        'Session.Apply={"Op":"create","Session":{"Node":"server-1","Checks":["no-such-check"]}}' \
        'PreparedQuery.Apply={"Op":"create","Query":{"Name":"c-q","Session":"00000000-0000-4000-8000-0000000000bb","Service":{"Service":"x"}}}' \
        'Txn.Apply={"Ops":[{"KV":{"Verb":"cas","DirEnt":{"Key":"c/txn","ModifyIndex":999999,"Value":"dg=="}}}]}' \
        'Txn.Apply={"Ops":[{"KV":{"Verb":"lock","DirEnt":{"Key":"c/txn","Session":"00000000-0000-4000-8000-0000000000bb","Value":"dg=="}}}]}' \
        'Catalog.Register={"Node":"c-node","Address":"192.0.2.1","Check":{"Node":"c-node","CheckID":"c1","Name":"c1","ServiceID":"no-such-service","Status":"passing"}}' \
        'Catalog.Register={"Node":"server-1","ID":"00000000-0000-4000-8000-0000000000cc","Address":"192.0.2.2"}' \
        'Catalog.Deregister={"Node":"no-such-node"}' \
        'Catalog.Deregister={"Node":"server-1","ServiceID":"no-such-service"}' \
        'Catalog.Deregister={"Node":"server-1","CheckID":"no-such-check"}' \
        'Coordinate.Update={"Node":"no-such-node","Coord":{"Vec":[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0],"Error":1.5,"Adjustment":0.0,"Height":0.0001}}' \
        'Operator.AutopilotSetConfiguration={"CAS":true,"Config":{"CleanupDeadServers":true,"LastContactThreshold":200000000,"MaxTrailingLogs":250,"ServerStabilizationTime":10000000000,"ModifyIndex":1}}' \
        'Operator.AutopilotGetConfiguration'
    sleep 8
    note "Coordinate.ListNodes after the coordinate batch"
    probe "$L" calls 'Coordinate.ListNodes'
    note "leader log since the calls (ERROR and WARN)"
    podman logs --since "$since" "$PFX-s${L##*.1}" 2>&1 | grep -E '\[(ERROR|WARN)\]' || true
}

item_d() {
    note "d1. Operator.FeatureGateGet on a fresh server (one server, bootstrap_expect 1)"
    agent fresh 22 -server -bootstrap-expect=1 -node=fresh
    leader_wait fresh
    probe "$P.22" calls 'Operator.FeatureGateGet' 'Operator.FeatureGateGet={"AllowStale":true}'
    podman rm -f -v -t 0 "$PFX-fresh" >/dev/null
    local fail
    for fail in 1 0; do
        note "d2. client agent behind a stub server; stub FAIL=$fail (1: FeatureGateGet refused as unknown, 0: relayed)"
        podman create --name "$PFX-s1" --network "$NET" --ip "$P.11" "$CONSUL_IMAGE" agent -datacenter=$DC -bind="$P.11" \
            -client=0.0.0.0 -server -bootstrap-expect=1 -node=server-1 -node-id=00000000-0000-4000-8000-000000000001 >/dev/null
        podman init "$PFX-s1" >/dev/null
        echo "table ip m4c { chain pre { type nat hook prerouting priority dstnat; ip saddr $P.31 tcp dport 8300 redirect to :8431; }; }" |
            podman run -i --rm --network "container:$PFX-s1" --cap-add NET_ADMIN --entrypoint nft "$CONSUL_IMAGE" -f -
        podman run -d --name "$PFX-stub" --network "container:$PFX-s1" -v "$RP/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
            -v "$HERE/m4c_probe.py:/probe/m4c_probe.py:ro,z" --entrypoint python3 "$PROBE_IMAGE" \
            -I /probe/m4c_probe.py x stub "$P.11" 8431 "$fail" >/dev/null
        podman start "$PFX-s1" >/dev/null
        leader_wait s1
        agent c 31 -node=client-1 -node-id=00000000-0000-4000-8000-000000000004 -retry-join="$P.11"
        sleep 100
        note "client agent: HTTP checks after 100 s"
        podman exec "$PFX-c" sh -c 'curl -s -o /dev/null -w "PUT /v1/kv/d %{http_code}\n" -X PUT -d x http://127.0.0.1:8500/v1/kv/d;
            curl -s -w " (GET /v1/operator/features %{http_code})\n" http://127.0.0.1:8500/v1/operator/features;
            curl -s -o /dev/null -w "GET /v1/catalog/nodes %{http_code}\n" http://127.0.0.1:8500/v1/catalog/nodes;
            consul members'
        note "stub log (FAIL=$fail)"
        podman logs "$PFX-stub" 2>&1
        note "client agent log (FAIL=$fail)"
        podman logs "$PFX-c" 2>&1
        for n in c stub s1; do podman rm -f -v -t 0 "$PFX-$n" >/dev/null; done
    done
}

item_ef() {
    servers3 tapped
    agent c 31 -node=client-1 -node-id=00000000-0000-4000-8000-000000000004 -retry-join="$P.11"
    leader_wait s1
    sleep 7
    local k i
    show() {
        note "$1: list-peers on server-1, then Status.Leader and Status.Peers on each server"
        peers s1
        for i in 11 12 13; do printf '%s: ' "$P.$i"; probe "$P.$i" calls Status.Leader Status.Peers | tr '\n' ' '; echo; done
    }
    show "initial"
    for k in 1 2 3; do
        note "transfer $k: POST /v1/operator/raft/transfer-leader on the client agent"
        podman exec "$PFX-c" curl -s -w ' %{http_code}\n' -X POST http://127.0.0.1:8500/v1/operator/raft/transfer-leader
        sleep 10
        show "after transfer $k"
    done
    sleep 2
    note "0x08 connections recorded (first byte 08), decoded"
    podman rm -f -v -t 0 "$PFX-c" >/dev/null # ends the client's connections, so the taps close them
    sleep 2
    local f
    for f in "$WORK"/tap-*/*.log; do
        [ "$(head -c 30 "$f" | awk '{print substr($3,1,2)}')" = 08 ] || continue
        echo "== ${f#"$WORK"/} (0x08)"
        podman run --rm --network none -v "$WORK:/work:z" -v "$HERE/m4c_h2dec.go:/src/main.go:ro,z" --entrypoint sh "$DEV_IMAGE" -c \
            'set -e; mkdir -p /tmp/m && cd /tmp/m && cp /src/main.go . && cp -r "$(go env GOROOT)/src/vendor/golang.org/x/net/http2/hpack" . &&
             go mod init m4c >/dev/null 2>&1 && GOFLAGS=-mod=mod go run . "/work/'"${f#"$WORK"/}"'"'
    done
}

# ---------------------------------------------------------------- M4c-2 (task 14), items g to n
raftidx() { # NAME: Raft indexes from consul info on one line
    printf '%s raft: ' "$1"
    podman exec "$PFX-$1" consul info | grep -E '^\s+(last_log_index|commit_index|applied_index|last_snapshot_index) ' |
        tr -s ' \t' ' ' | tr '\n' ' '
    echo
}
decode() { # C2S S2C [METHOD]: m4c_probe.py conns on a recording, with no network
    podman run --rm --network none -v "$RP/rpc_probe.py:/probe/rpc_probe.py:ro,z" -v "$HERE/m4c_probe.py:/probe/m4c_probe.py:ro,z" \
        -v "$ROOT/fixtures/wire/rpc/consul-2.1.1-phase1/conns:/conns:ro,z" --entrypoint python3 "$PROBE_IMAGE" \
        -I /probe/m4c_probe.py x conns "/conns/$1" "/conns/$2" "${3:-}"
}
http() { podman exec "$PFX-s1" curl -s "$@"; }
cluster3() { # the cluster of 9.1; sets L, F, LN (leader's container name)
    servers3
    leader_wait s1
    peers s1
    L=$(leader_ip s1)
    F=$(follower_ip s1)
    LN=s${L##*.1}
    note "leader $L, follower $F"
}
uuid() { cat /proc/sys/kernel/random/uuid; }

item_g() {
    note "g0. query meta of every reply in rpc/consul-2.1.1-phase1 conns/000 (recording, no new run)"
    decode 000.c2s 000.s2c
    cluster3
    note "g1. state for the reads (over HTTP on server-1): node g-node with service web and a check, key g/k,"
    note "    a session on server-1, a prepared query"
    http -X PUT -d '{"Node":"g-node","Address":"192.0.2.7","Service":{"Service":"web","Port":80},"Check":{"CheckID":"g-c","Name":"g-c","ServiceID":"web","Status":"passing"}}' http://127.0.0.1:8500/v1/catalog/register; echo
    http -X PUT -d v http://127.0.0.1:8500/v1/kv/g/k; echo
    local SID QID
    SID=$(http -X PUT -d '{"Name":"g"}' http://127.0.0.1:8500/v1/session/create | sed 's/.*"ID": *"\([^"]*\)".*/\1/')
    QID=$(http -X POST -d '{"Name":"g-q","Service":{"Service":"web"}}' http://127.0.0.1:8500/v1/query | sed 's/.*"ID": *"\([^"]*\)".*/\1/')
    note "session $SID, query $QID"
    sleep 3
    local host mode
    for host in "$L" "$F"; do
        for mode in default stale consistent; do
            note "g2. $mode reads on $host ($([ "$host" = "$L" ] && echo leader || echo follower))"
            probe "$host" meta "$mode" Status.Leader Status.Peers Catalog.ListDatacenters Catalog.ListNodes Catalog.ListServices \
                'Catalog.ServiceNodes={"ServiceName":"web"}' 'Catalog.NodeServices={"Node":"g-node"}' \
                'Catalog.NodeServiceList={"Node":"g-node"}' 'Health.NodeChecks={"Node":"g-node"}' \
                'Health.ServiceChecks={"ServiceName":"web"}' 'Health.ServiceNodes={"ServiceName":"web"}' \
                'Health.ChecksInState={"State":"any"}' 'KVS.Get={"Key":"g/k"}' 'KVS.List={"Key":"g/"}' \
                'KVS.ListKeys={"Prefix":"g/"}' "Session.Get={\"SessionID\":\"$SID\",\"Session\":\"$SID\"}" Session.List \
                'Session.NodeSessions={"Node":"server-1"}' "Session.Renew={\"SessionID\":\"$SID\",\"Session\":\"$SID\"}" \
                Coordinate.ListDatacenters Coordinate.ListNodes 'Coordinate.Node={"Node":"server-1"}' PreparedQuery.List \
                "PreparedQuery.Get={\"QueryID\":\"$QID\"}" "PreparedQuery.Execute={\"QueryIDOrName\":\"$QID\"}" \
                "PreparedQuery.Explain={\"QueryIDOrName\":\"$QID\"}" Operator.RaftGetConfiguration \
                Operator.AutopilotGetConfiguration Operator.ServerHealth Operator.AutopilotState
        done
    done
}

item_h() {
    cluster3
    local host
    for host in "$L" "$F"; do
        note "h. Datacenter \"\" and Datacenter left out, on $host ($([ "$host" = "$L" ] && echo leader || echo follower))"
        probe "$host" calls 'Status.Leader={"Datacenter":""}' 'Status.Leader={"-Datacenter":1}' \
            'Status.Peers={"Datacenter":""}' 'Status.Peers={"-Datacenter":1}' \
            'KVS.Get={"Key":"h/k","Datacenter":""}' 'KVS.Get={"Key":"h/k","-Datacenter":1}' \
            'KVS.Apply={"Op":"set","DirEnt":{"Key":"h/k","Value":"v1"},"Datacenter":""}' \
            'KVS.Apply={"Op":"set","DirEnt":{"Key":"h/k","Value":"v2"},"-Datacenter":1}' \
            'KVS.Get={"Key":"h/k"}' 'Status.Leader={"Datacenter":"other"}'
    done
}

item_i() {
    local cfg n
    for cfg in default limits; do
        note "i. one server (bootstrap_expect 1), config $cfg"
        if [ $cfg = default ]; then
            agent "i$cfg" 21 -server -bootstrap-expect=1 -node=i-server
        else
            agent "i$cfg" 22 -server -bootstrap-expect=1 -node=i-server -hcl 'limits { kv_max_value_size = 1024, txn_max_req_len = 1024 }'
        fi
        leader_wait "i$cfg"
        local ip=$P.21
        [ $cfg = default ] || ip=$P.22
        local sizes="524288 524289"
        [ $cfg = default ] || sizes="1024 1025 524288 524289"
        for n in $sizes; do
            raftidx "i$cfg"
            note "KVS.Apply set, Value $n bytes"
            # the check is a key list and the stored length over HTTP: the probe sends no yamux window updates,
            # so a reply above 256 KiB (a KVS.Get of the value) stalls in the probe, not in the server
            probe "$ip" calls "KVS.Apply={\"Op\":\"set\",\"DirEnt\":{\"Key\":\"i/k$n\",\"Value\":\"@pad:$n\"}}" \
                "KVS.ListKeys={\"Prefix\":\"i/k$n\"}"
            podman exec "$PFX-i$cfg" sh -c "printf 'stored value length over HTTP: '; curl -s http://127.0.0.1:8500/v1/kv/i/k$n?raw | wc -c"
            raftidx "i$cfg"
        done
        note "control over HTTP on the server: PUT /v1/kv with a body of 1025 bytes, then of 524289 bytes"
        podman exec "$PFX-i$cfg" sh -c 'for n in 1025 524289; do head -c $n /dev/zero | tr "\\0" x > /tmp/b;
            curl -s -w " (HTTP %{http_code}, $n bytes)\n" -X PUT --data-binary @/tmp/b http://127.0.0.1:8500/v1/kv/i/http$n; done'
        note "control over HTTP on the server: PUT /v1/txn with one KV set, body over 1024 bytes"
        podman exec "$PFX-i$cfg" sh -c 'v=$(head -c 1200 /dev/zero | tr "\\0" x | base64 -w0);
            printf "[{\"KV\":{\"Verb\":\"set\",\"Key\":\"i/httptxn\",\"Value\":\"%s\"}}]" "$v" > /tmp/t; wc -c < /tmp/t;
            curl -s -w " (HTTP %{http_code})\n" -X PUT --data-binary @/tmp/t http://127.0.0.1:8500/v1/txn | cut -c1-300'
        raftidx "i$cfg"
        for n in $sizes; do
            note "Txn.Apply, one KV set, msgpack body $n bytes"
            probe "$ip" sized Txn.Apply "{\"Ops\":[{\"KV\":{\"Verb\":\"set\",\"DirEnt\":{\"Key\":\"i/t$n\",\"Value\":\"@fill\"}}}]}" "$n"
            raftidx "i$cfg"
        done
        podman logs "$PFX-i$cfg" 2>&1 | grep -E '\[(ERROR|WARN)\]' | grep -viE 'update check|checkpoint' || true
        podman rm -f -v -t 0 "$PFX-i$cfg" >/dev/null
    done
}

item_j() {
    cluster3
    note "j. two KV entries f/a, f/b and two sessions s1, s2 on server-1, written on the leader"
    probe "$L" calls 'KVS.Apply={"Op":"set","DirEnt":{"Key":"f/a","Value":"a"}}' 'KVS.Apply={"Op":"set","DirEnt":{"Key":"f/b","Value":"b"}}' \
        'Session.Apply={"Op":"create","Session":{"Node":"server-1","Name":"s1"}}' \
        'Session.Apply={"Op":"create","Session":{"Node":"server-1","Name":"s2"}}'
    note "j. reads on the leader: no filter, a selector that matches one entry, the selector Nope == 1"
    probe "$L" calls 'KVS.List={"Key":"f/"}' 'KVS.List={"Key":"f/","Filter":"Key == \"f/a\""}' 'KVS.List={"Key":"f/","Filter":"Nope == 1"}' \
        'KVS.ListKeys={"Prefix":"f/"}' 'KVS.ListKeys={"Prefix":"f/","Filter":"Key == \"f/a\""}' 'KVS.ListKeys={"Prefix":"f/","Filter":"Nope == 1"}' \
        'Session.List' 'Session.List={"Filter":"Name == \"s1\""}' 'Session.List={"Filter":"Nope == 1"}' \
        'Session.NodeSessions={"Node":"server-1"}' 'Session.NodeSessions={"Node":"server-1","Filter":"Name == \"s1\""}' \
        'Session.NodeSessions={"Node":"server-1","Filter":"Nope == 1"}'
    note "j. control: the same Filter key on Catalog.ListNodes"
    probe "$L" calls 'Catalog.ListNodes={"Filter":"Node == \"server-1\""}' 'Catalog.ListNodes={"Filter":"Nope == 1"}'
}

item_k() {
    cluster3
    local U D
    U=$(uuid)
    D=$(uuid)
    note "k. on the leader: create with Session.ID $U; destroy of the unknown ID $D; Op renew (unknown ID, then the created one)"
    raftidx "$LN"
    probe "$L" calls "Session.Apply={\"Op\":\"create\",\"Session\":{\"ID\":\"$U\",\"Node\":\"server-1\",\"Name\":\"k\"}}" \
        "Session.Get={\"SessionID\":\"$U\",\"Session\":\"$U\"}" Session.List
    raftidx "$LN"
    probe "$L" calls "Session.Apply={\"Op\":\"destroy\",\"Session\":{\"ID\":\"$D\"}}"
    raftidx "$LN"
    probe "$L" calls "Session.Apply={\"Op\":\"renew\",\"Session\":{\"ID\":\"$D\",\"Node\":\"server-1\"}}" \
        "Session.Apply={\"Op\":\"renew\",\"Session\":{\"ID\":\"$U\",\"Node\":\"server-1\"}}"
    raftidx "$LN"
}

item_l() {
    cluster3
    note "l. on the leader: KVS.Apply Op frob; Op lock with Session \"\""
    raftidx "$LN"
    probe "$L" calls 'KVS.Apply={"Op":"frob","DirEnt":{"Key":"l/k","Value":"v"}}' 'KVS.Get={"Key":"l/k"}'
    raftidx "$LN"
    probe "$L" calls 'KVS.Apply={"Op":"lock","DirEnt":{"Key":"l/k","Value":"v","Session":""}}' 'KVS.Get={"Key":"l/k"}'
    raftidx "$LN"
    note "control: one KVS.Apply set"
    probe "$L" calls 'KVS.Apply={"Op":"set","DirEnt":{"Key":"l/k","Value":"v"}}'
    raftidx "$LN"
}

item_m() {
    note "m. Operator.AutopilotState reply of rpc/consul-2.1.1-phase1 conns/000 with msgpack formats (recording, no new run)"
    decode 000.c2s 000.s2c Operator.AutopilotState | sed -n '/Operator.AutopilotState/,/^Seq/p'
}

item_n() {
    cluster3
    local k i
    for k in before-write after-write; do
        note "n. $k: consul info, Operator.RaftGetConfiguration (default, then AllowStale) on each server, consul info"
        for i in 1 2 3; do raftidx "s$i"; done
        for i in 11 12 13; do
            printf '%s: ' "$P.$i"
            probe "$P.$i" calls Operator.RaftGetConfiguration 'Operator.RaftGetConfiguration={"AllowStale":true}'
        done
        for i in 1 2 3; do raftidx "s$i"; done
        if [ $k = before-write ]; then
            note "one write: KVS.Apply set on the leader"
            probe "$L" calls 'KVS.Apply={"Op":"set","DirEnt":{"Key":"n/k","Value":"v"}}'
            sleep 1
        fi
    done
}

# ---------------------------------------------------------------- M4c-2b (task 20), items o to w
# NET=unsu-m4c3 P=10.89.235 PFX=m4c3; rpc.md section 9.17.
nodeid() { echo "00000000-0000-4000-8000-00000000000${1##*.1}"; } # IP of server-N -> its node ID
CO='"Error":1.5,"Adjustment":0.0,"Height":0.0001'
coord() { # NODE X: Coordinate.Update body with Vec [X, 0, 0, 0, 0, 0, 0, 0]
    printf 'Coordinate.Update={"Node":"%s","Coord":{"Vec":[%s,0.0,0.0,0.0,0.0,0.0,0.0,0.0],%s}}' "$1" "$2" "$CO"
}
reg() { http -s -o /dev/null -w "register $(echo "$1" | cut -c1-60)...: %{http_code}\n" -X PUT -d "$1" http://127.0.0.1:8500/v1/catalog/register; }

item_o() {
    note "o1. three servers started; the probe polls Status.Leader on server-1, then reads coordinates at once"
    servers3
    probe "$P.11" firstleader Coordinate.ListNodes 'Coordinate.Node={"Node":"server-1"}' Coordinate.ListNodes
    leader_wait s1
    peers s1
    L=$(leader_ip s1)
    F=$(follower_ip s1)
    LN=s${L##*.1}
    note "leader $L, follower $F"
    note "o2. node o-node registered (HTTP) without a coordinate; Coordinate.Node for it and for an unknown node"
    reg '{"Node":"o-node","Address":"192.0.2.5"}'
    sleep 1
    probe "$L" calls 'Coordinate.Node={"Node":"o-node"}' 'Coordinate.Node={"Node":"no-such-node"}' Coordinate.ListNodes
    local spec
    for spec in \
        'Coordinate.Update={"Node":"o-node","Coord":{"Vec":[0.1,0.0,0.0,0.0,0.0,0.0,0.0],'"$CO"'}}' \
        'Coordinate.Update={"Node":"o-node","Coord":{"Vec":[0.1,0.0,NaN,0.0,0.0,0.0,0.0,0.0],'"$CO"'}}' \
        'Coordinate.Update={"Node":"o-node","Coord":{"Vec":[0.1,0.0,0.0,0.0,0.0,0.0,0.0,0.0],"Error":1.5,"Adjustment":0.0,"Height":Infinity}}' \
        "$(coord o-ghost 0.1)"; do
        note "o3. on the leader: ${spec:0:120}"
        raftidx "$LN"
        probe "$L" calls "$spec"
        raftidx "$LN"
        sleep 6
        note "6 s later"
        raftidx "$LN"
        probe "$L" calls 'Coordinate.Node={"Node":"o-node"}' 'Coordinate.Node={"Node":"o-ghost"}'
    done
    note "o4. the 7-number update sent to a follower"
    probe "$F" calls 'Coordinate.Update={"Node":"o-node","Coord":{"Vec":[0.1,0.0,0.0,0.0,0.0,0.0,0.0],'"$CO"'}}'
    local host
    for host in "$L" "$F"; do
        note "o5. Coordinate.ListDatacenters with the body {} and with Datacenter unsu-ref on $host"
        probe "$host" calls 'Coordinate.ListDatacenters={"-Datacenter":1,"-Token":1}' 'Coordinate.ListDatacenters={"-Token":1}' \
            Coordinate.ListDatacenters
    done
    note "o6. Coordinate.ListNodes with MinQueryIndex = its current Index, MaxQueryTime 10 s, on the leader (twice)"
    probe "$L" block Coordinate.ListNodes '{}' 10000000000 current 2
    note "o7. a valid Coordinate.Update for registered nodes (o-node, then o-node2) on the leader; Coordinate.Node every 0.25 s"
    note "    until it lists the node (at most 20 s)"
    reg '{"Node":"o-node2","Address":"192.0.2.6"}'
    local n
    for n in o-node o-node2; do
        raftidx "$LN"
        probe "$L" untilset Coordinates "$(coord $n 0.3)" "Coordinate.Node={\"Node\":\"$n\"}"
        raftidx "$LN"
    done
}

item_p() {
    cluster3
    local host U
    U=$(uuid)
    for host in "$L" "$F"; do
        note "p1. Raft peer removals that name no peer, on $host ($([ "$host" = "$L" ] && echo leader || echo follower))"
        raftidx "$LN"
        probe "$host" calls "Operator.RaftRemovePeerByID={\"ID\":\"$U\"}" 'Operator.RaftRemovePeerByID={"ID":""}' \
            "Operator.RaftRemovePeerByAddress={\"Address\":\"$P.99:8300\"}" 'Operator.RaftRemovePeerByAddress={"Address":""}'
        raftidx "$LN"
    done
    peers s1
    local FID FN
    FID=$(nodeid "$F")
    FN=s${F##*.1}
    note "p2. remove the follower $F (ID $FID) through the leader; configuration and peers 1 s and 10 s later (leader)"
    raftidx "$LN"
    probe "$L" calls "Operator.RaftRemovePeerByID={\"ID\":\"$FID\"}" sleep=1 Operator.RaftGetConfiguration Status.Peers \
        sleep=9 Operator.RaftGetConfiguration Status.Peers
    raftidx "$LN"
    note "the removed server's own view, and list-peers on the leader"
    probe "$F" calls Status.Leader Status.Peers 'Operator.RaftGetConfiguration={"AllowStale":true}'
    peers "$LN"
    note "p3. about 55 s after the removal"
    sleep 45
    peers "$LN"
    probe "$L" calls Status.Peers
    podman logs "$PFX-$LN" 2>&1 | grep -iE 'remov|added|reconcil|join' | grep -v 'update check' | tail -n 20 || true
    note "p4. 25 s later, without any action"
    sleep 25
    peers "$LN"
    note "p5. restore: restart the removed server's container, wait 30 s"
    podman restart -t 10 "$PFX-$FN" >/dev/null
    sleep 30
    peers "$LN"
    probe "$L" calls Status.Peers
}

item_q() {
    cluster3
    local host mode m extra
    for host in "$L" "$F"; do
        for mode in default stale; do
            extra=""
            [ $mode = stale ] && extra=',"AllowStale":true'
            note "q1. $mode, MinQueryIndex 2^40, MaxQueryTime 3 s, on $host ($([ "$host" = "$L" ] && echo leader || echo follower))"
            for m in Operator.RaftGetConfiguration Operator.AutopilotGetConfiguration Operator.FeatureGateGet; do
                FRESH=1 probe "$host" calls "$m={\"MinQueryIndex\":1099511627776,\"MaxQueryTime\":3000000000$extra}"
            done
        done
    done
    note "q2. Operator.AutopilotSetConfiguration with CAS true and the current ModifyIndex, on the leader"
    local out cfg
    out=$(probe "$L" calls Operator.AutopilotGetConfiguration)
    echo "$out"
    cfg=$(echo "$out" | sed 's/.*; body //' | jq -c '.MaxTrailingLogs = 251')
    note "Config: the reply above with MaxTrailingLogs 251 (ModifyIndex unchanged): $cfg"
    raftidx "$LN"
    probe "$L" calls "Operator.AutopilotSetConfiguration={\"CAS\":true,\"Config\":$cfg}" Operator.AutopilotGetConfiguration
    raftidx "$LN"
    note "the same request again (its ModifyIndex is now stale), MaxTrailingLogs 252"
    probe "$L" calls "Operator.AutopilotSetConfiguration={\"CAS\":true,\"Config\":$(echo "$cfg" | jq -c '.MaxTrailingLogs = 252')}" \
        Operator.AutopilotGetConfiguration
}

logkeep() { grep -E '^([0-9]{4}-[0-9]{2}-[0-9]{2}T|panic: )' || true; } # log lines with a timestamp, and the panic line; nothing else (no stack)
anypeers() { # list-peers on the first server that answers
    local i
    for i in 1 2 3; do peers "s$i" 2>/dev/null && return; done
    echo "(no server answered list-peers)"
}

item_r() {
    note "r0. the refused archives, built from rpc/consul-2.1.1-phase1/snapshot.snap (no network)"
    podman run --rm --network none -v "$RP/rpc_probe.py:/probe/rpc_probe.py:ro,z" -v "$HERE/m4c_probe.py:/probe/m4c_probe.py:ro,z" \
        -v "$ROOT/fixtures/wire/rpc/consul-2.1.1-phase1:/p1:ro,z" -v "$WORK:/work:z" --entrypoint python3 "$PROBE_IMAGE" \
        -I /probe/m4c_probe.py x mkbad /p1/snapshot.snap /work
    cp "$ROOT/fixtures/wire/rpc/consul-2.1.1-phase1/snapshot.snap" "$WORK/r-phase1.snap"
    ls -l "$WORK"/r-* | awk '{print $5, $NF}' | sed "s|$WORK/||"
    cluster3
    local f
    for f in r-empty.bin r-zero100.bin r-gzip-notar.bin r-badsum.snap r-padded.snap r-repack.snap dc-other:r-phase1.snap \
        save-dc-other r-phase1.snap op2:r-phase1.snap r-type99.snap; do
        note "r1. on the leader: $f"
        L=$(anypeers | awk '$4=="leader"{split($3,a,":"); print a[1]}')
        LN=s${L##*.1}
        raftidx "$LN"
        case $f in
            dc-other:*) SNAPDC=other probe "$L" snap 1 0 "/work/${f#*:}" ;;
            save-dc-other) SNAPDC=other probe "$L" snap 0 0 "/work/r-save-other.snap"
                if [ -s "$WORK/r-save-other.snap" ]; then tar -xzOf "$WORK/r-save-other.snap" meta.json; fi ;;
            op2:*) probe "$L" snap 2 0 "/work/${f#*:}" ;;
            *) probe "$L" snap 1 0 "/work/$f" ;;
        esac
        raftidx "$LN" || true
        sleep 2
        raftidx "$LN" || true
        podman ps -a --filter "name=^$PFX-s" --format '{{.Names}} {{.Status}}' | tr '\n' ';'
        echo
        anypeers | tail -n +2 | awk '{print $1, $4}' | tr '\n' ' '
        echo
    done
    note "the old leader $LN after the type-99 restore: container state, the last lines of its log"
    podman inspect -f '{{.State.Status}} exit code {{.State.ExitCode}}' "$PFX-$LN"
    podman logs "$PFX-$LN" 2>&1 | logkeep | tail -n 12 | cut -c1-400
    note "earlier ERROR, WARN and snapshot lines of that log"
    podman logs "$PFX-$LN" 2>&1 | logkeep | grep -E '\[(ERROR|WARN)\]|snapshot|^panic: ' | grep -vE 'update check|checkpoint|controller-runtime|v2_exports' | tail -n 40 | cut -c1-300 || true
    note "the two other servers 15 s later"
    sleep 15
    anypeers
    note "start the old leader's container again; 30 s later"
    podman start "$PFX-$LN" >/dev/null
    sleep 30
    podman inspect -f '{{.State.Status}} exit code {{.State.ExitCode}}' "$PFX-$LN"
    anypeers
    podman logs --since 35s "$PFX-$LN" 2>&1 | logkeep | grep -E '\[(ERROR|WARN)\]|^panic: |snapshot' | grep -vE 'update check|checkpoint' | tail -n 10 | cut -c1-300 || true
    L=$(anypeers | awk '$4=="leader"{split($3,a,":"); print a[1]}')
    LN=s${L##*.1}
    local k
    for k in 1 2; do
        note "r2. save $k on the leader $L; consul info right after it; meta.json of the archive"
        probe "$L" snap 0 0 "/work/r-save$k.snap"
        raftidx "$LN"
        tar -xzOf "$WORK/r-save$k.snap" meta.json
        if [ $k = 1 ]; then
            note "three writes (KVS.Apply set) on the leader"
            probe "$L" calls 'KVS.Apply={"Op":"set","DirEnt":{"Key":"r/1","Value":"dg=="}}' \
                'KVS.Apply={"Op":"set","DirEnt":{"Key":"r/2","Value":"dg=="}}' 'KVS.Apply={"Op":"set","DirEnt":{"Key":"r/3","Value":"dg=="}}'
            raftidx "$LN"
        fi
    done
}

catalog_state() { # nodes n-a, n-b with meta and services; prepared queries q-a, q-b; coordinates for n-a, n-b
    reg '{"Node":"n-a","Address":"192.0.2.1","NodeMeta":{"env":"prod","rack":"r1"},"Service":{"ID":"web","Service":"web","Tags":["a","common"],"Port":80},"Check":{"CheckID":"c-web","Name":"c-web","ServiceID":"web","Status":"passing"}}'
    reg '{"Node":"n-b","Address":"192.0.2.2","NodeMeta":{"env":"prod","rack":"r2"},"Service":{"ID":"web","Service":"web","Tags":["b","common"],"Port":80},"Check":{"CheckID":"c-web","Name":"c-web","ServiceID":"web","Status":"passing"}}'
    reg '{"Node":"n-b","Address":"192.0.2.2","NodeMeta":{"env":"prod","rack":"r2"},"Service":{"ID":"db","Service":"db","Port":5432},"Check":{"CheckID":"c-db","Name":"c-db","ServiceID":"db","Status":"passing"}}'
    local i st
    for i in 1 2 3; do
        st=$(echo passing warning critical | cut -d' ' -f$i)
        reg '{"Node":"n-a","Address":"192.0.2.1","NodeMeta":{"env":"prod","rack":"r1"},"Service":{"ID":"hf-'$i'","Service":"hf","Port":'$i'},"Check":{"CheckID":"c-hf-'$i'","Name":"c-hf-'$i'","ServiceID":"hf-'$i'","Status":"'$st'"}}'
    done
    http -X POST -d '{"Name":"q-a","Service":{"Service":"web"}}' http://127.0.0.1:8500/v1/query; echo
    http -X POST -d '{"Name":"q-b","Service":{"Service":"db"}}' http://127.0.0.1:8500/v1/query; echo
    probe "$L" calls "$(coord n-a 0.25)" "$(coord n-b 0.75)"
    sleep 7
}

item_s() {
    cluster3
    catalog_state
    local spec sel base
    for spec in \
        'Catalog.ListNodes|{}|Node == \"n-a\"' \
        'Catalog.ListServices|{}|ServiceName == \"web\"' \
        'Catalog.ServiceNodes|{"ServiceName":"web"}|Node == \"n-a\"' \
        'Catalog.NodeServices|{"Node":"n-b"}|Service == \"db\"' \
        'Catalog.NodeServiceList|{"Node":"n-b"}|Service == \"db\"' \
        'Health.NodeChecks|{"Node":"n-b"}|ServiceName == \"db\"' \
        'Health.ServiceChecks|{"ServiceName":"web"}|Node == \"n-a\"' \
        'Health.ServiceNodes|{"ServiceName":"web"}|Node.Node == \"n-a\"' \
        'Health.ChecksInState|{"State":"any"}|Node == \"n-a\" and CheckID == \"c-web\"' \
        'PreparedQuery.List|{}|Name == \"q-a\"' \
        'Coordinate.ListNodes|{}|Node == \"n-a\"' \
        'Coordinate.Node|{"Node":"n-a"}|Node == \"n-a\"'; do
        IFS='|' read -r m base sel <<<"$spec"
        base=${base%\}}
        [ "$base" = "{" ] || base="$base,"
        note "s. $m: no Filter, Filter $sel, Filter Nope == 1, Filter Node == (unparsable)"
        FRESH=1 probe "$L" calls "$m=${base%,}}" "$m=$base\"Filter\":\"$sel\"}" "$m=$base\"Filter\":\"Nope == 1\"}" \
            "$m=$base\"Filter\":\"Node ==\"}"
    done
}

item_t() {
    cluster3
    catalog_state
    local m b
    note "t1. NodeMetaFilters: one pair (rack r1), two pairs (env prod, rack r2), and none"
    for m in 'Catalog.ListNodes|{' 'Catalog.ServiceNodes|{"ServiceName":"web",' 'Health.ServiceNodes|{"ServiceName":"web",' \
        'Health.ChecksInState|{"State":"any",' 'Health.NodeChecks|{"Node":"n-a",'; do
        b=${m#*|}
        m=${m%%|*}
        FRESH=1 probe "$L" calls "$m=${b%,}}" "$m=$b\"NodeMetaFilters\":{\"rack\":\"r1\"}}" \
            "$m=$b\"NodeMetaFilters\":{\"env\":\"prod\",\"rack\":\"r2\"}}"
    done
    note "t2. tags on the service web (n-a: a, common; n-b: b, common)"
    for m in Catalog.ServiceNodes Health.ServiceNodes; do
        probe "$L" order "$m={\"ServiceName\":\"web\"}" "$m={\"ServiceName\":\"web\",\"ServiceTag\":\"a\"}" \
            "$m={\"ServiceName\":\"web\",\"ServiceTag\":\"a\",\"TagFilter\":true}" \
            "$m={\"ServiceName\":\"web\",\"ServiceTag\":\"a\",\"TagFilter\":false}" \
            "$m={\"ServiceName\":\"web\",\"ServiceTags\":[\"a\",\"common\"]}" \
            "$m={\"ServiceName\":\"web\",\"ServiceTags\":[\"a\",\"common\"],\"TagFilter\":true}" \
            "$m={\"ServiceName\":\"web\",\"ServiceTags\":[\"a\",\"common\"],\"TagFilter\":false}" \
            "$m={\"ServiceName\":\"web\",\"ServiceTags\":[\"a\",\"b\"],\"TagFilter\":true}" \
            "$m={\"ServiceName\":\"web\",\"ServiceTags\":[\"common\"],\"TagFilter\":true}"
    done
    note "t3. Health.ServiceNodes of hf (hf-1 passing, hf-2 warning, hf-3 critical) with HealthFilterType 0 to 3"
    FRESH=1 probe "$L" calls 'Health.ServiceNodes={"ServiceName":"hf"}' 'Health.ServiceNodes={"ServiceName":"hf","HealthFilterType":0}' \
        'Health.ServiceNodes={"ServiceName":"hf","HealthFilterType":1}' 'Health.ServiceNodes={"ServiceName":"hf","HealthFilterType":2}' \
        'Health.ServiceNodes={"ServiceName":"hf","HealthFilterType":3}' | sed 's/"Output": "[^"]*"/"Output": "-"/g'
    note "t4. Health.ChecksInState with State bogus (and passing, as a control)"
    probe "$L" calls 'Health.ChecksInState={"State":"bogus"}' 'Health.ChecksInState={"State":"warning"}'
}

item_u() {
    cluster3
    note "u1. nodes (registered in this order): u-far x=2.0, u-b x=0.75, u-c (no coordinate), u-src x=0.5, u-a x=0.25,"
    note "    u-0 (no coordinate); each with service u-svc and a passing check; prepared query u-q for u-svc"
    local n
    for n in u-far u-b u-c u-src u-a u-0; do
        reg '{"Node":"'$n'","Address":"192.0.2.9","Service":{"ID":"u-svc","Service":"u-svc","Port":1},"Check":{"CheckID":"u-c","Name":"u-c","ServiceID":"u-svc","Status":"passing"}}'
    done
    http -X POST -d '{"Name":"u-q","Service":{"Service":"u-svc"}}' http://127.0.0.1:8500/v1/query; echo
    probe "$L" calls "$(coord u-far 2.0)" "$(coord u-b 0.75)" "$(coord u-src 0.5)" "$(coord u-a 0.25)"
    sleep 7
    probe "$L" calls Coordinate.ListNodes
    local m src
    for m in 'Catalog.ListNodes={' 'Catalog.ServiceNodes={"ServiceName":"u-svc",' 'Health.ServiceNodes={"ServiceName":"u-svc",' \
        'PreparedQuery.Execute={"QueryIDOrName":"u-q",'; do
        for src in none u-src nobody; do
            note "u2. ${m%%=*}, Source.Node $src, three times"
            if [ $src = none ]; then
                probe "$L" order "${m%,}}" "${m%,}}" "${m%,}}"
            else
                n="$m\"Source\":{\"Datacenter\":\"unsu-ref\",\"Node\":\"$src\"}}"
                probe "$L" order "$n" "$n" "$n"
            fi
        done
    done
    note "u3. the same with Source.Node u-src on a follower, stale"
    probe "$F" order 'Catalog.ListNodes={"AllowStale":true,"Source":{"Datacenter":"unsu-ref","Node":"u-src"}}' \
        'Health.ServiceNodes={"ServiceName":"u-svc","AllowStale":true,"Source":{"Datacenter":"unsu-ref","Node":"u-src"}}'
}

item_v() {
    cluster3
    local host
    for host in "$L" "$F"; do
        note "v. catalog write refusals on $host ($([ "$host" = "$L" ] && echo leader || echo follower))"
        probe "$host" calls 'Catalog.Register={"Address":"192.0.2.9"}' \
            'Catalog.Register={"Node":"v-node","SkipNodeUpdate":false}' \
            'Catalog.Register={"Node":"v-node","Address":"192.0.2.9","Service":{"ID":"v-svc","Port":1}}' \
            'Catalog.Register={"Node":"v-node","Address":"192.0.2.9","Service":{"Port":1}}' \
            'Catalog.Deregister={}' \
            'Catalog.Register={"Node":"v-node","Address":"192.0.2.9","Service":{"ID":"v-svc","Service":"v-svc","Port":1}}' \
            'Catalog.Deregister={"Node":"v-node"}'
    done
}

item_w() {
    cluster3
    local host
    note "w1. Operator.ServerHealth and Operator.AutopilotState on the leader, and on a follower (default, then stale)"
    probe "$L" typedcalls Operator.ServerHealth Operator.AutopilotState
    probe "$F" typedcalls Operator.ServerHealth Operator.AutopilotState 'Operator.ServerHealth={"AllowStale":true}' \
        'Operator.AutopilotState={"AllowStale":true}'
    local P2 P2N
    P2=$(peers s1 | awk '$4=="follower"{split($3,a,":"); print a[1]}' | tail -n 1)
    P2N=s${P2##*.1}
    note "w2. the follower $P2 paused for 3 s (podman pause), then both calls on the leader and HTTP on the leader"
    podman pause "$PFX-$P2N" >/dev/null || echo "(pause failed)"
    sleep 3
    probe "$L" typedcalls Operator.ServerHealth Operator.AutopilotState
    podman exec "$PFX-$LN" curl -s http://127.0.0.1:8500/v1/operator/autopilot/health; echo
    podman exec "$PFX-$LN" curl -s http://127.0.0.1:8500/v1/operator/autopilot/state; echo
    podman unpause "$PFX-$P2N" >/dev/null || echo "(unpause failed)"
}

item_x() { # M4c-2b2 task 31 Step 0 (rpc.md 9.18); run with NET=unsu-m4c4 P=10.89.238 PFX=m4c4
    note "x0. build m4c_h2stub.go (Go standard library) in the dev image, --network none"
    podman run --rm --network none -v "$WORK:/work:z" -v "$HERE/m4c_h2stub.go:/src/main.go:ro,z" --entrypoint sh "$DEV_IMAGE" -c \
        'set -e; mkdir -p /tmp/m && cd /tmp/m && cp /src/main.go . && go mod init m4c >/dev/null 2>&1 && CGO_ENABLED=0 go build -o /work/h2stub .'
    local sub u k n
    get() { # URL LABEL: one HTTP GET on the client agent, headers and body
        note "x2. GET $1 on the client agent ($2)"
        podman exec "$PFX-c" curl -s -m 60 -D - -w '\n(HTTP %{http_code}, %{time_total} s)\n' "http://127.0.0.1:8500$1" |
            grep -viE '^(date|content-length):'
    }
    for sub in 1 0; do
        note "x1. client agent behind a stub server; SUB=$sub (1: 0x08 Subscribe refused with grpc-status 12, 0: 0x08 relayed)"
        podman create --name "$PFX-s1" --network "$NET" --ip "$P.11" "$CONSUL_IMAGE" agent -datacenter=$DC -bind="$P.11" \
            -client=0.0.0.0 -server -bootstrap-expect=1 -node=server-1 -node-id=00000000-0000-4000-8000-000000000001 >/dev/null
        podman init "$PFX-s1" >/dev/null
        echo "table ip m4c { chain pre { type nat hook prerouting priority dstnat; ip saddr $P.31 tcp dport 8300 redirect to :8431; }; }" |
            podman run -i --rm --network "container:$PFX-s1" --cap-add NET_ADMIN --entrypoint nft "$CONSUL_IMAGE" -f -
        podman run -d --name "$PFX-stub" --network "container:$PFX-s1" -v "$RP/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
            -v "$HERE/m4c_probe.py:/probe/m4c_probe.py:ro,z" --entrypoint python3 "$PROBE_IMAGE" \
            -I /probe/m4c_probe.py x stub "$P.11" 8431 0 "$([ $sub = 1 ] && echo 127.0.0.1:8432)" >/dev/null
        [ $sub = 1 ] && podman run -d --name "$PFX-h2stub" --network "container:$PFX-s1" -v "$WORK:/work:z" \
            --entrypoint /work/h2stub "$PROBE_IMAGE" 127.0.0.1:8432 "$P.11:8300" >/dev/null
        podman start "$PFX-s1" >/dev/null
        leader_wait s1
        reg '{"Node":"n-web","Address":"192.0.2.9","Service":{"ID":"web","Service":"web","Port":80},"Check":{"CheckID":"c-web","Name":"c-web","ServiceID":"web","Status":"passing"}}'
        agent c 31 -node=client-1 -node-id=00000000-0000-4000-8000-000000000004 -retry-join="$P.11"
        sleep 30
        podman exec "$PFX-c" consul members
        for k in 1 2; do
            for u in '/v1/health/service/web?index=1&wait=2s' '/v1/health/service/web?cached'; do get "$u" "call $k"; done
        done
        get /v1/health/service/web "extra: no index, not cached"
        note "x3. 60 s with no call, then the blocking call once more"
        sleep 60
        get '/v1/health/service/web?index=1&wait=2s' "call 3, 60 s later"
        note "x4. for 60 s: the blocking call again, 1 s after each answer (one line per call)"
        podman exec "$PFX-c" sh -c 'end=$(($(date +%s) + 60)); while [ "$(date +%s)" -lt $end ]; do t=$(date -u +%T)
            r=$(curl -s -m 60 -D /tmp/h -o /tmp/b -w "HTTP %{http_code} %{time_total} s" "http://127.0.0.1:8500/v1/health/service/web?index=1&wait=2s")
            printf "%s %s index %s backend %s body %s\n" "$t" "$r" "$(sed -n "s/^X-Consul-Index: *//Ip" /tmp/h | tr -d "\r")" \
                "$(sed -n "s/^X-Consul-Query-Backend: *//Ip" /tmp/h | tr -d "\r")" "$(head -c 24 /tmp/b)"; sleep 1; done'
        sleep 5
        note "stub log (SUB=$sub)"
        podman logs "$PFX-stub" 2>&1
        if [ $sub = 1 ]; then note "h2 stub log"; podman logs "$PFX-h2stub" 2>&1; fi
        note "client agent log (SUB=$sub)"
        podman logs "$PFX-c" 2>&1
        for n in c stub h2stub s1; do podman rm -f -v -t 0 "$PFX-$n" >/dev/null 2>&1 || true; done
    done
}

case $ITEM in
    a | b | c | d | ef | g | h | i | j | k | l | m | n | o | p | q | r | s | t | u | v | w | x) "item_$ITEM" 2>&1 | tee "$HERE/M4c-$ITEM-$RUN.txt" ;;
    *) sed -n '2,8p' "$0"; exit 2 ;;
esac
echo "WORK=$WORK"
