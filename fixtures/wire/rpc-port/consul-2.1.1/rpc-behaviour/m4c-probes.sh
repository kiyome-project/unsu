#!/usr/bin/env bash
# M4c task 1 probes of Consul 2.1.1 servers (docs/protocol/rpc.md section 9.10, http-api.md 3.4.3), and the M4c-2
# probes (task 14, items g to n: rpc.md section 9.16).
# Black box, as rpc-behaviour.sh: a private `--internal` podman network, static addresses, joins by address,
# nothing published, no agent with egress; the probe container sits only on that network.
# Runs on the host because it starts containers:
#   m4c-probes.sh ITEM RUN     ITEM a | b | c | d | ef | g ... n; RUN a name (1, 2); writes M4c-ITEM-RUN.txt beside this file
# M4c-2 runs use NET=unsu-m4c2 P=10.89.234 PFX=m4c2 (any free private subnet works).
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
    podman rm -f -t 0 $(podman ps -a --format '{{.Names}}' | grep "^$PFX-" || true) >/dev/null 2>&1 || true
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
probe() { # IP SCENARIO ARGS...
    podman run --rm --network "$NET" --ip "$P.50" -e HOLD="${HOLD:-60}" -e HC="${HC:-0}" -v "$RP/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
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
    podman rm -f -t 0 "$PFX-src" >/dev/null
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
    podman rm -f -t 0 "$PFX-fresh" >/dev/null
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
        for n in c stub s1; do podman rm -f -t 0 "$PFX-$n" >/dev/null; done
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
    podman rm -f -t 0 "$PFX-c" >/dev/null # ends the client's connections, so the taps close them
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
        podman rm -f -t 0 "$PFX-i$cfg" >/dev/null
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

case $ITEM in
    a | b | c | d | ef | g | h | i | j | k | l | m | n) "item_$ITEM" 2>&1 | tee "$HERE/M4c-$ITEM-$RUN.txt" ;;
    *) sed -n '2,8p' "$0"; exit 2 ;;
esac
echo "WORK=$WORK"
