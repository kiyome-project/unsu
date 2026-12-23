#!/usr/bin/env bash
# Flag sets in $B, $P and friends are split into words on purpose.
# shellcheck disable=SC2086
# Records server configuration and `consul agent` behaviour (docs/protocol/config.md sections 9 and 10)
# from the Consul 2.1.1 reference image used as a black box.
#   fixtures/config/record.sh [OUTDIR]     # OUTDIR defaults to fixtures/config/golden
# Every agent runs in a throw-away container with --network none, except the one `server` case, which runs on a
# private --internal podman network (no route out). No agent ever sits on a network with egress.
# `--entrypoint consul` skips the image's wrapper script, which would add -data-dir and -config-dir itself.
# Record twice and `diff -r` the two directories. Needs podman and python3.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE=$ROOT/fixtures/config
OUT=${1:-$HERE/golden}
IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
NET=unsu_cfgrec
TMP=$(mktemp -d)
cleanup() { podman rm -f -v -t 0 cfgrec >/dev/null 2>&1; podman network rm -f $NET >/dev/null 2>&1; rm -rf "$TMP"; }
trap cleanup EXIT
trap 'exit 130' INT TERM
mkdir -p "$OUT"
find "$OUT" -maxdepth 1 -type f \( -name "*.cmd" -o -name "*.json" -o -name "*.fields" -o -name "*.code" -o -name "*.log" -o -name "*.stdout" -o -name "*.stderr" -o -name keyring.txt \) -delete
podman network rm -f $NET >/dev/null 2>&1
podman network create --internal --subnet 10.89.241.0/24 $NET >/dev/null || exit 1

# log lines of interest, timestamps removed
logfilter() { sed -n -E 's/^[0-9T:.Z-]+ (\[[A-Z]+\] +agent(\.[a-z_.]+)?: .*)$/\1/p; s/^(==> .*)$/\1/p; s/^[[:space:]]*\* (.*invalid ip address.*)$/\1/p' | grep -E '^==> [a-z_]|^==> .*(cannot|requires|not allowed|invalid)|invalid ip address|Error starting|Exit code|bootstrap|joining|Join cluster failed|Retry join failed|keyring' ; }
# agent CASE NETARGS FIELDS args... : run an agent, wait for HTTP, write CASE.cmd and CASE.fields (Key = json lines of
# DebugConfig, FIELDS comma separated, or "*" for the whole DebugConfig as CASE.json); or, if it exits, CASE.code and CASE.log.
# FIELDS "x" or "exit" marks a case that must exit; "exit" waits for the exit instead of for HTTP.
agent() {
    local name=$1 net=$2 fields=$3
    shift 3
    podman rm -f -v -t 0 cfgrec >/dev/null 2>&1
    printf 'consul agent' >"$OUT/$name.cmd"
    printf ' %q' "$@" >>"$OUT/$name.cmd"
    echo >>"$OUT/$name.cmd"
    # shellcheck disable=SC2086 # NETARGS is split on purpose
    podman run -d --name cfgrec $net -v "$HERE/cfg:/cfg:ro,Z" --entrypoint consul "$IMAGE" agent "$@" >/dev/null
    local _i
    for _i in $(seq 1 60); do
        if [ "$fields" != exit ] && podman exec cfgrec wget -qO- http://127.0.0.1:8500/v1/agent/self >"$TMP/self" 2>/dev/null; then
            python3 -I - "$TMP/self" "$fields" "$OUT/$name" <<'P'
import json, sys
d = json.load(open(sys.argv[1]))["DebugConfig"]
if sys.argv[2] == "*":
    json.dump(d, open(sys.argv[3] + ".json", "w"), indent=1, sort_keys=True)
    open(sys.argv[3] + ".json", "a").write("\n")
else:
    open(sys.argv[3] + ".fields", "w").write("".join(f"{k} = {json.dumps(d[k])}\n" for k in sys.argv[2].split(",")))
P
            podman rm -f -v -t 0 cfgrec >/dev/null 2>&1
            return 0
        fi
        [ "$(podman inspect -f '{{.State.Status}}' cfgrec)" = running ] || break
        sleep 0.5
    done
    sleep 0.5
    podman inspect -f '{{.State.ExitCode}}' cfgrec >"$OUT/$name.code"
    podman logs cfgrec 2>&1 | logfilter >"$OUT/$name.log"
    podman rm -f -v -t 0 cfgrec >/dev/null 2>&1
}
NONE="--network none"
B="-server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -node=n1 -node-id=00000000-0000-4000-8000-0000000000a1"

# ---- 1. consul validate, one file per case
for f in "$HERE"/cfg/validate/*.json; do
    n=$(basename "$f" .json)
    podman run --rm --network none -v "$HERE/cfg/validate:/c:ro,Z" "$IMAGE" validate "/c/$n.json" >"$OUT/validate-$n.stdout" 2>"$OUT/validate-$n.stderr"
    echo $? >"$OUT/validate-$n.code"
    echo "validate /c/$n.json" >"$OUT/validate-$n.cmd"
done

# ---- 2. the whole DebugConfig of a -dev agent and of a server
agent dev "$NONE" '*' -dev -node=n1 -node-id=00000000-0000-4000-8000-0000000000a1
agent server "--network $NET --ip 10.89.241.11" '*' -node=n1 -node-id=00000000-0000-4000-8000-0000000000a1 -config-file=/cfg/server.hcl \
    -retry-join=10.89.241.12 -retry-join=10.89.241.13 -data-dir=/tmp/d

# ---- 3. precedence: files, directories, flags, -hcl
P=Datacenter,NodeName,RetryJoinLAN,ServerPort,DNSPort,SerfPortLAN,NodeMeta,LeaveOnTerm,SessionTTLMin,RetryJoinIntervalLAN,RetryJoinMaxAttemptsLAN
agent prec-all "$NONE" $P -server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -config-file=/cfg/p1.json -config-dir=/cfg/dir -datacenter=clidc \
    -retry-join=10.0.0.9 -node=clinode -hcl='ports { serf_lan = 9400 }' -retry-interval=7s -retry-max=3 -node-id=00000000-0000-4000-8000-0000000000a1
agent prec-dir-last "$NONE" Datacenter,RetryJoinLAN,ServerPort,NodeMeta $B -config-file=/cfg/p1.json -config-dir=/cfg/dir
agent prec-file-last "$NONE" Datacenter,RetryJoinLAN,ServerPort,NodeMeta $B -config-dir=/cfg/dir -config-file=/cfg/p1.json
agent prec-hcl-flag "$NONE" Datacenter -server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -node-id=00000000-0000-4000-8000-0000000000a1 -hcl='datacenter="hcldc"' -datacenter=flagdc
agent prec-flag-hcl "$NONE" Datacenter -server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -node-id=00000000-0000-4000-8000-0000000000a1 -datacenter=flagdc -hcl='datacenter="hcldc"'
agent prec-flag-before-file "$NONE" Datacenter,NodeName,RetryJoinLAN -server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -node-id=00000000-0000-4000-8000-0000000000a1 -datacenter=clidc -node=clinode -retry-join=10.0.0.9 -config-file=/cfg/p1.json
agent prec-hcl-before-flag "$NONE" Datacenter -server -bootstrap -bind=127.0.0.1 -data-dir=/tmp/d -node-id=00000000-0000-4000-8000-0000000000a1 -hcl='datacenter="hcldc"' -config-file=/cfg/p1.json -datacenter=flagdc
agent prec-hcl-file-flag "$NONE" NodeName,NodeMeta,Datacenter $B -config-file=/cfg/p1.json -hcl='node_name="hclnode"' -node=flagnode -node-meta=z:1

# ---- 4. raft_multiplier and raft/serf defaults of a server
for m in 1 2 5 10; do
    agent "mult-$m" "$NONE" ConsulRaftElectionTimeout,ConsulRaftHeartbeatTimeout,ConsulRaftLeaderLeaseTimeout,ConsulServerHealthInterval,ConsulCoordinateUpdatePeriod $B -hcl="performance { raft_multiplier = $m }"
done
agent mult-0 "$NONE" x $B -hcl='performance { raft_multiplier = 0 }'
agent raft-set "$NONE" RaftProtocol,RaftSnapshotThreshold,RaftSnapshotInterval,RaftTrailingLogs,RaftLogStoreConfig $B \
    -hcl='raft_snapshot_threshold = 100 raft_snapshot_interval = "5s" raft_trailing_logs = 50 raft_logstore { backend = "wal" wal { segment_size_mb = 8 } verification { enabled = true interval = "30s" } }'
agent raft-boltdb "$NONE" RaftLogStoreConfig $B -hcl='raft_logstore { backend = "boltdb" boltdb { no_freelist_sync = true } disable_log_cache = true }'
agent raft-protocol-flag "$NONE" RaftProtocol $B -raft-protocol=3
agent raft-protocol-bad "$NONE" x $B -raft-protocol=2

# ---- 5. timers and leave behaviour
agent reconnect-1h "$NONE" ReconnectTimeoutLAN,ReconnectTimeoutWAN $B -hcl='reconnect_timeout = "1h"'
agent reconnect-set "$NONE" ReconnectTimeoutLAN,ReconnectTimeoutWAN $B -hcl='reconnect_timeout = "8h" reconnect_timeout_wan = "9h"'
agent leave-defaults "$NONE" LeaveOnTerm,SkipLeaveOnInt,LeaveDrainTime,SessionTTLMin,ReconnectTimeoutLAN,ServerRejoinAgeMax,RejoinAfterLeave $B
agent client-defaults "$NONE" LeaveOnTerm,SkipLeaveOnInt,ServerMode,SessionTTLMin -bind=127.0.0.1 -data-dir=/tmp/d -node=n1 -node-id=00000000-0000-4000-8000-0000000000a1
agent leave-set "$NONE" LeaveOnTerm,SkipLeaveOnInt,SessionTTLMin $B -hcl='leave_on_terminate = true skip_leave_on_interrupt = false session_ttl_min = "11s"'

# ---- 6. addresses and ports
agent addr-flags "$NONE" BindAddr,AdvertiseAddrLAN,AdvertiseAddrWAN,RPCBindAddr,RPCAdvertiseAddr,SerfBindAddrLAN,SerfBindAddrWAN,SerfAdvertiseAddrLAN,SerfAdvertiseAddrWAN,TaggedAddresses \
    $B -advertise=10.1.1.1 -advertise-wan=10.2.2.2 -serf-lan-bind=127.0.0.2 -serf-wan-bind=127.0.0.3 -server-port=9300 -serf-lan-port=9301 -serf-wan-port=9302
agent addr-default "$NONE" BindAddr,AdvertiseAddrLAN,AdvertiseAddrWAN,RPCBindAddr,RPCAdvertiseAddr,SerfBindAddrLAN,SerfAdvertiseAddrLAN -server -bootstrap -bind=0.0.0.0 -data-dir=/tmp/d -node-id=00000000-0000-4000-8000-0000000000a1
agent ui-flag "$NONE" UIConfig $B -ui

# ---- 7. start-up failures (exit code and the lines that name the cause)
agent fail-no-data-dir "$NONE" x -server -bind=127.0.0.1
agent fail-expect-no-server "$NONE" x -bootstrap-expect=3 -data-dir=/tmp/d -bind=127.0.0.1
agent fail-bootstrap-and-expect "$NONE" x -server -bootstrap -bootstrap-expect=3 -data-dir=/tmp/d -bind=127.0.0.1
agent fail-dev-expect "$NONE" x -dev -bootstrap-expect=3
agent fail-dev-client "$NONE" x -dev -server=false
agent fail-bad-bind "$NONE" x -server -bootstrap -bind=999.1.1.1 -data-dir=/tmp/d
agent fail-bad-encrypt "$NONE" x $B -encrypt=bad
agent fail-short-key "$NONE" x $B -encrypt=dGVzdA==
agent fail-retry-max "$NONE" exit -server -bootstrap-expect=3 -data-dir=/tmp/d -bind=127.0.0.1 -node=n1 -retry-join=10.0.0.1 -retry-max=2 -retry-interval=1s

# ---- 8. gossip key: persisted keyring file (test keys, not secrets)
K1=$(printf 'unsu-test-key-not-a-secret-00001' | base64)
K2=$(printf 'unsu-test-key-not-a-secret-00002' | base64)
D=$TMP/data
mkdir -p "$D"
kr() { # kr LABEL args... : start with the shared data dir, wait for the listener, describe the data dir, stop
    local label=$1
    shift
    podman rm -f -v -t 0 cfgrec >/dev/null 2>&1
    podman run -d --name cfgrec --network none -v "$D:/d:Z" --entrypoint consul "$IMAGE" agent -server -bootstrap -bind=127.0.0.1 -data-dir=/d \
        -node=n1 -node-id=00000000-0000-4000-8000-0000000000a1 "$@" >/dev/null
    for _ in $(seq 1 60); do podman exec cfgrec wget -qO- http://127.0.0.1:8500/v1/agent/self >/dev/null 2>&1 && break; sleep 0.5; done
    {
        echo "## $label: consul agent -server -bootstrap -bind=127.0.0.1 -data-dir=/d $*"
        podman exec cfgrec sh -c 'for f in /d/serf/*; do printf "%s %s " "$(stat -c %a "$f")" "$f"; case $f in *.keyring) cat "$f";; esac; echo; done; stat -c "%a %n" /d/serf'
        podman logs cfgrec 2>&1 | sed -n -E 's/^[0-9T:.Z-]+ (\[WARN\].*keyring.*)$/\1/p; s/^ +(Gossip Encryption: .*)$/\1/p'
        podman exec cfgrec consul keyring -list 2>&1 | sed -n '/^[A-Za-z0-9+\/=]\{20,\}\|^ *[A-Za-z0-9+\/=]\{20,\} /p; /^WAN\|LAN)/p'
    } >>"$OUT/keyring.txt"
    podman rm -f -v -t 0 cfgrec >/dev/null 2>&1
}
: >"$OUT/keyring.txt"
kr "first start with -encrypt K1 (K1=$K1)" "-encrypt=$K1"
kr "restart with -encrypt K2 (K2=$K2)" "-encrypt=$K2"
kr "restart without -encrypt"
mkdir -p "$TMP/data2"
D=$TMP/data2
kr "first start with -encrypt K1 and -disable-keyring-file" "-encrypt=$K1" -disable-keyring-file
