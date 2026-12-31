#!/usr/bin/env bash
# Records the commands that operate an agent, and events, watches and exec (docs/protocol/agent-operations.md):
#   fixtures/cli/record-agent.sh OUTDIR [THIRD]
# The form of the files is that of record.sh; the cases are not in golden/, as `unsu` does not know these commands yet and compat.sh
# counts all of golden/. Two clusters of its own on the internal network 10.92.THIRD.0/24 (default 208): one like the profile
# `reference` with one client more, and one with gossip encryption and remote exec. The CLI runs in the container of server-1 and asks
# client-1 (ADDR), so it goes on when client-1 leaves. Addresses are written as <net>.N. Record twice and `diff -r`.
# With other agents (the variables are those of record.sh; NETWORK is the first three numbers of the addresses):
#   CLUSTER=running CONTAINER=... PROGRAM=... ADDR=... NETWORK=10.89.240 ONLY=...   then only the cases without agents of their own run.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE=$ROOT/fixtures/cli
OUT=${1:?usage: record-agent.sh OUTDIR [THIRD]}
THIRD=${2:-208}
NET=${NETWORK:-10.92.$THIRD}
PRE=unsu_cli_agent_$THIRD
CONTAINER=${CONTAINER:-$PRE-server-1}
PROGRAM=${PROGRAM:-consul}
ADDR=${ADDR:-http://$NET.31:8500}
CLUSTER=${CLUSTER:-}
ONLY=${ONLY:-.}
IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
KEY1=$(printf 'unsu-test-key-not-a-secret-00001' | base64)
KEY2=$(printf 'unsu-test-key-not-a-secret-00002' | base64)
TMP=$(mktemp -d)
agents=()
down() {
    [ ${#agents[@]} = 0 ] || podman rm -f -v -t 0 "${agents[@]}" >/dev/null 2>&1
    agents=()
}
cleanup() {
    down
    [ "$CLUSTER" = running ] || podman network rm "$PRE" >/dev/null 2>&1
    rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
mkdir -p "$OUT"
find "$OUT" -maxdepth 1 -type f -delete

agent() { # NAME IP FILE args...
    local name=$1 ip=$2 file=$3
    shift 3
    agents+=("$PRE-$name")
    podman create --name "$PRE-$name" --hostname "$name" --network "$PRE" --ip "$NET.$ip" --memory 1g "$IMAGE" \
        agent "-node=$name" "-node-id=00000000-0000-4000-8000-0000000000$ip" -config-file=/consul/config/agent.hcl "$@" >/dev/null
    sed "s/10\.89\.240\.31/$NET.$ip/; s/10\.89\.240\./$NET./g" "$ROOT/devenv/reference/$file.hcl" >"$TMP/agent.hcl"
    podman cp "$TMP/agent.hcl" "$PRE-$name:/consul/config/agent.hcl"
    podman start "$PRE-$name" >/dev/null
}
asks() { podman exec -i -e "CONSUL_HTTP_ADDR=$ADDR" "$CONTAINER" "$PROGRAM" "$@"; }
# until COUNT nodes are in the catalog with a coordinate and all WAN members are known
ready() {
    for _ in $(seq 90); do
        [ "$(podman exec "$CONTAINER" wget -qO- http://127.0.0.1:8500/v1/coordinate/nodes 2>/dev/null | grep -o '"Node"' | wc -l)" = "$1" ] &&
            [ "$(podman exec "$CONTAINER" consul members -wan 2>/dev/null | grep -c alive)" = 3 ] && return
        sleep 1
    done
    echo "cluster not ready" >&2
    exit 1
}
# rec NAME KIND args...   as in record.sh; TIMEOUT: SIGINT after so many seconds
rec() {
    local name=$1 kind=$2
    shift 2
    [[ $name =~ $ONLY ]] || return 0
    { printf 'consul'; printf ' %q' "$@"; echo; } | sed "s/${NET//./\\.}\./<net>./g" >"$OUT/$name.cmd"
    podman exec -i -w "${DIR:-/tmp}" -e "CONSUL_HTTP_ADDR=${AT:-$ADDR}" "$CONTAINER" ${TIMEOUT:+timeout -s INT "$TIMEOUT"} "$PROGRAM" "$@" \
        < <(printf '%s' "${STDIN:-}") >"$TMP/o" 2>"$TMP/e"
    echo $? >"$OUT/$name.code"
    for f in o:stdout e:stderr; do
        python3 -I -B "$HERE/normalise.py" "$kind" <"$TMP/${f%:*}" | sed "s/${NET//./\\.}\./<net>./g" >"$OUT/$name.${f#*:}"
    done
}

[ "$CLUSTER" = running ] || {
    podman network create --internal --subnet "$NET.0/24" "$PRE" >/dev/null || exit 1
    for i in 1 2 3; do agent server-$i 1$i server; done
    agent client-1 31 client
    agent client-2 32 client
    ready 5
}

# ---- 1. help that record.sh has not
for sub in "operator usage" "operator usage instances" "operator feature" "operator feature list" "operator feature get" "operator feature set" \
    "operator utilization" "snapshot decode"; do
    # shellcheck disable=SC2086 # word splitting intended
    rec "help-${sub// /-}" text $sub -h
done

# ---- 2. join, force-leave, reload, leave (the last case of the cluster)
rec join-none text join
rec join-one text join "$NET.11"
rec join-two text join "$NET.11" "$NET.12"
rec join-self text join "$NET.31"
rec join-refused text join "$NET.11:1"
rec join-refused-one-of-two text join "$NET.11:1" "$NET.12"
rec join-wan-client text join -wan "$NET.11"
rec join-partition text join -partition=default "$NET.11"
rec force-leave-none text force-leave
rec force-leave-two text force-leave a b
rec force-leave-unknown text force-leave nope
rec force-leave-unknown-prune text force-leave -prune nope
rec force-leave-wan-client text force-leave -wan nope
rec force-leave-partition text force-leave -partition=default nope
rec reload text reload
rec reload-argument text reload x
rec leave-argument text leave x

# ---- 3. maint
rec maint-status-none text maint
rec maint-enable text maint -enable
rec maint-status text maint
rec maint-enable-again-reason text maint -enable -reason=second
rec maint-status-again text maint
rec maint-disable text maint -disable
rec maint-disable-again text maint -disable
rec maint-enable-reason text maint -enable '-reason=two words'
rec maint-status-reason text maint
asks services register -name=web -id=web-1 -port=80 >/dev/null
rec maint-service-enable text maint -enable -service=web-1 -reason=upgrade
rec maint-status-both maint maint
rec maint-service-disable text maint -disable -service=web-1
asks maint -disable >/dev/null
rec maint-service-unknown text maint -enable -service=web
rec maint-service-unknown-disable text maint -disable -service=web
rec maint-service-alone text maint -service=web-1
rec maint-both text maint -enable -disable
rec maint-reason-alone text maint -reason=x
rec maint-argument text maint x

# ---- 4. monitor, debug: what does not change from run to run
TIMEOUT=2 rec monitor-interrupt text monitor -log-level=err
rec monitor-bad-level text monitor -log-level=bogus
rec debug-argument text debug x
rec debug-short-duration text debug -duration=9s -interval=5s
rec debug-short-interval text debug -duration=10s -interval=4s
rec debug-interval-above-duration text debug -duration=10s -interval=20s
rec debug-bad-capture text debug -duration=10s -interval=5s -capture=bogus
rec debug-archive agent debug -duration=10s -interval=5s -output=/tmp/dbg
rec debug-static agent debug -duration=10s -interval=5s -output=/tmp/static -archive=false -capture=agent -capture=members
rec debug-existing agent debug -duration=10s -interval=5s -output=/tmp/static -archive=false -capture=members

# ---- 5. keygen, keyring without encryption, rtt
rec keygen agent keygen
rec keygen-argument agent keygen x
[ "$CLUSTER" = running ] || {
    rec keyring-off-list keys keyring -list
    rec keyring-off-list-primary keys keyring -list-primary
    rec keyring-off-local-only keys keyring -list -local-only
}
rec keyring-none text keyring
rec keyring-argument text keyring x
rec keyring-two-actions text keyring -list "-use=$KEY1"
rec keyring-relay-factor text keyring -list -relay-factor=6
rec keyring-relay-factor-negative text keyring -list -relay-factor=-1
rec keyring-local-only-install text keyring -local-only "-install=$KEY1"
rec rtt-none text rtt
rec rtt-three text rtt a b c
rec rtt-one agent rtt server-1
rec rtt-two agent rtt server-1 server-2
rec rtt-same agent rtt server-1 server-1
rec rtt-unknown text rtt nope
rec rtt-unknown-second text rtt server-1 nope
rec rtt-wan agent rtt -wan server-1.unsu-ref server-2.unsu-ref
rec rtt-wan-no-datacenter text rtt -wan server-1 server-2
rec rtt-wan-one-client text rtt -wan server-1.unsu-ref
rec rtt-wan-unknown text rtt -wan server-1.x server-2.x

# ---- 6. event, watch
rec event-none text event
rec watch-event-none watch watch -type=event
rec event agent event -name=deploy
rec event-payload agent event -name=deploy payload
rec event-filters agent event -name=deploy -node=client -service=web -tag=x
rec event-two-payloads text event -name=deploy a b
rec event-tag-alone text event -name=deploy -tag=x
rec event-bad-node text event -name=deploy '-node=['
rec event-bad-service text event -name=deploy '-service=['
rec event-bad-tag text event -name=deploy -service=x '-tag=['
asks kv put w/a 1 >/dev/null
rec watch-none text watch
rec watch-bad-type text watch -type=bogus
rec watch-not-in-cli text watch -type=connect_leaf
rec watch-key-none text watch -type=key
rec watch-key watch watch -type=key -key=w/a
rec watch-key-missing watch watch -type=key -key=nokey
rec watch-keyprefix-none text watch -type=keyprefix
rec watch-keyprefix watch watch -type=keyprefix -prefix=w/
rec watch-keyprefix-missing watch watch -type=keyprefix -prefix=nokey
rec watch-services watch watch -type=services
rec watch-services-filter watch watch -type=services '-filter=ServiceName == web'
rec watch-nodes watch watch -type=nodes
rec watch-service-none text watch -type=service
rec watch-service watch watch -type=service -service=web
rec watch-service-passing watch watch -type=service -service=web -passingonly=true
rec watch-service-passing-bad text watch -type=service -service=web -passingonly=maybe
rec watch-service-tag watch watch -type=service -service=web -tag=no
rec watch-service-missing watch watch -type=service -service=nosvc
rec watch-checks watch watch -type=checks
rec watch-checks-service watch watch -type=checks -service=web
rec watch-checks-state watch watch -type=checks -state=critical
rec watch-checks-both text watch -type=checks -state=critical -service=web
rec watch-event watch watch -type=event -name=deploy
rec watch-event-unknown watch watch -type=event -name=nope
rec watch-parameter-of-another text watch -type=nodes -key=x
TIMEOUT=3 rec watch-bad-filter agent watch -type=nodes '-filter=bogus =='
TIMEOUT=3 rec watch-child watch watch -type=key -key=w/a cat
TIMEOUT=3 rec watch-child-fails watch watch -type=key -key=w/a exit 3
TIMEOUT=3 rec watch-child-no-shell watch watch -shell=false -type=key -key=w/a nosuchprogram
TIMEOUT=3 rec watch-child-index agent watch -type=services 'env | grep ^CONSUL_INDEX | sed "s/[0-9][0-9]*/N/"'

# ---- 7. exec where agents do not take part (the default)
rec exec-none text exec
rec exec-off agent exec -wait=1s uptime
rec exec-off-verbose agent exec -verbose -wait=1s uptime
rec exec-tag-alone text exec -tag=x uptime
rec exec-bad-node text exec '-node=[' uptime
rec exec-bad-service text exec '-service=[' uptime
rec exec-bad-tag text exec -service=x '-tag=[' uptime
rec exec-bad-wait text exec -wait=1x uptime

# ---- 8. operator usage, feature, utilization
rec usage-none text operator usage
rec usage-instances text operator usage instances
rec usage-instances-billable text operator usage instances -billable
rec usage-instances-connect text operator usage instances -connect
rec usage-instances-both text operator usage instances -billable -connect
rec usage-instances-all text operator usage instances -all-datacenters
rec usage-instances-argument text operator usage instances x
rec usage-instances-other-datacenter text operator usage instances -datacenter=nope
rec feature-none text operator feature
rec feature-list agent operator feature list
rec feature-list-json agent operator feature list -format=json
rec feature-list-bad-format text operator feature list -format=x
rec feature-list-argument agent operator feature list x
rec feature-list-other-datacenter text operator feature list -datacenter=nope
rec feature-get-none text operator feature get
rec feature-get agent operator feature get localized-dns
rec feature-get-json agent operator feature get localized-dns -format=json
rec feature-get-json-before agent operator feature get -format=json localized-dns
rec feature-get-unknown text operator feature get nope
rec feature-set-none text operator feature set
rec feature-set-no-value text operator feature set localized-dns
rec feature-set-bad-value text operator feature set localized-dns maybe
rec feature-set-unknown text operator feature set nope enabled
rec feature-set-cas-stale agent operator feature set localized-dns enabled -cas=1
rec feature-set agent operator feature set localized-dns enabled
rec feature-get-after agent operator feature get localized-dns
rec feature-set-same agent operator feature set localized-dns enabled
rec feature-set-true-json agent operator feature set -format=json localized-dns true
rec feature-set-false agent operator feature set localized-dns false
rec feature-list-after agent operator feature list
rec utilization text operator utilization
rec utilization-today text operator utilization -today-only -output=/tmp/u.json
rec utilization-argument text operator utilization x

# ---- 9. snapshot decode
podman cp "$ROOT/fixtures/snapshot/consul-2.1.1/snapshot.snap" "$CONTAINER:/tmp/reference.snap"
echo not-a-snapshot | podman exec -i "$CONTAINER" sh -c 'cat >/tmp/junk.snap'
rec decode text snapshot decode /tmp/reference.snap
rec decode-none text snapshot decode
rec decode-two text snapshot decode a b
rec decode-missing text snapshot decode /tmp/nonexist.snap
rec decode-junk text snapshot decode /tmp/junk.snap

# ---- 10. no agent
for c in "join 1.2.3.4" "leave" "force-leave x" "reload" "maint" "maint -enable" "maint -disable" "maint -enable -service=x" "monitor" "keyring -list" "keyring -list-primary" \
    "keyring -install=$KEY1" "keyring -use=$KEY1" "keyring -remove=$KEY1" "rtt x" "rtt x y" "rtt -wan x.a y.b" "debug" "event -name=x" "exec uptime" "watch -type=nodes" \
    "operator usage instances" "operator feature list" "operator feature get x" "operator feature set x enabled"; do
    n=${c%%=*}; n=${n// -/-}; n=${n// /-}
    # shellcheck disable=SC2086 # word splitting intended
    AT=http://127.0.0.1:1 TIMEOUT=3 rec "gone-${n%-}" agent $c
done
[ "$CLUSTER" = running ] && exit

# ---- 11. members that go
podman kill "$PRE-client-2" >/dev/null
for _ in $(seq 60); do asks members | grep -q 'client-2 .*failed' && break; sleep 1; done
rec force-leave-failed text force-leave client-2
sleep 1
rec members-after-force-leave table members
rec force-leave-left text force-leave client-2
rec force-leave-prune text force-leave -prune client-2
sleep 1
rec members-after-prune table members
rec leave text leave
down

# ---- 12. with encryption, and with remote exec
for i in 1 2 3; do agent server-$i 1$i server "-encrypt=$KEY1" '-hcl=disable_remote_exec=false' "-hcl=node_meta { nr = \"$i\" }"; done
agent client-1 31 client "-encrypt=$KEY1"
ready 4
rec keyring-list keys keyring -list
rec keyring-list-primary keys keyring -list-primary
rec keyring-list-local-only keys keyring -list -local-only
rec keyring-list-relay keys keyring -list -relay-factor=2
rec keyring-install text keyring "-install=$KEY2"
rec keyring-install-again text keyring "-install=$KEY2"
rec keyring-list-two keys keyring -list
rec keyring-install-short keys keyring -install=c2hvcnQ=
rec keyring-install-no-base64 keys keyring -install=x
rec keyring-remove-primary keys keyring "-remove=$KEY1"
rec keyring-use text keyring "-use=$KEY2"
rec keyring-list-primary-after keys keyring -list-primary
rec keyring-remove text keyring "-remove=$KEY1"
rec keyring-remove-again keys keyring "-remove=$KEY1"
rec keyring-use-unknown keys keyring "-use=$KEY1"
rec keyring-list-after keys keyring -list
rec exec agent exec -node=server-1 -wait=2s echo hello
rec exec-verbose agent exec -verbose -node=server-1 -wait=2s echo hello
rec exec-fails agent exec -node=server-1 -wait=2s 'echo out; echo err >&2; exit 3'
rec exec-no-shell agent exec -node=server-1 -wait=2s -shell=false echo 'a  b'
STDIN='echo from a script' rec exec-stdin agent exec -node=server-1 -wait=2s -
echo "recorded $(find "$OUT" -name '*.cmd' | wc -l) cases into $OUT" >&2
