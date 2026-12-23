#!/usr/bin/env bash
# M4d task 1 runs of Consul 2.1.1 servers (docs/protocol/rpc.md 8.7 and 9.19, gossip.md 4, config.md 9.9 and 9.10).
# Black box, as fixtures/wire/rpc-port/consul-2.1.1/rpc-behaviour/m4c-probes.sh: podman `--internal` networks, static
# addresses, joins by address, nothing published, no container on a network with egress.
#   run.sh ITEM RUN     ITEM a | b | c | d | e; RUN a name (1, 2); writes logs/ITEM-RUN.txt beside this file
# Item b needs the mimic binary in $WORK/target/release/m4d-mimic (built by `run.sh build`, see PROVENANCE).
# Every container is named m4d1-*; the networks are unsu_m4d1, unsu_m4d1b and unsu_m4d1c (teardown.sh).
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
RB=$ROOT/fixtures/wire/rpc-port/consul-2.1.1/rpc-behaviour
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
PROBE_IMAGE=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d # 3.15-slim
DEV_IMAGE=$(sed -n 's/^image = "\(.*\)"/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"/\1/p' "$ROOT/devenv/image.lock")
NET=unsu_m4d1 P=10.89.250
NETB=unsu_m4d1b PB=10.89.251
NETC=unsu_m4d1c PC=10.89.252
DC=unsu-ref
ITEM=$1
RUN=${2:-1}
# WORK keeps the mimic build between `run.sh build` and item b: a per-user directory, never a shared /tmp path.
# A WORK given by the caller must be a real directory (not a symlink) owned by the user and not group- or world-writable.
WORK=${WORK:-${XDG_CACHE_HOME:-$HOME/.cache}/unsu-m4d1}
if [ ! -e "$WORK" ] && [ ! -L "$WORK" ]; then mkdir -p "$(dirname "$WORK")" && mkdir -m 700 "$WORK"; fi
if [ -L "$WORK" ] || [ ! -d "$WORK" ] || [ ! -O "$WORK" ] || [ $((8#$(stat -c %a "$WORK") & 8#022)) -ne 0 ]; then
    echo "run.sh: WORK=$WORK must be a directory owned by you, not a symlink, not group- or world-writable" >&2
    exit 2
fi

if [ "$ITEM" = build ]; then # the mimic, in the dev image
    rm -rf "$WORK/mimic" && cp -r "$HERE/mimic" "$WORK/mimic"
    # no network: the crates come from the shared cache, mounted read-only; --locked keeps mimic/Cargo.lock
    podman run --rm --init --network none --userns=keep-id -v "$WORK:/w:Z" -w /w/mimic \
        -v kiyome-cargo-registry:/opt/cargo/registry:ro -v kiyome-cargo-git:/opt/cargo/git:ro \
        -e CARGO_TARGET_DIR=/w/target "$DEV_IMAGE" cargo build --release --offline --locked
    exit 0
fi

cleanup() { sh "$HERE/teardown.sh" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null

note() { echo "# $(date -u +%T.%3N) $*"; }
server() { # NAME LASTOCTET AGENT-ARGS...  (created and started on $NET)
    local n=$1 o=$2
    shift 2
    podman run -d --name "m4d1-$n" --network "$NET" --ip "$P.$o" "$CONSUL_IMAGE" agent -datacenter=$DC \
        -bind="$P.$o" -client=0.0.0.0 -log-level=debug -node="$n" -node-id="00000000-0000-4000-8000-0000000000$o" \
        "$@" >/dev/null
}
servers3() { # [EXPECT]
    local i
    for i in 1 2 3; do
        server "s$i" "1$i" -server -bootstrap-expect="${1:-3}" -retry-join="$P.11" -retry-join="$P.12" -retry-join="$P.13"
    done
}
leader_wait() { # NAME
    local _
    for _ in $(seq 1 90); do
        podman exec "m4d1-$1" consul operator raft list-peers 2>/dev/null | grep -q leader && break
        sleep 1
    done
    sleep 3
}
peers() { podman exec "m4d1-$1" consul operator raft list-peers; }
leader_ip() { peers "$1" | awk '$4=="leader"{split($3,a,":"); print a[1]}'; }
follower_ip() { peers "$1" | awk '$4=="follower"{split($3,a,":"); print a[1]; exit}'; }
name_of() { echo "s${1##*.1}"; } # 10.89.250.12 -> s2
members() { # NAME: name, address, Serf status and tags of each LAN member
    podman exec "m4d1-$1" sh -c 'curl -s http://127.0.0.1:8500/v1/agent/members |
        jq -c ".[] | {Name, Addr, Status, Tags}"'
}
probe() { # IP SCENARIO ARGS...
    podman run --rm --network "$NET" --ip "$P.50" -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
        -v "$RB/m4c_probe.py:/probe/m4c_probe.py:ro,z" -v "$HERE/m4d_probe.py:/probe/m4d_probe.py:ro,z" \
        --entrypoint python3 "$PROBE_IMAGE" -I /probe/m4d_probe.py "$@" || echo "(probe exit $?)"
}

item_a() {
    servers3
    leader_wait s1
    peers s1
    local L F other=81aa4461746163656e746572a56f74686572 # {"Datacenter": "other"}
    local own=81aa4461746163656e746572a8756e73752d726566 # {"Datacenter": "unsu-ref"}
    L=$(leader_ip s1)
    F=$(follower_ip s1)
    note "leader $L, follower $F"
    note "a1. Status.RaftStats on the leader: nil body, {}, Datacenter other, Datacenter unsu-ref"
    probe "$L" raw Status.RaftStats=c0 Status.RaftStats=80 "Status.RaftStats=$other" "Status.RaftStats=$own"
    note "a2. the same on a follower"
    probe "$F" raw Status.RaftStats=c0 Status.RaftStats=80 "Status.RaftStats=$other" "Status.RaftStats=$own"
    note "a3. 5 s later, nil body on the leader and the follower again"
    sleep 5
    probe "$L" raw Status.RaftStats=c0
    probe "$F" raw Status.RaftStats=c0
    note "a4. the follower's view in consul info (raft section)"
    podman exec "m4d1-$(name_of "$F")" consul info | sed -n '/^raft:/,/^[a-z]/p'
}

snapshot_b() { # LEADER-NAME MIMIC-NAME
    note "members (s1)"
    members s1
    note "raft configuration (leader)"
    podman exec "m4d1-$1" curl -s http://127.0.0.1:8500/v1/operator/raft/configuration | jq -c '.Servers[]'
    note "autopilot health (leader)"
    podman exec "m4d1-$1" curl -s -w '\n[HTTP %{http_code}]\n' http://127.0.0.1:8500/v1/operator/autopilot/health |
        { read -r body; read -r code; echo "$code"; echo "$body" | jq -c .; }
}

mimic() { # NAME LASTOCTET LIVE TAGS-FIXTURE EXTRA-TAGS...: one container (the pinned Python image) holding the
    # port-8300 listener (m4d_probe.py listen) and the mimic member (m4d-mimic); both write to its log
    local n=$1 o=$2 live=$3 tags=$4
    shift 4
    podman run -d --name "m4d1-$n" --network "$NET" --ip "$P.$o" -v "$WORK/target/release/m4d-mimic:/mimic:ro,z" \
        -v "$ROOT/fixtures/wire/gossip/$tags:/tags.json:ro,z" -v "$HERE/m4d_probe.py:/probe/m4d_probe.py:ro,z" \
        -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe/rpc_probe.py:ro,z" -v "$RB/m4c_probe.py:/probe/m4c_probe.py:ro,z" \
        --entrypoint sh "$PROBE_IMAGE" -c 'python3 -I /probe/m4d_probe.py "$2" listen 8300 & sleep 1; exec /mimic "$@"' \
        sh "$n" "$P.$o" "$P.11" /tags.json "$live" "$@" >/dev/null
}
conn_summary() { # the listener's connections in a mimic's log: count per peer and first byte
    podman logs "m4d1-$1" 2>&1 | awk '$2=="conn"{split($5,a,":"); c[a[1] " first byte " substr($8,1,2)]++; n++}
        END{for(k in c) print c[k], "connections from", k; print n+0, "connections in all"}' | sort -k4
}

item_b() {
    servers3
    leader_wait s1
    peers s1
    local L LN
    L=$(leader_ip s1)
    LN=$(name_of "$L")
    note "leader $L ($LN)"
    note "b1. mimic server m4d-mimic at $P.40: LAN server tags without bootstrap, own id, dc $DC, unsu 0.0.0"
    mimic m4d-mimic 40 240 consul-2.1.1-lan-server-tags.json dc=$DC id=00000000-0000-4000-8000-000000000040 unsu=0.0.0
    local t start left
    start=$(date +%s)
    note "mimic started"
    for t in 10 30 60 120 180; do # seconds after the start, whatever the snapshots before took
        left=$((start + t - $(date +%s))); [ "$left" -le 0 ] || sleep "$left"
        note "b1 at $t s"
        snapshot_b "$LN"
    done
    note "b2. waiting for the mimic's graceful leave (at 240 s) and 30 s more"
    left=$((start + 270 - $(date +%s))); [ "$left" -le 0 ] || sleep "$left"
    snapshot_b "$LN"
    note "mimic and listener output: logs/b-$RUN-mimic.txt; connections the listener received:"
    podman logs m4d1-m4d-mimic >"$HERE/logs/b-$RUN-mimic.txt" 2>&1
    conn_summary m4d-mimic
    note "b3. client mimic m4d-mimic-c at $P.41: LAN client tags, own id, dc $DC, unsu 0.0.0"
    mimic m4d-mimic-c 41 60 consul-2.1.1-lan-client-tags.json dc=$DC id=00000000-0000-4000-8000-000000000041 unsu=0.0.0
    sleep 20
    note "members (s1), 20 s after the client mimic started"
    members s1
    note "raft configuration (leader)"
    podman exec "m4d1-$LN" curl -s http://127.0.0.1:8500/v1/operator/raft/configuration | jq -c '.Servers[]'
    note "client mimic output (and its listener's connections)"
    podman logs m4d1-m4d-mimic-c 2>&1 | grep -v ' conn '
    conn_summary m4d-mimic-c
    local s
    for s in s1 s2 s3; do
        note "log lines of $s naming m4d-mimic or $P.40/.41 ($LN is the leader)"
        podman logs "m4d1-$s" 2>&1 | grep -E "m4d-mimic|$P\.4[01]|0000000000(40|41)" || true
    done
}

item_c_one() { # SIGNAL LEAVE-FLAGS (0 defaults, 1 leave_on_terminate true and skip_leave_on_interrupt false)
    local sig=$1 flags=() t0 t1 i code ts0
    [ "$2" = 1 ] && flags=(-hcl 'leave_on_terminate = true' -hcl 'skip_leave_on_interrupt = false')
    cleanup
    podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null
    servers3
    server s4 14 -server -bootstrap-expect=3 -retry-join="$P.11" "${flags[@]}"
    leader_wait s1
    sleep 10
    peers s1
    podman exec m4d1-s4 curl -s http://127.0.0.1:8500/v1/agent/self | jq -c '.DebugConfig | {LeaveOnTerm, SkipLeaveOnInt}'
    note "c. signal $sig to s4 (leave flags $2)"
    t0=$(date +%s.%N)
    ts0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    podman kill --signal "$sig" m4d1-s4 >/dev/null
    timeout 120 podman wait m4d1-s4 >/dev/null || note "s4 still running after 120 s"
    t1=$(date +%s.%N)
    code=$(podman inspect m4d1-s4 --format '{{.State.ExitCode}}')
    note "s4 exited with code $code, $(echo "$t1 - $t0" | bc) s after the signal"
    note "s4's log lines from the signal on (no DEBUG)"
    podman logs --since "$ts0" m4d1-s4 2>&1 | grep -v '\[DEBUG\]' || true
    note "s4's Serf status at s1, polled every 0.25 s for 40 s from the exit (printed when it changes)"
    local last="" now
    for i in $(seq 1 160); do
        now=$(members s1 | jq -c 'select(.Name == "s4") | .Status')
        [ "$now" = "$last" ] || echo "$(date -u +%T.%3N) s4 Serf status at s1: $now"
        last=$now
        sleep 0.25
    done
    local LN
    LN=$(name_of "$(leader_ip s1)")
    note "lines of the leader ($LN) naming s4 since the signal (no DEBUG)"
    podman logs --since "$ts0" "m4d1-$LN" 2>&1 | grep -E "s4|$P\.14|0000000000014" | grep -v '\[DEBUG\]' || true
    note "raft peers after the poll"
    peers s1
}

item_c() {
    item_c_one TERM 0
    item_c_one INT 0
    item_c_one TERM 1
    item_c_one INT 1
}

item_d_one() { # LABEL NETWORK...: one server with bind_addr 0.0.0.0, the networks in the order given
    local label=$1 first=$2 n
    shift 2
    podman rm -f -v -t 0 m4d1-d >/dev/null 2>&1 || true
    # the entrypoint prints the interfaces and routes before the agent starts, so they are seen even if it exits
    podman create --name m4d1-d --network "$first:ip=$(net_ip "$first")" --entrypoint sh "$CONSUL_IMAGE" \
        -c 'echo "-- ip -o addr"; ip -o addr; echo "-- ip route"; ip route; exec docker-entrypoint.sh "$@"' sh \
        agent -datacenter=$DC -server -bootstrap-expect=1 -node=d -node-id=00000000-0000-4000-8000-000000000060 \
        -client=0.0.0.0 -log-level=debug -hcl 'bind_addr = "0.0.0.0"' >/dev/null
    for n in "$@"; do podman network connect --ip "$(net_ip "$n")" "$n" m4d1-d; done
    podman start m4d1-d >/dev/null
    sleep 8
    note "d ($label): networks attached in the order $first $*"
    note "state $(podman inspect m4d1-d --format '{{.State.Status}} exit {{.State.ExitCode}}')"
    if [ "$(podman inspect m4d1-d --format '{{.State.Running}}')" = true ]; then
        podman exec m4d1-d curl -s http://127.0.0.1:8500/v1/agent/self |
            jq -c '{AdvertiseAddrLAN: .DebugConfig.AdvertiseAddrLAN, AdvertiseAddrWAN: .DebugConfig.AdvertiseAddrWAN,
                    BindAddr: .DebugConfig.BindAddr, SerfAdvertiseAddrLAN: .DebugConfig.SerfAdvertiseAddrLAN,
                    RPCAdvertiseAddr: .DebugConfig.RPCAdvertiseAddr, MemberAddr: .Member.Addr}'
        podman logs m4d1-d 2>&1 | grep -vE '^\S+ \[(DEBUG|TRACE)\]' | head -n 40 || true
    else
        podman logs m4d1-d 2>&1
    fi
}
net_ip() { case $1 in "$NET") echo "$P.60" ;; "$NETB") echo "$PB.60" ;; "$NETC") echo "$PC.60" ;; esac; }

item_d() {
    podman network create --internal --subnet "$PB.0/24" "$NETB" >/dev/null
    podman network create --internal --subnet "$PC.0/24" "$NETC" >/dev/null
    item_d_one d1 "$NET" "$NETB"
    item_d_one d2 "$NETB" "$NET"
    item_d_one d3 "$NETC" "$NET" "$NETB"
    note "d4 (control): only unsu_m4d1"
    item_d_one d4 "$NET"
}

# ---- item e (Task 25 item 7): which address a server with an unspecified bind advertises, one address kind per network
ENETS="cg:100.64.7 cg2:100.64.8 pub:203.0.113 pub2:198.51.100 u6:fd5c:1b1e:7: u6b:fd5c:1b1e:8: doc6:2001:db8:7: g6:2a10:1234:7: g6b:2a10:1234:8:"
e_net() { [ "$1" = priv ] && echo "$NET" || echo "unsu_m4d1e-$1"; }
e_addr() { # NET-KEY: the server's address there
    local kv
    [ "$1" = priv ] && { echo "ip=$P.60"; return; }
    for kv in $ENETS; do
        [ "${kv%%:*}" = "$1" ] || continue
        case $1 in *6*) echo "ip6=${kv#*:}:60" ;; *) echo "ip=${kv#*:}.60" ;; esac
    done
}
e_one() { # LABEL BIND NET-KEY...
    local label=$1 bind=$2 first=$3 k a
    shift 3
    podman rm -f -v -t 0 m4d1-e >/dev/null 2>&1 || true
    podman create --name m4d1-e --network "$(e_net "$first"):$(e_addr "$first")" --entrypoint sh "$CONSUL_IMAGE" \
        -c 'echo "-- ip -o addr"; ip -o addr; echo "-- ip route"; ip route; ip -6 route; exec docker-entrypoint.sh "$@"' sh \
        agent -datacenter=$DC -server -bootstrap-expect=1 -node=e -node-id=00000000-0000-4000-8000-000000000060 \
        -log-level=info -hcl "bind_addr = \"$bind\"" >/dev/null
    for k in "$@"; do a=$(e_addr "$k"); podman network connect "--${a%%=*}" "${a#*=}" "$(e_net "$k")" m4d1-e; done
    podman start m4d1-e >/dev/null
    sleep 10
    note "e ($label): bind_addr $bind, networks $first $*"
    note "state $(podman inspect m4d1-e --format '{{.State.Status}} exit {{.State.ExitCode}}')"
    if [ "$(podman inspect m4d1-e --format '{{.State.Running}}')" = true ]; then
        podman exec m4d1-e curl -s http://127.0.0.1:8500/v1/agent/self |
            jq -c '{AdvertiseAddrLAN: .DebugConfig.AdvertiseAddrLAN, AdvertiseAddrWAN: .DebugConfig.AdvertiseAddrWAN,
                    BindAddr: .DebugConfig.BindAddr, RPCAdvertiseAddr: .DebugConfig.RPCAdvertiseAddr, MemberAddr: .Member.Addr,
                    TaggedAddresses: .DebugConfig.TaggedAddresses}'
        podman exec m4d1-e consul operator raft list-peers || true
        podman logs m4d1-e 2>&1 | grep -E 'ip -o|^[0-9]+:|scope|Cluster Addr|==>|\[(WARN|ERROR)\]' | grep -vE 'BootstrapExpect|bootstrap = true' | head -n 30 || true
    else
        podman logs m4d1-e 2>&1 | head -n 30
    fi
}
item_e() {
    local kv k sub
    for kv in $ENETS; do
        k=${kv%%:*}
        case $k in *6*) sub="${kv#*:}:/64" ;; *) sub="${kv#*:}.0/24" ;; esac
        podman network create --internal --subnet "$sub" "unsu_m4d1e-$k" >/dev/null
        note "network unsu_m4d1e-$k $sub internal=$(podman network inspect "unsu_m4d1e-$k" --format '{{.Internal}} ipv6={{.IPv6Enabled}} {{range .Subnets}}{{.Subnet}} {{end}}')"
    done
    e_one "e1 one 100.64/10" 0.0.0.0 cg
    e_one "e2 100.64/10 and RFC 1918" 0.0.0.0 cg priv
    e_one "e3 two 100.64/10" 0.0.0.0 cg cg2
    e_one "e4 RFC 1918 and public" 0.0.0.0 priv pub
    e_one "e5 public and RFC 1918, the other order" 0.0.0.0 pub priv
    e_one "e6 public only" 0.0.0.0 pub
    e_one "e7 two public" 0.0.0.0 pub pub2
    e_one "e8 100.64/10 and public" 0.0.0.0 cg pub
    e_one "e9 IPv6 ULA only, IPv4 wildcard" 0.0.0.0 u6
    e_one "e10 IPv6 ULA only" :: u6
    e_one "e11 IPv6 documentation range only" :: doc6
    e_one "e12 two IPv6 ULA" :: u6 u6b
    e_one "e13 IPv6 ULA and documentation range" :: u6 doc6
    e_one "e14 RFC 1918 and IPv6 ULA, IPv4 wildcard" 0.0.0.0 priv u6
    e_one "e15 RFC 1918 and IPv6 ULA, IPv6 wildcard" :: priv u6
    # a global unicast range outside the documentation ones; the network is --internal, so nothing leaves it
    e_one "e16 one global IPv6" :: g6
    e_one "e17 global IPv6 and ULA" :: u6 g6
    e_one "e18 two global IPv6" :: g6 g6b
}

"item_$ITEM" 2>&1 | tee "$HERE/logs/$ITEM-$RUN.txt"
