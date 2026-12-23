#!/usr/bin/env bash
# Records what Consul 2.1.1 agents send on the server RPC port (TCP 8300) besides the client
# agent's msgpack-RPC of capture.sh: internal gRPC (0x08), server-to-server connections and the
# TLS-wrapped forms (black box, CR-2). Runs on the host because it starts containers:
#   fixtures/wire/capture-rpc-port.sh [probe55]
# Output: fixtures/wire/rpc-port/consul-2.1.1/ (layout in fixtures/README.md, "RPC port capture")
# With `probe55`: no capture; three single servers (no TLS, TLS with verify_incoming, TLS without it)
# are probed with the first byte 0x55 (wire/probe-0x55.py) and the results go to
# fixtures/wire/rpc-port/consul-2.1.1/probe-0x55.log.
#
# Recorded on the accepting side: in each server's network namespace an nft rule redirects
# TCP 8300 from one source address to a local port where a recording proxy (`xtask wire-capture`,
# sharing that namespace) listens and forwards to 127.0.0.1:8300. Rules and proxies are in place
# before the agent starts. (capture.sh's rule in the dialling client's namespace misses the
# client's 0x08 connection, fixtures/README.md, "RPC port capture".)
# Two clusters on one private podman network, one after the other; nothing is published:
#   plain  servers .11 (bootstrap, leader) .12 .13, client .31; links client->server-N and
#          server-1<->server-2
#   tls    server .41 (bootstrap), client .43, link client->server; TLS material is generated
#          into a temp dir at run time with `consul tls` and deleted on exit (never committed)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT="$ROOT/fixtures/wire/rpc-port/consul-2.1.1"
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
DEV_IMAGE="$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")"
NET=unsu-rpcport
P=10.89.232
DC=unsu-ref
TMP=
TLS=
# shellcheck disable=SC2034 # read by swap_restore
SWAPPED=
# shellcheck disable=SC1091 # path is computed at run time
. "$ROOT/fixtures/wire/swap.sh"

containers() { podman ps -a --format '{{.Names}}' | grep '^unsu-rpcport-' || true; }
cleanup() {
    # shellcheck disable=SC2046 # one name per line
    podman rm -f -v -t 0 --depend $(containers) >/dev/null 2>&1 || true
    podman network rm -f "$NET" >/dev/null 2>&1 || true
    if [ -n "$TMP" ]; then rm -rf "$TMP"; fi
    if [ -n "$TLS" ]; then rm -rf "$TLS"; fi
    swap_restore
}
trap cleanup EXIT
trap 'exit 130' INT TERM
cleanup

"$ROOT/dev" cargo build -q -p xtask
mkdir -p "$(dirname "$OUT")"
TMP=$(mktemp -d "$(dirname "$OUT")/.capture.XXXXXX")
TLS=$(mktemp -d)
# Must stay readable: the agents run as the image's consul user (uid 100), which maps to a host
# subuid and cannot read a 0700 directory owned by the host user. Throwaway keys for a private
# network without published ports; deleted on exit.
chmod 755 "$TLS"
podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null

agent() { # name ip "source-ip=port=outdir ..." consul-args...
    local name=unsu-rpcport-$1 ip=$2 links=$3 rules="" l src port dir
    shift 3
    for l in $links; do
        IFS='=' read -r src port _ <<<"$l"
        rules+="ip saddr $src tcp dport 8300 redirect to :$port; "
    done
    podman create --name "$name" --network "$NET" --ip "$ip" -v "$TLS:/tls:ro,z" "$CONSUL_IMAGE" \
        agent -datacenter="$DC" -bind=0.0.0.0 -client=0.0.0.0 "$@" >/dev/null
    if [ -n "$links" ]; then
        podman init "$name" >/dev/null
        echo "table ip capture { chain pre { type nat hook prerouting priority dstnat; $rules}; }" |
            podman run -i --rm --name "$name-nft" --network "container:$name" --cap-add NET_ADMIN \
                --entrypoint nft "$CONSUL_IMAGE" -f -
        for l in $links; do
            IFS='=' read -r src port dir <<<"$l"
            podman run -d --init --name "$name-p$port" --network "container:$name" \
                -v unsu-target:/cache/target -v "$TMP:/out:z" --entrypoint /cache/target/debug/xtask "$DEV_IMAGE" \
                wire-capture "0.0.0.0:$port" 127.0.0.1:8300 "/out/$dir" >/dev/null
        done
    fi
    podman start "$name" >/dev/null
}
wait_for() { # description, command...
    local what=$1
    shift
    for _ in $(seq 1 90); do
        if "$@" >/dev/null 2>&1; then return 0; fi
        sleep 1
    done
    echo "timed out waiting for $what" >&2
    return 1
}
in_c() { podman exec -i "unsu-rpcport-$1" sh -s; } # runs stdin as a script in an agent
stop() { for c in "$@"; do podman stop -t 10 "unsu-rpcport-$c" >/dev/null; done; }
log() { tee -a "$TMP/workload.log"; }
# Runs stdin in a container on the network without DNAT rules (probes are not recorded), with
# T=target and hold(bytes, label): send the bytes, keep the socket open, report when the server closes.
probe() {
    # shellcheck disable=SC2016 # expanded in the probe container
    { echo 'hold() { s=$(date +%s); timeout 20 nc "$T" 8300 -e sh -c "printf \"$1\"; cat >/dev/null"; rc=$?;'
        echo '  echo "$2: connection ended after $(($(date +%s) - s)) s (exit $rc; 143 = probe gave up at 20 s)"; }'
        cat; } | podman run -i --rm --name unsu-rpcport-probe --network "$NET" -e T="$1" -e DC="$DC" \
        -v "$TLS:/tls:ro,z" --entrypoint sh "$CONSUL_IMAGE" -s
}

make_tls() { # CA, server and client certificates, and the two HCL files, into $TLS
    podman run --rm -v "$TLS:/tls:z" -w /tls --entrypoint sh "$CONSUL_IMAGE" -c "
        consul tls ca create >/dev/null && consul tls cert create -server -dc $DC >/dev/null &&
        consul tls cert create -client -dc $DC >/dev/null && chmod a+r /tls/*"
    for role in server client; do
        cat >"$TLS/$role.hcl" <<EOF
tls {
  defaults {
    ca_file         = "/tls/consul-agent-ca.pem"
    cert_file       = "/tls/$DC-$role-consul-0.pem"
    key_file        = "/tls/$DC-$role-consul-0-key.pem"
    verify_incoming = true
    verify_outgoing = true
  }
  internal_rpc { verify_server_hostname = true }
}
EOF
    done
}

# --- 0x55 probes (probe55 mode: no capture) ---------------------------------------------------
if [ "${1:-}" = probe55 ]; then
    make_tls
    # lax.hcl: TLS material present (so the server is mutual-TLS capable) but verify_incoming unset.
    cat >"$TLS/lax.hcl" <<EOF
tls {
  defaults {
    ca_file   = "/tls/consul-agent-ca.pem"
    cert_file = "/tls/$DC-server-consul-0.pem"
    key_file  = "/tls/$DC-server-consul-0-key.pem"
  }
}
EOF
    agent p-plain "$P.51" "" -server -bootstrap-expect=1 -node=server-1
    agent p-tls "$P.52" "" -server -bootstrap-expect=1 -node=server-1 -config-file=/tls/server.hcl
    agent p-lax "$P.53" "" -server -bootstrap-expect=1 -node=server-1 -config-file=/tls/lax.hcl
    for c in p-plain p-tls p-lax; do
        wait_for "$c leader" sh -c "podman exec unsu-rpcport-$c consul operator raft list-peers | grep -q leader"
    done
    sleep 3
    {
        echo "# 0x55 probes (capture-rpc-port.sh probe55, wire/probe-0x55.py). Image $CONSUL_IMAGE ($(podman run --rm "$CONSUL_IMAGE" version | head -n 1)); probes run from $DEV_IMAGE."
        echo "# One probe per line: what it sent, then what the server did. 'log:' lines are the server's agent.server.rpc lines written during the probe (other agent lines omitted)."
        echo "# TLS keys were generated at run time and deleted. The probes were run twice with the same outcomes (this file is one run, close times vary by up to 0.1 s); the held connection is given up at 20 s."
    } >"$TMP/probe-0x55.log"
    one() { # server, ip, label, probe arguments...: one probe, then the server log lines it caused
        local srv=$1 ip=$2 label=$3 n
        shift 3
        n=$(podman logs "unsu-rpcport-$srv" 2>&1 | wc -l)
        podman run -i --rm --network "$NET" -v "$TLS:/tls:ro,z" -v "$ROOT/fixtures/wire/probe-0x55.py:/probe.py:ro,z" \
            --entrypoint python3 "$DEV_IMAGE" /probe.py "$ip" "$label" "$@" | tee -a "$TMP/probe-0x55.log"
        sleep 2
        podman logs "unsu-rpcport-$srv" 2>&1 | tail -n +"$((n + 1))" | grep -F ' agent.server.rpc: ' | sed 's/^[^ ]* /<time> /; s/^/    log: /' | tee -a "$TMP/probe-0x55.log" || true
    }
    for case in "p-plain $P.51 no-TLS-server" "p-tls $P.52 verify_incoming-server" "p-lax $P.53 TLS-without-verify_incoming-server"; do
        read -r srv ip name <<<"$case"
        echo "## $name" | tee -a "$TMP/probe-0x55.log"
        one "$srv" "$ip" "0x55 first byte" raw bare
        one "$srv" "$ip" "0x55 first byte, then 64 bytes" raw payload
        if [ "$srv" != p-plain ]; then
            one "$srv" "$ip" "0x03, TLS with client certificate, 0x55 inside" tls-cert bare
            one "$srv" "$ip" "0x03, TLS with client certificate, 0x55 and 64 bytes inside" tls-cert payload
            one "$srv" "$ip" "0x03, TLS without client certificate, 0x55 inside" tls-nocert bare
        fi
    done
    mkdir -p "$OUT"
    mv "$TMP/probe-0x55.log" "$OUT/probe-0x55.log"
    exit 0
fi

# --- plain cluster -------------------------------------------------------------------------
C="$P.31=8431=plain/client-to-server"
agent server-1 "$P.11" "${C}-1 $P.12=8421=plain/server-2-to-server-1" -server -bootstrap-expect=1 \
    -node=server-1 -node-id=00000000-0000-4000-8000-000000000001
wait_for "leader" sh -c "podman exec unsu-rpcport-server-1 consul operator raft list-peers | grep -q leader"
agent server-2 "$P.12" "${C}-2 $P.11=8412=plain/server-1-to-server-2" -server -retry-join="$P.11" \
    -node=server-2 -node-id=00000000-0000-4000-8000-000000000002
agent server-3 "$P.13" "${C}-3" -server -retry-join="$P.11" \
    -node=server-3 -node-id=00000000-0000-4000-8000-000000000003
agent client-1 "$P.31" "" -retry-join="$P.11" \
    -node=client-1 -node-id=00000000-0000-4000-8000-000000000004
wait_for "three voters" sh -c "[ \$(podman exec unsu-rpcport-server-1 consul operator raft list-peers | grep -cE ' (leader|follower) ') = 3 ]"
wait_for "four members" sh -c "[ \$(podman exec unsu-rpcport-client-1 consul members | grep -c alive) = 4 ]"

echo "## plain: client-1" | log
in_c client-1 <<'EOF' 2>&1 | log
set -eu
API=http://127.0.0.1:8500
run() { printf '$ %s\n' "$*"; "$@"; echo; }
run curl -sf -X PUT -d '{"ID":"web-1","Name":"web","Port":8080,"Check":{"TTL":"60s","Status":"passing"}}' "$API/v1/agent/service/register"
# Without index or cached: msgpack-RPC Health.ServiceNodes. With either: the streaming backend.
for q in '' '?index=1&wait=2s' '?cached'; do
    printf '$ curl %s\n' "$API/v1/health/service/web$q"
    curl -sf -D - -o /dev/null "$API/v1/health/service/web$q" | grep -i '^x-consul-query-backend' || echo '(no X-Consul-Query-Backend header)'
done
run curl -sf -X PUT "$API/v1/agent/service/deregister/web-1"
EOF
echo "## plain: server-2 (follower)" | log
in_c server-2 <<'EOF' 2>&1 | log
set -eu
run() { printf '$ %s\n' "$*"; "$@"; echo; }
run consul kv put rpcport/forwarded yes
run consul operator raft list-peers
printf '$ consul peering generate-token -name=rpcport\n'
if consul peering generate-token -name=rpcport >/dev/null; then echo '(token generated, not logged)'; else echo '(failed)'; fi
EOF
echo "## plain: probes against server-1 (unrecorded)" | log
probe "$P.11" <<'EOF' 2>&1 | log
hold '' 'no byte'
hold '\002' 'first byte 0x02'
hold '\026' 'first byte 0x16 (a TLS record) on a server without TLS'
EOF
sleep 2
stop client-1 server-3 server-2 server-1
podman logs unsu-rpcport-server-1 2>&1 | grep -E '\[(ERROR|WARN)\] +agent\.server\.rpc' | sed 's/^[^ ]* /<time> /' | log || true
# shellcheck disable=SC2046 # one name per line
podman rm -f -v -t 0 --depend $(containers) >/dev/null

# --- TLS cluster ---------------------------------------------------------------------------
make_tls
agent tls-server "$P.41" "$P.43=8431=tls/client-to-server" -server -bootstrap-expect=1 -config-file=/tls/server.hcl \
    -node=server-1 -node-id=00000000-0000-4000-8000-000000000001
agent tls-client "$P.43" "" -retry-join="$P.41" -config-file=/tls/client.hcl \
    -node=client-1 -node-id=00000000-0000-4000-8000-000000000004
wait_for "TLS leader" sh -c "podman exec unsu-rpcport-tls-server consul operator raft list-peers | grep -q leader"
wait_for "TLS members" sh -c "[ \$(podman exec unsu-rpcport-tls-client consul members | grep -c alive) = 2 ]"

echo "## tls: client-1" | log
in_c tls-client <<'EOF' 2>&1 | log
set -eu
API=http://127.0.0.1:8500
run() { printf '$ %s\n' "$*"; "$@"; echo; }
run consul kv put rpcport/tls yes
printf '$ curl %s\n' "$API/v1/health/service/consul?index=1&wait=2s"
curl -sf -D - -o /dev/null "$API/v1/health/service/consul?index=1&wait=2s" | grep -i '^x-consul-query-backend'
EOF
echo "## tls: probes against the server (unrecorded; openssl from the Consul image)" | log
probe "$P.41" <<'EOF' 2>&1 | log
hold '' 'no byte'
hold '\004' 'first byte 0x04 without TLS, verify_incoming set'
c="-connect $T:8300 -servername server.$DC.consul -CAfile /tls/consul-agent-ca.pem"
k="-cert /tls/$DC-client-consul-0.pem -key /tls/$DC-client-consul-0-key.pem"
for alpn in consul/rpc-single consul/raft consul/rpc-multi consul/rpc-snapshot consul/rpc-gossip consul/rpc-grpc \
    consul/raft-forwarding consul/wan-gossip/packet consul/wan-gossip/stream h2; do
    # shellcheck disable=SC2086 # option lists
    r=$(openssl s_client $c $k -alpn "$alpn" </dev/null 2>&1 | grep -E '^(ALPN protocol|No ALPN negotiated)|alert' | head -n 1)
    echo "native TLS, client cert, ALPN $alpn: ${r:-handshake failed}"
done
# shellcheck disable=SC2086 # option list
r=$(sleep 2 | openssl s_client $c -alpn consul/rpc-multi 2>&1 | grep -E '^(ALPN protocol|No ALPN negotiated)|alert' | tr '\n' ' ')
echo "native TLS, no client cert, ALPN consul/rpc-multi: $r"
EOF
sleep 2
stop tls-client tls-server
podman logs unsu-rpcport-tls-server 2>&1 | grep -E '\[(ERROR|WARN)\] +agent\.server\.rpc' |
    sed 's/^[^ ]* /<time> /' | log || true

# --- checks and provenance -----------------------------------------------------------------
find "$TMP" -type d -empty -delete
ls -R "$TMP"
# The client agent picks its server, so only some client-to-server-N directories hold traffic.
for d in plain/client-to-server-? plain/server-1-to-server-2 plain/server-2-to-server-1 tls/client-to-server; do
    compgen -G "$TMP/$d/000.c2s" >/dev/null || { echo "no traffic recorded in $d" >&2; exit 1; }
done
for f in "$TMP"/*/*/*.c2s "$TMP"/*/*/*.s2c; do
    [ -f "${f%.*}.c2s" ] && [ -f "${f%.*}.s2c" ] || { echo "unpaired connection file: $f" >&2; exit 1; }
done
captured=$(date -u +%Y-%m-%dT%H:%M:%SZ)
consul_version=$(podman run --rm "$CONSUL_IMAGE" version | head -n 1)
podman_version=$(podman version --format '{{.Client.Version}}')
kiyome_xtask=$(sed -n 's/^kiyome-xtask = .*tag = "\(v[^"]*\)".*/\1/p' "$ROOT/Cargo.toml")
for v in CONSUL_IMAGE DEV_IMAGE captured consul_version podman_version kiyome_xtask; do
    [ -n "${!v}" ] || { echo "empty provenance field: $v" >&2; exit 1; }
done
cat >"$TMP/PROVENANCE" <<EOF
# Facts of this capture run (CR-1, CR-2), written by fixtures/wire/capture-rpc-port.sh.
# Includes the agents' own background traffic (Raft heartbeats, sync) and differs between runs.
# TLS keys were generated at run time by \`consul tls\` and deleted; they are not in this directory.
captured = "$captured"
consul_image = "$CONSUL_IMAGE"
consul_version = "$consul_version"
dev_image = "$DEV_IMAGE"
kiyome_xtask = "$kiyome_xtask"
podman = "$podman_version"
EOF
find "$TMP" -type d -exec chmod 755 {} + # mktemp -d creates 0700
swap_in
ls -lR "$OUT"
