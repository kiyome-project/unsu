#!/usr/bin/env bash
# Records Consul 2.1.1 client agent -> server RPC traffic (TCP 8300) and a snapshot
# (black box, CR-2). Runs on the host because it starts containers:
#   fixtures/wire/capture.sh [phase1]
# Output: fixtures/wire/rpc/consul-2.1.1/{conns/NNN.c2s,NNN.s2c,snapshot.snap,workload.log}
# With `phase1`: the same set-up and a larger workload (capture/workload-phase1.sh, every Phase 1
# HTTP route), into fixtures/wire/rpc/consul-2.1.1-phase1/.
#
# One server (.10), the recording proxy (.20, `xtask wire-capture`) and one client agent (.30)
# on a private podman network; nothing is published to the host. Client agents learn server
# RPC addresses from LAN gossip, so an nft DNAT rule in the client's network namespace sends
# its connections to server:8300 to the proxy instead (fixtures/README.md, "RPC capture").
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/fixtures/wire/capture"
case "${1:-}" in
"") OUT="$ROOT/fixtures/wire/rpc/consul-2.1.1" WORKLOAD=workload.sh ;;
phase1) OUT="$ROOT/fixtures/wire/rpc/consul-2.1.1-phase1" WORKLOAD=workload-phase1.sh ;;
*) echo "usage: $0 [phase1]" >&2; exit 2 ;;
esac
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
DEV_IMAGE="$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")"
NET=unsu-capture
SUBNET=10.89.231
SERVER=unsu-capture-server
PROXY=unsu-capture-proxy
CLIENT=unsu-capture-client
NFT=unsu-capture-nft
DIRECT=unsu-capture-direct
TMP=
# shellcheck disable=SC2034 # read by swap_restore
SWAPPED=
# shellcheck disable=SC1091 # path is computed at run time
. "$HERE/../swap.sh"

cleanup() {
    podman rm -f -v -t 0 --depend "$SERVER" "$PROXY" "$CLIENT" "$NFT" "$DIRECT" "$DIRECT-nft" >/dev/null 2>&1 || true
    podman network rm -f "$NET" >/dev/null 2>&1 || true
    if [ -n "$TMP" ]; then rm -rf "$TMP"; fi
    swap_restore
}
trap cleanup EXIT
trap 'exit 130' INT TERM
cleanup

# ./dev builds into the unsu-target volume (product name from devenv/dev.conf).
"$ROOT/dev" cargo build -q -p xtask
# Record into a temp dir on the same filesystem; the committed output is replaced only on success.
mkdir -p "$(dirname "$OUT")"
TMP=$(mktemp -d "$(dirname "$OUT")/.capture.XXXXXX")

podman network create --internal --subnet "$SUBNET.0/24" "$NET" >/dev/null
podman run -d --name "$SERVER" --network "$NET" --ip "$SUBNET.10" -v "$HERE:/capture:ro,z" \
    "$CONSUL_IMAGE" agent -node=server-1 -node-id=00000000-0000-4000-8000-000000000001 \
    -config-file=/capture/server.hcl >/dev/null
podman run -d --init --name "$PROXY" --network "$NET" --ip "$SUBNET.20" \
    -v unsu-target:/cache/target -v "$TMP:/out:z" --entrypoint /cache/target/debug/xtask "$DEV_IMAGE" \
    wire-capture 0.0.0.0:8300 "$SUBNET.10:8300" /out/conns >/dev/null
if [ "${1:-}" = phase1 ]; then
    # The client's gRPC connection (0x08) escapes the client-side DNAT below (rpc.md section 8.6). Record
    # what still reaches the server directly from the client, as capture-rpc-port.sh does: a redirect in
    # the server's namespace to a recording proxy sharing it. The DNATed connections arrive from the
    # proxy's address and are not touched.
    echo "table ip capture { chain pre { type nat hook prerouting priority dstnat; ip saddr $SUBNET.30 tcp dport 8300 redirect to :8431; }; }" |
        podman run -i --rm --name "$DIRECT-nft" --network "container:$SERVER" --cap-add NET_ADMIN \
            --entrypoint nft "$CONSUL_IMAGE" -f -
    podman run -d --init --name "$DIRECT" --network "container:$SERVER" \
        -v unsu-target:/cache/target -v "$TMP:/out:z" --entrypoint /cache/target/debug/xtask "$DEV_IMAGE" \
        wire-capture 0.0.0.0:8431 127.0.0.1:8300 /out/direct >/dev/null
fi
# The rule must be in place before the agent's first RPC, so load it between init and start.
podman create --name "$CLIENT" --network "$NET" --ip "$SUBNET.30" -v "$HERE:/capture:ro,z" -v "$TMP:/out:z" \
    "$CONSUL_IMAGE" agent -node=client-1 -node-id=00000000-0000-4000-8000-000000000004 \
    -config-file=/capture/client.hcl >/dev/null
podman init "$CLIENT" >/dev/null
podman run --rm --name "$NFT" --network "container:$CLIENT" --cap-add NET_ADMIN -v "$HERE:/capture:ro,z" \
    --entrypoint nft "$CONSUL_IMAGE" -f /capture/rpc.nft
podman start "$CLIENT" >/dev/null

wait_for() { # description, command...
    local what=$1
    shift
    for _ in $(seq 1 60); do
        if "$@" >/dev/null 2>&1; then return 0; fi
        sleep 1
    done
    echo "timed out waiting for $what" >&2
    podman logs "$CLIENT" 2>&1 | tail -20 >&2
    return 1
}
# Both checks avoid server RPC from the client, so the capture holds only the workload's traffic
# (plus the agent's own background RPC).
wait_for "leader" sh -c "podman exec $SERVER consul operator raft list-peers | grep -q leader"
wait_for "client sees the server" sh -c "podman exec $CLIENT consul members | grep -q 'server-1 .* alive'"

podman exec "$CLIENT" sh "/capture/$WORKLOAD" 2>&1 | tee "$TMP/workload.log"
# A graceful leave closes the agent's connections, so the proxy finishes every file.
podman stop -t 10 "$CLIENT" >/dev/null
sleep 2
podman stop -t 10 "$PROXY" >/dev/null
if [ "${1:-}" = phase1 ]; then podman stop -t 10 "$DIRECT" >/dev/null; fi

ls -la "$TMP" "$TMP/conns" "$TMP/direct" 2>/dev/null || true
[ "$(head -c 2 "$TMP/snapshot.snap" | od -An -tx1 | tr -d ' \n')" = 1f8b ] || { echo "snapshot.snap is not gzip" >&2; exit 1; }
[ -s "$TMP/conns/000.c2s" ] && [ -s "$TMP/conns/000.s2c" ] || { echo "no RPC traffic recorded" >&2; exit 1; }
if [ "${1:-}" = phase1 ]; then [ -s "$TMP/direct/000.c2s" ] || { echo "no direct (gRPC) connection recorded" >&2; exit 1; }; fi
for f in "$TMP"/conns/*.c2s "$TMP"/conns/*.s2c "$TMP"/direct/*.c2s "$TMP"/direct/*.s2c; do
    [ -e "$f" ] || continue
    [ -f "${f%.*}.c2s" ] && [ -f "${f%.*}.s2c" ] || { echo "unpaired connection file: $f" >&2; exit 1; }
done

captured=$(date -u +%Y-%m-%dT%H:%M:%SZ)
consul_version=$(podman run --rm "$CONSUL_IMAGE" version | head -n 1)
podman_version=$(podman version --format '{{.Client.Version}}')
kiyome_xtask=$(sed -n 's/^kiyome-xtask = .*tag = "\(v[^"]*\)".*/\1/p' Cargo.toml)
for v in CONSUL_IMAGE DEV_IMAGE captured consul_version podman_version kiyome_xtask; do
    [ -n "${!v}" ] || { echo "empty provenance field: $v" >&2; exit 1; }
done
cat >"$TMP/PROVENANCE" <<EOF
# Facts of this capture run (CR-1, CR-2), written by fixtures/wire/capture.sh.
# The capture includes the client agent's own background RPC and differs between runs.
captured = "$captured"
consul_image = "$CONSUL_IMAGE"
consul_version = "$consul_version"
dev_image = "$DEV_IMAGE"
kiyome_xtask = "$kiyome_xtask"
podman = "$podman_version"
EOF
chmod 755 "$TMP" # mktemp -d creates it 0700
# Swap, not delete-then-move: a signal in between leaves $OUT.old, which cleanup restores.
swap_in
