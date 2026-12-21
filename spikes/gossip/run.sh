#!/usr/bin/env bash
# Consul gossip join spike for ADR-0004. Run from anywhere: spikes/gossip/run.sh
# A Consul 2.1.1 server and the Rust prototype node (client tag set) meet on a
# private podman network without published ports. Two rounds: plaintext, encrypted.
set -euo pipefail

cd "$(dirname "$0")/../.."
CONSUL=docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04
NET=unsu-m5-gossip
SERVER=unsu-m5-gossip-server
NODE=unsu-m5-gossip-node
HOLD=${HOLD:-35} # seconds the member must stay alive (>= 30)
DEV=$(sed -n 's/^image = "\(.*\)"/\1/p' devenv/image.lock)@$(sed -n 's/^digest = "\(.*\)"/\1/p' devenv/image.lock)

cleanup() { podman rm -f "$SERVER" "$NODE" >/dev/null 2>&1 || true; podman network rm "$NET" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
podman network create --internal "$NET" >/dev/null

./dev env CARGO_TARGET_DIR=/cache/target/spike-gossip cargo build --quiet --manifest-path spikes/gossip/Cargo.toml
./dev env CARGO_TARGET_DIR=/cache/target/spike-gossip cargo test --quiet --manifest-path spikes/gossip/Cargo.toml

api() { podman exec "$SERVER" wget -qO- "http://127.0.0.1:8500$1"; }
fail=0
check() { # name status
  if [ "$2" = 0 ]; then printf 'PASS  %s\n' "$1"; else fail=1; printf 'FAIL  %s\n' "$1"; fi
}
FIXTURE=fixtures/wire/gossip/consul-2.1.1-lan-client-tags.json
# Alive, and the tags equal the fixture's; only `id` is per node (a generated UUID, masked in the
# fixture: docs/protocol/gossip.md section 4).
alive() {
  api /v1/agent/members | jq -e --slurpfile fx "$FIXTURE" '
    [.[] | select(.Name == "client1" and .Status == 1
      and (.Tags.id | test("^[0-9a-f]{8}-([0-9a-f]{4}-){3}[0-9a-f]{12}$"))
      and (.Tags | del(.id)) == ($fx[0].member.Tags | del(.id)))] | length == 1' >/dev/null
}

round() { # label [key]
  local label=$1 key=${2:-}
  echo "== $label"
  podman run -d --name "$SERVER" --network "$NET" "$CONSUL" agent -server -bootstrap-expect=1 \
    -node=server1 -client=0.0.0.0 ${key:+-encrypt="$key"} >/dev/null
  for _ in $(seq 60); do api /v1/status/leader 2>/dev/null | grep -q : && break; sleep 1; done
  local server_ip
  server_ip=$(podman inspect -f "{{(index .NetworkSettings.Networks \"$NET\").IPAddress}}" "$SERVER")
  # Dev container on the same network; no published ports. The node binds to its own address.
  podman run -d --name "$NODE" --network "$NET" --init --userns=keep-id \
    --volume "$PWD:/work:ro,Z" --volume unsu-target:/cache/target "$DEV" sh -c \
    "exec /cache/target/spike-gossip/debug/node --name client1 --bind \$(hostname -i):8301 --join $server_ip:8301 ${key:+--key $key} --serf --secs $((HOLD + 15))" >/dev/null
  sleep 5
  local s=0; alive || s=1; check "$label: server lists client1 alive with expected tags" "$s"
  api /v1/agent/members | jq -c '.[] | select(.Name == "client1") | {Status, Tags}'
  s=0; api /v1/catalog/nodes | jq -e '[.[] | select(.Node == "client1")] | length == 1' >/dev/null || s=1
  check "$label: client1 in /v1/catalog/nodes" "$s"
  api /v1/catalog/nodes | jq -c .
  sleep "$HOLD"
  s=0; alive || s=1; check "$label: still alive after ${HOLD}s" "$s"
  podman logs "$NODE" 2>&1 | tail -n 5
  podman logs "$SERVER" 2>&1 | grep -i "client1" | tail -n 5 || true
  podman rm -f "$SERVER" "$NODE" >/dev/null
}

round plaintext
round encrypted "$(podman run --rm "$CONSUL" keygen)"
exit "$fail"
