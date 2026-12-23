#!/usr/bin/env bash
# What a Consul 2.1.1 server writes to serf/local.keyring and serf/remote.keyring at first start and after `consul keyring` install, use and remove.
# Usage: capture-keyring.sh <outdir>   (writes keyring-cases.txt; run twice). Subnet 10.89.246.0/24: do not run beside capture.sh or capture-malformed.sh.
set -euo pipefail
OUT=$(realpath "$1"); mkdir -p "$OUT"
CONSUL=docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04
NET=unsu-gossip-cap4b-key
cleanup() { podman rm -f -v keyring1 >/dev/null 2>&1 || true; podman network rm "$NET" >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cleanup
K1=$(python3 -I -c "import base64;print(base64.b64encode(b'unsu-test-key-not-a-secret-00001').decode())")
K2=$(python3 -I -c "import base64;print(base64.b64encode(b'unsu-test-key-not-a-secret-00002').decode())")
podman network create --internal --subnet 10.89.246.0/24 "$NET" >/dev/null
podman run -d --name keyring1 --network "$NET" --ip 10.89.246.40 "$CONSUL" agent -server -bootstrap-expect=1 -node=keyring1 -bind=10.89.246.40 \
  -advertise=10.89.246.40 -client=0.0.0.0 -data-dir=/tmp/d -encrypt="$K1" >/dev/null
sleep 8
show() { # label
  { echo "## $1"; for f in local remote; do echo "-- serf/$f.keyring: $(podman exec keyring1 stat -c '%a %s bytes' /tmp/d/serf/$f.keyring)"; podman exec keyring1 cat /tmp/d/serf/$f.keyring; echo "<end>"; podman exec keyring1 od -An -c /tmp/d/serf/$f.keyring | head -4; done; } >> "$OUT/keyring-cases.txt"
}
: > "$OUT/keyring-cases.txt"
echo "K1=$K1 K2=$K2" >> "$OUT/keyring-cases.txt"
show "after first start with -encrypt K1"
podman exec keyring1 consul keyring -install "$K2" >> "$OUT/keyring-cases.txt" 2>&1; sleep 2; show "after consul keyring -install K2"
podman exec keyring1 consul keyring -use "$K2" >> "$OUT/keyring-cases.txt" 2>&1; sleep 2; show "after consul keyring -use K2"
podman exec keyring1 consul keyring -remove "$K1" >> "$OUT/keyring-cases.txt" 2>&1; sleep 2; show "after consul keyring -remove K1"
podman restart keyring1 >/dev/null; sleep 8; show "after restart of the agent (the -encrypt flag is still on its command line)"
