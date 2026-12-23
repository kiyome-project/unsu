#!/usr/bin/env bash
# M4b task 1 capture run: memberlist encryption, labels, gossip datagrams, Join push/pull against Consul 2.1.1.
# These scripts share the subnet 10.89.246.0/24 (network names differ but the subnet does not), so they cannot run concurrently.
# Usage: capture.sh <outdir>   (run it twice with two outdirs; fields that vary per run are listed in PROVENANCE)
# Isolation: a podman --internal network (no egress), static IPs, no published ports; everything removed on exit.
set -euo pipefail
OUT=$(realpath "$1"); HERE=$(cd "$(dirname "$0")" && pwd)
CONSUL=docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04
PY=docker.io/library/python:3.15-slim@sha256:82b100fe5a2c095d1a0fa420414f8a0aff2703543f886fa20938c1b75aceeb20
NET=unsu-gossip-cap4b; P=10.89.246
KEY=$(python3 -I -c "import base64;print(base64.b64encode(b'unsu-test-key-not-a-secret-00001').decode())")
NODES="server1 client1 client2 client3 client4 esrv probe oneshot"
cleanup() { for n in $NODES; do podman rm -f -v "$n" >/dev/null 2>&1 || true; done; podman network rm "$NET" >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cleanup
podman network create --internal --subnet $P.0/24 "$NET" >/dev/null
mkdir -p "$OUT"
agent() { # name ip [extra args...]
  local n=$1 ip=$2; shift 2
  podman run -d --name "$n" --network "$NET" --ip "$ip" "$CONSUL" agent -node="$n" -bind="$ip" -advertise="$ip" \
    -client=0.0.0.0 -data-dir=/tmp/d -log-level=trace "$@" >/dev/null
}

members_alive() { podman exec server1 consul members | grep -c ' alive ' || true; }
wait_alive() { for _ in $(seq 60); do [ "$(members_alive)" -ge "$1" ] && return; sleep 1; done; echo "members did not come up" >&2; exit 1; }
ev() { echo "$(date +%s.%N | cut -c1-14) $*" >> "$OUT/events.txt"; }
: > "$OUT/events.txt"

# --- Phase A: plaintext pool, a probe that joins it
agent server1 $P.10 -server -bootstrap-expect=1
sleep 4
for c in "client1 $P.11" "client2 $P.12" "client4 $P.14"; do set -- $c; agent "$1" "$2" -retry-join=$P.10; done
wait_alive 4; sleep 5
podman run --rm --name oneshot --network "$NET" --ip $P.21 -v "$HERE:/w:ro,Z" -v "$OUT:/out:Z" "$PY" \
  python -I /w/probe-oneshot.py $P.10 $P.21 /out plain-target server1
podman run -d --name probe --network "$NET" --ip $P.20 -v "$HERE:/w:ro,Z" -v "$OUT:/out:Z" "$PY" \
  python -I /w/probe-member.py $P.20 $P.10 /out 100 $P.11 client1 $P.99 >/dev/null
for _ in $(seq 20); do [ -s "$OUT/pushpull-join-response.hex" ] && break; sleep 1; done
ev join-done; sleep 5; ev client3-start
agent client3 $P.13 -retry-join=$P.10
sleep 8; ev kill-client2; podman kill client2 >/dev/null
sleep 22; ev leave-client4; podman exec client4 consul leave >/dev/null || true
sleep 6; ev nack; podman exec probe touch /tmp/ctl-nack
sleep 8; ev mute; podman exec probe touch /tmp/ctl-mute
sleep 30; ev unmute; podman exec probe rm -f /tmp/ctl-mute
podman wait probe >/dev/null
for n in server1 client1 client3; do podman logs "$n" 2>&1 | grep -E 'memberlist|serf' | sed 's/^\([^ ]* [^ ]*\) /\1 /' > "$OUT/log-$n.txt" || true; done
for n in server1 client1 client2 client3 client4 probe; do podman rm -f -v "$n" >/dev/null 2>&1 || true; done

# --- Phase B: encrypted pool
agent esrv $P.30 -server -bootstrap-expect=1 -encrypt="$KEY"
sleep 6
podman run --rm --name oneshot --network "$NET" --ip $P.21 -v "$HERE:/w:ro,Z" -v "$OUT:/out:Z" "$PY" \
  python -I /w/probe-oneshot.py $P.30 $P.21 /out enc-target esrv
podman logs esrv 2>&1 | grep -E 'memberlist|serf' > "$OUT/log-esrv.txt" || true
echo "done: $OUT"
