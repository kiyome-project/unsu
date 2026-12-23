#!/usr/bin/env bash
# Malformed-datagram probes against one Consul 2.1.1 server (internal network, no published ports). Usage: capture-malformed.sh <outdir>
# These scripts share the subnet 10.89.246.0/24 (network names differ but the subnet does not), so they cannot run concurrently.
set -euo pipefail
OUT=$(realpath "$1"); HERE=$(cd "$(dirname "$0")" && pwd)
CONSUL=docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04
PY=docker.io/library/python:3.15-slim@sha256:82b100fe5a2c095d1a0fa420414f8a0aff2703543f886fa20938c1b75aceeb20; NET=unsu-gossip-cap4b-mal; P=10.89.246
cleanup() { podman rm -f -v server1 oneshot >/dev/null 2>&1 || true; podman network rm "$NET" >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cleanup; mkdir -p "$OUT"
podman network create --internal --subnet $P.0/24 "$NET" >/dev/null
podman run -d --name server1 --network "$NET" --ip $P.10 "$CONSUL" agent -server -bootstrap-expect=1 -node=server1 -bind=$P.10 -advertise=$P.10 \
  -client=0.0.0.0 -data-dir=/tmp/d -log-level=trace >/dev/null
sleep 6
podman run --rm --name oneshot --network "$NET" --ip $P.21 -v "$HERE:/w:ro,Z" -v "$OUT:/out:Z" "$PY" python -I /w/probe-malformed.py $P.10 $P.21 /out server1
podman logs server1 2>&1 | grep -E 'memberlist|serf' | grep -E ' m[0-9]|10\.89\.246\.(5|9)|ERR|WARN' > "$OUT/malformed-log-server1.txt" || true
