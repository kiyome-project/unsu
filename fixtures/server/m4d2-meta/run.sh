#!/usr/bin/env bash
# M4d-2 task 18b runs of one Consul 2.1.1 server (docs/protocol/http-api.md 4.3.1): limits on catalog data.
# Black box, as fixtures/server/m4d2/run.sh: one podman `--internal` network, static addresses, nothing published, no
# container on a network with egress, every container named m4d2m-* (teardown.sh). Nothing is built.
#   run.sh ITEM RUN     ITEM limits | pernode; RUN a name (1, 2); writes logs/ITEM-RUN.txt beside this file
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
PROBE_IMAGE=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d # 3.15-slim
NET=unsu_m4d2m P=10.89.249
ITEM=$1
RUN=${2:-1}

# the range must be free: stop if another network than ours holds it
if podman network ls --format '{{.Name}}' | grep -vx "$NET" |
    while read -r n; do podman network inspect "$n" --format '{{range .Subnets}}{{.Subnet}} {{end}}'; done |
    grep -qw "$P.0/24"; then
    echo "run.sh: $P.0/24 is taken by another podman network" >&2
    exit 2
fi

cleanup() { sh "$HERE/teardown.sh" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null

main() {
    local _
    echo "# $(date -u +%FT%T) item $ITEM run $RUN, $CONSUL_IMAGE"
    podman run -d --name m4d2m-solo --network "$NET" --ip "$P.11" -v "$HERE/conf:/m4d2m:ro,z" "$CONSUL_IMAGE" agent \
        -config-file=/m4d2m/common.hcl -bind="$P.11" -node=solo -node-id=00000000-0000-4000-8000-000000000011 \
        -bootstrap-expect=1 >/dev/null
    for _ in $(seq 1 60); do
        podman exec m4d2m-solo consul operator raft list-peers 2>/dev/null | grep -q leader && break
        sleep 1
    done
    sleep 3
    podman run --rm --name m4d2m-probe --network "$NET" --ip "$P.50" \
        -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
        -v "$HERE/m4d2_meta_probe.py:/probe/m4d2_meta_probe.py:ro,z" \
        --entrypoint python3 "$PROBE_IMAGE" -I /probe/m4d2_meta_probe.py "$P.11" "$ITEM"
    echo "# WARN and ERROR lines of solo, long lines cut at 300 characters, first 40"
    podman logs m4d2m-solo 2>&1 | grep -E '\[(WARN|ERROR)\]' | cut -c1-300 | sed -n 1,40p
}

main 2>&1 | tee "$HERE/logs/$ITEM-$RUN.txt"
