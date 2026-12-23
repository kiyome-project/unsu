#!/usr/bin/env bash
# Server-side RPC behaviour of Consul 2.1.1 for docs/protocol/rpc.md section 9 (Phase 1 M4a task 4).
# Black-box probes with hand-built msgpack-RPC (rpc_probe.py) against server port 8300, from a probe
# container on a private `--internal` podman network (static IPs, no agent with egress, nothing published).
# Runs on the host because it starts containers:
#   fixtures/wire/rpc-port/rpc-behaviour.sh up | down | probe LASTOCTET ARGS... | solo N [AGENT-ARGS] | single | stop N | start N | sh N CMD...
# The experiment sequences (A to F) are in the document; their raw output is kept under
# fixtures/wire/rpc-port/consul-2.1.1/rpc-behaviour/ (one file per run, named in the document).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
# PROBE_IMAGE defaults to the python image pinned by digest in fixtures/dns/record.sh; any image with python3 works.
PROBE_IMAGE=${PROBE_IMAGE:-docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d}
NET=${NET:-unsu-m4t4}
P=${P:-10.89.236}
PFX=${PFX:-m4t4}
DC=unsu-ref

up() { # [servers] default 3; extra args for every server (e.g. -config-file) via EXTRA
    local n=${1:-3} i
    podman network inspect "$NET" >/dev/null 2>&1 || podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null
    for i in $(seq 1 "$n"); do
        podman run -d --name "$PFX-s$i" --network "$NET" --ip "$P.1$i" ${EXTRA:-} "$CONSUL_IMAGE" agent \
            -datacenter=$DC -server -bootstrap-expect="$n" -node="server-$i" \
            -node-id="00000000-0000-4000-8000-00000000000$i" -bind="$P.1$i" -client=0.0.0.0 \
            -retry-join="$P.11" -retry-join="$P.12" -retry-join="$P.13" ${AGENT_ARGS:-} >/dev/null
    done
    for _ in $(seq 1 90); do
        podman exec "$PFX-s1" consul operator raft list-peers 2>/dev/null | grep -q leader && break
        sleep 1
    done
    sleep 5
    podman exec "$PFX-s1" consul operator raft list-peers
}
down() {
    # shellcheck disable=SC2046 # one name per line
    podman rm -f -v -t 0 $(podman ps -a --format '{{.Names}}' | grep "^$PFX-") >/dev/null 2>&1 || true
    podman network rm -f "$NET" >/dev/null 2>&1 || true
}
probe() { # server-index, rpc_probe.py arguments...
    local s=$1
    shift
    podman run --rm --network "$NET" -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe.py:ro,z" \
        -e HOLD=${HOLD:-25} -v "${MOUNT:-/dev/null}:/mnt/file:ro,z" --entrypoint python3 "$PROBE_IMAGE" -I /probe.py "$P.$s" "$@"
}
# a failed `up` cleans up after itself; probe/solo/single leave the cluster for the next call
case "${1:-}" in
    up) trap '[ $? -eq 0 ] || down' EXIT ;;
    *) ;;
esac
case "${1:-}" in
    up) shift; up "$@" ;;
    down) down ;;
    probe) shift; probe "$@" ;;
    stop) podman stop -t 10 "$PFX-s$2" >/dev/null ;;
    start) podman start "$PFX-s$2" >/dev/null ;;
    solo) # N [agent args]: one server on .2N, bootstrap_expect 2 (never elects: no leader), probe it with `probe 2N ...` (the argument is the last octet)
        n=$2; shift 2
        podman network inspect "$NET" >/dev/null 2>&1 || podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null
        podman run -d --name "$PFX-x$n" --network "$NET" --ip "$P.2$n" "$CONSUL_IMAGE" agent -datacenter=$DC -server \
            -bootstrap-expect=2 -node="solo-$n" -bind="$P.2$n" -client=0.0.0.0 "$@" >/dev/null
        sleep 6 ;;
    single) # one server that bootstraps itself on .131 (restore probes; probe it as 131)
        podman network inspect "$NET" >/dev/null 2>&1 || podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null
        podman run -d --name "$PFX-r1" --network "$NET" --ip "$P.131" "$CONSUL_IMAGE" agent -datacenter=$DC -server \
            -bootstrap-expect=1 -node=single -bind="$P.131" -client=0.0.0.0 >/dev/null
        for _ in $(seq 1 60); do podman exec "$PFX-r1" consul operator raft list-peers 2>/dev/null | grep -q leader && break; sleep 1; done
        sleep 3 ;;
    sh) n=$2; shift 2; podman exec "$PFX-s$n" "$@" ;;
    *) sed -n '2,8p' "$0"; exit 2 ;;
esac
