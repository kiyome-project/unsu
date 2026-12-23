#!/usr/bin/env bash
# Records, on the accepting server, what a client agent and a follower send to a server (Phase 1 M4a task 4,
# docs/protocol/rpc.md section 9): (1) the msgpack-RPC the client agent sends for HTTP blocking queries
# (MaxQueryTime mapping, number of yamux streams for N concurrent blocking queries); (2) the connection
# a follower opens to the leader to forward calls. Black box (CR-2), private `--internal` podman network,
# nothing published. Runs on the host because it starts containers:
#   fixtures/wire/rpc-port/capture-forwarding.sh [OUTDIR]     default OUTDIR fixtures/wire/rpc-port/consul-2.1.1/forwarding
# Method as capture-rpc-port.sh (an nft redirect in each server's namespace sends TCP 8300 from one source
# address to a local port), but the recorder is tapproxy.py (timestamps), decoded by decode_tap.py.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
OUT=${1:-$HERE/consul-2.1.1/forwarding}
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
# PROBE_IMAGE defaults to the python image pinned by digest in fixtures/dns/record.sh; any image with python3 works.
PROBE_IMAGE=${PROBE_IMAGE:-docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d}
NET=${NET:-unsu-m4t4b}
P=${P:-10.89.237}
PFX=${PFX:-m4t4b}
DC=unsu-ref
storm=${STORM:-"60 60 150"}
cleanup() {
    # shellcheck disable=SC2046 # one name per line
    podman rm -f -v -t 0 $(podman ps -a --format '{{.Names}}' | grep "^$PFX-" || true) >/dev/null 2>&1 || true
    podman network rm -f "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup
mkdir -p "$OUT"
case "$OUT" in */fixtures/wire/rpc-port/*|/tmp/*) ;; *) echo "refusing OUTDIR $OUT (not under fixtures/wire/rpc-port or /tmp)" >&2; exit 2 ;; esac
rm -rf "${OUT:?}"/*
podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null

# link ports: source .31 -> 8431, source .1N -> 841N (a server needs no link from itself)
agent() { # name last-octet args...
    local short=$1 name=$PFX-$1 oct=$2 rules="" src
    shift 2
    for src in 31 11 12 13; do
        [ "$src" = "$oct" ] || rules+="ip saddr $P.$src tcp dport 8300 redirect to :84$src; "
    done
    podman create --name "$name" --network "$NET" --ip "$P.$oct" "$CONSUL_IMAGE" agent -datacenter=$DC \
        -bind="$P.$oct" -client=0.0.0.0 "$@" >/dev/null
    podman init "$name" >/dev/null
    echo "table ip capture { chain pre { type nat hook prerouting priority dstnat; $rules}; }" |
        podman run -i --rm --network "container:$name" --cap-add NET_ADMIN --entrypoint nft "$CONSUL_IMAGE" -f -
    for src in 31 11 12 13; do
        [ "$src" = "$oct" ] && continue
        podman run -d --name "$name-tap$src" --network "container:$name" -v "$HERE/tapproxy.py:/tap.py:ro,z" \
            -v "$OUT:/out:z" --entrypoint python3 "$PROBE_IMAGE" -I /tap.py "84$src" "$P.$oct" 8300 "/out/$short-from-$src" >/dev/null
    done
    podman start "$name" >/dev/null
}
for i in 1 2 3; do
    agent "s$i" "1$i" -server -bootstrap-expect=3 -node="server-$i" -node-id="00000000-0000-4000-8000-00000000000$i" \
        -retry-join="$P.11" -retry-join="$P.12" -retry-join="$P.13"
done
agent client 31 -node=client-1 -node-id=00000000-0000-4000-8000-000000000004 -retry-join="$P.11"
for _ in $(seq 1 90); do
    podman exec "$PFX-s1" consul operator raft list-peers 2>/dev/null | grep -q leader && break
    sleep 1
done
sleep 12
podman exec "$PFX-s1" consul operator raft list-peers | tee "$OUT/raft-peers.txt"
LEADER=$(awk '$4=="leader"{print $1}' "$OUT/raft-peers.txt")
FOLLOWER=$(awk '$4=="follower"{print $1; exit}' "$OUT/raft-peers.txt")
FIDX=${FOLLOWER#server-}
echo "leader $LEADER, probing follower $FOLLOWER" | tee -a "$OUT/workload.log"
probe() { podman run --rm --network "$NET" -v "$HERE/rpc_probe.py:/probe.py:ro,z" --entrypoint python3 "$PROBE_IMAGE" -I /probe.py "$@"; }
C() { podman exec "$PFX-client" "$@"; }
mark() { echo "# $(date -u +%T) $*" | tee -a "$OUT/workload.log"; }

mark "1. HTTP to the client agent, curl stops after 3 s, so the RPC is a blocking query that never completes"
IDX=$(C curl -s -D - -o /dev/null "http://127.0.0.1:8500/v1/kv/map/x" | sed -n 's/^X-Consul-Index: *//Ip' | tr -d '\r')
echo "index $IDX" | tee -a "$OUT/workload.log"
for q in "index=$IDX" "index=$IDX&wait=90s" "index=$IDX&wait=20m" "index=$IDX&wait=0" "index=$IDX&wait=1h" "wait=30s" "index=0&wait=30s" "index=$IDX&wait=500ms"; do
    mark "GET /v1/kv/map/x?$q"
    C curl -s -m 3 -o /dev/null "http://127.0.0.1:8500/v1/kv/map/x?$q" || true
    sleep 1
done
mark "1b. the same queries on a catalog list (a read that is not by key)"
for q in "index=$IDX&wait=90s" "index=$IDX"; do
    mark "GET /v1/catalog/nodes?$q"
    C curl -s -m 3 -o /dev/null "http://127.0.0.1:8500/v1/catalog/nodes?$q" || true
    sleep 1
done
mark "1c. a stale read and a consistent read"
C curl -s -m 3 -o /dev/null "http://127.0.0.1:8500/v1/kv/map/x?stale&index=$IDX&wait=90s" || true
sleep 1
C curl -s -m 3 -o /dev/null "http://127.0.0.1:8500/v1/kv/map/x?consistent&index=$IDX&wait=90s" || true
sleep 3

n=0
for N in $storm; do
    n=$((n + 1))
    mark "2.$n storm of $N concurrent blocking HTTP queries (different keys, wait 8s each)"
    C sh -c "for i in \$(seq 1 $N); do curl -s -m 25 -o /dev/null 'http://127.0.0.1:8500/v1/kv/storm$n/'\$i'?index='$IDX'&wait=8s' & done; wait"
    sleep 2
done
mark "3. five sequential reads"
for i in 1 2 3 4 5; do C curl -s -o /dev/null "http://127.0.0.1:8500/v1/kv/seq/$i"; done
sleep 2

mark "4. calls to follower $FOLLOWER (server port), recorded on the leader as its connections from the follower"
probe "$P.1$FIDX" mix | tee -a "$OUT/workload.log"
probe "$P.1$FIDX" mix | tee -a "$OUT/workload.log"
probe "$P.1$FIDX" par 20 | tee -a "$OUT/workload.log"
probe "$P.1$FIDX" calls 'KVS.Get={"Key":"seq/1","AllowStale":true}' 'KVS.Get={"Key":"seq/1"}' 'KVS.Get={"Key":"seq/1","RequireConsistent":true}' 'Status.Leader' 'Catalog.ListNodes' | cut -c1-200 | tee -a "$OUT/workload.log"
sleep 2
mark "connections to the leader's port 8300 seen by the leader (netstat, after the workload)"
podman exec "$PFX-s${LEADER#server-}" netstat -tn 2>/dev/null | grep ':8300' | tee -a "$OUT/workload.log" || true
find "$OUT" -type d -empty -delete
for f in "$OUT"/*/*.log; do [ -s "$f" ] || rm -f "$f"; done
ls -R "$OUT" | head -80
