#!/usr/bin/env bash
# M5 task 1 runs of Consul 2.1.1 servers (docs/protocol/http-api.md section 9): what a server agent answers over HTTP.
# Black box, as fixtures/server/m4d2-meta/run.sh: one podman `--internal` network per slot, static addresses, nothing
# published, no container on a network with egress, every container named m5f<SLOT>-* (teardown.sh). Nothing is built.
#   [SLOT=n] run.sh ITEM RUN    ITEM: see the case below; RUN a name (1, 2); writes logs/ITEM-RUN.txt beside this file.
#   Runs in different slots (0 to 9) can go in parallel.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
CONSUL_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
PROBE_IMAGE=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d # 3.15-slim
SLOT=${SLOT:-0}
NET=unsu_m5f$SLOT P=10.89.22$SLOT C=m5f$SLOT
ITEM=$1
RUN=${2:-1}

# the range must be free: stop if another network than ours holds it
if podman network ls --format '{{.Name}}' | grep -vx "$NET" |
    while read -r n; do podman network inspect "$n" --format '{{range .Subnets}}{{.Subnet}} {{end}}'; done |
    grep -qw "$P.0/24"; then
    echo "run.sh: $P.0/24 is taken by another podman network" >&2
    exit 2
fi
cleanup() {
    sh "$HERE/teardown.sh" "$SLOT" >/dev/null 2>&1 || true
    [ -z "${TLS:-}" ] || rm -rf "$TLS"
}
trap cleanup EXIT
cleanup
podman network create --internal --subnet "$P.0/24" "$NET" >/dev/null

agent() { # N ARGS...: a server s<N> at .1<N>
    local n=$1
    shift
    podman run -d --name "$C-s$n" --network "$NET" --ip "$P.1$n" -v "$HERE/conf:/m5f:ro,z" ${TLS:+-v "$TLS:/tls:ro,z"} "$CONSUL_IMAGE" agent \
        -config-file=/m5f/common.hcl -bind="$P.1$n" -node="server-$n" -node-id="00000000-0000-4000-8000-00000000000$n" \
        "$@" >/dev/null
}
ready() { # N: until s<N> knows a leader
    for _ in $(seq 1 60); do
        podman exec "$C-s$1" consul operator raft list-peers 2>/dev/null | grep -q leader && break
        sleep 1
    done
    sleep 3
}
solo() { # ARGS...: one server that leads itself
    agent 1 -bootstrap-expect=1 "$@"
    ready 1
}
certs() { # a throwaway CA, a server certificate for each address and a client certificate, in the temporary $TLS
    TLS=$(mktemp -d)
    chmod 755 "$TLS"
    podman run --rm --network none -v "$TLS:/tls:z" -w /tls --user 0 --entrypoint /bin/sh "$CONSUL_IMAGE" -c "
        consul tls ca create && consul tls cert create -server -dc unsu-ref -additional-ipaddress $P.11 && consul tls cert create -client -dc unsu-ref &&
        mv consul-agent-ca.pem ca.pem && mv unsu-ref-server-consul-0.pem server.pem && mv unsu-ref-server-consul-0-key.pem server-key.pem &&
        mv unsu-ref-client-consul-0.pem client.pem && mv unsu-ref-client-consul-0-key.pem client-key.pem && chmod 644 *" >/dev/null
}
probe() { # ITEM ARGS...
    podman run --rm --name "$C-probe" --network "$NET" --ip "$P.50" -e P="$P" \
        -v "$HERE/probe.py:/probe/probe.py:ro,z" -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
        -v "$HERE/conf:/m5f:ro,z" ${TLS:+-v "$TLS:/tls:ro,z"} --entrypoint python3 "$PROBE_IMAGE" -I /probe/probe.py "$@"
}

main() {
    echo "# item $ITEM, $CONSUL_IMAGE"
    case $ITEM in
        f4 | f13) solo; probe "$ITEM" ;;
        f19) solo; probe f19
            echo "== the ERROR lines of agent.http in the server's log, and whether the server still runs"
            podman logs "$C-s1" 2>&1 | grep "\[ERROR\] agent.http.*from=$P.50" | sed 's/^[^ ]* //; s/:[0-9]* error/ error/' | cut -c1-200
            podman inspect "$C-s1" --format '{{.State.Status}}' ;;
        f5) certs; solo -config-file=/m5f/https.hcl; probe f5 "${LIMIT:-1000}" ;;
        f13-nofilter) solo -hcl 'disable_http_unprintable_char_filter = true'; probe f13 ;;
        *) echo "unknown item" >&2; exit 2 ;;
    esac
}
main 2>&1 | sed "s/${P//./\\.}\./10.89.22x./g" | tee "$HERE/logs/$ITEM-$RUN.txt"
