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
NET=unsu_m5f$SLOT P=10.89.22$SLOT PB=10.89.21$SLOT C=m5f$SLOT
ITEM=$1
RUN=${2:-1}

# the range must be free: stop if another network than ours holds it
if podman network ls --format '{{.Name}}' | grep -vxE "${NET}b?" |
    while read -r n; do podman network inspect "$n" --format '{{range .Subnets}}{{.Subnet}} {{end}}'; done |
    grep -qwE "($P|$PB).0/24"; then
    echo "run.sh: $P.0/24 or $PB.0/24 is taken by another podman network" >&2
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
    podman run -d --memory 1g --name "$C-s$n" --network "$NET" --ip "$P.1$n" -v "$HERE/conf:/m5f:ro,z" ${TLS:+-v "$TLS:/tls:ro,z"} "$CONSUL_IMAGE" agent \
        -config-file=/m5f/common.hcl -bind="$P.1$n" -node="server-$n" -node-id="00000000-0000-4000-8000-00000000000$n" \
        "$@" >/dev/null
}
cleanup_agents() { for n in 1 2 3; do podman rm -f -v -t 0 "$C-s$n" >/dev/null 2>&1 || true; done; }
ready() { # N: until s<N> knows a leader
    for _ in $(seq 1 60); do
        podman exec "$C-s$1" consul operator raft list-peers 2>/dev/null | grep leader >/dev/null && break
        sleep 1
    done
    sleep 3
}
solo() { # ARGS...: one server that leads itself
    agent 1 -bootstrap-expect=1 "$@"
    ready 1
}
cluster() { # ARGS...: s1 to s3 as one cluster
    for n in 1 2 3; do agent "$n" -bootstrap-expect=3 -retry-join="$P.11" -retry-join="$P.12" -retry-join="$P.13" "$@"; done
    ready 1
    sleep 5
}
start() { # N ARGS...: s<N> as a cluster of its own; says whether it came up, else its exit code and last lines
    local n=$1
    shift
    echo "=== start $*"
    podman rm -f -v -t 0 "$C-s$n" >/dev/null 2>&1 || true
    agent "$n" -bootstrap-expect=1 "$@"
    UP=0
    for _ in $(seq 1 60); do
        if [ "$(podman inspect "$C-s$n" --format '{{.State.Running}}')" != true ]; then
            echo "    exit code $(podman inspect "$C-s$n" --format '{{.State.ExitCode}}')"
            podman logs "$C-s$n" 2>&1 | grep -v '^$' | sed 's/^20[^ ]* //' | tail -3 | sed 's/^/    /'
            return 0
        fi
        podman logs "$C-s$n" 2>&1 | grep 'New leader elected' >/dev/null && break # not -q: SIGPIPE and pipefail
        sleep 1
    done
    UP=1
    sleep 1
    podman logs "$C-s$n" 2>&1 | grep -E 'Starting server|Client Addr|HTTP:' | sed 's/^20[^ ]* //; s/^ */    /'
}
certs() { # a throwaway CA, a server certificate for each address and a client certificate, in the temporary $TLS
    TLS=$(mktemp -d)
    chmod 755 "$TLS"
    podman run --rm --network none -v "$TLS:/tls:z" -w /tls --user 0 --entrypoint /bin/sh "$CONSUL_IMAGE" -c "
        consul tls ca create && consul tls cert create -server -dc unsu-ref -additional-ipaddress $P.11 && consul tls cert create -client -dc unsu-ref &&
        mv consul-agent-ca.pem ca.pem && mv unsu-ref-server-consul-0.pem server.pem && mv unsu-ref-server-consul-0-key.pem server-key.pem &&
        mv unsu-ref-client-consul-0.pem client.pem && mv unsu-ref-client-consul-0-key.pem client-key.pem && mkdir other && cd other && consul tls ca create && consul tls cert create -client -dc unsu-ref && mv unsu-ref-client-consul-0.pem ../other.pem && mv unsu-ref-client-consul-0-key.pem ../other-key.pem && cd .. && rm -r other && chmod 644 *" >/dev/null
}
probe() { # ITEM ARGS...
    podman run --rm --memory 512m --name "$C-probe" --network "$NET" --ip "$P.50" -e P="$P" \
        -v "$HERE/probe.py:/probe/probe.py:ro,z" -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
        -v "$ROOT/fixtures/wire/gossip/consul-2.1.1-wire/gossiplib.py:/probe/gossiplib.py:ro,z" -v "$HERE/conf:/m5f:ro,z" ${TLS:+-v "$TLS:/tls:ro,z"} --entrypoint python3 "$PROBE_IMAGE" -W ignore -I /probe/probe.py "$@" || echo "!!! the probe failed"
}

f7() {
    certs
    start 1 -hcl 'ports { https = 8501 }'
    probe f7-nocert
    start 1 -hcl 'ports { https = 8501 } tls { https { cert_file = "/tls/server.pem" } }'
    probe f7-nocert
    start 1 -hcl 'ports { https = 8501 } tls { https { key_file = "/tls/server-key.pem" } }'
    start 1 -hcl 'ports { https = 8501 } tls { https { cert_file = "/tls/none.pem", key_file = "/tls/none.pem" } }'
    start 1 -hcl 'ports { https = 8501 } tls { https { cert_file = "/tls/server.pem", key_file = "/tls/client-key.pem" } }'
    start 1 -hcl 'ports { https = 8501 } tls { https { cert_file = "/tls/server.pem", key_file = "/tls/server-key.pem", verify_incoming = true } }'
    start 1 -hcl 'ports { https = 8500 }' -config-file=/m5f/https.hcl
    start 1 -hcl 'tls { https { cert_file = "/tls/server.pem", key_file = "/tls/server-key.pem" } }'
    start 1 -config-file=/m5f/https.hcl
    probe f7
    start 1 -config-file=/m5f/https.hcl -hcl 'tls { https { verify_incoming = true } }'
    probe f7-client
    start 1 -config-file=/m5f/https.hcl -hcl 'verify_incoming_https = true'
    probe f7-client
    start 1 -config-file=/m5f/https.hcl -hcl 'tls { defaults { verify_incoming = true } }'
    start 1 -hcl 'ports { https = 8501 } tls { defaults { ca_file = "/tls/ca.pem", cert_file = "/tls/server.pem", key_file = "/tls/server-key.pem", verify_incoming = true } }'
    [ "$UP" = 0 ] || probe f7-client
    start 1 -config-file=/m5f/https.hcl -hcl 'limits { https_handshake_timeout = "2s" }'
    probe f7-handshake
    start 1 -config-file=/m5f/https.hcl -hcl 'tls { https { tls_min_version = "TLSv1_3" } }'
    probe f7-versions
}
f10() {
    start 1
    probe f10-browser
    for v in '["192.0.2.0/24"]' '"192.0.2.0/24"' '["192.0.2.1"]' '["x"]' '[]' "[\"$P.0/24\"]" "[\"192.0.2.0/24\", \"$P.50/32\"]" '["127.0.0.0/8"]'; do
        start 1 -hcl "http_config { allow_write_http_from = $v }"
        [ "$UP" = 0 ] || probe f10-write short
    done
    start 1 -hcl 'allow_write_http_from = ["192.0.2.0/24"]'
    start 1 -allow-write-http-from=192.0.2.0/24
    probe f10-write
    echo "== the same from 127.0.0.1 inside the server's container"
    podman exec "$C-s1" curl -si -X PUT -d v http://127.0.0.1:8500/v1/kv/a | grep -v '^Date' | sed 's/^/    /'
    start 1 -allow-write-http-from=192.0.2.0/24 -allow-write-http-from="$P.0/24"
    probe f10-write short
}
f16() { # HCL: SIGTERM to s1, which leads a cluster of three, with requests open
    echo "=== $1"
    cluster -hcl "$1"
    probe lead1
    local at
    at=$(($(date +%s) + 12))
    probe f16 "$at" 25 &
    sleep $((at - $(date +%s) - 1))
    while [ "$(date +%s)" -lt "$at" ]; do :; done
    podman kill --signal TERM "$C-s1" >/dev/null
    wait $!
    echo "  exit code $(podman inspect "$C-s1" --format '{{.State.ExitCode}}'); its log, seconds after the signal was caught"
    podman logs "$C-s1" 2>&1 | python3 -I -c '
import datetime, re, sys
t0 = None
for line in sys.stdin:
    m = re.match(r"(20\S+)Z (.*)", line)
    if not m:
        continue
    t = datetime.datetime.fromisoformat(m[1])
    if "Caught: signal" in m[2]:
        t0 = t
    if t0 and re.search("Caught|Graceful|Requesting|shutting down server|starting leave|EventMemberLeave|drain|shutdown complete|Stopping.*protocol=http|Failed to stop|Endpoints|Exit code", m[2]):
        print(f"    +{(t - t0).total_seconds():5.1f} s {m[2][:200]}")
'
    cleanup_agents
}
w21() { # null in the lists of http_config; the slot's network is inside 10.0.0.0/8, 127.0.0.1 is outside
    TLS=$(mktemp -d) # start mounts it
    chmod 755 "$TLS"
    w21_case json '{"http_config": {}}'
    for v in null '[null]' '["10.0.0.0/8", null]' '[null, "10.0.0.0/8"]' '["10.0.0.0/8"]' '[]' '[""]'; do w21_case json "{\"http_config\": {\"allow_write_http_from\": $v}}"; done
    for v in null '[null]' '["/v1/kv/", null]' '["/v1/kv/"]' '[]' '[""]'; do w21_case json "{\"http_config\": {\"block_endpoints\": $v}}"; done
    for v in null '[null]' '["192.0.2.1", null]' '[""]'; do w21_case json "{\"retry_join\": $v}"; done
    w21_case json '{"http_config": null}'
    for v in null '[null]' '["10.0.0.0/8", null]'; do w21_case hcl "http_config { allow_write_http_from = $v }"; done
    for v in null '[null]' '["/v1/kv/", null]'; do w21_case hcl "http_config { block_endpoints = $v }"; done
    for v in 'retry_join = null' 'retry_join = [null]' 'http_config = null'; do w21_case hcl "$v"; done
}
w21_case() { # EXT TEXT: a server with this file; then what a client can do
    echo "=== c.$1: $2"
    printf '%s\n' "$2" >"$TLS/c.$1"
    chmod 644 "$TLS/c.$1"
    start 1 -config-file="/tls/c.$1"
    [ "$UP" = 1 ] || return 0
    for r in "PUT 127.0.0.1 /v1/kv/a" "PUT $P.11 /v1/kv/a" "GET 127.0.0.1 /v1/kv/a?raw" "GET 127.0.0.1 /v1/status/leader"; do
        read -r m h p <<<"$r"
        d=()
        [ "$m" = GET ] || d=(-d v)
        echo "    $m $p from $h: $(podman exec "$C-s1" curl -s -X "$m" -w ' %{http_code}' "${d[@]}" "http://$h:8500$p")"
    done
    podman exec "$C-s1" curl -s http://127.0.0.1:8500/v1/agent/self | python3 -Ic '
import json, sys
t = sys.stdin.read()
c = json.loads(t)["DebugConfig"] if t[:1] == "{" else {}
print("    DebugConfig:", json.dumps({k: c[k] for k in ("AllowWriteHTTPFrom", "HTTPBlockEndpoints", "RetryJoinLAN") if k in c}) if c else t)'
    podman logs "$C-s1" 2>&1 | grep -iE 'retry_join|join.*lan|http_config' | sed 's/^20[^ ]* //; s/^/    log: /' | cut -c1-300 | sort -u | head -8 || true
}
w23_dead() { # autopilot with dead followers, then a server without a leader
    local n
    cluster
    probe w23-lead 1
    echo "==== 10. three servers, CleanupDeadServers false"
    probe w23-health "all alive" 5 false
    podman kill "$C-s3" >/dev/null
    probe w23-health "s3 killed" 30
    podman start "$C-s3" >/dev/null
    probe w23-health "s3 started again" 30
    echo "==== 5. two of three servers killed"
    podman kill "$C-s2" "$C-s3" >/dev/null
    probe w23-noleader leader
    podman start "$C-s2" "$C-s3" >/dev/null
    probe w23-lead 2
    podman kill "$C-s2" "$C-s3" >/dev/null
    probe w23-noleader follower
    podman start "$C-s2" "$C-s3" >/dev/null
    probe w23-lead 1
    echo "==== 10. five servers, CleanupDeadServers false"
    for n in 4 5; do agent "$n" -retry-join="$P.11"; done
    sleep 25
    probe w23-health "all alive" 5
    podman kill "$C-s5" >/dev/null
    probe w23-health "s5 killed" 30
    podman kill "$C-s4" >/dev/null
    probe w23-health "s4 killed too" 30
    echo "== CleanupDeadServers true, the same servers"
    probe w23-health "s4 and s5 dead" 60 true
}
w22() { # node_meta and tagged_addresses of the agent's own configuration
    TLS=$(mktemp -d)
    chmod 755 "$TLS"
    python3 -I "$HERE/conf/w22-cases.py" "$TLS"
    local d
    for d in "$TLS"/s-*; do w22_case "$d" server-1 agent 1 -bootstrap-expect=1; done
    cleanup_agents
    solo
    for d in "$TLS"/c-*; do w22_case "$d" "client-${d##*-}" w22_client "client-${d##*-}"; done
    echo "=== PUT /v1/catalog/register: a node with 65 pairs, the first value of 513 bytes"
    podman exec "$C-s1" curl -s -w ' %{http_code}\n' -X PUT -d @/tls/register.json http://127.0.0.1:8500/v1/catalog/register
    podman exec "$C-s1" curl -s http://127.0.0.1:8500/v1/catalog/node/ext | python3 -I "$HERE/conf/w22-cases.py" node
}
w22_client() { # NODE ARGS...: a client agent of s1; each with a name of its own, since s1 keeps the nodes
    local node=$1
    shift
    podman run -d --name "$C-client" --network "$NET" --ip "$P.31" -v "$TLS:/tls:ro,z" "$CONSUL_IMAGE" agent -datacenter=unsu-ref -data-dir=/consul/data -bind="$P.31" -client=0.0.0.0 -node="$node" \
        -retry-join="$P.11" -hcl 'disable_update_check = true' "$@" >/dev/null
}
w22_case() { # DIR NODE COMMAND...: an agent with the c.json and the flags of DIR; its exit, or its node in the catalog
    local d=$1 node=$2 c="$C-s1" a=() out
    shift 2
    [ "$node" = server-1 ] || c="$C-client"
    mapfile -t a <"$d/flags"
    [ ! -e "$d/c.json" ] || a+=("-config-file=/tls/${d##*/}/c.json")
    echo "=== $node, $(cat "$d/title")"
    podman rm -f -v -t 0 "$c" >/dev/null 2>&1 || true
    "$@" "${a[@]}"
    for _ in $(seq 1 60); do
        if [ "$(podman inspect "$c" --format '{{.State.Running}}')" != true ]; then
            echo "    exit code $(podman inspect "$c" --format '{{.State.ExitCode}}'), the whole output:"
            podman logs "$c" 2>&1 | python3 -I "$HERE/conf/w22-cases.py" text
            return 0
        fi
        out=$(podman exec "$C-s1" curl -s "http://127.0.0.1:8500/v1/catalog/node/$node" 2>/dev/null || true)
        [[ $out != *consul-network-segment* ]] || break # the agent's own sync has been there
        sleep 1
    done
    python3 -I "$HERE/conf/w22-cases.py" node "$d/c.json" <<<"$out"
    podman logs "$c" 2>&1 | grep -E 'WARN|ERROR' | grep -iE 'meta|tagged|sync|address' | grep -vE 'No cluster leader|No known Consul servers' | sed 's/^20[^ ]* //; s/^/log: /' | python3 -I "$HERE/conf/w22-cases.py" text || true
}
f20() {
    echo "== consul validate: http_config { KEY = VALUE }"
    podman run --rm --network none -v "$HERE/conf:/m5f:ro,z" --entrypoint /bin/sh "$CONSUL_IMAGE" /m5f/f20-validate.sh
    start 1 -hcl 'http_config { response_headers { "X-Own" = "1", "x-lower" = "2", "Vary" = "own", "Content-Type" = "own/type", "X-Consul-Index" = "own", "X-Empty" = "", "Access-Control-Allow-Origin" = "*" } block_endpoints = ["/v1/agent/self"] }'
    probe f20-headers
    start 1 -hcl 'http_config { response_headers { "bad name" = "1" } }'
    probe f20-one
    start 1 -hcl 'http_config { response_headers { "X-Bad" = "a\nX-Injected: b" } }'
    probe f20-one
    start 1 -hcl 'http_config { response_headers { "X-List" = ["a", "b"] } }'
    start 1 -hcl 'http_config { max_header_bytes = 1000 }'
    probe f20-headersize
    start 1
    probe f20-headersize
    start 1 -hcl 'http_config { use_cache = false }'
    probe f20-cache
    start 1 -hcl 'http_config { read_timeout = "2s", read_header_timeout = "1s", write_timeout = "3s", idle_timeout = "10s" }'
    probe f20-timeouts
    for v in "client_addr = \"$P.11 127.0.0.1\"" "client_addr = \"$P.11,127.0.0.1\"" "client_addr = \"  $P.11   127.0.0.1 \"" "addresses { http = \"$P.11 127.0.0.1\" }" "addresses { http = \"127.0.0.1\" }" \
        'addresses { http = "" }' 'addresses { http = "x" }' "addresses { http = \"$P.11 $P.11\" }" 'addresses { http = "192.0.2.9" }' 'addresses { http = "unix:///consul/data/http.sock" }' 'addresses { http = "/consul/data/http.sock" }' \
        "addresses { http = \"$P.11 unix:///consul/data/http.sock\" }" 'addresses { http = "[::]" }' 'addresses { http = "::" }' 'client_addr = "0.0.0.0 ::"' 'client_addr = ""' 'client_addr = "{{ GetInterfaceIP \"eth0\" }}"' \
        'ports { http = -1 }' 'ports { http = 0 }' 'ports { http = 70000 }' 'ports { http = 8600 }' 'ports { https = 0 }' 'ports { https = -1 }'; do
        start 1 -hcl "$v"
        [ "$(podman inspect "$C-s1" --format '{{.State.Running}}')" = true ] || continue
        echo "    listening TCP sockets: $(podman exec "$C-s1" netstat -lnt | sed -n 's/^tcp *[0-9]* *[0-9]* *\([^ ]*\) .*/\1/p' | grep -Ev ':(8300|8301|8302|8503)$' | sort | tr '\n' ' ')"
        podman exec "$C-s1" sh -c 'ls -l /consul/data/http.sock 2>/dev/null && curl -s --unix-socket /consul/data/http.sock http://x/v1/status/leader' | sed 's/^/    /' || true
    done
}

f17() {
    solo
    echo "== a request header that stalls, on 0x04"
    probe f17-header
    echo "== its log"
    podman logs "$C-s1" 2>&1 | grep -E 'agent.server.*(rpc|RPC)' | sed "s/^[^ ]* //; s/from=$P.50:[0-9]*/from=PROBE/" | sort | uniq -c | cut -c1-250
    podman network create --internal --subnet "$PB.0/24" "${NET}b" >/dev/null
    two() { # LABEL HCL: s1 and s2, each with an address in both networks; A = 10.89.22x.1N, B = 10.89.21x.1N
        echo "== s1 and s2 with $1 (A in the first network, B in the second)" | sed "s/$PB\./B./g; s/$P\./A./g"
        cleanup_agents
        for n in 1 2; do
            podman run -d --name "$C-s$n" --network "$NET:ip=$P.1$n" --network "${NET}b:ip=$PB.1$n" -v "$HERE/conf:/m5f:ro,z" "$CONSUL_IMAGE" agent -config-file=/m5f/common.hcl \
                -node="server-$n" -node-id="00000000-0000-4000-8000-00000000000$n" -bootstrap-expect=2 -hcl "${2//@/1$n}" >/dev/null
        done
        for _ in $(seq 1 25); do
            podman logs "$C-s1" "$C-s2" 2>&1 | grep 'New leader elected' >/dev/null && break
            sleep 1
        done
        sleep 6
        podman logs "$C-s1" 2>&1 | grep -E '^==>|Cluster Addr' | grep -vE 'Starting|Log data' | sed 's/^/  s1 /'
        if [ "$(podman inspect "$C-s1" --format '{{.State.Running}}')" != true ]; then return; fi
        podman exec "$C-s1" curl -s http://127.0.0.1:8500/v1/agent/self | python3 -I -c '
import json, sys
c = json.load(sys.stdin)
print("  s1 DebugConfig", {k: v for k, v in c["DebugConfig"].items() if k in ("AdvertiseAddrLAN", "AdvertiseAddrWAN", "BindAddr", "RPCAdvertiseAddr", "RPCBindAddr", "SerfAdvertiseAddrLAN", "SerfAdvertiseAddrWAN", "SerfBindAddrLAN", "SerfBindAddrWAN")})
print("  s1 Member Addr", c["Member"]["Addr"], "Port", c["Member"]["Port"], {k: v for k, v in c["Member"]["Tags"].items() if "addr" in k or k in ("port", "id")}, "Coord" in c)'
        echo "  s1 listens on: $(podman exec "$C-s1" netstat -lntu | sed -n 's/^\([tu][^ ]*\) *[0-9]* *[0-9]* *\([^ ]*:830[0-2]\) .*/\1 \2/p' | sort | tr '\n' ',')"
        podman exec "$C-s1" consul members | sed 's/  */ /g; s/^/  /'
        podman exec "$C-s1" consul members -wan | sed 's/  */ /g; s/^/  wan: /'
        { podman exec "$C-s1" consul operator raft list-peers 2>&1 || true; } | sed 's/  */ /g; s/[0-9]* commits/N commits/; s/^/  /'
        podman exec "$C-s1" curl -s http://127.0.0.1:8500/v1/catalog/nodes | python3 -I -c 'import json, sys
t = sys.stdin.read()
if not t.startswith("["): print("  catalog:", t)
for n in json.loads(t) if t.startswith("[") else []: print("  catalog", n["Node"], n["Address"], n["TaggedAddresses"])'
    }
    two 'bind_addr A, serf_lan B' "bind_addr = \"$P.@\", serf_lan = \"$PB.@\", retry_join = [\"$PB.11\", \"$PB.12\"]"
    two 'bind_addr A, serf_lan B, joined at A' "bind_addr = \"$P.@\", serf_lan = \"$PB.@\", retry_join = [\"$P.11\", \"$P.12\"]"
    two 'bind_addr A, advertise_addr B, serf_lan B' "bind_addr = \"$P.@\", advertise_addr = \"$PB.@\", serf_lan = \"$PB.@\", retry_join = [\"$PB.11\", \"$PB.12\"]"
    two 'bind_addr A, serf_lan 0.0.0.0' "bind_addr = \"$P.@\", serf_lan = \"0.0.0.0\", retry_join = [\"$P.11\", \"$P.12\"]"
    two 'bind_addr 0.0.0.0, advertise_addr A, serf_lan B' "bind_addr = \"0.0.0.0\", advertise_addr = \"$P.@\", serf_lan = \"$PB.@\", retry_join = [\"$PB.11\", \"$PB.12\"]"
    two 'bind_addr A, serf_wan B' "bind_addr = \"$P.@\", serf_wan = \"$PB.@\", retry_join = [\"$P.11\", \"$P.12\"]"
}
f18() { # UNSU_BIN: a built unsu binary; nothing is built here
    local img
    img=$(sed -n 's/^ *image: \(ghcr.io\/kiyome-project\/kiyome-dev@[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
    echo "unsu: $(podman run --rm --network none -v "${UNSU_BIN:?}:/unsu:ro,z" --entrypoint /unsu "$img" version 2>&1 | head -2 | tr '\n' ' ')"
    for v in false true; do
        echo "=== one unsu server and a 2.1.1 client agent with use_streaming_backend = $v"
        podman rm -f -v -t 0 "$C-s1" "$C-client" >/dev/null 2>&1 || true
        podman run -d --name "$C-s1" --network "$NET" --ip "$P.11" -v "$UNSU_BIN:/unsu:ro,z" --entrypoint /unsu "$img" agent -server -bootstrap-expect=1 -datacenter=unsu-ref -data-dir=/tmp/data \
            -bind="$P.11" -node=server-1 -node-id=00000000-0000-4000-8000-000000000001 >/dev/null
        podman run -d --name "$C-client" --network "$NET" --ip "$P.31" "$CONSUL_IMAGE" agent -datacenter=unsu-ref -data-dir=/consul/data -bind="$P.31" -client=0.0.0.0 -node=client-1 \
            -node-id=00000000-0000-4000-8000-000000000004 -retry-join="$P.11" -hcl "disable_update_check = true, use_streaming_backend = $v" >/dev/null
        for _ in $(seq 1 40); do
            podman exec "$C-client" curl -s http://127.0.0.1:8500/v1/status/leader | grep 8300 >/dev/null && break
            sleep 1
        done
        sleep 3
        probe f18 "$v"
        echo "  the client agent's WARN and ERROR lines:"
        podman logs "$C-client" 2>&1 | grep -E 'WARN|ERROR' | sed 's/^20[^ ]* //; s/from=[0-9.:]*/from=PROBE/' | sort | uniq -c | sort -rn | cut -c1-260 | head -15
    done
}
tapped() { # s1 leads, s2 follows; a tap at s1 reads what others send to its port 8300
    solo
    podman run -d --name "$C-tap" --network "container:$C-s1" --cap-add NET_RAW -v "$HERE/tap.py:/probe/tap.py:ro,z" -v "$ROOT/fixtures/wire/rpc-port/rpc_probe.py:/probe/rpc_probe.py:ro,z" \
        --entrypoint python3 "$PROBE_IMAGE" -I /probe/tap.py >/dev/null
    until podman logs "$C-tap" 2>&1 | grep 'tap ready' >/dev/null; do sleep 1; done
    agent 2 -retry-join="$P.11"
    ready 2
}
w16() { # with a client agent
    tapped
    podman run -d --name "$C-client" --network "$NET" --ip "$P.31" "$CONSUL_IMAGE" agent -datacenter=unsu-ref -data-dir=/consul/data -bind="$P.31" -client=0.0.0.0 -node=client-1 \
        -node-id=00000000-0000-4000-8000-000000000004 -retry-join="$P.11" -hcl 'disable_update_check = true' >/dev/null
    for _ in $(seq 1 40); do
        podman exec "$C-client" curl -s http://127.0.0.1:8500/v1/status/leader | grep 8300 >/dev/null && break
        sleep 1
    done
    sleep 5
    probe w16
    echo "== 5. every Catalog.Register with a service that s1 received from the two agents: how often; only fields that hold something, but Port and Ports as sent"
    podman logs "$C-tap" 2>&1 | grep -vE "tap ready|^from $P.50:" | sort | uniq -c
    [ "$(podman inspect "$C-tap" --format '{{.State.Running}}')" = true ] || echo "!!! the tap failed"
    for n in client s2 s1; do
        echo "== 6. WARN and ERROR lines of $n"
        podman logs "$C-$n" 2>&1 | grep -E 'WARN|ERROR' | grep -iE 'sync|register|port|service' | grep -v 'agent.http: Request error: method=GET' | sed 's/^20[^ ]* //; s/from=[0-9.:]*/from=PROBE/' | sort | uniq -c | cut -c1-300 || true
    done
}

main() {
    echo "# item $ITEM, $CONSUL_IMAGE"
    case $ITEM in
        f4 | f13 | f11 | f9 | f12 | f14 | f15) solo; probe "$ITEM" ;;
        f19) solo; probe f19
            echo "== the ERROR lines of agent.http in the server's log, and whether the server still runs"
            podman logs "$C-s1" 2>&1 | grep "\[ERROR\] agent.http.*from=$P.50" | sed 's/^[^ ]* //; s/:[0-9]* error/ error/' | cut -c1-200
            podman inspect "$C-s1" --format '{{.State.Status}}' ;;
        f2 | f3 | f3-headers | f11-stale) cluster; probe "$ITEM" ;;
        f6) certs; solo -config-file=/m5f/https.hcl; probe f6 ;;
        f6-limit)
            for v in 0 -1 3; do
                start 1 -hcl "limits { http_max_conns_per_client = $v }"
                [ "$UP" = 0 ] || probe f6-limit
            done ;;
        f11-discovery-1ns) cluster -hcl 'discovery_max_stale = "1ns"'; probe f11-discovery ;;
        f11-discovery) cluster -hcl 'discovery_max_stale = "10s"'; probe f11-discovery
            cleanup_agents
            for v in 'discovery_max_stale = 10' 'discovery_max_stale = "x"' 'discovery_max_stale = "-1s"' 'dns_config { discovery_max_stale = "10s" }' 'http_config { discovery_max_stale = "10s" }'; do start 1 -hcl "$v"; done ;;
        f17) f17 ;;
        f17-split) solo; probe f17-split ;;
        reads) solo; for i in filter dc cache checkid; do echo "=== $i"; probe "reads-$i"; done ;;
        w11)
            solo -hcl 'http_config { block_endpoints = ["/v1/kv/a", "/v1/nope", "/v1/kv/b/", "/v1/status/leader/", "v1/status/peers", "/v1/kv/C", "/v1/kv/s%2Fx", "/v1/agent"] }'
            probe w11
            echo "=== the same with allow_write_http_from = [\"127.0.0.1/32\"]"
            start 1 -hcl 'http_config { allow_write_http_from = ["127.0.0.1/32"] block_endpoints = ["/v1/kv/a", "/v1/nope", "/v1/kv/b/"] }'
            probe w11 ;;
        w[1-9] | w1[023457]) solo; probe "$ITEM" ;;
        w16) w16 ;;
        w21) w21 ;;
        w22) w22 ;;
        w23) cluster; probe w23 ;;
        w23-restore) cluster; probe w23-restore
            echo "== the servers"
            podman ps --filter "name=^$C-s" --format '{{.Names}} {{.State}}' | sort ;;
        w23-dead) w23_dead ;;
        w19)
            tapped
            probe w19
            echo "== 8. the Session of each Session.Apply that s1 received from s2; Name is the number of the body in 1 to 4"
            podman logs "$C-tap" 2>&1 | grep "^from $P.12:"
            [ "$(podman inspect "$C-tap" --format '{{.State.Running}}')" = true ] || echo "!!! the tap failed" ;;
        w20)
            tapped
            probe w20
            echo "== 6. the Session.Get and Session.Renew that s1 received from s2"
            podman logs "$C-tap" 2>&1 | grep "^from $P.12: Session\."
            [ "$(podman inspect "$C-tap" --format '{{.State.Running}}')" = true ] || echo "!!! the tap failed"
            for n in 1 2 3; do
                podman run -d --name "$C-client$n" --network "$NET" --ip "$P.3$n" "$CONSUL_IMAGE" agent -datacenter=unsu-ref -data-dir=/consul/data -bind="$P.3$n" -client=0.0.0.0 -node="client-$n" \
                    -retry-join="$P.11" -hcl 'disable_update_check = true' >/dev/null
            done
            probe w20-members 5 alive
            podman kill "$C-client3" >/dev/null
            probe w20-members 1 failed
            probe w20-leave ;;
        w18) solo; probe w18
            echo "== the lines of agent.http in the server's log for the requests with token="
            podman logs "$C-s1" 2>&1 | grep 'agent.http.*[Tt]oken' | sed "s/^[^ ]* //; s/from=$P.50:[0-9]*/from=PROBE/" ;;
        f18) f18 ;;
        f7) f7 ;;
        f7-verify)
            certs
            for v in 'verify_incoming_https = true, tls { https { verify_incoming = false } }' 'verify_incoming_https = false, tls { https { verify_incoming = true } }' \
                'verify_incoming = true, tls { defaults { verify_incoming = false } }' 'verify_incoming = false, tls { defaults { verify_incoming = true } }' \
                'verify_incoming = true, tls { https { verify_incoming = false } }' 'tls { defaults { verify_incoming = true } https { verify_incoming = false } }'; do
                start 1 -hcl 'ports { https = 8501 } tls { defaults { ca_file = "/tls/ca.pem", cert_file = "/tls/server.pem", key_file = "/tls/server-key.pem" } }' -hcl "$v"
                podman logs "$C-s1" 2>&1 | grep -iE 'verify|deprecated' | sed 's/^20[^ ]* //; s/^/    /' | cut -c1-300 || true
                [ "$UP" = 0 ] || probe f7-client
            done ;;
        f20-more)
            for v in 'addresses { http = "[::1]" }' 'addresses { http = "::1" }' 'addresses { http = ["127.0.0.1"] }' "addresses { http = [\"127.0.0.1\", \"$P.11\"] }" 'addresses { http = [] }' 'client_addr = ["127.0.0.1"]' 'client_addr = ["0.0.0.0", "127.0.0.1"]' 'client_addr = "[::1]"'; do
                start 1 -hcl "$v"
                [ "$UP" = 0 ] || echo "    listening TCP sockets: $(podman exec "$C-s1" netstat -lnt | sed -n 's/^tcp *[0-9]* *[0-9]* *\([^ ]*\) .*/\1/p' | grep -Ev ':(8300|8301|8302|8503)$' | sort | tr '\n' ' ')"
            done
            for h in '"Content-Length" = "0"' '"Content-Length" = "5"' '"content-length" = "x"' '"Transfer-Encoding" = "chunked"' '"Connection" = "close"' '"Content-Encoding" = "gzip"' '"Date" = "never"'; do
                start 1 -hcl "http_config { response_headers { $h } }"
                [ "$UP" = 0 ] || probe f20-raw
            done ;;
        f8)
            solo
            probe f8
            start 1 -hcl 'limits { http_max_request_body_size = 1000, kv_max_value_size = 2000, txn_max_req_len = 3000 }'
            probe f8 1000 2000 3000
            start 1 -hcl 'limits { kv_max_value_size = 600000 }'
            probe f8 524288 600000
            start 1 -hcl 'limits { http_max_request_body_size = 0 }'
            [ "$UP" = 0 ] || probe f8 524288 1000000 ;;
        f10) f10 ;;
        f16) f16 'leave_on_terminate = false'; f16 'leave_on_terminate = true' ;;
        f20) f20 ;;
        f5) certs; solo -config-file=/m5f/https.hcl; probe f5 "${LIMIT:-1300}" ;;
        f13-nofilter) solo -hcl 'disable_http_unprintable_char_filter = true'; probe f13 ;;
        *) echo "unknown item" >&2; exit 2 ;;
    esac
}
main 2>&1 | sed -u "s/${P//./\\.}\./10.89.22x./g; s/${PB//./\\.}\./10.89.21x./g" | tee "$HERE/logs/$ITEM-$RUN.txt"
