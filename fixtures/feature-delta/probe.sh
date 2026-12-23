#!/usr/bin/env bash
# Black-box probe of Consul 2.1.1 CE surfaces for docs/protocol/feature-delta.md (OQ-07, CR-2):
# CLI command lists, edition errors of HTTP endpoints, agent flags and config keys.
#   fixtures/feature-delta/probe.sh   # writes fixtures/feature-delta/consul-2.1.1.txt
# Dev-mode agents with no network and no published ports; all are removed on exit.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT="$ROOT/fixtures/feature-delta/consul-2.1.1.txt"
IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
NAMES="unsu-delta-plain unsu-delta-acl unsu-delta-exp unsu-delta-nonvoting unsu-delta-limits"
TOKEN=00000000-0000-4000-8000-00000000abcd
# shellcheck disable=SC2086 # list of names
cleanup() {
    podman rm -f -v -t 0 $NAMES >/dev/null 2>&1 || true
    rm -f "$OUT.tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
cleanup

start() { # name, extra agent args...
    local name=$1
    shift
    podman run -d --name "$name" --network none "$IMAGE" agent -dev "$@" >/dev/null
}
start unsu-delta-plain
start unsu-delta-acl -hcl "acl { enabled = true
default_policy = \"deny\"
tokens { initial_management = \"$TOKEN\" } }"
start unsu-delta-exp -hcl 'experiments = ["resource-apis"]'
start unsu-delta-nonvoting -non-voting-server
start unsu-delta-limits -hcl 'limits { request_limits { mode = "enforcing" } }'
ready=
for _ in $(seq 1 60); do
    if podman exec unsu-delta-plain consul operator raft list-peers 2>/dev/null | grep -q leader &&
        podman exec unsu-delta-acl curl -sf -H "X-Consul-Token: $TOKEN" http://127.0.0.1:8500/v1/status/leader 2>/dev/null | grep -q 8300; then
        ready=1
        break
    fi
    sleep 1
done
[ -n "$ready" ] || { echo "agents not ready after 60 s" >&2; exit 1; }
sleep 5 # let the other agents finish start-up logging

# Prints "METHOD PATH -> status body" (body cut at 200 bytes); token from $T.
# shellcheck disable=SC2016 # expanded inside the agent container
http='h() { printf "%s %s -> " "$1" "$2"; curl -s -o /tmp/b -w "%{http_code}" -H "X-Consul-Token: ${T:-}" -X "$1" ${3:+--data "$3"} "http://127.0.0.1:8500$2"; printf " "; head -c 200 /tmp/b | tr "\n" " "; echo; }'
{
    echo "# Written by fixtures/feature-delta/probe.sh; image $IMAGE"
    echo "## plain dev agent: CLI"
    podman exec -i unsu-delta-plain sh -s <<'IN'
echo '$ consul --help'; consul --help 2>&1 | sed -n '/Available commands/,$p'
echo '$ consul connect --help'; consul connect --help 2>&1 | sed -n '/Subcommands/,$p'
echo '$ consul operator --help'; consul operator --help 2>&1 | sed -n '/Subcommands/,$p'
echo '$ consul agent -h (non-voting, read-replica, experiments)'; consul agent -h 2>&1 | grep -A1 -E '^ *-(non-voting-server|read-replica|experiments?)( |$)' || true
echo '$ command -v nft iptables ip6tables'; command -v nft iptables ip6tables || true
IN
    echo "## plain dev agent: HTTP"
    podman exec -i unsu-delta-plain sh -s <<IN
$http
h GET /api/
h GET /api/catalog/v2beta1/Service
h GET /v1/operator/features
h GET /v1/internal/rpc/methods
h GET /v1/connect/intentions
h POST /v1/connect/intentions '{"SourceName":"a","DestinationName":"b","Action":"allow"}'
h PUT '/v1/connect/intentions/exact?source=c&destination=d' '{"Action":"allow"}'
h PUT /v1/config '{"Kind":"sameness-group","Name":"sg"}'
h GET '/v1/health/service/consul?sg=x'
h PUT /v1/config '{"Kind":"rate-limit","Name":"r"}'
h GET /v1/namespaces
h GET /v1/partitions
h GET /v1/operator/license
h GET /v1/operator/usage
h PUT /v1/config '{"Kind":"inference-gateway","Name":"ig"}'
h PUT /v1/agent/service/register '{"Name":"mp","Ports":[{"Name":"http","Port":8080},{"Name":"admin","Port":8081}]}'
h PUT /v1/agent/service/register '{"Name":"mp","Ports":[{"Name":"http","Port":8080,"Default":true},{"Name":"admin","Port":8081}]}'
h GET /v1/agent/service/mp
h PUT /v1/agent/service/register '{"Name":"ai1","Port":8082,"AI":{"Role":"mcp-server"}}'
h GET /v1/agent/service/ai1
# Request body size: invalid JSON bodies of 400 KiB and 600 KiB.
head -c 409600 /dev/zero | tr '\000' a >/tmp/big400
head -c 614400 /dev/zero | tr '\000' a >/tmp/big600
h PUT /v1/config @/tmp/big400
h PUT /v1/config @/tmp/big600
IN
    echo "## plain dev agent: GET /v1/internal/rpc/methods, sorted"
    podman exec unsu-delta-plain sh -c 'curl -sf http://127.0.0.1:8500/v1/internal/rpc/methods | jq -r ".[]" | sort'
    echo "## plain dev agent: GET /v1/operator/features, name, stage, default and effective state"
    podman exec unsu-delta-plain sh -c 'curl -sf http://127.0.0.1:8500/v1/operator/features | jq -r ".[] | \"\(.Name) \(.Stage) DefaultEnabled=\(.DefaultEnabled) EffectiveEnabled=\(.EffectiveEnabled)\""'
    echo "## plain dev agent: GET /v1/operator/usage, ConnectServiceInstances keys"
    podman exec unsu-delta-plain sh -c 'curl -sf http://127.0.0.1:8500/v1/operator/usage | jq -c ".Usage[].ConnectServiceInstances | keys"'
    echo "## plain dev agent: GET /v1/agent/self, DebugConfig HTTP timeouts"
    podman exec unsu-delta-plain sh -c 'curl -sf http://127.0.0.1:8500/v1/agent/self | jq -c ".DebugConfig | {HTTPReadTimeout, HTTPReadHeaderTimeout, HTTPWriteTimeout, HTTPIdleTimeout}"'
    echo "## ACL dev agent: auth method types"
    podman exec -i -e T="$TOKEN" unsu-delta-acl sh -s <<IN
$http
h PUT /v1/acl/auth-method '{"Name":"o","Type":"oidc","Config":{"OIDCDiscoveryURL":"https://example.invalid","OIDCClientID":"x","OIDCClientSecret":"y","AllowedRedirectURIs":["http://localhost"]}}'
h PUT /v1/acl/auth-method '{"Name":"j","Type":"jwt","Config":{"JWTValidationPubKeys":["not-a-key"]}}'
IN
    echo "## experiments = [\"resource-apis\"]: registered resource endpoints"
    podman logs unsu-delta-exp 2>&1 | sed -n 's/.*Registered resource endpoint: endpoint=//p' | sort
    podman exec -i unsu-delta-exp sh -s <<IN
$http
h GET /api/demo/v2/artist
h GET /api/catalog/v2beta1/Service
IN
    echo "## -non-voting-server: warnings"
    podman logs unsu-delta-nonvoting 2>&1 | grep -E 'read_replica|non_voting' | sed 's/^[^ ]* /<time> /'
    echo "## limits.request_limits.mode = enforcing: warnings and errors at start-up"
    podman logs unsu-delta-limits 2>&1 | grep -E '\[(WARN|ERROR)\]' | grep -iE 'limit|config' | sed 's/^[^ ]* /<time> /' || echo '(none)'
    echo "## plain dev agent: resource controllers seen in the log"
    podman logs unsu-delta-plain 2>&1 | grep -oE 'managed_type=[A-Za-z0-9.]+' | sort -u || echo '(none)'
} >"$OUT.tmp"
mv "$OUT.tmp" "$OUT"
cat "$OUT"
