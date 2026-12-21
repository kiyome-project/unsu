#!/bin/sh
# Phase 1 capture workload, run inside the client agent container by `fixtures/wire/capture.sh phase1`.
# One HTTP call per route of docs/protocol/http-api.md section 6 (public API only). Each call is
# echoed with the status and the first bytes of the answer. Calls that need an ID read it from an
# earlier answer. A pause follows each group so the agent's own sync RPC (anti-entropy) does not
# interleave with the next group's calls more than it must.
set -eu
API=http://127.0.0.1:8500/v1
B=/tmp/body
req() { # method path [body]
    m=$1 p=$2
    if [ $# -gt 2 ]; then
        printf '$ %s %s  %s\n' "$m" "$p" "$3"
        c=$(curl -s -o "$B" -w '%{http_code}' -X "$m" -d "$3" "$API$p")
    else
        printf '$ %s %s\n' "$m" "$p"
        c=$(curl -s -o "$B" -w '%{http_code}' -X "$m" "$API$p")
    fi
    case $p in # host details stay out of the log
    /agent/self | /agent/host) printf -- '-> %s, %s bytes\n' "$c" "$(wc -c <"$B")" ;;
    *) printf -- '-> %s, %s bytes: %s\n' "$c" "$(wc -c <"$B")" "$(head -c 160 "$B" | tr '\n' ' ' | sed 's/[A-Za-z0-9]*$//')" ;;
    esac
}
field() { sed -n "s/.*\"$1\": *\"\\([^\"]*\\)\".*/\\1/p" "$B" | head -n 1; }
group() { echo; echo "## $1"; }
pause() { sleep "${1:-3}"; }

group status
req GET /status/leader
req GET /status/peers

group "agent (local routes; the agent syncs its registrations to the server)"
req GET /agent/self
req GET /agent/members
req GET '/agent/members?wan=1'
req GET /agent/host
req PUT /agent/service/register '{"ID":"web-1","Name":"web","Tags":["v1"],"Port":8080,"Meta":{"rack":"r1"},"Check":{"TTL":"60s","Status":"passing"}}'
pause
req GET /agent/services
req GET /agent/service/web-1
req GET /agent/checks
req GET /agent/health/service/id/web-1
req GET /agent/health/service/name/web
req PUT /agent/service/maintenance/web-1?enable=true'&'reason=capture
pause
req PUT /agent/service/maintenance/web-1?enable=false
pause
req PUT /agent/maintenance?enable=true'&'reason=capture
pause
req PUT /agent/maintenance?enable=false
pause
req PUT /agent/check/register '{"ID":"chk-1","Name":"capture check","TTL":"60s"}'
pause
req PUT /agent/check/pass/chk-1
pause
req PUT /agent/check/warn/chk-1
pause
req PUT /agent/check/fail/chk-1
pause
req PUT /agent/check/update/chk-1 '{"Status":"passing","Output":"ok"}'
pause
req PUT /agent/check/deregister/chk-1
pause

group catalog
req PUT /catalog/register '{"Node":"ext-1","Address":"192.0.2.10","NodeMeta":{"rack":"r1"},"Service":{"ID":"api-1","Service":"api","Tags":["v1"],"Port":9090},"Check":{"CheckID":"api-chk","Name":"api check","Status":"passing","ServiceID":"api-1"}}'
req PUT /catalog/register '{"Node":"ext-2","Address":"192.0.2.11","Service":{"ID":"api-2","Service":"api","Port":9091}}'
req GET /catalog/datacenters
req GET /catalog/nodes
req GET '/catalog/nodes?near=_agent&node-meta=rack:r1'
req GET /catalog/services
req GET '/catalog/services?index=1&wait=1s'
req GET '/catalog/nodes?stale'
req GET /catalog/service/api
req GET '/catalog/service/api?near=ext-1&node-meta=rack:r1'
req GET /catalog/node/ext-1
req GET /catalog/node-services/ext-1

group health
req GET /health/node/ext-1
req GET /health/checks/api
req GET /health/service/api
req GET '/health/service/api?near=ext-1&node-meta=rack:r1'
req GET /health/state/any
req GET /health/state/passing

group kv
req PUT /kv/p1/a v1
req GET /kv/p1/a
req GET '/kv/p1/?recurse'
req GET '/kv/p1/?keys'
req GET '/kv/p1/a?consistent'
req DELETE /kv/p1/a
req GET /kv/p1/missing

group session
req PUT /session/create '{"Name":"capture","TTL":"30s","Behavior":"release"}'
sid=$(field ID)
req PUT "/session/renew/$sid"
req GET "/session/info/$sid"
req GET /session/list
req GET /session/node/client-1
req PUT "/kv/p1/lock?acquire=$sid" held
req PUT "/session/destroy/$sid"
req PUT /session/renew/00000000-0000-4000-8000-000000000000
req DELETE /kv/p1/lock

group txn
req PUT /txn '[{"KV":{"Verb":"set","Key":"p1/txn","Value":"YQ=="}},{"KV":{"Verb":"get","Key":"p1/txn"}},{"KV":{"Verb":"delete","Key":"p1/txn"}}]'

group coordinate
pause 5
req GET /coordinate/datacenters
req GET /coordinate/nodes
req GET /coordinate/node/client-1
req PUT /coordinate/update '{"Node":"ext-1","Coord":{"Vec":[1,0,0,0,0,0,0,0],"Error":1.5,"Adjustment":0,"Height":0.0001}}'
pause 6
req GET /coordinate/node/ext-1

group "prepared query"
req POST /query '{"Name":"q1","Service":{"Service":"api","OnlyPassing":true,"Near":"_agent"},"DNS":{"TTL":"10s"}}'
qid=$(field ID)
req GET /query
req GET "/query/$qid"
req PUT "/query/$qid" '{"Name":"q1","Service":{"Service":"api"}}'
req GET /query/q1/execute
req GET "/query/$qid/execute?near=ext-1&limit=1"
req GET /query/q1/explain
req GET /query/00000000-0000-4000-8000-000000000000
req DELETE "/query/$qid"

group "operator (one server: the peer and leader routes get an error answer)"
req GET /operator/raft/configuration
req DELETE '/operator/raft/peer?id=00000000-0000-4000-8000-0000000000ff'
req DELETE '/operator/raft/peer?address=192.0.2.99:8300'
req POST '/operator/raft/transfer-leader?id=00000000-0000-4000-8000-0000000000ff'
req POST '/operator/raft/transfer-leader?id=00000000-0000-4000-8000-000000000001'
req POST /operator/raft/transfer-leader
req GET /operator/autopilot/configuration
cfg=$(cat "$B")
req PUT /operator/autopilot/configuration "$cfg"
req GET /operator/autopilot/health
req GET /operator/autopilot/state

group snapshot
printf '$ GET /snapshot (saved to /out/snapshot.snap)\n'
curl -sf -o /out/snapshot.snap "$API/snapshot"
printf '$ PUT /snapshot (restore from /out/snapshot.snap)\n'
curl -s -o /dev/null -w '-> %{http_code}\n' -X PUT --data-binary @/out/snapshot.snap "$API/snapshot"
pause 5

group cleanup
req PUT /catalog/deregister '{"Node":"ext-1"}'
req PUT /catalog/deregister '{"Node":"ext-2"}'
req PUT /agent/service/deregister/web-1
pause
