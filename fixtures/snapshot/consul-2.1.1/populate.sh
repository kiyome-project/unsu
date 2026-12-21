#!/bin/sh
# Builds a Phase 1 state on a FRESH Consul 2.1.1 reference cluster, records the HTTP state of
# that cluster (the SNAP-001 oracle), then saves a snapshot with GET /v1/snapshot.
#   fixtures/snapshot/consul-2.1.1/populate.sh [OUTDIR]
# Needs `./dev compose --profile reference up -d`, then devenv/reference/ready.sh; the cluster
# must be new (`down -v` first), or the oracle will carry state of earlier runs.
# Talks to the client agent through the loopback forwarder (BASE, default 127.0.0.1:8500).
# Writes OUTDIR/{snapshot.snap,oracle.raw.json,oracle.json} (OUTDIR defaults to this directory).
# Needs curl and jq on the host.
set -eu
BASE=${BASE:-http://127.0.0.1:8500}
OUT=${1:-$(cd "$(dirname "$0")" && pwd)}
put() { curl -sf -X PUT "$BASE$1" ${2:+--data-binary "$2"}; echo; }
post() { curl -sf -X POST "$BASE$1" --data-binary "$2"; echo; }

# --- Catalog: two external nodes (no agent behind them) with services and checks ---
put /v1/catalog/register '{"Node":"ext-1","ID":"00000000-0000-4000-8000-0000000000e1","Address":"10.99.0.1",
 "NodeMeta":{"rack":"r1","zone":"a"},"TaggedAddresses":{"lan":"10.99.0.1","wan":"192.0.2.1"},
 "Service":{"ID":"web-1","Service":"web","Tags":["v1","primary"],"Address":"10.99.0.1","Port":8080,
  "Meta":{"owner":"team-a"},"Weights":{"Passing":5,"Warning":1},"EnableTagOverride":true},
 "Checks":[{"CheckID":"disk","Name":"disk space","Status":"passing","Output":"ok","Notes":"node check"},
  {"CheckID":"web-http","Name":"web http","Status":"critical","Output":"HTTP 503","ServiceID":"web-1",
   "Definition":{"HTTP":"http://10.99.0.1:8080/health","Interval":"10s","Timeout":"2s"}}]}'
put /v1/catalog/register '{"Node":"ext-1","Address":"10.99.0.1",
 "Service":{"ID":"api-1","Service":"api","Tags":["v2"],"Port":9090,"Address":"10.99.0.1"}}'
put /v1/catalog/register '{"Node":"ext-2","ID":"00000000-0000-4000-8000-0000000000e2","Address":"10.99.0.2",
 "NodeMeta":{"rack":"r2"},
 "Service":{"ID":"web-2","Service":"web","Tags":["v2"],"Address":"10.99.0.2","Port":8080},
 "Checks":[{"CheckID":"web-tcp","Name":"web tcp","Status":"passing","Output":"tcp ok","ServiceID":"web-2"}]}'
put /v1/catalog/register '{"Node":"ext-2","Address":"10.99.0.2",
 "Service":{"ID":"db-1","Service":"db","Tags":["primary"],"Port":5432,"Address":"10.99.0.2"},
 "Checks":[{"CheckID":"db-lag","Name":"db lag","Status":"warning","Output":"lag 12s","ServiceID":"db-1"}]}'

# --- Coordinates for the external nodes (the four agents report their own) ---
put /v1/coordinate/update '{"Node":"ext-1","Segment":"","Coord":{"Vec":[0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8],"Error":0.5,"Adjustment":0.01,"Height":0.002}}'
put /v1/coordinate/update '{"Node":"ext-2","Segment":"","Coord":{"Vec":[0.8,0.7,0.6,0.5,0.4,0.3,0.2,0.1],"Error":0.4,"Adjustment":-0.01,"Height":0.003}}'

# --- Sessions: one holding two locks, one TTL session with behavior delete ---
S1=$(put /v1/session/create '{"Name":"holder","Node":"client-1","LockDelay":"20s","Behavior":"release","TTL":"0s"}' | jq -r .ID)
S2=$(put /v1/session/create '{"Name":"ttl-delete","Node":"server-1","LockDelay":"5s","Behavior":"delete","TTL":"3600s"}' | jq -r .ID)

# --- KV: plain, flags, empty and binary values, locks, then deletes (tombstones) ---
put /v1/kv/app/config/a 'alpha' >/dev/null
put '/v1/kv/app/config/b?flags=42' 'beta' >/dev/null
put /v1/kv/app/empty '' >/dev/null
printf '\000\377\n' | curl -sf -X PUT "$BASE/v1/kv/app/binary" --data-binary @- >/dev/null
put "/v1/kv/locks/leader?acquire=$S1" 'holder-1' >/dev/null
put "/v1/kv/locks/second?acquire=$S1&flags=7" 'holder-2' >/dev/null
put "/v1/kv/locks/ephemeral?acquire=$S2" 'ephemeral' >/dev/null
for k in tmp/x tmp/y tmp/z/1 tmp/z/2 gone; do put "/v1/kv/$k" 'v' >/dev/null; done
curl -sf -X DELETE "$BASE/v1/kv/tmp/x" >/dev/null
curl -sf -X DELETE "$BASE/v1/kv/gone" >/dev/null
curl -sf -X DELETE "$BASE/v1/kv/tmp/z/?recurse" >/dev/null

# --- Prepared queries: a plain one and a name-prefix template ---
post /v1/query '{"Name":"web-q","Service":{"Service":"web","Tags":["v2"],"OnlyPassing":true,
 "Near":"_agent","Failover":{"NearestN":2,"Datacenters":["dc9"]}},"DNS":{"TTL":"10s"}}' >/dev/null
post /v1/query '{"Name":"geo-","Template":{"Type":"name_prefix_match","Regexp":"^geo-(.*)$"},
 "Service":{"Service":"${name.suffix}","Tags":["${match(1)}"]},"DNS":{"TTL":"30s"}}' >/dev/null

# --- Autopilot: every field away from its default ---
put /v1/operator/autopilot/configuration '{"CleanupDeadServers":false,"LastContactThreshold":"300ms",
 "MaxTrailingLogs":500,"MinQuorum":2,"ServerStabilizationTime":"20s","RedundancyZoneTag":"az",
 "DisableUpgradeMigration":true,"UpgradeVersionTag":"build"}' >/dev/null

# Wait until the four agents' coordinates (batched every few seconds) and ours are all there.
n=0
until [ "$(curl -sf "$BASE/v1/coordinate/nodes" | jq length)" -ge 6 ]; do
    n=$((n + 1)); [ "$n" -le 60 ] || { echo "populate: coordinates missing" >&2; exit 1; }
    sleep 1
done

# --- The oracle: GET responses on the Phase 1 read routes ---
QID_WEB=$(curl -sf "$BASE/v1/query" | jq -r '.[] | select(.Name=="web-q").ID')
QID_GEO=$(curl -sf "$BASE/v1/query" | jq -r '.[] | select(.Name=="geo-").ID')
ROUTES="/v1/catalog/datacenters /v1/catalog/nodes /v1/catalog/services /v1/catalog/node/ext-1
/v1/catalog/node/server-1 /v1/catalog/service/web /v1/catalog/service/web?tag=v2 /v1/catalog/service/consul
/v1/health/node/ext-1 /v1/health/node/ext-2 /v1/health/service/web /v1/health/service/web?passing
/v1/health/checks/web /v1/health/state/any /v1/health/state/critical
/v1/kv/?recurse /v1/kv/?keys /v1/kv/locks/leader /v1/kv/app/config/b
/v1/session/list /v1/session/node/client-1 /v1/session/info/$S1
/v1/query /v1/query/$QID_WEB /v1/query/$QID_GEO /v1/query/web-q/execute /v1/query/geo-db/execute /v1/query/geo-db/explain
/v1/coordinate/nodes /v1/coordinate/datacenters /v1/operator/autopilot/configuration"
RAW=$(mktemp); trap 'rm -f "$RAW"' EXIT
for r in $ROUTES; do
    printf '%s\n' "$r" | jq -R --argjson b "$(curl -sf "$BASE$r")" '{route: ., body: $b}'
done | jq -s 'map({(.route): .body}) | add' > "$RAW"
jq -S . "$RAW" > "$OUT/oracle.raw.json"

# Normalisation (oracle.json): IDs of sessions and queries (random UUIDs) become <session:NAME> and
# <query:NAME> (also where they appear as a KV "Session" or in route names); CreateIndex and ModifyIndex
# become "<index>"; coordinate numbers become "<coord>".
# The lists of sessions, queries and coordinates are sorted by Name or Node, and the tag lists of
# /v1/catalog/services are sorted too, for a stable order. All other arrays keep the server's order.
IDS=$(jq -n --argjson s "$(curl -sf "$BASE/v1/session/list")" --argjson q "$(curl -sf "$BASE/v1/query")" \
    '[$s[] | {key: .ID, value: "<session:\(.Name)>"}] + [$q[] | {key: .ID, value: "<query:\(.Name)>"}] | from_entries')
jq -S --argjson ids "$IDS" '
  def walk_norm:
    walk(if type == "object" then
           with_entries(if (.key == "CreateIndex" or .key == "ModifyIndex") then .value = "<index>"
                        elif .key == "Coord" then .value = "<coord>"
                        else . end)
         elif type == "string" then ($ids[.] // .)
         else . end);
  with_entries(.key |= (. as $k | reduce ($ids | keys[]) as $i ($k; sub($i; $ids[$i]))))
  | map_values(walk_norm)
  | ."/v1/catalog/services" |= map_values(sort)
  | ."/v1/session/list" |= sort_by(.Name) | ."/v1/query" |= sort_by(.Name)
  | ."/v1/coordinate/nodes" |= sort_by(.Node) | ."/v1/coordinate/datacenters"[].Coordinates |= sort_by(.Node)' "$RAW" > "$OUT/oracle.json"

curl -sf "$BASE/v1/snapshot" -o "$OUT/snapshot.snap"
echo "populate: wrote snapshot.snap, oracle.raw.json, oracle.json to $OUT"
