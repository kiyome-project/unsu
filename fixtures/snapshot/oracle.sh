#!/bin/sh
# The SNAP-001 oracle: the answers of the Phase 1 read routes for the state of
# consul-2.1.1/populate.sh, which calls this; so does compat.sh, for servers that restored it.
#   BASE=http://ADDRESS:8500 fixtures/snapshot/oracle.sh OUTDIR
# Writes OUTDIR/{oracle.raw.json,oracle.json}. Needs curl and jq. A route without an answer is left out.
set -eu
OUT=$1

S1=$(curl -sf "$BASE/v1/session/list" | jq -r '.[] | select(.Name=="holder").ID')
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
    body=$(curl -sf "$BASE$r") || { echo "oracle: no answer to $r" >&2; continue; }
    printf '%s\n' "$r" | jq -R --argjson b "$body" '{route: ., body: $b}'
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
