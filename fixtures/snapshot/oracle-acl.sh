#!/bin/sh
# The ACL half of the SNAP-004 oracle: the ACL routes with the management token, and these and the routes of
# oracle.sh, which has to run first, with the token `limited` and with none. consul-2.1.1-acl/populate.sh calls
# it, and so does compat.sh, for a server that restored that archive.
#   BASE=http://ADDRESS:8500 fixtures/snapshot/oracle-acl.sh OUTDIR HOMES
# HOMES/{management,limited,none}/.curlrc hold the tokens. Reads OUTDIR/oracle.raw.json, writes
# OUTDIR/{oracle-acl.raw.json,oracle-acl.json,oracle-limited.json,oracle-none.json}. The raw file holds the SecretIDs.
# Needs curl and jq.
set -eu
umask 077
OUT=$1 HOMES=$2
export CURL_HOME="$HOMES/management"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

id() { curl -sSf "$BASE$1" | jq -r --arg n "$2" '.[] | select((.Name // .Description) == $n) | .AccessorID // .ID'; }
LIMITED=$(id /v1/acl/tokens limited)
ACL_ROUTES="/v1/acl/tokens /v1/acl/tokens?policy=$(id /v1/acl/policies app-read) /v1/acl/tokens?authmethod=jwt /v1/acl/token/self
/v1/acl/token/$LIMITED /v1/acl/token/$LIMITED?expanded=true /v1/acl/token/$(id /v1/acl/tokens expiring) /v1/acl/token/$(id /v1/acl/tokens local)
/v1/acl/policies /v1/acl/policy/$(id /v1/acl/policies app-read) /v1/acl/policy/name/app-read /v1/acl/policy/name/global-management
/v1/acl/roles /v1/acl/role/$(id /v1/acl/roles app) /v1/acl/role/name/app
/v1/acl/auth-methods /v1/acl/auth-method/jwt /v1/acl/binding-rules /v1/acl/binding-rules?authmethod=jwt
/v1/acl/binding-rule/$(id /v1/acl/binding-rules 'to a role') /v1/acl/replication"
ask() { # HOME ROUTE...: {route: answer}
    home=$1
    shift
    for r in "$@"; do
        status=$(CURL_HOME="$HOMES/$home" curl -sS -g -o "$TMP/body" -w '%{http_code}' "$BASE$r")
        jq -n --arg r "$r" --argjson s "$status" --rawfile b "$TMP/body" '{($r): (if $s == 200 then $b | fromjson else {status: $s, body: $b} end)}'
    done | jq -s add
}
BASE_ROUTES=$(jq -r 'keys[]' "$OUT/oracle.raw.json")
# shellcheck disable=SC2086 # lists of routes
{
    ask management $ACL_ROUTES | jq -S . >"$OUT/oracle-acl.raw.json"
    ask limited $BASE_ROUTES $ACL_ROUTES >"$TMP/limited.raw"
    ask none $BASE_ROUTES $ACL_ROUTES >"$TMP/none.raw"
}

# Normalisation: that of ../consul-2.1.1/populate.sh, and also: AccessorIDs, SecretIDs and the IDs of policies, roles and rules
# become <token:NAME>, <secret:NAME>, <policy:NAME>, <role:NAME> and <rule:NAME>, also inside a text (those that
# every cluster has, 00000000-0000-0000-0000-..., stay); times "<time>", the public key "<key>", the server that expanded a token
# "<server>", the number in the name of the login token "<n>". The Hash of a token or role that names policies or roles depends on their
# random IDs: "<hash>"; compare it with the raw file. "rpc error making call: " says how the client agent got to the leader and goes. ACL lists are sorted by Name or Description: their order is that of the random IDs.
IDS=$(jq -n --slurpfile o "$OUT/oracle.raw.json" --slurpfile a "$OUT/oracle-acl.raw.json" '
  def ids(kind; name): map({key: (.AccessorID // .ID), value: "<\(kind):\(name)>"});
  ($o[0]."/v1/session/list" | ids("session"; .Name)) + ($o[0]."/v1/query" | ids("query"; .Name))
  + ($a[0]."/v1/acl/tokens" | ids("token"; .Description) + map({key: .SecretID, value: "<secret:\(.Description)>"}))
  + ($a[0]."/v1/acl/policies" | ids("policy"; .Name)) + ($a[0]."/v1/acl/roles" | ids("role"; .Name))
  + ($a[0]."/v1/acl/binding-rules" | ids("rule"; .Description))
  | map(select(.key | test("^[0-9a-f]{8}-") and (startswith("00000000-0000-0000-0000-") | not))) | from_entries')
normalise() {
    jq -S --argjson ids "$IDS" '
      def names: . as $t | reduce ($ids | keys[]) as $i ($t; split($i) | join($ids[$i])) | sub("^jwt-jwt-[0-9]+$"; "jwt-jwt-<n>")
        | sub("^(rpc error making call: )+"; "");
      with_entries(.key |= names
        | .key as $k
        | .value |= (walk(if type == "object" then
              (if has("Policies") or has("Roles") then .Hash = "<hash>" else . end)
              | with_entries(if (.key == "CreateIndex" or .key == "ModifyIndex") then .value = "<index>"
                elif .key == "Coord" then .value = "<coord>"
                elif (.key == "CreateTime" or .key == "LastSuccess" or .key == "LastError") and (.value | type) == "string" then .value = "<time>"
                elif .key == "ResolvedByAgent" then .value = "<server>"
                elif .key == "JWTValidationPubKeys" then .value = ["<key>"]
                else . end)
            elif type == "string" then names
            else . end)
          | if type == "array" and ($k | test("^/v1/(acl/|session/list$|query$)")) then sort_by(.Name // .Description)
            elif type == "array" and $k == "/v1/coordinate/nodes" then sort_by(.Node)
            elif type == "array" and $k == "/v1/coordinate/datacenters" then map(.Coordinates |= sort_by(.Node))
            elif $k == "/v1/catalog/services" and (has("status") | not) then map_values(sort)
            else . end))'
}
normalise <"$OUT/oracle-acl.raw.json" >"$OUT/oracle-acl.json"
normalise <"$TMP/limited.raw" >"$OUT/oracle-limited.json"
normalise <"$TMP/none.raw" >"$OUT/oracle-none.json"
