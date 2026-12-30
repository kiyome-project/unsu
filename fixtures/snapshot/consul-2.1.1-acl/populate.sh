#!/bin/sh
# As ../consul-2.1.1/populate.sh, on a Consul 2.1.1 cluster of its own with ACLs (server.hcl): 3 servers and 1 client agent,
# started here and removed at the end. Same state, and before it the ACL objects below; same oracle, and the ACL routes.
#   fixtures/snapshot/consul-2.1.1-acl/populate.sh [OUTDIR]     (OUTDIR defaults to this directory)
#   EXPIRES=1m: the token `expiring` lives that long, for an archive that holds an expired one; else until 2126, so that a
#   test finds it alive in the committed archive
# Writes OUTDIR/
#   snapshot.snap, inspect.txt, inspect.json
#   oracle.json       the routes of ../consul-2.1.1, asked with the management token (oracle.raw.json: not normalised)
#   oracle-acl.json   the ACL routes, with the management token (oracle-acl.raw.json: not normalised, holds the SecretIDs)
#   oracle-limited.json, oracle-none.json   both lists with the token `limited` and with no token
# An answer that is not 200 is {"status": N, "body": TEXT}.
# Every secret (tokens, the key pair of the auth method, Connect CA) is drawn for this run and ends with the cluster.
# Needs rootless podman, curl, jq and openssl. Internal network, static addresses, no port published: the requests
# run in podman's rootless network namespace.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
if [ -z "${IN_NETNS:-}" ]; then
    OUT=${1:-$HERE}
    mkdir -p "$OUT"
    OUT=$(cd "$OUT" && pwd)
    IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$HERE/../../../devenv/compose.yaml" | head -n 1)
    TMP=$(mktemp -d)
    # shellcheck disable=SC2329 # called by the trap
    down() {
        podman rm -f -v -t 0 m8acl-server-1 m8acl-server-2 m8acl-server-3 m8acl-client-1 >/dev/null 2>&1 || true
        podman network rm unsu_m8acl >/dev/null 2>&1 || true
        rm -rf "$TMP"
    }
    trap down EXIT
    trap 'exit 130' INT TERM
    podman network create --internal --subnet 10.92.80.0/24 unsu_m8acl >/dev/null
    agent() { # NAME LASTOCTET ID ARGS...
        n=$1 o=$2 id=$3
        shift 3
        podman run -d --name "m8acl-$n" --network unsu_m8acl --ip "10.92.80.$o" --memory 1g -v "$HERE/server.hcl:/consul/config/server.hcl:ro,z" \
            "$IMAGE" agent -node="$n" -node-id="00000000-0000-4000-8000-00000000000$id" "$@" \
            -retry-join=10.92.80.11 -retry-join=10.92.80.12 -retry-join=10.92.80.13 >/dev/null
    }
    for i in 1 2 3; do agent "server-$i" "1$i" "$i" -config-file=/consul/config/server.hcl -bootstrap-expect=3; done
    agent client-1 31 4 -config-file=/consul/config/server.hcl -server=false
    IN_NETNS=1 podman unshare --rootless-netns sh "$0" "$OUT" "$TMP"
    podman cp "$OUT/snapshot.snap" m8acl-client-1:/tmp/snapshot.snap
    podman exec m8acl-client-1 consul snapshot inspect /tmp/snapshot.snap >"$OUT/inspect.txt"
    podman exec m8acl-client-1 consul snapshot inspect -format=json /tmp/snapshot.snap >"$OUT/inspect.json"
    exit
fi

OUT=$1 TMP=$2
BASE=http://10.92.80.31:8500
export BASE
umask 077
wait_for() { # WHAT COMMAND...
    what=$1 n=0
    shift
    until "$@" >/dev/null 2>&1; do
        n=$((n + 1))
        [ "$n" -le 120 ] || { echo "populate: no $what" >&2; exit 1; }
        sleep 1
    done
}
put() { curl -sSf -X PUT "$BASE$1" --data-binary "$2"; }

# --- the management token; curl sends it from here on, also in ../consul-2.1.1/populate.sh ---
bootstrap() { curl -sf -X PUT "$BASE/v1/acl/bootstrap" -o "$TMP/bootstrap.json"; }
wait_for "ACL bootstrap" bootstrap
header() { mkdir -p "$TMP/$1" && printf 'header = "X-Consul-Token: %s"\n' "$2" >"$TMP/$1/.curlrc"; } # NAME SECRET
header management "$(jq -r .SecretID "$TMP/bootstrap.json")"
export CURL_HOME="$TMP/management"

# --- the agents' own token: without it they cannot register themselves nor send coordinates ---
put /v1/acl/policy '{"Name":"agents","Description":"what an agent needs for itself","Rules":"node_prefix \"\" { policy = \"write\" }\nservice_prefix \"\" { policy = \"read\" }"}' >/dev/null
AGENT=$(put /v1/acl/token '{"Description":"agents","Policies":[{"Name":"agents"}]}' | jq -r .SecretID)
for ip in 11 12 13 31; do
    jq -n --arg t "$AGENT" '{Token: $t}' | curl -sSf -X PUT "http://10.92.80.$ip:8500/v1/agent/token/agent" --data-binary @-
done
synced() { [ "$(curl -sf "$BASE/v1/catalog/nodes" | jq '[.[] | select(.TaggedAddresses != null)] | length')" = 4 ]; }
wait_for "agents in the catalog" synced

# --- a policy, a role with all it can hold, tokens: limited, one that expires, one that is local ---
put /v1/acl/policy '{"Name":"app-read","Description":"part of the state","Datacenters":["unsu-ref"],
 "Rules":"key_prefix \"app/\" { policy = \"read\" }\nkey \"app/config/b\" { policy = \"deny\" }\nnode_prefix \"ext-\" { policy = \"read\" }\nservice \"web\" { policy = \"read\" }\nquery_prefix \"web\" { policy = \"read\" }"}' >/dev/null
put /v1/acl/role '{"Name":"app","Description":"a role","Policies":[{"Name":"app-read"}],
 "ServiceIdentities":[{"ServiceName":"api","Datacenters":["unsu-ref"]}],
 "NodeIdentities":[{"NodeName":"ext-1","Datacenter":"unsu-ref"}],
 "TemplatedPolicies":[{"TemplateName":"builtin/service","TemplateVariables":{"Name":"db"}}]}' >/dev/null
put /v1/acl/token '{"Description":"limited","Policies":[{"Name":"app-read"}]}' >"$TMP/limited.json"
EXPIRY='"ExpirationTime":"2126-01-01T00:00:00Z"'
[ -z "${EXPIRES:-}" ] || EXPIRY="\"ExpirationTTL\":\"$EXPIRES\""
put /v1/acl/token '{"Description":"expiring",'"$EXPIRY"',"Policies":[{"Name":"app-read"}]}' >/dev/null
put /v1/acl/token '{"Description":"local","Local":true,"Roles":[{"Name":"app"}],"ServiceIdentities":[{"ServiceName":"web"}]}' >/dev/null

# --- an auth method with a static key, two binding rules, and a token that came from a login ---
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$TMP/jwt.key" 2>/dev/null
jq -n --arg k "$(openssl pkey -in "$TMP/jwt.key" -pubout)" '{Name: "jwt", Type: "jwt", DisplayName: "static key", Description: "an auth method",
  Config: {JWTValidationPubKeys: [$k], BoundIssuer: "unsu-test", BoundAudiences: ["unsu"], JWTSupportedAlgs: ["RS256"],
    ClaimMappings: {name: "name"}, ListClaimMappings: {groups: "groups"}}}' >"$TMP/method.json"
curl -sSf -X PUT "$BASE/v1/acl/auth-method" --data-binary @"$TMP/method.json" >/dev/null
put /v1/acl/binding-rule '{"AuthMethod":"jwt","Description":"to a role","BindType":"role","BindName":"app","Selector":"\"ops\" in list.groups"}' >/dev/null
# shellcheck disable=SC2016 # Consul reads ${value.name}
put /v1/acl/binding-rule '{"AuthMethod":"jwt","Description":"to a service","BindType":"service","BindName":"${value.name}"}' >/dev/null
b64() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
JWT=$(printf '{"alg":"RS256","typ":"JWT"}' | b64).$(jq -cn --argjson n "$(date +%s)" '{iss: "unsu-test", aud: "unsu", sub: "u", name: "web", groups: ["ops"], iat: $n, exp: ($n + 3600)}' | b64)
JWT=$JWT.$(printf %s "$JWT" | openssl dgst -sha256 -sign "$TMP/jwt.key" -binary | b64)
jq -n --arg t "$JWT" '{AuthMethod: "jwt", BearerToken: $t}' | curl -qsSf -X POST "$BASE/v1/acl/login" --data-binary @- >/dev/null

# --- the state, its oracle and the snapshot, as without ACLs. Nothing is written after it. ---
"$HERE/../consul-2.1.1/populate.sh" "$OUT" >/dev/null

# --- the ACL routes; then both lists with the token `limited` and with none ---
id() { curl -sSf "$BASE$1" | jq -r --arg n "$2" '.[] | select((.Name // .Description) == $n) | .AccessorID // .ID'; }
LIMITED=$(jq -r .AccessorID "$TMP/limited.json")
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
        status=$(CURL_HOME="$TMP/$home" curl -sS -g -o "$TMP/body" -w '%{http_code}' "$BASE$r")
        jq -n --arg r "$r" --argjson s "$status" --rawfile b "$TMP/body" '{($r): (if $s == 200 then $b | fromjson else {status: $s, body: $b} end)}'
    done | jq -s add
}
header limited "$(jq -r .SecretID "$TMP/limited.json")"
mkdir "$TMP/none" && : >"$TMP/none/.curlrc"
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
chmod 644 "$OUT"/oracle*.json "$OUT/snapshot.snap"
