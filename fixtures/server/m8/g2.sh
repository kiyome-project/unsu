#!/usr/bin/env bash
# G2 of M8: what Consul 2.1.1 does with a restored archive (docs/protocol/snapshot.md 10). One fresh server, one restore.
#   g2.sh plain|acl|expired RUN [ARCHIVE_DIR]     writes logs/g2-ITEM-RUN.txt
# plain and acl: the archives of fixtures/snapshot/consul-2.1.1 and -acl. expired: an archive of the second kind made with
# EXPIRES=1m populate.sh ARCHIVE_DIR more than a minute ago. Internal network, static address, no port published; needs
# rootless podman, curl, jq and python3. Black box; no secret goes to the log.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
ITEM=$1 RUN=$2 IP=10.92.81.11
case $ITEM in
    plain) SRC=$ROOT/fixtures/snapshot/consul-2.1.1 ;;
    *) SRC=${3:-$ROOT/fixtures/snapshot/consul-2.1.1-acl} ;;
esac
if [ -z "${IN_NETNS:-}" ]; then
    IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
    TMP=$(mktemp -d)
    trap 'podman rm -f -v -t 0 m8g2-fresh >/dev/null 2>&1 || true; podman network rm unsu_m8g2 >/dev/null 2>&1 || true; rm -rf "$TMP"' EXIT
    podman network create --internal --subnet 10.92.81.0/24 unsu_m8g2 >/dev/null
    HCL=$ROOT/fixtures/snapshot/consul-2.1.1-acl/server.hcl
    ACLS=true
    [ "$ITEM" != plain ] || ACLS=false
    podman run -d --name m8g2-fresh --network unsu_m8g2 --ip $IP --memory 1g -v "$HCL:/consul/config/server.hcl:ro,z" "$IMAGE" \
        agent -node=fresh -node-id=00000000-0000-4000-8000-0000000000f1 -config-file=/consul/config/server.hcl -bootstrap-expect=1 -hcl="acl { enabled = $ACLS }" >/dev/null
    IN_NETNS=1 podman unshare --rootless-netns bash "$0" "$ITEM" "$RUN" "$SRC" "$TMP" >"$TMP/log"
    at=$(cat "$TMP/t0")
    {
        cat "$TMP/log"
        echo "## the log of the server from the restore on, seconds after the request (warnings that repeat stand once)"
        podman logs m8g2-fresh 2>&1 | python3 -Ic '
import datetime, re, sys
seen = set()
for l in sys.stdin:
    m = re.match(r"(\d{4}-\S+?)Z? +(\[.*)", l)
    if not m: continue
    t = datetime.datetime.fromisoformat(m[1] + "+00:00").timestamp() - float(sys.argv[1])
    text = re.sub(r"(?!0{8})[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "<uuid>", m[2])
    if t < 0 or re.sub(r"[\d.]+", "", text) in seen: continue
    seen.add(re.sub(r"[\d.]+", "", text))
    print(f"{t:8.3f} {text}")' "$at"
    } >"$HERE/logs/g2-$ITEM-$RUN.txt"
    exit
fi

TMP=$4 BASE=http://$IP:8500
until [ "$(curl -s "$BASE/v1/status/leader")" = "\"$IP:8300\"" ]; do sleep 0.2; done
header() { mkdir -p "$TMP/$1" && printf 'header = "X-Consul-Token: %s"\n' "$2" >"$TMP/$1/.curlrc"; }
if [ "$ITEM" = plain ]; then header old '' && header new ''; else
    until curl -sf -X PUT "$BASE/v1/acl/bootstrap" -o "$TMP/b"; do sleep 0.2; done
    header new "$(jq -r .SecretID "$TMP/b")"
    header old "$(jq -r '."/v1/acl/token/self".SecretID' "$SRC/oracle-acl.raw.json" 2>/dev/null || true)"
fi
sleep $((RUN == 1 ? 5 : 30)) # the server has registered itself; does the time since its start count?
export CURL_HOME=$TMP/new
echo "# $ITEM, run $RUN: a fresh server \`fresh\` restores $(basename "$SRC")/snapshot.snap; seconds after the request"
date +%s.%N >"$TMP/t0"
T0=$(cat "$TMP/t0")
since() { awk -v a="$(date +%s.%N)" -v b="$T0" 'BEGIN {printf "%8.3f", a - b}'; }
(
    curl -s -o "$TMP/r" -w '%{http_code}' -X PUT "$BASE/v1/snapshot" --data-binary @"$SRC/snapshot.snap" >"$TMP/code"
    echo "$(since) PUT /v1/snapshot answers $(cat "$TMP/code") '$(cat "$TMP/r")'"
) &
export CURL_HOME=$TMP/old
last=()
while awk -v a="$(date +%s.%N)" -v b="$T0" 'BEGIN {exit !(a - b < 8)}'; do # what is asked changes from one answer to another
    i=0
    for r in /v1/status/leader /v1/kv/app/config/a?raw "/v1/kv/app/config/a?raw&consistent" "/v1/catalog/nodes" "/v1/health/state/any"; do
        got=$(curl -s -m 2 -w ' %{http_code}' "$BASE$r" | jq -Rsr 'capture("(?<b>[\\s\\S]*) (?<c>[0-9]+)$") | .c + " " + (.b as $b | try ($b | fromjson | if type == "array" then map(.CheckID as $c | .Node + (if $c then "/\($c)=\(.Status)" else "" end)) | join(" ") else tostring end) catch $b)' 2>/dev/null) || got="no answer"
        if [ "${last[$i]-}" != "$got" ]; then
            last[i]=$got
            echo "$(since) $r: ${got:0:600}"
        fi
        i=$((i + 1))
    done
    sleep 0.02
done
wait
for at in 10 60 150; do
    sleep "$(awk -v a="$(date +%s.%N)" -v b="$T0" -v t="$at" 'BEGIN {print t - (a - b)}')"
    curl -sf "$BASE/v1/snapshot" -o "$TMP/$at.snap"
    echo "## records: the archive and a save $at s after the restore"
    python3 -B "$HERE/records.py" diff "$SRC/snapshot.snap" "$TMP/$at.snap"
    [ "$at" != 150 ] || break
    echo "## the oracle's requests $at s after the restore: answers that differ (both sides not normalised, but Coord)"
    files=("$SRC/oracle.raw.json")
    [ "$ITEM" = plain ] || files+=("$SRC/oracle-acl.raw.json")
    for f in "${files[@]}"; do
        jq -r 'keys[]' "$f" | while read -r r; do
            curl -s -g -w '\n%{http_code}' "$BASE$r" | jq -Rs --arg r "$r" '(. / "\n") as $l | ($l[:-1] | join("\n")) as $b | {($r): (if $l[-1] == "200" then $b | fromjson else {status: $l[-1], body: $b} end)}'
        done | jq -s add >"$TMP/now.json"
        jq -rn --slurpfile a "$f" --slurpfile b "$TMP/now.json" '
          def leaves: [paths(scalars) as $p | {key: ($p | map(tostring) | join(".")), value: getpath($p)}] | from_entries;
          def shown($k; $v): if $k | test("SecretID|PubKeys") then "(not shown)" else ($v | tojson) end;
          def name: if type == "object" then .Node.Node? // .CheckID as $c | [(.Node | if type == "object" then .Node else . end), .CheckID, .ServiceID, .Description, .Key] | map(select(. != null and . != "")) | join("/") else tostring end;
          $a[0] | keys[] as $r | $a[0][$r] as $x | $b[0][$r] as $y
          | ($x | walk(if type == "object" and has("Coord") then .Coord = "<coord>" else . end)) as $x | ($y | walk(if type == "object" and has("Coord") then .Coord = "<coord>" else . end)) as $y
          | select($x != $y)
          | if ($x | type) == "array" and ($y | type) == "array" and ($x | map(name)) != ($y | map(name)) then "\($r): rows \($x | map(name) | join(" ")) -> \($y | map(name) | join(" "))"
            else ($x | leaves) as $m | ($y | leaves) as $n | "\($r): " + ([($m + $n) | keys[] | select($m[.] != $n[.]) | "\(.) \(shown(.; $m[.])) -> \(shown(.; $n[.]))"] | .[:12] | join("; ")) end' | cut -c1-900
    done
done
if [ "$ITEM" != plain ]; then
    echo "## tokens after the restore"
    echo "bootstrap again: $(curl -q -s -X PUT "$BASE/v1/acl/bootstrap")"
    if [ "$ITEM" = expired ]; then
        for t in '"ExpirationTTL":"59s"' '"ExpirationTTL":"-1h"' '"ExpirationTTL":"0s"' '"ExpirationTTL":"2000000h"' '"ExpirationTime":"2126-01-01T00:00:00Z"' \
            '"ExpirationTime":"2020-01-01T00:00:00Z"' '"ExpirationTTL":"2h","ExpirationTime":"2126-01-01T00:00:00Z"'; do
            echo "a new token with $t: $(curl -s -w ' %{http_code}' -X PUT "$BASE/v1/acl/token" --data-binary "{$t}" | jq -Rr 'if startswith("{") then "accepted, " + (.[:-4] | fromjson | "ExpirationTime \(.ExpirationTime)") else . end')"
        done
    fi
    echo "the management token of the fresh server: $(CURL_HOME=$TMP/new curl -s "$BASE/v1/acl/token/self" | cut -c1-100)"
    jq -r '."/v1/acl/tokens"[] | [.Description, .SecretID] | @tsv' "$SRC/oracle-acl.raw.json" | while IFS=$'\t' read -r d s; do
        header t "$s"
        echo "$d: $(CURL_HOME=$TMP/t curl -s "$BASE/v1/acl/token/self" | jq -Rr 'if startswith("{") then fromjson | "itself, ExpirationTime \(.ExpirationTime)" else . end'); keys: $(CURL_HOME=$TMP/t curl -s "$BASE/v1/kv/?keys" | cut -c1-200)"
    done
fi
