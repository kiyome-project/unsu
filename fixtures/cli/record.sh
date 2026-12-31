#!/usr/bin/env bash
# Records the `consul` CLI core (docs/protocol/cli.md) against the Consul 2.1.1 reference cluster.
#   fixtures/cli/record.sh [OUTDIR]     # OUTDIR defaults to fixtures/cli/golden
# Takes the reference cluster down (-v) and up again, waits for it, runs every case once, then takes it
# down. Per case NAME it writes OUTDIR/NAME.{cmd,stdout,stderr,code} (+ .stdin when stdin was fed),
# the streams normalised by fixtures/cli/normalise.py. Record twice and `diff -r` the two directories.
# The CLI runs inside the client agent's container (`consul` of the same image, so the agent is the one
# at 10.89.240.31 on the internal network unsu_ref). `validate` runs in a throw-away container with
# --network none. No agent ever sits on a network with egress.
# Needs podman, python3 and the repository's ./dev.
# fixtures/cli/compat.sh runs the same cases with unsu, on a cluster of its own, through these variables:
#   CONTAINER  where the program runs
#   PROGRAM    the program, a word
#   ADDR       CONSUL_HTTP_ADDR for it; by default it is not set
#   CLUSTER    "running": this script neither starts nor stops a cluster
#   VALIDATE   what `podman run` gets for the `validate` cases: options, image and program
#   ONLY       a regular expression: only the cases with such a name
# With one of them OUTDIR has to be given: golden/ is what Consul says, whole.
set -uo pipefail
if [ -z "${1:-}" ] && [ -n "${CONTAINER:-}${PROGRAM:-}${ADDR:-}${CLUSTER:-}${VALIDATE:-}${ONLY:-}" ]; then
    echo "record.sh: CONTAINER, PROGRAM, ADDR, CLUSTER, VALIDATE and ONLY need an OUTDIR" >&2
    exit 1
fi
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE=$ROOT/fixtures/cli
OUT=${1:-$HERE/golden}
CLIENT=${CONTAINER:-unsu_consul-client_1}
PROGRAM=${PROGRAM:-consul}
ADDR=${ADDR:-}
CLUSTER=${CLUSTER:-}
ONLY=${ONLY:-.}
IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
VALIDATE=${VALIDATE:-$IMAGE}
SNAP=$ROOT/fixtures/snapshot/consul-2.1.1/snapshot.snap
TMP=$(mktemp -d)
cluster_down() { [ "$CLUSTER" = running ] || (cd "$ROOT" && ./dev compose --profile reference down -v >/dev/null 2>&1); }
cleanup() { cluster_down; rm -rf "$TMP"; }
trap cleanup EXIT
trap 'exit 130' INT TERM

mkdir -p "$OUT"
find "$OUT" -maxdepth 1 -type f -delete
cd "$ROOT" || exit 1
cluster_down
if [ "$CLUSTER" != running ]; then
    ./dev compose --profile reference up -d >/dev/null 2>&1 || { echo "cluster did not start" >&2; exit 1; }
    devenv/reference/ready.sh >/dev/null || { echo "cluster not ready" >&2; exit 1; }
fi

# `consul @sh CMD...` runs CMD (not consul) in the client container.
consul() { if [ "${1:-}" = @sh ]; then shift; podman exec -i "$CLIENT" "$@"; else podman exec -i ${ADDR:+-e "CONSUL_HTTP_ADDR=$ADDR"} "$CLIENT" "$PROGRAM" "$@"; fi; }
# STDIN (a string) is fed to the command when set. KIND picks the normaliser mode.
# rec NAME KIND args...   (NAME is the file stem; DISPLAY, if set, replaces args in the .cmd file)
rec() {
    local name=$1 kind=$2
    shift 2
    [[ $name =~ $ONLY ]] || return 0
    {
        printf 'consul'
        if [ -n "${DISPLAY_ARGS:-}" ]; then printf ' %s' "$DISPLAY_ARGS"; else printf ' %q' "$@"; fi
        echo
    } >"$OUT/$name.cmd"
    if [ -n "${STDIN+x}" ]; then
        printf '%s\n' "$STDIN" >"$OUT/$name.stdin"
        printf '%s\n' "$STDIN" | consul "$@" >"$TMP/o" 2>"$TMP/e"
    else
        consul "$@" </dev/null >"$TMP/o" 2>"$TMP/e"
    fi
    echo $? >"$OUT/$name.code"
    python3 -I "$HERE/normalise.py" "$kind" <"$TMP/o" >"$OUT/$name.stdout"
    python3 -I "$HERE/normalise.py" "$kind" <"$TMP/e" >"$OUT/$name.stderr"
    unset STDIN DISPLAY_ARGS
}
wait_leader() { # until exactly one leader is listed
    for _ in $(seq 1 60); do
        [ "$(consul operator raft list-peers 2>/dev/null | grep -c ' leader ')" = 1 ] && return 0
        sleep 1
    done
    echo "no leader" >&2
    return 1
}
peers_with() { consul operator raft list-peers | awk -v s="$1" '$4==s{print $2; exit}'; } # state -> id

# ---- 1. help, command list (CLI-001) and usage errors
rec help-top text -h
rec help-none text
rec help-version-flag text --version
rec help-unknown text bogus
for sub in acl agent catalog config connect debug event exec force-leave info intention join keygen keyring kv leave \
    lock login logout maint members monitor operator peering reload resource rtt services snapshot tls troubleshoot validate version watch; do
    rec "help-$sub" text "$sub" -h
done
for sub in "catalog datacenters" "catalog nodes" "catalog services" "services register" "services deregister" \
    "kv get" "kv put" "kv delete" "kv export" "kv import" "operator raft" "operator autopilot" \
    "operator raft list-peers" "operator raft remove-peer" "operator raft transfer-leader" \
    "operator autopilot get-config" "operator autopilot set-config" "operator autopilot state" \
    "snapshot save" "snapshot restore" "snapshot inspect"; do
    # shellcheck disable=SC2086 # word splitting intended
    rec "help-${sub// /-}" text $sub -h
done
# Enterprise-only commands named by the docs but not in `consul -h`
for sub in license namespace partition; do rec "help-$sub" text "$sub" -h; done
rec usage-kv text kv
rec usage-kv-unknown text kv bogus

# ---- 2. members
rec members table members
rec members-detailed table members -detailed
rec members-status-alive table members -status=alive
rec members-status-failed table members -status=failed
rec members-filter table members -filter='Name=="server-1"'
rec members-wan text members -wan
rec members-bad-flag text members -bogus

# ---- 3. catalog
rec catalog-datacenters text catalog datacenters
rec catalog-nodes table catalog nodes
rec catalog-nodes-detailed table catalog nodes -detailed
rec catalog-nodes-service table catalog nodes -service=consul
rec catalog-nodes-near table catalog nodes -near=_agent
rec catalog-nodes-nomatch text catalog nodes -service=nosvc
rec catalog-nodes-node-meta table catalog nodes -node-meta=consul-version=2.1.1
rec catalog-services table catalog services
rec catalog-services-tags table catalog services -tags
rec catalog-services-node text catalog services -node=server-1
rec catalog-services-unknown-node text catalog services -node=nope

# ---- 4. services register / deregister
podman cp "$HERE/config/service.json" "$CLIENT:/tmp/service.json"
rec services-register-args text services register -name=web -port=80 -tag=a -tag=b -meta=k=v -id=web-1 -address=10.0.0.1
rec services-register-file text services register /tmp/service.json
rec services-register-missing-file text services register /tmp/nofile.json
rec services-register-none text services register
rec services-register-id-only text services register -id=x
rec catalog-services-after-register table catalog services -tags
rec services-deregister-id text services deregister -id=web-1
rec services-deregister-file text services deregister /tmp/service.json
rec services-deregister-again text services deregister -id=web-1
rec services-deregister-none text services deregister
rec catalog-services-after-deregister table catalog services -tags

# ---- 5. kv
rec kv-put text kv put app/a 1
rec kv-put-flags text kv put -flags=5 app/b hello
STDIN='from stdin' rec kv-put-stdin text kv put app/c -
podman exec -i "$CLIENT" sh -c 'cat >/tmp/value.txt' <<<'from file'
rec kv-put-file text kv put app/d @/tmp/value.txt
rec kv-put-no-key text kv put
rec kv-put-empty text kv put app/empty
rec kv-get text kv get app/a
rec kv-get-detailed text kv get -detailed app/b
rec kv-get-base64 text kv get -base64 app/b
rec kv-get-recurse text kv get -recurse app
rec kv-get-recurse-detailed text kv get -recurse -detailed app/a
rec kv-get-keys text kv get -keys app/
rec kv-get-keys-separator text kv get -keys -separator=b app/
rec kv-get-missing text kv get nokey
rec kv-get-no-key text kv get
idx=$(consul kv get -detailed app/a | awk '$1=="ModifyIndex"{print $2}')
rec kv-put-cas-stale text kv put -cas -modify-index=1 app/a 2
DISPLAY_ARGS='put -cas -modify-index=<ModifyIndex of app/a> app/a 3' rec kv-put-cas-ok text kv put -cas -modify-index="$idx" app/a 3
rec kv-put-cas-create text kv put -cas -modify-index=0 app/new 1
rec kv-put-cas-no-index text kv put -cas app/a 4
rec kv-delete-cas-stale text kv delete -cas -modify-index=1 app/a
idx=$(consul kv get -detailed app/a | awk '$1=="ModifyIndex"{print $2}')
DISPLAY_ARGS='delete -cas -modify-index=<ModifyIndex of app/a> app/a' rec kv-delete-cas-ok text kv delete -cas -modify-index="$idx" app/a
rec kv-delete text kv delete app/new
rec kv-delete-missing text kv delete nokey
rec kv-export text kv export app/
rec kv-export-all text kv export
consul kv export app/ >"$TMP/export.json"
rec kv-delete-recurse text kv delete -recurse app/
rec kv-get-recurse-after-delete text kv get -recurse app
STDIN=$(cat "$TMP/export.json") rec kv-import-stdin text kv import -
rec kv-get-recurse-after-import text kv get -recurse app
rec kv-import-prefix text kv import -prefix=sub/ '[{"key":"x","flags":3,"value":"dmFs"}]'
rec kv-get-after-import-prefix text kv get -detailed sub/x
rec kv-import-direct text kv import '[{"key":"d/1","flags":0,"value":"MQ=="}]'
rec kv-import-bad-json text kv import notjson
rec kv-import-empty-list text kv import '[]'

# ---- 6. lock
rec lock-child-ok text lock -verbose locks/ok true
rec lock-child-fails text lock -shell locks/fail 'exit 3'
rec lock-child-fails-exit-code text lock -child-exit-code -shell locks/fail 'exit 3'
rec lock-unquoted-words text lock locks/split sh -c 'echo hi; exit 3'
rec lock-child-output text lock -shell locks/out 'echo from-child'
rec lock-semaphore text lock -n=2 -verbose locks/sem true
rec lock-semaphore-zero text lock -n=0 locks/sem true
rec lock-name text lock -name=my-session -verbose locks/named true
rec lock-no-args text lock
rec lock-no-child text lock locks/x
consul lock locks/held sleep 15 </dev/null >/dev/null 2>&1 &
holder=$!
sleep 2
rec lock-timeout text lock -timeout=2s locks/held true
rec lock-timeout-verbose text lock -verbose -timeout=2s locks/held true
rec lock-held-key text kv get -recurse locks/held
wait $holder

# ---- 7. operator autopilot
rec autopilot-get-config text operator autopilot get-config
rec autopilot-set-config text operator autopilot set-config -min-quorum=2 -max-trailing-logs=300 -last-contact-threshold=250ms -server-stabilization-time=20s -cleanup-dead-servers=false
rec autopilot-get-config-after text operator autopilot get-config
rec autopilot-set-config-none text operator autopilot set-config
rec autopilot-set-config-bad-bool text operator autopilot set-config -cleanup-dead-servers=maybe
rec autopilot-state apstate operator autopilot state
rec autopilot-state-json apstate operator autopilot state -format=json
rec autopilot-state-bad-format text operator autopilot state -format=bogus

# ---- 8. snapshot (before the Raft section: a snapshot right after remove-peer can fail, 500 "cannot take snapshot now") (status lines and codes only; the archive bytes are not recorded)
rec snapshot-save text snapshot save /tmp/backup.snap
rec snapshot-save-append-filename text snapshot save -append-filename=version,dc /tmp/named.snap
DISPLAY_ARGS='(not consul) ls /tmp, names ending in .snap' rec snapshot-save-files text @sh sh -c 'ls /tmp | grep "\.snap$" | sort' 
rec snapshot-save-no-file text snapshot save
rec snapshot-save-dir text snapshot save /tmp
rec snapshot-restore text snapshot restore /tmp/backup.snap
wait_leader
rec snapshot-restore-missing text snapshot restore /tmp/nonexist.snap
rec snapshot-restore-no-file text snapshot restore
podman cp "$SNAP" "$CLIENT:/tmp/reference.snap"
rec snapshot-inspect text snapshot inspect /tmp/reference.snap
rec snapshot-inspect-json text snapshot inspect -format=json /tmp/reference.snap
rec snapshot-inspect-kvdetails text snapshot inspect -kvdetails /tmp/reference.snap
rec snapshot-inspect-kvdepth-alone text snapshot inspect -kvdepth=1 /tmp/reference.snap
rec snapshot-inspect-missing text snapshot inspect /tmp/nonexist.snap
rec snapshot-inspect-no-file text snapshot inspect
rec snapshot-inspect-bad-format text snapshot inspect -format=bogus /tmp/reference.snap
echo not-a-snapshot | podman exec -i "$CLIENT" sh -c 'cat >/tmp/junk.snap'
rec snapshot-inspect-junk text snapshot inspect /tmp/junk.snap

# ---- 9. operator raft
rec raft-list-peers peers operator raft list-peers
rec raft-list-peers-stale peers operator raft list-peers -stale
follower=$(peers_with follower)
DISPLAY_ARGS='raft transfer-leader -id=<id of a follower>' rec raft-transfer-leader-id text operator raft transfer-leader -id="$follower"
wait_leader
rec raft-transfer-leader-unknown text operator raft transfer-leader -id=nope
rec raft-transfer-leader-any text operator raft transfer-leader
wait_leader
rec raft-remove-peer-none text operator raft remove-peer
rec raft-remove-peer-unknown-id text operator raft remove-peer -id=nope
rec raft-remove-peer-unknown-address text operator raft remove-peer -address=1.2.3.4:8300
# Pin the leader to server-1 (not recorded) so that the peer removed and the peers left are the same on every run.
S1=00000000-0000-4000-8000-000000000001
S3=00000000-0000-4000-8000-000000000003
[ "$(peers_with leader)" = $S1 ] || { consul operator raft transfer-leader -id=$S1 >/dev/null 2>&1; wait_leader; }
for _ in $(seq 1 30); do [ "$(peers_with leader)" = $S1 ] && break; sleep 1; done
rec raft-remove-peer-id text operator raft remove-peer -id=$S3
for _ in $(seq 1 30); do [ "$(consul operator raft list-peers | tail -n +2 | wc -l)" = 2 ] && break; sleep 1; done
rec raft-list-peers-after-remove peers operator raft list-peers

# ---- 10. info, version
rec info info info
rec version text version
rec version-json text version -format=json
rec version-bad-format text version -format=bogus

# ---- 11. validate (throw-away container, no network)
validate() { # NAME args...  (paths are under /c, the committed fixtures/cli/config)
    local name=$1
    shift
    [[ $name =~ $ONLY ]] || return 0
    printf 'consul' >"$OUT/$name.cmd"
    printf ' %q' "$@" >>"$OUT/$name.cmd"
    echo >>"$OUT/$name.cmd"
    # shellcheck disable=SC2086 # word splitting intended
    podman run --rm --network none -v "$HERE/config:/c:ro,Z" $VALIDATE "$@" </dev/null >"$TMP/o" 2>"$TMP/e"
    echo $? >"$OUT/$name.code"
    python3 -I "$HERE/normalise.py" text <"$TMP/o" >"$OUT/$name.stdout"
    python3 -I "$HERE/normalise.py" text <"$TMP/e" >"$OUT/$name.stderr"
}
validate validate-ok-hcl validate /c/ok.hcl
validate validate-ok-json validate /c/ok.json
validate validate-quiet validate -quiet /c/ok.hcl
validate validate-bad-type validate /c/bad-type.hcl
validate validate-unknown-key validate /c/unknown-key.hcl
validate validate-bad-syntax validate /c/bad-syntax.hcl
validate validate-missing validate /c/nonexistent.hcl
validate validate-no-args validate
validate validate-wrong-format validate -config-format=json /c/ok.hcl
validate validate-directory validate /c/dir-ok
validate validate-two-files validate /c/ok.hcl /c/ok.json
echo "recorded $(find "$OUT" -name "*.cmd" | wc -l) cases into $OUT" >&2
