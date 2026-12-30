#!/bin/sh
# compat-snapshot: from Consul to unsu and back (SNAP-004). unsu restores the archive recorded from Consul,
# writes to the state and saves it; a real Consul 2.1.1 restores that, saves it again and is restarted.
#   fixtures/snapshot/compat.sh
# What may differ is in compat-known-failures.txt. The answers and the logs stay in target/snapshot/out/.
# The archives do not: they hold the private key of the recorded cluster's CA.
set -eu
cd "$(dirname "$0")/../.."
RECORDED=fixtures/snapshot/consul-2.1.1
OUT=target/snapshot/out
# A compose project of its own, as in fixtures/api/compat.sh.
PROJECT=unsu-compat-snapshot
UNSU=${PROJECT}_snap-unsu_1
CONSUL=${PROJECT}_snap-consul_1
[ -z "$(podman ps -q --filter "name=^${PROJECT}_")" ] || {
    echo "compat.sh: containers of $PROJECT are running: another run, or \`./dev compose -p $PROJECT --profile snapshot down -v\`" >&2
    exit 1
}
ARCHIVES=target/snapshot/archives
down() { ./dev compose -p "$PROJECT" --profile snapshot down -v >/dev/null 2>&1 || true; }
end() {
    code=$?
    podman logs "$CONSUL" >"$OUT/snap-consul.log" 2>&1 || true
    cp target/snapshot/snap-unsu/log "$OUT/snap-unsu.log" || true
    down
    rm -rf "$ARCHIVES"
    exit $code
}

rm -rf "$OUT" "$ARCHIVES"
mkdir -p "$OUT" "$ARCHIVES" target/snapshot/snap-unsu
./dev sh -c 'cargo build -p unsu -p xtask && install -D /cache/target/debug/unsu target/snapshot/bin/unsu'
trap end EXIT
trap 'exit 130' INT TERM

fail() { echo "compat.sh: $1" >&2; exit 1; }
# Waits until command "$@" is true.
wait_for() {
    n=0
    until "$@"; do
        n=$((n + 1))
        [ $n -le 60 ] || fail "no success in 60 s: $*"
        sleep 1
    done
}
start() { ./dev compose -p "$PROJECT" --profile snapshot up -d "$1" >>"$OUT/compose.log" 2>&1; }
# Whether the server in container $1 leads and has registered itself: then it does not do so soon after the
# restore. Nodes whose agents are no members are reaped some time after it, by unsu 60 s after (M8-Q15), by
# Consul at the next tick, 60 s after it was elected. So what follows a restore has to be quick.
is_settled() { podman exec "$1" curl -sf "localhost:8500/v1/health/node/$2" | grep -q serfHealth; }
# Whether Consul has written its own node again, which the restore took away: it does so within seconds.
has_own_node() { podman exec "$CONSUL" curl -sf localhost:8500/v1/catalog/nodes | grep -q '"snap-consul"'; }
# Restores archive $3 and saves archive $4 with the command $2 in container $1.
restore() { podman exec -i "$1" sh -c "cat >/tmp/in.snap && $2 snapshot restore /tmp/in.snap" <"$3"; }
save() {
    podman exec "$1" sh -c "$2 snapshot save /tmp/out.snap"
    podman exec "$1" cat /tmp/out.snap >"$3"
}
# The oracle of the server at address $1 into $OUT/$2.json.
oracle() {
    NETWORK=${PROJECT}_snapshot ./dev sh -c "mkdir -p $OUT/$2 && BASE=http://$1:8500 fixtures/snapshot/oracle.sh $OUT/$2"
}
in_dev() { ./dev sh -c "$1"; }

# 1. unsu restores what Consul saved.
start snap-unsu
wait_for is_settled "$UNSU" snap-unsu
restore "$UNSU" /opt/unsu/unsu "$RECORDED/snapshot.snap"
oracle 10.89.246.11 unsu
# 2. unsu writes: a round trip without that would also pass if unsu only copied the file.
podman exec -i "$UNSU" sh -eu >"$OUT/writes.log" <<'EOF'
api() { curl -sSf -X "$1" "localhost:8500/v1/$2" ${3:+--data "$3"}; echo; }
api PUT kv/unsu/new 'written by unsu'
api PUT kv/app/config/a changed
api DELETE kv/tmp/y
api PUT catalog/register '{"Node":"ext-1","Address":"10.99.0.1","SkipNodeUpdate":true,
  "Service":{"ID":"unsu-1","Service":"unsu-svc","Tags":["new"],"Port":4711,"Meta":{"by":"unsu"}},
  "Check":{"CheckID":"unsu-c","Name":"new","Status":"warning","Output":"o","ServiceID":"unsu-1"}}'
api PUT session/create '{"Node":"ext-1","Name":"unsu-s","NodeChecks":[]}' | tee /tmp/session
session=$(sed 's/.*"ID": *"\([^"]*\)".*/\1/' /tmp/session)
api PUT "kv/unsu/lock?acquire=$session" held
api POST query '{"Name":"unsu-q","Service":{"Service":"unsu-svc","Tags":["new"]},"DNS":{"TTL":"5s"}}'
api PUT operator/autopilot/configuration '{"CleanupDeadServers":true,"LastContactThreshold":"250ms",
  "MaxTrailingLogs":321,"MinQuorum":0,"ServerStabilizationTime":"15s","RedundancyZoneTag":"zone"}'
EOF
! grep -q false "$OUT/writes.log" || fail "a write was refused"
oracle 10.89.246.11 written
save "$UNSU" /opt/unsu/unsu "$ARCHIVES/unsu.snap"
# 3. Consul restores what unsu saved.
start snap-consul
wait_for is_settled "$CONSUL" snap-consul
restore "$CONSUL" consul "$ARCHIVES/unsu.snap" || fail "Consul refused the archive of unsu"
wait_for has_own_node
oracle 10.89.246.12 consul
podman exec "$CONSUL" curl -sSf localhost:8500/v1/connect/ca/roots >"$OUT/roots.json"
# 4. and 5. Consul saves.
save "$CONSUL" consul "$ARCHIVES/consul.snap"
in_dev "for a in unsu consul; do
    target/snapshot/bin/unsu snapshot inspect -format=json $ARCHIVES/\$a.snap >$OUT/inspect-\$a.json
    cargo xtask fixtures snapshot-records $ARCHIVES/\$a.snap >$OUT/records-\$a.json
done
cargo xtask fixtures snapshot-records $RECORDED/snapshot.snap >$OUT/records-recorded.json"
# 6. Consul is restarted. It is a new leader then, which reaps at once: only what no agent holds is compared.
podman restart -t 10 "$CONSUL" >/dev/null
wait_for is_settled "$CONSUL" snap-consul
oracle 10.89.246.12 restart

root=$(sed -n 's/.*"ActiveRootID": *"\([^"]*\)".*/\1/p' "$OUT/roots.json" | head -n 1)
is_recorded=false
[ -z "$root" ] || ! tar -xzOf "$RECORDED/snapshot.snap" state.bin | grep -qaF "$root" || is_recorded=true
# Two parts have their members as names of their own, so that the list cannot hide more than it says: the
# nodes, and what a type counts above the number in unsu's file: `count/Register +1`.
cat >"$OUT/merge.jq" <<'EOF'
def under(p): with_entries(.key |= p + .);
def by_node: . as $all | del(."/v1/catalog/nodes")
  + ($all."/v1/catalog/nodes" // [] | map({key: "/v1/catalog/nodes/\(.Node)", value: .}) | from_entries);
def counts: .Stats | map({key: .Name, value: .Count}) | from_entries;
def above($saved): with_entries((.value - ($saved[.key] // 0)) as $more
  | if $saved[.key] and $more > 0
    then {key, value: $saved[.key]}, {key: "\(.key) +\($more)", value: $more} else . end);
def ca: with_entries(select(.key | IN("13", "14", "15"))); # snapshot.md §5
def unheld: with_entries(select(.key | test("/ext-|/web|/v1/query|/autopilot/|/v1/kv/app/")));
($unsu[0] | by_node | under("unsu")) + ($consul[0] | by_node | under("consul"))
  + ($restart[0] | by_node | unheld | under("restart"))
  + ($inspect[0] | counts | above($saved[0] | counts) | under("count/"))
  + ($records[0] | ca | under("ca/")) + {"ca/root": $root}
EOF
in_dev "cd $OUT
merge() { jq -S -n -f merge.jq --slurpfile saved inspect-unsu.json --slurpfile unsu \$1 --slurpfile consul \$2 \
    --slurpfile restart \$3 --slurpfile inspect \$4 --slurpfile records \$5 --argjson root \"\$6\"; }
merge /work/$RECORDED/oracle.json written/oracle.json written/oracle.json inspect-unsu.json records-recorded.json \
    '{\"active\":1,\"recorded\":true}' >expected.json
active=\$(jq '[.Roots[] | select(.Active)] | length' roots.json)
merge unsu/oracle.json consul/oracle.json restart/oracle.json inspect-consul.json records-consul.json \
    \"{\\\"active\\\":\$active,\\\"recorded\\\":$is_recorded}\" >actual.json
cd /work && cargo xtask fixtures compat-snapshot --recorded $OUT/expected.json --actual $OUT/actual.json \
    --known fixtures/snapshot/compat-known-failures.txt"
