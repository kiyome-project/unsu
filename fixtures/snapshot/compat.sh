#!/bin/sh
# compat-snapshot: from Consul to unsu and back (SNAP-004). unsu restores an archive recorded from Consul,
# writes to the state and saves it; a real Consul 2.1.1 restores that, saves it again and is restarted. Once
# with the archive consul-2.1.1, and once with consul-2.1.1-acl and a Consul that has ACLs on. Compared are the
# answers and every record of the saves.
#   fixtures/snapshot/compat.sh
# What may differ is in compat-known-failures.txt. The answers and the logs stay in target/snapshot/out/.
# The archives, the tokens and the answers that hold them do not, nor does the data of unsu.
set -eu
cd "$(dirname "$0")/../.."
OUT=target/snapshot/out
CONF=target/snapshot/conf
# Archives with the private key of the recorded cluster's CA, and tokens.
SECRET=target/snapshot/secret
# A compose project of its own, as in fixtures/api/compat.sh.
PROJECT=unsu-compat-snapshot
UNSU=${PROJECT}_snap-unsu_1
CONSUL=${PROJECT}_snap-consul_1
[ -z "$(podman ps -q --filter "name=^${PROJECT}_")" ] || {
    echo "compat.sh: containers of $PROJECT are running: another run, or \`./dev compose -p $PROJECT --profile snapshot down -v\`" >&2
    exit 1
}
# Before anything of another run in this directory is touched.
mkdir -p target
exec 9>target/compat-snapshot.lock
flock -n 9 || { echo "compat.sh: another run in this directory" >&2; exit 1; }
down() { ./dev compose -p "$PROJECT" --profile snapshot down -v >/dev/null 2>&1 || true; }
keep_logs() {
    podman logs "$CONSUL" >"$OUT/$round-consul.log" 2>&1 || true
    cp target/snapshot/snap-unsu/log "$OUT/$round-unsu.log" || true
}
end() {
    code=$?
    trap '' INT TERM
    [ -z "$round" ] || keep_logs
    # What stays may become an artifact, but only with the file `searched`. Before `down`, which takes its time.
    found=0
    grep -rqF -f "$SECRET/values" "$OUT" || found=$?
    if [ $found -eq 1 ]; then
        : >"$OUT/searched"
    else
        echo "compat.sh: a token got into $OUT, or the search for one failed: it is removed" >&2
        rm -rf "$OUT"
        code=1
    fi
    down
    rm -rf "$SECRET" target/snapshot/snap-unsu
    exit $code
}

rm -rf "$OUT" "$SECRET" "$CONF" target/snapshot/snap-unsu
mkdir -p "$OUT" "$CONF" target/snapshot/snap-unsu
mkdir -m 700 "$SECRET"
./dev sh -c 'export CARGO_INCREMENTAL=0; cargo build -p unsu -p xtask && install -D /cache/target/debug/unsu target/snapshot/bin/unsu'
round=
trap end EXIT
trap 'exit 130' INT TERM

fail() { echo "compat.sh: $round: $1" >&2; exit 1; }
# Waits until command "$@" is true.
wait_for() {
    n=0
    until "$@"; do
        n=$((n + 1))
        [ $n -le 60 ] || fail "no success in 60 s: $*"
        sleep 1
    done
}
# What podman leaves running does not get the lock.
start() { ./dev compose -p "$PROJECT" --profile snapshot up -d "$1" >>"$OUT/compose.log" 2>&1 9>&-; }
in_dev() { ./dev sh -euc "export CARGO_INCREMENTAL=0; $1"; }
on_unsu() { podman exec -i "$UNSU" sh -euc "$1"; }
# With the token of use_token, if there is one.
on_consul() {
    podman exec -i "$CONSUL" sh -euc "export CURL_HOME=/tmp
        [ ! -f /tmp/token ] || export CONSUL_HTTP_TOKEN_FILE=/tmp/token
        $1"
}
# Makes the token on stdin that of on_consul.
use_token() {
    # shellcheck disable=SC2016 # expanded in the container
    on_consul 'umask 077; cat >/tmp/token; printf "header = \"X-Consul-Token: %s\"\n" "$(cat /tmp/token)" >/tmp/.curlrc'
}
# The management token of the new cluster: without it nothing can be restored there.
bootstrap() {
    on_consul 'curl -sf -X PUT localhost:8500/v1/acl/bootstrap' 2>/dev/null |
        sed -n 's/.*"SecretID": *"\([^"]*\)".*/\1/p' >"$SECRET/new-token"
    [ -s "$SECRET/new-token" ]
}
# Whether the server leads and has registered itself: then it does not do so soon after the restore. Nodes
# whose agents are no members are reaped some time after that, by unsu 60 s after the restore (M8-Q15), by
# Consul 60 s after it began to lead (snapshot.md §11). So what follows a restore has to be quick.
is_settled() { "on_$1" "curl -sf localhost:8500/v1/health/node/snap-$1" | grep -q serfHealth; }
# The oracle of the server at address $1 into $OUT/$round/$2/, with the token in the home $3.
oracle() {
    NETWORK=${PROJECT}_snapshot ./dev sh -c "mkdir -p $OUT/$round/$2 && export BASE=http://$1:8500 &&
        CURL_HOME=/work/$SECRET/$3 fixtures/snapshot/oracle.sh $OUT/$round/$2"
}
# The other half of it, with ACLs. The raw answers hold the tokens.
oracle_acl() {
    NETWORK=${PROJECT}_snapshot ./dev sh -c "mkdir $SECRET/acl && cp $OUT/$round/consul/oracle.raw.json $SECRET/acl/ &&
        BASE=http://10.89.246.12:8500 fixtures/snapshot/oracle-acl.sh $SECRET/acl $SECRET &&
        cp $SECRET/acl/oracle-acl.json $SECRET/acl/oracle-limited.json $SECRET/acl/oracle-none.json $OUT/$round/consul/"
}
# The server management token in archive $1, the one ACL secret that no route shows (snapshot.md §11).
management_token() {
    tar -xzOf "$1" state.bin | tr -cs '[:print:]' '\n' | grep -A 6 server-management-token |
        grep -oE '[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}' >>"$SECRET/values" || fail "no server management token in an archive"
}

# unsu saves, into $SECRET/$1.snap.
save_unsu() {
    on_unsu "/opt/unsu/unsu snapshot save /tmp/$1.snap"
    on_unsu "cat /tmp/$1.snap" >"$SECRET/$1.snap"
}

# The whole way, $1 (`plain` or `acl`) with the archive in $2.
there_and_back() {
    round=$1
    mkdir "$OUT/$round"
    # 1. unsu restores what Consul saved.
    start snap-unsu
    wait_for is_settled unsu
    on_unsu 'cat >/tmp/in.snap; /opt/unsu/unsu snapshot restore /tmp/in.snap' <"$2/snapshot.snap"
    oracle 10.89.246.11 unsu none
    save_unsu before
    # 2. unsu writes: a round trip without that would also pass if unsu only copied the file. The token `limited`
    # reads none of it, so its answers are still the recorded ones.
    podman exec -i "$UNSU" sh -eu >"$OUT/$round/writes.txt" <<'EOF'
api() { curl -sSf -X "$1" "localhost:8500/v1/$2" ${3:+--data "$3"}; echo; }
api PUT kv/unsu/new 'written by unsu'
api PUT kv/app/config/b changed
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
    ! grep -q false "$OUT/$round/writes.txt" || fail "a write was refused"
    oracle 10.89.246.11 written none
    save_unsu unsu
    # 3. Consul restores what unsu saved. From then on the tokens of the archive count.
    start snap-consul
    if [ "$round" = acl ]; then
        wait_for bootstrap
        cat "$SECRET/new-token" >>"$SECRET/values"
        use_token <"$SECRET/new-token"
    fi
    wait_for is_settled consul
    on_consul 'cat >/tmp/in.snap; consul snapshot restore /tmp/in.snap' <"$SECRET/unsu.snap" ||
        fail "Consul refused the archive of unsu"
    [ "$round" = plain ] || use_token <"$SECRET/token"
    oracle 10.89.246.12 consul management
    [ "$round" = plain ] || oracle_acl
    on_consul 'curl -sSf localhost:8500/v1/connect/ca/roots' >"$OUT/$round/roots.json"
    # 4. and 5. Consul saves.
    on_consul 'consul snapshot save /tmp/out.snap'
    on_consul 'cat /tmp/out.snap' >"$SECRET/consul.snap"
    if [ "$round" = acl ]; then
        for a in "$2/snapshot.snap" "$SECRET/unsu.snap" "$SECRET/consul.snap"; do management_token "$a"; done
    fi
    in_dev "for a in before unsu consul; do
        cargo xtask fixtures snapshot-records $SECRET/\$a.snap >$OUT/$round/records-\$a.json
    done
    cargo xtask fixtures snapshot-records $2/snapshot.snap >$OUT/$round/records-recorded.json"
    # 6. Consul is restarted. It is a new leader then, which reaps at once: only what no agent holds is compared.
    podman restart -t 10 "$CONSUL" >/dev/null
    wait_for is_settled consul
    oracle 10.89.246.12 restart management

    root=$(sed -n 's/.*"ActiveRootID": *"\([^"]*\)".*/\1/p' "$OUT/$round/roots.json" | head -n 1)
    is_recorded=false
    [ -z "$root" ] || ! tar -xzOf "$2/snapshot.snap" state.bin | grep -qaF "$root" || is_recorded=true
    # What is expected and what came, in files of the same names.
    in_dev "cd $OUT/$round
    mkdir expected actual
    cp /work/$2/oracle.json expected/unsu.json; cp unsu/oracle.json actual/unsu.json
    cp written/oracle.json expected/consul.json; cp consul/oracle.json actual/consul.json
    cp written/oracle.json expected/restart.json; cp restart/oracle.json actual/restart.json
    cp records-recorded.json expected/saved.json; cp records-before.json actual/saved.json
    cp records-recorded.json expected/kept.json; cp records-unsu.json actual/kept.json
    cp records-unsu.json expected/records.json; cp records-consul.json actual/records.json
    echo '{\"active\":1,\"recorded\":true}' >expected/root.json
    jq '{active: [.Roots[] | select(.Active)] | length, recorded: $is_recorded}' roots.json >actual/root.json
    for i in acl limited none; do
        if [ $round = acl ]; then
            cp /work/$2/oracle-\$i.json expected/; cp consul/oracle-\$i.json actual/
        else
            echo {} | tee expected/oracle-\$i.json >actual/oracle-\$i.json
        fi
    done
    for i in expected actual; do
        jq -n -f ../merge.jq --arg round $round --arg side \$i --slurpfile recorded records-recorded.json \
            --slurpfile unsu \$i/unsu.json --slurpfile consul \$i/consul.json --slurpfile restart \$i/restart.json \
            --slurpfile acl \$i/oracle-acl.json --slurpfile limited \$i/oracle-limited.json --slurpfile none \$i/oracle-none.json \
            --slurpfile saved \$i/saved.json --slurpfile kept \$i/kept.json --slurpfile records \$i/records.json --slurpfile root \$i/root.json >\$i.json
    done"
    keep_logs
    down
    round=
}

# A server writes its own node again after a restore, unsu at once and Consul at any time (snapshot.md §11): it
# is left out by its name. Of the Index records that this changes only the presence is compared, and so for the
# two records of the server management token, which Consul draws anew. Consul gets the node of unsu with the file;
# only its coordinate can come between the last question to unsu and the save.
cat >"$OUT/merge.jq" <<'EOF'
def under(p): with_entries(.key |= p + .);
def less_node($name): walk(if type == "array" then map(select((type == "object"
  and (.Node | if type == "object" then .Node else . end) == $name) | not)) else . end);
def less_coordinate($name): ."/v1/coordinate/nodes" |= map(select(.Node != $name));
def only_presence($names): with_entries(if .key | IN($names[]) then .value = "present" else . end);
def of_a_node: ["checks", "coordinates", "nodes", "services", "service_kind.typical"
  | "16/" + ., "16/peer.~:" + .] + ["16/peer.~:service.consul"];
def less_own_records($name): with_entries(select(.key | contains($name) | not)) | only_presence(of_a_node);
# Consul also wrote the serial of its CA again once, between the restore and its save (CI, 2026-12-30).
def less_drawn: only_presence(["16/connect-ca-builtin-serial"])
  | if $round == "acl" then only_presence(["16/system-metadata", "31/server-management-token"]) else . end;
# What step 2 writes: each of these records is another one then, or gone, or new.
def written: ["0/ext-1/Service/unsu-1", "0/ext-1/Check/unsu-c", "2/unsu/new", "2/unsu/lock", "2/app/config/b",
  "2/tmp/y", "5/tmp/y", "3/unsu-s", "7/unsu-q", "9"];
def less_written: with_entries(select(.key | IN(written[], "16/peer.~:service.unsu-svc") | not))
  | only_presence(["kind_service_names.typical", "kvs", "prepared-queries", "sessions", "tombstones",
    "peer.~:node.ext-1" | "16/" + .]);
def arrived: . as $now | [written[] | {(.): ($side == "expected" or $now[.] != $recorded[0][.])}] | add;
def unheld: with_entries(select(.key | test("/ext-|/web|/v1/query|/autopilot/|/v1/kv/app/")));
($unsu[0] | less_node("snap-unsu") | under("unsu"))
  + ($consul[0] | less_node("snap-consul") | less_coordinate("snap-unsu") | under("consul"))
  + ($restart[0] | unheld | under("restart"))
  + ($acl[0] | under("consul")) + ($limited[0] | under("limited")) + ($none[0] | under("none"))
  + ($saved[0] | less_own_records("snap-unsu") | under("saved/"))
  + ($kept[0] | arrived | under("written/"))
  + ($kept[0] | less_own_records("snap-unsu") | less_written | under("kept/"))
  + ($records[0] | less_own_records("snap-consul") | less_drawn | under("record/")) + {"ca/root": $root[0]}
  | under($round + "/")
EOF

# The tokens first: they are searched for whenever the script ends.
ACL=fixtures/snapshot/consul-2.1.1-acl
in_dev "cd $SECRET
jq -r '.\"/v1/acl/tokens\"[].SecretID | select(test(\"^[0-9a-f]{8}-\"))' /work/$ACL/oracle-acl.raw.json >values
secret() { jq -j --arg d \"\$1\" '.\"/v1/acl/tokens\"[] | select(.Description == \$d).SecretID' /work/$ACL/oracle-acl.raw.json; }
secret 'Bootstrap Token (Global Management)' >token
mkdir management limited none
printf 'header = \"X-Consul-Token: %s\"\n' \"\$(cat token)\" >management/.curlrc
printf 'header = \"X-Consul-Token: %s\"\n' \"\$(secret limited)\" >limited/.curlrc
: >none/.curlrc"
there_and_back plain fixtures/snapshot/consul-2.1.1
sed -n '/^acl {/,$p' "$ACL/server.hcl" >"$CONF/acl.hcl"
there_and_back acl "$ACL"

in_dev "jq -s add $OUT/plain/expected.json $OUT/acl/expected.json >$OUT/expected.json
jq -s add $OUT/plain/actual.json $OUT/acl/actual.json >$OUT/actual.json
cargo xtask fixtures compat-snapshot --recorded $OUT/expected.json --actual $OUT/actual.json \
    --known fixtures/snapshot/compat-known-failures.txt"
