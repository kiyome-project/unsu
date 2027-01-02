#!/bin/sh
# SEC-004: no secret is in what an agent writes, on a cluster of unsu in which all log at level trace. Three servers and a client agent with a mark
# in each secret of their config (secrets.py) get all cases of fixtures/api and fixtures/cli with a marked token, while
# `monitor` and `debug` run at each. Then their logs, what the two wrote, and the output of the commands are searched.
#   fixtures/server/m13/secrets.sh [SCENARIO ...]       such as `kv`; all without a name
# What was searched stays in target/compat/secrets/. Never beside fixtures/*/compat.sh: the addresses are the same.
set -eu
cd "$(dirname "$0")/../../.."
OUT=target/compat
PROJECT=unsu-compat
SERVERS=unsu CLIENT=unsu
# shellcheck source=fixtures/api/compat-cluster.sh
. fixtures/api/compat-cluster.sh
if [ $# -eq 0 ]; then
    for file in fixtures/api/scenarios/*.toml; do set -- "$@" "$(basename "$file" .toml)"; done
fi
marks() { python3 -I -B fixtures/server/m13/secrets.py "$@"; }
IMAGE=$(sed -n 's/^image = "\(.*\)"$/\1/p' devenv/image.lock)@$(sed -n 's/^digest = "\(.*\)"$/\1/p' devenv/image.lock)
AGENT=http://10.89.240.31:8500
NODES="$SERVER_1 ${PROJECT}_compat-server-2_1 ${PROJECT}_compat-server-3_1 $CLIENT_1"
TOKEN=$(marks token)

marks --self-test
rm -rf "$OUT/secrets" "$OUT/scenarios" "$OUT/conf"
mkdir -p "$OUT/secrets/api" "$OUT/secrets/cli" "$OUT/scenarios" "$OUT/conf"
./dev sh -c "cargo build -p unsu -p xtask && install -D /cache/target/debug/unsu $OUT/bin/unsu"
marks config >"$OUT/conf/secrets.hcl"
# record.sh takes the program as one word.
printf '#!/bin/sh\nCONSUL_HTTP_TOKEN=%s exec /opt/unsu/unsu "$@"\n' "$TOKEN" >"$OUT/bin/marked"
chmod +x "$OUT/bin/marked"
# The next compat.sh starts with the same directory.
trap 'down; rm -rf "$OUT/conf" "$OUT/bin/marked"' EXIT
down
./dev compose -p "$PROJECT" --profile "$PROFILE" up -d >"$OUT/secrets/compose" 2>&1
on_server env CONSUL_HTTP_TOKEN="$TOKEN" sh -s <devenv/reference/ready.sh
for node in $NODES; do
    podman exec "$node" /opt/unsu/marked monitor -log-level=trace >"$OUT/secrets/$node.monitor" 2>&1 &
    # It ends with an INT, as Ctrl-C does it, and then writes the archive.
    podman exec -w /tmp "$node" /opt/unsu/marked debug -duration=2h -output=marked >"$OUT/secrets/$node.debug" 2>&1 &
done
record() {
    marks scenario "fixtures/api/scenarios/$1.toml" >"$OUT/scenarios/$1.toml"
    NETWORK=${PROJECT}_ref ./dev cargo xtask fixtures record --target "$AGENT" --out "$OUT/secrets/api" "$OUT/scenarios/$1.toml"
}
# operator-raft takes server-3 out of Raft. That goes on to answer stale reads, with what it had: so it is the last of all.
last=
for name; do
    if [ "$name" = operator-raft ]; then last=$name; else record "$name"; fi
done
CLUSTER=running CONTAINER=$CLIENT_1 PROGRAM=/opt/unsu/marked ADDR=$AGENT \
    VALIDATE="-v $PWD/$OUT/bin:/opt/unsu:ro,z $IMAGE /opt/unsu/unsu" \
    timeout --foreground -k 10 900 fixtures/cli/record.sh "$PWD/$OUT/secrets/cli"
[ -z "$last" ] || record "$last"
for node in $NODES; do
    podman exec "$node" pkill -INT -f 'unsu debug' || { echo "secrets.sh: no debug runs at $node any more" >&2; exit 1; }
done
n=0
for node in $NODES; do
    until podman cp "$node:/tmp/marked.tar.gz" "$OUT/secrets/$node.tar.gz" 2>/dev/null; do
        n=$((n + 1))
        [ $n -le 60 ] || { echo "secrets.sh: no archive at $node" >&2; exit 1; }
        sleep 1
    done
done
keep_agent_logs "$OUT/secrets/logs"
down
wait
# That it was no search in the empty. unsu itself has no line at trace, so those at debug show that the level was on.
for file in "$OUT"/secrets/logs/* "$OUT"/secrets/*.monitor; do
    grep -q DEBUG "$file" || { echo "secrets.sh: nothing at debug in $file" >&2; exit 1; }
done
# The positive control: what was asked is in the recordings, and would be found.
marks search "$OUT/secrets/api" >/dev/null && { echo "secrets.sh: the cases were not asked with the token" >&2; exit 1; }
marks search "$OUT/secrets" api
