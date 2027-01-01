#!/bin/sh
# CHK-001: the recorded cases of checks with agents of unsu, against what Consul did (compare.py; unsu-known.txt).
# Usage: checks.sh [CASE...]. The logs are in target/checks/logs/ afterwards. target.py needs Python's hpack, bench.py openssl and nft.
# What the agents and their scripts write is in memory: a slow disk made scripts run into their timeout.
set -eu
cd "$(dirname "$0")/../../.."
python3 -B fixtures/server/m11/compare.py --self-test
./dev sh -c 'cargo build -p unsu && install -D /cache/target/debug/unsu target/checks/unsu'
rm -rf target/checks/logs
mkdir -p target/checks/logs
STATE=$(mktemp -d /dev/shm/unsu-checks.XXXXXX)
trap 'podman unshare rm -rf "$STATE"' EXIT
export UNSU_ALL=target/checks/unsu LOGS=target/checks/logs STATE
[ $# -gt 0 ] || set -- c1 c1tls c1time c1alias c1docker c2count c2script c2off c2gone c3again c3restart
bad=
for case; do
    # A machine that stands still for seconds moves what a case does, so one that differs has a second try.
    for try in 1 2; do
        if python3 -B "fixtures/server/m11/$case.py" 1 && python3 -B fixtures/server/m11/compare.py "$LOGS" "$case"; then
            continue 2
        fi
        echo "$case: try $try failed"
        [ ! -f "$LOGS/$case-1.txt" ] || mv "$LOGS/$case-1.txt" "$LOGS/$case-1.failed-$try"
    done
    bad="$bad $case"
done
[ -z "$bad" ] || echo "failed:$bad"
[ -z "$bad" ]
