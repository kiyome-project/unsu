#!/bin/sh
# AGT-003, CLI-001: the recorded cases of operating an agent, with agents and the program of unsu, against what Consul did
# (compare.py; unsu-known.txt). Usage: operations.sh [CASE...]. The logs are in target/operations/logs/ afterwards.
# The state of the agents is in memory, as in ../m11/checks.sh.
set -eu
cd "$(dirname "$0")/../../.."
python3 -B fixtures/server/m13/compare.py --self-test
./dev sh -c 'cargo build -p unsu && install -D /cache/target/debug/unsu target/operations/unsu'
rm -rf target/operations/logs
mkdir -p target/operations/logs
STATE=$(mktemp -d /dev/shm/unsu-operations.XXXXXX)
trap 'podman unshare rm -rf "$STATE"' EXIT
export UNSU_ALL=target/operations/unsu LOGS=target/operations/logs STATE
[ $# -gt 0 ] || set -- e2routes e2monitor e2metrics e2debug e2keys e2slow e2broken e2order e3
bad=
for case; do
    # A machine that stands still for seconds moves what a case does, so one that differs has a second try.
    for try in 1 2; do
        if python3 -B "fixtures/server/m13/$case.py" 1 && python3 -B fixtures/server/m13/compare.py "$LOGS" "$case"; then
            continue 2
        fi
        echo "$case: try $try failed"
        [ ! -f "$LOGS/$case-1.txt" ] || mv "$LOGS/$case-1.txt" "$LOGS/$case-1.failed-$try"
    done
    bad="$bad $case"
done
[ -z "$bad" ] || echo "failed:$bad"
[ -z "$bad" ]
