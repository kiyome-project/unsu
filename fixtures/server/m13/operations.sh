#!/bin/sh
# AGT-003, CLI-001, EVT-001, WCH-001, EXEC-001: the recorded cases of operating an agent (M13), and of events, watches and `exec` (../m14), with agents and the program of unsu, against what Consul did
# (compare.py; unsu-known.txt in both directories). Usage: operations.sh [CASE...], else those of M13; f1watch needs Python's hpack. The logs are in target/operations/logs/ afterwards.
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
    at=fixtures/server/m13
    [ -f "$at/$case.py" ] || at=fixtures/server/m14
    # A machine that stands still for seconds moves what a case does, so one that differs has a second try.
    for try in 1 2; do
        if python3 -B "$at/$case.py" 1 && python3 -B fixtures/server/m13/compare.py "$LOGS" "$case"; then
            continue 2
        fi
        echo "$case: try $try failed"
        [ ! -f "$LOGS/$case-1.txt" ] || mv "$LOGS/$case-1.txt" "$LOGS/$case-1.failed-$try"
    done
    bad="$bad $case"
done
[ -z "$bad" ] || echo "failed:$bad"
[ -z "$bad" ]
