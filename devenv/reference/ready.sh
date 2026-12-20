#!/bin/sh
# Waits until the unsu reference cluster is up: a leader, 4 alive members, datacenter unsu-ref.
# Usage: ready.sh [--timeout SECONDS]   (default 60). Exit 0 when ready, else 1 with "ready: <reason>".
set -u

BASE=http://localhost:8500
timeout=60
if [ "${1:-}" = "--timeout" ]; then
    timeout=${2:?ready: --timeout needs a value}
fi

reason=
check() {
    reason="no agent on localhost:8500"
    leader=$(curl -sf "$BASE/v1/status/leader") || return 1
    self=$(curl -sf "$BASE/v1/agent/self") || return 1
    dc=$(printf '%s' "$self" | sed -n 's/.*"Datacenter": *"\([^"]*\)".*/\1/p' | head -n 1)
    if [ "$dc" != "unsu-ref" ]; then
        reason="datacenter ${dc:-unknown}, expected unsu-ref"
        return 1
    fi
    if [ "$leader" = '""' ]; then
        reason="no leader elected"
        return 1
    fi
    members=$(curl -sf "$BASE/v1/agent/members") || return 1
    # Status 1 is "alive" in the members API.
    alive=$(printf '%s' "$members" | grep -o '"Status": *1' | wc -l)
    if [ "$alive" -ne 4 ]; then
        reason="$alive of 4 members alive"
        return 1
    fi
    return 0
}

deadline=$(($(date +%s) + timeout))
while ! check; do
    if [ "$(date +%s)" -ge "$deadline" ]; then
        echo "ready: $reason" >&2
        exit 1
    fi
    sleep 1
done
