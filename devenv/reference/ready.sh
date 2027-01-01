#!/bin/sh
# Waits until the unsu reference cluster is up: a leader, 4 alive members, 4 passing serfHealth checks, 4 nodes
# that their agents have written, datacenter unsu-ref.
# So does the profile `compat`, asked in the container of its server-1.
# Usage: ready.sh [--timeout SECONDS]   (default 60). Exit 0 when ready, else 1 with "ready: <reason>".
# Sourced with READY_LIB=1 it only defines the parsers (used by ready_test.sh).
set -u

BASE=http://localhost:8500

# Datacenter of the leading "Config" object of /v1/agent/self (stdin); not DebugConfig's.
# shortcut: assumes Config holds no nested objects (true for 2.1.1), upgrade to jq if that changes.
config_dc() {
    sed -n 's/^[[:space:]]*{[[:space:]]*"Config": *{\([^}]*\)}.*/\1/p' | sed -n 's/.*"Datacenter": *"\([^"]*\)".*/\1/p'
}

# Number of alive members in /v1/agent/members (stdin). A tag of that name would be a string.
alive_count() {
    grep -o '"Status": *1[,}]' | wc -l
}

# Number of serfHealth checks in /v1/health/state/passing (stdin).
serf_count() {
    grep -o '"CheckID": *"serfHealth"' | wc -l
}

# Number of nodes in /v1/catalog/nodes (stdin) that their agent has written itself: what the leader registers of a
# member has no addresses. A write that is still to come moves the indexes of a scenario.
synced_count() {
    grep -o '"lan": *"' | wc -l
}

check() {
    reason="no agent on localhost:8500"
    leader=$(curl -sf --max-time 3 "$BASE/v1/status/leader") || return 1
    self=$(curl -sf --max-time 3 "$BASE/v1/agent/self") || return 1
    dc=$(printf '%s' "$self" | config_dc)
    if [ "$dc" != "unsu-ref" ]; then
        reason="datacenter ${dc:-unknown}, expected unsu-ref"
        return 1
    fi
    if [ "$leader" = '""' ]; then
        reason="no leader elected"
        return 1
    fi
    members=$(curl -sf --max-time 3 "$BASE/v1/agent/members") || return 1
    alive=$(printf '%s' "$members" | alive_count)
    if [ "$alive" -ne 4 ]; then
        reason="$alive of 4 members alive"
        return 1
    fi
    # A session needs the node's serfHealth registration ("Missing check 'serfHealth' registration").
    serf=$(curl -sf --max-time 3 "$BASE/v1/health/state/passing") || return 1
    registered=$(printf '%s' "$serf" | serf_count)
    if [ "$registered" -lt 4 ]; then
        reason="$registered of 4 serfHealth checks passing"
        return 1
    fi
    nodes=$(curl -sf --max-time 3 "$BASE/v1/catalog/nodes") || return 1
    synced=$(printf '%s' "$nodes" | synced_count)
    if [ "$synced" -lt 4 ]; then
        reason="$synced of 4 nodes written by their agent"
        return 1
    fi
    return 0
}

main() {
    timeout=60
    case $# in
        0) ;;
        2) [ "$1" = "--timeout" ] || { echo "ready: unknown argument $1" >&2; exit 1; }
           timeout=$2 ;;
        *) echo "ready: usage: ready.sh [--timeout SECONDS]" >&2; exit 1 ;;
    esac
    case $timeout in
        '' | *[!0-9]* | 0) echo "ready: --timeout needs a number" >&2; exit 1 ;;
    esac
    deadline=$(($(date +%s) + timeout))
    while ! check; do
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo "ready: $reason" >&2
            exit 1
        fi
        sleep 1
    done
}

[ -n "${READY_LIB:-}" ] || main "$@"
