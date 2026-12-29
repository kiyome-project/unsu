#!/usr/bin/env bash
# The WAN pool of one datacenter with three Consul 2.1.1 servers that join over LAN only (docs/protocol/gossip.md 2.1).
#   run.sh ITEM RUN     writes logs/ITEM-RUN.txt; the items are below; RUN is 1 or 2
# Black box: compose.yaml on an `--internal` network of its own, joins by address. Needs podman-compose; about 1 to 4 minutes.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ITEM=$1 RUN=${2:-1} LATE=0
export SECONDS_TO_RUN=60 S1='' S2='' S3=''
case $ITEM in
    default) SECONDS_TO_RUN=150 ;;                                             # nothing about WAN is configured
    late) LATE=20 ;;                                                           # s3 starts 20 s after the others
    off) S1='ports{serf_wan=-1}' S2=$S1 S3=$S1 ;;                              # no WAN port on any server
    off-one) SECONDS_TO_RUN=150 S2='ports{serf_wan=-1}' ;;                     # none on s2
    other) SECONDS_TO_RUN=200 S2='ports{serf_wan=9302}' S3='advertise_addr_wan="10.92.79.99"' ;; # another port; an address nobody has
    shut) SECONDS_TO_RUN=240 S2='serf_wan="127.0.0.1"' ;;                      # s2 advertises 8302 and nobody can reach it
    *) echo "unknown item $ITEM" >&2 && exit 2 ;;
esac
trap 'sh "$HERE/teardown.sh" >/dev/null 2>&1 || true; rm -rf "${TMP:-}"' EXIT
sh "$HERE/teardown.sh" >/dev/null 2>&1 || true
TMP=$(mktemp -d)
cd "$HERE"
podman-compose up -d t1 t2 t3 >/dev/null 2>&1
podman-compose up --no-start --no-recreate s1 s2 s3 >/dev/null 2>&1 || true
if [ "$LATE" = 0 ]; then podman start m7wan-s1 m7wan-s2 m7wan-s3 >/dev/null; else
    podman start m7wan-s1 m7wan-s2 >/dev/null
    sleep "$LATE"
    podman start m7wan-s3 >/dev/null
fi
sleep $((SECONDS_TO_RUN - LATE - 12))
{
    for s in s1 s2 s3; do
        for flags in "-wan" "-wan -detailed"; do
            echo "## $s: consul members $flags"
            # shellcheck disable=SC2086 # two flags
            podman exec "m7wan-$s" consul members $flags 2>&1 || echo "exit $?"
        done
    done
} >"$TMP/cli"
for n in 1 2 3; do until podman logs "m7wan-t$n" | grep -q "port 8300, first byte"; do sleep 1; done; done
for n in 1 2 3; do
    podman logs "m7wan-t$n" >"$TMP/t$n"
    at=$(podman inspect -f '{{.State.StartedAt.UnixMilli}}' "m7wan-s$n")
    echo "$((at / 1000)).$(printf %03d $((at % 1000))) s$n container started" >"$TMP/start$n"
done
{
    echo "# $ITEM, run $RUN: seconds since the start of the first server. tcp and udp: what that server sent"
    python3 -I tap.py merge "$(cut -d' ' -f1 "$TMP"/start? | sort -n | head -n 1)" "$TMP"/t? "$TMP"/start?
    cat "$TMP/cli"
    for s in s1 s2 s3; do
        echo "## $s: its log lines about WAN"
        podman logs "m7wan-$s" 2>&1 | grep -iE 'wan' | grep -v '^ ' || echo none
    done
} >"logs/$ITEM-$RUN.txt"
