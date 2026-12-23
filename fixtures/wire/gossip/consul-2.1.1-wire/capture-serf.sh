#!/usr/bin/env bash
# M4b task 2 capture run: Serf datagrams (user event, query, queryResponse, relay), member status numbers and old-event replay against Consul 2.1.1.
# This script uses the subnet 10.89.248.0/24 (capture.sh and capture-malformed.sh share 10.89.246.0/24); two runs of the same subnet cannot run concurrently.
# Usage: capture-serf.sh <outdir>   (run it twice with two outdirs)
# Isolation: a podman --internal network (no egress), static IPs, no published ports; everything removed on exit.
set -euo pipefail
OUT=$(realpath "$1"); HERE=$(cd "$(dirname "$0")" && pwd)
CONSUL=docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04
PY=docker.io/library/python:3.15-slim@sha256:82b100fe5a2c095d1a0fa420414f8a0aff2703543f886fa20938c1b75aceeb20
NET=unsu-gossip-cap4b2; P=10.89.248
KEY=$(python3 -I -c "import base64;print(base64.b64encode(b'unsu-test-key-not-a-secret-00001').decode())")
NODES="server1 client1 client2 client3 client4 probe s1 c1 c2 c3 c4 c5 d1 d2"
cleanup() { jobs -p | xargs -r kill 2>/dev/null || true; for n in $NODES; do podman rm -f -v "$n" >/dev/null 2>&1 || true; done; podman network rm "$NET" >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cleanup
podman network create --internal --subnet $P.0/24 "$NET" >/dev/null
mkdir -p "$OUT"
agent() { # name ip [extra args...]
  local n=$1 ip=$2; shift 2
  podman run -d --name "$n" --network "$NET" --ip "$ip" "$CONSUL" agent -node="$n" -bind="$ip" -advertise="$ip" \
    -client=0.0.0.0 -data-dir=/tmp/d -log-level=trace -encrypt="$KEY" "$@" >/dev/null
}
wait_alive() { # server count
  for _ in $(seq 60); do [ "$(podman exec "$1" consul members | grep -c ' alive ' || true)" -ge "$2" ] && return; sleep 1; done; echo "members did not come up" >&2; exit 1; }
ev() { echo "$(date +%s.%N | cut -c1-14) $*" >> "$OUT/events.txt"; }
api() { podman exec "$1" curl -s "localhost:8500$2"; }
statuses() { api "$1" /v1/agent/members | grep -o '"Name":"[^"]*"\|"Status":[0-9]*' | tr -d '"' | paste -sd' '; }
evlist() { api "$1" /v1/event/list | grep -o '"Name":"[^"]*"\|"LTime":[0-9]*' | tr -d '"' | paste -sd' '; }
: > "$OUT/events.txt"

# --- Phase A: encrypted pool, a probe joins; user event, query, queryResponse, relay
agent server1 $P.10 -server -bootstrap-expect=1
sleep 4
agent client1 $P.11 -retry-join=$P.10; agent client2 $P.12 -retry-join=$P.10
wait_alive server1 3; sleep 3
podman run -d --name probe --network "$NET" --ip $P.20 -v "$HERE:/w:ro,Z" -v "$OUT:/out:Z" "$PY" python -I /w/probe-serf.py $P.20 $P.10 /out 70 >/dev/null
for _ in $(seq 20); do grep -q '"join"' "$OUT/serf-datagrams.jsonl" 2>/dev/null && break; sleep 1; done
sleep 4; ev event; podman exec server1 consul event -name=probe-ev hi > "$OUT/cmd-event.txt" 2>&1 || true
sleep 3; ev event-filtered; podman exec server1 consul event -name=probe-filt -node=client1 -service=web -tag=v1 hi2 > "$OUT/cmd-event-filtered.txt" 2>&1 || true
sleep 3; ev keyring-list; podman exec server1 consul keyring -list > "$OUT/cmd-keyring-list.txt" 2>&1 || true
sleep 3; ev probe-query; podman exec probe touch /tmp/ctl-query
sleep 12
evlist server1 > "$OUT/event-list-server1.txt"
# --- member status numbers: read `Status` from /v1/agent/members while client4 leaves (consul leave) and client2 is killed
agent client4 $P.14 -retry-join=$P.10; wait_alive server1 5; sleep 3
# a tight loop inside server1 (about 10 ms per request); one line per change of the member list: host seconds, then `name status` pairs sorted by name
podman exec -d server1 sh -c 'end=$(( $(date +%s) + 40 )); p=; while [ $(date +%s) -lt $end ]; do l=$(curl -s localhost:8500/v1/agent/members | grep -o "\"Name\":\"[^\"]*\"\|\"Status\":[0-9]*" | tr -d "\"" | paste -d" " - - | sort | paste -sd";"); [ "$l" != "$p" ] && echo "$(date +%s) $l" >> /tmp/poll.txt; p=$l; done; touch /tmp/poll.done'
sleep 3; ev leave-client4; podman exec client4 consul leave >/dev/null 2>&1 || true
sleep 6; ev kill-client2; podman kill client2 >/dev/null
sleep 22; ev poll-end
for _ in $(seq 30); do podman exec server1 test -e /tmp/poll.done && break; sleep 1; done
podman exec server1 cat /tmp/poll.txt > "$OUT/status-poll.txt"
statuses server1 > "$OUT/status-final.txt"
podman wait probe >/dev/null
for n in server1 client1; do podman logs "$n" 2>&1 | grep -E 'memberlist|serf|event' > "$OUT/log-$n.txt" || true; done
for n in server1 client1 client2 client4 probe; do podman rm -f -v "$n" >/dev/null 2>&1 || true; done

# --- Phase B: replay of old events. s1 server, c1 and c2 members, c3 new member, c1 restarted (retry-join), c2 restarted (joined by `consul join`, no retry-join)
agent s1 $P.30 -server -bootstrap-expect=1
sleep 4
agent c1 $P.31 -retry-join=$P.30; agent c2 $P.32; sleep 2; podman exec c2 consul join $P.30 >/dev/null
wait_alive s1 3; sleep 2
ev old-events; podman exec s1 consul event -name=old-1 a >/dev/null; sleep 1; podman exec s1 consul event -name=old-2 b >/dev/null; sleep 4
{ echo "s1:  $(evlist s1)"; echo "c1:  $(evlist c1)"; echo "c2:  $(evlist c2)"; } > "$OUT/replay-1-before-join.txt"
ev c3-start; agent c3 $P.33 -retry-join=$P.30; wait_alive s1 4; sleep 8
{ echo "s1:  $(evlist s1)"; echo "c3 (new member, retry-join, started after the events):  $(evlist c3)"; } > "$OUT/replay-2-new-member.txt"
podman logs c3 2>&1 | grep -iE 'event|snapshot|join' > "$OUT/log-c3.txt" || true
ev c4-c5-start; agent c4 $P.34; sleep 2; podman exec c4 consul join $P.30 >/dev/null; agent c5 $P.35 -join=$P.30; wait_alive s1 6; sleep 8
{ echo "c4 (new member, no retry-join, joined by consul join):  $(evlist c4)"; echo "c5 (new member, -join):  $(evlist c5)"; } >> "$OUT/replay-2-new-member.txt"
podman rm -f -v c4 c5 >/dev/null; sleep 1
ev kill-c1; podman kill c1 >/dev/null; sleep 3
podman exec s1 consul event -name=old-3 c >/dev/null; sleep 1; podman exec s1 consul event -name=old-4 d >/dev/null; sleep 2
ev restart-c1; podman start c1 >/dev/null; wait_alive s1 4; sleep 10
ev kill-c2; podman kill c2 >/dev/null; sleep 3
podman exec s1 consul event -name=old-5 e >/dev/null; sleep 2
ev restart-c2; podman start c2 >/dev/null; wait_alive s1 4; sleep 10
{ echo "s1:  $(evlist s1)"; echo "c1 (killed before old-3, restarted after old-4; retry-join, snapshot present):  $(evlist c1)"; echo "c2 (killed before old-5, restarted after it; no retry-join, snapshot present):  $(evlist c2)"; } > "$OUT/replay-3-restart.txt"
for n in s1 c1 c2; do podman logs "$n" 2>&1 | grep -iE 'event|snapshot|restore|reconnect' > "$OUT/log-$n.txt" || true; done
for n in s1 c1 c2 c3; do podman rm -f -v "$n" >/dev/null 2>&1 || true; done

# --- Phase C: reconnect by another member. d1 server, d2 client killed and replaced by a fresh agent of the same name and address that does not join anything:
# the only contact is d1's reconnect attempt (gossip.md 13.6; with one failed member of two, every 30 s tick attempts).
agent d1 $P.40 -server -bootstrap-expect=1; sleep 4
agent d2 $P.41 -retry-join=$P.40; wait_alive d1 2; sleep 2
ev rc-before; podman exec d1 consul event -name=rc-1 a >/dev/null; sleep 4
echo "d1:  $(evlist d1)" > "$OUT/replay-4-reconnect.txt"; echo "d2 (before the kill):  $(evlist d2)" >> "$OUT/replay-4-reconnect.txt"
ev rc-kill; podman kill d2 >/dev/null; podman rm -f -v d2 >/dev/null; sleep 2
podman exec d1 consul event -name=rc-2 b >/dev/null; sleep 1
ev rc-fresh-start; agent d2 $P.41   # fresh data directory, no join option
for _ in $(seq 60); do [ -n "$(evlist d2)" ] && break; sleep 1; done; ev rc-first-event-or-timeout; sleep 3
{ echo "d1:  $(evlist d1)"; echo "d2 (fresh agent, same name and address, no join; contacted only by d1's reconnect):  $(evlist d2)"; echo "d1 members: $(statuses d1)"; } >> "$OUT/replay-4-reconnect.txt"
for n in d1 d2; do podman logs "$n" 2>&1 | grep -iE 'event|reconnect|EventMember|push/pull|join' > "$OUT/log-$n.txt" || true; done
echo "done: $OUT"
