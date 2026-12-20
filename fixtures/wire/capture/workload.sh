#!/bin/sh
# Capture workload, run inside the client agent container by fixtures/wire/capture.sh.
# Consul CLI and agent HTTP API calls only (public docs); each command is echoed before its output.
set -eu
API=http://127.0.0.1:8500
run() {
    printf '$ %s\n' "$*"
    "$@"
    echo
}

run consul members
run consul kv put capture/hello world
run consul kv get capture/hello
run consul kv get -recurse capture/
run consul kv delete capture/hello
run curl -sf -X PUT --data-binary @/capture/service.json "$API/v1/agent/service/register"
run consul catalog services -tags
run curl -sf "$API/v1/health/service/web?passing=true"
body='{"Name":"capture","TTL":"30s"}'
printf '$ curl -sf -X PUT -d '\''%s'\'' %s/v1/session/create\n' "$body" "$API"
session=$(curl -sf -X PUT -d "$body" "$API/v1/session/create" | sed -n 's/.*"ID": *"\([^"]*\)".*/\1/p')
[ -n "$session" ] || { echo "session create failed" >&2; exit 1; }
echo "session: $session"
run consul kv put -acquire -session="$session" capture/lock held
run consul kv get -detailed capture/lock
run consul kv put -release -session="$session" capture/lock released
run curl -sf -X PUT "$API/v1/session/destroy/$session"
run curl -sf -X PUT --data-binary @/capture/txn.json "$API/v1/txn"
run curl -sf -X PUT "$API/v1/agent/service/deregister/web-1"
run consul catalog services
run consul snapshot save /out/snapshot.snap
