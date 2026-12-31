#!/bin/bash
# Ruling M10-Q19: a change above 1 MiB, which unsu sends in parts, at a Consul agent with its defaults: large.sh UNSU
# UNSU is the program for the server. A read that waits at the agent wakes once, with the last part, and has all of the change.
# Everything is on an internal network with static addresses, and goes at the end.
set -euo pipefail
cd "$(dirname "$0")"
unsu=$(realpath "$1") p=unsu-m10-large ip=10.213.88
consul=$(sed -n 's/.*image: \(docker.io\/hashicorp\/consul:[^ ]*\).*/\1/p' ../../../devenv/compose.yaml | head -1)
python=docker.io/library/python:3.14-slim
clean() {
    podman rm -f -v -t 0 $p-s1 $p-c1 > /dev/null 2>&1 || true
    podman network rm $p > /dev/null 2>&1 || true
}
trap clean EXIT
clean
podman network create --internal --subnet $ip.0/24 $p > /dev/null
podman run -d --name $p-s1 --network $p --ip $ip.11 --tmpfs /data -v "$unsu":/usr/local/bin/unsu:ro,z $python \
    unsu agent -server -bootstrap -node s1 -data-dir /data -bind $ip.11 -client 0.0.0.0 > /dev/null
podman run -d --name $p-c1 --network $p --ip $ip.21 --tmpfs /data --entrypoint consul "$consul" \
    agent -node c1 -data-dir /data -bind $ip.21 -client 0.0.0.0 -retry-join $ip.11 > /dev/null
podman run --rm -i --network $p --ip $ip.31 $python python3 - $ip.11 $ip.21 << 'PY'
import json, sys, threading, time, urllib.request
server, agent = ("http://%s:8500/v1/" % a for a in sys.argv[1:])

def ask(url, body=None):
    request = urllib.request.Request(url, method="PUT" if body else "GET", data=body and json.dumps(body).encode())
    with urllib.request.urlopen(request, timeout=70) as r:
        return r.headers, json.load(r)

def big(at, index, wait="60s"):
    head, rows = ask(f"{at}health/service/big?index={index}&wait={wait}")
    return int(head["X-Consul-Index"]), len(rows), {r["Node"]["Address"] for r in rows}, head.get("X-Consul-Query-Backend")

while True:
    try:
        if any(n["Node"] == "c1" for n in ask(server + "catalog/nodes")[1]):
            break
    except OSError:
        pass
    time.sleep(1)
for i in range(8):
    ask(server + "catalog/register", {"Node": "n1", "Address": "192.0.2.1", "Service": {"ID": f"big-{i}", "Service": "big"},
        "Check": {"CheckID": f"c-{i}", "ServiceID": f"big-{i}", "Status": "passing", "Output": "x" * 300_000}})
index, count, addresses, backend = big(agent, 1)
while count < 8:
    index, count, addresses, backend = big(agent, index)
assert backend == "streaming", backend
for n in range(2, 12):
    before, got = index, []
    waiting = threading.Thread(target=lambda: got.append(big(agent, before)))
    waiting.start()
    time.sleep(1)
    assert not got, got
    ask(server + "catalog/register", {"Node": "n1", "Address": f"192.0.2.{n}"})
    waiting.join()
    index, count, addresses, _ = got[0]
    print(f"change {n}: waited with {before}, woke with {index}: {count} instances at {sorted(addresses)}")
    assert (count, addresses) == (8, {f"192.0.2.{n}"}), got
    assert index == big(server, 0)[0]
# Nothing more comes with that index.
start = time.monotonic()
big(agent, index, "5s")
assert time.monotonic() - start >= 5
PY
echo "failed subscriptions in the agent's log: $(podman logs $p-c1 2>&1 | grep -c 'subscribe call failed' || true)"
! podman logs $p-c1 2>&1 | grep 'subscribe call failed'
