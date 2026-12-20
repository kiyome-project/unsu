#!/bin/sh
# Registers the test data for the DNS recordings through the public HTTP API
# (https://developer.hashicorp.com/consul/api-docs/catalog, /query).
# Usage: setup.sh [BASE]   (default http://127.0.0.1:8500, the reference client agent)
# Catalog entries use fixed addresses outside the compose network, so recorded answers are stable.
set -eu
BASE=${1:-http://127.0.0.1:8500}

reg() { curl -sf -X PUT --data "$1" "$BASE/v1/catalog/register" >/dev/null || { echo "setup: register failed: $1" >&2; exit 1; }; }

reg '{"Node":"web-1","Address":"10.9.0.1","NodeMeta":{"rack":"r1","zone":"a"},
 "Service":{"ID":"web-1","Service":"web","Tags":["primary","v1"],"Port":8080}}'
reg '{"Node":"web-2","Address":"10.9.0.2",
 "Service":{"ID":"web-2","Service":"web","Tags":["secondary","v1"],"Port":8081}}'
reg '{"Node":"web-3","Address":"10.9.0.3",
 "Service":{"ID":"web-3","Service":"web","Tags":["secondary","v2"],"Port":8082,"Address":"10.9.1.3"}}'
reg '{"Node":"v6-1","Address":"fd00::5",
 "Service":{"ID":"v6","Service":"v6svc","Tags":["t"],"Port":9000}}'
reg '{"Node":"cname-1","Address":"backend.example.com",
 "Service":{"ID":"cn","Service":"cn","Port":7000}}'
reg '{"Node":"dual-1","Address":"10.9.0.9",
 "Service":{"ID":"dual","Service":"dual","Port":7100,"TaggedAddresses":{"lan":{"Address":"10.9.0.9","Port":7100},"wan":{"Address":"203.0.113.9","Port":7101}}}}'
reg '{"Node":"nat-1","Address":"10.9.0.7",
 "Service":{"ID":"nat","Service":"nat","Port":7200,"Connect":{"Native":true}}}'
# 20 instances: more than the 3 records a UDP answer without EDNS keeps (a record-count cut, see dns.md section 7)
i=1
while [ $i -le 20 ]; do
    reg "{\"Node\":\"big-$i\",\"Address\":\"10.9.2.$i\",\"Service\":{\"ID\":\"big-$i\",\"Service\":\"big\",\"Port\":$((6000 + i))}}"
    i=$((i + 1))
done
curl -sf -X POST --data '{"Name":"web-pq","Service":{"Service":"web","Tags":["v1"]}}' "$BASE/v1/query" >/dev/null \
    || { echo "setup: query create failed" >&2; exit 1; }
