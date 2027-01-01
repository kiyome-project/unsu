#!/bin/sh
# Prepared-query templates below use Consul's ${...} placeholders, sent literally.
# shellcheck disable=SC2016
# Registers the test data for the DNS recordings through the public HTTP API
# (https://developer.hashicorp.com/consul/api-docs/catalog, /query).
# Usage: setup.sh [BASE]   (default http://127.0.0.1:8500, the reference client agent)
# Catalog entries use fixed addresses outside the compose network, so recorded answers are stable.
set -eu
BASE=${1:-http://127.0.0.1:8500}

# Sends $3 with the method $1 to $2. Anything but a 200 ends the script, with the status and the body.
send() {
    got=$(curl -s -w '\n%{http_code}' -X "$1" --data "$3" "$BASE$2") || got="$got (curl: $?)"
    [ "${got##*
}" = 200 ] || { echo "setup: $1 $2 failed: $3: $got" >&2; exit 1; }
}
reg() { send PUT /v1/catalog/register "$1"; }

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
# health: hc has a passing, a warning and a critical instance, hcn one instance on a node with a critical node check,
# allcrit only critical instances
reg '{"Node":"hc-1","Address":"10.9.3.1","Service":{"ID":"hc","Service":"hc","Port":7300},
 "Checks":[{"CheckID":"c1","Name":"c1","Status":"passing","ServiceID":"hc"}]}'
reg '{"Node":"hc-2","Address":"10.9.3.2","Service":{"ID":"hc","Service":"hc","Port":7300},
 "Checks":[{"CheckID":"c1","Name":"c1","Status":"warning","ServiceID":"hc"}]}'
reg '{"Node":"hc-3","Address":"10.9.3.3","Service":{"ID":"hc","Service":"hc","Port":7300},
 "Checks":[{"CheckID":"c1","Name":"c1","Status":"critical","ServiceID":"hc"}]}'
reg '{"Node":"hc-4","Address":"10.9.3.4","Service":{"ID":"hc","Service":"hc","Port":7300},
 "Checks":[{"CheckID":"n1","Name":"n1","Status":"critical"}]}'
reg '{"Node":"allcrit-1","Address":"10.9.3.5","Service":{"ID":"allcrit","Service":"allcrit","Port":7400},
 "Checks":[{"CheckID":"c1","Name":"c1","Status":"critical","ServiceID":"allcrit"}]}'
# a service address that is IPv6, for the PTR of a service address
reg '{"Node":"v6-2","Address":"10.9.0.6",
 "Service":{"ID":"v6addr","Service":"v6addr","Port":9100,"Address":"fd00::6"}}'

pq() { send POST /v1/query "$1"; }
pq '{"Name":"web-pq","Service":{"Service":"web","Tags":["v1"]}}'
# the same query with a DNS TTL of its own
pq '{"Name":"ttl-pq","Service":{"Service":"web"},"DNS":{"TTL":"7s"}}'
# a query over a service that has no healthy instance
pq '{"Name":"allcrit-pq","Service":{"Service":"allcrit"}}'
# a query that only takes passing instances even when the agent does not
pq '{"Name":"hc-pq","Service":{"Service":"hc","OnlyPassing":true}}'
# templates: a prefix match with the matched part used as the service, one with ${name.suffix} as the tag
pq '{"Name":"svc-","Template":{"Type":"name_prefix_match","Regexp":"^svc-(.*)$"},"Service":{"Service":"${match(1)}"}}'
pq '{"Name":"tag-","Template":{"Type":"name_prefix_match"},"Service":{"Service":"web","Tags":["${name.suffix}"]}}'
# the empty name is the catch-all template
pq '{"Name":"","Template":{"Type":"name_prefix_match"},"Service":{"Service":"${name.full}"}}'
