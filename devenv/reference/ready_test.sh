#!/bin/sh
# Tests the ready.sh parsers on canned bodies. Run: ./dev sh devenv/reference/ready_test.sh
set -u
# shellcheck disable=SC1091 # path is computed at run time
READY_LIB=1 . "$(dirname "$0")/ready.sh"
fail=0
eq() { [ "$2" = "$3" ] || { echo "FAIL $1: got '$2', want '$3'"; fail=1; }; }

eq dc_ok "$(printf '{"Config":{"Datacenter":"unsu-ref","NodeName":"a"},"DebugConfig":{"Datacenter":"other"}}' | config_dc)" unsu-ref
eq dc_reverse "$(printf '{"Config":{"Datacenter":"dc1","NodeName":"a"},"DebugConfig":{"Datacenter":"unsu-ref"}}' | config_dc)" dc1
eq dc_spaced "$(printf '{"Config": {"Datacenter": "unsu-ref"}, "DebugConfig": {"Datacenter": "x"}}' | config_dc)" unsu-ref

eq dc_nested "$(printf '{"Config":{"Datacenter":"unsu-ref"},"DebugConfig":{"X":{"Config":{"Datacenter":"other"}}}}' | config_dc)" unsu-ref
m='{"Name":"a","Tags":{"Status":"1"},"Status":1,"X":1}'
eq alive_all "$(printf '[%s,%s,%s,%s]' "$m" "$m" "$m" "$m" | alive_count)" 4
d='{"Name":"d","Tags":{},"Status":3,"X":1}'
eq alive_some "$(printf '[%s,%s,%s,%s]' "$m" "$m" "$m" "$d" | alive_count)" 3
s='{"Name":"s","ProtocolMin":1,"Status":1,"Tags":{"Status":"1"}}'
eq alive_sorted "$(printf '[%s,%s]' "$s" "$s" | alive_count)" 2 # unsu writes the keys in order
c='{"Node":"n","CheckID":"serfHealth","Status":"passing"}'
o='{"Node":"n","CheckID":"web","Status":"passing"}'
eq serf_three "$(printf '[%s,%s,%s,%s]' "$c" "$c" "$c" "$o" | serf_count)" 3
eq serf_four "$(printf '[%s,%s,%s,%s,%s]' "$c" "$c" "$c" "$c" "$o" | serf_count)" 4
cs='{"Node": "n", "CheckID": "serfHealth", "Status": "passing"}'
eq serf_spaced "$(printf '[%s,%s,%s,%s]' "$cs" "$c" "$cs" "$c" | serf_count)" 4
n='{"Node":"n","TaggedAddresses":{"lan":"192.0.2.1","lan_ipv4":"192.0.2.1"}}'
l='{"Node":"n","TaggedAddresses":null}'
eq synced_two "$(printf '[%s,%s,%s]' "$n" "$l" "$n" | synced_count)" 2
exit $fail
