#!/usr/bin/env bash
# Records the DNS facts F1 to F19 of docs/superpowers/plans/2026-12-28-m6-dns.md and R1 to R9 of 2026-12-29-dns-recursors.md
# from Consul 2.1.1, a black box. R1 to R9 were recorded with P=10.92.84 and P2=10.92.85.
# Usage: run.sh [f1 f2 ...]   (default: all). Needs podman, python3 and the two images below; no port is published.
# Each case runs twice on fresh agents; the runs must agree after normalising (probe.py compare). The first is kept as
# recorded/fN.jsonl, the second stays as recorded/fN.second.jsonl only when they differ.
# Isolation: --internal networks of its own with static IPs, joins by IP. Teardown removes only what it created.
set -euo pipefail
cd "$(dirname "$0")"
CONSUL=docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04
PYTHON=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d
NET=unsu_m6dns NET2=unsu_m6dns2
P=10.89.222 # the first three bytes of every address on NET
P2=10.89.223
LABEL=unsu-m6dns
ALL=(f1 f1b f1c f1d f2 f3 f4 f5 f6 f7 f8 f9 f10 f11 f12 f13 f14 f15 f16 f17 f18 f19 r1 r2 r3 r4 r5 r6 r7 r8 r9)

clear_agents() {
    podman ps -aq --filter "label=$LABEL" | xargs -r podman rm -f --depend -t 0 >/dev/null
}
cleanup() {
    clear_agents
    podman network rm $NET $NET2 >/dev/null 2>&1 || true
}

# agent NAME LAST-BYTE [consul flags...]: one agent; a server that elects itself unless the flags say otherwise
agent() {
    local name=$1 ip=$P.$2
    shift 2
    podman run -d --label $LABEL --name "m6-$name" --hostname "$name" --memory 1g --dns-search . \
        --network "$NET:ip=$ip" "${NETX[@]}" "$CONSUL" \
        agent -node="$name" -node-id="00000000-0000-4000-8000-$(printf %012d "${ip##*.}")" -datacenter=m6 -data-dir=/consul/data \
        -bind="$ip" -client=0.0.0.0 "$@" >/dev/null
}
NETX=()
ONE=(-server -bootstrap-expect=1)

# probe CASE [args...]: appends what the case prints to $OUT
probe() {
    podman run --rm --label $LABEL --memory 1g --dns-search . --network "$NET:ip=$P.$PROBE_IP" "${PROBE_ARGS[@]}" \
        -v "$PWD/probe.py:/m6/probe.py:ro,z" -v "$PWD/../query.py:/m6/query.py:ro,z" "$PYTHON" \
        python -B /m6/probe.py "$@" >>"$OUT"
}
PROBE_ARGS=() PROBE_IP=50

# inside AGENT CASE [args...]: the same in the network namespace of an agent
inside() {
    local name=$1
    shift
    podman run --rm --label $LABEL --memory 1g --network "container:m6-$name" \
        -v "$PWD/probe.py:/m6/probe.py:ro,z" -v "$PWD/../query.py:/m6/query.py:ro,z" "$PYTHON" \
        python -B /m6/probe.py "$@" >>"$OUT"
}

f1() {
    agent l3 11 "${ONE[@]}"
    agent l10 12 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = 10 }'
    agent l20 13 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = 20 }'
    agent l20t 14 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = 20, enable_truncate = true }'
    probe f1 l3=$P.11 l10=$P.12 l20=$P.13 l20t=$P.14
}

f1b() {
    agent l20 11 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = 20 }'
    agent l3 12 "${ONE[@]}"
    probe f1b l20=$P.11 l3=$P.12
}

f1c() {
    agent l20t 11 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = 20, enable_truncate = true }'
    agent l3 12 "${ONE[@]}"
    probe f1c l20t=$P.11 l3=$P.12
}

f1d() {
    agent l20t 11 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = 20, enable_truncate = true }'
    probe f1d l20t=$P.11
}

f2() {
    agent def 11 "${ONE[@]}"
    agent trunc 12 "${ONE[@]}" -hcl 'dns_config { enable_truncate = true }'
    agent l50 13 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = 50 }'
    probe f2 def=$P.11 trunc=$P.12 l50=$P.13
}

f3() {
    agent def 11 "${ONE[@]}"
    agent trunc 12 "${ONE[@]}" -hcl 'dns_config { enable_truncate = true }'
    probe f3 def=$P.11 trunc=$P.12
}

f4() {
    agent def 11 "${ONE[@]}"
    probe f4 def=$P.11
}

f5() {
    local i c flags
    for c in def:1: nostale:2:allow_stale=false max1s:3:max_stale=\"1s\"; do
        flags=${c##*:}
        for i in 1 2 3; do
            agent "${c%%:*}$i" "$(cut -d: -f2 <<<"$c")$i" -server -bootstrap-expect=3 -retry-join="$P.$(cut -d: -f2 <<<"$c")1" -hcl "dns_config { $flags }"
        done
    done
    local three=("def1=$P.11" "nostale1=$P.21" "max1s1=$P.31")
    probe f5_data "${three[@]}"
    podman kill m6-{def,nostale,max1s}{2,3} >/dev/null
    probe f5_lost "${three[@]}"
    podman kill m6-{def,nostale,max1s}1 >/dev/null
    podman start m6-{def,nostale,max1s}1 >/dev/null
    probe f5_restarted "${three[@]}"
}

f6() {
    local i three=(-datacenter=unsu-ref -retry-join="$P.11" -retry-join="$P.12" -retry-join="$P.13")
    for i in 1 2 3; do agent "server-$i" "1$i" -server -bootstrap-expect=3 "${three[@]}"; done
    agent client-1 31 "${three[@]}"
    probe wait_nodes client-1=$P.31
    podman exec -i m6-client-1 sh -s <../setup.sh
    PROBE_ARGS=(-v "$PWD/../queries.txt:/m6/queries.txt:ro,z")
    probe f6 server-1=$P.11 client-1=$P.31
    PROBE_ARGS=()
}

# start_state NAME: whether the agent still runs after five seconds, and what it logged about DNS or its config
start_state() {
    sleep 5
    podman inspect --format '{{.State.Running}} {{.State.ExitCode}}' "m6-$1" >"$TMP/state"
    podman logs "m6-$1" >"$TMP/log" 2>&1
    python3 - "$1" "$TMP/state" "$TMP/log" <<'PY' >>"$OUT"
import json, re, sys
name, state, log = sys.argv[1], open(sys.argv[2]).read().split(), open(sys.argv[3]).read().splitlines()
keep = [re.sub(r"^\S+T\S+ ", "", x) for x in log if re.search(r"DNS|dns|omain|listen |==>.*(?i:error|unable)|\[ERROR\] agent: (Error|failed|agent)", x) and "Consul agent" not in x]
if state[0] != "true":  # which listeners came up before the one that failed is a race
    keep = [x for x in keep if "Started DNS" not in x]
print(json.dumps({"case": "start", "agent": name, "running": state[0] == "true", "exit": int(state[1]), "log": sorted(set(keep))}))
PY
}

f7() {
    agent p0 11 "${ONE[@]}" -hcl 'ports { dns = 0 }'
    agent pm1 12 "${ONE[@]}" -hcl 'ports { dns = -1 }'
    NETX=(--network "$NET2:ip=$P2.13")
    agent two 13 "${ONE[@]}" -hcl "addresses { dns = \"$P.13 127.0.0.1\" }"
    NETX=(--network "$NET2:ip=$P2.14")
    agent any 14 "${ONE[@]}"
    NETX=(--network "$NET2:ip=$P2.15")
    agent v6any 15 "${ONE[@]}" -hcl 'addresses { dns = "::" }'
    NETX=()
    agent v6and4 16 "${ONE[@]}" -hcl 'addresses { dns = "0.0.0.0 ::" }'
    agent flag 17 "${ONE[@]}" -dns-port=8053
    probe f7 p0=$P.11 pm1=$P.12 two=$P.13 any=$P.14 v6any=$P.15 flag=$P.17
    local a n
    for a in two:13 any:14 v6any:15; do
        n=${a#*:}
        inside "${a%:*}" own_addresses "${a%:*}=$P.$n,$P2.$n,127.0.0.1,127.0.0.2,::1"
        inside "${a%:*}" f7_from "${a%:*}=$P.$n,$P2.$n,127.0.0.1,127.0.0.2"
    done
    # a second agent in the same network namespace: its DNS port is taken
    podman run -d --label $LABEL --name m6-taken --network container:m6-any --memory 1g "$CONSUL" agent -server -bootstrap-expect=1 -node=taken \
        -data-dir=/consul/data -bind=$P2.14 -client=$P2.14 -datacenter=m6 -hcl 'addresses { dns = "0.0.0.0" }' >/dev/null
    for a in p0 pm1 two any v6any v6and4 flag taken; do start_state $a; done
}

f8() {
    agent mixed 11 "${ONE[@]}" -hcl 'domain = "Example.Org"'
    agent mixeddot 12 "${ONE[@]}" -hcl 'domain = "Example.Org."'
    agent alt 13 "${ONE[@]}" -hcl 'alt_domain = "Alt.Test"'
    agent altdot 14 "${ONE[@]}" -hcl 'domain = "example.org" alt_domain = "alt.test."'
    agent root 15 "${ONE[@]}" -hcl 'domain = "."'
    agent empty 16 "${ONE[@]}" -hcl 'domain = ""'
    agent altsame 17 "${ONE[@]}" -hcl 'alt_domain = "consul"'
    agent bad 18 "${ONE[@]}" -hcl 'domain = "exa mple..org"'
    local a up=()
    for a in mixed:11 mixeddot:12 alt:13 altdot:14 root:15 empty:16 altsame:17 bad:18; do
        start_state "${a%:*}"
        [ "$(podman inspect --format '{{.State.Running}}' "m6-${a%:*}")" = true ] && up+=("${a%:*}=$P.${a#*:}")
    done
    probe f8 "${up[@]}"
}

f9() {
    local i a
    for i in 1 2; do
        podman run -d --label $LABEL --name "m6-resolver$i" --memory 256m --network "$NET:ip=$P.6$i" \
            -v "$PWD/probe.py:/m6/probe.py:ro,z" -v "$PWD/../query.py:/m6/query.py:ro,z" "$PYTHON" \
            python -B /m6/probe.py resolver "$i=$P.6$i" >/dev/null
    done
    local both="\"$P.61\", \"$P.62\""
    agent seq 11 "${ONE[@]}" -hcl "recursors = [$both]"
    agent random 12 "${ONE[@]}" -hcl "recursors = [$both] dns_config { recursor_strategy = \"random\" }"
    agent fast 13 "${ONE[@]}" -hcl "recursors = [$both] dns_config { recursor_timeout = \"500ms\" }"
    agent port 14 "${ONE[@]}" -hcl "recursors = [\"$P.61:5300\"]"
    agent dead 15 "${ONE[@]}" -hcl "recursors = [\"$P.99\", \"$P.62\"]"
    agent flag 16 "${ONE[@]}" -recursor="$P.62" -hcl "recursors = [\"$P.61\"]"
    agent none 17 "${ONE[@]}"
    agent badrec 18 "${ONE[@]}" -hcl 'recursors = ["resolver.test"]'
    i=0
    for a in seq=$P.11 random=$P.12 fast=$P.13 port=$P.14 dead=$P.15 flag=$P.16 none=$P.17; do  # at once: many wait for timeouts
        i=$((i + 1))
        # shellcheck disable=SC2030,SC2031 # OUT is meant to change in the subshell alone
        (OUT=$TMP/f9.$i PROBE_IP=$((50 + i)); rm -f "$OUT"; probe f9 "$a") &
    done
    wait
    # shellcheck disable=SC2031
    cat "$TMP"/f9.[1-7] >>"$OUT"
    # shellcheck disable=SC2031
    for i in 1 2; do podman logs "m6-resolver$i" 2>/dev/null | grep -v 'random\|\.r[0-9]*\.test' | sort | uniq -c | python3 -c '
import json, re, sys
for x in sys.stdin:
    n, rec = x.strip().split(" ", 1)
    print(json.dumps({**json.loads(rec), "times": int(n)}))' >>"$OUT"; done
    start_state seq
    start_state badrec
}

f10() {
    local a n up=()
    agent nocomp 11 "${ONE[@]}" -hcl 'dns_config { disable_compression = true }'
    agent nocomp20 12 "${ONE[@]}" -hcl 'dns_config { disable_compression = true, udp_answer_limit = 20 }'
    agent u0 13 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = 0 }'
    agent um1 14 "${ONE[@]}" -hcl 'dns_config { udp_answer_limit = -1 }'
    agent a0 15 "${ONE[@]}" -hcl 'dns_config { a_record_limit = 0 }'
    agent am1 16 "${ONE[@]}" -hcl 'dns_config { a_record_limit = -1 }'
    agent a2 17 "${ONE[@]}" -hcl 'dns_config { a_record_limit = 2 }'
    agent a12 18 "${ONE[@]}" -hcl 'dns_config { a_record_limit = 12, udp_answer_limit = 20 }'
    agent ttl-star 21 "${ONE[@]}" -hcl 'dns_config { node_ttl = "3s", service_ttl { "we*" = "1s", "WEB" = "2s", "api" = "500ms", "frac" = "1500ms", "neg" = "-5s", "*" = "9s" } }'
    agent ttl-two 22 "${ONE[@]}" -hcl 'dns_config { node_ttl = "700ms", service_ttl { "w*" = "11s", "web*" = "12s", "api*" = "13s", "*sub" = "14s", "web2" = "15s" } }'
    agent ttl-neg 23 "${ONE[@]}" -hcl 'dns_config { node_ttl = "-5s", service_ttl { "*" = "-3s" }, soa { min_ttl = 5 } }'
    agent ttl-frac 24 "${ONE[@]}" -hcl 'dns_config { node_ttl = "2900ms", service_ttl { "*" = "1h", "web" = "0s" } }'
    for a in nocomp:11 nocomp20:12 u0:13 um1:14 a0:15 am1:16 a2:17 a12:18 ttl-star:21 ttl-two:22 ttl-neg:23 ttl-frac:24; do
        n=${a%:*}
        start_state "$n"
        [ "$(podman inspect --format '{{.State.Running}}' "m6-$n")" = true ] && up+=("$n=$P.${a#*:}")
    done
    probe f10 "${up[@]}"
}

f11() {
    agent def 11 "${ONE[@]}"
    probe f11 def=$P.11
}

f12() {
    agent def 11 "${ONE[@]}"
    probe f12 def=$P.11
}

f13() {
    agent def 11 "${ONE[@]}"
    probe f13 def=$P.11
}

f14() {
    agent def 11 "${ONE[@]}"
    probe f14 def=$P.11
}

f15() {
    local i long
    long=$(printf 'n%.0s' {1..64})
    for i in 1 2 3; do agent "t$i" "1$i" -server -bootstrap-expect=3 -retry-join="$P.11"; done
    for i in 1 2 3 4 5; do agent "v$i" "2$i" -server -bootstrap-expect=5 -retry-join="$P.21"; done
    agent dot 31 "${ONE[@]}" -node=dot.ted
    agent under 33 "${ONE[@]}" -node=under_score
    agent dash 34 "${ONE[@]}" -node=-dash
    agent plain 35 "${ONE[@]}"
    agent long 32 "${ONE[@]}" -node="$long"
    probe f15 t1=$P.11 v1=$P.21
    probe f15_odd dot=$P.31 long=$P.32 under=$P.33 dash=$P.34 plain=$P.35
    podman kill m6-t3 m6-v3 >/dev/null
    probe f15_warning t1=$P.11 v1=$P.21
    podman kill m6-t2 m6-v2 m6-v4 >/dev/null
    probe f15_lost t1=$P.11 v1=$P.21
}

f16() {
    agent def 11 "${ONE[@]}"
    probe f16 def=$P.11
}

f17() {
    agent one 11 "${ONE[@]}"
    agent two 21 "${ONE[@]}" -datacenter=m7 -retry-join-wan="$P.11"
    probe f17 one=$P.11 two=$P.21 me=$P.50
}

f18() {
    agent def 11 "${ONE[@]}"
    probe f18 def=$P.11
}

f19() {
    agent on 11 "${ONE[@]}" -hcl 'dns_config { a_record_limit = 3, enable_truncate = true }'
    agent on20 12 "${ONE[@]}" -hcl 'dns_config { a_record_limit = 3, enable_truncate = true, udp_answer_limit = 20 }'
    agent off 13 "${ONE[@]}" -hcl 'dns_config { a_record_limit = 3 }'
    agent nolimit 14 "${ONE[@]}" -hcl 'dns_config { enable_truncate = true }'
    agent on5 15 "${ONE[@]}" -hcl 'dns_config { a_record_limit = 5, enable_truncate = true }'
    probe f19 on=$P.11 on20=$P.12 off=$P.13 nolimit=$P.14 on5=$P.15
}

# odd N [PORT] [NETWORK OPTION]: a resolver whose answers are not in order, at $P.6N
odd() {
    podman run -d --label $LABEL --name "m6-odd$1" --memory 256m "${3:---network=$NET:ip=$P.6$1}" -e "PORT=${2:-53}" \
        -v "$PWD/probe.py:/m6/probe.py:ro,z" -v "$PWD/../query.py:/m6/query.py:ro,z" "$PYTHON" python -B /m6/probe.py odd "$1=0" >/dev/null
}
# got N...: what the resolvers got, each line once with its number
# shellcheck disable=SC2031
got() {
    local i
    for i in "$@"; do podman logs "m6-odd$i" 2>&1 | sort | uniq -c | python3 -c '
import json, sys
for x in sys.stdin:
    n, rec = x.strip().split(" ", 1)
    print(json.dumps({**json.loads(rec), "times": int(n)}))' >>"$OUT"; done
}
BOTH="recursors = [\"$P.61\", \"$P.62\"]"

# two_odd CASE: one agent with two such resolvers
two_odd() {
    odd 1
    odd 2
    agent def 11 "${ONE[@]}" -hcl "$BOTH"
    probe "$1" def=$P.11
    got 1 2
}
r1() { two_odd r1; }
r2() { two_odd r2; }
r3() { two_odd r3; }
r5() { two_odd r5; }
r7() { two_odd r7; }
r8() { two_odd f4; }

r4() {
    odd 1
    odd 2
    agent closed 11 "${ONE[@]}" -hcl "recursors = [\"$P.61:5999\", \"$P.62\"]"
    agent only 12 "${ONE[@]}" -hcl "recursors = [\"$P.61:5999\"]"
    agent twice 13 "${ONE[@]}" -hcl "recursors = [\"$P.61:5999\", \"$P.62:5999\"]"
    probe r4 closed=$P.11 only=$P.12 twice=$P.13
    got 1 2
}

# shellcheck disable=SC2031
r6() {
    local a n=10 up=()
    odd 1
    odd 2
    while IFS='|' read -r a hcl; do
        n=$((n + 1))
        agent "$a" $n "${ONE[@]}" -hcl "$hcl"
        case $a in v6*) odd "$n" "$([ "$a" = v6port ] && echo 5300 || echo 53)" "--network=container:m6-$a" ;; esac
        [ "$a" != name ] || sleep 1
    done <<END
name|recursors = ["m6-odd1"]
nameport|recursors = ["m6-odd1:53"]
v6|recursors = ["::1"]
v6brackets|recursors = ["[::1]"]
v6port|recursors = ["[::1]:5300"]
port0|recursors = ["$P.61:0"]
port99999|recursors = ["$P.61:99999"]
double|recursors = ["$P.61", "$P.61"]
empty|recursors = [""]
template|recursors = ["{{ GetPrivateIP }}:5301"]
templatelist|recursors = ["{{ GetAllInterfaces | include \"name\" \"eth0|lo\" | join \"address\" \" \" }}"]
two-in-one|recursors = ["$P.61 $P.62"]
unspecified|recursors = ["0.0.0.0"]
multicast|recursors = ["224.0.0.1"]
strategy|$BOTH dns_config { recursor_strategy = "other" }
strategyempty|$BOTH dns_config { recursor_strategy = "" }
strategycase|$BOTH dns_config { recursor_strategy = "Random" }
timeout0|$BOTH dns_config { recursor_timeout = "0s" }
timeoutneg|$BOTH dns_config { recursor_timeout = "-1s" }
brackets|recursors = ["[fd00::61]", "$P.61"]
END
    sleep 30
    n=10
    local listens
    for a in name nameport v6 v6brackets v6port port0 port99999 double empty template templatelist two-in-one unspecified multicast strategy strategyempty strategycase timeout0 timeoutneg brackets; do
        n=$((n + 1))
        listens=false
        if podman exec "m6-$a" netstat -ltn 2>/dev/null | grep -q ':8500 '; then up+=("$a=$P.$n") listens=true; fi
        podman logs "m6-$a" 2>&1 | python3 -c '
import json, re, sys
keep = {re.sub(r"^\S+T\S+Z? +", "", x.strip()) for x in sys.stdin if re.search(r"ecursor|==> .*(?i:error|invalid)|esolver", x)}
print(json.dumps({"case": "start", "agent": sys.argv[1], "running": sys.argv[2] == "true", "listens": sys.argv[3] == "true", "log": sorted(keep)}))' "$a" "$(podman inspect --format '{{.State.Running}}' "m6-$a")" $listens >>"$OUT"
    done
    probe r6 "${up[@]}"
    for a in "${up[@]}"; do case $a in v6*) got "${a#*="$P".}" ;; esac; done
    got 1 2
}

# shellcheck disable=SC2031
r9() {
    local NETX=(--log-driver k8s-file) # journald drops lines
    agent self 11 "${ONE[@]}" -hcl "recursors = [\"$P.11:8600\"]"
    agent ping 12 "${ONE[@]}" -hcl "recursors = [\"$P.13:8600\"]"
    agent pong 13 "${ONE[@]}" -hcl "recursors = [\"$P.12:8600\"]"
    probe r9 self=$P.11 ping=$P.12
    local a
    for a in self ping pong; do
        podman logs "m6-$a" 2>&1 | python3 -c '
import json, re, sys
seen = {}
for x in sys.stdin:
    if re.search(r"agent\.dns", x):
        k = re.sub(r"^\S+T\S+Z? +|\S*:\d{2,}\S*|0x\w+", "", x.strip())
        seen[k] = seen.get(k, 0) + 1
print(json.dumps({"case": "loop-log", "agent": sys.argv[1], "running": sys.argv[2] == "true", "lines": seen}))' "$a" "$(podman inspect --format '{{.State.Running}}' "m6-$a")" >>"$OUT"
    done
}

podman network exists $NET && { echo "network $NET exists: another run?" >&2; exit 1; }
TMP=$(mktemp -d)
trap 'cleanup; rm -rf "$TMP"' EXIT
podman network create --internal --subnet $P.0/24 $NET >/dev/null
podman network create --internal --subnet $P2.0/24 $NET2 >/dev/null
[ $# -gt 0 ] || set -- "${ALL[@]}"
FAILED=""
for F in "$@"; do
    for OUT in "recorded/$F.jsonl" "recorded/$F.second.jsonl"; do
        rm -f "$OUT"
        clear_agents
        "$F"
    done
    clear_agents
    if python3 -B probe.py compare "recorded/$F.jsonl" "recorded/$F.second.jsonl"; then
        rm "recorded/$F.second.jsonl"
    else
        FAILED+=" $F"
    fi
done
[ -z "$FAILED" ] || { echo "the runs differ:$FAILED" >&2; exit 1; }
