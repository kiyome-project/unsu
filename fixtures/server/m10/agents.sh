#!/bin/sh
# WIRE-001: two Consul client agents on their defaults at three unsu servers, against what they do at Consul's
# (agents.py; logs/agents-consul-1.txt). Usage: agents.sh [CASE...]
# What each program logged and every fact of the run are in target/m10/ afterwards.
set -eu
cd "$(dirname "$0")/../../.."
./dev sh -c 'cargo build -p unsu && install -D /cache/target/debug/unsu target/m10/bin/unsu'
UNSU_BIN=target/m10/bin/unsu python3 -B fixtures/server/m10/agents.py unsu 1 "$@"
