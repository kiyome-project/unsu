#!/bin/sh
# CACHE-001, CACHE-002, BQ-4, WIRE-002: all recorded cases of the cache with unsu's agent, and compare.py beside
# what Consul's did. Usage: cache.sh consul|unsu   (the servers), 90 minutes, five cases at a time
# The logs are in target/m12/SERVER/logs/ afterwards.
set -eu
cd "$(dirname "$0")/../../.."
./dev sh -c 'cargo build --release -p unsu && install -D /cache/target/release/unsu target/m12/bin/unsu'
export AGENT=unsu SERVER="$1"
rm -rf "target/m12/$SERVER"
# The longest first.
xargs -P 5 -L 1 python3 -B <<CASES
fixtures/server/m12/d1idle.py 1
fixtures/server/m12/d1query.py 1
fixtures/server/m12/d1back.py 1
fixtures/server/m12/d1gone.py 1 noleader
fixtures/server/m12/d1gone.py 1
fixtures/server/m12/d2.py 1
fixtures/server/m12/d1kinds.py 1
fixtures/server/m12/d1node.py 1
fixtures/server/m12/d1time.py 1
fixtures/server/m12/d1many.py 1
fixtures/server/m12/d1stall.py 1
fixtures/server/m12/d1stale.py 1
fixtures/server/m12/d1dns.py 1
CASES
python3 -B fixtures/server/m12/compare.py "$SERVER"
