#!/bin/sh
# Re-runs the spike evidence (tests with their output, then the dispatch measurement)
# into spikes/rpc-mux/evidence.txt. Run from anywhere; needs only ./dev (Podman).
set -eu
cd "$(dirname "$0")/../.."
manifest=spikes/rpc-mux/Cargo.toml
{
    ./dev cargo test --locked --manifest-path "$manifest" -- --nocapture --test-threads=1 2>&1 |
        grep -v -e '^ *Compiling' -e '^ *Finished' -e '^ *Running' -e '^ *Doc-tests'
    ./dev cargo run --release --locked --manifest-path "$manifest" 2>/dev/null
} >spikes/rpc-mux/evidence.txt
