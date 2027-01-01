#!/bin/sh
# Mutation testing (COV-8) of what M13 names beside the critical crates of mutants.sh: what a reload takes over, the local
# state that it builds, who may write over HTTP, and the masking of secrets. No mutant may survive: cargo-mutants
# exits with 2 or 3 if one does. --file as well, as --re does not hold for the mutants "delete field". Extra arguments go to cargo-mutants, such as --list.
set -eu
masking='is_record|in_name|names_a_secret|ends_in_a_name|without_secrets|password|hide_all|is_secret|has_key|hide|without_url_secrets|masked|hides_a_password'
env -u CARGO_TARGET_DIR cargo mutants --output . \
    --package unsu-config --package unsu-agent --package unsu-http --package unsu-cli --package unsu-checks \
    --file crates/unsu-config/src/live.rs --file crates/unsu-agent/src/local/reload.rs --file crates/unsu-http/src/guard.rs \
    --file crates/unsu-cli/src/debug.rs --file crates/unsu-cli/src/decode.rs --file crates/unsu-checks/src/out.rs \
    --re '^crates/(unsu-config/src/live|unsu-agent/src/local/reload|unsu-http/src/guard)\.rs:' \
    --re "^crates/(unsu-cli/src/(debug|decode)|unsu-checks/src/out)\.rs:.*(replace | in )($masking)( |\$)" "$@"
