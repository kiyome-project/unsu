#!/bin/sh
# Mutation testing (COV-8) of what M14 names: the filters of an event and the index of the list, whether the handler of a watch
# runs, who may run a command and what ends it. No mutant may survive, as in mutants-operations.sh. Extra arguments go to
# cargo-mutants, such as --list or --shard 0/3; all of it takes about 5 h.
# Excluded: a reader of a pattern or of the output of a program that never gets to its end. It loops without a wait,
# so no test can end it, and it takes all the memory.
set -eu
decides='Watches|Runner|run|tell|start|replace|stop|take|find|asked|job|with|ack|look|all_of'
env -u CARGO_TARGET_DIR cargo mutants --output . \
    --package unsu-agent --package unsu-state --package unsu-checks \
    --file crates/unsu-agent/src/events.rs --file crates/unsu-agent/src/watch.rs --file crates/unsu-agent/src/exec.rs \
    --file crates/unsu-state/src/go_regex.rs --file crates/unsu-checks/src/program.rs \
    --re '^crates/(unsu-agent/src/events|unsu-state/src/go_regex|unsu-checks/src/program)\.rs:' \
    --re "^crates/unsu-agent/src/(watch|exec)\.rs:.*(replace | in |::)($decides)( |\$)" \
    --exclude-re "replace Reader<'a>::next -> " --exclude-re 'replace Program::read -> bool with true' "$@"
