#!/bin/sh
# Tests swap.sh at each interruption point with dummy dirs. Run: sh fixtures/wire/swap_test.sh
set -u
# shellcheck disable=SC1091 # path is computed at run time
. "$(dirname "$0")/swap.sh"
fail=0
eq() { [ "$2" = "$3" ] || { echo "FAIL $1: got '$2', want '$3'"; fail=1; }; }
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT
OUT=$W/out
TMP=$W/tmp
fresh() { TMP=$W/tmp; rm -rf "$W/out" "$W/out.old" "$W/tmp"; SWAPPED=; mkdir "$W/out" "$W/tmp"; echo old >"$W/out/f"; echo new >"$W/tmp/f"; }
content() { cat "$1/f" 2>/dev/null || echo missing; }

fresh; swap_in
eq done_out "$(content "$OUT")" new
eq done_old "$([ -e "$OUT.old" ] && echo there || echo gone)" gone

fresh; swap_restore # interrupted before the first mv: nothing to restore
eq before "$(content "$OUT")" old

fresh; mv "$OUT" "$OUT.old"; swap_restore # between the two mvs
eq between "$(content "$OUT")" old

fresh; mv "$OUT" "$OUT.old"; mv "$TMP" "$OUT"; swap_restore # after the second mv, before SWAPPED
eq after_unflagged "$(content "$OUT")" old

fresh; mv "$OUT" "$OUT.old"; mv "$TMP" "$OUT"; SWAPPED=1; swap_restore # after SWAPPED
eq after_flagged "$(content "$OUT")" new
eq after_flagged_old "$([ -e "$OUT.old" ] && echo there || echo gone)" gone

fresh; mv "$OUT" "$OUT.old"; mv "$TMP" "$OUT"; export SWAPPED=1; rm "$OUT.old/f"; swap_restore # during rm -rf
eq half_deleted "$(content "$OUT")" new

fresh; rm -rf "$OUT"; mkdir "$TMP" 2>/dev/null; echo new >"$TMP/f"; swap_in # first capture ever: no $OUT
eq no_previous "$(content "$OUT")" new
exit $fail
