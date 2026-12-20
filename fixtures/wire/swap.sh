#!/bin/sh
# Sourced by capture.sh (tested by swap_test.sh). Needs OUT and TMP; sets SWAPPED and TMP.
# Replaces the committed capture $OUT by $TMP without a window that loses both.

# Before the swap completes (SWAPPED unset) the previous capture, left as $OUT.old, is put back.
# After it, $OUT is the new capture and $OUT.old is only leftover.
swap_restore() {
    [ -d "$OUT.old" ] || return 0
    if [ "${SWAPPED:-}" = 1 ]; then
        rm -rf "$OUT.old"
    else
        rm -rf "$OUT" && mv "$OUT.old" "$OUT"
    fi
}

swap_in() {
    if [ -d "$OUT" ]; then mv "$OUT" "$OUT.old"; fi
    mv "$TMP" "$OUT"
    SWAPPED=1
    TMP=
    rm -rf "$OUT.old"
}
