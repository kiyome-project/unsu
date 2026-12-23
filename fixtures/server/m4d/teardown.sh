#!/bin/sh
# Removes every container and network the M4d task 1 runs created (names as in PROVENANCE): containers m4d1-*,
# networks unsu_m4d1, unsu_m4d1b, unsu_m4d1c. -v: with their anonymous volumes. Nothing else.
for c in $(podman ps -a --format '{{.Names}}' | grep '^m4d1-'); do podman rm -f -v -t 0 "$c"; done
for n in unsu_m4d1 unsu_m4d1b unsu_m4d1c; do podman network rm -f "$n"; done
