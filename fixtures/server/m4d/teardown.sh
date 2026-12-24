#!/bin/sh
# Removes every container and network the M4d task 1 runs created (names as in PROVENANCE): containers m4d1-*,
# networks unsu_m4d1, unsu_m4d1b, unsu_m4d1c, unsu_m4d1e-*. -v: with their anonymous volumes. Nothing else.
for c in $(podman ps -a --format '{{.Names}}' | grep '^m4d1-'); do podman rm -f -v -t 0 "$c"; done
for n in unsu_m4d1 unsu_m4d1b unsu_m4d1c \
    unsu_m4d1e-cg unsu_m4d1e-cg2 unsu_m4d1e-pub unsu_m4d1e-pub2 unsu_m4d1e-u6 unsu_m4d1e-u6b unsu_m4d1e-doc6 unsu_m4d1e-g6 unsu_m4d1e-g6b; do
    podman network exists "$n" && podman network rm -f "$n"
done
