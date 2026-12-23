#!/bin/sh
# Removes every container and network the task 3 runs created (names as in PROVENANCE).
for c in $(podman ps -a --format '{{.Names}}' | grep '^m4t3-'); do podman rm -f -v -t 0 "$c"; done
for n in unsu_m4t3 unsu_m4t3b unsu_m4t3c; do podman network rm -f "$n"; done
