#!/bin/sh
# Removes every container and the network the M4d-2 task 16 runs created (PROVENANCE): containers m4d2-*, network
# unsu_m4d2. -v: with their anonymous volumes. Nothing else.
for c in $(podman ps -a --format '{{.Names}}' | grep '^m4d2-'); do podman rm -f -v -t 0 "$c"; done
podman network rm -f unsu_m4d2
