#!/bin/sh
# Removes every container and the network the M4d-2 task 18b runs created (PROVENANCE): containers m4d2m-*, network
# unsu_m4d2m. Nothing else.
for c in $(podman ps -a --format '{{.Names}}' | grep '^m4d2m-'); do podman rm -f -t 0 "$c"; done
podman network rm -f unsu_m4d2m
