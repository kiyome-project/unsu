#!/bin/sh
# Removes every container and the network these runs created (PROVENANCE): containers m4d3n-*, volumes m4d3n-*, network unsu_m4d3n.
# -v also removes the anonymous /consul/data volume of the image. Nothing else.
for c in $(podman ps -a --format '{{.Names}}' | grep '^m4d3n-'); do podman rm -f -v -t 0 "$c"; done
for v in $(podman volume ls --format '{{.Name}}' | grep '^m4d3n-'); do podman volume rm "$v"; done
podman network exists unsu_m4d3n && podman network rm unsu_m4d3n
