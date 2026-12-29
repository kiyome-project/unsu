#!/bin/sh
# Removes the containers m7wan-* with their anonymous volumes and the network of compose.yaml. Nothing else.
for c in s1 s2 s3 t1 t2 t3; do podman rm -f -v -t 0 "m7wan-$c"; done
podman network exists unsu_m7wan_wan && podman network rm unsu_m7wan_wan
