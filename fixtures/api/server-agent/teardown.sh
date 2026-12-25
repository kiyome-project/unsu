#!/bin/sh
# Removes what run.sh created for one slot (PROVENANCE): containers m5f<SLOT>-*, networks unsu_m5f<SLOT> and unsu_m5f<SLOT>b. -v also
# removes the anonymous /consul/data volume of the image. Nothing else.   teardown.sh SLOT
case ${1:-} in [0-9]) ;; *) echo "usage: teardown.sh SLOT (0 to 9)" >&2; exit 2 ;; esac
for c in $(podman ps -a --format '{{.Names}}' | grep "^m5f$1-"); do podman rm -f -v -t 0 "$c"; done
podman network rm -f "unsu_m5f$1" "unsu_m5f${1}b"
