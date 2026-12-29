#!/usr/bin/env bash
# Records what record.sh leaves out (docs/protocol/cli.md, section 2.1): `lock` in detail, settings, errors, edge cases.
#   fixtures/cli/record-more.sh OUTDIR [GROUP...]     # all groups without GROUP: f1 f2 f3 (lock) f4 ... f12 f14 f15 f16 f17
# One throw-away container holds everything: the `consul` binary of the pinned image, its agents (all on loopback
# addresses), a logging proxy for each command, and more.py or more_f4.py. Its network has no way out. Nothing of the
# `reference` cluster is used or changed. Run twice (at the same time with ADDR=10.92.78.12) and compare:
# `diff -r -x times.json` of the two directories is empty; times.json holds seconds and is never the same.
# Takes about 25 minutes. Needs podman.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:?usage: record-more.sh OUTDIR [GROUP...]}
shift
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
ADDR=${ADDR:-10.92.78.11}
NET=unsu_cli_more
IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' "$ROOT/devenv/compose.yaml" | head -n 1)
PYTHON=docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d
TMP=$(mktemp -d)
NAME=unsu_cli_more_${ADDR##*.}
cleanup() {
    podman rm -f "$NAME" "$NAME-image" >/dev/null 2>&1 || true
    podman network rm $NET >/dev/null 2>&1 || true # stays while the other run uses it
    rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

podman network exists $NET || podman network create --internal --subnet 10.92.78.0/24 $NET >/dev/null
podman create --name "$NAME-image" "$IMAGE" >/dev/null
podman cp "$NAME-image:/bin/consul" "$TMP/consul"

lock=() rest=()
[ $# -gt 0 ] || set -- f1 f2 f3 f4 f5 f6 f7 f8 f9 f10 f11 f12 f14 f15 f16 f17
for g in "$@"; do case $g in f[123] | f[123]_*) lock+=("$g") ;; *) rest+=("$g") ;; esac done
record() { # SCRIPT GROUP...
    podman run --rm --init --name "$NAME" --network "$NET:ip=$ADDR" --memory 4g --dns-search . -e "MY_IP=$ADDR" \
        -v "$TMP:/consul:ro,z" -v "$ROOT/fixtures/cli:/h:ro,z" -v "$ROOT/fixtures/snapshot/consul-2.1.1:/snap:ro,z" -v "$OUT:/out:z" \
        "$PYTHON" python -B "/h/$1" /out "${@:2}"
}
[ ${#lock[@]} = 0 ] || record more.py "${lock[@]}"
[ ${#rest[@]} = 0 ] || record more_f4.py "${rest[@]}"
