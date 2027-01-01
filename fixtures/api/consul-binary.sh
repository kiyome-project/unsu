#!/bin/sh
# Copies the program of the pinned Consul image to target/mixed/bin/consul, for crates/unsu/tests/mixed_agents.rs.
# It is only run, as a black box (docs/spec/02-clean-room.md, CR-2).
set -eu
cd "$(dirname "$0")/../.."
IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/consul:[^ ]*\).*$/\1/p' devenv/compose.yaml | head -n 1)
mkdir -p target/mixed/bin
container=$(podman create --network none "$IMAGE")
trap 'podman rm -v "$container" >/dev/null' EXIT
podman cp "$container:/bin/consul" target/mixed/bin/consul
