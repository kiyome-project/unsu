#!/bin/sh
# S1: the tests of the Go api module (MPL-2.0) as a black box, in containers without a network. The module is fetched into a
# directory outside the repository and never copied here; only names and results are kept.
# run.sh DIR build                      fetch and build (needs the network)
# run.sh DIR consul-N                   against Consul 2.1.1, the whole suite in one process
# run.sh DIR unsu-N UNSU [shim-helped]  against an unsu binary, a process for each test, since one that panics ends its process
# shellcheck disable=SC2016 # expanded inside the container
set -eu
V=v1.35.1
HERE=$(cd "$(dirname "$0")" && pwd)
D=$1 RUN=$2 UNSU=${3:-} SHIM=${4:-shim}
mkdir -p "$D/src" "$D/out"
go() { podman run --rm -v "$D/src:/src:z" -v "$D/out:/out:z" "$@"; }
case $RUN in
build)
    go --entrypoint sh docker.io/library/golang:1.26.11-alpine@sha256:f496f8c537ed506626ee1a6913afb32c45068a48697163c088f604cc775a0c38 -euc "go mod download -json github.com/hashicorp/consul/api@$V
        cp -r \$(go env GOMODCACHE)/github.com/hashicorp/consul/api@$V /src/api; chmod -R u+w /src/api; cd /src/api
        go mod edit -dropreplace github.com/hashicorp/consul/sdk
        go test -c -o /out/api.test .; /out/api.test -test.list . > /out/list.txt" ;;
consul-*)
    go --name "s1-$RUN" --network none --memory 4g -e RUN="$RUN" -v "$HERE/$SHIM:/shim:ro,z" --entrypoint sh docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04 -c '
        cd /src/api; PATH=/shim:$PATH /out/api.test -test.v -test.parallel 2 -test.timeout 50m > /out/$RUN.log 2>&1' ;;
unsu-*)
    go --name "s1-$RUN" --network none --memory 4g --cpus 3 -e RUN="$RUN" -e REAL=/unsu -v "$UNSU:/unsu:ro,z" -v "$HERE/$SHIM:/shim:ro,z" --entrypoint sh docker.io/library/python:3.15-slim@sha256:82b100fe5a2c095d1a0fa420414f8a0aff2703543f886fa20938c1b75aceeb20 -c '
        cd /src/api; export PATH=/shim:$PATH; mkdir -p /out/$RUN.d
        grep ^Test /out/list.txt | xargs -P 3 -I{} sh -c "/out/api.test -test.v -test.timeout 3m -test.run ^{}\\$ > /out/$RUN.d/{} 2>&1"
        cat /out/$RUN.d/* > /out/$RUN.log' ;;
esac
