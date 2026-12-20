#!/usr/bin/env bash
# Envoy ADS spike for ADR-0007: a tonic ADS server drives a real Envoy over
# state-of-the-world and delta xDS on a private podman network. Host
# prerequisite: podman. Usage: spikes/envoy-ads/run.sh
set -euo pipefail

cd "$(dirname "$0")"
ROOT=$(cd ../.. && pwd)
NET=unsu-m5-envoy
# Envoy v1.40.2 (newest in Consul 2.1.1's matrix, fixtures/api/recorded/agent-node.json).
ENVOY=${ENVOY:-docker.io/envoyproxy/envoy:v1.40.2@sha256:49d3e8b6246d1a804acffaebe42f2799edc77b77a37a97709ef742af90b6d223}
# python:3.15-slim: upstream HTTP server and HTTP client.
PY=docker.io/library/python:3.15-slim@sha256:82b100fe5a2c095d1a0fa420414f8a0aff2703543f886fa20938c1b75aceeb20
DEV=$(sed -n 's/^image = "\(.*\)"/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"/\1/p' "$ROOT/devenv/image.lock")
OUT=$(mktemp -d)
BIN=$PWD/bin
CTRS=(ads envoy upstream)

cleanup() {
  podman rm -f -t 0 "${CTRS[@]}" >/dev/null 2>&1 || true
  podman network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$OUT"
}
trap cleanup EXIT INT TERM

pass=0
fail=0
check() { # name status
  if [ "$2" = 0 ]; then pass=$((pass + 1)); printf 'PASS  %s\n' "$1"; else fail=$((fail + 1)); printf 'FAIL  %s\n' "$1"; fi
}
# wait_for FILE PATTERN SECS
wait_for() {
  for _ in $(seq $(($3 * 2))); do grep -q -- "$2" "$1" 2>/dev/null && return 0; sleep 0.5; done
  return 1
}
client() { podman run --rm --network "$NET" "$PY" python -c "import urllib.request as u,sys;r=u.urlopen(sys.argv[1],timeout=5);print(r.status);print(r.read().decode())" "$1"; }

echo "== build (dev image)"
mkdir -p "$BIN"
start=$(date +%s)
"$ROOT/dev" sh -c 'cd /work/spikes/envoy-ads && CARGO_TARGET_DIR=/cache/target/spike-envoy-ads cargo build --release --quiet && cp /cache/target/spike-envoy-ads/release/spike-envoy-ads bin/ads-server'
echo "build: $(($(date +%s) - start)) s, binary $(stat -c %s "$BIN/ads-server") bytes"

run_mode() { # sotw|delta
  local mode=$1 api=GRPC log="$OUT/$1"
  [ "$mode" = delta ] && api=DELTA_GRPC
  echo "== $mode"
  podman network create "$NET" >/dev/null
  podman run -d --name upstream --network "$NET" "$PY" python -m http.server 8000 >/dev/null
  podman run -d --name ads --network "$NET" -v "$BIN:/spike:ro,Z" "$DEV" /spike/ads-server 0.0.0.0:18000 upstream:8000 >/dev/null
  podman logs -f ads >"$log.ads" 2>&1 &
  sed "s/@API_TYPE@/$api/" envoy.yaml >"$OUT/envoy-$mode.yaml"
  podman run -d --name envoy --network "$NET" -v "$OUT/envoy-$mode.yaml:/etc/envoy/envoy.yaml:ro,Z" "$ENVOY" -c /etc/envoy/envoy.yaml --log-level info >/dev/null
  podman logs -f envoy >"$log.envoy" 2>&1 &

  wait_for "$log.ads" "event=ACK mode=$mode type=Listener version=1" 20
  check "$mode: Envoy ACKs CDS v1 (version+nonce match)" "$(grep -q "event=ACK mode=$mode type=Cluster version=1 nonce=" "$log.ads"; echo $?)"
  check "$mode: Envoy ACKs LDS v1 (version+nonce match)" "$(grep -q "event=ACK mode=$mode type=Listener version=1 nonce=" "$log.ads"; echo $?)"

  # Retry until the cluster has resolved and warmed.
  local code=1 body=""
  for _ in $(seq 10); do
    if body=$(client http://envoy:10000/ 2>/dev/null) && [ "$(head -1 <<<"$body")" = 200 ]; then code=0; break; fi
    sleep 0.5
  done
  check "$mode: GET through Envoy returns 200 from the upstream" "$code"
  grep -q "GET / HTTP" <(podman logs upstream 2>&1) && up=0 || up=1
  check "$mode: upstream saw the request" "$up"

  wait_for "$log.ads" "event=ACK mode=$mode type=Cluster version=2" 15
  check "$mode: Envoy ACKs the pushed cluster update (v2)" "$(grep -q "event=ACK mode=$mode type=Cluster version=2" "$log.ads"; echo $?)"
  wait_for "$log.ads" "event=NACK mode=$mode type=Listener" 15
  check "$mode: server observes a NACK for the invalid listener" "$(grep -q "event=NACK mode=$mode type=Listener" "$log.ads"; echo $?)"
  grep "event=NACK" "$log.ads" | head -1 | cut -c1-300 | sed 's/^/      /'
  sleep 1
  body=$(client http://envoy:10000/ 2>/dev/null | head -1 || true)
  check "$mode: traffic still 200 after the NACK (old listener kept)" "$([ "$body" = 200 ]; echo $?)"
  client http://envoy:9901/stats?filter=control_plane 2>/dev/null | tail -n +2 | sed 's/^/      /' || true
  mkdir -p evidence; cp "$log.ads" "evidence/$mode.ads.log"; grep -E "cds:|lds:|rejected" "$log.envoy" >"evidence/$mode.envoy.log" || true

  podman rm -f -t 0 "${CTRS[@]}" >/dev/null
  podman network rm "$NET" >/dev/null
  wait || true
}

run_mode sotw
run_mode delta
echo "passed: $pass, failed: $fail"
[ "$fail" = 0 ]
