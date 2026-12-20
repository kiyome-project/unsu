# Spike: Envoy ADS over tonic (ADR-0007)

A minimal `tonic` ADS server (`AggregatedDiscoveryService`, both
`StreamAggregatedResources` and `DeltaAggregatedResources`) drives a real Envoy.
It serves one listener (HTTP connection manager, inline route `/` to cluster
`backend`) and one `STRICT_DNS` cluster pointing at a test upstream. After
the first LDS ACK it pushes a valid cluster update, then a deliberately
invalid listener (port 70000, rejected by PGV validation) to provoke a NACK.

    spikes/envoy-ads/run.sh          # host prerequisite: podman; no published ports

The script builds the server in the dev image, creates the private network
`unsu-m5-envoy`, runs `upstream` (python http.server), `ads` (the server, in the
dev image) and `envoy`, and removes all three plus the network on every exit
path (trap). `ENVOY=<image@digest> spikes/envoy-ads/run.sh` runs another Envoy.
Images: Envoy `v1.40.2` (`sha256:49d3e8b6...`, newest in Consul 2.1.1's matrix,
`fixtures/api/recorded/agent-node.json`), `python:3.15-slim` (`sha256:82b100fe...`).
`evidence/` holds the server log (every ACK/NACK it observed) and the matching
Envoy `cds:`/`lds:`/`rejected` lines from the last run.

## Results

| Check (each in SotW `GRPC` and `DELTA_GRPC`) | Envoy 1.40.2 | Envoy 1.36.13 |
|---|---|---|
| ACK of CDS v1, version and nonce match what the server sent | pass | pass |
| ACK of LDS v1, version and nonce match | pass | pass |
| `GET /` through Envoy returns 200, upstream logs the request | pass | pass |
| ACK of the pushed cluster update (v2) | pass | pass |
| Server observes a NACK (`error_detail`, PGV message) for the invalid listener | pass | pass |
| Traffic still 200 after the NACK (previous listener kept) | pass | pass |

Totals: 14/14 per Envoy version (7 checks per mode). 1.36.13 is the oldest
version in the matrix; 1.37 to 1.39 were not run.

Protocol observations: a SotW NACK carries the last accepted `version_info` and
the nonce of the rejected response; delta requests carry no version, only
`response_nonce`, plus `error_detail` on a NACK. Envoy requested CDS first, then
LDS, over one stream.

## Proto source and size (measured, cold, release, dev image)

| | `envoy-types` 0.8.0 | `tonic-prost-build` from data-plane-api |
|---|---|---|
| Licence | Apache-2.0 | Apache-2.0 (protos), MIT (tonic-prost-build) |
| tonic / prost | 0.14 / 0.14 | 0.14 / 0.14 |
| Generated at | crate release (checked in, 412 files, 8.7 MB source) | our build, `protoc` required (5 root protos, 50 files, 988 KB) |
| Cold build time | 25.5 s for the crate alone; 41.8 s for the whole server | 23.5 s incl. `tonic-prost-build`; client side only |
| Artifact | 80 MB rlib; server binary 4.5 MB | 18.6 MB rlib (5 roots only) |
| Upkeep | crate bump (one maintainer, last commit 2026-12-16) | we maintain include paths, module tree, `prost-types`, proto pin |

`gen-compare/` is the second column. It reads the protos vendored in the
`envoy-types` package (a data-plane-api snapshot plus dependencies), so run it with
`ENVOY_PROTO_DIR=<cargo registry>/envoy-types-0.8.0/proto`; it is not part of
`run.sh`. Decision: ADR-0007 accepts `envoy-types`.

Not covered: `removed_resources`, EDS/RDS/SDS, ordering beyond CDS then LDS,
Envoy 1.37 to 1.39, TLS on the xDS port.
