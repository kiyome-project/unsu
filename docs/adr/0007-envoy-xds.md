# ADR-0007: Envoy API types and the ADS server

- Status: Spike
- Date: 2026-12-20
- Spec: [04-compatibility.md](../spec/04-compatibility.md) §6 (XDS-001…005), [06-agent.md](../spec/06-agent.md) §6, [12-decisions.md](../spec/12-decisions.md)

## Context

Envoy sidecars and gateways get their configuration from Consul over xDS (ADS, state-of-the-world and delta). unsu needs Rust types for the Envoy v3 API and a gRPC server for the discovery services. Envoy's protos (`envoyproxy/data-plane-api`, with their dependencies `xds`, `protoc-gen-validate`, googleapis, OpenCensus/OpenTelemetry) are Apache-2.0; there is no clean-room concern.

## Decision

Spike two options and record the result here:

1. Generate types with `tonic-prost-build` from `data-plane-api` at a pinned commit that matches the newest Envoy version in Consul 2.1.1's matrix.
2. Use an existing crate that ships pre-generated Envoy types (e.g. `envoy-types`), if it is maintained and its proto version matches.

The ADS server is in-house on `tonic` in `unsu-xds`; the resource generator stays pure (ARC-2).

## Spike (Phase 0)

- A real Envoy (each version in the matrix) connects with a bootstrap from `unsu connect envoy -bootstrap`, receives a listener and a cluster over ADS and serves traffic.
- Delta xDS: subscribe, update, remove, NACK handling.
- Build time and binary size of the generated types.

## Consequences

- The proto version is pinned and bumped with the supported Envoy matrix (OQ-13).
- `protoc` is already in the dev image.

## Alternatives considered

- Hand-written JSON-over-REST xDS: Envoy supports it, but Consul uses gRPC ADS and consul-dataplane expects it.
- `go-control-plane` via FFI: Go toolchain in the product build.
