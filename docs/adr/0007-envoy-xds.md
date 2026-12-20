# ADR-0007: Envoy API types and the ADS server

- Status: Accepted (2026-12-20)
- Date: 2026-12-20
- Spec: [04-compatibility.md](../spec/04-compatibility.md) §6 (XDS-001…005), [06-agent.md](../spec/06-agent.md) §6, [12-decisions.md](../spec/12-decisions.md)

## Context

Envoy sidecars and gateways get their configuration from Consul over xDS (ADS, state-of-the-world and delta). unsu needs Rust types for the Envoy v3 API and a gRPC server for the discovery services. Envoy's protos (`envoyproxy/data-plane-api`, with their dependencies `xds`, `protoc-gen-validate`, googleapis, OpenCensus/OpenTelemetry) are Apache-2.0; there is no clean-room concern.

## Decision

Use the `envoy-types` crate (option 2) for the Envoy v3 API types and the generated `AggregatedDiscoveryService` trait; do not generate types in-tree.

- `envoy-types` 0.8.0 (2026-12-04), Apache-2.0, `tonic`/`prost` 0.14 (the versions unsu uses), MSRV 1.88, no build script and no `protoc` at build time. It ships the generated bindings plus a snapshot of `data-plane-api` and its dependencies (`xds`, `protoc-gen-validate`, googleapis, cel-spec, OpenTelemetry), 412 generated files, and a descriptor set. Its CI regenerates and compares the checked-in bindings against pinned upstream submodules. Maintenance: one maintainer, the last commit was a bindings refresh on 2026-12-16, about 2.9 M downloads. The snapshot already contains very recent filters (`mcp_router`), so it is at least as new as Envoy 1.40.
- Generating the same types ourselves with `tonic-prost-build` works (measured in `spikes/envoy-ads/gen-compare`) but we would own the include paths, the module tree (`include_file`), the `prost-types` mapping and every `data-plane-api` bump, for no functional gain. Option 1 stays the fallback if the crate stops following Envoy (bump trigger: the supported matrix gains a version whose protos the crate lacks).
- The ADS server is in-house on `tonic` in `unsu-xds`; the resource generator stays pure (ARC-2). `unsu-xds` pins `envoy-types` with `=` and bumps it with the supported Envoy matrix (OQ-13). The generated messages are `#[non_exhaustive]`, so resources are built with `Default::default()` plus field assignment.
- The crate compiles to an 80 MB rlib and adds ~25 s to a cold release build, but only the used messages end up in the binary (4.5 MB). Acceptable for a server crate; keep it out of crates that do not speak xDS.

## Evidence (Phase 0 spike)

`spikes/envoy-ads/run.sh` (details and results table in the spike README): a tonic ADS server serves one listener (HCM, inline route, router) and one `STRICT_DNS` cluster to a real Envoy on a private podman network.

- Envoy v1.40.2 (digest-pinned) and, as an extra data point, v1.36.13 (the oldest in Consul 2.1.1's matrix), both state-of-the-world and delta: 14/14 checks per version. Envoy ACKs CDS and LDS with matching version and nonce, `GET /` through Envoy returns 200 from the upstream container, a pushed cluster update is ACKed, and an invalid listener (port 70000, rejected by PGV validation) is NACKed with `error_detail` that the server observes; Envoy keeps serving the previous listener.
- SotW and delta differ as documented: in SotW a NACK repeats the last accepted `version_info` with the rejected response's nonce; delta requests carry no version, only `response_nonce` (+ `error_detail` on NACK).
- Cold release build of the server: 41.8 s wall, binary 4.5 MB. `envoy-types` alone: 25.5 s. In-tree generation of the five needed root protos (50 files) plus their imports: 23.5 s cold including `tonic-prost-build`, 988 KB of generated Rust.

Not covered by the spike: `removed_resources` and resource ordering beyond CDS before LDS, EDS/RDS/SDS, Envoy 1.37 to 1.39, TLS to the xDS port. They belong to the `unsu-xds` implementation and XDS-002/004.

## Consequences

- The proto version is the crate's snapshot; it is pinned and bumped with the supported Envoy matrix (OQ-13).
- New production dependency for `unsu-xds`: `envoy-types` (DEP-4 note goes in the commit that adds it: Apache-2.0, 0.8.0, maintainer activity as above, single maintainer risk mitigated by the fallback).
- `protoc` is not needed to build unsu; it stays in the dev image for other tools.

## Alternatives considered

- Hand-written JSON-over-REST xDS: Envoy supports it, but Consul uses gRPC ADS and consul-dataplane expects it.
- `go-control-plane` via FFI: Go toolchain in the product build.
