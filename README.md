# unsu

A clean-room reimplementation of the Consul service-networking platform in Rust. The goal is compatibility with Consul 2.1.x (baseline 2.1.1) at the HTTP API, DNS, CLI, gRPC/xDS and server↔agent wire level, with a server-rendered web UI built on Tabler and htmx 4.

> **Status: Phase 1 (single-datacenter control plane) is done. It is there to try out, not for production.** `unsu agent -server` runs a server: it forms a cluster with other unsu servers, keeps the catalog, health checks, KV store and sessions, and serves Consul's server RPC and a part of its HTTP API: reads and writes of all of these, transactions, prepared queries, snapshots, and Raft and autopilot. Consul client agents can join, and snapshots go from Consul to unsu and back. It answers DNS queries for nodes, services and prepared queries. There are no ACLs yet: whoever reaches a port can read and change everything. Without `-server` it is a client agent that has the servers answer all of this; it registers services of its own and runs their checks, and it can keep answers in a cache. An operator has `join`, `leave`, `reload`, `monitor`, `debug` and the gossip keyring. Service mesh, several datacenters and the web UI come in later phases. There is no release yet. Which commands there are is in [Operating unsu](docs/operating.md#the-command-line). Read [Operating unsu](docs/operating.md) before you run a server.

unsu is an independent project. It is not affiliated with or endorsed by HashiCorp or IBM. "Consul" is a trademark of HashiCorp, used here only to describe compatibility.

## Getting started

The only prerequisite is [Podman](https://podman.io/) ≥ 6.1. On macOS or Windows, start a `podman machine` with at least 8 GiB of memory. All toolchains run in the pinned dev image ([spec 13](docs/spec/13-dev-environment.md)).

```sh
./dev test            # run all tests
./dev cov             # coverage with the CI gates
./dev shell           # shell inside the dev container
./dev --help          # all commands
```

## Repository layout

| Path | Contents |
|---|---|
| [docs/operating.md](docs/operating.md) | What an operator of unsu servers should know |
| [docs/spec/](docs/spec/README.md) | The specification: scope, architecture, compatibility, testing, roadmap |
| [docs/adr/](docs/adr/) | Architecture decision records |
| `crates/` | The Cargo workspace (one crate per component, see [spec 03](docs/spec/03-architecture.md)) |
| `xtask/` | Repository tooling (`cargo xtask layers`, `trace`, `exemptions`, ...) on the shared `kiyome-xtask` |
| `devenv/` | Pinned dev image reference and tool versions |
| `dev` | The dev wrapper script |

## License

[Apache-2.0](LICENSE)
