# ADR-0012: Podman dev container is the required toolchain

- Status: Accepted (adopts ronin ADR-0011, 2026-12-20)
- Date: 2026-12-20
- Spec: [13-dev-environment.md](../spec/13-dev-environment.md), [12-decisions.md](../spec/12-decisions.md)

## Context

Reproducible builds and CI parity need identical toolchains on every machine (D-12). ronin requires a pinned Podman image (ronin ADR-0011) and has the image, the `./dev` wrapper, the devcontainer and their tests in place.

## Decision

All dev tools run in a pinned Podman image used by `./dev`, the devcontainer and CI. The host needs only Podman. The image is the shared kiyome dev image `ghcr.io/kiyome-project/kiyome-dev`, built in `kiyome-project/kiyome-crates` (OQ-05, OQ-12, ADR-0006).

## Consequences

- `devenv/image.lock` pins the image by digest; Renovate updates tools and digest together.
- Host-native builds are unsupported except macOS/Windows release builds in CI.
- unsu adds compose profiles for Consul, Envoy, Vault, mixed clusters, federation and kind.

## Evidence

- ronin ADR: `docs/adr/0011-podman-dev-container.md`; Status became Accepted on ronin main in `c6018de` (docs(adr): add ADRs 0001-0011).
- `devenv/image.lock` pins `ghcr.io/kiyome-project/kiyome-dev` at digest `sha256:d2da16552f10151efc6a8905cdc4d5c03a46aeaa99055229733d2a21afb441dc`.
- The `./dev` wrapper at the repository root; CI job `dev-sync` (`.github/workflows/ci.yml`) checks the pinned tools against kiyome-crates.
- Fresh-machine check (DEV-011), 2026-12-20: Podman with an empty, separate storage root (no images, no volumes, no cargo caches); a fresh `git clone https://github.com/kiyome-project/unsu` of main (bdbf40b, on main); `./dev test` pulled the dev image by its `devenv/image.lock` digest, built and ran 9/9 tests green in 91 s wall clock.

## Alternatives considered

- Native toolchains via `rust-toolchain.toml` only.
- Nix flake.
- A separate image per project: several images with the same tools to maintain.
