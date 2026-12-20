# Contributing to unsu

unsu reimplements software whose current source is under the Business Source License (Consul >= 1.17). Read [docs/spec/02-clean-room.md](docs/spec/02-clean-room.md) before contributing. The rules are mandatory.

## Clean-room rules

Two teams work on each epic and never switch within it (CR-3).

- **Implementation team** writes unsu code and tests. It works only from `docs/`, public documentation, recorded fixtures and ronin's `docs/` and code. **It must not read Consul source code** released under BUSL (Consul >= 1.17, release 2.x), including the Go `api` package.
- **Protocol team** documents behaviour in `docs/protocol/` and records fixtures. It does not write unsu code for the same epic. It may read MPL-2.0 Consul source only for tags and directories whose `LICENSE` is MPL-2.0 (OQ-02), with attribution.
- **Team declaration per epic (CR-3).** State your team in the PR description: `Clean-room team: protocol | implementation`, and the epic. Having read BUSL Nomad source does not taint unsu work, but a protocol-team member of an epic cannot implement it.
- **Sources (CR-1).** Every protocol doc cites its sources: a doc URL, a capture file, or an MPL-licensed file with commit.
- **Fixtures (CR-2)** are recorded outputs of the reference binary with non-deterministic fields normalised. Recording is protocol-team work (CR-3): `fixtures/api/record.sh` records API scenarios against the `reference` compose profile, `fixtures/wire/capture.sh` records client RPC traffic. Both run on the host (podman) and are described in [fixtures/README.md](fixtures/README.md).
- **AI tooling (CR-4).** Prompt assistants only with material from `docs/`. Never paste Consul source into a prompt. CI runs a similarity scanner (`cargo xtask similarity`, token-level winnowing) against the Consul 2.1.1 tree in an isolated job and fails on matches of 30 tokens or more. Its output is a pointer, never source text. Use Rust identifiers and unsu's own domain model; wire-visible names (JSON keys, msgpack fields, DNS labels, xDS resource names, CLI flags, config keys) are the exception.
- **Black-box suites (CR-5).** Black-box test suites may run against unsu as long as they are not distributed with it: the Go `api` package tests, the Terraform provider, consul-template and the consul-k8s acceptance tests. Their licences are still to be confirmed per OQ-02; counsel's confirmation is recorded under OQ-01.
- **Shared code (CR-7).** Changes to `kiyome-crates` follow the rules of every product that uses it.
- **No BUSL code, no HashiCorp branding (CR-6).** Everything here is Apache-2.0.

## Developer Certificate of Origin

Every commit must carry a `Signed-off-by:` trailer (`git commit -s`), certifying the [DCO](https://developercertificate.org/).

## Development environment

Everything runs in the pinned Podman image (`devenv/image.lock`, [spec 13](docs/spec/13-dev-environment.md)). The host needs only Podman.

```sh
./dev test                         # cargo nextest run --workspace
./dev cov                          # coverage + gates
./dev cargo clippy --workspace --all-targets -- -D warnings
./dev cargo fmt --all
./dev cargo xtask layers           # crate layering
./dev cargo xtask trace            # requirement traceability report
```

These files are shared with the other kiyome repositories and copied verbatim from `kiyome-crates` at the pinned tag. Do not edit them here; change them in `kiyome-crates` and bump the `kiyome-*` tag in `Cargo.toml` (the `dev-sync` job checks this):

- `dev`
- `devenv/tools.toml`
- `devenv/image.lock`
- `devenv/scripts/coverage.sh`
- `devenv/scripts/mutants.sh`

## Gates

A PR passes all of these (the `ci` workflow runs them in the pinned image):

1. `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`
2. `cargo nextest run --workspace`
3. `cargo xtask layers`, `cargo xtask exemptions --check`, `cargo xtask schema-check`, `cargo xtask structs-gen --check`
4. `cargo deny check` (advisories, bans, licenses, sources), `cargo audit --deny warnings`, `cargo machete`, `typos`, `shellcheck`
5. Coverage (`./dev cov`): >= 90 % line / 80 % branch per crate, >= 95 % / 90 % for the COV-3 crates, no drop against `coverage-baseline.json`, patch coverage >= 90 %
6. `cargo xtask trace`: every touched requirement is referenced by a test (`// req: XXX-nnn`)
7. `cargo xtask similarity` against the Consul corpus (CR-4)
8. `dev-sync`: the files above equal `kiyome-crates` at the pinned tag, all `kiyome-*` dependencies use that one tag, and the tag's image smoke test passes
9. Nightly: `cargo-mutants` on the COV-3 crates, score >= 85 %

Also required per spec 08 §1: tests for every new or changed function including error paths, updated fixtures when a wire or API surface changes, and an updated spec or ADR when a decision changes.

Coverage exemptions need `#[cfg_attr(coverage_nightly, coverage(off))]` plus a comment with the exemption marker and a reason. Regenerate the register with `./dev cargo xtask exemptions`. When coverage improves, record the new baseline: `UPDATE_BASELINE=1 ./dev cov`.

## Commits

Use [Conventional Commits](https://www.conventionalcommits.org/) (`feat(scope): ...`, `fix: ...`, `build: ...`, `docs: ...`), one logical change per commit, with the DCO trailer.
