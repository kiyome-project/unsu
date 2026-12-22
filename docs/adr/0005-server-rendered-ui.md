# ADR-0005: Server-rendered UI with askama, htmx 4 and Tabler

- Status: Accepted (adopts ronin ADR-0005, 2026-12-20)
- Date: 2026-12-20
- Spec: [07-ui.md](../spec/07-ui.md), [12-decisions.md](../spec/12-decisions.md)

## Context

The UI must cover the Consul UI's feature set without an SPA build chain (D-10). ronin made the same choice (ronin ADR-0005) and built the patterns: fragments, SSE live updates, nonce-gated htmx, CSRF.

## Decision

Render HTML on the server with askama templates; use htmx 4 for partial updates and SSE for live data; style with vendored Tabler. Reuse ronin's layout templates, CSP/CSRF middleware and Playwright helpers. No JS island is needed (Consul has no exec terminal).

## Consequences

- UI handlers share the service layer and ACL checks with `/v1`; the UI does not use `/v1/internal/ui/*`.
- Discovery-chain and topology views are server-rendered SVG.
- Strict CSP and no Node in the product build; Node is used only for Playwright tests.

## Evidence

- ronin ADR: `docs/adr/0005-server-rendered-ui.md`; Status became Accepted on ronin main in `c6018de` (docs(adr): add ADRs 0001-0011).
- ronin's adopted patterns live in `crates/ronin-ui` (`src/security.rs` CSP, nonce and CSRF; `src/assets.rs`; `templates/base.html`; `tests/router.rs` with snapshots). The evidence is ronin's: unsu has no UI code yet (`crates/unsu-ui/src/lib.rs` is a stub; the UI is Phase 3).

## Alternatives considered

- Port the Consul Ember UI: HashiCorp assets and code are not reusable (CR-6).
- React/Svelte SPA: duplicate authorisation logic and a JS build chain.

**Note (2026-12-22, user decision, also adopted by ronin):** the UI follows the latest Tabler release and the latest htmx 4.x release instead of fixed versions (currently `@tabler/core` 1.8.5, `@tabler/icons` 3.61.0, `htmx.org` 4.0.2). The exact versions stay pinned in kiyome-crates `devenv/tools.toml` for reproducibility; Renovate raises them and holds htmx to 4.x.
