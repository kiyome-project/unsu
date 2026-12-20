# ADR-0005: Server-rendered UI with askama, htmx 4 and Tabler

- Status: Proposed
- Date: 2026-12-20
- Spec: [07-ui.md](../spec/07-ui.md), [12-decisions.md](../spec/12-decisions.md)

## Context

The UI must cover the Consul UI's feature set without an SPA build chain (D-10). ronin made the same choice (ronin ADR-0005) and built the patterns: fragments, SSE live updates, nonce-gated htmx, CSRF.

## Decision

Render HTML on the server with askama templates; use htmx 4 for partial updates and SSE for live data; style with vendored Tabler 1.6. Reuse ronin's layout templates, CSP/CSRF middleware and Playwright helpers. No JS island is needed (Consul has no exec terminal).

## Consequences

- UI handlers share the service layer and ACL checks with `/v1`; the UI does not use `/v1/internal/ui/*`.
- Discovery-chain and topology views are server-rendered SVG.
- Strict CSP and no Node in the product build; Node is used only for Playwright tests.

## Alternatives considered

- Port the Consul Ember UI: HashiCorp assets and code are not reusable (CR-6).
- React/Svelte SPA: duplicate authorisation logic and a JS build chain.
