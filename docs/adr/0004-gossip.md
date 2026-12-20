# ADR-0004: Serf/memberlist: the shared implementation

- Status: Spike (Consul tag set, WAN pool)
- Date: 2026-12-20
- Spec: [04-compatibility.md](../spec/04-compatibility.md) (WIRE-003, WIRE-006, WIRE-008), [12-decisions.md](../spec/12-decisions.md)

## Context

Consul uses hashicorp/memberlist and serf for the LAN pool (all agents) and the WAN pool (servers), plus Serf user events, queries (keyring, `exec`) and network coordinates. ronin rejected the `memberlist`/`serf` crates as not wire-compatible and decided on an in-house implementation, proven by a prototype that joined Go memberlist, Go Serf and a Nomad server (ronin ADR-0004).

## Decision

Use the shared in-house gossip crate (ADR-0006). unsu adds the Consul layer on top: the LAN/WAN tag sets, `serfHealth`, user-event payloads, keyring queries and coordinate exchange, all from `docs/protocol/gossip.md`.

## Spike (Phase 0)

- Join a Consul 2.1.1 LAN pool with Consul's client-agent tags; Go members see unsu as alive and the servers register it in the catalog.
- The same with server tags in the WAN pool.
- Encrypted pools, keyring rotation via queries.
- Network coordinates match Go's within tolerance for the same RTT samples.

## Consequences

- Gossip fixes land in the shared crate and benefit ronin.
- The Consul tag set and the `build` value (OQ-03) are part of WIRE-008.

## Alternatives considered

- `memberlist`/`serf` crates: not wire-compatible (ronin ADR-0004).
- A Consul-specific fork of ronin's gossip code: diverges immediately (ARC-8).
