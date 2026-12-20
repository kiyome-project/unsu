# ADR-0004: Serf/memberlist: the shared implementation

- Status: Accepted (LAN pool, plaintext and encrypted); WAN pool, keyring and coordinates still to prove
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

## Evidence for Consul (2026-12-20)

`spikes/gossip/run.sh`: ronin's prototype, unchanged except for Consul's client tag set, joined a Consul 2.1.1 server (pinned image, private podman network) on the LAN port 8301.

| Check | Plaintext | Encrypted (`consul keygen` key) |
|---|---|---|
| Server's `/v1/agent/members` lists the Rust member alive, tags identical to `consul-2.1.1-lan-client-tags.json` | pass | pass |
| `/v1/catalog/nodes` lists it | pass | pass |
| Alive after 35 s of probing | pass | pass |

The catalog entry appeared with no RPC from the Rust node: the server registers a joined LAN member itself. Details in `spikes/gossip/README.md`.

## Consequences

- The prototype is wire-compatible with Consul 2.1.1 on the LAN pool; the shared crate can start from it.
- Gossip fixes land in the shared crate and benefit ronin.
- The Consul tag set and the `build` value (OQ-03) are part of WIRE-008.

## Alternatives considered

- `memberlist`/`serf` crates: not wire-compatible (ronin ADR-0004).
- A Consul-specific fork of ronin's gossip code: diverges immediately (ARC-8).
