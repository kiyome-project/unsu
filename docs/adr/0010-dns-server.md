# ADR-0010: DNS server on hickory-proto

- Status: Spike
- Date: 2026-12-20
- Spec: [04-compatibility.md](../spec/04-compatibility.md) §2 (DNS-001…006), [06-agent.md](../spec/06-agent.md) §4, [12-decisions.md](../spec/12-decisions.md)

## Context

Every agent serves DNS on port 8600. Answers must match Consul's after normalisation: lookup forms, record types, ordering, TTLs, truncation, EDNS, SOA/NS, recursion. A full DNS server framework imposes its own authority/zone model, which does not fit Consul's computed answers.

## Decision

Use `hickory-proto` for message parsing and encoding only. The listeners (UDP and TCP on tokio), the lookup-form parser and the answer builder are in-house in `unsu-dns`; the answer builder is a pure function `(query, catalog view, config, rng) → message`. Recursion uses `hickory-resolver` (already a ronin dependency).

## Spike (Phase 0)

- Encode responses that match recorded Consul answers byte for byte after normalisation (compression, record order, EDNS OPT record, truncation flag).
- Throughput against NFR-4 on one agent.

## Consequences

- One DNS library family (hickory) for parsing, encoding and recursion.
- Fuzz targets cover the lookup-form parser and the hickory parsing path (DNSS-004).

## Alternatives considered

- `hickory-server`: authority model does not fit computed answers; more code to bend than to write.
- Own wire codec: more code to fuzz; hickory-proto is maintained and widely used.
