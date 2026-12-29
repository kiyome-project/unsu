# ADR-0010: DNS server on hickory-proto

- Status: Accepted (2026-12-20, spike result)
- Date: 2026-12-20
- Spec: [04-compatibility.md](../spec/04-compatibility.md) §2 (DNS-001…006), [06-agent.md](../spec/06-agent.md) §4, [12-decisions.md](../spec/12-decisions.md)

## Context

Every agent serves DNS on port 8600. Answers must match Consul's after normalisation: lookup forms, record types, ordering, TTLs, truncation, EDNS, SOA/NS, recursion. A full DNS server framework imposes its own authority/zone model, which does not fit Consul's computed answers.

## Decision

Use `hickory-proto` for message parsing and encoding only. The listeners (UDP and TCP on tokio), the lookup-form parser and the answer builder are in-house in `unsu-dns`; the answer builder is a pure function `(query, catalog view, config, rng) → message`. Recursion uses `hickory-resolver` (already a ronin dependency).

## Spike (Phase 0)

- Encode responses that match recorded Consul answers byte for byte after normalisation (compression, record order, EDNS OPT record, truncation flag).
- Throughput against NFR-4 on one agent.

## Evidence

Spike: [`spikes/dns`](../../spikes/dns/README.md), `hickory-proto` 0.26.4 (MIT OR Apache-2.0), a pure answer
builder over a fixed catalog snapshot of `fixtures/dns/setup.sh`, compared with `fixtures/dns/recorded/queries.jsonl`.

- 107 of 107 recorded queries (3 of them, the `big.service` UDP `subset` queries, are checked by record count only: the server returns a random subset, see dns.md section 9) for the built forms (node, service, RFC 2782, prepared query, connect, `addr`,
  SOA/NS, NXDOMAIN/NODATA with SOA, apex, REFUSED) equal the recorded responses after the documented normalisation.
  PTR (5 queries) was not built.
- Byte for byte, with records in the recorded order: 102 of the 104 byte-compared queries; the 3 `subset` queries are not byte-compared. The two others (`big.service` SRV, 20 instances,
  TCP and UDP+EDNS) have the same records but 26 and 28 more bytes, because hickory's encoder keeps at most
  64 compression candidates and Consul points later additional owners at the full SRV target.
- Throughput of the builder plus encoding on one core (release, 107-query mix): about 240,000 answers/s. Sockets,
  tokio and the catalog read are not included; NFR-4 against Go Consul still needs `bench/dns`.
- `hickory-proto` 0.26.4 needs `critical-section` with the `std` feature in the final binary.

## Consequences

- One DNS library family (hickory) for parsing, encoding and recursion.
- Answers are byte-identical to Consul's except for the compression of answers with more than about 16 distinct
  names; accept it (valid DNS, order is random anyway) or write that encoder path by hand.
- PTR, health filtering, prepared-query lookup and tagged addresses are not covered by the spike and go to
  the production `unsu-dns` crate.
- Fuzz targets cover the lookup-form parser and the hickory parsing path (DNSS-004).

## Amendment, 2026-12-29 (M6)

`hickory-proto` no longer parses and encodes the messages. `packet.rs` in `unsu-dns` reads the question and the
records itself, since bad packets have to be answered as Consul does (`dns.md` §14), and has an encoder of its own,
since the cut of an answer needs its size at each step and more than 64 names to point to (`dns.md` §13). Of
hickory remain the types, the reading of a name, the header and the data of some records. The fuzz target
`dns_query` covers both parts.

## Amendment, 2026-12-29 (recursors)

"Recursion uses `hickory-resolver`" no longer holds, and no other crate takes its place. That one is a caching
resolver for programs: it takes queries apart, retries, keeps answers and builds them anew. Consul does the opposite
(`dns.md` §19): one try for each recursor, nothing kept, and the bytes of the answer as they came. What that needs is a
socket, a deadline and a check that the answer belongs to the question, which is `recurse.rs` in `unsu-dns`. Of
hickory, `Message::from_vec` reads the answers that a host name is followed with, up to 4096 bytes. The fuzz target
`dns_reply` covers all of it. If recursors have to be asked over TLS one day, the crate can come back behind
`Recursion::ask`.

## Alternatives considered

- `hickory-server`: authority model does not fit computed answers; more code to bend than to write.
- Own wire codec: more code to fuzz; hickory-proto is maintained and widely used.
