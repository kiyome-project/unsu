# Spike: DNS answers on hickory-proto (ADR-0010)

Throwaway evidence crate, excluded from the workspace. A pure answer builder
`answer(query, catalog, config, tcp, rng) -> Message` on `hickory-proto` 0.26.4 (MIT OR Apache-2.0),
compared with `fixtures/dns/recorded/queries.jsonl`. Facts come from `docs/protocol/dns.md` and the
recordings only; no Consul source was read.

Run from the repository root: `./dev cargo test --manifest-path spikes/dns/Cargo.toml -- --nocapture`
(tally and mismatches) and `./dev cargo run --release --manifest-path spikes/dns/Cargo.toml` (throughput).

- `src/catalog.rs`: the catalog snapshot of `fixtures/dns/setup.sh` plus `client-1` (10.89.11.5) and
  the NS glue (`server-1..3` = 10.89.11.2..4), read from the recorded bytes.
- `src/lib.rs`: the builder. Forms: node A/AAAA/TXT/ANY/SRV, service (tag, RFC 2782, A/AAAA/SRV/TXT/ANY,
  addr targets, additionals, 3-record UDP cut without EDNS), `web-pq` (hard-coded), connect, `<hex>.addr`,
  NXDOMAIN and NODATA with SOA, SOA/NS for any name, REFUSED outside the domain, EDNS OPT echo.
  Not built: PTR (5 queries), other prepared queries, health filtering, `ingress`.
- `src/harness.rs`, `tests/recorded.rs`: the comparison.

## Comparison

1. Normalised: the hickory-decoded response must equal the recorded one: header (id 0x1234, AA, RD, RA, TC,
   rcode, OPT), question, and each section as a sorted set. SOA serial is masked, `10.89.*` is masked
   (the rules of `normalise.py`). `subset` queries compare record counts only.
2. Bytes: for the queries that pass 1, my sections are put in the recorded record order and the encoded
   message is compared with `response_hex` byte for byte, with the recorded SOA serial and compose
   addresses. This checks compression and RDATA layout, which the normalisation hides.

## Results (112 recorded queries)

| Form | Queries | Normalised equal | Bytes equal (of those byte-compared) |
|---|---|---|---|
| node | 18 | 18 | 18 |
| service | 39 | 39 | 34 of 36 (3 `big` subset queries: counts only, not byte-compared) |
| service (RFC 2782 tag label) | 9 | 9 | 9 |
| prepared query (`web-pq`) | 5 | 5 | 5 |
| connect | 4 | 4 | 4 |
| addr | 8 | 8 | 8 |
| soa/ns | 9 | 9 | 9 |
| apex / other (NXDOMAIN, virtual, ...) | 13 | 13 | 13 |
| outside domain (REFUSED) | 2 | 2 | 2 |
| PTR (not built) | 5 | 0 | 0 |
| **built forms** | **107** | **107** (3 by record count only, as dns.md section 9 prescribes for `subset`) | **102 of 104** (3 not byte-compared) |

Mismatches:

- PTR, 5 queries: not implemented (out of the spike's scope); the builder answers REFUSED.
- `big.service.consul SRV tcp` and `... SRV udp edns` (bytes only): same records, but 26 and 28 bytes
  longer than Consul's (1313 vs 1287, 1326 vs 1298). From the 17th additional A record on, Consul points the
  owner at the full SRV target name in the answer section (`c31f`), hickory writes the label and points at the
  suffix. Cause: `hickory-proto`'s encoder keeps at most 64 compression candidates
  (`COMPRESSION_CANDIDATE_LIMIT` in `serialize/binary/encoder.rs`). Valid DNS, not byte-identical, only for
  answers with more than about 16 distinct names. A byte-exact answer needs an own encoder for large answers or
  a fixture rule that ignores compression; the fixtures do not compare bytes across runs anyway (dns.md section 9).

Everything else, including name compression, SRV/SOA/NS RDATA and the OPT record, is byte-identical
to Consul once records are in the recorded order. Record order is random in Consul (dns.md section 8) and in
the builder (xorshift shuffle).

Findings while building:

- `hickory-proto` 0.26.4 turns on `once_cell/critical-section` unconditionally. A binary that links it needs
  `critical-section = { version = "1", features = ["std"] }`, or the link fails with undefined
  `_critical_section_1_0_acquire`.
- 0.26 API: `Message` has public fields (`metadata`, `queries`, `answers`, ...) and `Record` is a plain struct;
  `TXT::new` is deprecated for `TXT::try_new`.
- Recorded behaviour the builder needed beyond dns.md prose: node `ANY` for a hostname node is the CNAME
  alone; A on an IPv6 node and AAAA on an IPv4 node return the meta TXT in additional.
- Tagged addresses (`dual`) are not modelled: the lan address equals the node address in the fixture.

## Throughput (NFR-4)

`cargo run --release`, one thread, the 107 built queries in a loop (mean response 130 bytes), Intel Core Ultra 7
265U, laptop, no other tuning:

| Loop | answers/s |
|---|---|
| answer + encode | about 238,000 |
| request decode + answer + encode | about 255,000 (same order; noise) |

This is the pure builder with encoding, one core, without sockets, tokio or a real catalog read. Real
`.service.consul` QPS will be lower by the socket and catalog cost. A Go Consul comparison needs
`bench/dns`; it was not run.
