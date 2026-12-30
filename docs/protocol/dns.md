# DNS interface

Status: M8 task 1, 2026-12-30: sections 15.1 (a server that catches up, G3) and 19.1 to 19.6 (recursors, R1 to R9) are new. M6 task 1, 2026-12-28: sections 13 to 28, and section 29 of 2026-12-29, are new (what a UDP answer keeps, malformed packets, lookups without a leader, `domain`, `recursors`, TTLs, odd names, NS set, TCP connections, precedence and case of the names of prepared queries), and sections 2, 4, 5, 7, 9, 11 and 12 are corrected by them. Phase 1 M2, 2026-12-21 (Phase 0 draft 2026-12-20). Covers DNS-001 and DNS-002 (lookup forms, record types,
negative answers) for the default `dns_config` of Consul 2.1.1, and in sections 10 and 11 the prepared-query
templates, the `.dc` form, PTR, health filtering and the `dns_config` variants of DNS-003 (answer limits,
`enable_truncate`, `only_passing`, TTLs, SOA, node-meta TXT), all observed as a black box. DNS-005 (ACLs) and a few forms that
need extra setup are *open* (section 12). Facts and tables only; no source was read.

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Public DNS docs for v2.1.x: <https://developer.hashicorp.com/consul/docs/services/discovery/dns-overview>, `dns-static-lookups`, `dns-configuration` | public documentation | the names of the lookup forms, which record types to try |
| Reference binary `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04` (profile `reference`, datacenter `unsu-ref`, domain `consul.`, default `dns_config`) | black box | every byte and field in this document |
| Public docs, prepared-query templates: <https://developer.hashicorp.com/consul/api-docs/query> and the `dns_config` reference of the agent configuration page | public documentation | the template variable names (`${name.full}`, `${name.prefix}`, `${name.suffix}`, `${match(N)}`) and the `dns_config` key names tried in section 11 |
| Variant client agents: the same reference image, one per `fixtures/dns/variants/*.hcl`, joined by static IP on `unsu_ref` (section 11) | black box | every observation in sections 10 and 11 |
| RFC 1035, RFC 2782, RFC 6891 | IETF | wire format of messages, SRV, EDNS0 |
| DNS client: `docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d` (python:3.15-slim) running `fixtures/dns/query.py` | PSF licence (tool only) | sending queries and decoding responses |

No Consul source file was used. Nothing here is derived from the public docs beyond names of query forms,
template variables and configuration keys; all behaviour is observed. Recordings: `fixtures/dns/` (section 9).

## 2. Transport and message framing

| Fact | Observation |
|---|---|
| Port | the client agent answers on 8600, UDP and TCP (published on 127.0.0.1:8600) |
| TCP | RFC 1035 two-byte length prefix; same answers as UDP for the same query (no truncation on TCP) |
| Header flags in answers | QR=1, AA=1 for every name under the domain; RA=0 without `recursors` (with them 1, section 19); TC=0 also for UDP answers cut short, unless `enable_truncate` is set (sections 11 and 13); RD copied from the query (a query with RD=0 gets RD=0); AD and Z = 0, CD copied from the query (section 14) |
| Opcode / class | QUERY, class IN. Others: section 14 |
| Question section | echoed, with the query's name case. Name matching is case-insensitive (`WEB-1.NODE.CONSUL` answers like `web-1.node.consul`) |
| Name compression | used: owner names of answers are 2-byte pointers to the question name (`c00c`); targets inside RDATA and SOA names point back into the message |
| Trailing dot | `dual.service.consul.` and `dual.service.consul` are the same name |
| TTL | 0 in every record of every answer (default `node_ttl`, `service_ttl` = 0) |
| EDNS0 | a query with an OPT record (UDP size 4096, no options) gets an OPT record in the additional section: root owner name, UDP size 4096, extended RCODE and flags 0, no options. Other sizes, versions and options: section 13.2 |

## 3. Domain and datacenter

The domain is `consul.` and the datacenter label is `unsu-ref`. Both `<name>.node.consul` and
`<name>.node.unsu-ref.consul` resolve; the datacenter label may be given or omitted (`web-1.node.consul`,
`web-1.node.unsu-ref.consul`). A different datacenter label (`web-1.node.otherdc.consul`,
`dual.service.dc1.consul`) is NXDOMAIN with an SOA in the authority section (forwarding to remote
datacenters: section 27). Recursion is off (RA=0): names outside the domain are answered
REFUSED (section 6).

Names inside answers always carry the datacenter: SRV targets are `<node>.node.unsu-ref.consul.`.

## 4. Lookup forms (DNS-001)

Test data (`fixtures/dns/setup.sh`): nodes with fixed addresses, `web` on three nodes (tags `primary`/`v1`,
`secondary`/`v1`, `secondary`/`v2`, the third with a service address override `10.9.1.3`), a node with an
IPv6 address, a node whose address is a hostname, a service with tagged addresses, a Connect-native
service, 20-instance service `big`, and the prepared query `web-pq` (service `web`, tag `v1`). `setup.sh` registers every prepared query used
(`web-pq`, `ttl-pq`, `hc-pq`, `allcrit-pq` and three templates, section 10); no query is created by hand.

| Form | Name | Result |
|---|---|---|
| Node | `<node>.node[.<dc>].consul` | the node's address: A for an IPv4 address, AAAA for IPv6, CNAME for a hostname address |
| Service | `[<tag>.]<service>.service[.<dc>].consul` | one record per healthy instance; the service address if set, otherwise the node address |
| Tagged service | `primary.web.service.consul` | only instances with the tag; an unknown tag is NXDOMAIN |
| RFC 2782 | `_<service>._tcp.service.consul`, `_<service>._<tag>.service.consul` | the second label is the protocol: `_tcp` means "any tag" and behaves like the plain service name; any other label is a tag filter (`_web._primary`, `_web._v1` select by tag; `_web._udp` and `_web._nosuchtag` are NXDOMAIN, `udp` being just an unknown tag). `_web._primary._tcp.service.consul` (tag plus `_tcp`) is NXDOMAIN |
| Prepared query | `<query>.query[.<dc>].consul` | the instances the query selects (`web-pq` returned the two `v1` instances); an unknown query is NXDOMAIN |
| Address | `<hex>.addr[.<dc>].consul` | the address spelled in hex: `0a090001` is 10.9.0.1, a 32-digit value is IPv6. Non-hex or wrong-length labels (`nothex`, `0a09`) are NXDOMAIN |
| Connect | `<service>.connect[.<dc>].consul` | instances of a Connect-native service (`nat`) answer like the service form; a service that is not Connect-enabled is NXDOMAIN |
| Reverse | `<reversed-ip>.in-addr.arpa`, nibble-reversed `ip6.arpa` | PTR to `<node>.node.unsu-ref.consul.` for a node address; for a service address (`10.9.1.3`) PTR to `<service>.service.unsu-ref.consul.`; unknown address NXDOMAIN |

Behaviour details seen in the fixtures:

- The `<service>.service` names answer all three instances of `web`; the third instance appears as address
  `10.9.1.3` (its service address), and in SRV as target `0a090103.addr.unsu-ref.consul.` (an `addr` name
  for the service address) with the SRV's additional A record for that address.
- SRV answers: priority 1, weight 1 for every record, port from the instance, target the node name
  (or the `addr` name when the service address differs from the node address, or the hostname for a
  hostname address). The additional section holds the A or AAAA record of each target, and for a target with an address
  also the node's meta as TXT records (`key=value`, one string per record). These have the name of the node also when the
  target is an `addr` name (`fixtures/dns/m6/recorded/f10.jsonl`, `web.service.consul SRV`: the target
  `0a090401.addr.m6.consul.`, and beside its A record the TXT `k=v` of `t-web.node.m6.consul.`). With a hostname
  as target it was not tried.
- Node A and AAAA queries (`web-1.node`) carry the node meta as TXT records in the additional section
  (`rack=r1`, `zone=a`; the client node has `consul-network-segment=` and `consul-version=2.1.1`). Service
  and prepared-query A answers (`web.service`, `v1.web`, `web-pq`, `_web._tcp`) have an empty additional
  section apart from OPT; for services the TXT meta appears only in the SRV additional section, and only
  for nodes that have meta.
- A service with tagged addresses (`dual`, lan `10.9.0.9`, wan `203.0.113.9`): A answers the lan address.
- A service on a node with a hostname address (`cn`): A answers a CNAME to the hostname; SRV targets the
  hostname directly. No A record is added for the external hostname.
- `<hex>.addr` for an IPv4 address queried as AAAA or SRV: NOERROR, empty answer, the A record in the
  additional section.

## 5. Record types (DNS-002)

Results for the names above, default configuration; "empty" is NOERROR with no answer records.

| Query type | Node name | Service / query name | Other |
|---|---|---|---|
| A | node address if IPv4; empty for an IPv6 node (no SOA) | A records | `addr`: the address |
| AAAA | node address if IPv6; empty (with TXT meta in additional) for an IPv4 node | AAAA records; empty with SOA in authority when no instance has an IPv6 address | `addr` with IPv6 hex: AAAA |
| SRV | empty, no SOA | SRV records (section 4) | `addr`: empty, A in additional |
| TXT | the node meta, one TXT record per key | the A records (the type asked is ignored; observed) | |
| ANY | A/AAAA plus the TXT meta (CNAME alone for a hostname node) | the A records (no SRV); AAAA too where instances have them (section 22) | |
| SOA | the SOA | the SOA | |
| NS | the NS set | the NS set | |
| PTR | | | answered under `in-addr.arpa`/`ip6.arpa` only |

SOA and NS are answered for any name under the domain, also names that otherwise do not exist:
`nosuch.service.consul SOA` is NOERROR with the SOA and the NS set in authority (the A query for the
same name is NXDOMAIN), and `web-1.node.consul NS` returns the NS set. The SOA answer for node and service names carries the NS set in the authority
section (and the servers' A records in additional). The values are:

| Record | Contents |
|---|---|
| SOA | mname `ns.consul.`, rname `hostmaster.consul.`, serial = a clock value (seconds, differs per run), refresh 3600, retry 600, expire 86400, minimum 0, TTL 0. Owner `consul.` (also in the authority section of negative answers) |
| NS | one record per server, at most three (section 25): `server-N.node.unsu-ref.consul.` (3 servers), TTL 0; the additional section carries each server's A record. The set is shuffled |
| Apex | `consul. SOA` and `consul. NS` answer; `consul. A`/`ANY`/`TXT`/`SRV` are NXDOMAIN with SOA; `unsu-ref.consul. SOA` answers; `node.consul`, `service.consul`, `query.consul`, `addr.consul` as bare names are NXDOMAIN |

## 6. Negative answers and refusal

| Case | Observation |
|---|---|
| Unknown node, service, tag, prepared query, datacenter, `addr` label | RCODE 3 (NXDOMAIN), AA=1, the SOA in the authority section, no answer. Same for A, SRV and ANY |
| Existing name, type without data (AAAA for `web.service`, A for the IPv6 service) | RCODE 0 (NOERROR), no answer, the SOA in authority |
| Existing node, type without data (A for an IPv6 node, SRV for a node) | NOERROR, no answer, *no* SOA (authority empty) |
| Name outside the domain (`example.com`) over UDP or TCP | RCODE 5 (REFUSED), AA=0, RA=0, nothing but the question; recursion is not configured |
| A type without a meaning for DNS (HTTPS, MX, ...), AXFR | section 14: a missing node is then NOERROR |
| `web.virtual.consul` (no virtual IP set up) | NOERROR, empty, no SOA (unlike NXDOMAIN for `web.connect.consul`) |
| `web.consul`, `unknown.consul`, `x.unknown.consul` | NXDOMAIN with SOA |

## 7. Truncation and answer limits

| Query | UDP, no EDNS | UDP with EDNS (4096) | TCP |
|---|---|---|---|
| `big.service.consul A` (20 instances) | 3 records, TC=0 | all 20, one OPT in additional | all 20 |
| `big.service.consul SRV` | 3 records with 3 additional A records | all 20 SRV plus 20 A and OPT | all 20 SRV and 20 A |
| `big.service.consul ANY` | 3 records | not tried | not tried |

So without EDNS, answers are cut to 3 records and TC stays 0. The public static-lookups page
(<https://developer.hashicorp.com/consul/docs/services/discovery/dns-static-lookups>) says that over UDP
Consul truncates the results without setting the truncate bit, that TCP results are not truncated, and that
for services with more than 500 instances the complete list may not be retrievable; the 3-record cut is a record-count cut for A, ANY and TXT (section 11). The cause is `udp_answer_limit` (default 3; a separate key from `a_record_limit`, see config.md): the `udp5`, `a4` and `both` variants of section 11 confirm that raising it raises the UDP cut for A, ANY and TXT to the configured count, and that it does not apply over TCP or with an EDNS size above 512. The count is never above 8, and a limit on the size comes on top, which is what cuts SRV answers: section 13. The default of 3 is what a running agent shows (`DNSUDPAnswerLimit` in `fixtures/config/golden/server.json`) and the number observed in every default recording. That the 3 records are a random subset of the 20 was
seen during development but is *not recorded*: queries flagged `subset` keep only the counts, so which instances survive is not recorded (*open*). Smaller answers
(`web`, 3 instances) are returned whole in every transport.

## 8. Ordering and shuffling

Answers are shuffled per query, not rotated: 60 repeats of each query (`fixtures/dns/recorded/ordering.jsonl`)
produced all 6 orderings of the 3 `web` instances (A, SRV, ANY, over UDP and TCP), both orderings of the two
instances of `v1.web` and `web-pq`, and all orderings of the three NS records. For `big` over TCP (20
records), `ordering.jsonl` records only that the order varied; the number of distinct orders is *open*. The
additional section of the `web.service` and `web-pq` SRV answers also varied in order, and the TXT answers of
`web-1.node.consul TXT` showed both orderings of its two records. How the additional records relate to the
answer order is not recorded (*open*). Clients and tests must compare answers as sets (DNS-004).

## 9. Recordings and normalisation

`fixtures/dns/record.sh` brings the reference cluster up fresh, registers the data (`setup.sh`), runs
`query.py` for `queries.txt` once and `shuffle.txt` 60 times, normalises, and does this twice, failing when the
two recordings differ. Outputs (`fixtures/dns/recorded/`):

- `queries.jsonl`: one record per query: `query` (one line string such as `"web.service.consul A udp edns"`: name, type, `udp`/`tcp`, optional flags `edns`, `rd0`, `subset`),
  `request_hex`, `response_hex` (raw bytes of the first run), `decoded` (header flags, question, answer,
  authority, additional).
- `ordering.jsonl`: the orderings seen (section 8).
- `variant-NAME.jsonl`: `variants.txt` against the variant client NAME (section 11), same record format.

Sections 13 to 29 rest on `fixtures/dns/m6/`: `run.sh` starts the agents of each case on an internal network of its own, `probe.py` registers the data and asks, twice; `probe.py compare` says what is masked. `recorded/fN.jsonl` (and `rN.jsonl`)
has the first run, one line for each query: `request_hex`, `response_hex` (of a long reply the first 512 bytes), the sizes `wire` and `uncompressed`, and `decoded`, or `counts` alone where the records are a random choice.

Normalisation rules (applied to `decoded`; `normalise.py`):

| Volatile part | Rule |
|---|---|
| Transaction ID | not normalised: the client always sends ID `0x1234` and the response echoes it |
| SOA serial | clock based, replaced by `<serial>` (the raw hex still holds the run's value) |
| Compose network addresses (`10.89.0.0/16`: NS glue A records, the client node `client-1`) | replaced by `<compose-ip>`. `devenv/compose.yaml` pins `10.89.240.0/24` |
| Record order within a section | sorted (the server shuffles) |
| Queries flagged `subset` (UDP answer cut to a random subset) | only the record counts of answer and additional are kept |
| `response_hex` | not compared between runs: record order and SOA serial change the bytes. Of 180 queries, 67 were byte-identical across the two runs |

The test data uses fixed addresses outside the compose network (`10.9.0.0/16`, `fd00::5`,
`203.0.113.9`), so answers need no further masking. Recorded twice: the two recordings agree after
normalisation for all 180 queries (`record.sh` asserts it). Recording was made on 2026-12-20.

Example, raw response for `web-1.node.consul A` (UDP, ID `0x1234`): the header is `1234 8500 0001 0001 0000
0002` (QR, AA, RD; one question, one answer, two additional), the answer is `c00c 0001 0001 00000000 0004
0a090001`, followed by two TXT records (`zone=a`, `rack=r1`; order varies). The decoded form is in
`queries.jsonl`.

## 10. Prepared queries, `.dc`, PTR and health (Phase 1 M2)

Recorded in `queries.jsonl` against the default `dns_config`; data from `setup.sh`.

**Prepared query forms.** `<query>.query[.<dc>].consul`: `web-pq`, `web-pq.query.unsu-ref.consul`, `_web-pq._tcp.query.consul`
(RFC 2782 form, `_tcp` ignored; SRV and A answer like the plain name) and `WEB-PQ.QUERY.CONSUL` (case-insensitive,
the question case is echoed) all answer the same two `v1` instances. A tag label in front (`v1.web-pq.query.consul`),
an unknown datacenter (`otherdc`), an unknown query and the `.dc` suffix on a query name (`web-pq.query.unsu-ref.dc.consul`) are NXDOMAIN with SOA.
The type asked is ignored for TXT and ANY: both return the A records. A query's `DNS.TTL` (`ttl-pq`, `7s`) becomes
the TTL (7) of every record in the answer, A and SRV, while services keep TTL 0. `OnlyPassing` in the query (`hc-pq`)
drops the warning instance even though the agent default keeps it (section 11). A query whose service has only critical
instances (`allcrit-pq`) is NXDOMAIN with SOA, for A and SRV.

**Templates** (`setup.sh`; type `name_prefix_match`):

| Template (query name) | Lookup | Result |
|---|---|---|
| `svc-`, service `${match(1)}`, regexp `^svc-(.*)$` | `svc-web.query.consul` | the instances of `web` (A and SRV); `svc-hc` the two non-critical `hc` instances; `svc-nosuch`, `svc-` (empty match) and `svc` (name shorter than the prefix) NXDOMAIN |
| `tag-`, service `web`, tag `${name.suffix}` | `tag-v1.query.consul` | the `v1` instances of `web`; `tag-primary` one instance; `tag-nosuchtag` NXDOMAIN |
| empty name (catch-all), service `${name.full}` | `web.query.consul`, `web.query.unsu-ref.consul` | the instances of service `web` (A and SRV, all three); `v6svc.query.consul AAAA` answers `fd00::5`; `anything.query.consul` NXDOMAIN |

A name that matches a template is answered exactly like the query it expands to (same SRV targets and additional
records). Which template wins when several match, and failover: section 27.

**`.dc` form.** `<node>.node.<dc>.dc.consul` and `<service>.service.<dc>.dc.consul` answer like the same names without
`.dc` (`web-1.node.unsu-ref.dc.consul` A: `10.9.0.1` plus the meta TXT in additional; TXT: the two meta records;
`primary.web.service.unsu-ref.dc.consul`, `nat.connect.unsu-ref.dc.consul` and `0a090001.addr.unsu-ref.dc.consul` answer too).
Unknown datacenter (`otherdc.dc`): NXDOMAIN with SOA. `unsu-ref.dc.consul` SOA answers (as any name under the domain), A is NXDOMAIN.
`web-1.node.unsu-ref.dc` without the domain is REFUSED. The plain `<dc>` label forms (`web.service.unsu-ref.consul`,
`primary.web.service.unsu-ref.consul`, `_web._tcp.service.unsu-ref.consul`, `0a090001.addr.unsu-ref.consul`) work too.
The `.dc` suffix is not accepted for prepared queries (above).

**PTR.** Every PTR answer is a single record, TTL 0, AA=1:

| Address | Answer |
|---|---|
| IPv4 node address (`10.9.0.1`, `10.9.3.3`, the agents `10.89.240.31`/`.11`) | `<node>.node.unsu-ref.consul.`; nodes found by address are also answered when their instances are critical (`hc-3`, `allcrit-1`) |
| IPv4 service address (`10.9.1.3`) | `web.service.unsu-ref.consul.` |
| IPv6 node address `fd00::5` | `v6-1.node.unsu-ref.consul.` (nibble-reversed `ip6.arpa` name) |
| IPv6 service address `fd00::6` | `v6addr.service.unsu-ref.consul.` |
| unknown address, a partial zone (`9.10.in-addr.arpa`, `in-addr.arpa`) | NXDOMAIN with SOA |

The type asked is ignored: `1.0.9.10.in-addr.arpa` queried as A answers the same PTR; the labels `IN-ADDR.ARPA` match in upper case.
An address that several nodes or services have: section 24.

**Health (default `only_passing = false`).** `hc` has four instances: passing (`hc-1`), warning (`hc-2`), critical
service check (`hc-3`) and a node with a critical node check (`hc-4`). `hc.service.consul` (A, SRV, ANY, UDP and TCP) returns `hc-1` and `hc-2`:
critical instances and instances on a node with a critical node check are excluded, warning ones are kept. A tag filter on
a service with the data (`primary.hc.service.consul`) is NXDOMAIN. `allcrit.service.consul` (all instances critical) is NXDOMAIN with SOA for
A, SRV and ANY. Node lookups ignore health: `hc-1`, `hc-3` and `hc-4` `.node.consul` all answer their address.

## 11. `dns_config` variants (DNS-003)

Variants run as extra client agents of the same reference cluster, one per `fixtures/dns/variants/NAME.hcl`
(container `unsu-dnsvar-NAME`, node `variant-NAME`, static IP from the file's `bind_addr` in `10.89.240.32` to `.37` on `unsu_ref` only,
no published ports), recorded by `record.sh` and queried with `fixtures/dns/variants.txt` (40 queries, listing of
section 9). Recordings: `recorded/variant-NAME.jsonl`. The reference client is unchanged. Queries marked
`subset` keep only counts (section 9); which instances of a `subset` answer survive is not recorded. Defaults: `udp_answer_limit` 3, no `a_record_limit`.

| Variant | Config | Observations |
|---|---|---|
| `udp5` | `udp_answer_limit = 5` | `big` (20 instances) over UDP without EDNS: A, ANY and TXT 5 records; SRV 4 records with 4 additional; TCP and EDNS UDP unaffected (20, SRV 20 + 20 A) |
| `a4` | `a_record_limit = 4` | A and ANY answers capped at 4 over TCP and over EDNS UDP; UDP without EDNS stays at 3 (the lower of the two limits); SRV is not capped (20 over TCP and EDNS); instances below the limit (`web`, 3) untouched |
| `both` | `udp_answer_limit = 10`, `a_record_limit = 6` | UDP A, ANY: 6; TCP and EDNS A: 6; SRV UDP: 4 (not 6 and not 10); SRV TCP and EDNS: 20. So the effective limit for UDP without EDNS is the lower of the two |
| `trunc` | `enable_truncate = true` | the same cuts as the default (3 records of 20 for A, SRV, ANY over UDP without EDNS), now with TC=1; TCP and EDNS UDP still full with TC=0; answers that fit (`web`) have TC=0 |
| `passing` | `only_passing = true` | `hc.service.consul` (A, SRV, ANY) returns only `hc-1`: the warning instance is dropped; `allcrit` unchanged (NXDOMAIN); prepared queries with their own settings (`hc-pq`) unchanged; node lookups unchanged |
| `ttl` | `node_ttl = "5s"`, `service_ttl = { "*" = "10s", "web" = "20s" }`, `soa { min_ttl = 30, refresh = 111, retry = 222, expire = 333 }`, `enable_additional_node_meta_txt = false` | node answers TTL 5 (A, and the TXT records of a node TXT query); `web` records TTL 20, all other services (`hc`, `cn`, `v6svc`) 10, over A, SRV, ANY, UDP and TCP; the prepared query's own TTL (`ttl-pq`, 7) wins; NS records TTL 5 (node TTL, owner `consul.`); the SOA record has TTL 30 and `minimum` 30, also in the authority section of NXDOMAIN answers, `refresh`/`retry`/`expire` as configured. Node meta TXT in the additional section is absent: `web-1.node.consul A` has 0 additional records (default: 2), `web.service.consul SRV` 3 additional (default 5), a TXT query for the node still answers its meta |

Counts for `big.service.consul` over UDP without EDNS (answer records; SRV also shows additional records), from the `variant-*.jsonl` recordings:

| Variant | `udp_answer_limit` | `a_record_limit` | A | ANY | TXT | SRV (answer / additional) |
|---|---|---|---|---|---|---|
| `a4`, `trunc`, `passing`, `ttl` | default | none (`a4`: 4) | 3 | 3 | 3 | 3 / 3 |
| `udp5` | 5 | none | 5 | 5 | 5 | 4 / 4 |
| `both` | 10 | 6 | 6 | 6 | 6 | 4 / 4 |

A, ANY and TXT follow the count (the lower of the two limits). The SRV answers (3 at the default, 4 at limits 5 and 10)
are cut by size: the count moves with the length of the node names (section 13.1).

In `ttl` a prepared query without a TTL of its own has that of the service it finds: `web-pq` 20 (`web`), `svc-hc` 10 (`*`).

The other keys: `disable_compression`, the limits 0 and -1 and both limits above 8 in section 13.4, `allow_stale` and `max_stale` in 15, `domain` and `alt_domain` in 18, `recursors` in 19, more TTLs in 20.
Not tried (*open*): `use_cache`, `cache_max_age`, `prefer_namespace`.

## 12. Open items

- *open* DNS-003: `use_cache`, `cache_max_age`, `prefer_namespace` (section 11).
- *open* Lookup forms not recorded: `ingress`, `virtual` with a virtual IP, peer lookups (`.peer`).
- *open* TCP retry after TC=1 (client behaviour); the TC cut with `enable_truncate` in the `trunc` variant is recorded (section 11).
- *open* ACL-filtered lookups (DNS-005).
- *open* What each of sections 13 to 27 names as not tried.

## 13. What a UDP answer keeps (F1 to F3 of M6)

Recorded on 2026-12-28 by `fixtures/dns/m6/run.sh` on one-server clusters, each case twice; the two runs agree. Sizes: *wire* is the
length of the message, *plain* the length of the same message with every name written in full.

### 13.1 Over UDP without EDNS, or with an EDNS size of 512 or less

`L` is `udp_answer_limit`, but **at most 8**: with limits of 10, 20 and 50 a service of 20 instances never gives more than 8 A, ANY or
TXT records (`f1.jsonl`, `f1b.jsonl`, `f2.jsonl`). `a_record_limit` comes on top (13.4). `n` is the number of answer records before the cut.

| Case | Rule | Evidence |
|---|---|---|
| `n` is at most `L` | The answer is whole while its **wire** size is at most **504** bytes, the additional records included. Above that, answers go from the end until it is | `f1b` (4 SRV with 886 bytes plain and 494 on the wire come whole), `f1c` `exact-txt` with 5 records: 504 comes whole, 505 does not |
| `n` is above `L` | The answer is cut to `L` records, and then further until the **plain** size is at most **504** bytes | `f1c` `exact-txt` and `exact-srv` with 9 records: 504 stays, 505 (TXT) and 508 (SRV) do not; `f1b` `srv-by-name`, node names of 6 to 63 bytes: 4, 3 and 2 SRV |
| one answer record | It is never dropped and its additional records are not either, whatever the size | `f1c` `z3x200-1`: 750 bytes over UDP with TC=0; a node with three metadata values of 200 bytes: 704 bytes |

So 512 less 8 bytes is the limit, and whether names count in full depends on whether the count has cut the answer before. This settles the
SRV counts of section 11: 20 SRV are more than any `L`, so the plain size counts, and four pairs are what fits in 504 bytes. With nodes named by one letter
it is five, with 20 bytes three, with 40 and 63 two (`f1.jsonl`), also below a `udp_answer_limit` of 3.

**What goes with an answer.** After a cut the additional section has the address of each target that is left, and of no other
(`srv-meta-glue`, all 168 replies). **The TXT records of the node metadata all go as soon as anything is cut**, also those of the answers that stay.
Metadata counts in the first measurement. When the count has not cut (`n` at most `L`, more than one record), that gives three cases (`f1d.jsonl`, 2 to 7 instances):

| Wire size of the whole, with metadata | Answer |
|---|---|
| up to 504 | whole |
| 505 to 612 | the TXT records are gone **and** one answer too, though all would fit without the TXT; TC=1 with `enable_truncate` |
| 613 and more | the TXT records are gone; the answers stay as far as they fit in 504 bytes, TC=0 when all do |

The step at 612 (504 plus 108) was the same for 2, 3, 4, 5 and 7 instances. Why it is there was not observed.

**TC.** Without `enable_truncate` it is 0 in every answer. With it, it is 1 when `udp_answer_limit` or the size dropped an answer record, not when `a_record_limit` did (section 29); a reply that lost only TXT records has TC=0.

**A metadata pair that is longer than 255 bytes** (`key=value`) cannot be a TXT string: the A, TXT and ANY queries of such a node get **no reply** at all over UDP (`f1.jsonl`, `m300-00.node`, `m500-00.node`).
The SRV answer of its service comes when a cut removes the TXT records, and gets no reply when nothing is cut (`f1d.jsonl`, `u2x255`, also over TCP).

### 13.2 With an EDNS size above 512

The count limit is gone, and the answer is whole while its **wire** size, the OPT record included, is at most **the size less 8**. Above that, answers go until it fits. The size is not held
to 4096: 65535 gets 11 848 bytes with 200 SRV records, 8192 gets 8131 with 137 (`f2.jsonl`). The step is exact: with a size of 576 a ninth pair of 569 bytes is missing, with 577 it is there.

| EDNS size | 20 instances: A / SRV | 200 instances: A / SRV |
|---|---|---|
| 0, 1, 511, 512 | 3 / 3 (as without EDNS; the reply has an OPT) | 3 / 3 |
| 513 | 20 / 7 | 28 / 7 |
| 700 | 20 / 11 | 40 / 10 |
| 1232 | 20 / 20 | 73 / 19 |
| 1400 | 20 / 20 | 84 / 22 |
| 4095, 4096, 4097 | 20 / 20 | 200 / 68 |
| 8192 | 20 / 20 | 200 / 137 |
| 65535 | 20 / 20 | 200 / 200 |

**Metadata** goes as in 13.1, with the size in place of 512: for a size of 700, the answers of five instances came whole up to 692 bytes, lost the TXT records and one answer from 697 to 797, and only the TXT records from 802 on (`sizes-meta`; steps of 5 bytes, 692 + 108 is 800).

**The OPT of the reply** has the size 4096 whatever was asked, no flags and version 0. A query with version 1 or 255 is answered as one with version 0 (no BADVERS). The DO bit and other flags, a cookie, NSID, an unknown
option, an extended RCODE and an OPT whose owner is not the root have no effect and are not echoed. A client-subnet option is echoed as it came, with scope prefix 0 (`ecs`). NXDOMAIN has the OPT too; REFUSED (a name
outside the domain) and FORMERR have none. An option cut short in the OPT is FORMERR.

### 13.3 Over TCP

The same rule with 65 535: the wire size is at most 65 527 bytes. Of 550, 600, 700 and 2000 instances on nodes with names of 63 bytes an SRV answer has 427, each with its address (65 355 bytes); the 400 of another
service come whole (60 549 bytes). With `enable_truncate` TC is 1 in the cut ones, **over TCP too**, else 0. UDP with an EDNS size of 65 535 gives the same 427 in 65 366 bytes. 2000 A records are 32 037 bytes and come whole
(`f3.jsonl`). An A answer above the limit was not tried.

### 13.4 The other keys (F10)

`f10.jsonl`, 20 instances:

| Setting | Observed |
|---|---|
| `udp_answer_limit = 0` | **no answers at all** over UDP without EDNS, not "no limit": NOERROR, empty, no SOA, TC=0, for services and prepared queries, A, SRV and the rest, also with a single instance. With EDNS above 512 and over TCP all 20 |
| `udp_answer_limit = -1`, `a_record_limit = -1` | the agent does not start: `dns_config.udp_answer_limit cannot be -1. Must be greater than or equal to zero` |
| `a_record_limit = 0` | no limit (the default) |
| `a_record_limit = 2` and `12` | cuts A, AAAA, ANY and TXT, of services and of prepared queries alike, over UDP, EDNS and TCP; never SRV. Over UDP without EDNS the lowest of it, `udp_answer_limit` and 8 holds |
| `disable_compression = true` | no pointers in the reply: the wire size is the plain size. The counts over UDP without EDNS were those of an agent with compression (3; with a limit of 20: 8 A, 4 SRV). Whether an answer of 8 records or fewer that fits only when compressed is then cut was not tried |

## 14. Packets that are no ordinary query (F4)

`f4.jsonl`: every packet over UDP and over TCP, with the same reply. "No reply" means none within 1.5 s; over TCP the connection stays open (section 26).

| Packet | Reply |
|---|---|
| empty, 1 byte, 11 bytes | none |
| QR=1, whatever the opcode | none |
| opcode 1 to 3 and 5 to 15 | NOTIMP (4), the opcode and RD of the query, AA=0, no question |
| **opcode 4 (NOTIFY)** | **answered like a query**, with opcode 4 and RD=0 |
| 0 questions, 2 questions (both there or one), 65535 questions | FORMERR (1), the ID and RD, no question |
| a question cut in the name, in the type or in the class; a compression loop, a pointer behind the end, a label type 01 or 10, a name of 256 bytes | FORMERR, no question |
| 12 bytes: a header that counts one question and nothing after it | REFUSED (5), no question |
| the question ends right after the name, without type and class | read as type 0, class 0: NOERROR, empty |
| a pointer forward to a zero byte | the root name: REFUSED |
| a name of 255 bytes outside the domain, the root (A, NS) | REFUSED with the question |
| class CH, HS, NONE, ANY, 0, 2 or 65535 | **the class is ignored**: the same answer as for IN, records of class IN, the question with the class of the query. A name outside the domain is REFUSED, `version.bind TXT CH` too |
| 1, 20 or 500 bytes after the question | ignored |
| records in the answer, authority or additional section, a count of records that are not there | ignored |
| a record in the additional section cut short | FORMERR **with** the question |
| two OPT records | answered, one OPT in the reply; an OPT in the answer section counts as none |
| AA, TC, RA, Z, AD or an RCODE set in the query | ignored, and 0 in the reply (but AA=1); **CD is copied** |
| a type without a meaning here (0, 3, 13, 15, 35, 41, 43, 48, 64, 65, 250, 251, 253, 254, 256, 257, 65280, 65535), node that exists | NOERROR, empty, no SOA |
| the same, service that exists | NOERROR, empty, SOA in authority |
| the same, **node that does not exist** | NOERROR, empty, no SOA: not NXDOMAIN |
| the same, service that does not exist | NXDOMAIN with SOA |
| any of these and AXFR, a name outside the domain | REFUSED |
| AXFR (252) under the domain, also for a node or service that does not exist | NOTIMP with the question and AA=1 |

## 15. Lookups without a leader (F5)

`f5.jsonl`: three clusters of three servers with `allow_stale` left at true, `allow_stale = false` and `max_stale = "1s"`. Two servers of each are killed, and the third is asked once it has no leader.
Afterwards that third one is restarted, still alone (`restarted`). All forms are asked at the same time.

| Lookup | default | `allow_stale = false` | `max_stale = "1s"` | any of them, restarted |
|---|---|---|---|---|
| node, service (A, SRV), there or not | as with a leader, at once | SERVFAIL | SERVFAIL | SERVFAIL |
| prepared query that exists | as with a leader | SERVFAIL | SERVFAIL | SERVFAIL |
| unknown prepared query | NXDOMAIN | SERVFAIL | **NXDOMAIN at once** | SERVFAIL |
| PTR, known or not | as with a leader | **NXDOMAIN** with SOA | as with a leader, at once | **NXDOMAIN** with SOA |
| NS of the domain | the three servers | **NOERROR, empty**, no SOA | the same | the same |
| SOA of the domain | with the NS set | the SOA alone | the same | the same |
| `<hex>.addr`, an unknown datacenter, a name outside | as with a leader, at once | the same | the same | the same |

- SERVFAIL (RCODE 2) has AA=1, the question and nothing else.
- **The wait** before such a reply was 7 to 20 s for a node, service or query, with a part that changes from query to query, and 17 to 29 s for a PTR. No reply came sooner. The same holds for the empty NS and the bare SOA (8 to 14 s).
- A failed PTR lookup is therefore not told from an address that nobody has.
- A server that starts without a leader has its data but does not serve it over DNS, **also with the default `max_stale` of 87600h**. It was asked from 5 s after its start on.

### 15.1 A server that does not have the data yet (M8 G3)

`fixtures/server/m8/g3.py`, `logs/g3-{1,2}.txt` (2026-12-30): three servers with 100 000 keys and 100 000 services (a snapshot of 108 MB and some 3000 entries after it), default `dns_config`. One server is asked every 20 ms over UDP for a service registered first, a service and a node registered last, and two names that do not exist. Seconds are from its start.

| The server | Names that exist | Names that do not |
|---|---|---|
| **joins** (DNS listens after 0.8 and 1.0 s; the snapshot is installed after 9.6 and 14.9 s) | **NXDOMAIN with SOA, at once, until it has them**: for 8.8 and 13.7 s for the first one, 9.1 and 14.6 s for the last two | NXDOMAIN |
| the same, questions of its first 0.6 s | about half of the answers are right: those that took 50 to 1300 ms; the ones given within 5 ms are NXDOMAIN | NXDOMAIN |
| **restarts, the others have a quorum** | no answer for 5.8 and 19 s, as DNS listens only after the snapshot is restored; then the first name at once, and **NXDOMAIN for 0.2 and 0.6 s for the last two**, which stand in the log behind the snapshot | NXDOMAIN |
| **restarts alone** (all four were killed) | no answer for 5.8 and 12 s; then **SERVFAIL**, each after 7 to 34 s, to the end of the 40 s | **the same SERVFAIL**, not NXDOMAIN |
| the others come back and it is elected | right for the first one; **NXDOMAIN for 0.6 and 0.9 s for the last two**, though it leads | NXDOMAIN |

- So 2.1.1 says NXDOMAIN of names that exist while it catches up, and nothing in the answer tells it from a true one: AA=1 and SOA as always. The names come in the order of the log.
- The joining server named the leader from its first 0.2 s on, so a known leader is no sign of having the data. The row without a quorum is the last column of the table above.
- *Not tried:* `allow_stale = false` or a small `max_stale` while it catches up; SRV, PTR and prepared queries.

## 16. A server agent as against a client agent (F6)

`f6.jsonl`: `queries.txt` against `server-1` and against `client-1` of one three-server cluster with the names, the datacenter and the data (`setup.sh`) of the reference cluster. **No difference in any of the 180 queries**, order and SOA serial aside;
the decoded answers are also those of `recorded/queries.jsonl`. The three `subset` queries are compared by their counts.

## 17. Address and port of the listener (F7)

`f7.jsonl`:

| Setting | Observed |
|---|---|
| `ports { dns = 0 }` and `ports { dns = -1 }` | DNS is off, UDP and TCP: no "Started DNS server" line, `DNSPort` -1, `DNSAddrs` empty. The agent runs |
| `-dns-port=8053` | UDP and TCP on 8053, none on 8600 |
| `addresses { dns = "10.89.222.13 127.0.0.1" }` | both addresses, UDP and TCP, and no other address of the host |
| `client_addr = "0.0.0.0"`, no `addresses.dns` | every IPv4 address, and `::1` as well |
| `addresses { dns = "::" }` | IPv6 and IPv4 |
| `addresses { dns = "0.0.0.0 ::" }` | the agent ends with exit code 1: the second listener finds the port taken |
| the port is taken by another process | the agent ends with exit code 1. The log has `Error starting agent:` and `listen tcp 0.0.0.0:8600: bind: address already in use` |

**Source address of a UDP reply.** On an agent with two networks, listening on `0.0.0.0` or `::`, a client on the same host bound to one address asked each of the others (both networks, `127.0.0.1`, `127.0.0.2`): the reply always came
**from the address that was asked**. A client on another host that reaches one address of the agent by way of the other was not tried: the two networks have no route between them. IPv6 addresses other than `::1` were not tried.

## 18. `domain` and `alt_domain` (F8)

`f8.jsonl`:

- `domain = "Example.Org"` and `"Example.Org."` are the same. Names match without regard to case. **The answers do not carry the case of the setting:** NS targets, SOA (owner, mname, rname) and PTR targets are in lower case (`web-1.node.m6.example.org.`).
  SRV targets and their additional records take the domain **as the query wrote it** (`web.service.EXAMPLE.ORG SRV` has the target `web-1.node.m6.EXAMPLE.ORG.`); the owner of an NS record is the name asked.
- With another `domain`, `consul.` is a name outside: REFUSED.
- `alt_domain = "Alt.Test"` (or `"alt.test."`) is answered beside `domain`. What was asked under it has it in the answers too: SRV and NS targets and their additional records. PTR answers always have `domain`.
- SOA under `alt_domain`: the answer to a SOA query is the SOA of `domain` (owner `consul.`), with an NS set of `alt.test.`. In a negative answer the SOA has `alt.test.` when the query was in lower case (`nosuch.node.alt.test`) and `consul.` when it was
  not (`nosuch.node.ALT.test`).
- `alt_domain` equal to `domain` changes nothing.
- `domain = "."` and `domain = ""`: the agent starts. `web-1.node` and `web-1.node.m6` are answered, `<hex>.addr` too, but **every query that has no such answer gets no reply at all**: unknown names, SOA, NS, PTR.
- `domain = "exa mple..org"`: the agent starts without a word, and PTR gets no reply. Names under it were not asked.

## 19. `recursors` (F9)

`f9.jsonl`. The recursors are two small resolvers of our own (`probe.py resolver`) at fixed addresses on the internal network; what they do is written in the name asked, and they log what they get. No public resolver was asked.

| Point | Observed |
|---|---|
| RA | 1 in every reply of an agent with recursors, also for names under the domain. The exceptions are a relayed answer, which has the RA of the recursor, and the replies to bad packets: **FORMERR, NOTIMP for an opcode and REFUSED for a bare header have RA=0** (R8) |
| relayed as it came | NOERROR with or without records, NXDOMAIN with its SOA, AA and RA, TTLs, CNAME chains (also ones that end without an address or lead back into Consul's domain: not followed further). The first such answer ends the search: NXDOMAIN or an empty answer of the first is not asked again of the second |
| the next recursor is asked | after SERVFAIL, REFUSED, NOTIMP, FORMERR, and after a timeout |
| all have failed | SERVFAIL, AA=0, RA=1, no records. The log says `all resolvers failed for question from client` |
| timeout | `recursor_timeout` for **each** recursor, default 2 s, one try each: two silent ones take 4 s, with `"500ms"` 1 s; the second answering takes 2 s |
| `sequential` | every query starts with the first one of the list, also after it has failed; `-recursor` comes before `recursors` of the file |
| `random` | both answered within 40 queries |
| transport | UDP for UDP, TCP for TCP. A TC=1 of the recursor is relayed to a UDP client; the agent does not ask again over TCP |
| what the recursor gets | name, type (also unknown ones), RD and the EDNS size as the client sent them. A query with **RD=0 is forwarded** too. More in 19.1 |
| `recursors = ["10.89.222.61:5300"]` | another port works for UDP, and for TCP (R6; in `f9.jsonl` the test resolver had no TCP on that port) |
| `recursors = ["resolver.test"]` | a host name that does not resolve: the agent does not start: `Invalid recursor address: lookup resolver.test …`. One that does: 19.5 |
| PTR | an address that Consul does not know goes to the recursors, one it knows does not |
| no recursors | REFUSED with RA=0 outside the domain; NXDOMAIN with SOA for an unknown PTR |

**Hostnames of nodes and services.** With recursors the CNAME of a node or service whose address is a hostname is followed: the agent asks for its **A** record, also when the query was for AAAA or ANY, and puts what it gets after the CNAME (in SRV answers: into the
additional section). Records of the recursor keep their TTL (77 and 88 here) in the answer for a node and get the TTL of the service in one for a service or in SRV. If the recursors answer NXDOMAIN or fail, the CNAME stands alone with NOERROR; a silent recursor makes the client wait
(4 s). Query type CNAME for a node is empty as without recursors. A hostname under Consul's domain is resolved by Consul itself, with and without recursors; one that does not exist stays a CNAME alone.

Sections 19.1 to 19.6 rest on `r1.jsonl` to `r9.jsonl` (2026-12-30, two runs each that agree): the resolvers there (`probe.py odd`) give answers that are not in order and log the bytes they get. A prefix `1` in a name (`1badid`) means that only the first of the two misbehaves.

### 19.1 What the recursor gets (R1, R2)

**The client's query as it came, but for the ID:** nothing is added, held to a range or left out.

- EDNS: the size as sent (0, 100, 511, 4097, 8192 and 65535 too), the DO bit and the other flags, version 1, every option (client subnet, cookie, 65001), a second OPT. Without EDNS there is no OPT. The same over TCP.
- The header: CD, AD and Z, and also AA, TC, RA and an RCODE that a query should not have. The name keeps its letters (`oK.CaSe.tEsT`). Bytes behind the question are gone.
- **Every class** (CH, HS, NONE, ANY, 0, 2; `version.bind TXT CH`) and **every type, AXFR (252) and IXFR (251) among them**, over UDP and TCP. Opcode 4 (NOTIFY) is passed on with its opcode; 1, 2 and 5 are NOTIMP as in section 14.
- **DS (type 43) goes to the recursors for names under `consul.` too**, whether they exist or not (`type=43` in `r8.jsonl`), and the answer is relayed. It is the only one of the 19 types of section 14 that does so; without recursors it is answered like the others.

The agent's own SERVFAIL has an OPT if the query had one: the size of the query as sent, version 0, no DO. **Client subnet is sent back as it came; cookie and 65001 are not.** CD is copied, AD and Z are 0.

### 19.2 What counts as an answer (R3)

Resolver 1 sends the oddity; "next" means that resolver 2 is asked, and SERVFAIL if both do it.

| Answer | UDP | TCP |
|---|---|---|
| another ID | **ignored, the wait goes on**: a good one after it is taken, else the timeout ends it | next at once, also when a good one follows |
| from another port of the resolver | ignored | - |
| **another name, another type or other letters in the question; no question; QR=0; opcode 2** | **relayed as it is** with NOERROR | the same |
| SERVFAIL without a question | next at once | the same |
| 5 bytes; records cut short | next at once | the same |
| RCODE 1, 2, 4 to 11, 15, and 16 and 23 with an OPT | next at once; so only NOERROR and NXDOMAIN are answers | the same |
| larger than the size in the query's OPT, or than 512 bytes without one | **next at once, SERVFAIL if all do it; no TC=1** | taken, up to 59 987 bytes tried |

For the last row: 1196 bytes pass with size 1232, 1292 do not; 4092 pass with 4096, 8989 with 65535. *Not tried:* an answer from another address, and one larger than a size below 512.

### 19.3 A closed port (R4)

The next one is asked at once, over UDP and TCP. When all are closed, SERVFAIL comes at once.

### 19.4 Following host names (R5)

- **Always over UDP, with RD=1, class IN, type A and no OPT**, also when the client came over TCP, with RD=0 or with EDNS.
- TC=1 of the recursor: the CNAME (or SRV) stands alone. It is not asked again over TCP.
- A **prepared query** follows like a service, TTLs included.
- **Node:** only for A, AAAA and ANY; SRV, TXT, PTR, MX and 65 are empty and ask nobody. **Service and prepared query:** for every type but NS and SOA, so TXT, PTR, MX and 65 give the CNAME and the A record as well.
- SRV: every record's target is asked **one after the other, and one that stands there twice is asked twice**. Three targets whose first resolver is silent take 6 s. 12 targets were all followed; no limit was found. A target under `consul.` gets its A record from the catalog, NXDOMAIN leaves the target without a record, a CNAME of the recursor comes along with its A record.

### 19.5 The keys (R6)

| Value | Observed |
|---|---|
| a host name that resolves, with or without port | **accepted**, works |
| `"::1"`, `"[::1]:5300"` | works, UDP and TCP |
| **`"[::1]"`, `"[fd00::61]"`** (brackets, no port), also beside a good one | **the agent hangs in its start**: it leads and gossips, but HTTP and DNS never listen, nothing is logged, and it had to be killed (SIGTERM was logged, but did not end it in 10 s) |
| port 0 | accepted; every query is SERVFAIL at once |
| port 99999 | no start: `Invalid recursor address: address 99999: invalid port` |
| the same one twice | counts once |
| `""` | left out: no recursors, so REFUSED with RA=0 outside |
| a go-sockaddr template; two addresses in one string with a space between, from a template or written out | accepted, each address is a recursor |
| `"0.0.0.0"` | no start: `DNS recursor address cannot be 0.0.0.0, :: or [::]` |
| `"224.0.0.1"` | accepted; SERVFAIL at once |
| `recursor_strategy = "other"`, `"Random"` | no start: `dns_config.recursor_strategy: invalid strategy: "other"`; `""` is `sequential` |
| `recursor_timeout = "0s"` | accepted and shown as `0s`; it waits **2 s** for each, as the default |
| `recursor_timeout = "-1s"` | accepted; every query is SERVFAIL at once |

`/v1/agent/self` shows them as `DNSRecursors`, `DNSRecursorStrategy` and `DNSRecursorTimeout`, host names as written.

### 19.6 Addresses, and a recursor that asks back (R7, R9)

- An address that nobody has goes to the recursors with **every type** (PTR, A, TXT, SOA, NS, ANY, SRV, 65), IPv4 and IPv6, over TCP too. One that a node or service has is answered with its PTR whatever the type, and SOA adds the SOA.
- Names that are no whole address go out as well: `9.10.in-addr.arpa`, `in-addr.arpa`, `arpa`, `ip6.arpa`, five labels, `x.`, `300.`, `01.`, `0-127.`.
- **A recursor that is the agent itself, or two agents that name each other: the agent starts without a word and a question goes round until the timeout.** The client gets SERVFAIL after at most 2 s, but one question over UDP led to some 200 000 (itself) or 24 000 to 43 000 (at each of two), over TCP to 65 000 to 82 000 or 10 000 to 22 000, with an `[ERROR]` line for each. The agents survived it with 1 GiB, and names under `consul.` were answered 3 s later.

## 20. TTLs (F10)

`f10.jsonl`, `ttl` cases:

- **`service_ttl` with a `*` at the end of a key matches a prefix**: with `"w*" = "11s"` and `"web*" = "12s"`, `web` and `webapp` have 12, so the longest prefix wins. An exact key wins over a prefix (`web2`: 15), and `*` is the shortest prefix. A key with the `*` elsewhere (`*sub`) matches nothing, and nothing is said about it.
- **Keys are compared with case, the name asked in lower case:** the key `WEB` is never used, neither for `web.service` nor for `WEB.service`. A prepared query takes the name of its service as it is written there: for a query on `WEB2` neither `we*` nor `web2` counts, only `*`.
- A prepared query has its own `DNS.TTL`, also when that is `0s`; without one it has the TTL of its service (also in `variant-ttl.jsonl`: `web-pq` 20, `svc-hc` 10). A negative `DNS.TTL` is refused when the query is written.
- Additional records have the TTL of the answer. `<hex>.addr` and NS with its glue have `node_ttl`; **PTR has 0**, whatever `node_ttl` and `service_ttl` are. SOA has `soa.min_ttl`.
- TTLs are cut to whole seconds: 1500ms is 1, 500ms, 700ms and 400ms are 0, 2900ms is 2.
- **Negative ones are taken** and wrap around: `node_ttl = "-5s"` gives 4294967291, `service_ttl = { "*" = "-3s" }` 4294967293. The agent starts without a word.

## 21. Labels and names (F11, F15)

`f11.jsonl`:

- **Node names with dots:** `dot.ted.node.consul` as four labels finds the node `dot.ted`; the same name as one label with a dot inside does not. `x.plain.node.consul` is the node `x.plain`, so NXDOMAIN.
- **Tags with dots:** `a.b.web.service.consul` finds the tag `a.b`: all labels before the service are one tag. `primary.v1.web`, `v1.primary.web`, `x.b.web` and `x.y.z.web` are NXDOMAIN though the service has `primary` and `v1` as tags.
  A service with a dot in its name (`svc.dot`) cannot be found.
- **Case:** nodes, services and tags match without regard to ASCII case, whichever side has the capitals: the tag `Primary` is found as `primary`, `PRIMARY` and `_web._primary`. The owner of the answer is the name as asked, except `addr`: `0A090601.ADDR.CONSUL` has the owner `0a090601.addr.CONSUL`.
  Names in SRV and PTR targets have the case of the registration.
- **RFC 2782:** `_web._v1`, `_web._Primary`, `_WEB._TCP` and `__lead._tcp` (the service `_lead`) work; the tag `_under` is `_web.__under`. `_web._a._b`, `_web._v1._tcp`, `x._web._tcp`, `_web.tcp`, `web._tcp` and `_web` alone are NXDOMAIN; so is a tag with a dot, `_web._a.b`.
  `_lead.service` is the service `_lead` and `_under.web.service` the tag `_under`. `_web._.service` has an empty tag and gives all instances. **`_._tcp.service.consul`, an empty service name, is SERVFAIL.**
- **Other bytes:** node and service names with a space or a non-ASCII letter, and a tag with one, are never found, neither as UTF-8 nor as Latin-1 nor in another case (NXDOMAIN). In answers they appear: the SRV and PTR targets carry the bytes of the
  name as one label (`sp ace.node.m6.consul.`). `_`, `-` at the ends, `*` and a node called `1.2.3.4` make no difference to other names.
- **Longer than 63 bytes:** a node with 64 or 200 bytes gives **no reply at all** to the SRV query of its service and to the PTR of its address; a service with 64 bytes gives none to the PTR of its service address. 63 bytes work everywhere.
  One instance on such a node takes the reply from the others too (`beside`, SRV), but A and ANY answer, and so does SRV when the instance has a service address of its own: the target is then `<hex>.addr`. For the NS set see section 25.
- A name with more labels behind the datacenter (`plain.node.m6.extra.consul`) is NXDOMAIN, `x.0a090601.addr.consul` too.

## 22. Sets of records (F12)

`f12.jsonl`, the same over UDP and TCP:

| Data | A, AAAA | ANY | SRV |
|---|---|---|---|
| two instances on two nodes with one service address | one A | one A | two equal SRV and two equal A |
| two instances on one node, ports 81 and 82 (also with a service address) | one A | one A | two SRV and **two equal** A |
| two instances on one node with one port and no service address | one A | one A | **one** SRV, one A |
| five instances with two addresses, limit 3 (UDP) | two A: the limit counts distinct records | two A | three SRV; the additional section has each address once |
| the same over TCP | two A | two A | five SRV, equal ones included |
| one IPv4 and one IPv6 instance | the one of the type | both | both, with A and AAAA |
| an instance with an address and one with a hostname | A: **always the address**; AAAA: the CNAME of the hostname | the address alone | both; the hostname without additional records |
| IPv4, IPv6 and hostname | A and AAAA: the address of the type | A and AAAA, no CNAME | all three |
| three instances with two hostnames | one CNAME, either of the two (both seen in 60 queries) | the same | all three, two of them equal |

- CNAME as query type: a service answers with the CNAME of an instance that has a hostname, also where others have addresses; with addresses only it is empty with SOA. A **node** with a hostname answers CNAME with nothing.
- A hostname as **service** address is treated like one of a node: CNAME for A, AAAA, ANY and CNAME, SRV target; a dot at its end makes no difference.
- A hostname under Consul's own domain (`mx-1.node.consul`) is resolved: the CNAME is followed by the A record in the answer section, in SRV answers it is an additional record. No recursor is needed.
- An address that is no address and no host name (`not a name`, `10.9.9.200:80`) is sent as if it were one: CNAME and SRV target `not a name.`.
- `::ffff:10.9.9.12` as a node address is answered as **A** `10.9.9.12`; AAAA is empty.
- **Tagged addresses of a node** `lan_ipv4` and `lan_ipv6` win over its address: A gives `lan_ipv4`, AAAA `lan_ipv6`, and ANY and SRV take `lan_ipv6` alone (SRV target `fd000000000000000000000000090002.addr.m6.consul.`). `lan_ipv4` alone was not tried, nor were tagged addresses of a service beyond `lan` and `wan` (section 4).

## 23. SRV weight and port (F13)

`f13.jsonl`. `Weights` is `{"Passing": 5, "Warning": 2}` unless said otherwise.

| Instance | Weight |
|---|---|
| no `Weights` | 1 |
| no checks, or passing ones | 5 |
| a warning check on the service or on the node, also beside a passing one | 2 |
| `Passing` 0 and `Warning` 0, no checks | 1 |
| `Passing` 3, `Warning` 0, with a warning check | 0 |
| only `Passing` given | that value |
| `Passing` 65535 | 65535 |
| `Passing` 65536, 2147483647 or -1 | 1 |

A prepared query gives the same weights. A port of 0 is sent as 0. The catalog takes ports out of range; the record has the low 16 bits (70000: 4464, -1: 65535).

## 24. PTR when several have the address (F14)

`f14.jsonl`; always one record, and the same one each time.

- Several nodes: **the first by name** (`aa-second`, though registered after `zz-first`); after its deregistration the next (`mm-third`).
- A node and a service: the node.
- Several services with the same service address: the first by the name of its node (`msvc` on `a-holder`, registered last, before `zsvc` on `n-holder` and `asvc` on `n-holder2`), and on one node the first by service (`bsvc` before `msvc`; ID and name have the same order here).
- A node or instance that is critical is found. The service address on a node with a hostname is found; the hostname itself has no PTR.
- Tagged addresses, of a node or of a service, are not found (NXDOMAIN).
- The type asked is ignored for SOA, NS, ANY and TXT too: the PTR record, and for SOA the SOA in authority as well. A SOA query for an unknown address is NXDOMAIN with **two** equal SOA records.
- A part with a leading zero (`011.`, `001.`), above 255 or a fifth part is NXDOMAIN.
- PTR for a name under the domain: an existing node is NOERROR and empty, `web.service.consul` (here a service that does not exist) NXDOMAIN; outside, REFUSED.

## 25. The NS set (F15)

`f15.jsonl`:

- **At most three servers.** With five servers an NS answer, over UDP, TCP and with EDNS, and the authority section of a SOA answer have three of them, each with its address; over 40 queries all five came up. `consul.service.consul A` has all five over TCP.
- A server that was killed is left out: of three servers the other two stay, of five the set takes three of the other four. That held while its instance was still in the catalog as **critical** (`f15.jsonl`, kept from the second run) and when the leader had already removed it (the first run). A single server in maintenance mode gives NS NOERROR with no answer, and SOA without the set.
- Without a leader and with the default `allow_stale` the set is served from what the server knows (section 15 has the other settings).
- **Node names with a dot or an underscore are left out** of the set (`dot.ted`, `under_score`, one-server clusters: NS empty, SOA alone); `-dash` is in it. A server with a node name of 64 bytes gives no reply to NS and SOA over UDP, and over TCP the connection is closed.

## 26. TCP connections (F16)

`f16.jsonl`, one client:

| Point | Observed |
|---|---|
| several queries in one write (2, 10, 100) | all answered, in the order of the queries |
| queries on one connection | **128**, then the server closes it, also when they come one by one with a pause or when 400 were sent at once |
| idle time | closed after **8 s** without a query once one was answered; after **2 s** when none ever came. A client that waits 5 s before its first query finds the connection closed |
| a length of 0, a message of 1 or 11 bytes, a message with QR=1 | no reply, the connection stays and a next query is answered; closed after 8 s idle |
| a length, or a message, that does not come whole | closed after 2 s |
| a query with 60 000 bytes after the question | answered |
| the client closes its sending half after the query | answered |
| 1100 connections held open by one client address, one query on each | all answered: no limit up to there, UDP is served meanwhile. More were not tried |

## 27. Prepared queries: which wins, failover, `Near` (F17)

`f17.jsonl`; the queries are listed in `probe.py`, `f17`.

- **Precedence:** a query with exactly the name (`geo-db-main`) wins over templates; among templates the longest prefix that the name begins with wins (`geo-db-` before `geo-` before the empty one), and a name equal to the prefix counts. The order of creation does not matter
  (an exact `geo-db-later` made last wins at once). Case does not matter, neither in the name asked nor in the template's name.
- A template is chosen by its prefix alone: `re-123` goes to the template `re-` though its `Regexp` does not match, not to a shorter one.
- `geo-db.main.query.consul` is the name `geo-db.main`.
- **Failover** (two datacenters joined over the WAN, one server each): when the own datacenter has no healthy instance, `Failover.Datacenters` and `Failover.NearestN` give the instances of the other. SRV targets then carry **that** datacenter (`r-1.node.m7.consul.`), with address and metadata TXT. A
  datacenter that does not exist in the list gives NXDOMAIN. Without `Failover`: NXDOMAIN.
- **`Near`** sorts the answers by distance and they are not shuffled then (one order in 30 queries). `Near = "_ip"` takes the node whose **address is that of the DNS client**; an EDNS client-subnet option replaces the client's address (IPv4 with a /32 tried). If no node has the address, or `Near`
  names a node that does not exist, the answers are shuffled as without `Near`. The client-subnet option has no effect on other queries. `_agent` was not tried over DNS, nor NearestN with more than one other datacenter.
- **Names in another datacenter** that is joined: `<service>.service.m7.consul` (A, SRV), `<node>.node.m7.consul`, `<node>.node.m7.dc.consul` and `<hex>.addr.m7.consul` answer from there, with `m7` in the targets. A prepared query is looked up in the datacenter named. NS and SOA below `m7.consul` give the servers of the agent's own
  datacenter; PTR finds only its own nodes.

## 28. Names of prepared queries and case (F18)

`f18.jsonl`, over DNS (A, SRV) and HTTP. The queries `My-Q` and `web-pq` exist, each with a service of its own.

- **Any spelling finds the query**, whichever side has the capitals: `My-Q`, `my-q` and `MY-Q` all give `My-Q`, and `web-pq`, `WEB-PQ` and `Web-Pq` give `web-pq`. The owner of the answer is the name as asked.
- HTTP `execute` and `explain` by name find the same queries with the same spellings.
- So two names that differ only in case cannot both exist: `http-api.md` 7.2.

## 29. `a_record_limit` and TC (F19)

Recorded on 2026-12-29, `f19.jsonl`: services of 10 instances (IPv4 and IPv6), of 4 and of 3, and a prepared query. **What `a_record_limit` leaves out does not set TC**, over TCP or over UDP, also with `enable_truncate = true`.
Records in the answer and TC for the service of 10; "UDP" is without EDNS and with a size of 512, which gave the same but for the SRV count marked:

| `enable_truncate` | `a_record_limit` | `udp_answer_limit` | Type | TCP | UDP, EDNS 4096 | UDP |
|---|---|---|---|---|---|---|
| true | 3 | 3 (default) | A, AAAA, ANY, TXT | 3, TC=0 | 3, TC=0 | **3, TC=0** |
| true | 3 | 20 | A, AAAA, ANY, TXT | 3, TC=0 | 3, TC=0 | 3, TC=0 |
| true | 5 | 3 (default) | A, AAAA, ANY, TXT | **5, TC=0** | 5, TC=0 | 3, TC=1 |
| true | none | 3 (default) | A, AAAA, ANY, TXT | 10, TC=0 | 10, TC=0 | 3, TC=1 |
| false | 3 | 3 (default) | A, AAAA, ANY, TXT | 3, TC=0 | 3, TC=0 | 3, TC=0 |
| true | 3, 5 or none | 3 (default) | SRV | 10, TC=0 | 10, TC=0 | 3, TC=1 |
| true | 3 | 20 | SRV | 10, TC=0 | 10, TC=0 | 5 (IPv6, or a size of 512: 4), TC=1 |
| false | 3 | 3 (default) | SRV | 10, TC=0 | 10, TC=0 | 3, TC=0 |

- TC is 1 only when `udp_answer_limit` or the size cuts what `a_record_limit` has left: with limits of 3 and 3 nothing is left to cut, with 5 and 3 two records are.
- An EDNS record in a TCP query changes nothing. The prepared query gives the numbers of its service. Four instances are cut in the same way, three are whole with TC=0 everywhere.
- Ten instances with two addresses give two records and TC=0 everywhere (A, ANY): records that are the same do not count as cut.
- TXT was asked for the IPv4 service alone. An answer that `a_record_limit` cuts and that is still too large for the transport was not tried.
