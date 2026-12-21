# DNS interface

Status: Phase 1 M2, 2026-12-21 (Phase 0 draft 2026-12-20). Covers DNS-001 and DNS-002 (lookup forms, record types,
negative answers) for the default `dns_config` of Consul 2.1.1, and in sections 10 and 11 the prepared-query
templates, the `.dc` form, PTR, health filtering and the `dns_config` variants of DNS-003 (answer limits,
`enable_truncate`, `only_passing`, TTLs, SOA, node-meta TXT), all observed as a black box. DNS-005 (ACLs) and the forms that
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
| Header flags in answers | QR=1, AA=1 for every name under the domain; RA=0 always; TC=0 in every recording (also for UDP answers cut short, section 7); RD copied from the query (a query with RD=0 gets RD=0); AD, CD, Z = 0 |
| Opcode / class | QUERY, class IN. Other opcodes and classes were not tried (*open*) |
| Question section | echoed, with the query's name case. Name matching is case-insensitive (`WEB-1.NODE.CONSUL` answers like `web-1.node.consul`) |
| Name compression | used: owner names of answers are 2-byte pointers to the question name (`c00c`); targets inside RDATA and SOA names point back into the message |
| Trailing dot | `dual.service.consul.` and `dual.service.consul` are the same name |
| TTL | 0 in every record of every answer (default `node_ttl`, `service_ttl` = 0) |
| EDNS0 | a query with an OPT record (UDP size 4096, no options) gets an OPT record in the additional section: root owner name, UDP size 4096, extended RCODE and flags 0, no options |

## 3. Domain and datacenter

The domain is `consul.` and the datacenter label is `unsu-ref`. Both `<name>.node.consul` and
`<name>.node.unsu-ref.consul` resolve; the datacenter label may be given or omitted (`web-1.node.consul`,
`web-1.node.unsu-ref.consul`). A different datacenter label (`web-1.node.otherdc.consul`,
`dual.service.dc1.consul`) is NXDOMAIN with an SOA in the authority section (forwarding to remote
datacenters was not set up, *open*). Recursion is off (RA=0): names outside the domain are answered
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
  hostname address). The additional section holds the A or AAAA record of each target, and for node targets
  also the node's meta as TXT records (`key=value`, one string per record).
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
| ANY | A/AAAA plus the TXT meta (CNAME alone for a hostname node) | the A records only (no SRV, no AAAA) | |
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
| NS | one record per server: `server-N.node.unsu-ref.consul.` (3 servers), TTL 0; the additional section carries each server's A record. The set is shuffled |
| Apex | `consul. SOA` and `consul. NS` answer; `consul. A`/`ANY`/`TXT`/`SRV` are NXDOMAIN with SOA; `unsu-ref.consul. SOA` answers; `node.consul`, `service.consul`, `query.consul`, `addr.consul` as bare names are NXDOMAIN |

## 6. Negative answers and refusal

| Case | Observation |
|---|---|
| Unknown node, service, tag, prepared query, datacenter, `addr` label | RCODE 3 (NXDOMAIN), AA=1, the SOA in the authority section, no answer. Same for A, SRV and ANY |
| Existing name, type without data (AAAA for `web.service`, A for the IPv6 service) | RCODE 0 (NOERROR), no answer, the SOA in authority |
| Existing node, type without data (A for an IPv6 node, SRV for a node) | NOERROR, no answer, *no* SOA (authority empty) |
| Name outside the domain (`example.com`) over UDP or TCP | RCODE 5 (REFUSED), AA=0, RA=0, nothing but the question; recursion is not configured |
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
for services with more than 500 instances the complete list may not be retrievable; the 3-record cut is a record-count cut for A, ANY and TXT (section 11). The cause is `udp_answer_limit` (default effectively 3; a separate key from `a_record_limit`, see config.md): the `udp5`, `a4` and `both` variants of section 11 confirm that raising it raises the UDP cut for A, ANY and TXT to the configured count, and that it does not apply over TCP or EDNS. The rule for the SRV cut is *open* (section 11 table: 3 at the default, 4 at limits 5 and 10). The default of 3 is the value the public `dns_config` reference gives for `udp_answer_limit` (config.md) and the number observed in every default recording. That the 3 records are a random subset of the 20 was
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

Normalisation rules (applied to `decoded`; `normalise.py`):

| Volatile part | Rule |
|---|---|
| Transaction ID | not normalised: the client always sends ID `0x1234` and the response echoes it |
| SOA serial | clock based, replaced by `<serial>` (the raw hex still holds the run's value) |
| Compose network addresses (`10.89.0.0/16`: NS glue A records, the client node `client-1`) | replaced by `<compose-ip>`. Assumption: `devenv/compose.yaml` does not pin the subnet; podman gave `10.89.x.x` here. On another subnet the masking rule in `normalise.py` must change |
| Record order within a section | sorted (the server shuffles) |
| Queries flagged `subset` (UDP answer cut to a random subset) | only the record counts of answer and additional are kept |
| `response_hex` | not compared between runs: record order and SOA serial change the bytes. Of 180 queries, 67 were byte-identical across the two runs |

The test data uses fixed addresses outside the compose network (`10.9.0.0/16`, `fd00::5`,
`203.0.113.9`), so answers need no further masking. Recorded twice: the two recordings agree after
normalisation for all 112 queries (`record.sh` asserts it). Recording was made on 2026-12-20.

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
records). Which template wins when several match (the longest prefix, observed only for the prefixes above) and
failover (`Failover.NearestN`, `Datacenters`) are *open*.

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
A node address that is also a service address (none here) was not tried (*open*).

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
`subset` keep only counts (section 9); which instances of a `subset` answer survive is not recorded. Defaults: `udp_answer_limit` effectively 3, no `a_record_limit`.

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

A, ANY and TXT follow the count (the lower of the two limits). The SRV cut is *open*: it is 3 at the default and 4 at limits 5 and 10, so it
is not simply the limit. A size-based cut is a hypothesis, not recorded. The experiment that would settle it: the same `udp_answer_limit` (say 10) with
longer and shorter instance or tag names (the 20 `big-N` instances differ only in the node name), checking whether the SRV count moves with the name length.

Not tried (*open*): the other `dns_config` keys (`allow_stale`, `max_stale`, `use_cache`, `cache_max_age`, `recursors`,
`recursor_timeout`, `disable_compression`, `soa.*` beyond the above, `prefer_namespace`), the top-level `domain` and `alt_domain`,
`node_ttl` with node PTR, per-service TTL on a prepared-query answer without its own TTL, and the interaction of `a_record_limit` with `udp_answer_limit` above 10.

## 12. Open items

- *open* DNS-003: the keys not varied in section 11 (recursors, `alt_domain`, compression, staleness and cache keys).
- *open* Lookup forms not recorded: `ingress`, `virtual` with a virtual IP, peer lookups (`.peer`),
  `alt_domain`, and prepared-query failover and template precedence (section 10).
- *open* TCP retry after TC=1 (client behaviour); the TC cut with `enable_truncate` in the `trunc` variant is recorded (section 11).
- *open* Malformed queries, other opcodes/classes, ACL-filtered lookups (DNS-005), `ports.dns = -1` (DNS-006).
- *open* Remote datacenter lookups (a WAN-federated setup).
