# DNS interface

Status: Phase 0 draft (2026-12-20). Covers DNS-001 and DNS-002 (lookup forms, record types, negative answers) for the
default `dns_config` of Consul 2.1.1, observed as a black box. DNS-003 (configuration), DNS-005 (ACLs) and
the forms that need extra setup are *open* (section 10). Facts and tables only; no source was read.

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Public DNS docs for v2.1.x: <https://developer.hashicorp.com/consul/docs/services/discovery/dns-overview>, `dns-static-lookups`, `dns-configuration` | public documentation | the names of the lookup forms, which record types to try |
| Reference binary `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04` (profile `reference`, datacenter `unsu-ref`, domain `consul.`, default `dns_config`) | black box | every byte and field in this document |
| RFC 1035, RFC 2782, RFC 6891 | IETF | wire format of messages, SRV, EDNS0 |
| DNS client: `docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d` (python:3.15-slim) running `fixtures/dns/query.py` | PSF licence (tool only) | sending queries and decoding responses |

No Consul source file was used. Nothing here is derived from the public docs beyond names of query forms;
all behaviour is observed. Recordings: `fixtures/dns/` (section 9).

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
service, 20-instance service `big`, and the prepared query `web-pq` (service `web`, tag `v1`).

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
for services with more than 500 instances the complete list may not be retrievable; the 3-record cut looks like a record-count limit, not a
byte-size limit. The documented likely cause is `udp_answer_limit` (a separate key from `a_record_limit`; see config.md): it limits UDP answers to queries under 512 bytes, which matches the SRV cut on UDP but not on TCP. This is unconfirmed until a DNS-003 recording varies the key (*open*). That the 3 records are a random subset of the 20 was
seen during development but is *not recorded*: the fixtures keep only counts for these queries (*open*). Smaller answers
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

Normalisation rules (applied to `decoded`; `normalise.py`):

| Volatile part | Rule |
|---|---|
| Transaction ID | not normalised: the client always sends ID `0x1234` and the response echoes it |
| SOA serial | clock based, replaced by `<serial>` (the raw hex still holds the run's value) |
| Compose network addresses (`10.89.0.0/16`: NS glue A records, the client node `client-1`) | replaced by `<compose-ip>`. Assumption: `devenv/compose.yaml` does not pin the subnet; podman gave `10.89.x.x` here. On another subnet the masking rule in `normalise.py` must change |
| Record order within a section | sorted (the server shuffles) |
| Queries flagged `subset` (UDP answer cut to a random subset) | only the record counts of answer and additional are kept |
| `response_hex` | not compared between runs: record order and SOA serial change the bytes. Of 112 queries, 42 were byte-identical across the two runs |

The test data uses fixed addresses outside the compose network (`10.9.0.0/16`, `fd00::5`,
`203.0.113.9`), so answers need no further masking. Recorded twice: the two recordings agree after
normalisation for all 112 queries (`record.sh` asserts it). Recording was made on 2026-12-20.

Example, raw response for `web-1.node.consul A` (UDP, ID `0x1234`): the header is `1234 8500 0001 0001 0000
0002` (QR, AA, RD; one question, one answer, two additional), the answer is `c00c 0001 0001 00000000 0004
0a090001`, followed by two TXT records (`zone=a`, `rack=r1`; order varies). The decoded form is in
`queries.jsonl`.

## 10. *Open*

- *open* The `.dc` form (`<node>.node.<dc>.dc.consul`) was not queried.
- *open* DNS-003: every `dns_config` key (TTLs, `udp_answer_limit`, `a_record_limit`, `enable_truncate`,
  `only_passing`, recursors, `soa`, `alt_domain`, compression) was left at default; no recording varies them.
- *open* Lookup forms not recorded: `ingress`, `virtual` with a virtual IP, peer lookups (`.peer`),
  `alt_domain`, and prepared-query templates, failover and `${name.full}` forms.
- *open* Health filtering (`only_passing`, critical instances are excluded) not recorded.
- *open* TC bit and TCP retry: TC was never set; `enable_truncate` not tried.
- *open* Malformed queries, other opcodes/classes, ACL-filtered lookups (DNS-005), `ports.dns = -1` (DNS-006).
- *open* Remote datacenter lookups (a WAN-federated setup).
