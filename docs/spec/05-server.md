# 05 — Server

## 1. Consensus (openraft)

| ID | Requirement |
|---|---|
| RFT-001 | Use `openraft` **0.9.x** through the raft crate shared with ronin (ronin ADR-0002, ADR-0003). Moving to 0.10 happens together with ronin, with an ADR plus the full chaos suite passing. |
| RFT-002 | Raft traffic runs over the unsu RPC port as a dedicated stream type (TLS when enabled). AppendEntries batches are size-bounded. Snapshot transfer is streamed and chunked. |
| RFT-003 | `RaftStateMachine` delegates to `unsu-fsm`. Snapshots use the Consul-compatible format (SNAP-*). |
| RFT-004 | Membership: `bootstrap_expect`, `bootstrap`, `retry_join`/`retry_join_wan`, `operator raft remove-peer`, `transfer-leader`, `-non-voting-server` equivalents if OSS. External APIs show Consul's peer/suffrage view. |
| RFT-005 | Autopilot: server health (last contact, last term/index, stable), `cleanup_dead_servers`, `last_contact_threshold`, `max_trailing_logs`, `min_quorum`, `server_stabilization_time`, `/v1/operator/autopilot/{configuration,health,state}`, `consul operator autopilot`. |
| RFT-006 | `raft_protocol`, `raft_logstore` (WAL/BoltDB), `raft_snapshot_*` and performance multipliers are accepted; settings without an openraft counterpart are ignored with an info log. Raft details in `/v1/agent/self` report `unsu-redb`. |
| RFT-007 | Linearizability is verified with a Jepsen-style history checker (see [08 §6](08-testing.md#6-linearizability--chaos)). |

## 2. FSM

- **FSM-1** One apply function per Consul message type, with matching type IDs, so snapshots interoperate. Pure over `(StateWriteTxn, Msg) → Result<Response>`.
- **FSM-2** Unknown message types with the "ignore-unknown" flag are skipped, as in Consul. Otherwise apply fails loudly (halt and log, never silently diverge). Limits that every server counts on an entry or a snapshot, such as the size of an encoded transaction, may change only together with the log format version. A change to a generated struct that alters its encoding is such a change. Otherwise two versions of unsu in one cluster decide differently about one write.
- **FSM-3** Snapshot persist/restore covers every table. A property test checks that `restore(persist(s)) == s` for random states. Records of message types unsu does not model yet (for example the Connect CA tables in Phase 1) are kept as opaque records on restore and written back unchanged on save, so a Go snapshot survives a round trip (SNAP-002, SNAP-004). A record type ID that `protocol/snapshot.md` §5 does not list fails the restore, as Go Consul's does.

## 3. Leader subsystems

| Subsystem | Responsibility | Key tests |
|---|---|---|
| Member reconciler | Serf LAN members → catalog nodes + `serfHealth`, reap failed/left members after `reconnect_timeout` | event-ordering scenarios, fake clock |
| Session timers | TTL expiry (with `session_ttl_min`), invalidation on check failure, `lock-delay` | fake clock, property: no lock held by an invalid session |
| Tombstone GC | Batch reap of KV tombstones 15 minutes after the delete, at a 30 s granularity (`protocol/server.md` §7; Consul has no config key for it) | index monotonicity for blocking queries |
| ACL | token expiry reaping, replication from the primary DC (policies, roles, global tokens, auth methods, binding rules), bootstrap | replication catch-up, conflict, `down_policy` |
| Connect CA manager | initialise provider, root rotation with cross-signing, intermediate renewal, leaf signing rate limits (`csr_max_per_second`, `csr_max_concurrent`) | crypto KATs, rotation scenarios |
| Config-entry replication | secondaries pull from the primary; intention replication | table-driven |
| Federation states | per-DC mesh gateway addresses for WAN federation via gateways | scenario suite |
| Peering | establishment, stream, exported/imported services, heartbeats, deletion | Go↔unsu interop |
| Coordinates | batch coordinate updates from agents (`sync_coordinate_*`) | rate tests |
| Usage & metrics | `/v1/operator/usage`, catalog gauges | — |
| Event publisher | topics (service health, connect health, mesh config, CA roots), snapshots + deltas for `Subscribe` | ordering, backpressure, ACL filtering |
| Rate limiter | `limits.request_limits` (`mode`, read/write rates), per-agent `rpc_rate`/`rpc_max_burst` | token-bucket property tests |

## 4. Catalog, health & coordination

- **CAT-001** Register/deregister semantics of `/v1/catalog/register` and anti-entropy: node address updates, `SkipNodeUpdate`, tagged addresses, service ID uniqueness per node, check-to-service binding.
- **CAT-002** Health aggregation: a service instance's status is the worst of its checks and its node checks; `passing` filtering, `warning` handling as in Consul.
- **CAT-003** `near` sorting uses network coordinates (Vivaldi). The coordinate math lives in the shared gossip crate (agents compute) and a pure distance function here.
- **KV-001** KV operations with CAS, locks (session `acquire`/`release`, `LockIndex`, `Session` fields), `flags`, recursion, key listing with separator, and Consul's size limits (`kv_max_value_size`, `txn_max_req_len`).
- **TXN-001** `/v1/txn` executes atomically on the leader, returns per-op results and errors with Consul's indexes and status codes (200/409/413).
- **PQ-001** Prepared queries: CRUD with ACL, templates, failover across datacenters and peers ordered by RTT, `/execute` and `/explain`.

## 5. ACL

- **ACL-001** Rules language (`protocol/acl.md`): exact and prefix rules for every resource, `policy = read|write|list|deny`, `intentions` sub-rule on services, precedence and merge across policies, roles and identities.
- **ACL-002** Tokens (`AccessorID`, `SecretID`, local/global, `ExpirationTime`/`ExpirationTTL`), policies, roles, service identities, node identities, templated policies, bootstrap with reset index file, `acl token read -self`, agent tokens (`default`, `agent`, `agent_recovery`, `replication`, `config_file_service_registration`, `dns`).
- **ACL-003** Auth methods: `kubernetes` (TokenReview), `jwt` (static keys / JWKS / OIDC discovery), `aws-iam` (forwarded signed `GetCallerIdentity`); binding rules with selector (bexpr over claims) and bind types; `MaxTokenTTL`, `TokenLocality`.
- **ACL-004** Resolution: token → identity → compiled authorizer, cached with `token_ttl`/`policy_ttl`/`role_ttl`, `down_policy` (`extend-cache`, `async-cache`, `allow`, `deny`) when the primary is unreachable.
- **ACL-005** The evaluator is a pure function with an exhaustive table test of `(rules, resource, access) → allow/deny` cross-checked against reference-binary fixtures. Result filtering (`X-Consul-Results-Filtered-By-ACLs`) uses the same evaluator.

## 6. Service mesh control plane

- **CA-001** Providers: built-in (EC P-256 / RSA keys as configured, `leaf_cert_ttl`, `intermediate_cert_ttl`, `root_cert_ttl`), Vault (PKI mounts, auth via token or auth method), AWS Private CA. Vault and AWS clients are thin in-house clients on `reqwest`, shared with ronin's Vault client where possible.
- **CA-002** Leaf certificates: SPIFFE URI SANs for services, agents, mesh gateways and servers as in `protocol/connect.md`; trust domain `<cluster-id>.consul`; signing via RPC from agents.
- **CA-003** Root rotation and provider change with cross-signed intermediates; old roots stay trusted until expiry.
- **INT-001** Intentions: stored as `service-intentions` config entries (legacy `/v1/connect/intentions` API mapped onto them), precedence by source/destination specificity, L7 permissions, JWT requirements, default from `acl.default_policy` / `mesh` entry.
- **CFG-001** Config entries: validation, normalisation and defaults per kind match Consul (fixtures), CAS writes, `/v1/config/:kind[/:name]`, replication to secondaries.
- **CFG-002** Discovery chain compiler (`unsu-discochain`): pure function from config entries + request to the compiled chain; JSON from `/v1/discovery-chain/:service` matches Consul exactly. Property tests: no cycles, every target resolvable or marked.

## 7. Multi-datacenter & peering

- **DC-001** Every RPC/HTTP request is routed by `dc` (and `peer` where applicable). Servers learn other datacenters from Serf WAN or, with WAN federation via mesh gateways, from federation states.
- **DC-002** Primary datacenter is authoritative for ACLs, config entries, intentions and CA roots; secondaries replicate.
- **PEER-001** Peering: generate/establish tokens, gRPC stream on 8503 with mTLS from the peering CA, exported-services push, imported services in the catalog (`?peer=`), health and heartbeats, deletion and cleanup.
