//! Server leader loops and endpoints; see `docs/spec/03-architecture.md` section 2.
//!
//! - [`ServerNode`]: the server, the gossip pools and the leader subsystems under one
//!   supervisor.
//! - [`Server`]: the Raft node over the state machine, the RPC port and the propose lane.
//! - [`raft`]: the state machine, the log entry and the frame limits.
//!
//! # Accepted risks
//!
//! The `unsu` binary has only `agent` and `version` yet, and the HTTP API has only `self`,
//! `members` and `host` below `/v1/agent`: the commands that these rows and some errors and
//! warnings name, `operator raft remove-peer` and `list-peers`, come with M7; until then their HTTP
//! routes serve, `DELETE /v1/operator/raft/peer` and `GET /v1/operator/raft/configuration`.
//!
//! - **Dead peers** (ruling M4c-Q6). unsu sends no yamux keepalive: yamux 0.14.1 exposes no
//!   ping. A dead session lingers until TCP keepalive gives up, about 11 min on Linux defaults.
//! - **Raft is not authenticated without TLS** (WIRE-006). Any host that reaches port 8300
//!   can speak `0x55` and send Raft RPCs. `verify_incoming` with `verify_server_hostname` is
//!   the defence.
//! - **`RAFT_BUDGET` starvation** (ruling M4c-Q48). Without TLS, hosts on several IPs (4
//!   connections each) can hold all of [`raft::RAFT_BUDGET`] for up to
//!   `limits.rpc_client_timeout` (60 s), so real peers' frames are refused and retried. TLS
//!   with `verify_server_hostname` is the defence: authorization comes before any permit.
//! - **All connections of port 8300 taken** (ruling M5-Q87). At the limit of all clients together,
//!   a quarter of the open files and at most 8192, client agents and servers that are no Raft
//!   members yet are refused; so is a member that dials from another address than its Raft one, or
//!   whose Raft address is a name. With 1024 open files three client addresses reach the limit, and
//!   one IPv6 host may have a whole /64 of them. A firewall before the port is the defence.
//! - **Unauthenticated RPC data access** (ruling M4c-Q75). Phase 1 has no ACLs (M4-Q11): any
//!   host that reaches port 8300 can read and write KV entries, sessions and transactions,
//!   register and deregister any node, service or check (`Catalog.Register`, `Deregister`) and
//!   create, change or delete prepared queries (`PreparedQuery.Apply`) over `0x04`. A config
//!   that turns ACLs on (`acl.enabled`, or an `acl.default_policy` other than `allow`) refuses
//!   start rather than run open. `verify_incoming` and network ACLs are the defence.
//! - **Unauthenticated snapshots** (rulings M4c-Q75, Q121; M4-Q11). Until ACLs exist, any host
//!   that reaches port 8300 can read the whole state with a `0x05` save (`Op` 0), a Connect CA
//!   private key included (`rpc.md` §6), and replace it on every server with a `0x05` restore
//!   (`Op` 1), as in Consul with ACLs off. A config that turns ACLs on refuses start rather
//!   than run open. `verify_incoming` and network ACLs are the defence.
//! - **Unauthenticated operator writes** (rulings M4c-Q121, Q138, Q139). Until ACLs exist, any
//!   host that reaches port 8300 can remove servers from the Raft membership
//!   (`Operator.RaftRemovePeerByID`, `ByAddress`), replace the autopilot configuration
//!   (`Operator.AutopilotSetConfiguration`) and move the leadership (gRPC `TransferLeader` on
//!   `0x08`), as in Consul with ACLs off. The autopilot configuration acts: such a host can
//!   clear `MinQuorum`, turn dead-server cleanup on and set `ServerStabilizationTime` to 0, so
//!   the `min_quorum` advice below holds only while port 8300 is authenticated and the HTTP API
//!   refuses its writes. Looped `TransferLeader` calls delay the leader's own work ("Leadership
//!   transfer under load"). TLS with `verify_incoming` is the defence. Whoever reaches the HTTP API
//!   can do all of this below `/v1/operator` too (the next row); there
//!   `http_config.allow_write_http_from` is one more defence.
//! - **Unauthenticated HTTP API** (rulings M5-Q10, Q29, Q39). Until ACLs exist, whoever can connect
//!   to `ports.http` can use every route, and to `ports.https` whoever has a certificate of the CA,
//!   or everyone without `tls.https.verify_incoming`. That is only this machine at the default
//!   `client_addr`; an address that others reach is a start warning. A web page in a browser that
//!   reaches such an address can read there too, by DNS rebinding. Three client addresses can use up
//!   the connections of the API at a limit of 1024 open files, but not those of the other ports.
//!   The headers of a read that waits, and what its client sends behind it, count in no budget: up
//!   to some 400 KiB for each connection, a third of it in the kernel's socket buffers. So 41
//!   addresses with the 8192 connections of ruling M5-Q75 take 3.1 GiB for up to ten minutes, over
//!   HTTP and HTTPS alike, beside what the state and the answers take.
//!   `/v1/agent/self` shows the configuration, without the gossip key and the paths of private keys,
//!   and `/v1/agent/host` facts of the machine, without its `machine-id` (rulings M5-Q83, Q84).
//!   `docs/operating.md` says what an operator can do.
//! - **Leadership transfer** (rulings M4c-Q139, M4d-Q87, M8-Q7, Q20). openraft 0.9.26 has none.
//!   The leader asks the server that is to lead, with unsu's own call `Unsu.Elect`, to call an
//!   election: with two or three voters at once, or when its own lease since its election has
//!   ended; with more voters when it has sent no heartbeats for `election_timeout_max` (10 s by
//!   default) and one `heartbeat_interval`, as they refuse their votes before that. First the
//!   server has to answer a probe and have the log, for which it has 5 s and which costs nothing.
//!   Then the leader holds client writes and consistent reads, and its own subsystems: session
//!   expiry, tombstone reaps, coordinate flushes, the reconciler, autopilot and its default
//!   configuration. Entries and membership changes that are under way end, for 5 s at most. All go
//!   on when another server leads, when the one that was asked refuses or is gone, or 5 s after it
//!   was asked. A server obeys the call only from the leader that it follows (ruling M8-Q25).
//!   Member events past 256 in that time wait for the next full reconcile (60 s). What is left:
//!   - A server that hangs after its answer to the probe gets the request when it runs again, and
//!     then takes the leadership, though its transfer has failed.
//!   - With more than three voters another server can win when the one that was asked hangs. The
//!     answer is then an error that names it.
//!   - One transfer runs at a time, and after one that ended without another leader the leader
//!     refuses the next for as long as that one could have taken, so failing calls in a loop leave
//!     its subsystems and the clients' writes at least about half of the time; they also keep an
//!     operator's own transfer refused. A transfer that succeeds sets no such wait: calls that follow the leadership around
//!     move it again and again, and as each new leader starts its work anew (a session gets its
//!     whole 2 × TTL again), that work can wait for as long as the calls go on.
//! - **Elections** (ruling M8-Q27). Before a server calls one it asks the other voters whether they
//!   would vote for it, so one that was frozen, cut off or removed deposes no leader that has its
//!   quorum. openraft's own timer is off; if ours ends while Raft runs, the server halts. A leader
//!   that no quorum has answered for 3 × `election_timeout_max` (30 s by default) steps down, but
//!   not while it leaves, hands over or sends a snapshot. What is left:
//!   - A server that reaches every voter but the leader has no leader until that link works again.
//!   - A term still rises when a majority said yes and the election then fails.
//! - **A leave** (`server.md` §9.7; ruling M4d-Q107). A leader that leaves
//!   ([`ServerNode::shutdown`]) hands over as above first; for it alone the wait after a failed
//!   transfer does not hold. The server then leaves gossip, and serves Raft until it is out of the
//!   membership, for at most `performance.leave_drain_time`. As a rule it waits all of that, since
//!   the entry that removes it does not reach it. From the start of a leave a server starts no
//!   election and sends no heartbeats, but it still votes and takes entries. A leader takes no new
//!   writes, user restores or consistent reads, as during a transfer: it holds them as a server
//!   without a leader does, and passes them on once another one leads. One that a follower forwards
//!   it refuses at once, and the follower holds it. It ends no session, since it refuses the
//!   renewals. What is left:
//!   - An election that is already under way as the leave begins can still be won. The server that
//!     leaves then sends no heartbeats, so about one more election passes before another one leads:
//!     6.5 to 7.8 s without a write were measured at a `raft_multiplier` of 1.
//!   - Until another server leads, writes and consistent reads fail with `No cluster leader` after
//!     their hold, which is shorter than an election at the default timings.
//!   - A user restore that runs when the leave begins is finished first. If it takes longer than
//!     the bound, no other server takes over, and the leader leaves all the same.
//!   - When every voter leaves at once nobody can take over, so the leader waits its whole bound.
//!     When the only voter leaves before autopilot has promoted the others, they have no leader
//!     until it is back. When half of the voters or more leave at once, the servers left can end so
//!     too: the removals need the votes of leaving servers, which may have stopped by then.
//!   - A leader that is removed from the membership as it leaves does not step down: it answers
//!     default reads from its own state until it stops, which the bounds of the leave limit.
//! - **A slow link between servers** (rulings M4c-Q29, M4d-Q69). One `AppendEntries` has
//!   `performance.raft_multiplier` × 100 ms for a frame of up to 4 MiB, so at the default of 5
//!   (500 ms) the link needs about 70 Mbit/s (calculated). Below that a large entry, such as a
//!   part of a user restore, times out and is sent again without end, and the follower gets
//!   nothing after it. A higher multiplier gives each more time.
//! - **`TransferLeader` relays** (ruling M4c-Q147). A follower relays at most 4 calls at once,
//!   each on its own `0x08` connection to the leader. They count against the follower's per-IP
//!   cap at the leader (`limits.rpc_max_conns_per_client`), which its Raft and forwarding dials
//!   share.
//! - **Streams of `Subscribe`** (rulings M10-Q2 to Q25). Every server answers them from its own
//!   state, through one view for each service that somebody subscribed to. A quiet stream takes some
//!   7 KiB, and HTTP/2 at most 256 KiB for a connection whose client does not read. While more than
//!   64 refusals wait for one, nothing more is read from it, so they cost as much again. One address
//!   may have 8192 streams and all together 32,768; all views hold 192 MiB, and what only slow
//!   streams still need 64 MiB. Whoever has no place gets status 14, with which an agent goes to
//!   another server; so do the streams that are furthest behind when the 64 MiB are full. A client
//!   that takes nothing for 60 s gets status 10, a restore of the state ends every stream with it,
//!   and a change of the leader ends none. Before a server has caught up it serves none. A connection
//!   takes as many streams as its address may have, and 64 more, so whoever has no place hears it (ruling
//!   M10-Q26): an agent of Consul has all of its own on one (`agent.md` §11.7).
//! - **Health polls** (ruling M4d-Q53). Every server polls every other Raft member with
//!   `Status.RaftStats` every 2 s, N × (N − 1) calls per interval. A member that never answers
//!   costs each server one of 16 call slots for up to 2 s per tick until autopilot removes it,
//!   and while it hangs every server's figures refresh about every 4 s instead of 2 s (a tick
//!   lasts until its slowest poll ends; one poll timeout more per further 16 hung members).
//!   Any Raft member can answer with figures of its choice; a reply is read only up to 64 KiB
//!   and 256 elements, and one that does not parse leaves that member unhealthy.
//! - **Crafted servers can become voters** (rulings M4d-Q47, Q56, Q71). Without `encrypt`, a
//!   crafted member with server tags is added as a learner (the gossip row below). It becomes a
//!   voter once it is alive in Serf and has answered `Status.RaftStats` with healthy figures, at
//!   its current Raft address, for `ServerStabilizationTime`, if at that tick the leader's
//!   own replication has caught it up (matched within `MaxTrailingLogs`); Consul promotes on
//!   the reported figures alone. Being caught up takes a host that runs unsu's Raft, with two
//!   exceptions: openraft keeps a learner's match when its address changes, so after a move
//!   only the reported figures speak for the new address; and a host that proxies port 8300 to
//!   a real server passes both checks if it also rewrites the target node each frame names
//!   (M4d-Q70), so one server can hold two votes.
//!   Autopilot ticks every 10 s from the start of the server, so its first tick comes within 10 s
//!   of an establishment, and the stabilisation time counts as 0 while autopilot is younger than
//!   it (`server.md` §9.5): such a learner is promoted at the first tick of a new leader.
//!   Several such members, at distinct addresses, can take a voter majority, the more easily
//!   after forged leaves have removed real voters. The defence is `encrypt` with
//!   `encrypt_verify_incoming`, and TLS with `verify_server_hostname`: the health poll and the
//!   Raft stream then need a server certificate.
//! - **Forged failures and dead-server cleanup** (rulings M4d-Q47, Q57, Q72, Q83). Cleanup
//!   removes a voter that is `failed`, `left` or missing in gossip only while the leader's
//!   health loop shows it failing too: no answer to the last `Status.RaftStats` poll, or a
//!   last contact past `LastContactThreshold`. So a failure forged without `encrypt`, or gossip
//!   cut off while Raft still works, removes no voter that answers in time, unless a forged member
//!   takes its address too ("Group ID" below); one that is late or misses a poll at that moment,
//!   as a hung or overloaded one does, is forced out of the pool and removed at the 10 s tick.
//!   Serf, the health and the membership are read again right before each removal, and none is
//!   made unless the voters left that answer in time are a quorum of the voters left, so cleanup
//!   does not take the quorum away. With a `LastContactThreshold` below the time between two
//!   contacts (100 ms by default), healthy followers are often late too, and a dead voter's
//!   removal can be put off for many ticks. At most `(voters − 1) / 2` voters go per tick, never
//!   below `MinQuorum`; the prune after a
//!   learner is added removes learners only. Learners have no such guard: a forged failure
//!   removes one. A live server removed this way refutes the forced leave, which sends no member
//!   event, so only the next full reconcile (60 s) adds it back as a learner; it is
//!   promoted after the stabilisation time. A voter whose gossip is broken for good but that answers in
//!   time stays until `operator raft remove-peer`. Set `min_quorum` to the cluster size to stop
//!   voter removals. Only a leader that a quorum confirms at that moment removes anything, so an
//!   isolated leader does not.
//! - **A server rebuilt at its old address** (rulings M4d-Q57, Q70, Q72). With a new node ID it
//!   refuses the Raft frames meant for the old one, but it is added only once the old entry at
//!   its address is gone, which dead-server cleanup sees to. Nothing removes that entry with
//!   `cleanup_dead_servers` off or with `min_quorum` at the cluster size: it then stays out of
//!   Raft until `operator raft remove-peer`. For the *same* node ID see "Group ID" below. The
//!   catalog does not wait for Raft: the leader gives a live member with a new node ID its name's
//!   entry at once, a client agent's too (ruling M4d-Q92), where Consul keeps the old one while
//!   its `serfHealth` passes (`server.md` §5.6). `serfHealth` is critical for one write, and the
//!   old node's sessions end. Without `encrypt`, a forged member that takes over a name
//!   and address so takes over the catalog entry too.
//! - **Development clusters from before M4d-3.** Reset the cluster before the upgrade: a log
//!   entry with a service `Meta` over the limits (M4d-Q78) was accepted before M4d-2 and is
//!   refused when it is replayed, and one with another node ID, or with a node name, a node,
//!   service or check ID or a service name in another case, does something else (M4d-Q90, Q91,
//!   Q93, Q111), so the servers' states could differ; a snapshot with two such nodes, or two such
//!   services or checks on a node, is refused (M4d-Q109, Q111), and so is every snapshot pair of
//!   that time, as its `.json` has no checksum: the server does not start and keeps every pair.
//!   Such nodes or services that are only in the log are merged without a line. All servers
//!   upgrade together, as the Raft frames and the forwarded calls changed (M4d-Q70, Q94, Q118).
//!   A log from before the HTTP API could write is replayed by other rules too: KV `set` and `cas`
//!   store the `LockIndex` they carry, `unlock` without a session is an error, `delete-cas` of a
//!   missing key is true, a transaction checks node IDs, a node has no `Partition`, and the limits
//!   of M5-Q63, Q64 and Q69 apply. Of two servers, one that starts from a snapshot and one that
//!   replays the log before it can so end with different states: reset the cluster, or upgrade all
//!   servers together from a fresh snapshot.
//!   So it is with a log from before M16: a transaction whose check names a service that the same one
//!   sets was refused and is now applied. Start all servers together with the new build and, if
//!   `PUT /v1/txn` was used before, save a snapshot and restore it once.
//! - **A node ID on two members** (rulings M4d-Q91, Q92, Q112). The catalog has one node for each
//!   ID: a registration of the ID under another name removes the node that had it, with its
//!   services, checks and sessions (`server.md` §5.6). A client that may register nodes can take a
//!   node out this way. Of two live members with one ID, which can pass the LAN check at the same
//!   moment, the leader registers the one the catalog has, and leaves the other out with a warning
//!   until the first is gone. Meanwhile the join of any other node fails, as it finds both, and
//!   has to be tried again. A failed member holds no ID, but a join that still finds it fails
//!   in the same way: the member asked drops it after 30 s plus about one second for each live
//!   member, some 9 minutes with 500. `retry_join` tries again every `retry_interval`; with
//!   `retry_max` set, a server can run out of attempts in that time and stop. So without
//!   `encrypt` a failure, forged or short, frees the ID at once, and a crafted member under
//!   another name can take it: the LAN check then refuses the real node when it comes back, and
//!   the crafted member's registration, a rename, removes the real node's entry with its
//!   services, checks and sessions.
//! - **Coordinate updates acknowledged before they are stored** (rulings M4d-Q51, Q82). A
//!   leader change drops up to 5 s of updates, and one by a transfer those that came during it
//!   too, up to 30 s by default. A user restore drops the pending ones as well, a slice whose
//!   proposal fails is dropped, and so are updates of further nodes once 640 nodes wait for the
//!   same flush; a transfer, also one that fails, holds the flush back for up to 30 s, in which
//!   every node sends at least once. Agents send theirs again every 15 to 30 s (`server.md` §8.2).
//! - **Session expiry under load** (ruling M4d-Q49). Past 64 expiries at once, the rest wait for
//!   proposals to commit; a leader without quorum expires nothing (its proposals end at
//!   `propose_timeout`, M4c-Q30), and a new leader gives every session a full 2 × TTL, as
//!   Consul does. Expiries are served one at a time: each holds the write lane until its entry
//!   is applied, so many at once slow every other write on the leader. When a commit takes
//!   longer than about 110 ms, the last of 64 pass the `propose_timeout` (7 s) and count as
//!   failed attempts, tried again after 10 s and more.
//! - **Member changes under load** (ruling M4d-Q34). The leader writes the catalog for one member
//!   at a time, and each write holds the write lane until its entry is applied, as an expiry does.
//!   The first reconcile of a cluster with many new members, or the failure of many at once, slows
//!   every other write on the leader for one commit per member, two for a rebuilt node. Each
//!   failure also copies the member list once, so the cost of a mass failure grows with the square
//!   of the number of members.
//! - **Tombstone reaps** (rulings M4d-Q50, Q60). A failed reap is not retried: its tombstones
//!   stay until the next bin's reap, or one TTL after the next leader change, as in Consul.
//!   After the leader's wall clock is set back, reaps wait for the latest bin, so tombstones stay
//!   longer by up to that step. A reap that falls due while a user `Restore` entry is being
//!   decoded (seconds to minutes for a large archive) is logged behind it and removes the
//!   restored tombstones up to its index, up to 15 min early, so a prefix's index falls early
//!   (`server.md` §7).
//! - **Filter cost** (rulings M4c-Q126, Q141, M5-Q40). A read's `Filter` is at most 64 KiB, 256
//!   terms and 64 levels deep, with at most 16 `matches` or `not matches` among them. It is
//!   evaluated on every instance or entry the read lists, again on every rerun of a blocking read.
//!   One evaluation takes at most 5 s, looked at before each term of each item: the term then in
//!   work is still finished, and one search over a very long text can run past the 5 s, up to 51 s
//!   measured for 4 MiB.
//! - **Long reads** (ruling M5-Q40). Filters, all KV lists, reruns whose last run took 1 ms and the
//!   encoding and decoding of replies from 64 KiB on run off the runtime's threads, four at a time
//!   in the process, first come, first served. At most two of the four are filters, those of all
//!   clients together, so other lists wait only for each other. There is no share for each client:
//!   one that sends slow filters on its 200 connections can make the filtered reads of the others
//!   wait for minutes, and one that asks for very long lists the other lists for some 15 s. Through
//!   a follower such a read fails after 14 s with `RPC call timed out`. A blocked read runs again
//!   ten times the length of its last run after that at the earliest, at most 1 s, so under steady
//!   writes it hears of a change that much later.
//!
//!   A read of all nodes, of the instances of a service, of checks, or of a node and its services
//!   waits for a change with the index alone if there are 1000 such rows or more, the checks of each
//!   instance among them. So do `KVS.ListKeys` and `Catalog.ListServices` if what they walk has
//!   64 KiB, however short the reply: each key under the prefix, or the name and tags of each
//!   instance, and 80 bytes for each, so some 800 of them. Only then is the list made and
//!   encoded, in one piece of long work, so neither a blocked read nor one that waits for a permit
//!   keeps it. A restore thus answers such a read from the state it brought, not with the old
//!   answer (`http-api.md` §3.4.3 run R). The other lists (KV entries, sessions, coordinates,
//!   queries) are made on the runtime's threads, but for KV entries, and each read that waits keeps
//!   8 to 16 bytes for each row: 100 000 entries and 1000 blocked reads of them take 0.8 to 1.6 GB.
//!   Their copies are made under a permit (ruling M5-Q43).
//! - **Restore limits and installs** (rulings M4c-Q51, Q53, Q117). The node's own snapshot pairs
//!   are read with no size or element limit, so a node always restarts; a pair whose files cannot
//!   be read ends the start with an error that names the file (M5-Q76; the way out is in
//!   `docs/operating.md`). A Raft install from
//!   the leader is unlimited only when peers are authenticated servers (TLS with
//!   `verify_server_hostname`); otherwise the install is held to the cluster-wide apply
//!   ceiling (16 GiB of `state.bin`, 2^28 elements, and a staging of at most 4 GiB), not to the
//!   node's own `limits.restore_*`, and its receive buffer to the archive's bound plus one
//!   staging, about 20 GiB. No snapshot is built of a state past the ceiling, so a follower that
//!   needs one waits until the state is back below it ("State size" below).
//!   A user's restore has two limits (ruling M5-Q91): `limits.restore_max_bytes` (1 GiB, at most
//!   `RESTORE_USER_MAX_BYTES`, 64 GiB) for the size of `state.bin` and for what its state
//!   takes in memory, and `limits.restore_max_elements` (2^26, at most the apply ceiling) for the work.
//!   A state can save as far more than the archive had: each service and check record of a node
//!   repeats the node's fields (its name, `NodeMeta`, `TaggedAddresses`), so a node with large
//!   fields and many checks grows with their product.
//!   So the proposer and every server's `Restore` apply also compute the exact size the
//!   restored state saves as, and refuse a restore above `APPLY_RESTORE_LIMITS` (ruling
//!   M4d-Q75); the same state gives the same answer on every server. The decode charges the
//!   names it copies into each check and service (and their indexes) to the same byte budget
//!   as `state.bin`, so a long node name with many checks is refused before it is copied
//!   (M4d-Q76). What the decode as a whole can take is under "Restore memory" below.
//! - **State size** (rulings M4d-Q75, Q77, Q79, Q80, Q100). The state has a size limit, so that a
//!   snapshot of it can always be built and restored: the apply ceiling of 16 GiB of `state.bin`,
//!   16 GiB of name copies when restored, and 2^28 elements. Records repeat their node's fields, some
//!   100 KiB at most for a node that a client registers (M5-Q72), so one with large `NodeMeta` and
//!   many checks gets there fast. Every server tracks the size and answers alike:
//!   - A cluster refuses growing writes at 12 GiB of `state.bin`, 3/4 of the ceiling (and so for
//!     name copies and elements), with `the cluster state has reached its size limit: delete data
//!     before writing more`; an agent's new services are refused then too. So is an update of the
//!     same length whose `ModifyIndex` takes more bytes than before (from 2^16 and 2^32 on), and a
//!     lock release that writes a longer value: release with the old value, or end the session.
//!   - The last quarter is for upkeep: checks that change, members that join and fail,
//!     coordinates and the autopilot configuration. Crafted upkeep entries can use it up, after
//!     which members can no longer be registered.
//!   - Deletes, deregistrations and the end of sessions always apply. A delete near the ceiling
//!     can exceed it by its tombstone until the reap. Freeing entries can take a state that is
//!     full to the ceiling up by at most a fifth more, with crafted service names, and once more by
//!     about the size of a restored archive that lacked its index records
//!     (`limits.restore_max_bytes`); above the ceiling only deletes, deregistrations and the end
//!     of sessions are accepted, no snapshot is built, and the log grows, by refused writes too,
//!     until the state is back below it.
//!
//!   Each server logs one ERROR (`state size limit reached, refusing writes`), and an INFO once the
//!   state is down to 7/8 of the write limit. unsu triggers snapshots itself (openraft's policy is
//!   off): every `raft_snapshot_threshold` entries each server captures its state, counts the size
//!   it saves as, and builds that capture if it fits the ceiling, so a write after the check cannot
//!   fail the build. A state over the ceiling, or a build that fails for another reason, such as a
//!   full disk, logs an ERROR (`snapshot not built`) per threshold of entries, keeps the pair before
//!   it, if there is one, and is tried again. Only when the failed pair's files cannot be removed (a
//!   file system remounted read-only), Raft stops on that server, without a halt reason, and the
//!   node has to exit ([`ServerNode::fatal`]). A user save (`0x05`) of a state over the ceiling
//!   fails.
//! - **Installs hold the archive in memory** (rulings M4d-Q75, Q101, M5-Q72, Q76). `state.bin` is
//!   never held whole: builds, sends and saves stream, and a start, an install and a restore decode
//!   record by record. A start needs what the running server takes and one record; an install needs
//!   that twice, for the old state and the new one (by the code, not measured), and a user's restore up to three times
//!   ("Restore memory" below). An archive from the leader or from
//!   a user is also held as it came, compressed. Records repeat their node's fields, up to about
//!   100 KiB for each service and check of a node, so some MB of small writes are enough for a
//!   `state.bin` at the size limit above; it costs disk and time. Measured with 1 GiB of memory:
//!   90 000 checks on such a node, 8.9 GiB of `state.bin` in an archive of 112 MiB, started in
//!   14.6 s and took 167 MiB. With 600 000 small checks a start took 993 MiB, as much as it kept.
//! - **Large request bodies hold listener budget** (rulings M4c-Q88, Q111). A body of at most
//!   4 KiB is released once decoded; a larger one, up to 4 MiB, stays charged to the `0x04`
//!   listener budget of 256 MiB until its call ends, for a blocking read its whole wait, up to
//!   637.5 s, and for a write until the write ends (M4c-Q110). 64 blocking reads with bodies
//!   near 4 MiB refuse every other `0x04` call on the port, followers' forwarded writes
//!   included, until one ends; Raft on `0x55` has its own budget. Released bodies and decoded
//!   requests are outside the budget: up to 4 MiB of released bodies per session of 1024
//!   streams.
//! - **Replies until written** (rulings M4c-Q112, M4d-Q7, Q40). Until kiyome-rpc has written
//!   it, a `0x04` reply keeps:
//!   - a forwarded blocking read: its reply-budget charge and its client IP's slot (of 512),
//!     with the reply's bytes charged to that IP;
//!   - a write, served here or forwarded: its client IP's write slot (of 64, 256 for a member);
//!   - any other reply (a read served here, a forwarded non-blocking read, `Status.*`): nothing
//!     beyond its bytes.
//!
//!   The server-wide bounds (1024 writes, 4096 detached reads and their body bytes) count
//!   running work only and are freed once the call is served. Each reply must be written within
//!   `limits.rpc_client_timeout` (60 s by default); one that is not is cut with a reset, and the
//!   session's other streams go on. The risk left: a client that does not read holds its own
//!   IP's slots, and up to 32 MiB of the follower's 256 MiB reply budget, for up to
//!   `limits.rpc_client_timeout` at a time, renewable; a forwarded blocking reply that would
//!   take its IP past 32 MiB is refused with `RPC reply: buffer budget exhausted`, and eight
//!   such IPs fill the budget, so every client's forwarded blocking reads on that follower fail
//!   meanwhile. The 32 MiB counts every reply from the leader's answer until it is written, so
//!   it also refuses clients that do read when more than 32 MiB of blocking replies are in
//!   flight to one IP at once: a busy agent whose watches wake together, or clients behind one
//!   NAT address (M4d-Q40); before M4d-Q40 such a burst was refused only past the 256 MiB. A
//!   non-reading client's replies also stay in memory, one per stream, held once plus a copy
//!   of up to 64 KiB: 1024
//!   streams per session (M4c-Q33) times `limits.rpc_max_conns_per_client` sessions per IP (100
//!   by default, 0 for no cap), and at most 8192 connections of strangers per server, beside which
//!   each Raft member has its own 100 (M5-Q87). A forwarded reply is at most 64 MiB (M4-Q4), 16 MiB
//!   for a blocking read (M4c-Q86); a read served here is as large as what it answers and holds no
//!   budget. Only an answer that repeats a node's data for each instance of a service, or that lists
//!   what one node has, has a limit, the same 64 MiB, so that a follower answers what the leader
//!   answers (M5-Q73, M8-Q10, M8-Q21): the others are in proportion to the state.
//! - **In-process calls** (rulings M5-Q2, Q3). [`Server::call`] takes the path of an RPC client and
//!   counts against the same write slots and forwarded blocking reads per IP, with these
//!   differences, which its caller must bound:
//!   - Nothing bounds the number of calls. On the RPC port the reads served here are bounded too, by
//!     1024 streams per session times `limits.rpc_max_conns_per_client` (M5-Q13). The HTTP API has
//!     at most one per connection, and bounds those (M5-Q39).
//!   - The request and the reply are each encoded and decoded once more. A large list takes up to
//!     about three times its size in memory while it is decoded.
//!   - What a reply holds until written (the row above) goes when the call returns. What the caller
//!     then holds counts against no IP, and against no budget here. The HTTP API has one of its own
//!     (M5-Q43).
//!   - The request holds no listener budget. One of 4 MiB less 64 KiB or more is refused at once,
//!     on the leader too ([`REQUEST_TOO_LARGE`], M5-Q50).
//!   - The RPC port ends its calls at [`Server::shutdown`] by closing its sessions; nothing ends a
//!     read served here, and a new read is still served or forwarded. The caller must stop calling
//!     and drop its calls.
//! - **Write slots** (rulings M4c-Q110 (amended), Q113). A server serves at most 64 writes at
//!   once per client IP, 256 for the IP of a Raft member, and 1024 in all; up to 256 more per
//!   IP wait, and a write past those is refused. Clients behind one NAT address share its 64
//!   slots and 256 waiters, and a follower's clients share its 256 member slots on the leader.
//!   A member is known only by the source IP of its connection, which must equal the IP of its
//!   advertised address, so a multi-homed server, or one behind NAT, is held to 64. A write
//!   whose wait for a slot, or for the writes before it, reaches the hold answers
//!   `No cluster leader`, also on a healthy cluster, and was not done. One that Raft has got by
//!   then answers `no commit within the propose timeout; the write may have been done` while its
//!   leader leads (ruling M16-Q17).
//! - **Large answers of transactions** (rulings M5-Q40, M5-Q64, M5-Q68, M5-Q71).
//!   - The results of a transaction, up to 32 MiB, are held while they wait for a permit for long
//!     work, in no budget. The HTTP API of each server runs at most 8 at once whose results can be
//!     large. The RPC port has no such limit before it gets a budget for its replies (M8): there
//!     only the write slots above bound them, 64 for a client IP and 1024 in all. Before the limit
//!     200 connections, each with an answer of 32 MiB, got a server with 8 GiB killed.
//!   - openraft holds the answers of all entries that it applies at once, up to 300. A server makes
//!     results only while a caller of its own waits, and then for every transaction after the end
//!     of the log as the oldest of these callers found it. So a server that starts, follows or
//!     catches up makes none, and neither does a new leader for what its log had before. A leader
//!     that falls behind can hold up to 32 MiB for each transaction that came meanwhile, also for
//!     those whose callers have given up.
//!   - One that finds no place in the HTTP API within the hold is a 503, and was not proposed.
//!   - A follower stops waiting 14 s after a call came (the hold and `propose_timeout`), also when
//!     the leader has applied the transaction and only the answer waits for its permit. The client
//!     then reads `RPC call timed out`, which does not say that it was applied.
//! - **Transactions that change nothing** (M5). Each server does all operations of a transaction,
//!   one after the other with everything else it applies, and drops them all if one fails. One with
//!   `delete-tree` of all keys and `get` of a missing one has some 600 bytes, is a 409 and changes
//!   nothing. With 1 000 000 keys it takes 0.5 s on each server; 20 at once took 10.6 s, in which
//!   the write of another client waited 4.2 s. Reads go on. Only the number of keys bounds it.
//! - **Forwarding queues** (rulings M4c-Q60, Q85). The session for forwarded calls holds at
//!   most 256 streams, and the 16 sessions for forwarded blocking reads 256 each; beyond that a
//!   forwarded call waits for a stream until its hold ends (ruling M8-Q28). Consul
//!   showed 201 calls in flight on one session (`rpc.md` §9.6). Only the blocking sessions have a reply budget
//!   (M4c-Q90): the session for other forwarded calls reads replies of up to 64 MiB (M4-Q4) on
//!   its 256 streams with none, so a follower can hold about 16 GiB of them in flight, up to
//!   twice that while they are read.
//! - **Restore disk** (ruling M4c-Q91). A user restore of S bytes is staged on every server
//!   (the file `staging` in the snapshot directory), a snapshot taken meanwhile keeps a copy
//!   beside its pair, and the log holds the parts: about 2 S to 3 S of disk per server. A
//!   server that runs out of disk while it stages or decodes halts (FSM-2), on that server
//!   only. So does one that cannot write a snapshot the leader sends; the log is not purged for
//!   it, so the server starts again once there is space (M4d-Q84).
//!   After each applied `Restore` every server builds a snapshot, and once that is on disk purges
//!   its log up to and with that entry (M5-Q94), whatever `raft_trailing_logs` says, and a
//!   start does not replay them. The leader proposes the next restore only when it has done so for
//!   the one before, or failed to, and at most 60 s later. So its log holds one or two restores,
//!   more only after such failures or waits. The log file seldom shrinks, but uses the space again.
//!   With 57 MiB restored 40 times without a pause it had at most 127 MiB, and the data directory
//!   at most 259 MiB. A follower that was away gets the snapshot. What is left:
//!   - A follower whose builds are slower than the leader's can have more restores in its log, as
//!     nobody waits for it. It purges all of them after its next build. With three servers and
//!     20 restores of the same archive the data directory of one had at most 323 MiB.
//!   - A build that fails, on a full disk say, is tried again only after the next restore or
//!     `raft_snapshot_threshold` entries (16 384), and none is built while the state is over the
//!     apply ceiling (M4d-Q77). The log is purged only after one succeeds. Until a snapshot covers
//!     the `Restore` entry, each start stages and decodes the restore again.
//!   - Parts whose `Restore` entry never came or was refused, and a restore whose server crashed
//!     between the snapshot and the purge, stay until the next restore, or until
//!     `raft_trailing_logs` plus `raft_snapshot_threshold` later entries (26 624, M4c-Q49) are
//!     in a snapshot. In the second case the start replays nothing.
//!
//!   A user save takes the size of its archive in the snapshot directory until it is sent, in a
//!   file without a name, and a pair that is replaced while it is sent keeps its disk until the
//!   send ends (M4d-Q101). Keep room for one more archive for each save that runs at the same
//!   time: the log is on the same disk as a rule, and a full one stops Raft on that server.
//! - **An install blocks Raft on its server** (rulings M4d-Q84, Q86). While a snapshot from the
//!   leader is decoded and written (seconds to minutes for a large state), and what was queued
//!   to the state machine before it is applied, openraft waits with the purge of the log: the
//!   server answers no votes, heartbeats or appends, its metrics stand still, and a shutdown
//!   waits too. It was behind the leader's log already, but it counts for no quorum meanwhile,
//!   and there is no deadline. A voter calls no election over it, however long it takes; if the
//!   leader died meanwhile, the voter refuses its vote to others for up to one
//!   `election_timeout_max` after the install (M4d-Q114). A server killed in between keeps its old
//!   pair and log and gets the snapshot again.
//! - **A lost snapshot pair can end a server** (ruling M4d-Q84). A server whose log is purged
//!   beyond the newest pair that loads refuses to start: the entries between are gone. The older
//!   pair helps only while the log reaches back to it, which it may not after a refused, failed
//!   or slow build, an install or a restore (M5-Q94). Each pair that did not load is logged with
//!   its error and kept, so a passing read error or a repaired file lets the server start again. Do
//!   not mix the files of two pairs, servers or backups: nothing binds a `.snap` to its `.json`, so
//!   a mixed pair can load, with a wrong state. Otherwise:
//!   - If it is one of several servers, start the others first: "no leader" often means only
//!     "not yet", and they may hold newer writes than any snapshot. Once they have a leader,
//!     remove the server (`operator raft remove-peer`), take `bootstrap` or
//!     `bootstrap_expect = 1` out of its config, move its data directory away and start it
//!     again, so that it joins. The removal comes first: emptied but still a member under its
//!     node ID, it could vote a second time in a term, and acknowledged writes can be lost (the
//!     point on the same node ID in "Group ID" below). With either key left in, it founds a group
//!     of its own and does not join.
//!   - Only if it is the only server, or the others can never elect a leader again, give the
//!     cluster up as a whole: stop every server, keep every data directory, start a new cluster
//!     on empty ones, with `bootstrap` or `bootstrap_expect` set (without either it gets no
//!     leader to restore through), and restore the newest snapshot. That may be a saved one or
//!     a `raft/snapshots/*.snap` file of any of the servers: those are Consul archives, and may
//!     be newer than the saved one. The writes after it are lost.
//!
//!   A server that has a snapshot but whose `raft.redb` holds no vote and no log (a deleted
//!   file) refuses to start in the same way (M4d-Q113), and the same steps lead out. So does one
//!   that has a group ID (`raft/group`) but no `raft.redb`, or, without `bootstrap = true`, one
//!   that holds nothing: under its old node ID it has forgotten its vote and the entries it had
//!   confirmed. Never remove a single file of `raft/`. Without a snapshot there is nothing to
//!   keep: once the server is removed from the cluster, remove `raft/` as a whole and start it.
//! - **A data directory put back from a copy** (ruling M4d-Q113). Never put a copy of a server's
//!   data directory (a file copy, a volume or VM snapshot) back while the cluster it belongs to
//!   runs. It rolls the vote and the log back, which no Raft survives, and unsu cannot see it:
//!   the copy looks like a healthy server and holds the cluster's own group ID. A server that
//!   was the only voter in the copy leads itself, acknowledges writes the cluster never sees,
//!   and can stop the live leader; another one can vote a second time in a term. Restore a
//!   snapshot, or start the server empty.
//! - **A crash right after a first install** (ruling M4d-Q96). A server that joins stores the
//!   group ID with the snapshot, or the entries, that make it a member. If it had the same node
//!   ID in the cluster before (`node_id` is set) and is killed after those are on disk and before
//!   `raft/group` is, it is a voter there and knows no ID, so it refuses a leader that joined
//!   later (ERROR `Raft connection refused: this voter knows no Raft group ID`) until a server
//!   that it knows as a member leads. The same holds when `raft/group` could not be written
//!   (ERROR `Raft group ID not stored`) and the server restarts. Empty its data directory again;
//!   a new `node_id` alone refuses the start, as the data belongs to the old one (M4d-Q104). Until
//!   a voter without an ID has applied its committed log, which can hold the ID, it stays exposed
//!   to frames of another group that name a member it knows or carry no ID; a server that is no
//!   voter serves only its leader in that time.
//! - **A missing `node-id` file** (ruling M4d-Q104). A configured `node_id` is then believed, also
//!   beside Raft data, and written to a new file with a WARN, as nothing tells whether the data
//!   belongs to it. With a wrong one the server is not the member that its log and the other
//!   servers know, and a lone one never leads: correct the ID in `node_id` and in the file.
//! - **Group ID** (rulings M4d-Q88, Q94 to Q98). A random ID names each Raft group, in front of
//!   every Raft frame and in the LAN tag [`GROUP_TAG`], so a server that founds a group of its own
//!   beside a live cluster (an empty data directory with `bootstrap = true` or
//!   `bootstrap_expect = 1`) neither takes that cluster over nor joins it: the leader logs `server
//!   belongs to another Raft group, not adding it`, turns the `serfHealth` of its name critical,
//!   and dead-server cleanup removes the Raft entry it stands in for. What is left:
//!   - It is no authentication: a host that reads the gossip knows it, and one that reaches only
//!     port 8300 needs none. A Raft frame with 16 zeros for the ID is served if it names the node
//!     ID of a member, and `Operator.RaftGetConfiguration` lists those. Such a host can also give a
//!     server that joins an ID of its choice, for good: its own cluster then refuses that server
//!     until its data directory is emptied, and new servers with `bootstrap_expect` do not form a
//!     group while it is there. TLS with `verify_server_hostname` is the defence.
//!   - The tag has to last for 5 s before it costs a server anything but a delay of its promotion,
//!     so a stale or forged one that is refuted at once does no harm. Without `encrypt`, a host
//!     that forges the tag of a live server again and again turns its `serfHealth` critical and
//!     makes it count as failing, so that cleanup can remove it, within the bounds of "Forged
//!     failures and dead-server cleanup" above. A forged failure of a voter together with a forged
//!     member at its address does so at once: the voter's good poll answers are dropped, and
//!     cleanup can remove it, if a quorum is left. For as long as such answers are dropped, cleanup
//!     can also refuse to remove a dead voter.
//!   - Cleanup forces a dead server out of the LAN pool only if it shows the leader's own ID, since
//!     the pool is shared and a leave takes a server out of its group. Any other one (it had no ID
//!     yet or had lost it, or the leader has none) loses only its Raft entry: it stays `failed`,
//!     and its catalog node critical, until it is reaped.
//!   - A dead voter's Raft entry, such as the one a stray stands in for, stays with
//!     `cleanup_dead_servers` off, with `min_quorum` at the cluster size, in a group of two voters,
//!     and while a Go server at its address answers the polls; also after the stray has left.
//!     Remove it with `operator raft remove-peer`, but not in a group of two voters: the removal
//!     needs both, so it never commits and stays pending. There nothing can be removed until the
//!     dead voter is back with its data.
//!   - The stray server still leads its own empty state in the same pool: it answers clients that
//!     ask it, and what they write there is not in the cluster. It takes nothing that another
//!     server forwards, as that names its group and its leader (M4d-Q118): followers that still
//!     name the rebuilt server as their leader answer `No cluster leader` until another one leads.
//!     Two still forward to a stray: a follower that has lost its own ID, to one under the
//!     leader's old node ID, and a server that met only the stray (last point of this list).
//!     The way out: first remove it from Raft (`operator raft remove-peer` on the live cluster, if
//!     that lists it), then take either key out of the config, empty the data directory and start
//!     it again. That deletes `node-id` too, so it comes back with a new node ID, unless `node_id`
//!     is configured.
//!   - For the gossip round after a group forms, others can still see its servers without the tag,
//!     so a stray leader that starts in it can add one to its own Raft (M4d-Q117). A server that
//!     knows its ID refuses the stray's frames and is never promoted there; the stray's own cleanup
//!     drops it again, or keeps it with `cleanup_dead_servers` off.
//!   - The ID protects a server only while that server knows it. A voter without one serves a stray
//!     that has the node ID of a member it knows, and through its answers the live leader can be
//!     deposed; a stray that has added the live leader serves that leader once it has lost its ID.
//!   - A joining server without an ID that follows one leader closes the connections of a leader
//!     with a lower vote, and tells it nothing (M4d-Q96). If the leader it follows was a stray's
//!     that is gone, it stays out until the live cluster's term is higher, or until its data
//!     directory is emptied.
//!   - The same node ID on an empty data directory *without* `bootstrap` joins again: the leader
//!     refills it, also one that ran on meanwhile (M4d-Q120). Only a WARN of openraft on that
//!     leader, `follower log is reverted`, tells of it, and nothing does if a new one leads by
//!     then, or if the leader has purged its log past what the server held, as it then sends the
//!     snapshot at once. Still give a rebuilt server a new node ID, or remove it from Raft before
//!     it starts again. It has forgotten its vote, so it can vote twice in a term. It has also
//!     forgotten the entries it had confirmed: if the leader dies before the refill, the others can
//!     elect a server that lacks acknowledged writes. With six voters or more, if that server dies
//!     again before its refill and just a majority is left, nothing is committed until a missing
//!     voter returns or another leader is elected.
//!   - A group formed by `bootstrap_expect` has no ID until its first leader's entry is applied,
//!     which needs only a quorum.
//!   - A leader that lost its `raft/group` file leads without an ID, and adds no server that has
//!     one, until another server leads (M4d-Q95); it logs an ERROR every 60 s. A restart of it
//!     alone may not help, as it can lead on. It cannot tell a stray under an old node ID from the
//!     server that had it, and keeps that one's entry and its passing `serfHealth`. Transfer the
//!     leadership: until then every server that has the ID answers its clients
//!     `No cluster leader`, as the leader takes no call that such a one forwards (M4d-Q118),
//!     only the transfer; stale reads and the leader's own clients are served. If transfers never
//!     reach a server that has the ID, stop those that have none until one that has it leads. The
//!     servers it does not add are in the catalog all the same. If
//!     no log proves that the group had none, it names the group anew only after every member was
//!     seen alive without an ID for 30 s, so a member that stays away, or without `encrypt` a
//!     forged one, holds that up. Its servers announce that they are in a group, so no other leader
//!     adds them. After a new name, a server that still holds the old ID (one that was removed
//!     before the 30 s began, or that replays its log for longer) is refused until it is wiped.
//!   - A leader without an ID that removes itself from the voters while a stray's frame waits at
//!     it can serve that frame.
//!   - A server without an ID that is no voter, a new one or one that starts empty, follows a leader
//!     only while the alive servers in its LAN pool are all of that leader's group (M4d-Q119); a
//!     group that has no ID yet or lost it may have one other beside it. While a stray is there it
//!     closes the Raft connections, answers its clients `No cluster leader`, and logs an ERROR,
//!     `this server joins no Raft group`, that lists the servers of each group. It cannot tell
//!     which group is the stray's, and nor does the number of servers. Look at the data: read a key
//!     that was written before the trouble began and that no client writes again, with `stale`, at
//!     every server of each group. The stray takes writes too, so a key in use proves nothing, and
//!     a server that has just joined may not have the data yet. The logs help: a server that founded
//!     a group says `new Raft group` with the ID (`bootstrap = true` or `bootstrap_expect = 1`), and
//!     those that formed one together say `Found expected number of peers, attempting bootstrap`
//!     (`bootstrap_expect` of 2 and more). The stray's is usually the later one, but not if clocks
//!     differ, or if an old server of a cluster that was given up came back. Stop every server
//!     listed with the stray's group, not only its founder: those that joined it keep it alive.
//!     Empty no data directory before you know which group has the data. Then the held server
//!     joins by itself. If it does not and logs `follows another leader with a higher vote`, it
//!     followed the stray before (the point on M4d-Q96 above): empty its data directory, and that
//!     of no other held server. The ERROR lists the servers of the moment it was logged. To see the
//!     present ones, restart a server that stays held: it has nothing to lose, and it logs them
//!     anew. A stray that crashed holds up nobody once it is `failed`. If the
//!     ERROR says that no server is of the leader's group, there is no stray to stop: the server
//!     has not joined that leader's LAN pool.
//!   - Without `encrypt`, a forged tag does the same as a stray: no new server joins for as long as
//!     it is there, so a dead voter is not replaced either. A server that stays without an ID for
//!     long, and shows zeros, holds up new servers too.
//!   - A cluster whose quorum needs the vote of such a server has none while the stray, or without
//!     `encrypt` a forged tag, is there (M4d-Q119): a group that has just formed, when the stray
//!     took the place of one of its servers before all had its log, and a cluster that had a voter
//!     rebuilt empty while another voter is the stray, or is down. All its servers then answer `No
//!     cluster leader` and commit nothing; the ERROR above is on the server that started empty.
//!     Stop the stray's servers: the others then elect a leader, and none needs a restart.
//!   - **A `retry_join` that names only the founder loses writes when the founder is rebuilt.** A
//!     server that joins goes by what it sees. If it has met only the stray, as its `retry_join`
//!     names no other server or the next one does not answer within a second, or if it sees the
//!     cluster's servers as failed, it takes the stray's ID, for good. It then acknowledges its
//!     clients' writes, and they are not in the cluster. This is the usual configuration: a
//!     founder that comes back empty with `bootstrap = true` was alone in its pool for 14 to 44 s
//!     (measured in simulation), until the others' gossip found it again, and a server that starts
//!     in that time and knows only the founder joins the new group. So name several servers in
//!     every `retry_join`, take `bootstrap` out of the configuration once the cluster stands, and
//!     never start a rebuilt server with it. The way out: once the stray is gone, stop the server
//!     that joined it, empty its data directory and start it again.
//! - **Restore memory** (rulings M4c-Q91, Q115). A `Restore` entry decodes the staging (up to 4
//!   GiB) from its file, up to 16 GiB of `state.bin`, on every server. The decode may add up to
//!   16 GiB of copied node names (M4d-Q76). What the records take decoded, with a
//!   fixed charge for each object in the store's maps, is held to `limits.restore_max_bytes` of
//!   the server that proposes the restore (M5-Q91), as a one-byte `{}` can become a few hundred
//!   bytes. What the allocator adds and keeps is not counted: one decode took 0.8 to 2.2 times the
//!   limit in what was measured, the most with millions of tags of one letter. A crafted archive of
//!   68 KiB, one service with 36 million tags, took a server to 2.0 GiB at the defaults and, sent
//!   again over its own state, to 3.9 GiB. Neither the archive nor `state.bin` is held in memory
//!   (M5-Q76), but the server that a user asks holds the archive as it came. That server also
//!   decodes twice, for its check and for the apply. All decodes of a server, an install's too, run
//!   on one lasting thread (M5-Q95), as glibc gives memory that was freed to the same thread again
//!   but rarely to another. So the process does not grow with the number of restores: with 12 in a
//!   row it stayed at 3.9 GiB from the second on for the crafted archive, and at 2.0 to 3.0 GiB for
//!   600 000 small checks (1.0 GiB of state). A save copies no object for the same reason. With a
//!   new thread for each decode a server of 8 GiB was killed at the 8th. A restore needs two to
//!   three times its state on every server, as the old one stays until the new one is in place. Up
//!   to four versions of the state exist at once (M4d-Q80): the current one, one a build writes,
//!   one captured for the next build, and one being checked. They share what has not changed
//!   between them, which after a user restore is nothing. A captured one can stay while the state
//!   is over the ceiling, and its open staging then keeps up to 4 GiB of disk. The leader also
//!   holds the user's archive until its last part is proposed, and a relaying follower until it has
//!   sent it on. A server with less memory than the archive needs is killed by the OOM killer: the
//!   leader in its check, before anything is proposed, the others in the apply. Those are killed
//!   again at each start, which applies the entry again, until they have more memory (ruling
//!   M8-Q6); the operator can lower `limits.restore_max_bytes` on every server that can lead.
//!   Without verified TLS, any host that reaches port 8300 can send a follower an install of
//!   about 20 GiB (the archive's bound of 16 GiB and 3 MiB, plus a staging of 4 GiB; ruling
//!   M4c-Q117), which it buffers in memory: the unauthenticated Raft of M4c-Q48 is the cause, and
//!   TLS with `verify_server_hostname` the defence.
//! - **One snapshot operation per server** (rulings M4c-Q37, Q102). A `0x05` client that keeps
//!   its connection open holds the server's one snapshot slot, sending a byte at least every
//!   `limits.rpc_client_timeout`, so other saves and restores there are refused meanwhile. So does
//!   the caller of [`Server::save_snapshot`] or [`Server::restore_snapshot`].
//!   `0x05` headers of up to 4 MiB being read share the `0x04` listener budget, so many large
//!   headers at once can refuse `0x04` calls until they are read. The header is read in 1 KiB
//!   chunks (ruling M4c-Q119), so up to 1 KiB of an archive is read with it: a refused archive
//!   that fits there closes with a FIN, not the reset Consul's does. A restore keeps the slot
//!   until its apply ends, past the deadline of its answer (ruling M4c-Q123), so a leader that
//!   loses quorum while a `Restore` entry is pending refuses every save and restore until the
//!   entry is applied or truncated or the server restarts. A restore that waits for the snapshot of the one before (M5-Q94) keeps it for
//!   up to 60 s longer. A caller of [`Server::restore_snapshot`] that goes away ends that wait; a
//!   client on port 8300 cannot be seen to go.
//! - **Gossip drives Raft membership** (rulings M4d-Q20, Q36, Q43, Q44, Q47; WIRE-006). The
//!   leader adds every LAN member that claims to be an unsu server (`role=consul`, the local
//!   `dc`, an `unsu` tag, a free node ID, a `port` and no other Raft group) as a learner,
//!   dials the address the member advertises and replicates the whole state to it: KV, sessions
//!   and the Connect CA private key. Without `encrypt`, any host that reaches port 8301 can make
//!   that claim.
//!   Learners are not capped, and a member that leaves and joins again costs two membership
//!   changes each time, for which an operator's `RaftRemovePeer` waits up to 5 s; then it answers
//!   that a change is in progress. The WIRE-005 refusal below trusts the `unsu` tag, which a crafted member sets
//!   as it likes. A Raft removal on leave is bound to the live member that holds the node ID at
//!   the entry's address (M4d-Q43). Gossip moves only a learner, in place, and only for the
//!   member this leader added it for or first saw at its address this term (M4d-Q44); it never
//!   moves a voter, nor removes one because its address changed (the next row).
//! - **A server at a new address** (rulings M4d-Q44, Q124). The Raft configuration holds the
//!   address of each server, and the others reach it only there. A server that starts at another
//!   one than that logs an ERROR with both. Move one server at a time, while all others are up,
//!   and wait until it is a voter again: until then it counts as down. That heals only if the
//!   others are a quorum without it. In a cluster of two they are not: after one write that the
//!   leader could not replicate, no server can win an election, without end. There, let the server
//!   leave first (`leave_on_terminate = true`), then start it at the new address.
//!   - A follower hears nobody, and the leader does not move its entry. Dead-server cleanup removes
//!     that, then the server is added as a learner and promoted after the stabilisation time. With
//!     cleanup off, or refused for `min_quorum`, it takes `operator raft remove-peer`. Meanwhile
//!     its own clients find no leader. Measured under load at the default timings, when it still
//!     called elections (before ruling M8-Q27): 60 to 100 s until it is a voter again, and 32 to
//!     56 s without a leader for its clients. If the leader is lost then, it can win the election,
//!     and is the leader below.
//!   - The leader corrects its own entry as soon as it leads, also a lone server, and one that
//!     starts so quickly that nobody was elected meanwhile. If the entry of another server has the
//!     new address, that one goes first, by cleanup or by hand; until then every call that the
//!     others forward to the leader fails, and it logs a WARN.
//!   - If so many servers move at once that no candidate reaches a quorum at the old addresses, as
//!     when all do, there is no leader, without end. Nothing is lost: start them at the old
//!     addresses, then move one at a time. In a cluster of three with the third one down, the
//!     election of a moved server can fail for good too; then the third has to come back.
//! - **A forged leave removes a live voter** (ruling M4d-Q47; `gossip.md` §10.6). A leave does
//!   remove a voter, and without `encrypt` any host can forge one for a live server, as in
//!   Consul: the leader removes it from Raft at once. The server refutes the leave and comes
//!   back as a learner, which autopilot promotes once it is healthy and stable for
//!   `ServerStabilizationTime` (ruling M4d-Q56), so each forged leave costs one voter
//!   seat for that long; repeated faster than that, it leaves the leader the only voter. This
//!   path has none of cleanup's guards (M4d-Q83): a forged leave of a live voter while another
//!   voter is dead can leave voters that are no quorum, and writes then stop until the dead one
//!   is back. The leave also frees the server's node ID (M4d-Q41), and so does a failure
//!   (M4d-Q112, "A node ID on two members" above): until the server's refutation arrives, a
//!   crafted member under another name can take that ID, after which the refutation is refused,
//!   the real server drops out of the pool, and after a leave the crafted member is added as the
//!   learner for that ID. Gossip frees a dead server's name after 30 s (`gossip.md` §10.6), so a
//!   host that then takes that name and node ID can claim the dead server's learner entry, or be
//!   added as a learner; it gets no voter seat at once, only through the promotion of the row on
//!   crafted servers above. Also with `encrypt`, node names must be unique: a server that runs
//!   under the name of a live voter and leaves can turn that voter to `left`, and so remove it.
//! - **Crafted servers at bootstrap** (`server.md` §3; rulings M4d-Q24, Q45, Q46, Q47). Before
//!   bootstrap, `bootstrap_expect` counts every LAN member that makes the claim above toward
//!   `expect`, and makes it a **voter** when the cluster is initialised, if it answers
//!   `Status.Peers` with `[]`. Without `encrypt`, such members can make quorum unreachable or
//!   take a voter majority. They can also stall bootstrap: a `bootstrap` tag, a conflicting
//!   `expect`, or a node ID or address that aliases another server's or this server's own RPC
//!   address each end the whole attempt, not only the member's part in it, and the attempt is
//!   tried again only on the next join of a valid unsu server, not when the member leaves; a
//!   non-empty `Status.Peers` answer ends bootstrap mode for good; a member that announces a Raft
//!   group holds it up for as long as it is there (M4d-Q97); and a member that never answers
//!   `Status.Peers` ends every sweep. Do not start new servers with `bootstrap_expect` beside a
//!   cluster that has no leader: if its last server does not answer on its RPC port, or is gone
//!   before the last new one starts, the new ones form a second group once it has failed. That
//!   group is empty, and clients will use it: keys are missing, and locks are granted again. Each
//!   crafted join makes every server dial the address the member chooses (at most 4 calls per
//!   server and sweep), and after a sweep a member did not answer the dials repeat every
//!   `retry_interval` with no new join. A member that announces a Raft group is asked at every
//!   `retry_interval` as well, also when it answers `[]` and while fewer than `expect` servers are
//!   there. A reply is read only up to 64 KiB and 256 elements.
//! - **Plaintext gossip writes the catalog** (ruling M4d-Q47; `server.md` §5, §6.4). Without
//!   `encrypt`, gossip is unauthenticated and, as in Consul, the catalog follows it: any host that
//!   reaches port 8301 can join under the name of any catalog node, one registered through
//!   `Catalog.Register` included, and the leader overwrites that node's `Address`, so services on
//!   it without an address of their own resolve to that host; its leave deregisters the node with
//!   all its services. A forged leave of any live member, client or server, likewise deregisters
//!   that member's node, its services and its sessions. A forged failure of any member turns that
//!   member's `serfHealth` critical, which invalidates the sessions that use the check, by default
//!   every session on the node, and releases their locks, even when the member refutes it at once.
//!   These writes bypass the `verify_incoming` defence of the rows above (M4c-Q75, Q121).
//!
//!   The defence against the four rows above is `encrypt` with `encrypt_verify_incoming`,
//!   plus TLS with `verify_incoming`, `verify_outgoing` and `verify_server_hostname`, so a
//!   learner that is not a server cannot take the Raft stream.
//! - **Start exactly `bootstrap_expect` servers** (`server.md` §3; ruling M4d-Q24). Each server
//!   initialises Raft with every server it knows. When more than `bootstrap_expect` start
//!   together, two of them can count different sets and initialise different voter maps, which
//!   openraft does not merge: the cluster splits. Add further servers once a leader exists.
//! - **Mixed LAN pools** (rulings M4d-Q10, Q36; WIRE-005). An unsu server never adds a genuine
//!   Go (Consul) server, a member without the `unsu` tag, to its Raft configuration: it logs the
//!   WIRE-005 reason once per member and leadership term. A crafted member that sets the tag is
//!   the risk above, not this one. A Go leader, though, adds a joining unsu server as a
//!   non-voter at once; its Raft replication to it fails, and the Go cluster's autopilot health
//!   answers 429 until the unsu server leaves. When that server leads a group of its own, its
//!   `consul:new-leader` event reaches the Go pool with the pool state, and the Go servers log
//!   `New leader elected` with its name although their Raft leader has not changed. unsu cannot
//!   keep itself out of a Go Raft group: keep unsu and Go servers in separate LAN pools.
//! - **Announced gRPC ports without a listener** (`gossip.md` §4). The gossip tags name
//!   `ports.grpc_tls` (8503 by default) and `ports.grpc` as Consul's do, but nothing listens there
//!   yet, so whoever reads the tags and dials those ports is refused.
//! - **Dropped member events** (ruling M4d-Q15). Past 256 queued events ([`EVENT_BUFFER`]),
//!   events are dropped, as Consul's full channel drops them. The catalog can then be stale for
//!   up to 60 s, until the next full reconcile.
//! - **Default reads on an isolated leader** (rulings M4c-Q59, M5-Q38, Q41). It answers them from
//!   its own state until a quorum has not answered for openraft's lease, `raft_multiplier` × 2 s;
//!   no other server can lead before that. Then it answers as a server without a leader does. If
//!   the followers of a healthy leader all stall for that long, its calls are held too. A blocked
//!   read is asked for this again when its wait ends: it then goes to the new leader, with the
//!   rest of its wait, or fails after the hold. While a leadership transfer or a leave pauses its
//!   heartbeats, the lease is not asked: a leader cut off in that time answers from its own state
//!   until the pause ends, `raft_multiplier` × 6 s at most.
//! - **Bounded stale reads beside an isolated leader** (ruling M5-Q38). With four or more servers,
//!   a follower on its side still gets its heartbeats. A stale read there says that a leader is
//!   known and was heard just now, so it passes every `max_stale` until that leader steps down
//!   (next item), though the majority has moved on. Its default reads go to that leader, which refuses
//!   them.
//! - **An isolated leader keeps its subsystems** (ruling M4d-Q16) until it steps down, after 3
//!   election timeouts without the answer of a quorum (ruling M8-Q27), or hears a higher term. Its proposals and membership changes end at `propose_timeout` (M4c-Q30) and change
//!   nothing, and its dead-server cleanup, which sees every other server failed, removes
//!   nothing: it first asks a quorum to confirm the leadership.

// The unit tests share the integration tests' turmoil harness, which names this crate.
#[cfg(test)]
extern crate self as unsu_server;

mod autopilot;
mod bootstrap;
mod call;
mod catch_up;
mod conns;
mod coordinates;
mod endpoints;
mod forward;
mod gossip;
mod gossip_view;
mod group;
mod grpc_conn;
mod health;
mod join;
mod keyring;
mod leader;
mod listen;
mod node;
mod offload;
mod propose;
pub mod raft;
mod rare;
mod reconcile;
mod restore;
mod server;
mod session_ttl;
mod snapshot_conn;
mod snapshots;
mod subscribe;
#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod support;
mod tombstone_gc;
mod unread;
mod view;

/// Whether the command line takes `text`, the 500 of a write, for one that may have been done.
#[cfg(test)]
fn may_have_been_done(text: &str) -> bool {
    let body = text.to_owned();
    unsu_api::Error::Status {
        code: 500,
        body,
        index: None,
    }
    .may_have_been_done()
}

pub use call::{REQUEST_TOO_LARGE, RawReply, TOO_MANY_VALUES, request_body};
pub use conns::{Conn, Conns, Full};
pub use coordinates::send_own;
pub use endpoints::{
    EVALUATOR, NAME_MAX, TEXT_MAX, USER_EVENT, autopilot_defaults, check_service, chosen,
    fill_service, least_wait, longest_wait, short, wait_time,
};
pub use forward::{BLOCKING_REPLY_BUDGET, Forward, forwarder};
pub use gossip::{
    BUILD_VERSION, EVENT_BUFFER, GROUP_TAG, GossipEvent, GossipOptions, LOG_TAG, MemberView,
    Membership, SERVER_ROLE, UNSU_TAG, gossip_options, lan_timings, serf_timings, server_tags,
    wan_timings,
};
pub use gossip_view::{Gossip, Own, agent_member, filtered};
pub use grpc_conn::{RPC_GRPC, transfer_over};
pub use node::{
    GossipSockets, NodeOptions, SHUTDOWN_GRACE, ServerNode, check_retry_join, report,
    start_retry_join,
};
pub use offload::{LARGE, Permit, has_place, place, places, with_places};
pub use propose::ProposeError;
pub use rare::Rare;
pub use reconcile::tagged_addresses;
pub use restore::RestoreError;
pub use server::{
    Bootstrap, Identity, MembershipError, Server, ServerOptions, StartError, private_dir,
    start_warnings,
};
pub use snapshot_conn::{Archive, SNAPSHOT_BYTE, SnapshotSlot, Snapshots};
pub use subscribe::StreamLimits;
pub use view::Subscriptions;
