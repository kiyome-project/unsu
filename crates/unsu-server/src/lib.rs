//! Server leader loops and endpoints; see `docs/spec/03-architecture.md` section 2.
//!
//! - [`Server`]: the Raft node over the state machine, the RPC port and the propose lane.
//! - [`raft`]: the state machine, the log entry and the frame limits.
//!
//! # Accepted risks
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
//! - **Unauthenticated RPC data access** (ruling M4c-Q75). Phase 1 has no ACLs (M4-Q11): any
//!   host that reaches port 8300 can read and write KV entries, sessions and transactions over
//!   `0x04`. A config that turns ACLs on (`acl.enabled`, or an `acl.default_policy` other than
//!   `allow`) refuses start rather than run open. `verify_incoming` and network ACLs are the defence.
//! - **Restore limits and installs** (rulings M4c-Q51, M4c-Q53). The node's own snapshot pairs
//!   are read with no size or element limit, so a node always restarts. A Raft install from
//!   the leader is unlimited only when peers are authenticated servers (TLS with
//!   `verify_server_hostname`); otherwise the install and its receive buffer are held to
//!   `limits.restore_max_bytes` and `limits.restore_max_elements`. A cluster without verified
//!   TLS whose state exceeds those limits must raise them to catch up its followers: a refused
//!   install halts the follower (M4c-Q26).

mod endpoints;
mod forward;
mod listen;
mod propose;
pub mod raft;
mod server;

pub use propose::ProposeError;
pub use server::{Bootstrap, Server, ServerOptions, StartError};
