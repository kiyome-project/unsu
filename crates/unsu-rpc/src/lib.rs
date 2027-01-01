//! Consul RPC port; see `docs/spec/03-architecture.md` section 2.
//!
//! - [`table`]: Consul's dispatch table for port 8300 and the unsu Raft byte (ADR-0015).
//! - [`raft`]: the unsu Raft stream on `0x55`: the dialler and the peer check.
//! - [`router`]: the RPC-layer method parsing and errors (`rpc.md` §9.2), and [`Endpoints`].
//! - [`decode`]: request body decoding (ruling M4c-Q21).
//! - [`request`]: typed requests, reply encoding and endpoint error texts (ruling M4c-Q55).
//! - [`subscribe`]: the messages of `Subscribe` (`agent.md` §11.1).
//! - [`target`]: whom a forwarded call is for (ruling M4d-Q118).
//! - [`status`]: the `Status.Leader` and `Status.Peers` replies (`rpc.md` §9.3).

pub mod decode;
pub mod raft;
pub mod request;
pub mod router;
pub mod status;
pub mod subscribe;
pub mod table;
pub mod target;

pub use decode::{BODY_MAX_DEPTH, BODY_MAX_ELEMENTS, BODY_MAX_STRUCTS, decode_body};
pub use raft::{GROUP_LEN, Group, RaftConnector, authorize_server_conn, group_hex, group_id};
pub use request::{
    Elect, EmptyRequest, FORWARDED, FULL, FULL_FOR_ADDRESS, FULL_OF_BYTES, GATES_NEED_ALL,
    KEYRING_BUSY, KEYRING_SILENT, Keyring, LEADER_LOST, LEAVING, NO_COMMIT, NO_LEADER, NO_PATH,
    NO_ROOM, NO_SERVERS, ReadOptions, Request, SNAPSHOT_HEADER_MAX, SNAPSHOT_READ_FAILED,
    STALE_RESTORE, STOPPED, TIMED_OUT, UNKNOWN_GATE, decode_request, encode_reply,
};
pub use router::{
    Class, Endpoints, LISTENER_BUDGET, Method, RELEASE_BODY_MAX, RpcRouter, parse_method,
    session_config,
};
pub use status::{status_leader_reply, status_peers_reply};
pub use table::{
    FORWARDED_SNAPSHOT_BYTE, GO_RAFT_REASON_0X01, GO_RAFT_REASON_0X09,
    GO_RAFT_REASON_ALPN_FORWARDING, GO_RAFT_REASON_ALPN_RAFT, RAFT_BYTE, Route, dispatch_table,
};
pub use target::{TARGET_LEN, Target};
