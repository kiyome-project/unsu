//! Typed requests: each method's body decoded once into its `rpc.md` §5.1 request struct
//! (ruling M4c-Q55), the reply encoding and the endpoint error texts of §9.2–§9.4.

use std::fmt;

use kiyome_codec::Options;
use kiyome_rpc::{ErrorReply, Reply};
use serde::{Deserialize, Serialize};
use unsu_structs::{
    AutopilotSetConfigRequest, ChecksInStateRequest, CoordinateUpdateRequest, DCSpecificRequest,
    DatacentersRequest, DeregisterRequest, EventFireRequest, FeatureGateGetRequest,
    FeatureGateSetRequest, KVSRequest, KeyListRequest, KeyRequest, KeyringRequest,
    NodeSpecificRequest, PreparedQueryExecuteRequest, PreparedQueryRequest,
    PreparedQuerySpecificRequest, RaftRemovePeerRequest, RegisterRequest, ServiceSpecificRequest,
    SessionRequest, SessionSpecificRequest, TxnReadRequest, TxnRequest, UsageRequest,
};

use crate::decode::decode_body;
use crate::router::Method;

/// `rpc.md` §9.2: the endpoint error for an unknown `Datacenter`.
pub const NO_PATH: &str = "No path to datacenter";
/// `agent-operations.md` §11.2: the error for a feature gate that nobody knows, before its name in
/// quotes.
pub const UNKNOWN_GATE: &str = "unknown feature gate ";
/// Why a leader sets no feature gate: an older server skips the entry, and then has another state for
/// good (ruling M13-Q16).
// unsu text
pub const GATES_NEED_ALL: &str = "no feature gate can be set now: not every server of this datacenter is known to be able to apply it; update all servers first, and remove those that do not come back with force-leave";
/// Why a server takes no keyring operation: one runs, and as many wait as may.
// unsu text
pub const KEYRING_BUSY: &str = "unsu: too many keyring operations at once; try again";
/// In the `Messages` of a keyring operation: this node did not answer in time (ruling M13-Q6).
// unsu text
pub const KEYRING_SILENT: &str = "unsu: no answer";
/// `rpc.md` §9.3: the endpoint error after the hold without a leader.
pub const NO_LEADER: &str = "No cluster leader";
/// What a leader answers a write that it gave to Raft and that was not done within the hold.
/// [`NO_LEADER`] is for one that it did not get to, and for any other server (ruling M16-Q17).
// unsu text
pub const NO_COMMIT: &str = "no commit within the propose timeout; the write may have been done";
/// `agent.md` §7.1: what a client agent that knows no server answers.
pub const NO_SERVERS: &str = "No known Consul servers";
/// What a leader that hands over, for a leave or not, answers a call that a follower forwarded: not
/// taken, nothing applied. The follower holds the call and does not pass the text on (rulings
/// M4d-Q107, M8-Q20). [`NO_LEADER`] does not say that: a write whose leader lost its place may still
/// apply.
// unsu text
pub const LEAVING: &str = "No cluster leader: the server asked hands over";
/// What a server that stops answers a call that is under way.
// unsu text
pub const STOPPED: &str = "server stopped";
/// What a follower puts before why the connection to its leader broke under a call: nothing that the
/// leader said (ruling M12-Q20).
// unsu text
pub const LEADER_LOST: &str = "the way to the leader broke: ";
/// The leader gave no answer in time.
// unsu text
pub const TIMED_OUT: &str = "RPC call timed out";
/// What a follower answers a read that it has no room for at the moment (ruling M12-Q20): the reply of
/// the leader does not fit beside the others.
// unsu text, as the next three
pub const NO_ROOM: &str = "RPC reply: buffer budget exhausted";
/// As [`NO_ROOM`]: the blocking queries of this address are too many.
pub const FULL_FOR_ADDRESS: &str = "more than 512 blocking queries forwarded for this address";
/// As [`NO_ROOM`]: those of all addresses are.
pub const FULL: &str = "more than 4096 blocking queries forwarded by this server";
/// As [`NO_ROOM`]: they take too many bytes.
pub const FULL_OF_BYTES: &str =
    "more than 67108864 bytes of blocking queries forwarded by this server";
/// `rpc.md` §9.4: the prefix a follower puts on the leader's error, once.
pub const FORWARDED: &str = "rpc error making call: ";
/// The largest `0x05` request header read: Consul answered headers up to exactly 4 MiB
/// (`rpc.md` §9.11). A larger one closes the connection without a reply.
// ruling: M4c-Q37
pub const SNAPSHOT_HEADER_MAX: usize = 4 << 20;
/// `rpc.md` §9.11: the `0x05` reply to a restore with `AllowStale`.
pub const STALE_RESTORE: &str = "stale not allowed for restore";
/// `rpc.md` §9.7: the prefix of a `0x05` restore whose archive does not read.
pub const SNAPSHOT_READ_FAILED: &str = "failed to read snapshot file: ";

/// The request of `Coordinate.ListDatacenters`: an empty map `80` (`rpc.md` §5.1); any keys
/// are ignored.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EmptyRequest {}

/// The request of `Unsu.Elect` (rulings M8-Q7, Q25). A server obeys only the leader that it follows.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Elect {
    /// The caller's node ID, big-endian.
    pub leader: [u8; 16],
    /// The term in which it leads.
    pub term: u64,
    /// Whether to call an election now, or only to say that this server could.
    pub now: bool,
}

/// The request of a keyring operation. Its `Debug` shows nothing of it, as it holds a gossip key
/// (SEC-004).
#[derive(Clone, Default, PartialEq)]
pub struct Keyring(pub Box<KeyringRequest>);

impl fmt::Debug for Keyring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Keyring").finish_non_exhaustive()
    }
}

/// A decoded request: one variant per [`Method`], holding its `rpc.md` §5.1 request struct.
#[derive(Debug, Clone, PartialEq)]
pub enum Request {
    /// `Status.Leader`.
    StatusLeader(Box<DCSpecificRequest>),
    /// `Status.Peers`.
    StatusPeers(Box<DCSpecificRequest>),
    /// `Status.RaftStats`: any body, ignored (`rpc.md` §9.19; ruling M4d-Q52).
    StatusRaftStats,
    /// `Unsu.Elect`.
    UnsuElect(Elect),
    /// `Catalog.Register`.
    CatalogRegister(Box<RegisterRequest>),
    /// `Catalog.Deregister`.
    CatalogDeregister(Box<DeregisterRequest>),
    /// `Catalog.ListDatacenters`.
    CatalogListDatacenters(Box<DatacentersRequest>),
    /// `Catalog.ListNodes`.
    CatalogListNodes(Box<DCSpecificRequest>),
    /// `Catalog.ListServices`.
    CatalogListServices(Box<DCSpecificRequest>),
    /// `Catalog.ServiceNodes`.
    CatalogServiceNodes(Box<ServiceSpecificRequest>),
    /// `Catalog.NodeServices`.
    CatalogNodeServices(Box<NodeSpecificRequest>),
    /// `Catalog.NodeServiceList`.
    CatalogNodeServiceList(Box<NodeSpecificRequest>),
    /// `Health.NodeChecks`.
    HealthNodeChecks(Box<NodeSpecificRequest>),
    /// `Health.ServiceChecks`.
    HealthServiceChecks(Box<ServiceSpecificRequest>),
    /// `Health.ServiceNodes`.
    HealthServiceNodes(Box<ServiceSpecificRequest>),
    /// `Health.ChecksInState`.
    HealthChecksInState(Box<ChecksInStateRequest>),
    /// `KVS.Apply`.
    KvsApply(Box<KVSRequest>),
    /// `KVS.Get`.
    KvsGet(Box<KeyRequest>),
    /// `KVS.List`.
    KvsList(Box<KeyRequest>),
    /// `KVS.ListKeys`.
    KvsListKeys(Box<KeyListRequest>),
    /// `Session.Apply`.
    SessionApply(Box<SessionRequest>),
    /// `Session.Renew`.
    SessionRenew(Box<SessionSpecificRequest>),
    /// `Session.Get`.
    SessionGet(Box<SessionSpecificRequest>),
    /// `Session.List`.
    SessionList(Box<SessionSpecificRequest>),
    /// `Session.NodeSessions`.
    SessionNodeSessions(Box<NodeSpecificRequest>),
    /// `Txn.Apply`.
    TxnApply(Box<TxnRequest>),
    /// `Txn.Read`.
    TxnRead(Box<TxnReadRequest>),
    /// `Coordinate.Update`.
    CoordinateUpdate(Box<CoordinateUpdateRequest>),
    /// `Coordinate.ListDatacenters`.
    CoordinateListDatacenters(Box<EmptyRequest>),
    /// `Coordinate.ListNodes`.
    CoordinateListNodes(Box<DCSpecificRequest>),
    /// `Coordinate.Node`.
    CoordinateNode(Box<NodeSpecificRequest>),
    /// `PreparedQuery.Apply`.
    PreparedQueryApply(Box<PreparedQueryRequest>),
    /// `PreparedQuery.List`.
    PreparedQueryList(Box<DCSpecificRequest>),
    /// `PreparedQuery.Get`.
    PreparedQueryGet(Box<PreparedQuerySpecificRequest>),
    /// `PreparedQuery.Execute`.
    PreparedQueryExecute(Box<PreparedQueryExecuteRequest>),
    /// `PreparedQuery.Explain`.
    PreparedQueryExplain(Box<PreparedQueryExecuteRequest>),
    /// `Operator.RaftGetConfiguration`.
    OperatorRaftGetConfiguration(Box<DCSpecificRequest>),
    /// `Operator.RaftRemovePeerByID`.
    OperatorRaftRemovePeerById(Box<RaftRemovePeerRequest>),
    /// `Operator.RaftRemovePeerByAddress`.
    OperatorRaftRemovePeerByAddress(Box<RaftRemovePeerRequest>),
    /// `Operator.AutopilotGetConfiguration`.
    OperatorAutopilotGetConfiguration(Box<DCSpecificRequest>),
    /// `Operator.AutopilotSetConfiguration`.
    OperatorAutopilotSetConfiguration(Box<AutopilotSetConfigRequest>),
    /// `Operator.ServerHealth`.
    OperatorServerHealth(Box<DCSpecificRequest>),
    /// `Operator.AutopilotState`.
    OperatorAutopilotState(Box<DCSpecificRequest>),
    /// `Operator.FeatureGateGet`.
    OperatorFeatureGateGet(Box<FeatureGateGetRequest>),
    /// `Operator.FeatureGateSet`.
    OperatorFeatureGateSet(Box<FeatureGateSetRequest>),
    /// `Operator.Usage`.
    OperatorUsage(Box<UsageRequest>),
    /// `Internal.KeyringOperation`.
    InternalKeyringOperation(Keyring),
    /// `Internal.EventFire`.
    InternalEventFire(Box<EventFireRequest>),
}

/// The query options a read acts on (`rpc.md` §9.4, §9.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadOptions {
    /// `MinQueryIndex`: above 0, the read blocks.
    pub min_query_index: u64,
    /// `MaxQueryTime` in nanoseconds.
    pub max_query_time: i64,
    /// `AllowStale`.
    pub allow_stale: bool,
    /// `RequireConsistent`.
    pub require_consistent: bool,
}

macro_rules! read_options {
    ($r:expr) => {
        Some(ReadOptions {
            min_query_index: $r.min_query_index,
            max_query_time: $r.max_query_time,
            allow_stale: $r.allow_stale,
            require_consistent: $r.require_consistent,
        })
    };
}

impl Request {
    /// The request's method.
    #[must_use]
    pub fn method(&self) -> Method {
        match self {
            Self::StatusLeader(_) => Method::StatusLeader,
            Self::StatusPeers(_) => Method::StatusPeers,
            Self::StatusRaftStats => Method::StatusRaftStats,
            Self::UnsuElect(_) => Method::UnsuElect,
            Self::CatalogRegister(_) => Method::CatalogRegister,
            Self::CatalogDeregister(_) => Method::CatalogDeregister,
            Self::CatalogListDatacenters(_) => Method::CatalogListDatacenters,
            Self::CatalogListNodes(_) => Method::CatalogListNodes,
            Self::CatalogListServices(_) => Method::CatalogListServices,
            Self::CatalogServiceNodes(_) => Method::CatalogServiceNodes,
            Self::CatalogNodeServices(_) => Method::CatalogNodeServices,
            Self::CatalogNodeServiceList(_) => Method::CatalogNodeServiceList,
            Self::HealthNodeChecks(_) => Method::HealthNodeChecks,
            Self::HealthServiceChecks(_) => Method::HealthServiceChecks,
            Self::HealthServiceNodes(_) => Method::HealthServiceNodes,
            Self::HealthChecksInState(_) => Method::HealthChecksInState,
            Self::KvsApply(_) => Method::KvsApply,
            Self::KvsGet(_) => Method::KvsGet,
            Self::KvsList(_) => Method::KvsList,
            Self::KvsListKeys(_) => Method::KvsListKeys,
            Self::SessionApply(_) => Method::SessionApply,
            Self::SessionRenew(_) => Method::SessionRenew,
            Self::SessionGet(_) => Method::SessionGet,
            Self::SessionList(_) => Method::SessionList,
            Self::SessionNodeSessions(_) => Method::SessionNodeSessions,
            Self::TxnApply(_) => Method::TxnApply,
            Self::TxnRead(_) => Method::TxnRead,
            Self::CoordinateUpdate(_) => Method::CoordinateUpdate,
            Self::CoordinateListDatacenters(_) => Method::CoordinateListDatacenters,
            Self::CoordinateListNodes(_) => Method::CoordinateListNodes,
            Self::CoordinateNode(_) => Method::CoordinateNode,
            Self::PreparedQueryApply(_) => Method::PreparedQueryApply,
            Self::PreparedQueryList(_) => Method::PreparedQueryList,
            Self::PreparedQueryGet(_) => Method::PreparedQueryGet,
            Self::PreparedQueryExecute(_) => Method::PreparedQueryExecute,
            Self::PreparedQueryExplain(_) => Method::PreparedQueryExplain,
            Self::OperatorRaftGetConfiguration(_) => Method::OperatorRaftGetConfiguration,
            Self::OperatorRaftRemovePeerById(_) => Method::OperatorRaftRemovePeerById,
            Self::OperatorRaftRemovePeerByAddress(_) => Method::OperatorRaftRemovePeerByAddress,
            Self::OperatorAutopilotGetConfiguration(_) => Method::OperatorAutopilotGetConfiguration,
            Self::OperatorAutopilotSetConfiguration(_) => Method::OperatorAutopilotSetConfiguration,
            Self::OperatorServerHealth(_) => Method::OperatorServerHealth,
            Self::OperatorAutopilotState(_) => Method::OperatorAutopilotState,
            Self::OperatorFeatureGateGet(_) => Method::OperatorFeatureGateGet,
            Self::OperatorFeatureGateSet(_) => Method::OperatorFeatureGateSet,
            Self::OperatorUsage(_) => Method::OperatorUsage,
            Self::InternalKeyringOperation(_) => Method::InternalKeyringOperation,
            Self::InternalEventFire(_) => Method::InternalEventFire,
        }
    }

    /// The request's `Datacenter`; empty means the server's own.
    #[must_use]
    pub fn datacenter(&self) -> &str {
        match self {
            Self::StatusLeader(r)
            | Self::StatusPeers(r)
            | Self::CatalogListNodes(r)
            | Self::CatalogListServices(r)
            | Self::CoordinateListNodes(r)
            | Self::PreparedQueryList(r)
            | Self::OperatorRaftGetConfiguration(r)
            | Self::OperatorAutopilotGetConfiguration(r)
            | Self::OperatorServerHealth(r)
            | Self::OperatorAutopilotState(r) => &r.datacenter,
            Self::CatalogRegister(r) => &r.datacenter,
            Self::CatalogDeregister(r) => &r.datacenter,
            // ruling: M4d-Q52: `Status.RaftStats` never reads its `Datacenter` (rpc.md §9.19).
            Self::CatalogListDatacenters(_)
            | Self::CoordinateListDatacenters(_)
            | Self::StatusRaftStats
            | Self::UnsuElect(_)
            // agent-operations.md §11.1: any is as its own.
            | Self::OperatorUsage(_) => "",
            Self::CatalogServiceNodes(r)
            | Self::HealthServiceChecks(r)
            | Self::HealthServiceNodes(r) => &r.datacenter,
            Self::HealthChecksInState(r) => &r.datacenter,
            Self::KvsApply(r) => &r.datacenter,
            Self::KvsGet(r) | Self::KvsList(r) => &r.datacenter,
            Self::KvsListKeys(r) => &r.datacenter,
            Self::SessionApply(r) => &r.datacenter,
            Self::SessionRenew(r) | Self::SessionGet(r) | Self::SessionList(r) => &r.datacenter,
            Self::CatalogNodeServices(r)
            | Self::CatalogNodeServiceList(r)
            | Self::HealthNodeChecks(r)
            | Self::SessionNodeSessions(r)
            | Self::CoordinateNode(r) => &r.datacenter,
            Self::TxnApply(r) => &r.datacenter,
            Self::TxnRead(r) => &r.datacenter,
            Self::CoordinateUpdate(r) => &r.datacenter,
            Self::OperatorRaftRemovePeerById(r) | Self::OperatorRaftRemovePeerByAddress(r) => {
                &r.datacenter
            }
            Self::OperatorAutopilotSetConfiguration(r) => &r.datacenter,
            Self::OperatorFeatureGateGet(r) => &r.datacenter,
            Self::OperatorFeatureGateSet(r) => &r.datacenter,
            Self::InternalKeyringOperation(r) => &r.0.datacenter,
            Self::InternalEventFire(r) => &r.datacenter,
            Self::PreparedQueryApply(r) => &r.datacenter,
            Self::PreparedQueryGet(r) => &r.datacenter,
            Self::PreparedQueryExecute(r) | Self::PreparedQueryExplain(r) => &r.datacenter,
        }
    }

    /// The query options of a [`Class::Read`](crate::Class::Read) request; `None` otherwise.
    #[must_use]
    pub fn read_options(&self) -> Option<ReadOptions> {
        match self {
            Self::CatalogServiceNodes(r)
            | Self::HealthServiceChecks(r)
            | Self::HealthServiceNodes(r) => read_options!(r),
            Self::HealthChecksInState(r) => read_options!(r),
            Self::KvsGet(r) | Self::KvsList(r) => read_options!(r),
            Self::KvsListKeys(r) => read_options!(r),
            Self::SessionGet(r) | Self::SessionList(r) => read_options!(r),
            Self::CatalogNodeServices(r)
            | Self::CatalogNodeServiceList(r)
            | Self::HealthNodeChecks(r)
            | Self::SessionNodeSessions(r)
            | Self::CoordinateNode(r) => read_options!(r),
            Self::CatalogListNodes(r)
            | Self::CatalogListServices(r)
            | Self::CoordinateListNodes(r)
            | Self::PreparedQueryList(r) => read_options!(r),
            Self::PreparedQueryGet(r) => read_options!(r),
            // ruling: M4c-Q134: `Index` 1 whatever the state, so never blocking.
            Self::PreparedQueryExecute(r) | Self::PreparedQueryExplain(r) => Some(ReadOptions {
                min_query_index: 0,
                ..read_options!(r)?
            }),
            // `Index` 1 whatever the state, so never blocking (rpc.md §9.22).
            Self::TxnRead(r) => Some(ReadOptions {
                min_query_index: 0,
                ..read_options!(r)?
            }),
            Self::OperatorFeatureGateGet(r) => read_options!(r),
            // agent-operations.md §11.1: whoever is asked answers.
            // ruling: M13-Q17: but a consistent read is the leader's.
            Self::OperatorUsage(r) => Some(ReadOptions {
                allow_stale: !r.require_consistent,
                ..read_options!(r)?
            }),
            // ruling: M4c-Q99: not index-based, so never blocking (rpc.md §9.17 q); rulings
            // M4c-Q108, Q137: the autopilot replies are computed on each call.
            Self::OperatorRaftGetConfiguration(r)
            | Self::OperatorAutopilotGetConfiguration(r)
            | Self::OperatorServerHealth(r)
            | Self::OperatorAutopilotState(r) => Some(ReadOptions {
                min_query_index: 0,
                max_query_time: 0,
                allow_stale: r.allow_stale,
                require_consistent: r.require_consistent,
            }),
            Self::StatusLeader(_)
            | Self::StatusPeers(_)
            | Self::StatusRaftStats
            | Self::UnsuElect(_)
            | Self::CatalogRegister(_)
            | Self::CatalogDeregister(_)
            | Self::CatalogListDatacenters(_)
            | Self::KvsApply(_)
            | Self::SessionApply(_)
            | Self::SessionRenew(_)
            | Self::TxnApply(_)
            | Self::CoordinateUpdate(_)
            | Self::InternalEventFire(_)
            | Self::CoordinateListDatacenters(_)
            | Self::PreparedQueryApply(_)
            | Self::OperatorRaftRemovePeerById(_)
            | Self::OperatorRaftRemovePeerByAddress(_)
            | Self::OperatorAutopilotSetConfiguration(_)
            | Self::OperatorFeatureGateSet(_)
            | Self::InternalKeyringOperation(_) => None,
        }
    }

    /// Sets the `MaxQueryTime`, in nanoseconds, of a request that can block; others stay as they
    /// are.
    pub fn set_max_query_time(&mut self, wait: i64) {
        if let Some((_, max)) = self.waits() {
            *max = wait;
        }
    }

    /// Sets the `MinQueryIndex` of a request that can block, with 0 so that it does not; others stay
    /// as they are.
    pub fn set_min_query_index(&mut self, index: u64) {
        if let Some((min, _)) = self.waits() {
            *min = index;
        }
    }

    /// The `MinQueryIndex` and the `MaxQueryTime` of a request that can block.
    fn waits(&mut self) -> Option<(&mut u64, &mut i64)> {
        Some(match self {
            Self::CatalogServiceNodes(r)
            | Self::HealthServiceChecks(r)
            | Self::HealthServiceNodes(r) => (&mut r.min_query_index, &mut r.max_query_time),
            Self::HealthChecksInState(r) => (&mut r.min_query_index, &mut r.max_query_time),
            Self::KvsGet(r) | Self::KvsList(r) => (&mut r.min_query_index, &mut r.max_query_time),
            Self::KvsListKeys(r) => (&mut r.min_query_index, &mut r.max_query_time),
            Self::SessionGet(r) | Self::SessionList(r) => {
                (&mut r.min_query_index, &mut r.max_query_time)
            }
            Self::CatalogNodeServices(r)
            | Self::CatalogNodeServiceList(r)
            | Self::HealthNodeChecks(r)
            | Self::SessionNodeSessions(r)
            | Self::CoordinateNode(r) => (&mut r.min_query_index, &mut r.max_query_time),
            Self::CatalogListNodes(r)
            | Self::CatalogListServices(r)
            | Self::CoordinateListNodes(r)
            | Self::PreparedQueryList(r) => (&mut r.min_query_index, &mut r.max_query_time),
            Self::PreparedQueryGet(r) => (&mut r.min_query_index, &mut r.max_query_time),
            Self::OperatorFeatureGateGet(r) => (&mut r.min_query_index, &mut r.max_query_time),
            Self::OperatorUsage(r) => (&mut r.min_query_index, &mut r.max_query_time),
            _ => return None,
        })
    }

    /// The request's msgpack body, the inverse of [`decode_request`], in the encoding of
    /// [`encode_reply`].
    ///
    /// # Errors
    /// The [`encode_reply`] error.
    pub fn encode(&self) -> Reply {
        let method = self.method();
        match self {
            Self::StatusLeader(r)
            | Self::StatusPeers(r)
            | Self::CatalogListNodes(r)
            | Self::CatalogListServices(r)
            | Self::CoordinateListNodes(r)
            | Self::PreparedQueryList(r)
            | Self::OperatorRaftGetConfiguration(r)
            | Self::OperatorAutopilotGetConfiguration(r)
            | Self::OperatorServerHealth(r)
            | Self::OperatorAutopilotState(r) => encode_reply(method, r),
            Self::StatusRaftStats => encode_reply(method, &EmptyRequest {}),
            Self::UnsuElect(r) => encode_reply(method, r),
            Self::CatalogRegister(r) => encode_reply(method, r),
            Self::CatalogDeregister(r) => encode_reply(method, r),
            Self::CatalogListDatacenters(r) => encode_reply(method, r),
            Self::CatalogServiceNodes(r)
            | Self::HealthServiceChecks(r)
            | Self::HealthServiceNodes(r) => encode_reply(method, r),
            Self::CatalogNodeServices(r)
            | Self::CatalogNodeServiceList(r)
            | Self::HealthNodeChecks(r)
            | Self::SessionNodeSessions(r)
            | Self::CoordinateNode(r) => encode_reply(method, r),
            Self::HealthChecksInState(r) => encode_reply(method, r),
            Self::KvsApply(r) => encode_reply(method, r),
            Self::KvsGet(r) | Self::KvsList(r) => encode_reply(method, r),
            Self::KvsListKeys(r) => encode_reply(method, r),
            Self::SessionApply(r) => encode_reply(method, r),
            Self::SessionRenew(r) | Self::SessionGet(r) | Self::SessionList(r) => {
                encode_reply(method, r)
            }
            Self::TxnApply(r) => encode_reply(method, r),
            Self::TxnRead(r) => encode_reply(method, r),
            Self::CoordinateUpdate(r) => encode_reply(method, r),
            Self::CoordinateListDatacenters(r) => encode_reply(method, r),
            Self::PreparedQueryApply(r) => encode_reply(method, r),
            Self::PreparedQueryGet(r) => encode_reply(method, r),
            Self::PreparedQueryExecute(r) | Self::PreparedQueryExplain(r) => {
                encode_reply(method, r)
            }
            Self::OperatorRaftRemovePeerById(r) | Self::OperatorRaftRemovePeerByAddress(r) => {
                encode_reply(method, r)
            }
            Self::OperatorAutopilotSetConfiguration(r) => encode_reply(method, r),
            Self::OperatorFeatureGateGet(r) => encode_reply(method, r),
            Self::OperatorFeatureGateSet(r) => encode_reply(method, r),
            Self::OperatorUsage(r) => encode_reply(method, r),
            Self::InternalKeyringOperation(r) => encode_reply(method, &r.0),
            Self::InternalEventFire(r) => encode_reply(method, r),
        }
    }
}

/// Decodes `body` into `method`'s request struct with [`decode_body`] (ruling M4c-Q21).
///
/// # Errors
/// The [`decode_body`] error.
pub fn decode_request(method: Method, body: &[u8]) -> Result<Request, ErrorReply> {
    Ok(match method {
        Method::StatusLeader => Request::StatusLeader(decode_body(body)?),
        Method::StatusPeers => Request::StatusPeers(decode_body(body)?),
        Method::CatalogRegister => Request::CatalogRegister(decode_body(body)?),
        Method::CatalogDeregister => Request::CatalogDeregister(decode_body(body)?),
        Method::CatalogListDatacenters => Request::CatalogListDatacenters(decode_body(body)?),
        Method::CatalogListNodes => Request::CatalogListNodes(decode_body(body)?),
        Method::CatalogListServices => Request::CatalogListServices(decode_body(body)?),
        Method::CatalogServiceNodes => Request::CatalogServiceNodes(decode_body(body)?),
        Method::CatalogNodeServices => Request::CatalogNodeServices(decode_body(body)?),
        Method::CatalogNodeServiceList => Request::CatalogNodeServiceList(decode_body(body)?),
        Method::HealthNodeChecks => Request::HealthNodeChecks(decode_body(body)?),
        Method::HealthServiceChecks => Request::HealthServiceChecks(decode_body(body)?),
        Method::HealthServiceNodes => Request::HealthServiceNodes(decode_body(body)?),
        Method::HealthChecksInState => Request::HealthChecksInState(decode_body(body)?),
        Method::KvsApply => Request::KvsApply(decode_body(body)?),
        Method::KvsGet => Request::KvsGet(decode_body(body)?),
        Method::KvsList => Request::KvsList(decode_body(body)?),
        Method::KvsListKeys => Request::KvsListKeys(decode_body(body)?),
        Method::SessionApply => Request::SessionApply(decode_body(body)?),
        Method::SessionRenew => Request::SessionRenew(decode_body(body)?),
        Method::SessionGet => Request::SessionGet(decode_body(body)?),
        Method::SessionList => Request::SessionList(decode_body(body)?),
        Method::SessionNodeSessions => Request::SessionNodeSessions(decode_body(body)?),
        Method::TxnApply => Request::TxnApply(decode_body(body)?),
        Method::TxnRead => Request::TxnRead(decode_body(body)?),
        Method::CoordinateUpdate => Request::CoordinateUpdate(decode_body(body)?),
        Method::CoordinateListDatacenters => Request::CoordinateListDatacenters(decode_body(body)?),
        Method::CoordinateListNodes => Request::CoordinateListNodes(decode_body(body)?),
        Method::CoordinateNode => Request::CoordinateNode(decode_body(body)?),
        Method::PreparedQueryApply => Request::PreparedQueryApply(decode_body(body)?),
        Method::PreparedQueryList => Request::PreparedQueryList(decode_body(body)?),
        Method::PreparedQueryGet => Request::PreparedQueryGet(decode_body(body)?),
        Method::PreparedQueryExecute => Request::PreparedQueryExecute(decode_body(body)?),
        Method::PreparedQueryExplain => Request::PreparedQueryExplain(decode_body(body)?),
        Method::OperatorRaftGetConfiguration => {
            Request::OperatorRaftGetConfiguration(decode_body(body)?)
        }
        Method::OperatorRaftRemovePeerById => {
            Request::OperatorRaftRemovePeerById(decode_body(body)?)
        }
        Method::OperatorRaftRemovePeerByAddress => {
            Request::OperatorRaftRemovePeerByAddress(decode_body(body)?)
        }
        Method::OperatorAutopilotGetConfiguration => {
            Request::OperatorAutopilotGetConfiguration(decode_body(body)?)
        }
        Method::OperatorAutopilotSetConfiguration => {
            Request::OperatorAutopilotSetConfiguration(decode_body(body)?)
        }
        Method::OperatorServerHealth => Request::OperatorServerHealth(decode_body(body)?),
        Method::OperatorAutopilotState => Request::OperatorAutopilotState(decode_body(body)?),
        Method::OperatorFeatureGateGet => Request::OperatorFeatureGateGet(decode_body(body)?),
        Method::OperatorFeatureGateSet => Request::OperatorFeatureGateSet(decode_body(body)?),
        Method::OperatorUsage => Request::OperatorUsage(decode_body(body)?),
        Method::InternalKeyringOperation => {
            Request::InternalKeyringOperation(Keyring(decode_body(body)?))
        }
        Method::InternalEventFire => Request::InternalEventFire(decode_body(body)?),
        Method::StatusRaftStats => {
            // rpc.md §9.19: any body is answered; it is still decoded under the body budget.
            decode_body::<serde::de::IgnoredAny>(body)?;
            Request::StatusRaftStats
        }
        Method::UnsuElect => Request::UnsuElect(decode_body(body)?),
    })
}

/// Encodes `method`'s reply body with `Options::consul()` (`rpc.md` §4).
///
/// # Errors
/// An encoding failure, as an error reply naming the method (unsu text).
pub fn encode_reply<T: Serialize>(method: Method, value: &T) -> Reply {
    kiyome_codec::to_vec_with(value, Options::consul()).map_err(|e| {
        ErrorReply::from(format!(
            "unsu: cannot encode the {} body: {e}",
            method.name()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request of every method with a non-default field; two methods have no fields.
    fn one_of_each() -> impl Iterator<Item = Request> {
        #[derive(Serialize)]
        #[serde(rename_all = "PascalCase")]
        struct Fields {
            datacenter: &'static str,
            // `DatacentersRequest` has no `Datacenter`.
            allow_stale: bool,
        }
        let fields = Fields {
            datacenter: "dc9",
            allow_stale: true,
        };
        let body = kiyome_codec::to_vec(&fields).unwrap();
        Method::ALL.into_iter().map(move |method| {
            let request = decode_request(method, &body).unwrap();
            let no_fields = matches!(
                method,
                Method::StatusRaftStats | Method::CoordinateListDatacenters
            );
            let default = decode_request(method, &kiyome_rpc::EMPTY_MAP).unwrap();
            assert_eq!(request == default, no_fields, "{}", method.name());
            request
        })
    }

    // req: WIRE-004
    #[test]
    fn every_request_survives_its_own_encoding() {
        for request in one_of_each() {
            let bytes = request.encode().unwrap();
            assert_eq!(decode_request(request.method(), &bytes).unwrap(), request);
        }
        // rpc.md §5.1: an empty map.
        assert_eq!(Request::StatusRaftStats.encode().unwrap(), [0x80]);
    }

    // req: WIRE-004, ARC-7
    #[test]
    fn the_wait_of_every_request_that_blocks_can_be_set() {
        #[derive(Serialize)]
        #[serde(rename_all = "PascalCase")]
        struct Fields {
            min_query_index: u64,
            max_query_time: i64,
        }
        let fields = Fields {
            min_query_index: 5,
            max_query_time: 7,
        };
        let body = kiyome_codec::to_vec(&fields).unwrap();
        for method in Method::ALL {
            let mut request = decode_request(method, &body).unwrap();
            let before = request.clone();
            request.set_max_query_time(9);
            let blocks = before.read_options().filter(|o| o.min_query_index > 0);
            let want = blocks.map(|o| ReadOptions {
                max_query_time: 9,
                ..o
            });
            let got = request.read_options().filter(|o| o.min_query_index > 0);
            assert_eq!(got, want, "{}", method.name());
            assert_eq!(request == before, blocks.is_none(), "{}", method.name());
            for index in [6, 0] {
                request.set_min_query_index(index);
                let got = request.read_options().map_or(0, |o| o.min_query_index);
                let want = if blocks.is_some() { index } else { 0 };
                assert_eq!(got, want, "{}", method.name());
            }
        }
    }
}
