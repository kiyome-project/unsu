//! The RPC layer: `ServiceMethod` parsing, its error texts (`rpc.md` §9.2, ruling M4c-Q20) and
//! the session limits of port 8300.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::{Body, BodyDeadline, ChargedReply, ErrorReply, Reply, Router, SessionConfig};
use tokio::sync::Semaphore;

use crate::request::{NO_LEADER, Request, decode_request};
use crate::target::Target;

/// A method unsu serves (`rpc.md` §5.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Method {
    /// `Status.Leader`.
    StatusLeader,
    /// `Status.Peers`.
    StatusPeers,
    /// `Catalog.Register`.
    CatalogRegister,
    /// `Catalog.Deregister`.
    CatalogDeregister,
    /// `Catalog.ListDatacenters`.
    CatalogListDatacenters,
    /// `Catalog.ListNodes`.
    CatalogListNodes,
    /// `Catalog.ListServices`.
    CatalogListServices,
    /// `Catalog.ServiceNodes`.
    CatalogServiceNodes,
    /// `Catalog.NodeServices`.
    CatalogNodeServices,
    /// `Catalog.NodeServiceList`.
    CatalogNodeServiceList,
    /// `Health.NodeChecks`.
    HealthNodeChecks,
    /// `Health.ServiceChecks`.
    HealthServiceChecks,
    /// `Health.ServiceNodes`.
    HealthServiceNodes,
    /// `Health.ChecksInState`.
    HealthChecksInState,
    /// `KVS.Apply`.
    KvsApply,
    /// `KVS.Get`.
    KvsGet,
    /// `KVS.List`.
    KvsList,
    /// `KVS.ListKeys`.
    KvsListKeys,
    /// `Session.Apply`.
    SessionApply,
    /// `Session.Renew`.
    SessionRenew,
    /// `Session.Get`.
    SessionGet,
    /// `Session.List`.
    SessionList,
    /// `Session.NodeSessions`.
    SessionNodeSessions,
    /// `Txn.Apply`.
    TxnApply,
    /// `Txn.Read`.
    TxnRead,
    /// `Coordinate.Update`.
    CoordinateUpdate,
    /// `Coordinate.ListDatacenters`.
    CoordinateListDatacenters,
    /// `Coordinate.ListNodes`.
    CoordinateListNodes,
    /// `Coordinate.Node`.
    CoordinateNode,
    /// `PreparedQuery.Apply`.
    PreparedQueryApply,
    /// `PreparedQuery.List`.
    PreparedQueryList,
    /// `PreparedQuery.Get`.
    PreparedQueryGet,
    /// `PreparedQuery.Execute`.
    PreparedQueryExecute,
    /// `PreparedQuery.Explain`.
    PreparedQueryExplain,
    /// `Operator.RaftGetConfiguration`.
    OperatorRaftGetConfiguration,
    /// `Operator.RaftRemovePeerByID`.
    OperatorRaftRemovePeerById,
    /// `Operator.RaftRemovePeerByAddress`.
    OperatorRaftRemovePeerByAddress,
    /// `Operator.AutopilotGetConfiguration`.
    OperatorAutopilotGetConfiguration,
    /// `Operator.AutopilotSetConfiguration`.
    OperatorAutopilotSetConfiguration,
    /// `Operator.ServerHealth`.
    OperatorServerHealth,
    /// `Operator.AutopilotState`.
    OperatorAutopilotState,
    /// `Operator.FeatureGateGet` (`rpc.md` §9.13).
    OperatorFeatureGateGet,
    /// `Operator.FeatureGateSet` (`agent-operations.md` §11.2).
    OperatorFeatureGateSet,
    /// `Operator.Usage` (`agent-operations.md` §11.1).
    OperatorUsage,
    /// `Internal.KeyringOperation` (`agent-operations.md` §8.2).
    InternalKeyringOperation,
    /// `Internal.EventFire` (`events.md` §2.5).
    InternalEventFire,
    /// `Status.RaftStats` (`rpc.md` §9.19), the servers' health poll.
    StatusRaftStats,
    /// `Unsu.Elect`, unsu's own (ruling M8-Q7): the leader hands over to this server. Not in
    /// [`ALL`](Self::ALL): only a call with a [`Target`] that names this server and its group finds
    /// it.
    UnsuElect,
}

/// How a server answers a method (`rpc.md` §9.3, §9.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Answered at once by any server, leader or not (§9.3).
    Status,
    /// A read: stale reads are local, others go to the leader (§9.4).
    Read,
    /// A write: always the leader's (§9.4); `Session.Renew` too (ruling M4c-Q67).
    Write,
}

impl Method {
    /// Every method of Consul that unsu serves, in `rpc.md` §5.1 order, then `Status.RaftStats`
    /// (§9.19).
    pub const ALL: [Self; 47] = [
        Self::StatusLeader,
        Self::StatusPeers,
        Self::CatalogRegister,
        Self::CatalogDeregister,
        Self::CatalogListDatacenters,
        Self::CatalogListNodes,
        Self::CatalogListServices,
        Self::CatalogServiceNodes,
        Self::CatalogNodeServices,
        Self::CatalogNodeServiceList,
        Self::HealthNodeChecks,
        Self::HealthServiceChecks,
        Self::HealthServiceNodes,
        Self::HealthChecksInState,
        Self::KvsApply,
        Self::KvsGet,
        Self::KvsList,
        Self::KvsListKeys,
        Self::SessionApply,
        Self::SessionRenew,
        Self::SessionGet,
        Self::SessionList,
        Self::SessionNodeSessions,
        Self::TxnApply,
        Self::TxnRead,
        Self::CoordinateUpdate,
        Self::CoordinateListDatacenters,
        Self::CoordinateListNodes,
        Self::CoordinateNode,
        Self::PreparedQueryApply,
        Self::PreparedQueryList,
        Self::PreparedQueryGet,
        Self::PreparedQueryExecute,
        Self::PreparedQueryExplain,
        Self::OperatorRaftGetConfiguration,
        Self::OperatorRaftRemovePeerById,
        Self::OperatorRaftRemovePeerByAddress,
        Self::OperatorAutopilotGetConfiguration,
        Self::OperatorAutopilotSetConfiguration,
        Self::OperatorServerHealth,
        Self::OperatorAutopilotState,
        Self::OperatorFeatureGateGet,
        Self::OperatorFeatureGateSet,
        Self::OperatorUsage,
        Self::InternalKeyringOperation,
        Self::InternalEventFire,
        Self::StatusRaftStats,
    ];

    /// The `ServiceMethod` name (`rpc.md` §5.1).
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::StatusLeader => "Status.Leader",
            Self::StatusPeers => "Status.Peers",
            Self::CatalogRegister => "Catalog.Register",
            Self::CatalogDeregister => "Catalog.Deregister",
            Self::CatalogListDatacenters => "Catalog.ListDatacenters",
            Self::CatalogListNodes => "Catalog.ListNodes",
            Self::CatalogListServices => "Catalog.ListServices",
            Self::CatalogServiceNodes => "Catalog.ServiceNodes",
            Self::CatalogNodeServices => "Catalog.NodeServices",
            Self::CatalogNodeServiceList => "Catalog.NodeServiceList",
            Self::HealthNodeChecks => "Health.NodeChecks",
            Self::HealthServiceChecks => "Health.ServiceChecks",
            Self::HealthServiceNodes => "Health.ServiceNodes",
            Self::HealthChecksInState => "Health.ChecksInState",
            Self::KvsApply => "KVS.Apply",
            Self::KvsGet => "KVS.Get",
            Self::KvsList => "KVS.List",
            Self::KvsListKeys => "KVS.ListKeys",
            Self::SessionApply => "Session.Apply",
            Self::SessionRenew => "Session.Renew",
            Self::SessionGet => "Session.Get",
            Self::SessionList => "Session.List",
            Self::SessionNodeSessions => "Session.NodeSessions",
            Self::TxnApply => "Txn.Apply",
            Self::TxnRead => "Txn.Read",
            Self::CoordinateUpdate => "Coordinate.Update",
            Self::CoordinateListDatacenters => "Coordinate.ListDatacenters",
            Self::CoordinateListNodes => "Coordinate.ListNodes",
            Self::CoordinateNode => "Coordinate.Node",
            Self::PreparedQueryApply => "PreparedQuery.Apply",
            Self::PreparedQueryList => "PreparedQuery.List",
            Self::PreparedQueryGet => "PreparedQuery.Get",
            Self::PreparedQueryExecute => "PreparedQuery.Execute",
            Self::PreparedQueryExplain => "PreparedQuery.Explain",
            Self::OperatorRaftGetConfiguration => "Operator.RaftGetConfiguration",
            Self::OperatorRaftRemovePeerById => "Operator.RaftRemovePeerByID",
            Self::OperatorRaftRemovePeerByAddress => "Operator.RaftRemovePeerByAddress",
            Self::OperatorAutopilotGetConfiguration => "Operator.AutopilotGetConfiguration",
            Self::OperatorAutopilotSetConfiguration => "Operator.AutopilotSetConfiguration",
            Self::OperatorServerHealth => "Operator.ServerHealth",
            Self::OperatorAutopilotState => "Operator.AutopilotState",
            Self::OperatorFeatureGateGet => "Operator.FeatureGateGet",
            Self::OperatorFeatureGateSet => "Operator.FeatureGateSet",
            Self::OperatorUsage => "Operator.Usage",
            Self::InternalKeyringOperation => "Internal.KeyringOperation",
            Self::InternalEventFire => "Internal.EventFire",
            Self::StatusRaftStats => "Status.RaftStats",
            Self::UnsuElect => "Unsu.Elect",
        }
    }

    /// The method's [`Class`].
    #[must_use]
    pub fn class(self) -> Class {
        match self {
            // ruling: M4c-Q96, Q131: both `ListDatacenters` too; M4d-Q52: `Status.RaftStats`; events.md
            // §2.5: `Internal.EventFire`, which a follower does not pass on.
            Self::StatusLeader
            | Self::InternalEventFire
            | Self::StatusPeers
            | Self::StatusRaftStats
            | Self::UnsuElect
            // agent-operations.md §8.2: whoever is asked asks the pools.
            | Self::InternalKeyringOperation
            | Self::CatalogListDatacenters
            | Self::CoordinateListDatacenters => Class::Status,
            Self::CatalogListNodes
            | Self::CatalogListServices
            | Self::CatalogServiceNodes
            | Self::CatalogNodeServices
            | Self::CatalogNodeServiceList
            | Self::HealthNodeChecks
            | Self::HealthServiceChecks
            | Self::HealthServiceNodes
            | Self::HealthChecksInState
            | Self::KvsGet
            | Self::KvsList
            | Self::KvsListKeys
            | Self::SessionGet
            | Self::SessionList
            | Self::SessionNodeSessions
            | Self::TxnRead
            | Self::CoordinateListNodes
            | Self::CoordinateNode
            | Self::PreparedQueryList
            | Self::PreparedQueryGet
            | Self::PreparedQueryExecute
            | Self::PreparedQueryExplain
            | Self::OperatorRaftGetConfiguration
            | Self::OperatorAutopilotGetConfiguration
            | Self::OperatorServerHealth
            | Self::OperatorAutopilotState
            | Self::OperatorFeatureGateGet
            | Self::OperatorUsage => Class::Read,
            Self::CatalogRegister
            | Self::CatalogDeregister
            | Self::KvsApply
            | Self::SessionApply
            | Self::SessionRenew
            | Self::TxnApply
            | Self::CoordinateUpdate
            | Self::PreparedQueryApply
            | Self::OperatorRaftRemovePeerById
            | Self::OperatorRaftRemovePeerByAddress
            | Self::OperatorAutopilotSetConfiguration
            | Self::OperatorFeatureGateSet => Class::Write,
        }
    }
}

/// Parses a `ServiceMethod` (ruling M4c-Q20): split at the last dot; a service is known when
/// unsu serves one of its methods.
///
/// # Errors
/// The `rpc.md` §9.2 text as an [`ErrorReply::end`]: `rpc: service/method request ill-formed: `,
/// `rpc: can't find service ` or `rpc: can't find method `, followed by `sm`.
pub fn parse_method(sm: &str) -> Result<Method, ErrorReply> {
    let Some((service, _)) = sm.rsplit_once('.') else {
        return Err(ErrorReply::end(format!(
            "rpc: service/method request ill-formed: {sm}"
        )));
    };
    if let Some(m) = Method::ALL.into_iter().find(|m| m.name() == sm) {
        return Ok(m);
    }
    let known = Method::ALL
        .iter()
        .any(|m| m.name().rsplit_once('.').is_some_and(|(s, _)| s == service));
    let what = if known { "method" } else { "service" };
    Err(ErrorReply::end(format!("rpc: can't find {what} {sm}")))
}

/// The methods' handlers, implemented by the server.
pub trait Endpoints: Clone + Send + Sync + 'static {
    /// Answers `request`. `body` is the raw msgpack request body it was decoded from, kept for
    /// forwarding (ruling M4c-Q55), with its listener-budget charge, if any (ruling M4c-Q88).
    ///
    /// The reply's [`Body`] holds what must stay held until the session has written it (ruling
    /// M4d-Q7).
    ///
    /// The future is dropped when the client resets the stream during the call (ruling
    /// M4c-Q89), so it must be cancel-safe at every `.await`.
    ///
    /// `forwarded`: another server forwarded the call to this one (ruling M4d-Q118).
    fn call(
        &self,
        request: Request,
        body: Body,
        peer: SocketAddr,
        forwarded: bool,
    ) -> impl Future<Output = ChargedReply> + Send;

    /// Whether this server takes a call that another one forwarded to `to` (ruling M4d-Q118).
    fn takes(&self, to: &Target) -> bool;
}

/// The method of `sm` and, for a call that a server forwarded, whom it is for: the name of a
/// method unsu serves, `@` and a [`Target`] (ruling M4d-Q118). Any other `sm` is
/// [`parse_method`]'s, so its error texts stay.
fn forwarded(sm: &str) -> Option<(Method, Target)> {
    let (name, to) = sm.rsplit_once('@')?;
    let method = if name == Method::UnsuElect.name() {
        Method::UnsuElect
    } else {
        parse_method(name).ok()?
    };
    Some((method, Target::parse(to)?))
}

/// The `kiyome_rpc::Router` of port 8300: parses the method and decodes the body, answering the
/// RPC-layer errors of `rpc.md` §9.2, then calls the endpoint. A body of at most
/// [`RELEASE_BODY_MAX`] reaches the endpoint without its listener-budget charge; a larger one
/// keeps it until the call ends (rulings M4c-Q88, Q111). The reply keeps what the endpoint
/// gave it until written (ruling M4d-Q7).
#[derive(Debug, Clone)]
pub struct RpcRouter<E>(pub E);

impl<E: Endpoints> Router for RpcRouter<E> {
    async fn call(&self, method: String, body: Vec<u8>, peer: SocketAddr) -> Reply {
        self.call_body(method, Body::new(body), peer).await
    }

    // ruling: M4c-Q107: the compatibility path; the charge ends with the call.
    async fn call_body(&self, method: String, body: Body, peer: SocketAddr) -> Reply {
        self.call_charged(method, body, peer)
            .await
            .map(Body::into_vec)
    }

    // ruling: M4d-Q4
    async fn call_charged(&self, method: String, mut body: Body, peer: SocketAddr) -> ChargedReply {
        let (method, forwarded) = match forwarded(&method) {
            // Before the body is decoded: this server may be one that took the leader's address.
            Some((Method::UnsuElect, to)) if !self.0.takes(&to) => {
                // The error of an unknown method, as without a target.
                (parse_method(&method)?, false)
            }
            Some((_, to)) if !self.0.takes(&to) => {
                return Err(ErrorReply::from(NO_LEADER.to_owned()));
            }
            Some((method, _)) => (method, true),
            None => (parse_method(&method)?, false),
        };
        let request = decode_request(method, &body)?;
        // ruling: M4c-Q88, Q111: a small body holds no listener budget while its call waits.
        if body.len() <= RELEASE_BODY_MAX {
            body.release();
        }
        self.0.call(request, body, peer, forwarded).await
    }
}

/// The largest request body whose listener-budget charge is released once decoded (rulings:
/// M4c-Q88, Q111).
pub const RELEASE_BODY_MAX: usize = 4 << 10;

/// The listener-wide read budget shared by all sessions, in bytes (ruling: M4c-Q33).
pub const LISTENER_BUDGET: usize = 256 << 20;

/// The session settings of port 8300. `budget` is the listener's one semaphore of
/// [`LISTENER_BUDGET`] permits; `write_deadline` bounds each reply's write
/// (`limits.rpc_client_timeout`, ruling M4d-Q7).
#[must_use]
pub fn session_config(budget: Arc<Semaphore>, write_deadline: Duration) -> SessionConfig {
    SessionConfig {
        // ruling: M4-Q4.
        max_value: 4 << 20,
        // rpc.md §9.2: a 512-byte header is answered, 513 bytes get no reply.
        max_header: 512,
        // ruling: M4c-Q33.
        max_streams: 1024,
        budget: Some(budget),
        // rpc.md §9.20: 5 s from its first byte, then the stream ends without a reply.
        header_deadline: Some(Duration::from_secs(5)),
        // rpc.md §9.2: 5 s, then `i/o deadline reached`. ruling: M5-Q88: from the end of the
        // header, where Consul counts from its first byte (§9.20) and ends the stream alone.
        body_deadline: Some(BodyDeadline {
            after: Duration::from_secs(5),
            text: "i/o deadline reached".to_owned(),
        }),
        // rpc.md §4: Consul writes non-negative signed integers in unsigned forms.
        header_options: kiyome_codec::Options::consul(),
        // ruling: M4d-Q7: a client that does not read holds a reply at most this long.
        write_deadline: Some(write_deadline),
        ..SessionConfig::default()
    }
}
