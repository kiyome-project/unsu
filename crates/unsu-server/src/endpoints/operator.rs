//! `Operator.RaftGetConfiguration`, `RaftRemovePeerByID`, `RaftRemovePeerByAddress`,
//! `AutopilotGetConfiguration`, `AutopilotSetConfiguration` and `FeatureGateGet` (`rpc.md`
//! §5.1, §9.13, §9.16 n, §9.17 p, q; `http-api.md` §7.3, §7.4), and the leadership transfer of
//! gRPC `TransferLeader` (`rpc.md` §5.1, §9.14; ruling M4c-Q139).

use std::collections::BTreeSet;
use std::sync::PoisonError;
use std::time::Duration;

use kiyome_raft::openraft::error::{ChangeMembershipError, ClientWriteError, RaftError};
use kiyome_raft::openraft::{ChangeMembers, ServerState};
use kiyome_rpc::{EMPTY_MAP, ErrorReply, Reply};
use tokio::time::Instant;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::Table;
use unsu_structs::go::duration::format_go;
use unsu_structs::go::quote;
use unsu_structs::{
    AutopilotConfig, AutopilotSetConfigRequest, FeatureGate, FeatureGateGetRequest,
    FeatureGateGetResponse, RaftConfigurationResponse, RaftRemovePeerRequest, RaftServer,
};

use super::{Refusal, Served, WithMeta as _, entry, refused, unexpected};
use crate::{ProposeError, Server};

/// The system-metadata key whose `ModifyIndex` the feature gates report (`snapshot.md` §5;
/// ruling M4c-Q40).
const GATES_STATE: &str = "feature-gates-state";

/// The nanoseconds of one second.
const SECOND: i64 = 1_000_000_000;

/// The configuration before any write: `http-api.md` §7.4, `rpc.md` §9.17 q.
// ruling: M4c-Q99: `CreateIndex` and `ModifyIndex` 0 until M4d writes it.
pub(super) fn autopilot_defaults() -> AutopilotConfig {
    AutopilotConfig {
        cleanup_dead_servers: true,
        last_contact_threshold: SECOND / 5,
        max_trailing_logs: 250,
        min_quorum: 0,
        server_stabilization_time: 10 * SECOND,
        ..AutopilotConfig::default()
    }
}

/// The two gates of `rpc.md` §9.13, all disabled, with `PolicyIndex` and `StatusIndex` `index`.
// ruling: M4c-Q40
fn gates(index: u64) -> Vec<FeatureGate> {
    let gate = |name: &str, description: &str| FeatureGate {
        before_minimum_version: "disabled".to_owned(),
        default_enabled: false,
        description: description.to_owned(),
        desired_enabled: false,
        effective_enabled: false,
        eligible: true,
        min_version: "2.1.0".to_owned(),
        name: name.to_owned(),
        owner: "proxycfg".to_owned(),
        policy_index: index,
        reason: "default-disabled".to_owned(),
        source: "registry-default".to_owned(),
        stage: "experimental".to_owned(),
        status_index: index,
    };
    vec![
        gate(
            "api-gateway-upstream-routing",
            "Compose API Gateway HTTPRoutes with upstream routing policy",
        ),
        gate(
            "localized-dns",
            "Add inline virtual DNS and egress recursor DNS listeners to connect-proxy sidecars",
        ),
    ]
}

/// The text of a membership change openraft refused; `rpc.md` §9.17 p records none.
fn membership_refusal(e: &ChangeMembershipError<u128>) -> &'static str {
    match e {
        // unsu text
        ChangeMembershipError::InProgress(_) => {
            "a Raft configuration change is in progress; try again"
        }
        // unsu text
        ChangeMembershipError::EmptyMembership(_) => {
            "cannot remove the last voter of the Raft configuration"
        }
        // unsu text
        ChangeMembershipError::LearnerNotFound(_) => "the server left the Raft configuration",
    }
}

/// Heartbeats paused while held (ruling M4c-Q139): dropped on every path, also with a call the
/// client reset, it resumes them once no other transfer holds one.
struct HeartbeatPause(Server);

impl HeartbeatPause {
    fn new(server: &Server) -> Self {
        let mut held = server
            .0
            .heartbeat_pauses
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *held += 1;
        server.0.raft.runtime_config().heartbeat(false);
        Self(server.clone())
    }
}

impl Drop for HeartbeatPause {
    fn drop(&mut self) {
        let inner = &self.0.0;
        let mut held = inner
            .heartbeat_pauses
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *held = held.saturating_sub(1);
        if *held == 0 {
            inner.raft.runtime_config().heartbeat(true);
        }
    }
}

impl Server {
    /// How long a leader waits for another leader after it pauses heartbeats: 3 ×
    /// `election_timeout_max` (ruling M4c-Q139).
    pub(crate) fn transfer_bound(&self) -> Duration {
        Duration::from_millis(self.0.raft.config().election_timeout_max).saturating_mul(3)
    }

    /// Steps down from the leadership as `TransferLeader` asks (ruling M4c-Q139): refuses with
    /// the texts of `rpc.md` §5.1 first, then pauses heartbeats until the metrics show another
    /// leader, for at most 3 × `election_timeout_max`. With an `id`, any other server may win.
    /// The `Err` is the `grpc-message`.
    pub(crate) async fn transfer_leader(&self, id: Option<&str>) -> Result<(), String> {
        // An empty `ID` is an absent one in protobuf.
        let id = id.filter(|id| !id.is_empty());
        {
            let m = self.0.raft.metrics();
            let m = m.borrow();
            let uuid = |n: u128| uuid::Uuid::from_u128(n).to_string();
            let membership = m.membership_config.membership();
            let mut others = membership.voter_ids().filter(|v| *v != m.id);
            // rpc.md §5.1, http-api.md §7.3
            match id {
                Some(id) if id == uuid(m.id) => {
                    return Err("cannot transfer leadership to itself".to_owned());
                }
                Some(id) if !others.any(|v| uuid(v) == id) => {
                    return Err(format!("Could not find address for server id {id}"));
                }
                None if others.next().is_none() => return Err("cannot find peer".to_owned()),
                _ => {}
            }
        }
        let bound = self.transfer_bound();
        let _paused = HeartbeatPause::new(self);
        let moved = self.wait_for(Instant::now() + bound, |m| {
            m.current_leader.filter(|l| *l != m.id)
        });
        match moved.await {
            Some(_) => Ok(()),
            // unsu text
            None => Err(format!(
                "leadership transfer did not complete within {}",
                format_go(bound)
            )),
        }
    }

    /// The membership in its order, with this server's `last_log_index` and name (ruling
    /// M4c-Q97).
    pub(super) fn raft_configuration(&self) -> Reply {
        let servers = {
            // Final review I1: copied out, the guard dropped before anything else borrows.
            let m = self.0.raft.metrics();
            let m = m.borrow();
            let membership = m.membership_config.membership();
            let voters: BTreeSet<u128> = membership.voter_ids().collect();
            let servers: Vec<RaftServer> = membership
                .nodes()
                .map(|(id, node)| RaftServer {
                    address: node.addr.clone(),
                    id: uuid::Uuid::from_u128(*id).to_string(),
                    last_index: m.last_log_index.unwrap_or(0),
                    leader: m.current_leader == Some(*id),
                    // ruling: M4c-Q97: other names come with M4d's gossip.
                    node: if *id == m.id {
                        self.0.config.node_name.clone()
                    } else {
                        String::new()
                    },
                    // http-api.md §7.3
                    protocol_version: "3".to_owned(),
                    voter: voters.contains(id),
                })
                .collect();
            servers
        };
        // rpc.md §9.16 n: `Index` 0.
        let reply = RaftConfigurationResponse {
            index: 0,
            servers: Some(servers),
        };
        encode_reply(Method::OperatorRaftGetConfiguration, &reply)
    }

    /// Removes the server with `ID` (`by_id`) or `Address` from the membership with openraft's
    /// `change_membership`, and answers `{}` (ruling M4c-Q98).
    ///
    /// The not-found refusal reads this leader's membership without confirming the leadership
    /// (ruling M4c-Q79 does not apply): a deposed leader's membership holds every current member
    /// only while the membership never grows, which holds until M4d's reconcile adds servers.
    ///
    /// Through a follower, removing the leader answers the M4c-Q83 text though it committed: the
    /// follower sees the leader go before the reply comes (ruling M4c-Q120).
    pub(super) async fn remove_peer(&self, r: &RaftRemovePeerRequest, by_id: bool) -> Served {
        if let Some(reason) = self.halted() {
            return Err(refused("", ProposeError::Halted(reason)));
        }
        let found = {
            let m = self.0.raft.metrics();
            let m = m.borrow();
            if m.state != ServerState::Leader {
                return Err(Refusal::NotLeader);
            }
            let membership = m.membership_config.membership();
            let mut nodes = membership.nodes();
            let found = nodes.find(|(id, n)| {
                if by_id {
                    uuid::Uuid::from_u128(**id).to_string() == r.id
                } else {
                    n.addr == r.address
                }
            });
            found.map(|(id, _)| (*id, membership.voter_ids().any(|v| v == *id)))
        };
        let Some((id, voter)) = found else {
            let (what, value) = if by_id {
                ("id", &r.id)
            } else {
                ("address", &r.address)
            };
            // http-api.md §7.3, rpc.md §9.17 p
            return Err(ErrorReply::from(format!(
                "{what} {} was not found in the Raft configuration",
                quote(value)
            ))
            .into());
        };
        // ruling: M4c-Q98: removed, not kept as a learner.
        let ids = BTreeSet::from([id]);
        let change = if voter {
            ChangeMembers::RemoveVoters(ids)
        } else {
            ChangeMembers::RemoveNodes(ids)
        };
        // ruling: M4c-Q109: in a task of its own, so the uniform step follows the joint one
        // even when the hold ends or the client resets first; stopped by `shutdown` only.
        let (raft, stop) = (self.0.raft.clone(), self.0.stop.clone());
        let task = tokio::spawn(async move {
            stop.run_until_cancelled(raft.change_membership(change, false))
                .await
        });
        match task.await {
            Ok(Some(Ok(_))) => Ok(EMPTY_MAP.to_vec()),
            // ruling: M4c-Q83: it may have been appended, so it is not sent again; at
            // shutdown too (ruling M4c-Q110).
            Ok(None) | Err(_) => Err(Refusal::Changed),
            Ok(Some(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(_))))) => {
                Err(Refusal::Changed)
            }
            Ok(Some(Err(RaftError::APIError(ClientWriteError::ChangeMembershipError(e))))) => {
                Err(ErrorReply::from(membership_refusal(&e)).into())
            }
            Ok(Some(Err(e))) => Err(refused("", ProposeError::Raft(e.to_string()))),
        }
    }

    /// The stored configuration, or the defaults; no query meta (`rpc.md` §5.1).
    pub(super) fn autopilot_get(&self) -> Reply {
        let s = self.reader().snapshot();
        let config = s
            .autopilot_config()
            .map_or_else(autopilot_defaults, |c| (**c).clone());
        encode_reply(Method::OperatorAutopilotGetConfiguration, &config)
    }

    /// The state's bool: `false` without `CAS`, else whether it wrote (`rpc.md` §5.1, §9.17 q).
    pub(super) async fn autopilot_set(&self, r: &AutopilotSetConfigRequest) -> Served {
        let committed = self.propose(entry(MessageType::Autopilot, r)?).await;
        match committed.map_err(|e| refused("", e))?.applied {
            Applied::Bool(b) => Ok(encode_reply(Method::OperatorAutopilotSetConfiguration, &b)?),
            // ruling: M4c-Q39: bare.
            Applied::Error(text) => Err(ErrorReply::from(text).into()),
            other => Err(unexpected(&other).into()),
        }
    }

    /// The gates of `rpc.md` §9.13 at the `ModifyIndex` of `feature-gates-state`, else 1;
    /// blocking on table `SystemMetadata` (ruling M4c-Q40).
    pub(super) async fn feature_gate_get(&self, r: &FeatureGateGetRequest) -> Reply {
        let ((), meta) = self
            .read(r.min_query_index, r.max_query_time, |s, set| {
                set.table(Table::SystemMetadata);
                (
                    (),
                    s.system_metadata(GATES_STATE).map_or(1, |e| e.modify_index),
                )
            })
            .await;
        let reply = FeatureGateGetResponse {
            features: Some(gates(meta.index)),
            uninitialized: false,
            ..FeatureGateGetResponse::default()
        };
        encode_reply(Method::OperatorFeatureGateGet, &reply.with_meta(&meta))
    }
}
