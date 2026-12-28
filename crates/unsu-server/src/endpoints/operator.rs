//! `Operator.RaftGetConfiguration`, `RaftRemovePeerByID`, `RaftRemovePeerByAddress`,
//! `AutopilotGetConfiguration`, `AutopilotSetConfiguration` and `FeatureGateGet` (`rpc.md`
//! §5.1, §9.13, §9.16 n, §9.17 p, q; `http-api.md` §7.3, §7.4), and the leadership transfer of
//! gRPC `TransferLeader` (`rpc.md` §5.1, §9.14; ruling M4c-Q139).

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use kiyome_raft::openraft::{BasicNode, RaftMetrics, ServerState};
use kiyome_rpc::{EMPTY_MAP, ErrorReply, Reply};
use tokio::time::Instant;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, Request, encode_reply};
use unsu_state::Table;
use unsu_structs::go::duration::format_go;
use unsu_structs::go::quote;
use unsu_structs::{
    AutopilotConfig, AutopilotSetConfigRequest, FeatureGate, FeatureGateGetRequest,
    FeatureGateGetResponse, RaftConfigurationResponse, RaftRemovePeerRequest, RaftServer,
};

use super::{Refusal, Served, WithMeta as _, entry, refused, unexpected};
use crate::server::stopped;
use crate::{MembershipError, ProposeError, Server};

/// The system-metadata key whose `ModifyIndex` the feature gates report (`snapshot.md` §5;
/// ruling M4c-Q40).
const GATES_STATE: &str = "feature-gates-state";

/// The nanoseconds of one second.
const SECOND: i64 = 1_000_000_000;

/// The member of `m`'s Raft configuration that `r` names by `ID` (`by_id`) or by `Address`.
fn named(m: &RaftMetrics<u128, BasicNode>, r: &RaftRemovePeerRequest, by_id: bool) -> Option<u128> {
    let mut nodes = m.membership_config.membership().nodes();
    let found = nodes.find(|(id, n)| {
        if by_id {
            uuid::Uuid::from_u128(**id).to_string() == r.id
        } else {
            n.addr == r.address
        }
    });
    found.map(|(id, _)| *id)
}

/// The member of `m`'s newest Raft configuration that `request` removes; `None` for another
/// request.
pub(super) fn removal_target(m: &RaftMetrics<u128, BasicNode>, request: &Request) -> Option<u128> {
    match request {
        Request::OperatorRaftRemovePeerById(r) => named(m, r, true),
        Request::OperatorRaftRemovePeerByAddress(r) => named(m, r, false),
        _ => None,
    }
}

/// Whether `id` is in the Raft configuration of `m`. `None` while that is not known to be
/// committed: a new leader could still take it back.
fn committed_member(m: &RaftMetrics<u128, BasicNode>, id: u128) -> Option<bool> {
    // What is applied is committed.
    (*m.membership_config.log_id() <= m.last_applied)
        .then(|| m.membership_config.membership().get_node(&id).is_some())
}

/// Autopilot's configuration before any write: `http-api.md` §7.4, `rpc.md` §9.17 q.
// ruling: M4c-Q99: `CreateIndex` and `ModifyIndex` 0 until `autopilot-config` writes it
// (ruling M4d-Q54).
#[must_use]
pub fn autopilot_defaults() -> AutopilotConfig {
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

/// A server's leadership transfers (ruling M4d-Q87).
#[derive(Debug, Default)]
pub(crate) struct Transfers {
    /// One runs, and holds the heartbeats paused (ruling M4c-Q139).
    pub(crate) running: bool,
    /// Until then this server leads whatever the age of its quorum's last answer
    /// ([`Server::leads`]), while the heartbeats are paused: this server pauses them itself, so an
    /// old answer says nothing about a cut (ruling M5-Q38). It is one [`Server::transfer_bound`]
    /// from the start of a transfer that began with a quorum, and ends with that transfer. Only a
    /// leave that waited for it keeps it, also for its own transfer, which may begin without one.
    pub(crate) exempt_until: Option<Instant>,
    /// The next is refused until then.
    refused_until: Option<Instant>,
}

/// The one running transfer, heartbeats paused (rulings M4c-Q139, M4d-Q87). Dropped on every
/// path, also with a call the client reset, it resumes them; if no other server leads by then,
/// it refuses the next transfer for one [`Server::transfer_bound`], so the leader's own work
/// has at least as long as the pause held it back.
struct Transfer(Server);

impl Transfer {
    /// Refused while one runs or the last failed one is too recent (unsu texts).
    fn begin(server: &Server) -> Result<Self, String> {
        let now = Instant::now();
        let had_quorum = server.has_quorum(&server.0.raft.metrics().borrow());
        let mut refused = None;
        // Inside the closure, so a transfer that ends at the same time does not undo it.
        server.0.transfers.send_if_modified(|t| {
            let left = t
                .refused_until
                .map(|until| until.saturating_duration_since(now));
            if t.running {
                refused = Some("another leadership transfer is in progress".to_owned());
            } else if let Some(left) = left.filter(|left| !left.is_zero()) {
                // Rounded up to a second.
                let left = left.saturating_sub(Duration::from_nanos(1)).as_secs() + 1;
                refused = Some(format!(
                    "the last leadership transfer did not complete; try again in {}",
                    format_go(Duration::from_secs(left))
                ));
            } else {
                t.running = true;
                if had_quorum {
                    t.exempt_until = Some(now + server.transfer_bound());
                }
                server.0.raft.runtime_config().heartbeat(false);
            }
            refused.is_none()
        });
        refused.map_or_else(|| Ok(Self(server.clone())), Err)
    }
}

impl Drop for Transfer {
    fn drop(&mut self) {
        let moved = {
            let m = self.0.0.raft.metrics();
            let m = m.borrow();
            m.current_leader.is_some_and(|l| l != m.id)
        };
        let until = (!moved).then(|| Instant::now() + self.0.transfer_bound());
        let inner = &self.0.0;
        inner.transfers.send_modify(|t| {
            t.running = false;
            if !inner.leaving.load(Ordering::SeqCst) {
                t.exempt_until = None;
            }
            t.refused_until = until;
            inner.raft.runtime_config().heartbeat(true);
        });
    }
}

impl Server {
    /// How long a leader waits for another leader after it pauses heartbeats: 3 ×
    /// `election_timeout_max` (ruling M4c-Q139).
    pub(crate) fn transfer_bound(&self) -> Duration {
        Duration::from_millis(self.0.raft.config().election_timeout_max).saturating_mul(3)
    }

    /// Whether this server, leading, refuses each transfer because the last one has just failed
    /// (ruling M4d-Q87).
    pub(crate) fn cools_down(&self) -> bool {
        let leads = self.0.raft.metrics().borrow().state == ServerState::Leader;
        let until = self.0.transfers.borrow().refused_until;
        leads && until.is_some_and(|until| until > Instant::now())
    }

    /// Steps down from the leadership as `TransferLeader` asks (ruling M4c-Q139): refuses with
    /// the texts of `rpc.md` §5.1 first, then while another transfer runs or right after a failed
    /// one (ruling M4d-Q87); then pauses heartbeats until the metrics show another leader, for at
    /// most 3 × `election_timeout_max`. With an `id`, any other server may win.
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
        let _transfer = Transfer::begin(self)?;
        self.another_leads(Instant::now() + self.transfer_bound())
            .await
    }

    /// Waits until `deadline`, one [`Server::transfer_bound`] after the start, for another leader.
    async fn another_leads(&self, deadline: Instant) -> Result<(), String> {
        let moved = self.wait_for(deadline, |m| m.current_leader.filter(|l| *l != m.id));
        moved
            .await
            .map(|_| ())
            .ok_or_else(|| self.not_transferred())
    }

    fn not_transferred(&self) -> String {
        // unsu texts
        if stopped(&self.0.raft.metrics()).is_some() {
            return "leadership transfer did not complete: Raft stopped".to_owned();
        }
        format!(
            "leadership transfer did not complete within {}",
            format_go(self.transfer_bound())
        )
    }

    /// Steps down because this server is going away (`server.md` §9.7; ruling M4d-Q107), as
    /// [`Server::transfer_leader`] without an `id` does, but it waits for a running transfer and
    /// ignores the cooldown after a failed one. One [`Server::transfer_bound`] covers that wait
    /// too: heartbeats are paused during it as well. `Ok` without a transfer when this server does
    /// not lead or is the only voter. From the start of it, and for good, this server takes no
    /// calls as the leader that would renew the followers' leases ([`Server::defers`]), sends no
    /// heartbeats and starts no election; it still votes and takes entries.
    ///
    /// # Errors
    /// No other server leads within the bound.
    pub(crate) async fn hand_over(&self) -> Result<(), String> {
        self.0.leaving.store(true, Ordering::SeqCst);
        // Not `elect(false)`: that switch is `kiyome_raft::respond`'s, which sets it back after an
        // install. The tick drives elections, heartbeats and the step-down of a removed leader.
        self.0.raft.runtime_config().tick(false);
        let deadline = Instant::now() + self.transfer_bound();
        let _transfer = loop {
            {
                let m = self.0.raft.metrics();
                let m = m.borrow();
                let mut voters = m.membership_config.membership().voter_ids();
                if m.state != ServerState::Leader || voters.all(|v| v == m.id) {
                    return Ok(());
                }
            }
            // ruling: M4d-Q107
            self.0.transfers.send_modify(|t| t.refused_until = None);
            // Refused only while one runs; another can begin again before this one does.
            if let Ok(transfer) = Transfer::begin(self) {
                break transfer;
            }
            let ended = tokio::time::timeout_at(deadline, self.unpaused()).await;
            ended.map_err(|_| self.not_transferred())?;
        };
        self.another_leads(deadline).await
    }

    /// The membership in its order, with this server's `last_log_index`. The names of the others
    /// are those of the health loop: empty for a server that has no LAN member.
    pub(super) fn raft_configuration(&self) -> Reply {
        let health = self.health_state().servers;
        let name = |id| health.iter().find(|s| s.id == id).map(|s| s.name.clone());
        let servers = {
            // Copied out, the guard dropped before anything else borrows.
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
                    node: if *id == m.id {
                        self.0.config.node_name.clone()
                    } else {
                        name(*id).unwrap_or_default()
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

    /// Removes the server with `ID` (`by_id`) or `Address` from the membership with
    /// [`Server::remove_server_now`], and answers `{}` (ruling M4c-Q98).
    ///
    /// The not-found refusal comes only after `ensure_linearizable` confirmed the leadership
    /// (ruling M4d-Q23): a deposed leader's membership may lack a server the reconciler added
    /// since. A failed confirmation is [`Refusal::NotLeader`], so the call is routed again.
    ///
    /// Through a follower, removing the leader is answered by [`Server::removal_committed`]: the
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
            named(&m, r, by_id)
        };
        let Some(id) = found else {
            // ruling: M4d-Q23
            if self.0.raft.ensure_linearizable().await.is_err() {
                return Err(Refusal::NotLeader);
            }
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
        // ruling: M4d-Q61: refused, not queued, while another change holds the lock.
        match self.remove_server_now(id).await {
            Ok(()) => Ok(EMPTY_MAP.to_vec()),
            Err(MembershipError::Refused(text)) => Err(ErrorReply::from(text).into()),
            Err(MembershipError::Propose(e)) => Err(refused("", e)),
        }
    }

    /// Whether the removal of `id`, whose leader went away during the call, has committed: `id`
    /// is out of the committed configuration here. Waits for that until a leader's term has
    /// an applied entry here, which tells what the old leader committed, but at most for the hold.
    // ruling: M4c-Q120 (amended)
    pub(super) async fn removal_committed(&self, id: u128) -> bool {
        let hold = self.0.config.performance.rpc_hold_timeout;
        self.wait_for(Instant::now() + hold, |m| {
            let term = m.last_applied.map(|id| id.leader_id.term);
            let synced = self.leader_of(m).is_some() && term == Some(m.current_term);
            let member = committed_member(m, id)?;
            (!member || synced).then_some(!member)
        })
        .await
        .unwrap_or(false)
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
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use kiyome_raft::openraft::{CommittedLeaderId, LogId, Membership, StoredMembership};

    use super::*;

    // req: WIRE-004
    #[test]
    fn only_a_committed_configuration_tells_of_a_removal() {
        let at = |index| Some(LogId::new(CommittedLeaderId::new(1, 1), index));
        let metrics = |applied, configured, members: &[(u128, &str)]| {
            let nodes = members.iter().map(|&(i, addr)| (i, BasicNode::new(addr)));
            let nodes: BTreeMap<_, _> = nodes.collect();
            let voters = nodes.keys().copied().collect();
            let mut m = RaftMetrics::new_initial(1);
            m.last_applied = at(applied);
            m.membership_config = Arc::new(StoredMembership::new(
                at(configured),
                Membership::new(vec![voters], nodes),
            ));
            m
        };
        let both = [(1, "s1"), (2, "s2")];
        let r = Box::new(RaftRemovePeerRequest {
            id: uuid::Uuid::from_u128(2).to_string(),
            address: "s2".to_owned(),
            ..RaftRemovePeerRequest::default()
        });
        for request in [
            Request::OperatorRaftRemovePeerById(r.clone()),
            Request::OperatorRaftRemovePeerByAddress(r),
        ] {
            let target = |m| removal_target(&m, &request);
            // ruling: M4c-Q120 (amended): in the newest configuration, committed or not.
            assert_eq!(target(metrics(5, 5, &both)), Some(2));
            assert_eq!(target(metrics(5, 6, &both)), Some(2));
            assert_eq!(target(metrics(5, 5, &both[..1])), None);
        }
        let other = Request::StatusRaftStats;
        assert_eq!(removal_target(&metrics(5, 5, &both), &other), None);

        let member = |m| committed_member(&m, 2);
        assert_eq!(member(metrics(5, 5, &both)), Some(true));
        assert_eq!(member(metrics(5, 5, &both[..1])), Some(false));
        // The entry that removes it is here, but not committed.
        assert_eq!(member(metrics(5, 6, &both[..1])), None);
        // A new leader gave it another address: still a member.
        assert_eq!(member(metrics(5, 5, &[both[0], (2, "s9")])), Some(true));
    }
}
