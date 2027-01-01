//! `Operator.RaftGetConfiguration`, `RaftRemovePeerByID`, `RaftRemovePeerByAddress`,
//! `AutopilotGetConfiguration`, `AutopilotSetConfiguration`, `FeatureGateGet`, `FeatureGateSet` and
//! `Usage` (`rpc.md` §5.1, §9.13, §9.16 n, §9.17 p, q; `agent-operations.md` §11; `http-api.md`
//! §7.3, §7.4), and the leadership transfer of
//! gRPC `TransferLeader` (`rpc.md` §5.1, §9.14; ruling M4c-Q139).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_raft::openraft::{BasicNode, LogId, RaftMetrics, ServerState};
use kiyome_rpc::{CallError, EMPTY_MAP, ErrorReply, Reply};
use tokio::time::Instant;
use tokio_util::task::AbortOnDropHandle;
use unsu_fsm::{Applied, IGNORE_UNKNOWN_FLAG, MessageType};
use unsu_rpc::{Elect, GATES_NEED_ALL, Method, Request, UNKNOWN_GATE, encode_reply};
use unsu_state::{FeatureGates, Snapshot, Table, TableIndexFor as _};
use unsu_structs::go::duration::format_go;
use unsu_structs::go::quote;
use unsu_structs::{
    AutopilotConfig, AutopilotSetConfigRequest, FeatureGate, FeatureGateGetRequest,
    FeatureGateGetResponse, FeatureGateResult, FeatureGateSetRequest, FeatureGateSetResponse,
    FeatureGateSetting, FeatureGateStateRequest, RaftConfigurationResponse, RaftRemovePeerRequest,
    RaftServer, ServiceUsage, UsageRequest, UsageResponse,
};

use super::{Refusal, Served, WithMeta as _, entry, many, refused, unexpected};
use crate::forward::Peer;
use crate::health::SerfState;
use crate::server::stopped;
use crate::{MembershipError, ProposeError, Server};

/// What `RegistryDigest` of the gates is; what it is made of is not known (`agent-operations.md`
/// §11.3).
const REGISTRY_DIGEST: &str = "cf3cbf1998effcf4db1541ad6881b697cf84f503b46214b41d340389dad68a50";

/// The `Source` of a gate that an operator has set (`agent-operations.md` §11.2).
const OPERATOR: &str = "operator";

/// The kinds that are always counted (`agent-operations.md` §11.1).
const KINDS: [&str; 7] = [
    "api-gateway",
    NATIVE,
    "connect-proxy",
    "inference-gateway",
    "ingress-gateway",
    "mesh-gateway",
    "terminating-gateway",
];

/// An instance that is its own proxy counts as this kind.
const NATIVE: &str = "connect-native";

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

/// Whether the leader of `m` does not know that `id` has its log up to `index`; `false` for no
/// leader.
fn lacks(m: &RaftMetrics<u128, BasicNode>, id: u128, index: Option<u64>) -> bool {
    let matched =
        |r: &BTreeMap<_, Option<LogId<u128>>>| r.get(&id).copied().flatten().map(|l| l.index);
    m.replication.as_ref().is_some_and(|r| matched(r) < index)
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

/// What a gate is before it is set (`agent-operations.md` §11.2).
fn unset() -> FeatureGateResult {
    FeatureGateResult {
        desired_enabled: false,
        effective_enabled: false,
        eligible: true,
        source: "registry-default".to_owned(),
        reason: "default-disabled".to_owned(),
    }
}

/// The two gates of `rpc.md` §9.13 as `stored`, with `PolicyIndex` and `StatusIndex` `index`.
// ruling: M4c-Q40
fn gates(stored: &FeatureGates, index: u64) -> Vec<FeatureGate> {
    let gate = |name: &str, description: &str| {
        let is = stored.status.features.as_ref().and_then(|f| f.get(name));
        let is = is.cloned().unwrap_or_else(unset);
        FeatureGate {
            before_minimum_version: "disabled".to_owned(),
            default_enabled: false,
            description: description.to_owned(),
            desired_enabled: is.desired_enabled,
            effective_enabled: is.effective_enabled,
            eligible: is.eligible,
            min_version: "2.1.0".to_owned(),
            name: name.to_owned(),
            owner: "proxycfg".to_owned(),
            policy_index: index,
            reason: is.reason,
            source: is.source,
            stage: "experimental".to_owned(),
            status_index: index,
        }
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

/// The gate `name` as `stored`.
fn gate(stored: &FeatureGates, index: u64, name: &str) -> Result<FeatureGate, ErrorReply> {
    let mut gates = gates(stored, index).into_iter();
    let gate = gates.find(|g| g.name == name);
    // agent-operations.md §11.2
    gate.ok_or_else(|| ErrorReply::from(format!("{UNKNOWN_GATE}{}", quote(name))))
}

/// `stored` with the gate `name` set, and every other one as it is.
fn with_gate(mut stored: FeatureGates, name: &str, enabled: bool) -> FeatureGates {
    let reason = if enabled {
        "operator-enabled"
    } else {
        "operator-disabled"
    };
    let setting = FeatureGateSetting {
        enabled,
        source: OPERATOR.to_owned(),
    };
    let settings = stored.policy.settings.get_or_insert_default();
    settings.insert(name.to_owned(), setting);
    let features = stored.status.features.get_or_insert_default();
    for known in gates(&FeatureGates::default(), 0) {
        features.entry(known.name).or_insert_with(unset);
    }
    let result = FeatureGateResult {
        desired_enabled: enabled,
        effective_enabled: enabled,
        eligible: true,
        source: OPERATOR.to_owned(),
        reason: reason.to_owned(),
    };
    features.insert(name.to_owned(), result);
    REGISTRY_DIGEST.clone_into(&mut stored.status.registry_digest);
    stored
}

/// What `s` has, counted (`agent-operations.md` §11.1).
fn usage(s: &Snapshot) -> ServiceUsage {
    let mut names = HashSet::new();
    let mut kinds: IndexMap<String, i64> = KINDS.map(|k| (k.to_owned(), 0)).into_iter().collect();
    let (mut instances, mut billable) = (0, 0);
    for (_, service) in s.instances() {
        instances += 1;
        names.insert(&*service.service);
        let native = service.connect.native.then_some(NATIVE);
        for kind in native.into_iter().chain([&*service.kind]) {
            if let Some(n) = kinds.get_mut(kind) {
                *n += 1;
            }
        }
        // ruling: M13-Q17: no recording has a proxy or a gateway.
        if matches!(&*service.kind, "" | "typical") && service.service != "consul" {
            billable += 1;
        }
    }
    let count = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
    ServiceUsage {
        services: count(names.len()),
        service_instances: instances,
        connect_service_instances: Some(kinds),
        billable_service_instances: billable,
        nodes: count(s.nodes().count()),
    }
}

/// A server's leadership transfers (ruling M4d-Q87).
#[derive(Debug, Default)]
pub(crate) struct Transfers {
    /// One runs: this server holds client writes, consistent reads ([`Server::defers`]) and its
    /// own work ([`Server::unpaused`]).
    pub(crate) running: bool,
    /// Until then this server leads whatever the age of its quorum's last answer
    /// ([`Server::leads`]), while the heartbeats are paused: this server pauses them itself, so an
    /// old answer says nothing about a cut (ruling M5-Q38). It is the longest a transfer that began
    /// with a quorum can take, and ends with that transfer. Only a leave that waited for it keeps
    /// it, also for its own transfer, which may begin without one.
    pub(crate) exempt_until: Option<Instant>,
    /// Since when this server has sent no heartbeats. A leave keeps it, as `exempt_until`.
    paused_at: Option<Instant>,
    /// The next is refused until then.
    refused_until: Option<Instant>,
}

impl Transfers {
    /// Why none can begin now (unsu texts).
    fn refusal(&self) -> Option<String> {
        if self.running {
            return Some(IN_PROGRESS.to_owned());
        }
        let left = self.refused_until?.checked_duration_since(Instant::now())?;
        // Rounded up to a second.
        let left = left.checked_sub(Duration::from_nanos(1))?.as_secs() + 1;
        Some(format!(
            "the last leadership transfer did not complete; try again in {}",
            format_go(Duration::from_secs(left))
        ))
    }
}

/// How long the target of a transfer may take to answer the probe, and then to lead (ruling
/// M8-Q20; `http-api.md` §7.3).
pub(super) const TARGET_WAIT: Duration = Duration::from_secs(5);

// unsu text
const IN_PROGRESS: &str = "another leadership transfer is in progress";

/// `http-api.md` §7.3
const TRANSFER_TIMEOUT: &str = "leadership transfer timeout";

/// Nothing was asked of the target (ruling M8-Q25).
// unsu text
const TRANSFER_CHANGED: &str =
    "leadership transfer: the leader or the Raft configuration changed meanwhile; try again";

/// How long to wait before the next voter is asked when one cannot be (unsu value).
const NEXT_VOTER: Duration = Duration::from_millis(100);

/// The one running transfer (rulings M4c-Q139, M4d-Q87, M8-Q20). Dropped on every path, also with
/// a call the client reset, it resumes the heartbeats and what was held; if no other server leads
/// by then, it refuses the next transfer for `longest`, or for as long as this one took if that was
/// longer, so the leader's own work has at least as long as it was held back.
struct Transfer {
    server: Server,
    begun: Instant,
    longest: Duration,
}

impl Transfer {
    /// Refused while one runs or the last failed one is too recent.
    fn begin(server: &Server, longest: Duration) -> Result<Self, String> {
        let mut refused = None;
        // Inside the closure, so a transfer that ends at the same time does not undo it.
        server.0.transfers.send_if_modified(|t| {
            refused = t.refusal();
            if refused.is_none() {
                t.running = true;
            }
            refused.is_none()
        });
        refused.map_or_else(
            || {
                Ok(Self {
                    server: server.clone(),
                    begun: Instant::now(),
                    longest,
                })
            },
            Err,
        )
    }

    /// Sends no heartbeats from now on, until it ends within `longest`.
    fn pause(&self) {
        let inner = &self.server.0;
        let had_quorum = self.server.has_quorum(&inner.raft.metrics().borrow());
        inner.transfers.send_modify(|t| {
            t.paused_at.get_or_insert_with(Instant::now);
            if had_quorum {
                t.exempt_until = Some(Instant::now() + self.longest);
            }
            inner.raft.runtime_config().heartbeat(false);
        });
    }
}

impl Drop for Transfer {
    fn drop(&mut self) {
        let inner = &self.server.0;
        let moved = {
            let m = inner.raft.metrics();
            let m = m.borrow();
            self.server.known_leader(&m).is_some_and(|l| l != m.id)
        };
        let rest = self.longest.max(self.begun.elapsed());
        let until = (!moved).then(|| Instant::now() + rest);
        inner.transfers.send_modify(|t| {
            t.running = false;
            if !inner.leaving.load(Ordering::SeqCst) {
                t.exempt_until = None;
                t.paused_at = None;
            }
            t.refused_until = until;
            inner.raft.runtime_config().heartbeat(true);
        });
    }
}

impl Server {
    /// How long a leader that leaves waits for another one after it pauses heartbeats: 3 ×
    /// `election_timeout_max` (ruling M4c-Q139).
    pub(crate) fn transfer_bound(&self) -> Duration {
        self.lease().saturating_mul(3)
    }

    /// openraft's lease: a voter refuses its vote for so long after it last heard a leader, and
    /// a leader after its own election.
    fn lease(&self) -> Duration {
        Duration::from_millis(self.0.raft.config().election_timeout_max)
    }

    /// What a follower's lease can last once the heartbeats pause: the last request can be under
    /// way for one `heartbeat_interval`.
    pub(super) fn lease_after_pause(&self) -> Duration {
        self.lease().saturating_add(Duration::from_millis(
            self.0.raft.config().heartbeat_interval,
        ))
    }

    /// The most that [`Server::transfer_leader`] takes: a lease, the probe, the end of what is under
    /// way, and the target's election.
    pub(crate) fn longest_transfer(&self) -> Duration {
        self.lease_after_pause()
            .saturating_add(TARGET_WAIT.saturating_mul(3))
    }

    /// Whether this server, leading, refuses each transfer because the last one has just failed
    /// (ruling M4d-Q87).
    pub(crate) fn cools_down(&self) -> bool {
        let leads = self.0.raft.metrics().borrow().state == ServerState::Leader;
        let until = self.0.transfers.borrow().refused_until;
        leads && until.is_some_and(|until| until > Instant::now())
    }

    /// Hands the leadership to the server `id`, or without one to the voter with the longest log,
    /// as `TransferLeader` asks (rulings M4c-Q139, M8-Q7, Q20). First come the refusals: the texts
    /// of `rpc.md` §5.1 and of a target that gossip shows as failed or left, then another transfer
    /// that runs or has just failed (ruling M4d-Q87). Then the target has to answer a probe; until
    /// then nothing is held. Entries and membership changes that are under way end first, and what
    /// this decided on must still hold (ruling M8-Q25). Then the target is asked to call an
    /// election: with two or three voters at once, as its own vote and this server's are a
    /// majority, else when the leases of the other voters have ended. It has [`TARGET_WAIT`] to
    /// lead.
    /// The `Err` is the `grpc-message`.
    pub(crate) async fn transfer_leader(&self, id: Option<&str>) -> Result<(), String> {
        // An empty `ID` is an absent one in protobuf.
        let id = id.filter(|id| !id.is_empty());
        let mut others = self.other_voters();
        // rpc.md §5.1, http-api.md §7.3
        if let Some(id) = id {
            let me = self.0.raft.metrics().borrow().id;
            if id == uuid::Uuid::from_u128(me).to_string() {
                return Err("cannot transfer leadership to itself".to_owned());
            }
            others.retain(|v| uuid::Uuid::from_u128(v.id).to_string() == id);
            let gone = |v: &Peer| {
                let health = self.health_state().servers;
                health
                    .iter()
                    .any(|s| s.id == v.id && matches!(s.serf, SerfState::Failed | SerfState::Left))
            };
            if others.first().is_none_or(gone) {
                return Err(format!("Could not find address for server id {id}"));
            }
        }
        if others.is_empty() {
            return Err("cannot find peer".to_owned());
        }
        if let Some(refused) = self.0.transfers.borrow().refusal() {
            return Err(refused);
        }
        // Nothing is held before the target answers, but one call at a time asks the voters.
        let Ok(probing) = self.0.probing.try_lock() else {
            return Err(IN_PROGRESS.to_owned());
        };
        let term = self.0.raft.metrics().borrow().current_term;
        let few = self.few_voters();
        if few {
            tokio::time::sleep_until(self.own_lease_ends().await).await;
        }
        let target = self.first_that_answers(others).await?;
        let lease = if few {
            Duration::ZERO
        } else {
            self.lease_after_pause()
        };
        let transfer = Transfer::begin(self, lease.saturating_add(TARGET_WAIT))?;
        drop(probing);
        let changed = || {
            let m = self.0.raft.metrics();
            let m = m.borrow();
            let mut voters = m.membership_config.membership().voter_ids();
            m.state != ServerState::Leader
                || m.current_term != term
                || voters.all(|v| v != target.id)
        };
        let ask = async {
            // Membership changes and entries that were taken before the hold: they renew leases,
            // and a target without the last one would lose the vote of this server. The guards keep
            // out any other.
            let ready = async {
                let change = self.membership_lock().lock().await;
                let lane = self.0.lane.write().await;
                // A target that is removed never has it.
                while self.is_behind(target.id) && !changed() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                (change, lane)
            };
            let Ok(_guards) = tokio::time::timeout(TARGET_WAIT, ready).await else {
                return TRANSFER_TIMEOUT;
            };
            if changed() || self.few_voters() != few {
                return TRANSFER_CHANGED;
            }
            if !few {
                // Only now: until here the leases need not end.
                transfer.pause();
            }
            let elected = async {
                tokio::time::sleep(lease).await;
                self.has_the_log(target.id).await;
                match self.elect(&target, true, TARGET_WAIT).await {
                    // It will not, or is gone.
                    Err(CallError::Remote(_) | CallError::Io(_)) => {}
                    _ => std::future::pending().await,
                }
            };
            let _ = tokio::time::timeout(transfer.longest, elected).await;
            TRANSFER_TIMEOUT
        };
        // `ask` ends before that.
        let deadline = Instant::now() + self.longest_transfer();
        tokio::select! {
            leader = self.another_leads(deadline) => match leader {
                Some(l) if id.is_some() && l != target.id => {
                    // unsu text
                    let l = uuid::Uuid::from_u128(l);
                    Err(format!("leadership transfer: another server leads: {l}"))
                }
                Some(_) => Ok(()),
                None => Err(self.not_transferred(TRANSFER_TIMEOUT.to_owned())),
            },
            failed = ask => {
                if failed == TRANSFER_CHANGED {
                    // Nothing was asked: the next one may come at once.
                    drop(transfer);
                    self.0.transfers.send_modify(|t| t.refused_until = None);
                }
                Err(failed.to_owned())
            }
        }
    }

    /// The other voters, those first that the health loop shows healthy, and of these the one with
    /// the longest log.
    fn other_voters(&self) -> Vec<Peer> {
        let health = self.health_state().servers;
        let healthy = |id| health.iter().any(|s| s.id == id && s.healthy);
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let membership = m.membership_config.membership();
        let has = |id| m.replication.as_ref().and_then(|r| *r.get(&id)?);
        let mut others: Vec<Peer> = membership
            .voter_ids()
            .filter(|id| *id != m.id)
            .filter_map(|id| {
                let addr = membership.get_node(&id)?.addr.clone();
                Some(Peer { id, addr })
            })
            .collect();
        others.sort_by_key(|v| std::cmp::Reverse((healthy(v.id), has(v.id))));
        others
    }

    /// Whether one voter and this server are a majority: this server, leading, renews its own lease
    /// by nothing, so it votes for the other one while the leases of the rest still run (ruling
    /// M8-Q20).
    fn few_voters(&self) -> bool {
        let m = self.0.raft.metrics();
        let m = m.borrow();
        m.membership_config.membership().voter_ids().count() <= 3
    }

    /// When this server votes for another one: a lease after its election.
    async fn own_lease_ends(&self) -> Instant {
        let lease = self.lease();
        // What is left goes by Raft's clock, which in a simulation is not the caller's.
        let left = self.0.raft.with_raft_state(move |state| {
            let ends = state.vote_last_modified()? + lease;
            Some(ends.saturating_duration_since(Instant::now()))
        });
        let left = left.await.ok().flatten().unwrap_or_default();
        Instant::now() + left
    }

    /// Waits until the voter `id` has all of this server's log, or this server leads no more. The
    /// metrics then show what has applied before.
    async fn has_the_log(&self, id: u128) {
        while self.is_behind(id) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn is_behind(&self, id: u128) -> bool {
        // An entry has applied some time before the metrics show it.
        let applied = self.0.machine.applied();
        let m = self.0.raft.metrics();
        let m = m.borrow();
        m.last_applied < applied || lacks(&m, id, m.last_log_index)
    }

    /// The first of `voters` that answers a probe and has what this server's log has now. All are
    /// asked at once, and one that refuses again until [`TARGET_WAIT`] ends: it may just start, or
    /// not have the group's ID yet.
    async fn first_that_answers(&self, voters: Vec<Peer>) -> Result<Peer, String> {
        let last = self.0.raft.metrics().borrow().last_log_index;
        let asked: Vec<_> = voters
            .into_iter()
            .map(|voter| {
                let this = self.clone();
                AbortOnDropHandle::new(tokio::spawn(async move {
                    let answers = async {
                        while this.elect(&voter, false, TARGET_WAIT).await.is_err() {
                            tokio::time::sleep(NEXT_VOTER).await;
                        }
                        // Else the hold would wait for it.
                        while lacks(&this.0.raft.metrics().borrow(), voter.id, last) {
                            tokio::time::sleep(NEXT_VOTER).await;
                        }
                    };
                    let answered = tokio::time::timeout(TARGET_WAIT, answers).await;
                    answered.map(|()| voter)
                }))
            })
            .collect();
        for answer in asked {
            if let Ok(Ok(voter)) = answer.await {
                return Ok(voter);
            }
        }
        Err(TRANSFER_TIMEOUT.to_owned())
    }

    /// Calls `Unsu.Elect` on `voter`: it calls an election, or without `now` only says that it can.
    async fn elect(&self, voter: &Peer, now: bool, wait: Duration) -> Result<Vec<u8>, CallError> {
        let method = format!("{}@{}", Method::UnsuElect.name(), self.target(voter));
        let body = {
            let m = self.0.raft.metrics();
            let m = m.borrow();
            let (leader, term) = (m.id.to_be_bytes(), m.current_term);
            Request::UnsuElect(Elect { leader, term, now }).encode()
        };
        let body = body.map_err(|e| CallError::Remote(e.text))?;
        self.0
            .forward
            .call_to(&voter.addr, &method, &body, wait)
            .await
    }

    /// `Unsu.Elect` here: refused by a server that cannot win an election, and to anybody but the
    /// leader that it follows now (ruling M8-Q25): the call ends that leader's term.
    pub(super) async fn elect_me(&self, r: &Elect) -> Served {
        let follows = {
            let m = self.0.raft.metrics();
            let m = m.borrow();
            let voter = m
                .membership_config
                .membership()
                .voter_ids()
                .any(|v| v == m.id);
            let leader = u128::from_be_bytes(r.leader);
            voter
                && leader != m.id
                && self.known_leader(&m) == Some(leader)
                && m.current_term == r.term
        };
        if !follows || self.0.leaving.load(Ordering::SeqCst) || self.halted().is_some() {
            // unsu text
            return Err(ErrorReply::from("this server cannot take the leadership").into());
        }
        if r.now {
            // unsu text
            tracing::info!("calling an election, as the leader hands over to this server");
            let asked = self.0.raft.trigger().elect().await;
            asked.map_err(|e| ErrorReply::from(e.to_string()))?;
        }
        Ok(EMPTY_MAP.to_vec())
    }

    /// Waits until `deadline` for another leader; `None` also when Raft stops.
    async fn another_leads(&self, deadline: Instant) -> Option<u128> {
        self.wait_for(deadline, |m| self.known_leader(m).filter(|l| *l != m.id))
            .await
    }

    /// `text`, unless Raft has stopped.
    fn not_transferred(&self, text: String) -> String {
        if stopped(&self.0.raft.metrics()).is_some() {
            // unsu text
            return "leadership transfer did not complete: Raft stopped".to_owned();
        }
        text
    }

    /// Steps down because this server is going away (`server.md` §9.7; rulings M4d-Q107, M8-Q7): it
    /// pauses the heartbeats and asks the other voters in turn to call an election, the one with
    /// the longest log first; any may win. It waits for a running transfer and ignores the cooldown
    /// after a failed one. One [`Server::transfer_bound`] covers that wait too. `Ok` without a
    /// transfer when this server does not lead or is the only voter. From the start of it, and for
    /// good, this server takes no calls as the leader that would renew the followers' leases
    /// ([`Server::defers`]), sends no heartbeats and starts no election; it still votes and takes
    /// entries.
    ///
    /// # Errors
    /// No other server leads within the bound.
    pub(crate) async fn hand_over(&self) -> Result<(), String> {
        self.0.leaving.store(true, Ordering::SeqCst);
        // The tick drives heartbeats and the step-down of a removed leader. `leaving` holds the
        // elections back.
        self.0.raft.runtime_config().tick(false);
        let paused = Instant::now();
        let bound = self.transfer_bound();
        // unsu text
        let failed = || {
            let bound = format_go(bound);
            self.not_transferred(format!(
                "leadership transfer did not complete within {bound}"
            ))
        };
        let deadline = paused + bound;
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
            if let Ok(transfer) = Transfer::begin(self, bound) {
                transfer.pause();
                break transfer;
            }
            let ended = tokio::time::timeout_at(deadline, self.unpaused()).await;
            ended.map_err(|_| failed())?;
        };
        tokio::select! {
            leader = self.another_leads(deadline) => leader.map(drop).ok_or_else(failed),
            never = self.ask_in_turn(paused) => match never {},
        }
    }

    /// Asks the other voters in turn to call an election, when the leases of those that got the last
    /// heartbeat before `paused` have ended.
    async fn ask_in_turn(&self, paused: Instant) -> std::convert::Infallible {
        let start = if self.few_voters() {
            self.own_lease_ends().await
        } else {
            // A transfer that this leave waited for paused them before.
            let before = self.0.transfers.borrow().paused_at;
            before.map_or(paused, |at| at.min(paused)) + self.lease_after_pause()
        };
        tokio::time::sleep_until(start).await;
        // As in a transfer, but a change that does not end stops no leave.
        let _change = tokio::time::timeout(TARGET_WAIT, self.membership_lock().lock()).await;
        let _lane = self.0.lane.write().await;
        let round = Duration::from_millis(self.0.raft.config().election_timeout_min);
        loop {
            for voter in self.other_voters() {
                let asked =
                    !self.is_behind(voter.id) && self.elect(&voter, true, round).await.is_ok();
                tokio::time::sleep(if asked { round } else { NEXT_VOTER }).await;
            }
            // Without another voter too.
            tokio::time::sleep(NEXT_VOTER).await;
        }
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
                    // http-api.md §7.3; ruling: M8-Q8
                    leader: self.known_leader(&m) == Some(*id) && (*id != m.id || self.leads(&m)),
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
        match self.remove_server_now(id, |m| named(m, r, by_id)).await {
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

    /// The gates of `rpc.md` §9.13, or that of `Name`, at the `ModifyIndex` of their state, else 1;
    /// blocking on table `SystemMetadata` (ruling M4c-Q40).
    pub(super) async fn feature_gate_get(&self, r: &FeatureGateGetRequest) -> Reply {
        if !r.name.is_empty() {
            gate(&FeatureGates::default(), 0, &r.name)?;
        }
        let (stored, meta) = self
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
                set.table(Table::SystemMetadata);
                s.feature_gates()
            })
            .await;
        let features = if r.name.is_empty() {
            gates(&stored, meta.index)
        } else {
            vec![gate(&stored, meta.index, &r.name)?]
        };
        let reply = FeatureGateGetResponse {
            features: Some(features),
            uninitialized: false,
            ..FeatureGateGetResponse::default()
        };
        encode_reply(Method::OperatorFeatureGateGet, &reply.with_meta(&meta))
    }

    /// Sets one gate (`agent-operations.md` §11.2), if the index is the one asked for and no older
    /// server has to apply it (rulings M13-Q16, Q16a).
    pub(super) async fn feature_gate_set(&self, r: &FeatureGateSetRequest) -> Served {
        let reply = |applied, stored: &FeatureGates, index| {
            let feature = gate(stored, index, &r.name)?;
            let reply = FeatureGateSetResponse { applied, feature };
            encode_reply(Method::OperatorFeatureGateSet, &reply)
        };
        gate(&FeatureGates::default(), 0, &r.name)?;
        let mut new = FeatureGates::default();
        // The `Err` is the answer where nothing is written.
        let build = |s: &Snapshot, _| {
            let (stored, last) = s.feature_gates();
            let shown = last.max(1);
            if ![0, shown].contains(&r.expected_policy_index) {
                return Err(reply(false, &stored, shown));
            }
            let set = stored.policy.settings.as_ref();
            let set = set.and_then(|s| s.get(&r.name));
            if set.is_some_and(|s| s.enabled == r.enabled && s.source == OPERATOR) {
                return Err(reply(true, &stored, shown));
            }
            if !self.all_apply(MessageType::FeatureGates) {
                return Err(Err(ErrorReply::from(GATES_NEED_ALL)));
            }
            new = with_gate(stored, &r.name, r.enabled);
            let request = FeatureGateStateRequest {
                expected_policy_index: last,
                expected_status_index: last,
                policy: new.policy.clone(),
                status: new.status.clone(),
            };
            let mut entry = entry(MessageType::FeatureGates, &request).map_err(Err)?;
            // agent-operations.md §11.3
            if let Some(kind) = entry.first_mut() {
                *kind |= IGNORE_UNKNOWN_FLAG;
            }
            Ok(entry)
        };
        match self
            .propose_built(build)
            .await
            .map_err(|e| refused("", e))?
        {
            Err(answer) => Ok(answer?),
            Ok(committed) => match committed.applied {
                Applied::Bool(true) => Ok(reply(true, &new, committed.index)?),
                other => Err(unexpected(&other).into()),
            },
        }
    }

    /// Whether each server is known to apply entries of `kind`, as of the last tick of the health loop,
    /// which has seen all nodes of the Raft configuration.
    fn all_apply(&self, kind: MessageType) -> bool {
        let health = self.health_state();
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let mut nodes = m.membership_config.membership().nodes();
        if self.0.joining.is_none() {
            // Without a pool nobody knows of others.
            return nodes.all(|(id, _)| *id == m.id);
        }
        health.log_version >= kind.since()
            && nodes.all(|(id, _)| health.servers.iter().any(|s| s.id == *id))
    }

    /// What this server has of this datacenter, whatever it is asked for (ruling M13-Q17).
    pub(super) async fn usage(&self, r: &UsageRequest) -> Reply {
        let long = many(self.reader().snapshot().instances());
        let (counted, meta) = self
            .read(r.min_query_index, r.max_query_time, long, |s, set| {
                set.table(Table::Nodes);
                set.table(Table::Services);
                (
                    usage(s),
                    s.table_index_for(&[Table::Nodes, Table::Services]),
                )
            })
            .await;
        let of = IndexMap::from([(self.0.config.datacenter.clone(), counted)]);
        let reply = UsageResponse {
            usage: Some(of),
            ..UsageResponse::default()
        };
        encode_reply(Method::OperatorUsage, &reply.with_meta(&meta))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kiyome_raft::openraft::{CommittedLeaderId, Membership, StoredMembership};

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

    // req: RFT-001, RFT-005
    #[test]
    fn voters_refuse_a_vote_only_while_their_lease_runs() {
        // What M8-Q7 and Q20 rest on; openraft 0.9.26.
        use crate::support::{Cluster, ELECTION_MAX, Opts, sim};

        for ended in [false, true] {
            let mut sim = sim(60);
            let c = Cluster::start(&mut sim, 5, &Opts::default());
            sim.client("test", async move {
                c.started().await?;
                let l = c.wait_leader(&c.all()).await?;
                let (s, x) = (c.server(l).unwrap(), l % 5 + 1);
                let target = c.server(x).unwrap();
                tokio::time::sleep(ELECTION_MAX).await;
                s.0.raft.runtime_config().heartbeat(false);
                if ended {
                    tokio::time::sleep(s.lease_after_pause()).await;
                }
                target.0.raft.trigger().elect().await?;
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(c.leader(&c.all()) == Some(x), ended);
                Ok(())
            });
            sim.run().unwrap();
        }
    }

    // req: RFT-001, RFT-005
    #[test]
    fn a_target_that_refuses_costs_no_more_than_the_wait_for_it() {
        // As a server that does not know the call does.
        use crate::support::{Cluster, Opts, node_id, sim, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 5, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let (s, target) = (c.server(l).unwrap(), c.server(l % 5 + 1).unwrap());
            let id = uuid::Uuid::from_u128(node_id(l % 5 + 1, 5)).to_string();
            let term = s.0.raft.metrics().borrow().current_term;
            let transfer = || {
                let (s, id) = (s.clone(), id.clone());
                tokio::spawn(async move {
                    let start = Instant::now();
                    (s.transfer_leader(Some(&id)).await, start.elapsed())
                })
            };
            let slack = Duration::from_millis(50);
            // From the start: nothing is held.
            target.0.leaving.store(true, Ordering::SeqCst);
            let refused = transfer();
            while !refused.is_finished() {
                assert!(!s.transferring());
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let (answer, took) = refused.await?;
            assert_eq!(answer, Err(TRANSFER_TIMEOUT.to_owned()));
            assert!(
                took >= TARGET_WAIT && took <= TARGET_WAIT + slack,
                "{took:?}"
            );
            // After the probe: the hold ends with its answer.
            target.0.leaving.store(false, Ordering::SeqCst);
            let refused = transfer();
            wait_until("the pause", || s.transferring()).await?;
            target.0.leaving.store(true, Ordering::SeqCst);
            let (answer, took) = refused.await?;
            assert_eq!(answer, Err(TRANSFER_TIMEOUT.to_owned()));
            assert!(took <= s.lease_after_pause() + 2 * slack, "{took:?}");
            assert!(!s.transferring());
            assert_eq!(c.leader(&c.all()), Some(l));
            assert_eq!(s.0.raft.metrics().borrow().current_term, term);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-001, RFT-005
    #[test]
    fn what_is_under_way_is_waited_for_with_heartbeats() {
        use crate::support::{Cluster, ELECTION_MAX, Opts, sim, wait_until};

        for n in [3, 5] {
            let mut sim = sim(120);
            let c = Cluster::start(&mut sim, n, &Opts::default());
            sim.client("test", async move {
                c.started().await?;
                let l = c.wait_leader(&c.all()).await?;
                let s = c.server(l).unwrap();
                // More than its own lease: the clock of the test is not that of the server.
                tokio::time::sleep(2 * ELECTION_MAX).await;
                let transfer = || {
                    let this = s.clone();
                    tokio::spawn(async move { this.transfer_leader(None).await })
                };
                // A write that passed the hold, but is not in the log yet; for too long.
                let lane = s.0.lane.read().await;
                let start = Instant::now();
                let failed = transfer();
                while !failed.is_finished() {
                    assert!(s.0.transfers.borrow().paused_at.is_none());
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(failed.await?, Err(TRANSFER_TIMEOUT.to_owned()));
                assert!(start.elapsed() <= TARGET_WAIT + Duration::from_millis(100));
                drop(lane);
                assert_eq!(c.leader(&c.all()), Some(l));
                tokio::time::sleep(s.longest_transfer()).await;
                // A membership change.
                let change = s.membership_lock().lock().await;
                let moves = transfer();
                wait_until("the hold", || s.transferring()).await?;
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert!(s.0.transfers.borrow().paused_at.is_none());
                assert_eq!(c.leader(&c.all()), Some(l));
                drop(change);
                assert_eq!(moves.await?, Ok(()));
                Ok(())
            });
            sim.run().unwrap();
        }
    }

    // req: RFT-001, RFT-005
    #[test]
    fn voters_added_while_a_transfer_waits_end_it() {
        // ruling: M8-Q25: two votes are no majority any more.
        use kiyome_raft::openraft::ChangeMembers;

        use crate::support::{Cluster, ELECTION_MAX, Opts, node_id, sim};

        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 5, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let (s, x) = (c.server(l).unwrap(), l % 5 + 1);
            let target = c.server(x).unwrap();
            let others = c.all().into_iter().filter(|i| ![l, x].contains(i));
            let added: BTreeSet<_> = others.take(2).map(|i| node_id(i, 5)).collect();
            let change = |to| s.0.raft.change_membership(to, true);
            change(ChangeMembers::RemoveVoters(added.clone())).await?;
            tokio::time::sleep(2 * ELECTION_MAX).await;
            let term = s.0.raft.metrics().borrow().current_term;
            // It answers the probe only after the change.
            target.0.leaving.store(true, Ordering::SeqCst);
            let (this, id) = (s.clone(), uuid::Uuid::from_u128(node_id(x, 5)).to_string());
            let asked = tokio::spawn(async move { this.transfer_leader(Some(&id)).await });
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!s.transferring());
            change(ChangeMembers::AddVoterIds(added)).await?;
            target.0.leaving.store(false, Ordering::SeqCst);
            assert_eq!(asked.await?, Err(TRANSFER_CHANGED.to_owned()));
            tokio::time::sleep(2 * ELECTION_MAX).await;
            assert_eq!(c.leader(&c.all()), Some(l));
            assert_eq!(s.0.raft.metrics().borrow().current_term, term);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-001, RFT-005
    #[test]
    fn a_target_removed_while_a_transfer_waits_ends_it_at_once() {
        use kiyome_raft::openraft::ChangeMembers;

        use crate::support::{Cluster, ELECTION_MAX, Opts, node_id, sim, wait_until};

        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 5, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let (s, x) = (c.server(l).unwrap(), node_id(l % 5 + 1, 5));
            tokio::time::sleep(2 * ELECTION_MAX).await;
            let change = s.membership_lock().lock().await;
            let (this, id) = (s.clone(), uuid::Uuid::from_u128(x).to_string());
            let asked = tokio::spawn(async move { this.transfer_leader(Some(&id)).await });
            wait_until("the hold", || s.transferring()).await?;
            let removed = ChangeMembers::RemoveVoters(BTreeSet::from([x]));
            s.0.raft.change_membership(removed, false).await?;
            drop(change);
            let start = Instant::now();
            assert_eq!(asked.await?, Err(TRANSFER_CHANGED.to_owned()));
            assert!(start.elapsed() <= Duration::from_millis(100));
            // Nothing was asked, so the next one may come at once.
            assert_eq!(s.transfer_leader(None).await, Ok(()));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-001, RFT-005
    #[test]
    fn a_leave_names_the_most_current_voter() {
        use crate::support::{Cluster, ELECTION_MAX, Opts, host, kv_set, node_id, sim};

        for n in [3, 5] {
            let mut sim = sim(60);
            let c = Cluster::start(&mut sim, n, &Opts::default());
            sim.client("test", async move {
                c.started().await?;
                let l = c.wait_leader(&c.all()).await?;
                let s = c.server(l).unwrap();
                // More than its own lease: the clock of the test is not that of the server.
                tokio::time::sleep(2 * ELECTION_MAX).await;
                let mut others = c.all();
                others.retain(|i| *i != l);
                // Only the one that would be the last without its log gets the last entries: the
                // node IDs descend.
                let x = others.remove(0);
                let most = if n == 3 { 1 } else { 2 };
                for y in &others[..most] {
                    turmoil::hold(host(l), host(*y));
                }
                c.propose(&[l], kv_set("k", b"v".to_vec())).await?;
                let start = Instant::now();
                s.hand_over().await?;
                let took = start.elapsed();
                let bound = if n == 3 {
                    Duration::ZERO
                } else {
                    s.lease_after_pause()
                };
                assert!(took <= bound + Duration::from_millis(100), "{n}: {took:?}");
                let leader = s.0.raft.metrics().borrow().current_leader.unwrap();
                let behind = others[..most].iter().any(|y| node_id(*y, n) == leader);
                assert!(!behind && (n == 5 || leader == node_id(x, n)));
                Ok(())
            });
            sim.run().unwrap();
        }
    }
}
