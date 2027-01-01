//! The autopilot health loop (`server.md` §9.1 to §9.3, `rpc.md` §9.19; ruling M4d-Q53): every
//! server, followers included, asks each other node of the Raft membership for
//! `Status.RaftStats` every interval and keeps the health of each, which `Operator.ServerHealth`
//! and `Operator.AutopilotState` answer from.
//!
//! Cadence: a tick lasts until its slowest poll ends, at most [`poll_timeout`] per batch of
//! [`POLLS_IN_FLIGHT`], and the next tick starts one interval after it ends. So each member is
//! polled at most once per interval, and with one member that never answers every server's
//! figures refresh about every two intervals (4 s) instead of two seconds; with more than 16,
//! one poll timeout more per further batch of 16.
//!
//! The replies hold the last tick: for up to one tick after a leader change, the new leader's
//! replies may still name the old leader as `Leader` (and order `Voters` by it).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_core::Clock;
use kiyome_gossip::MemberStatus;
use kiyome_raft::openraft::ServerState;
use kiyome_rpc::{CallError, EMPTY_MAP};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use unsu_fsm::MessageType;
use unsu_rpc::Method;
use unsu_structs::go::GoTime;
use unsu_structs::go::duration::parse_go_signed;
use unsu_structs::{AutopilotConfig, RaftStats};

use crate::Server;
use crate::gossip::{self, MemberView};
use crate::group::Groups;
use crate::leader::Members;
use crate::raft::logged;
use crate::reconcile::{ServerMember, server_member};

/// How often the health of the servers is recomputed (`server.md` §10).
pub(crate) const HEALTH_INTERVAL: Duration = Duration::from_secs(2);

/// The same with `-dev` (`config.md` §9.5).
pub(crate) const DEV_HEALTH_INTERVAL: Duration = Duration::from_millis(10);

/// The most `Status.RaftStats` polls a server has in flight (unsu value).
// ruling: M4d-Q53
pub(crate) const POLLS_IN_FLIGHT: usize = 16;

/// The decode budget of a `Status.RaftStats` reply, in `kiyome_codec` units (unsu value): any
/// Raft member answers it, and it holds three keys.
// ruling: M4d-Q53
const STATS_MAX_ELEMENTS: u64 = 256;

/// The shortest time a poll is given (unsu value), so the 10 ms `-dev` interval does not time
/// out every poll over a real link.
// ruling: M4d-Q53
const POLL_TIMEOUT_MIN: Duration = Duration::from_secs(1);

/// How long one poll may take: the interval, at least [`POLL_TIMEOUT_MIN`].
pub(crate) fn poll_timeout(interval: Duration) -> Duration {
    interval.max(POLL_TIMEOUT_MIN)
}

/// The interval for `Config::dev`.
pub(crate) fn interval(dev: bool) -> Duration {
    if dev {
        DEV_HEALTH_INTERVAL
    } else {
        HEALTH_INTERVAL
    }
}

/// One server's `Status.RaftStats` figures (`rpc.md` §9.19).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[expect(clippy::struct_field_names, reason = "the wire keys of rpc.md §9.19")]
pub(crate) struct Stats {
    pub(crate) last_contact_ns: i64,
    pub(crate) last_index: u64,
    pub(crate) last_term: u64,
}

// unsu texts: why a reply gives no figures.
const UNPARSABLE: &str = "unparsable Status.RaftStats reply";
const UNHEARD: &str = "it has not heard from a leader yet";

/// A `Status.RaftStats` reply decoded within [`STATS_MAX_ELEMENTS`]: its figures (ruling
/// M4d-Q53).
///
/// # Errors
/// [`UNHEARD`] when its `LastContact` is `never` (`rpc.md` §9.19), as before a server's first frame
/// from a leader; [`UNPARSABLE`] when it is no Go duration, or the reply does not decode.
pub(crate) fn parse_stats(body: &[u8]) -> Result<Stats, &'static str> {
    let mut opts = Options::consul();
    opts.max_elements = Some(STATS_MAX_ELEMENTS);
    let r: RaftStats = kiyome_codec::from_slice_with(body, opts).map_err(|_| UNPARSABLE)?;
    if r.last_contact == "never" {
        return Err(UNHEARD);
    }
    Ok(Stats {
        last_contact_ns: parse_go_signed(&r.last_contact).map_err(|_| UNPARSABLE)?,
        last_index: r.last_index,
        last_term: r.last_term,
    })
}

/// The Serf status of a server (`server.md` §9.1; ruling M4d-Q53).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SerfState {
    Alive,
    Failed,
    Left,
    Unknown,
}

impl SerfState {
    /// `SerfStatus` of `Operator.ServerHealth` (`gossip.md` §13.1).
    pub(crate) fn serf_status(self) -> u8 {
        match self {
            Self::Alive => 1,
            Self::Failed => 4,
            Self::Left => 3,
            Self::Unknown => 0,
        }
    }

    /// `NodeStatus` of `Operator.AutopilotState`: `failed` observed (`http-api.md` §7.4), the
    /// others the fallback of ruling M4d-Q53.
    pub(crate) fn node_status(self) -> &'static str {
        match self {
            Self::Alive => "alive",
            Self::Failed => "failed",
            Self::Left => "left",
            Self::Unknown => "unknown",
        }
    }
}

/// The Serf status of node `id` at Raft address `addr` and its member name (ruling M4d-Q53):
/// from the LAN members of `dc` whose `id` tag is `id` and whose `<IP>:<port tag>` is `addr`;
/// alive or leaving is [`SerfState::Alive`] (`server.md` §9.1), failed [`SerfState::Failed`];
/// only a left one there is [`SerfState::Left`]; none is [`SerfState::Unknown`] with no name.
/// Several there (a renamed node before the old name is reaped): alive before failed before
/// left, whatever their order. A server of another group is not there (ruling M4d-Q97).
pub(crate) fn serf_state(
    members: &[MemberView],
    dc: &str,
    groups: &Groups,
    id: u128,
    addr: &str,
) -> (SerfState, String) {
    let mut best: Option<(SerfState, &str)> = None;
    let rank = |s: SerfState| match s {
        SerfState::Alive => 3,
        SerfState::Failed => 2,
        SerfState::Left => 1,
        SerfState::Unknown => 0,
    };
    for m in members {
        let Some(ServerMember::Unsu {
            id: mid,
            addr: maddr,
            ..
        }) = server_member(m, dc)
        else {
            continue;
        };
        if mid != id || maddr != addr || groups.stranger(m) {
            continue;
        }
        let state = match m.status {
            MemberStatus::Alive | MemberStatus::Leaving => SerfState::Alive,
            MemberStatus::Failed => SerfState::Failed,
            MemberStatus::Left => SerfState::Left,
            MemberStatus::None => continue,
        };
        if best.is_none_or(|(b, _)| rank(state) > rank(b)) {
            best = Some((state, &m.name));
        }
    }
    best.map_or((SerfState::Unknown, String::new()), |(s, name)| {
        (s, name.to_owned())
    })
}

/// What of the Raft log each server applies that `nodes` and `members` name: 0 if nobody knows it of one
/// of the `nodes`. Of `members` those count that are servers of `dc` and have not left, also one of Consul
/// and one that is no node yet; not those of another group.
// ruling: M13-Q16a
fn log_version(members: &[MemberView], dc: &str, groups: &Groups, nodes: &[u128]) -> u32 {
    let (mut least, mut known) = (u32::MAX, BTreeSet::new());
    for m in members {
        let Some(server) = server_member(m, dc) else {
            continue;
        };
        if matches!(m.status, MemberStatus::Left | MemberStatus::None) || groups.stranger(m) {
            continue;
        }
        least = least.min(gossip::log_version(&m.tags));
        if let ServerMember::Unsu { id, .. } = server {
            known.insert(id);
        }
    }
    if nodes.iter().all(|id| known.contains(id)) {
        least
    } else {
        0
    }
}

/// Logs each server of unsu among `members` once, in `said`, that does not apply an entry of `kind`,
/// though there are some: it is another one than the leader took them for, or has come since.
fn log_older(
    members: &[MemberView],
    dc: &str,
    groups: &Groups,
    kind: MessageType,
    said: &mut BTreeSet<String>,
) {
    let older = |m: &&MemberView| {
        matches!(m.status, MemberStatus::Alive | MemberStatus::Leaving)
            && !matches!(server_member(m, dc), None | Some(ServerMember::Go))
            && !groups.stranger(m)
            && gossip::log_version(&m.tags) < kind.since()
    };
    let older: BTreeSet<_> = members.iter().filter(older).map(|m| &m.name).collect();
    said.retain(|name| older.contains(name));
    for name in older {
        if said.insert(name.clone()) {
            // unsu text
            error!(server = ?logged(name), "this server runs an older unsu, which skips the entries of the feature gates in the Raft log: its state can differ from that of the others for good: see \"Feature gates\" in docs/operating.md");
        }
    }
}

/// Whether another server than node `id` of this group answers at `addr`: `members` show a live one
/// there, with another node ID or of another group, and not node `id` itself (ruling M4d-Q97).
fn answered_by_another(
    members: &[MemberView],
    dc: &str,
    groups: &Groups,
    id: u128,
    addr: &str,
) -> bool {
    let mut another = false;
    for m in members {
        let Some(ServerMember::Unsu {
            id: mid,
            addr: maddr,
            ..
        }) = server_member(m, dc)
        else {
            continue;
        };
        let alive = matches!(m.status, MemberStatus::Alive | MemberStatus::Leaving);
        if !alive || maddr != addr {
            continue;
        }
        if mid == id && !groups.stranger(m) {
            return false;
        }
        another = true;
    }
    another
}

/// One server's health (`rpc.md` §9.17 w).
#[derive(Debug, Clone)]
#[expect(clippy::struct_excessive_bools, reason = "independent facts")]
pub(crate) struct ServerHealth {
    pub(crate) id: u128,
    /// Its LAN member name; empty when there is none (ruling M4d-Q53).
    pub(crate) name: String,
    pub(crate) addr: String,
    pub(crate) voter: bool,
    pub(crate) leader: bool,
    pub(crate) serf: SerfState,
    /// This tick's figures, which its health is judged on; `None` when its poll failed or its
    /// reply did not parse (ruling M4d-Q53).
    pub(crate) stats: Option<Stats>,
    /// It answered this tick's poll, but has not heard from a leader yet, so it has no `stats`.
    pub(crate) unheard: bool,
    /// The last figures it answered with, which the replies show: a dead server keeps them; 0
    /// before any (`fixtures/server/m4d2/logs/bc-1.txt`, `bc-2.txt`).
    pub(crate) last: Stats,
    pub(crate) healthy: bool,
    /// When it was first seen at its address or last turned healthy, for the replies.
    pub(crate) stable_since: GoTime,
    /// The same on the monotonic clock, which promotion counts on.
    pub(crate) stable_from: Duration,
}

/// The servers' health after the last tick, in membership order.
#[derive(Debug, Clone, Default)]
pub(crate) struct HealthState {
    /// The monotonic time at which the tick read who leads, before it asked the servers.
    pub(crate) asked: Duration,
    pub(crate) servers: Vec<ServerHealth>,
    /// See [`log_version`].
    pub(crate) log_version: u32,
    pub(crate) healthy: bool,
    pub(crate) failure_tolerance: i64,
}

/// `FailureTolerance` (`server.md` §9.3): healthy voters minus the quorum of the voters, at
/// least 0.
pub(crate) fn tolerance(voters: usize, healthy_voters: usize) -> i64 {
    let tolerance = healthy_voters.saturating_sub(voters / 2 + 1);
    i64::try_from(tolerance).unwrap_or(i64::MAX)
}

/// `server.md` §9.2's rule, in its order, against the leader's `(LastIndex, LastTerm)`.
fn healthy(s: &ServerHealth, lead: Option<(u64, u64)>, config: &AutopilotConfig) -> bool {
    let Some((index, term)) = lead.filter(|(i, t)| *i != 0 && *t != 0) else {
        return false;
    };
    if s.serf != SerfState::Alive {
        return false;
    }
    let Some(st) = s.stats else {
        return false;
    };
    (0..=config.last_contact_threshold).contains(&st.last_contact_ns)
        && st.last_term == term
        && st.last_index.saturating_add(config.max_trailing_logs) >= index
}

/// The health of `servers` against the leader's `lead` figures (`server.md` §9.2, §9.3): each
/// server's `Healthy`, its last figures, its `StableSince`, and the overall figures.
/// `StableSince` is `now` (`mono` on the monotonic clock) when the server is first seen at its
/// address (rulings M4d-Q53, Q71) and when it turns healthy; it stays when it turns unhealthy
/// (`fixtures/server/m4d2/logs/bc-1.txt`, `bc-2.txt`), so a healthy server has been healthy
/// since then.
pub(crate) fn assess(
    prev: &HealthState,
    mut servers: Vec<ServerHealth>,
    lead: Option<(u64, u64)>,
    config: &AutopilotConfig,
    now: GoTime,
    mono: Duration,
) -> HealthState {
    // ruling: M4d-Q71: by node ID and address, so a move dates it anew.
    let before: BTreeMap<(u128, &str), &ServerHealth> = prev
        .servers
        .iter()
        .map(|s| ((s.id, s.addr.as_str()), s))
        .collect();
    for s in &mut servers {
        s.healthy = healthy(s, lead, config);
        let was = before.get(&(s.id, s.addr.as_str()));
        s.last = s.stats.or(was.map(|w| w.last)).unwrap_or_default();
        (s.stable_since, s.stable_from) = match was {
            Some(w) if w.healthy || !s.healthy => (w.stable_since, w.stable_from),
            _ => (now, mono),
        };
    }
    let voters = servers.iter().filter(|s| s.voter).count();
    let healthy_voters = servers.iter().filter(|s| s.voter && s.healthy).count();
    HealthState {
        asked: Duration::ZERO,
        log_version: 0,
        // server.md §9.2: any unhealthy server, voter or not; none at all is not healthy.
        healthy: !servers.is_empty() && servers.iter().all(|s| s.healthy),
        failure_tolerance: tolerance(voters, healthy_voters),
        servers,
    }
}

/// A `Status.RaftStats` call, behind a trait so the unit tests can fake it.
pub(crate) trait Poll: Send + Sync {
    /// Calls `Status.RaftStats` on the server at `addr`, within `timeout`.
    fn raft_stats<'a>(
        &'a self,
        addr: &'a str,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>;
}

impl Poll for Server {
    fn raft_stats<'a>(
        &'a self,
        addr: &'a str,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        // rpc.md §9.19: Consul's polls send the empty map. `call_to` reads at most 64 KiB
        // (ruling M4d-Q47).
        let method = Method::StatusRaftStats.name();
        self.0.forward.call_to(addr, method, &EMPTY_MAP, timeout)
    }
}

/// A node of the Raft membership.
#[derive(Debug, Clone)]
pub(crate) struct Node {
    pub(crate) id: u128,
    pub(crate) addr: String,
    pub(crate) voter: bool,
}

/// What a tick reads from openraft, copied out of the metrics.
#[derive(Debug, Clone)]
pub(crate) struct View {
    pub(crate) me: u128,
    pub(crate) leader: Option<u128>,
    /// The membership, in its order (ruling M4c-Q27).
    pub(crate) nodes: Vec<Node>,
    /// This server's own figures (ruling M4d-Q53).
    pub(crate) own: Stats,
}

impl Server {
    /// The membership and this server's own figures: `LastContact` 0 on the leader, else
    /// [`Server::contact_age`] (rulings M4d-Q53, Q62).
    pub(crate) fn view(&self) -> View {
        // Before the metrics are borrowed.
        let age = self.contact_age();
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let membership = m.membership_config.membership();
        let voters: BTreeSet<u128> = membership.voter_ids().collect();
        let leads = m.state == ServerState::Leader;
        View {
            me: m.id,
            leader: self.known_leader(&m),
            nodes: membership
                .nodes()
                .map(|(id, n)| Node {
                    id: *id,
                    addr: n.addr.clone(),
                    voter: voters.contains(id),
                })
                .collect(),
            own: Stats {
                last_contact_ns: if leads {
                    0
                } else {
                    i64::try_from(age.as_nanos()).unwrap_or(i64::MAX)
                },
                last_index: m.last_log_index.unwrap_or(0),
                last_term: m.current_term,
            },
        }
    }

    /// The servers' health after the last tick of the health loop; empty before the first, and
    /// on a server that runs none.
    pub(crate) fn health_state(&self) -> HealthState {
        self.0
            .health
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// [`HealthState::asked`] of [`Self::health_state`].
    pub(crate) fn health_asked(&self) -> Duration {
        let health = self.0.health.lock();
        health.unwrap_or_else(PoisonError::into_inner).asked
    }
}

/// `clock`'s time with zone bytes `00 00` (`rpc.md` §9.17 w).
pub(crate) fn go_now(clock: &dyn Clock) -> GoTime {
    let now = clock.now();
    GoTime {
        offset_min: 0,
        ..GoTime::from_unix(
            now.as_second(),
            u32::try_from(now.subsec_nanosecond()).unwrap_or(0),
        )
    }
}

/// One tick (ruling M4d-Q53): polls every node of `view` but this server, at most
/// [`POLLS_IN_FLIGHT`] at once, each ended at [`poll_timeout`]; logs a failing server once until it
/// answers again, in `failing`, which holds only membership nodes; gives each node's entry,
/// not yet assessed, and the leader's `(LastIndex, LastTerm)` if known.
async fn tick(
    view: &View,
    (members, groups): (&[MemberView], &Groups),
    dc: &str,
    poll: &Arc<dyn Poll>,
    clock: &Arc<dyn Clock>,
    interval: Duration,
    failing: &mut BTreeSet<u128>,
) -> (Vec<ServerHealth>, Option<(u64, u64)>) {
    failing.retain(|id| view.nodes.iter().any(|n| n.id == *id));
    let timeout = poll_timeout(interval);
    let mut queue = view.nodes.iter().filter(|n| n.id != view.me);
    let mut polls = JoinSet::new();
    let mut replies: BTreeMap<u128, Result<Vec<u8>, CallError>> = BTreeMap::new();
    loop {
        while polls.len() < POLLS_IN_FLIGHT {
            let Some(n) = queue.next() else { break };
            let (id, addr) = (n.id, n.addr.clone());
            let (poll, clock) = (Arc::clone(poll), Arc::clone(clock));
            polls.spawn(async move {
                let reply = tokio::select! {
                    r = poll.raft_stats(&addr, timeout) => r,
                    () = clock.sleep(timeout) => Err(CallError::Timeout),
                };
                (id, reply)
            });
        }
        match polls.join_next().await {
            Some(Ok((id, reply))) => {
                replies.insert(id, reply);
            }
            // A poll does not panic.
            Some(Err(_)) => {}
            None => break,
        }
    }
    let mut servers = Vec::with_capacity(view.nodes.len());
    for n in &view.nodes {
        let (serf, name) = serf_state(members, dc, groups, n.id, &n.addr);
        let mut unheard = false;
        let stats = if n.id == view.me {
            Some(view.own)
        } else {
            let got = match replies.remove(&n.id) {
                Some(Ok(_)) if answered_by_another(members, dc, groups, n.id, &n.addr) => {
                    // unsu text
                    Err("another server answers at its address".into())
                }
                Some(Ok(body)) => parse_stats(&body).map_err(|e| {
                    unheard = e == UNHEARD;
                    e.to_owned()
                }),
                Some(Err(e)) => Err(e.to_string()),
                // Its task did not finish (it does not panic).
                None => Err(CallError::Timeout.to_string()),
            };
            match got {
                Ok(stats) => {
                    failing.remove(&n.id);
                    Some(stats)
                }
                Err(e) => {
                    if failing.insert(n.id) {
                        // server.md §9.1: once per failure streak (ruling M4d-Q53).
                        warn!(server = ?logged(&name), address = ?logged(&n.addr), error = ?logged(&e), "error getting server health from server");
                    }
                    None
                }
            }
        };
        servers.push(ServerHealth {
            id: n.id,
            name,
            addr: n.addr.clone(),
            voter: n.voter,
            leader: view.leader == Some(n.id),
            serf,
            stats,
            unheard,
            last: Stats::default(),
            healthy: false,
            stable_since: GoTime::default(),
            stable_from: Duration::ZERO,
        });
    }
    // server.md §9.2: the leader's own figures on the leader, its poll's elsewhere.
    let lead = servers
        .iter()
        .find(|s| s.leader)
        .and_then(|s| s.stats)
        .map(|s| (s.last_index, s.last_term));
    (servers, lead)
}

/// Logs once that the leader has lost its majority, with the voters that did not answer the polls of
/// this tick, and once that it is back (ruling M8-Q29). `unled` counts the ticks without one: at the
/// first of them a new leader may only not have heard the others yet. It counts on when the leader has
/// stepped down (ruling M8-Q27). After another server's election the line of the new leader says
/// enough.
fn log_majority(server: &Server, servers: &[ServerHealth], unled: &mut u32) {
    let (leader, leads, follows) = {
        let m = server.0.raft.metrics();
        let m = m.borrow();
        // Not `has_quorum`: during a transfer the leader is silent on purpose.
        let known = server.known_leader(&m);
        let leader = m.state == ServerState::Leader;
        (leader, server.leads(&m), known.is_some_and(|l| l != m.id))
    };
    if leads || follows || (!leader && *unled == 0) {
        // unsu text
        if leads && *unled > 1 {
            info!("a majority of the voters answers again: this server leads");
        }
        *unled = 0;
        return;
    }
    *unled = unled.saturating_add(1);
    if *unled == 2 {
        let missing = servers
            .iter()
            .filter(|s| s.voter && s.stats.is_none() && !s.unheard)
            .map(|s| if s.name.is_empty() { &s.addr } else { &s.name });
        let missing = missing.map(String::as_str).collect::<Vec<_>>().join(", ");
        let voters = servers.iter().filter(|s| s.voter).count();
        // unsu text
        warn!(voters, missing = ?logged(&missing), "no majority of the voters answers: this server no longer leads");
    }
}

/// The health loop of ruling M4d-Q53: a tick, then `interval`, until `stop`. The threshold and
/// `MaxTrailingLogs` come from the stored config, else the defaults (ruling M4c-Q99).
pub(crate) async fn health_loop(
    server: Server,
    poll: Arc<dyn Poll>,
    lan: Arc<dyn Members>,
    clock: Arc<dyn Clock>,
    interval: Duration,
    stop: CancellationToken,
) {
    let dc = server.0.config.datacenter.clone();
    let (mut failing, mut older) = (BTreeSet::new(), BTreeSet::new());
    let mut unled = 0;
    loop {
        let asked = clock.monotonic();
        let view = server.view();
        let members = lan.members();
        let groups = server.groups(&members);
        let ticked = tick(
            &view,
            (&members, &groups),
            &dc,
            &poll,
            &clock,
            interval,
            &mut failing,
        );
        let Some((servers, lead)) = stop.run_until_cancelled(ticked).await else {
            return;
        };
        log_majority(&server, &servers, &mut unled);
        let nodes: Vec<_> = servers.iter().map(|s| s.id).collect();
        let config = crate::autopilot::stored_config(&server);
        let (now, mono) = (go_now(&*clock), clock.monotonic());
        {
            let mut health = server
                .0
                .health
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *health = assess(&health, servers, lead, &config, now, mono);
            health.asked = asked;
            health.log_version = log_version(&members, &dc, &groups, &nodes);
        }
        let has_gates = server.reader().snapshot().feature_gates().1 > 0;
        if has_gates && server.leads(&server.0.raft.metrics().borrow()) {
            log_older(
                &members,
                &dc,
                &groups,
                MessageType::FeatureGates,
                &mut older,
            );
        }
        if stop
            .run_until_cancelled(clock.sleep(interval))
            .await
            .is_none()
        {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Mutex;

    use kiyome_gossip::Vsn;
    use kiyome_testkit::FakeClock;
    use unsu_structs::go::duration::parse_go;

    use super::*;
    use crate::autopilot::{Steps, removals};
    use crate::endpoints::autopilot_defaults;
    use crate::server::last_contact_text;
    use crate::support::capture;

    const DC: &str = "dc1";
    const MS: i64 = 1_000_000;

    /// The `reply body hex` lines of a run file of `fixtures/server/`, decoded.
    fn recorded(run: &str) -> Vec<Vec<u8>> {
        let path = format!("{}/../../fixtures/server/{run}", env!("CARGO_MANIFEST_DIR"));
        let text = std::fs::read_to_string(path).unwrap();
        text.lines()
            .filter_map(|l| l.strip_prefix("reply body hex "))
            .map(|h| {
                (0..h.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap())
                    .collect()
            })
            .collect()
    }

    /// The `Status.RaftStats` replies of a run file, decoded without a budget.
    fn recorded_stats(run: &str) -> Vec<RaftStats> {
        recorded(run)
            .iter()
            .filter_map(|b| kiyome_codec::from_slice(b).ok())
            .collect()
    }

    fn stats(last_contact_ns: i64, last_index: u64, last_term: u64) -> Stats {
        Stats {
            last_contact_ns,
            last_index,
            last_term,
        }
    }

    /// An alive voter with `stats`.
    fn server(id: u128, stats: Option<Stats>) -> ServerHealth {
        ServerHealth {
            id,
            name: format!("s{id}"),
            addr: format!("10.0.0.{id}:8300"),
            voter: true,
            leader: false,
            serf: SerfState::Alive,
            stats,
            unheard: false,
            last: Stats::default(),
            healthy: false,
            stable_since: GoTime::default(),
            stable_from: Duration::ZERO,
        }
    }

    fn at(sec: i64) -> GoTime {
        GoTime::from_unix(1_767_225_600 + sec, 0)
    }

    /// Whether `s` is healthy against a leader at `lead`, with the default config.
    fn judge(s: ServerHealth, lead: (u64, u64)) -> bool {
        let state = assess(
            &HealthState::default(),
            vec![s],
            Some(lead),
            &autopilot_defaults(),
            at(0),
            Duration::ZERO,
        );
        state.servers[0].healthy
    }

    /// An unsu server member of `dc1` with node ID `id`, gossip IP `ip`, `port` tag 8300.
    fn member(name: &str, id: u128, ip: &str, status: MemberStatus) -> MemberView {
        let id = uuid::Uuid::from_u128(id).to_string();
        let tags = [
            ("role", "consul"),
            ("dc", DC),
            ("port", "8300"),
            ("unsu", "0.1.0"),
            ("id", id.as_str()),
        ];
        MemberView {
            name: name.into(),
            addr: SocketAddr::new(ip.parse().unwrap(), 8301),
            tags: tags
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            status,
            vsn: Vsn([1, 5, 2, 2, 5, 4]),
        }
    }

    /// A view of nodes `1..=n` at `10.0.0.<i>:8300`, all voters, from node `me`.
    fn view(n: u128, me: u128, leader: Option<u128>, own: Stats) -> View {
        View {
            me,
            leader,
            nodes: (1..=n)
                .map(|id| Node {
                    id,
                    addr: format!("10.0.0.{id}:8300"),
                    voter: true,
                })
                .collect(),
            own,
        }
    }

    /// A poll that answers each address from a script, one answer per call, and records the
    /// addresses; it never answers an address without one left.
    type Answer = Result<Vec<u8>, CallError>;

    #[derive(Default)]
    struct Scripted {
        answers: Mutex<BTreeMap<String, Vec<Answer>>>,
        called: Mutex<Vec<String>>,
    }

    impl Scripted {
        fn answer(&self, addr: &str, answers: Vec<Answer>) {
            self.answers
                .lock()
                .unwrap()
                .insert(addr.to_owned(), answers);
        }

        fn called(&self) -> Vec<String> {
            self.called.lock().unwrap().clone()
        }
    }

    impl Poll for Scripted {
        fn raft_stats<'a>(
            &'a self,
            addr: &'a str,
            _: Duration,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
            self.called.lock().unwrap().push(addr.to_owned());
            let next = self
                .answers
                .lock()
                .unwrap()
                .get_mut(addr)
                .filter(|a| !a.is_empty())
                .map(|a| a.remove(0));
            Box::pin(async move {
                match next {
                    Some(answer) => answer,
                    None => std::future::pending().await,
                }
            })
        }
    }

    /// Yields to the spawned tasks until `cond`, then a few times more.
    async fn until(mut cond: impl FnMut() -> bool) {
        for _ in 0..10_000 {
            if cond() {
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition never held");
    }

    /// One tick of `view` on a clock that never moves: every poll must be answered.
    async fn tick_once(
        view: &View,
        members: &[MemberView],
        poll: &Arc<Scripted>,
        failing: &mut BTreeSet<u128>,
    ) -> (Vec<ServerHealth>, Option<(u64, u64)>) {
        tick_with(view, (members, &Groups::default()), poll, failing).await
    }

    async fn tick_with(
        view: &View,
        lan: (&[MemberView], &Groups),
        poll: &Arc<Scripted>,
        failing: &mut BTreeSet<u128>,
    ) -> (Vec<ServerHealth>, Option<(u64, u64)>) {
        let clock: Arc<dyn Clock> = Arc::new(FakeClock::default());
        let poll = Arc::clone(poll) as Arc<dyn Poll>;
        tick(view, lan, DC, &poll, &clock, HEALTH_INTERVAL, failing).await
    }

    // req: RFT-005
    #[test]
    fn failure_tolerance_follows_section_9_3() {
        // server.md §9.3's samples: voters, healthy voters, FailureTolerance.
        for (voters, healthy, want) in [
            (3, 3, 1),
            (3, 2, 0),
            (2, 2, 0),
            (5, 5, 2),
            (5, 4, 1),
            (4, 3, 0),
        ] {
            assert_eq!(tolerance(voters, healthy), want, "{voters}/{healthy}");
        }
    }

    // req: RFT-005
    #[test]
    fn health_rule_follows_section_9_2_in_order() {
        let lead = (1000, 2);
        let ok = stats(0, 1000, 2);
        assert!(judge(server(1, Some(ok)), lead));
        // Raft not up: every server is unhealthy, the leader's own figures included.
        assert!(!judge(server(1, Some(ok)), (0, 2)));
        assert!(!judge(server(1, Some(ok)), (1000, 0)));
        let failed = ServerHealth {
            serf: SerfState::Failed,
            ..server(1, Some(ok))
        };
        assert!(!judge(failed, lead));
        // The threshold, 200 ms by default (http-api.md §7.4), is included.
        assert!(judge(server(1, Some(stats(200 * MS, 1000, 2))), lead));
        assert!(!judge(server(1, Some(stats(200 * MS + 1, 1000, 2))), lead));
        assert!(!judge(server(1, Some(stats(-1, 1000, 2))), lead));
        assert!(!judge(server(1, Some(stats(0, 1000, 1))), lead));
        // server.md §9.2: trailing by exactly `MaxTrailingLogs` (250) is healthy.
        assert!(judge(server(1, Some(stats(0, 750, 2))), lead));
        assert!(!judge(server(1, Some(stats(0, 749, 2))), lead));
        assert!(!judge(server(1, None), lead));
    }

    // req: RFT-005, WIRE-004
    #[tokio::test]
    async fn follower_last_contact_comes_from_its_stats() {
        // rpc.md §9.19: the last reply of run a-2 is the follower's, `6.747239ms`.
        let replies = recorded("m4d/logs/a-2.txt");
        let follower = replies.last().unwrap().clone();
        assert_eq!(parse_stats(&follower), Ok(stats(6_747_239, 26, 2)));
        // Every recorded reply parses.
        assert!(replies.iter().all(|r| parse_stats(r).is_ok()));
        let poll = Arc::new(Scripted::default());
        poll.answer("10.0.0.2:8300", vec![Ok(follower)]);
        let members = [
            member("s1", 1, "10.0.0.1", MemberStatus::Alive),
            member("s2", 2, "10.0.0.2", MemberStatus::Alive),
        ];
        let v = view(2, 1, Some(1), stats(0, 26, 2));
        let (servers, lead) = tick_once(&v, &members, &poll, &mut BTreeSet::new()).await;
        assert_eq!(lead, Some((26, 2)));
        let state = assess(
            &HealthState::default(),
            servers,
            lead,
            &autopilot_defaults(),
            at(0),
            Duration::ZERO,
        );
        let s2 = &state.servers[1];
        assert_eq!((s2.id, s2.name.as_str()), (2, "s2"));
        assert_eq!(s2.stats, Some(stats(6_747_239, 26, 2)));
        assert!(s2.healthy && state.healthy);
    }

    // req: RFT-005, ARC-6
    #[tokio::test]
    async fn unparsable_stats_make_the_server_unhealthy() {
        let body = |contact: &[u8]| {
            [
                &[0x83, 0xab][..],
                b"LastContact",
                contact,
                &[0xa9],
                b"LastIndex",
                &[0x1a, 0xa8],
                b"LastTerm",
                &[0x02],
            ]
            .concat()
        };
        let soon = body(b"\xa4soon");
        let integer = body(&[0x05]);
        // A map of 300 entries: the three keys and 297 more, each with a nil value.
        let mut wide = vec![0xde, 0x01, 0x2c];
        wide.extend_from_slice(&body(b"\xa10")[1..]);
        for i in 0..297 {
            let key = format!("k{i:03}");
            wide.push(0xa4);
            wide.extend_from_slice(key.as_bytes());
            wide.push(0xc0);
        }
        // The budget refuses it, not its shape (ruling M4d-Q47).
        let unbounded: RaftStats = kiyome_codec::from_slice_with(&wide, Options::consul()).unwrap();
        assert_eq!(unbounded.last_contact, "0");
        for reply in [soon, integer, wide] {
            assert_eq!(parse_stats(&reply), Err(UNPARSABLE), "{reply:x?}");
            let poll = Arc::new(Scripted::default());
            poll.answer("10.0.0.2:8300", vec![Ok(reply)]);
            let members = [
                member("s1", 1, "10.0.0.1", MemberStatus::Alive),
                member("s2", 2, "10.0.0.2", MemberStatus::Alive),
            ];
            let v = view(2, 1, Some(1), stats(0, 26, 2));
            let (servers, lead) = tick_once(&v, &members, &poll, &mut BTreeSet::new()).await;
            let state = assess(
                &HealthState::default(),
                servers,
                lead,
                &autopilot_defaults(),
                at(0),
                Duration::ZERO,
            );
            assert!(state.servers[0].healthy);
            assert_eq!(state.servers[1].stats, None);
            assert!(!state.servers[1].healthy && !state.healthy);
        }
    }

    /// [`assess`] of `s` alone after `prev`, against a leader at `(10, 2)`, at second `sec`.
    fn assess_at(prev: &HealthState, s: ServerHealth, sec: u32) -> HealthState {
        let config = autopilot_defaults();
        let mono = Duration::from_secs(sec.into());
        assess(prev, vec![s], Some((10, 2)), &config, at(sec.into()), mono)
    }

    // req: RFT-005, ARC-7
    #[test]
    fn stable_since_moves_only_when_a_server_turns_healthy() {
        let (good, behind) = (stats(0, 10, 2), stats(0, 10, 1));
        let mut state = HealthState::default();
        let mut seen = Vec::new();
        // The m4d2 runs bc-1 and bc-2: a server that turned unhealthy keeps its time.
        for (sec, st) in [
            (0, Some(good)),
            (5, Some(good)),
            (10, Some(behind)),
            (15, None),
            (20, Some(good)),
            (25, Some(good)),
        ] {
            state = assess_at(&state, server(1, st), sec);
            let s = &state.servers[0];
            seen.push((s.healthy, s.stable_since, s.stable_from.as_secs()));
        }
        let want = [
            (true, at(0), 0),
            (true, at(0), 0),
            (false, at(0), 0),
            (false, at(0), 0),
            (true, at(20), 20),
            (true, at(20), 20),
        ];
        assert_eq!(seen, want);
        // One first seen unhealthy is dated then, and again when it turns healthy.
        let new = assess_at(&HealthState::default(), server(1, None), 3);
        assert_eq!(new.servers[0].stable_since, at(3));
        let new = assess_at(&new, server(1, Some(good)), 6);
        assert_eq!(new.servers[0].stable_since, at(6));
        // A server no longer in the membership is dropped, and starts again if it comes back.
        state = assess_at(&state, server(2, Some(good)), 30);
        state = assess_at(&state, server(1, Some(behind)), 35);
        assert_eq!(state.servers[0].stable_since, at(35));
    }

    // req: RFT-005, WIRE-004
    #[test]
    fn a_dead_server_keeps_its_last_figures() {
        // The m4d2 runs bc-1 and bc-2: a killed server's entry keeps the figures of its last
        // answer, however long it is dead.
        let good = stats(37 * MS, 10, 2);
        let mut state = assess_at(&HealthState::default(), server(1, None), 0);
        assert_eq!(state.servers[0].last, stats(0, 0, 0));
        state = assess_at(&state, server(1, Some(good)), 5);
        for sec in [10, 95] {
            state = assess_at(&state, server(1, None), sec);
            let s = &state.servers[0];
            // Judged on this tick's poll, not on the figures kept.
            assert_eq!((s.stats, s.last, s.healthy), (None, good, false));
        }
        // Another server at another address does not inherit them (ruling M4d-Q71).
        let moved = ServerHealth {
            addr: "10.0.0.9:8300".into(),
            ..server(1, None)
        };
        assert_eq!(
            assess_at(&state, moved, 100).servers[0].last,
            stats(0, 0, 0)
        );
    }

    // req: RFT-005
    #[test]
    fn health_answers_429_when_unhealthy() {
        let ok = Some(stats(0, 10, 2));
        let mut servers: Vec<_> = (1..=3).map(|id| server(id, ok)).collect();
        servers.push(ServerHealth {
            voter: false,
            ..server(4, None)
        });
        let state = assess(
            &HealthState::default(),
            servers,
            Some((10, 2)),
            &autopilot_defaults(),
            at(0),
            Duration::ZERO,
        );
        // server.md §9.2 (AP7): a dead non-voter makes the whole unhealthy (M5: 429), and
        // leaves `FailureTolerance` at 1 (§9.3).
        assert!(!state.healthy);
        assert_eq!(state.failure_tolerance, 1);
        // None at all is not healthy.
        assert!(
            !assess(
                &HealthState::default(),
                Vec::new(),
                None,
                &autopilot_defaults(),
                at(0),
                Duration::ZERO,
            )
            .healthy
        );
    }

    // req: RFT-005
    #[test]
    fn serf_state_matches_id_and_address() {
        let at = |status| [member("s2", 2, "10.0.0.2", status)];
        let addr = "10.0.0.2:8300";
        let ours = Groups::default();
        let alive = (SerfState::Alive, "s2".to_owned());
        assert_eq!(
            serf_state(&at(MemberStatus::Alive), DC, &ours, 2, addr),
            alive
        );
        // server.md §9.1: leaving counts as alive.
        assert_eq!(
            serf_state(&at(MemberStatus::Leaving), DC, &ours, 2, addr),
            alive
        );
        assert_eq!(
            serf_state(&at(MemberStatus::Failed), DC, &ours, 2, addr),
            (SerfState::Failed, "s2".to_owned())
        );
        assert_eq!(
            serf_state(&at(MemberStatus::Left), DC, &ours, 2, addr),
            (SerfState::Left, "s2".to_owned())
        );
        // A left member beside a live one with the same ID and address: the live one.
        let both = [
            member("old", 2, "10.0.0.2", MemberStatus::Left),
            member("s2", 2, "10.0.0.2", MemberStatus::Alive),
        ];
        assert_eq!(serf_state(&both, DC, &ours, 2, addr), alive);
        // A stale failed member beside a live one (a renamed node): the live one, in either
        // order.
        let mut renamed = [
            member("old", 2, "10.0.0.2", MemberStatus::Failed),
            member("s2", 2, "10.0.0.2", MemberStatus::Alive),
        ];
        assert_eq!(serf_state(&renamed, DC, &ours, 2, addr), alive);
        renamed.reverse();
        assert_eq!(serf_state(&renamed, DC, &ours, 2, addr), alive);
        let mut gone = [
            member("old", 2, "10.0.0.2", MemberStatus::Left),
            member("s2", 2, "10.0.0.2", MemberStatus::Failed),
        ];
        let failed = (SerfState::Failed, "s2".to_owned());
        assert_eq!(serf_state(&gone, DC, &ours, 2, addr), failed);
        gone.reverse();
        assert_eq!(serf_state(&gone, DC, &ours, 2, addr), failed);
        // ruling M4d-Q44: a server that moved is unknown at its old address; another ID too.
        let unknown = (SerfState::Unknown, String::new());
        assert_eq!(
            serf_state(&at(MemberStatus::Alive), DC, &ours, 2, "10.0.0.9:8300"),
            unknown
        );
        assert_eq!(
            serf_state(&at(MemberStatus::Alive), DC, &ours, 3, addr),
            unknown
        );
        assert_eq!(
            serf_state(&at(MemberStatus::Alive), "dc2", &ours, 2, addr),
            unknown
        );
        // gossip.md §13.1; http-api.md §7.4.
        let codes = [
            SerfState::Alive,
            SerfState::Failed,
            SerfState::Left,
            SerfState::Unknown,
        ];
        assert_eq!(codes.map(SerfState::serf_status), [1, 4, 3, 0]);
        assert_eq!(
            codes.map(SerfState::node_status),
            ["alive", "failed", "left", "unknown"]
        );
    }

    /// Member `name` as [`member`], with the group tag `tag`.
    fn grouped(name: &str, id: u128, ip: &str, status: MemberStatus, tag: &str) -> MemberView {
        let mut m = member(name, id, ip, status);
        m.tags.insert(crate::gossip::GROUP_TAG.into(), tag.into());
        m
    }

    /// The groups as a server of `6161..` sees them, `strangers` counted as members of another.
    fn groups(own: bool, strangers: &[&str]) -> Groups {
        Groups {
            own: own.then_some([0x61; 16]),
            strangers: strangers.iter().map(|s| (*s).to_owned()).collect(),
        }
    }

    /// A server that has `log` for [`gossip::LOG_TAG`].
    fn applies(name: &str, id: u128, status: MemberStatus, group: &str, log: &str) -> MemberView {
        let mut m = grouped(name, id, "10.0.0.2", status, group);
        if !log.is_empty() {
            m.tags.insert(gossip::LOG_TAG.into(), log.into());
        }
        m
    }

    // req: FSM-1 (ruling M13-Q16a)
    #[test]
    fn the_log_version_is_the_least_of_all_servers() {
        let (ours, theirs) = ("61".repeat(16), "72".repeat(16));
        let (alive, failed, left) = (
            MemberStatus::Alive,
            MemberStatus::Failed,
            MemberStatus::Left,
        );
        let one = applies("s1", 1, alive, &ours, "2");
        let two = applies("s2", 2, alive, &ours, "1");
        let mut go = applies("s3", 3, failed, &ours, "");
        go.tags.remove("unsu");
        let mut client = applies("c", 4, alive, &ours, "");
        client.tags.insert("role".into(), "node".into());
        for (what, more, want) in [
            ("two", vec![two.clone()], 1),
            ("failed", vec![applies("s2", 2, failed, &ours, "3")], 2),
            ("nobody", vec![], 0),
            ("no tag", vec![applies("s2", 2, alive, &ours, "")], 0),
            ("no number", vec![applies("s2", 2, alive, &ours, "x")], 0),
            (
                "one of two",
                vec![two.clone(), applies("s2b", 2, failed, &ours, "")],
                0,
            ),
            ("gone", vec![applies("s2", 2, left, &ours, "1")], 0),
            ("of others", vec![applies("x", 2, alive, &theirs, "1")], 0),
            (
                "no node yet",
                vec![two.clone(), applies("s3", 3, failed, &ours, "")],
                0,
            ),
            ("Consul", vec![two.clone(), go], 0),
            // What does not count does no harm.
            (
                "the rest",
                vec![
                    two,
                    applies("old", 2, left, &ours, ""),
                    applies("x", 5, alive, &theirs, ""),
                    client,
                ],
                1,
            ),
        ] {
            let members = [vec![one.clone()], more].concat();
            let got = log_version(&members, DC, &groups(true, &["x"]), &[1, 2]);
            assert_eq!(got, want, "{what}");
        }
    }

    // req: FSM-1 (ruling M13-Q16a)
    #[test]
    fn an_older_server_is_named_once() {
        let ours = "61".repeat(16);
        let old = applies("old", 2, MemberStatus::Alive, &ours, "");
        let new = applies("new", 3, MemberStatus::Alive, &ours, "1");
        let mut said = BTreeSet::new();
        let mut log = |members: &[MemberView]| {
            let of = groups(true, &[]);
            let gates = MessageType::FeatureGates;
            let logs = capture::Logs::default();
            tracing::subscriber::with_default(logs.clone(), || {
                log_older(members, DC, &of, gates, &mut said);
            });
            logs.count(tracing::Level::ERROR, "older unsu")
        };
        assert_eq!(log(&[old.clone(), new.clone()]), 1);
        assert_eq!(log(std::slice::from_ref(&old)), 0);
        // It comes back.
        assert_eq!(log(&[new]), 0);
        assert_eq!(log(&[old]), 1);
    }

    // req: RFT-005
    #[tokio::test]
    async fn foreign_member_does_not_count_for_the_entry_at_its_address() {
        // ruling: M4d-Q97.
        let (alive, failed) = (MemberStatus::Alive, MemberStatus::Failed);
        let (ours, theirs) = ("61".repeat(16), "72".repeat(16));
        let (at, elsewhere) = ("10.0.0.2", "10.0.0.9");
        let follower = recorded("m4d/logs/a-2.txt").pop().unwrap();
        let s2 = |status| grouped("s2", 2, at, status, &ours);
        let x = |id, ip, status| grouped("x", id, ip, status, &theirs);
        let up = SerfState::Alive;
        let (down, unknown) = (SerfState::Failed, SerfState::Unknown);
        for (what, members, strangers, serf, counts) in [
            ("itself", vec![s2(alive)], vec![], up, true),
            (
                "failed, but it answers",
                vec![s2(failed)],
                vec![],
                down,
                true,
            ),
            ("nobody", vec![], vec![], unknown, true),
            (
                "rebuilt, old ID",
                vec![x(2, at, alive)],
                vec!["x"],
                unknown,
                false,
            ),
            // A tag that does not last changes nothing.
            ("for a moment", vec![x(2, at, alive)], vec![], up, true),
            (
                "rebuilt, new ID",
                vec![x(7, at, alive)],
                vec!["x"],
                unknown,
                false,
            ),
            // A new server of this group has another node ID too.
            (
                "new ID",
                vec![member("s2", 7, at, alive)],
                vec![],
                unknown,
                false,
            ),
            (
                "new ID, old name failed",
                vec![member("n", 7, at, alive), s2(failed)],
                vec![],
                down,
                false,
            ),
            // What claims the address of a live server does not take its answer.
            (
                "a claim",
                vec![x(7, at, alive), s2(alive)],
                vec!["x"],
                up,
                true,
            ),
            (
                "its ID elsewhere",
                vec![x(2, elsewhere, alive), s2(alive)],
                vec!["x"],
                up,
                true,
            ),
            (
                "a dead stranger",
                vec![x(2, at, failed)],
                vec!["x"],
                unknown,
                true,
            ),
        ] {
            for reversed in [false, true] {
                let mut members = members.clone();
                if reversed {
                    members.reverse();
                }
                let poll = Arc::new(Scripted::default());
                poll.answer("10.0.0.2:8300", vec![Ok(follower.clone())]);
                let view = view(2, 1, Some(1), stats(0, 10, 2));
                let lan = (&*members, &groups(true, &strangers));
                let (servers, _) = tick_with(&view, lan, &poll, &mut BTreeSet::new()).await;
                let got = (servers[1].serf, servers[1].stats.is_some());
                assert_eq!(got, (serf, counts), "{what}");
            }
        }
    }

    // req: RFT-005
    #[test]
    fn failure_tolerance_counts_no_non_voters() {
        // server.md §9.3 (M4d-2 item b): voters, healthy voters, healthy non-voters, the value.
        for (voters, healthy, non_voters, want) in
            [(3, 3, 2, 1), (3, 3, 1, 1), (3, 2, 1, 0), (2, 2, 1, 0)]
        {
            let mut servers = Vec::new();
            for id in 1..=voters {
                let st = (id <= healthy).then_some(stats(0, 10, 2));
                servers.push(server(id, st));
            }
            for id in 0..non_voters {
                servers.push(ServerHealth {
                    voter: false,
                    ..server(10 + id, Some(stats(0, 10, 2)))
                });
            }
            let state = assess(
                &HealthState::default(),
                servers,
                Some((10, 2)),
                &autopilot_defaults(),
                at(0),
                Duration::ZERO,
            );
            assert_eq!(
                state.failure_tolerance, want,
                "{voters}/{healthy}/{non_voters}"
            );
        }
    }

    // req: RFT-005, WIRE-004
    #[test]
    fn raft_stats_last_contact_form() {
        assert_eq!(last_contact_text(true, Some(Duration::from_secs(9))), "0");
        assert_eq!(last_contact_text(true, None), "0");
        assert_eq!(
            last_contact_text(false, Some(Duration::from_nanos(6_747_239))),
            "6.747239ms"
        );
        assert_eq!(
            last_contact_text(false, Some(Duration::from_millis(1500))),
            "1.5s"
        );
        // rpc.md §9.19: every form recorded, `0`, `never`, milliseconds and seconds, comes back
        // from the duration it stands for.
        let mut forms = Vec::new();
        for run in [
            "m4d/logs/a-1.txt",
            "m4d/logs/a-2.txt",
            "m4d2/logs/a-1.txt",
            "m4d2/logs/a-2.txt",
        ] {
            forms.extend(recorded_stats(run).into_iter().map(|s| s.last_contact));
        }
        for form in ["0", "never", "1.482114936s", "6.747239ms"] {
            assert!(forms.iter().any(|f| f == form), "{form}");
        }
        for form in forms {
            let made = match form.as_str() {
                "0" => last_contact_text(true, None),
                "never" => last_contact_text(false, None),
                _ => last_contact_text(false, Some(parse_go(&form).unwrap())),
            };
            assert_eq!(made, form);
        }
    }

    // req: RFT-005, ARC-6
    #[tokio::test]
    async fn health_polls_only_membership_nodes_16_at_once() {
        let poll = Arc::new(Scripted::default());
        let clock = FakeClock::default();
        // 40 nodes; 10 more servers on the LAN that are not in it.
        let v = view(40, 1, Some(1), stats(0, 10, 2));
        let mut members: Vec<_> = (1..=40)
            .map(|id| {
                member(
                    &format!("s{id}"),
                    id,
                    &format!("10.0.0.{id}"),
                    MemberStatus::Alive,
                )
            })
            .collect();
        members.extend((41..=50).map(|id| {
            member(
                &format!("s{id}"),
                id,
                &format!("10.0.1.{id}"),
                MemberStatus::Alive,
            )
        }));
        let task = tokio::spawn({
            let (poll, clock) = (
                Arc::clone(&poll) as Arc<dyn Poll>,
                Arc::new(clock.clone()) as Arc<dyn Clock>,
            );
            let v = v.clone();
            async move {
                // Two IDs outside the membership are pruned.
                let mut failing = BTreeSet::from([41, 99]);
                let ticked = tick(
                    &v,
                    (&members, &Groups::default()),
                    DC,
                    &poll,
                    &clock,
                    HEALTH_INTERVAL,
                    &mut failing,
                )
                .await;
                (ticked, failing)
            }
        });
        let own = "10.0.0.1:8300".to_owned();
        let membership: BTreeSet<String> = v.nodes.iter().map(|n| n.addr.clone()).collect();
        for (started, in_flight) in [(16, 16), (32, 16), (39, 7)] {
            until(|| poll.called().len() == started && clock.pending_sleepers() == in_flight).await;
            let called = poll.called();
            assert_eq!(called.len(), started, "{called:?}");
            assert!(
                called.iter().all(|a| membership.contains(a) && *a != own),
                "{called:?}"
            );
            // Each poll ends at the interval, and the next ones start.
            clock.advance(HEALTH_INTERVAL);
        }
        let ((servers, lead), failing) = task.await.unwrap();
        assert_eq!(poll.called().len(), 39);
        assert_eq!(poll.called().iter().collect::<BTreeSet<_>>().len(), 39);
        assert_eq!(servers.len(), 40);
        assert!(servers.iter().skip(1).all(|s| s.stats.is_none()));
        assert_eq!(lead, Some((10, 2)));
        assert_eq!(failing, (2..=40).collect());
    }

    // req: RFT-005, ARC-6
    #[tokio::test]
    async fn dev_interval_polls_get_at_least_a_second() {
        // config.md §9.5: 10 ms with `-dev`; a poll still gets 1 s (ruling M4d-Q53).
        assert_eq!(poll_timeout(DEV_HEALTH_INTERVAL), Duration::from_secs(1));
        assert_eq!(poll_timeout(HEALTH_INTERVAL), HEALTH_INTERVAL);
        let poll = Arc::new(Scripted::default());
        let clock = FakeClock::default();
        let v = view(2, 1, Some(1), stats(0, 10, 2));
        let task = tokio::spawn({
            let (poll, clock) = (
                Arc::clone(&poll) as Arc<dyn Poll>,
                Arc::new(clock.clone()) as Arc<dyn Clock>,
            );
            async move {
                let mut failing = BTreeSet::new();
                tick(
                    &v,
                    (&[], &Groups::default()),
                    DC,
                    &poll,
                    &clock,
                    DEV_HEALTH_INTERVAL,
                    &mut failing,
                )
                .await
            }
        });
        until(|| clock.pending_sleepers() == 1).await;
        clock.advance(DEV_HEALTH_INTERVAL);
        until(|| true).await;
        assert!(!task.is_finished());
        assert_eq!(poll.called().len(), 1);
        clock.advance(Duration::from_millis(990));
        let (servers, _) = task.await.unwrap();
        assert_eq!(servers[1].stats, None);
        assert_eq!(poll.called().len(), 1);
    }

    // req: RFT-005, RFT-004
    #[tokio::test]
    async fn a_server_that_heard_from_no_leader_answers_and_is_unhealthy() {
        // A voter that just restarted, before the leader's first frame and before gossip shows it
        // alive again: rulings M4d-Q72, Q83 keep a voter that answers.
        let nodes = (1..=3).map(|id| {
            let status = if id == 3 {
                MemberStatus::Failed
            } else {
                MemberStatus::Alive
            };
            member(&format!("s{id}"), id, &format!("10.0.0.{id}"), status)
        });
        let members: Vec<_> = nodes.collect();
        let own = stats(0, 26, 2);
        let v = view(3, 1, Some(1), own);
        let ok = recorded("m4d/logs/a-2.txt").pop().unwrap();
        // rpc.md §9.19: the reply of a server that has never heard from a leader.
        let mut never = b"\x83\xabLastContact\xa5never\xa9LastIndex\x00\xa8LastTerm\x00".to_vec();
        for (kept, reply) in [
            (true, never.clone()),
            (false, {
                never[13] = 0xa4;
                never.remove(14);
                never
            }),
        ] {
            let poll = Arc::new(Scripted::default());
            poll.answer("10.0.0.2:8300", vec![Ok(ok.clone())]);
            poll.answer("10.0.0.3:8300", vec![Ok(reply)]);
            let logs = capture::Logs::default();
            let guard = tracing::subscriber::set_default(logs.clone());
            let (servers, lead) = tick_once(&v, &members, &poll, &mut BTreeSet::new()).await;
            drop(guard);
            let config = autopilot_defaults();
            let state = assess(
                &HealthState::default(),
                servers,
                lead,
                &config,
                at(0),
                Duration::ZERO,
            );
            let healthy: Vec<_> = state.servers.iter().map(|s| s.healthy).collect();
            assert_eq!(healthy, [true, true, false]);
            let voters = BTreeSet::from([1, 2, 3]);
            let gone = removals(&state, 1, &voters, &config, Steps::All).remove;
            assert_eq!(gone.is_empty(), kept, "{gone:?}");
            let lines = logs.lines();
            let said = |text: &str| lines.iter().any(|l| l.contains(text));
            assert_eq!(
                said("it has not heard from a leader yet"),
                kept,
                "{lines:?}"
            );
            assert_eq!(said("unparsable"), !kept, "{lines:?}");
        }
    }

    // req: RFT-005
    #[tokio::test]
    async fn failing_server_is_logged_once_per_streak() {
        let poll = Arc::new(Scripted::default());
        let refused = || Err(CallError::Remote("x\nforged".into()));
        let ok = recorded("m4d/logs/a-2.txt").pop().unwrap();
        poll.answer(
            "10.0.0.2:8300",
            vec![refused(), refused(), Ok(ok), refused()],
        );
        // A peer chooses its name and its error text.
        let members = [member("s2\n\x1bforged", 2, "10.0.0.2", MemberStatus::Alive)];
        let v = view(2, 1, Some(1), stats(0, 26, 2));
        let logs = capture::Logs::default();
        let mut failing = BTreeSet::new();
        let _guard = tracing::subscriber::set_default(logs.clone());
        for _ in 0..4 {
            tick_once(&v, &members, &poll, &mut failing).await;
        }
        let warned: Vec<_> = logs
            .lines()
            .into_iter()
            .filter(|l| l.contains("error getting server health from server"))
            .collect();
        assert_eq!(warned.len(), 2, "{warned:?}");
        for field in [r#"server="s2\n\u{1b}forged""#, r#"error="x\nforged""#] {
            assert!(warned[0].contains(field), "{warned:?}");
        }
        assert_eq!(failing, BTreeSet::from([2]));
    }

    /// A LAN pool that lists `members`.
    struct Lan(Vec<MemberView>);

    impl Members for Lan {
        fn members(&self) -> Vec<MemberView> {
            self.0.clone()
        }

        fn local_name(&self) -> String {
            "s1".into()
        }

        fn user_event(&self, _: &str, _: &[u8]) -> Result<(), kiyome_gossip::PoolError> {
            Ok(())
        }

        fn force_leave<'a>(
            &'a self,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<(), kiyome_gossip::PoolError>> + Send + 'a>>
        {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// Answers every call with `Status.RaftStats` figures whose `LastContact` is a Go duration
    /// of `len` bytes: `1ns` after leading zeros.
    #[derive(Clone)]
    struct Padded(Arc<std::sync::atomic::AtomicUsize>);

    impl kiyome_rpc::Router for Padded {
        fn call(
            &self,
            _: String,
            _: Vec<u8>,
            _: SocketAddr,
        ) -> impl Future<Output = kiyome_rpc::Reply> + Send {
            let len = self.0.load(std::sync::atomic::Ordering::SeqCst);
            let stats = RaftStats {
                last_contact: format!("{}1ns", "0".repeat(len - 3)),
                last_index: 1,
                last_term: 1,
            };
            std::future::ready(Ok(
                kiyome_codec::to_vec_with(&stats, Options::consul()).unwrap()
            ))
        }
    }

    // req: RFT-005, ARC-6
    #[test]
    fn oversized_raft_stats_reply_is_refused() {
        use tokio::io::AsyncReadExt as _;

        use crate::support::{Cluster, Opts, PORT, SimClock, sim, wait_until};

        let mut sim = sim(60);
        let len = Arc::new(std::sync::atomic::AtomicUsize::new(60 << 10));
        let router = Padded(Arc::clone(&len));
        sim.host("fake", move || {
            let router = router.clone();
            async move {
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                loop {
                    let (mut io, peer) = listener.accept().await?;
                    let router = router.clone();
                    tokio::spawn(async move {
                        if io.read_u8().await.is_ok() {
                            let cfg = kiyome_rpc::SessionConfig::default();
                            let _ =
                                kiyome_rpc::serve_session(Box::new(io), peer, router, cfg).await;
                        }
                    });
                }
            }
        });
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let ip = turmoil::lookup("fake").to_string();
            let addr = format!("{ip}:{PORT}");
            let call = || {
                s.0.forward
                    .call_to(&addr, "Status.RaftStats", &EMPTY_MAP, HEALTH_INTERVAL)
            };
            // ruling M4d-Q47: `call_to` reads 60 KiB and refuses 65 KiB.
            let read = call().await?;
            assert!(read.len() > 60 << 10, "{}", read.len());
            len.store(65 << 10, std::sync::atomic::Ordering::SeqCst);
            assert!(matches!(call().await, Err(CallError::Read(_))));
            // The host joins the membership; the loop reads its figures, then not.
            len.store(60 << 10, std::sync::atomic::Ordering::SeqCst);
            let id = 0xfa4e_u128;
            s.add_nonvoter(id, addr.clone()).await?;
            let lan = Lan(vec![member("fake", id, &ip, MemberStatus::Alive)]);
            let stop = CancellationToken::new();
            tokio::spawn(health_loop(
                s.clone(),
                Arc::new(s.clone()),
                Arc::new(lan),
                Arc::new(SimClock::new(0)),
                HEALTH_INTERVAL,
                stop.clone(),
            ));
            let entry = || s.health_state().servers.into_iter().find(|e| e.id == id);
            wait_until("the host's figures", || {
                entry().is_some_and(|e| e.stats.is_some())
            })
            .await?;
            assert_eq!(entry().unwrap().stats, Some(stats(1, 1, 1)));
            len.store(65 << 10, std::sync::atomic::Ordering::SeqCst);
            wait_until("no figures", || entry().is_some_and(|e| e.stats.is_none())).await?;
            let e = entry().unwrap();
            assert!(!e.healthy && e.serf == SerfState::Alive);
            stop.cancel();
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004
    #[test]
    fn a_transfer_is_no_lost_majority() {
        // ruling: M8-Q29: the leader is silent on purpose then, and leads on if it fails.
        use crate::support::{Cluster, Opts, isolate, sim, wait_until};

        const GONE: &str = "no majority of the voters answers";
        let logs = capture::Logs::default();
        let seen = logs.clone();
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
            isolate(l, &others);
            let quorum = || s.has_quorum(&s.0.raft.metrics().borrow());
            wait_until("no quorum", || !quorum()).await?;
            let exempt = |until| s.0.transfers.send_modify(|t| t.exempt_until = until);
            let mut unled = 0;
            exempt(Some(tokio::time::Instant::now() + Duration::from_secs(5)));
            for _ in 0..3 {
                log_majority(&s, &[], &mut unled);
            }
            assert_eq!(seen.count(tracing::Level::WARN, GONE), 0);
            exempt(None);
            for _ in 0..3 {
                log_majority(&s, &[], &mut unled);
            }
            assert_eq!(seen.count(tracing::Level::WARN, GONE), 1);
            Ok(())
        });
        tracing::subscriber::with_default(logs, || sim.run()).unwrap();
    }

    // req: RFT-005
    #[test]
    fn never_contacted_server_ages_from_its_start() {
        use crate::support::{Cluster, Opts, sim};

        let mut sim = sim(30);
        let c = Cluster::start(
            &mut sim,
            1,
            &Opts {
                no_bootstrap: true,
                ..Opts::default()
            },
        );
        sim.client("test", async move {
            c.started().await?;
            tokio::time::sleep(Duration::from_secs(3)).await;
            let s = c.server(1).unwrap();
            // rpc.md §9.19 (M4d-2 item a): `never`, with index and term 0.
            let reply = s.raft_stats();
            assert_eq!(
                (
                    reply.last_contact.as_str(),
                    reply.last_index,
                    reply.last_term
                ),
                ("never", 0, 0)
            );
            // ruling M4d-Q62: the health loop's own figures age from the Raft start, so the
            // server is unhealthy past the threshold whatever else holds.
            let own = s.view().own;
            assert!(own.last_contact_ns >= 3_000_000_000, "{own:?}");
            let me = s.view().me;
            assert!(judge(server(me, Some(stats(0, 1, 1))), (1, 1)));
            let aged = stats(own.last_contact_ns, 1, 1);
            assert!(!judge(server(me, Some(aged)), (1, 1)));
            // The stale-read query meta keeps 0 before any contact (ruling M4c-Q62).
            assert_eq!(s.contact_meta().1, 0);
            Ok(())
        });
        sim.run().unwrap();
    }
}
