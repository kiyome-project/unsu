//! The leader's autopilot subsystems (`server.md` §4 step 3, §9.4 to §9.6): `autopilot-config`
//! writes the default configuration once, unless one is stored (ruling M4d-Q54); `autopilot`
//! promotes stable learners and removes dead servers every 10 s (rulings M4d-Q56, Q57).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::Clock;
use kiyome_gossip::MemberStatus;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use unsu_config::Config;
use unsu_fsm::MessageType;
use unsu_structs::{AutopilotConfig, AutopilotSetConfigRequest};

use crate::endpoints::{autopilot_defaults, entry};
use crate::health::{HealthState, SerfState, ServerHealth, serf_state};
use crate::leader::Members;
use crate::raft::logged;
use crate::reconcile::{ServerMember, server_member};
use crate::server::IN_PROGRESS;
use crate::{MembershipError, Server};

/// How often autopilot promotes and prunes (`server.md` §10, the membership interval).
pub(crate) const AUTOPILOT_INTERVAL: Duration = Duration::from_secs(10);

/// How long the correction of the own address waits for another change to end (unsu value).
// ruling: M4d-Q124
const CORRECT_AGAIN: Duration = Duration::from_secs(1);

/// How long the first tick waits before it looks again for the health of its term (unsu value).
const HEALTH_AGAIN: Duration = Duration::from_millis(100);

/// `server.md` §9.6: a voter removal would go below `MinQuorum`.
const BELOW_MIN_QUORUM: &str =
    "will not remove server as it would leave less voters than the minimum number allowed";

/// A voter removal would leave a voter set that cannot commit (unsu text).
// ruling: M4d-Q83
const NO_QUORUM: &str =
    "will not remove server: the voters left that answer their health polls are not a quorum";

/// A voter removal would remove a majority (unsu text around `server.md` §9.6's fragment).
// ruling: M4d-Q57
const MAJORITY: &str = "will not remove server: removal of a majority of servers is not safe";

/// The stored autopilot configuration, else the defaults (ruling M4c-Q99).
pub(crate) fn stored_config(server: &Server) -> AutopilotConfig {
    server
        .reader()
        .snapshot()
        .autopilot_config()
        .map_or_else(autopilot_defaults, |c| (**c).clone())
}

/// The learners to promote now (`server.md` §9.5; ruling M4d-Q56): each one of `learners` that
/// is healthy, in `caught_up` (the leader's own replication reaches it), and stable for
/// `ServerStabilizationTime`, which counts as 0 while autopilot, started at `started`, is
/// younger than that. `now` and `started` are monotonic, so a step of the wall clock changes
/// nothing.
pub(crate) fn promotions(
    health: &HealthState,
    learners: &BTreeSet<u128>,
    caught_up: &BTreeSet<u128>,
    config: &AutopilotConfig,
    now: Duration,
    started: Duration,
) -> BTreeSet<u128> {
    // Below 0 is no wait.
    let wait =
        Duration::from_nanos(u64::try_from(config.server_stabilization_time).unwrap_or_default());
    let young = now.saturating_sub(started) < wait;
    health
        .servers
        .iter()
        .filter(|s| s.healthy && learners.contains(&s.id) && caught_up.contains(&s.id))
        .filter(|s| young || now.saturating_sub(s.stable_from) >= wait)
        .map(|s| s.id)
        .collect()
}

/// The dead servers to remove, in order, and why the voters left are kept.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Prune {
    pub(crate) remove: Vec<u128>,
    pub(crate) refused: Option<&'static str>,
    /// Voters are removed, and those left stand no further loss.
    pub(crate) thin: bool,
}

/// Which of `server.md` §9.6's steps a prune runs: a kick after a learner is added runs only
/// the learner steps, so voters are removed at most once per tick (ruling M4d-Q72 (b)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Steps {
    Learners,
    All,
}

/// Whether the health loop shows `s` failing: no stats from its last poll, or a `LastContact`
/// past the threshold (ruling M4d-Q72 (d)). One that has not heard from a leader yet answers.
fn failing(s: &ServerHealth, config: &AutopilotConfig) -> bool {
    !s.unheard
        && s.stats
            .is_none_or(|st| !(0..=config.last_contact_threshold).contains(&st.last_contact_ns))
}

/// `server.md` §9.6's three steps, in order (rulings M4d-Q57, Q72, Q83): learners `failed` or
/// `left`, then learners `unknown`, without limit; then, with [`Steps::All`], voters that are
/// not alive in Serf and that the health loop shows [`failing`], in node-ID order while
/// `voters − 1 ≥ MinQuorum`, `(voters − 1) / 2 ≥ 1`, each removal lowering both, and the
/// voters left that answer their polls (`local` does) are a quorum of the voters left.
/// `voters` are the membership's, dead ones included; `local` is never removed; nothing is
/// without `CleanupDeadServers`.
pub(crate) fn removals(
    health: &HealthState,
    local: u128,
    voters: &BTreeSet<u128>,
    config: &AutopilotConfig,
    steps: Steps,
) -> Prune {
    let mut prune = Prune::default();
    if !config.cleanup_dead_servers {
        return prune;
    }
    let dead = |voter: bool| {
        let servers = health.servers.iter();
        servers.filter(move |s| {
            voters.contains(&s.id) == voter && s.id != local && s.serf != SerfState::Alive
        })
    };
    let gone = |s: &&ServerHealth| s.serf != SerfState::Unknown;
    prune.remove.extend(dead(false).filter(gone).map(|s| s.id));
    prune
        .remove
        .extend(dead(false).filter(|s| !gone(s)).map(|s| s.id));
    if steps == Steps::Learners {
        return prune;
    }
    let mut count = voters.len();
    let mut max = count.saturating_sub(1) / 2;
    // Every voter removed is failing, so a removal does not change this.
    let answering = voters
        .iter()
        .filter(|id| {
            let mut servers = health.servers.iter();
            **id == local || servers.any(|s| s.id == **id && !failing(s, config))
        })
        .count();
    let mut doomed: Vec<u128> = dead(true)
        .filter(|s| failing(s, config))
        .map(|s| s.id)
        .collect();
    doomed.sort_unstable();
    for id in doomed {
        let left = u64::try_from(count.saturating_sub(1)).unwrap_or(u64::MAX);
        if left < config.min_quorum {
            prune.refused = Some(BELOW_MIN_QUORUM);
            break;
        }
        if max < 1 {
            prune.refused = Some(MAJORITY);
            break;
        }
        if answering <= count.saturating_sub(1) / 2 {
            prune.refused = Some(NO_QUORUM);
            break;
        }
        prune.remove.push(id);
        count -= 1;
        max -= 1;
        // server.md §9.3: no `FailureTolerance`.
        prune.thin = answering <= count / 2 + 1;
    }
    prune
}

/// The learners the leader's own replication has caught up (ruling M4d-Q56): each whose
/// matched index, `None` when the leader never matched it, plus `max_trailing` reaches `last`.
pub(crate) fn caught_up(
    matched: impl IntoIterator<Item = (u128, Option<u64>)>,
    last: u64,
    max_trailing: u64,
) -> BTreeSet<u128> {
    matched
        .into_iter()
        .filter(|(_, m)| m.is_some_and(|i| i.saturating_add(max_trailing) >= last))
        .map(|(id, _)| id)
        .collect()
}

/// The time until the next multiple of [`AUTOPILOT_INTERVAL`] after `begin`, more than 0.
fn to_tick(clock: &dyn Clock, begin: Duration) -> Duration {
    let since = clock.monotonic().saturating_sub(begin).as_nanos() % AUTOPILOT_INTERVAL.as_nanos();
    AUTOPILOT_INTERVAL.saturating_sub(Duration::from_nanos(u64::try_from(since).unwrap_or(0)))
}

/// The `autopilot` subsystem (`server.md` §9.1, §9.5; rulings M4d-Q56, Q57): a tick every
/// [`AUTOPILOT_INTERVAL`] from `begin`, the start of the server on `clock`, whatever the term,
/// finishes a joint membership a lost leader left, promotes and then prunes; a kick
/// ([`Server::kick_autopilot`]) prunes the learners at once (ruling M4d-Q72 (b)). The first tick can
/// come a moment after the election, so it waits until the health loop has gone round once in this
/// term: nobody is promoted or removed by what was measured before. Each step waits for the end of a
/// leadership transfer (ruling M4d-Q82). At once, at every tick and after each prune, a leader that
/// the Raft configuration has at another address corrects that (ruling M4d-Q124). `stop` ends it
/// within one await.
pub(crate) async fn run(
    server: Server,
    lan: Arc<dyn Members>,
    clock: Arc<dyn Clock>,
    begin: Duration,
    stop: CancellationToken,
) {
    let started = clock.monotonic();
    let ticks = async {
        let mut sleep = clock.sleep(to_tick(&*clock, begin));
        let mut refused = None;
        correct_address(&server, &*clock, &mut refused).await;
        loop {
            tokio::select! {
                biased;
                () = &mut sleep => {}
                () = server.0.autopilot_kick.notified() => {
                    prune(&server, &*lan, Steps::Learners).await;
                    correct_address(&server, &*clock, &mut refused).await;
                    continue;
                }
            }
            if let Err(e) = server.finish_joint().await {
                // unsu text
                warn!(error = ?logged(&e.to_string()), "failed to finish a membership change");
            }
            correct_address(&server, &*clock, &mut refused).await;
            while server.health_asked() < started {
                clock.sleep(HEALTH_AGAIN).await;
            }
            promote(&server, &*lan, &*clock, started).await;
            prune(&server, &*lan, Steps::All).await;
            correct_address(&server, &*clock, &mut refused).await;
            sleep = clock.sleep(to_tick(&*clock, begin));
        }
    };
    stop.run_until_cancelled(ticks).await;
}

/// Puts this leader's entry in the Raft configuration at the address it advertises (ruling
/// M4d-Q124): the other servers forward their clients' calls to that entry. While another member
/// has the address, cleanup has to remove that one first. While another change is in progress it is
/// tried again every [`CORRECT_AGAIN`]: autopilot's own steps would be refused as well. `refused`
/// is the last failure logged.
async fn correct_address(
    server: &Server,
    clock: &dyn Clock,
    refused: &mut Option<MembershipError>,
) {
    while let Some(old) = server.elsewhere() {
        let (me, new) = (server.nodes().0, &server.0.rpc_addr);
        // unsu texts
        let e = match server.readdress(me, new.clone()).await {
            Ok(()) => {
                info!(old = ?logged(&old), %new, "corrected this server's address in the Raft configuration");
                return;
            }
            Err(e) => e,
        };
        let again = e == MembershipError::Refused(IN_PROGRESS);
        if refused.as_ref() != Some(&e) {
            warn!(error = %e, old = ?logged(&old), %new, "the Raft configuration keeps the old address of this server: no other server reaches it as the leader");
            *refused = Some(e);
        }
        if !again {
            return;
        }
        clock.sleep(CORRECT_AGAIN).await;
    }
}

/// What [`promotions`] gives now: the stored config, the health loop's last tick, the learners
/// and what they hold of the log are read at the call. A learner whose live member at its address
/// names another group waits, be it for a moment (ruling M4d-Q97): rebuilt a moment ago, it still
/// looks caught up.
fn due_now(
    server: &Server,
    lan: &dyn Members,
    clock: &dyn Clock,
    started: Duration,
) -> Vec<ServerHealth> {
    let config = stored_config(server);
    let mut health = server.health_state();
    let (learners, caught) = {
        let m = server.metrics();
        let m = m.borrow();
        let learners: BTreeSet<u128> = m.membership_config.membership().learner_ids().collect();
        let matched = m.replication.iter().flatten();
        let matched = matched.map(|(id, l)| (*id, l.map(|l| l.index)));
        let last = m.last_log_index.unwrap_or(0);
        (learners, caught_up(matched, last, config.max_trailing_logs))
    };
    let ids = promotions(
        &health,
        &learners,
        &caught,
        &config,
        clock.monotonic(),
        started,
    );
    let members = lan.members();
    let (groups, dc) = (server.groups(&members), &server.0.config.datacenter);
    let foreign = |s: &ServerHealth| {
        members.iter().any(|m| {
            matches!(m.status, MemberStatus::Alive | MemberStatus::Leaving)
                && matches!(server_member(m, dc), Some(ServerMember::Unsu { id, addr, group, .. })
                    if id == s.id && addr == s.addr && groups.other(group))
        })
    };
    health
        .servers
        .retain(|s| ids.contains(&s.id) && !foreign(s));
    health.servers
}

/// Promotes, in one change, every learner [`promotions`] gives (`server.md` §9.5), each bound to
/// the address its health was judged at (ruling M4d-Q71). They are judged again under the
/// membership lock, so one that failed during the wait for it or for a transfer stays a learner.
async fn promote(server: &Server, lan: &dyn Members, clock: &dyn Clock, started: Duration) {
    if due_now(server, lan, clock, started).is_empty() {
        return;
    }
    let judged = || {
        let due = due_now(server, lan, clock, started).into_iter();
        due.map(|s| {
            let id = uuid::Uuid::from_u128(s.id);
            info!(id = %id, name = ?logged(&s.name), address = ?logged(&s.addr), "Promoting server"); // server.md §9.5
            (s.id, s.addr)
        })
        .collect()
    };
    if let Err(e) = server.promote(judged).await {
        // unsu text
        warn!(error = ?logged(&e.to_string()), "failed to promote servers");
    }
}

/// What [`removals`] gives now for `steps`: the stored config, Serf's members, the health
/// loop's last tick and the membership are read at the call (ruling M4d-Q83). With it, the
/// health it judged.
fn dead_now(server: &Server, lan: &dyn Members, steps: Steps) -> (HealthState, Prune) {
    let mut health = server.health_state();
    let (local, voters) = {
        // The membership now: a server the last health tick saw may have changed since.
        let m = server.metrics();
        let m = m.borrow();
        let membership = m.membership_config.membership();
        health
            .servers
            .retain(|s| membership.get_node(&s.id).is_some_and(|n| n.addr == s.addr));
        (m.id, membership.voter_ids().collect::<BTreeSet<u128>>())
    };
    let members = lan.members();
    let dc = &server.0.config.datacenter;
    let groups = server.groups(&members);
    for s in &mut health.servers {
        (s.serf, s.name) = serf_state(&members, dc, &groups, s.id, &s.addr);
    }
    let prune = removals(&health, local, &voters, &stored_config(server), steps);
    (health, prune)
}

/// Removes, one at a time, the dead servers [`removals`] gives for `steps` (`server.md` §9.6),
/// if there are any and a quorum confirms the leadership now: an isolated leader sees every
/// other server failed (rulings M4d-Q72 (a), Q82). Each is judged again right before its
/// member is forced out and under the membership lock (ruling M4d-Q83), so one that came back
/// stays. A `failed` or `left` server's member is forced out first (`server.md` §5.4), if it shows
/// this group's ID (ruling M4d-Q97); an `unknown` one has none, so a new member at its address or
/// under its name stays (ruling M4d-Q57). The first removal that fails ends the prune (ruling
/// M4d-Q72 (e)): the confirmation may be stale by then. After the last one it warns if the voters
/// left stand no further loss (`server.md` §9.8).
async fn prune(server: &Server, lan: &dyn Members, steps: Steps) {
    server.unpaused().await;
    let (_, p) = dead_now(server, lan, steps);
    if let Some(why) = p.refused {
        warn!("{why}");
    }
    // ruling: M4d-Q82: a confirmation renews the followers' leases.
    if p.remove.is_empty() {
        return;
    }
    let confirm = server.0.raft.ensure_linearizable();
    if !matches!(
        tokio::time::timeout(server.0.propose_timeout, confirm).await,
        Ok(Ok(_))
    ) {
        return;
    }
    for id in p.remove {
        server.unpaused().await;
        let (health, now) = dead_now(server, lan, steps);
        let mut servers = health.servers.iter();
        let Some(s) = servers.find(|s| s.id == id && now.remove.contains(&id)) else {
            continue;
        };
        let id = uuid::Uuid::from_u128(s.id);
        // server.md §9.6
        info!(id = %id, name = ?logged(&s.name), address = ?logged(&s.addr), "Attempting removal of failed server node");
        if matches!(s.serf, SerfState::Failed | SerfState::Left)
            && server.may_force_out(&lan.members(), &s.name)
            && let Err(e) = lan.force_leave(&s.name).await
        {
            // unsu text
            warn!(name = ?logged(&s.name), error = ?logged(&e.to_string()), "failed to force the dead server out");
        }
        let still = || dead_now(server, lan, steps).1.remove.contains(&s.id);
        if let Err(e) = server.remove_server_if(s.id, still).await {
            // unsu text
            warn!(id = %id, error = ?logged(&e.to_string()), "failed to remove the dead server");
            return;
        }
        // The reconciler may have removed it first, for the forced leave.
        let gone = {
            let m = server.metrics();
            let m = m.borrow();
            let membership = m.membership_config.membership();
            membership.get_node(&s.id).is_none()
        };
        if gone && now.thin && now.remove.last() == Some(&s.id) {
            // server.md §9.8. unsu text
            warn!(
                "the voters left stand no further loss: if one more stops, the cluster has no leader until it is back; with three servers, min_quorum = 3 of autopilot keeps a failed one a voter"
            );
        }
    }
}

/// How long a failed or refused write waits before it is tried again (unsu value).
// ruling: M4d-Q54
const RETRY: Duration = Duration::from_secs(10);

/// The write of the config's `autopilot` keys (`config.md` §5.1) with `CAS` and `ModifyIndex`
/// 0, so it applies only while no configuration is stored (`rpc.md` §9.17 q; ruling M4d-Q54).
pub(crate) fn default_config_request(cfg: &Config) -> AutopilotSetConfigRequest {
    let a = &cfg.autopilot;
    let nanos = |d: Duration| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
    AutopilotSetConfigRequest {
        datacenter: cfg.datacenter.clone(),
        cas: true,
        config: AutopilotConfig {
            cleanup_dead_servers: a.cleanup_dead_servers,
            last_contact_threshold: nanos(a.last_contact_threshold),
            max_trailing_logs: a.max_trailing_logs,
            min_quorum: a.min_quorum.into(),
            server_stabilization_time: nanos(a.server_stabilization_time),
            modify_index: 0,
            ..autopilot_defaults()
        },
        ..AutopilotSetConfigRequest::default()
    }
}

/// Writes [`default_config_request`] until a configuration is stored, one write at a time and
/// every [`RETRY`] after a failed one, then ends; `stop` ends it at once (ruling M4d-Q48).
pub(crate) async fn run_config(server: Server, clock: Arc<dyn Clock>, stop: CancellationToken) {
    let stored = || server.reader().snapshot().autopilot_config().is_some();
    loop {
        if stored() {
            return;
        }
        let write = async {
            let e = entry(
                MessageType::Autopilot,
                &default_config_request(&server.0.config),
            )
            .map_err(|e| e.text)?;
            server.propose_own(e).await.map_err(|e| e.to_string())
        };
        match stop.run_until_cancelled(write).await {
            None => return,
            Some(Ok(_)) => {}
            // unsu text
            Some(Err(e)) => {
                warn!(error = ?logged(&e), "failed to write the default autopilot configuration");
            }
        }
        if stored() {
            return;
        }
        if stop.run_until_cancelled(clock.sleep(RETRY)).await.is_none() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicI64, Ordering};

    use kiyome_gossip::PoolError;
    use kiyome_raft::openraft::{BasicNode, ChangeMembers};
    use unsu_fsm::Applied;

    use super::*;
    use crate::gossip::MemberView;
    use crate::health::{ServerHealth, Stats};
    use crate::server::ADDRESS_TAKEN;
    use crate::support::{
        Cluster, NodeOpts, Opts, SimClock, addr, capture, config, enc, kv_set, node_id, rpc, sim,
        wait_until, within,
    };
    use unsu_structs::go::GoTime;

    /// `sec` seconds of monotonic time.
    fn at(sec: u64) -> Duration {
        Duration::from_secs(sec)
    }

    /// Server `id`, a voter or a learner, `healthy` and stable since `at(since)`; it answers its
    /// polls when `healthy`.
    fn server(id: u128, voter: bool, serf: SerfState, healthy: bool, since: u64) -> ServerHealth {
        ServerHealth {
            id,
            name: format!("s{id}"),
            addr: format!("10.0.0.{id}:8300"),
            voter,
            leader: false,
            serf,
            same_version: true,
            stats: healthy.then(Stats::default),
            unheard: false,
            last: Stats::default(),
            healthy,
            stable_since: GoTime::default(),
            stable_from: at(since),
        }
    }

    fn state(servers: Vec<ServerHealth>) -> HealthState {
        HealthState {
            servers,
            asked: Duration::MAX,
            ..HealthState::default()
        }
    }

    /// [`removals`] with every step, the voters those of `h` marked so.
    fn all(h: &HealthState, local: u128, config: &AutopilotConfig) -> Prune {
        let voters = h.servers.iter().filter(|s| s.voter).map(|s| s.id).collect();
        removals(h, local, &voters, config, Steps::All)
    }

    fn ids(ids: &[u128]) -> BTreeSet<u128> {
        ids.iter().copied().collect()
    }

    /// `server.md` §10's defaults: stabilisation 10 s, cleanup on, `MinQuorum` 0.
    fn defaults() -> AutopilotConfig {
        autopilot_defaults()
    }

    // req: RFT-005
    #[test]
    fn promotes_every_stable_healthy_learner_in_one_tick() {
        let h = state(vec![
            server(1, true, SerfState::Alive, true, 0),
            server(2, false, SerfState::Alive, true, 60 - 11),
            server(3, false, SerfState::Alive, true, 60 - 12),
            server(4, false, SerfState::Alive, true, 60 - 3),
        ]);
        let learners = ids(&[2, 3, 4]);
        // server.md §9.5: autopilot 60 s old, every one stable for 10 s at once.
        let got = promotions(&h, &learners, &learners, &defaults(), at(60), at(0));
        assert_eq!(got, ids(&[2, 3]));
    }

    // req: RFT-005
    #[test]
    fn young_autopilot_promotes_healthy_learners_at_once() {
        let h = state(vec![
            server(2, false, SerfState::Alive, true, 60 - 11),
            server(3, false, SerfState::Alive, true, 60 - 12),
            server(4, false, SerfState::Alive, true, 60 - 3),
            server(5, false, SerfState::Alive, false, 0),
        ]);
        let learners = ids(&[2, 3, 4, 5]);
        // server.md §9.5's exception: autopilot 5 s old; never an unhealthy one.
        let got = promotions(&h, &learners, &learners, &defaults(), at(60), at(55));
        assert_eq!(got, ids(&[2, 3, 4]));
        // Only learners are promoted.
        let got = promotions(&h, &ids(&[3]), &learners, &defaults(), at(60), at(55));
        assert_eq!(got, ids(&[3]));
    }

    // req: RFT-005
    #[test]
    fn learner_not_caught_up_by_replication_is_not_promoted() {
        let h = state(vec![
            server(2, false, SerfState::Alive, true, 0),
            server(3, false, SerfState::Alive, true, 0),
        ]);
        let learners = ids(&[2, 3]);
        // ruling M4d-Q56: healthy and stable, its figures good, but the leader's own
        // replication does not reach it.
        let got = promotions(&h, &learners, &ids(&[3]), &defaults(), at(60), at(0));
        assert_eq!(got, ids(&[3]));
        let young = promotions(&h, &learners, &ids(&[]), &defaults(), at(60), at(59));
        assert_eq!(young, ids(&[]));
    }

    // req: RFT-005
    #[test]
    fn failed_non_voters_are_removed_without_limit() {
        let mut servers: Vec<ServerHealth> = (1..=3)
            .map(|i| server(i, true, SerfState::Alive, true, 0))
            .collect();
        servers.push(server(4, false, SerfState::Failed, false, 0));
        servers.push(server(5, false, SerfState::Left, false, 0));
        servers.push(server(6, false, SerfState::Failed, false, 0));
        servers.push(server(7, false, SerfState::Left, false, 0));
        let p = all(&state(servers), 1, &defaults());
        // server.md §9.6 (1): no limit and no MinQuorum check.
        assert_eq!(
            p,
            Prune {
                remove: vec![4, 5, 6, 7],
                ..Prune::default()
            }
        );
    }

    // req: RFT-005
    #[test]
    fn unknown_servers_are_removed_non_voters_first() {
        let servers = vec![
            server(1, true, SerfState::Alive, true, 0),
            server(2, true, SerfState::Unknown, false, 0),
            server(3, true, SerfState::Alive, true, 0),
            server(8, false, SerfState::Unknown, false, 0),
            server(9, false, SerfState::Failed, false, 0),
        ];
        let p = all(&state(servers), 1, &defaults());
        // server.md §9.6: failed non-voters, then unknown ones, then voters.
        assert_eq!(p.remove, [9, 8, 2]);
        assert_eq!(p.refused, None);
    }

    // req: RFT-005
    #[test]
    fn voter_removals_stop_at_min_quorum() {
        let servers = vec![
            server(1, true, SerfState::Alive, true, 0),
            server(2, true, SerfState::Alive, true, 0),
            server(3, true, SerfState::Failed, false, 0),
        ];
        let h = state(servers);
        let quorum = |min_quorum| AutopilotConfig {
            min_quorum,
            ..defaults()
        };
        // server.md §9.6, AP4.
        let p = all(&h, 1, &quorum(3));
        assert_eq!(p.remove, [] as [u128; 0]);
        assert_eq!(
            p.refused,
            Some(
                "will not remove server as it would leave less voters than the minimum number allowed"
            )
        );
        assert_eq!(all(&h, 1, &quorum(2)).remove, [3]);
    }

    // req: RFT-005
    #[test]
    fn voter_removals_stop_at_a_majority() {
        let up = |id| server(id, true, SerfState::Alive, true, 0);
        let dead = |id| server(id, true, SerfState::Failed, false, 0);
        // server.md §9.6 AP6b: (5 − 1) / 2 = 2 at most, in node-ID order (ruling M4d-Q57).
        let five = vec![up(1), up(2), up(5), dead(4), dead(3)];
        let p = all(&state(five), 1, &defaults());
        assert_eq!((p.remove, p.refused), (vec![3, 4], None));
        // (4 − 1) / 2 = 1.
        let four = vec![up(1), up(2), dead(4), dead(3)];
        let p = all(&state(four), 1, &defaults());
        assert_eq!(p.remove, [3]);
        assert_eq!(
            p.refused,
            Some("will not remove server: removal of a majority of servers is not safe")
        );
    }

    // req: RFT-005
    #[test]
    fn voter_removals_keep_an_answering_quorum() {
        let up = |id| server(id, true, SerfState::Alive, true, 0);
        let dead = |id| server(id, true, SerfState::Failed, false, 0);
        // ruling M4d-Q83: two answer; without `3` they are no quorum of the four left.
        let servers = vec![up(1), up(2), dead(3), dead(4), dead(5)];
        let p = all(&state(servers), 1, &defaults());
        assert_eq!((p.remove, p.refused), (vec![], Some(NO_QUORUM)));
        // A voter the health loop has not seen yet does not count as answering.
        let voters = ids(&[1, 2, 3, 4]);
        let h = state(vec![up(1), dead(2)]);
        let p = removals(&h, 1, &voters, &defaults(), Steps::All);
        assert_eq!((p.remove, p.refused), (vec![], Some(NO_QUORUM)));
        // The local server counts, whatever its own figures.
        let mut local = up(1);
        local.stats = None;
        let p = all(&state(vec![local, up(2), dead(3)]), 1, &defaults());
        assert_eq!((p.remove, p.refused), (vec![3], None));
    }

    // req: RFT-005
    #[test]
    fn a_removal_that_leaves_no_failure_tolerance_says_so() {
        let up = |id| server(id, true, SerfState::Alive, true, 0);
        let dead = |id| server(id, true, SerfState::Failed, false, 0);
        // server.md §9.3: healthy voters − quorum of the voters left.
        for (servers, removed, thin) in [
            (vec![up(1), up(2), dead(3)], 1, true),
            (vec![up(1), up(2), dead(3), dead(4)], 1, true),
            (vec![up(1), up(2), up(3), dead(4)], 1, false),
            (vec![up(1), up(2), up(3), dead(4), dead(5)], 2, false),
            // Nothing is removed, so nothing is new.
            (vec![up(1), up(2)], 0, false),
            (vec![up(1), dead(2)], 0, false),
        ] {
            let p = all(&state(servers), 1, &defaults());
            assert_eq!((p.remove.len(), p.thin), (removed, thin), "{p:?}");
        }
        // Only learners go.
        let two = vec![up(1), up(2), server(3, false, SerfState::Failed, false, 0)];
        let p = all(&state(two), 1, &defaults());
        assert_eq!((p.remove, p.thin), (vec![3], false));
    }

    // req: RFT-005
    #[test]
    fn leader_is_never_removed() {
        for serf in [SerfState::Failed, SerfState::Left, SerfState::Unknown] {
            let servers = (1..=5)
                .map(|i| server(i, true, serf, i > 3, 0))
                .collect::<Vec<_>>();
            let p = all(&state(servers), 3, &defaults());
            assert_eq!(p.remove, [1, 2], "{serf:?}");
        }
    }

    // req: RFT-005
    #[test]
    fn caught_up_needs_the_leaders_own_match() {
        // ruling M4d-Q56: never matched, behind by more than MaxTrailingLogs, within it.
        let matched = [(2, None), (3, Some(100)), (4, Some(749)), (5, Some(750))];
        assert_eq!(caught_up(matched, 1000, 250), ids(&[5]));
        // A log shorter than MaxTrailingLogs still needs a match.
        assert_eq!(caught_up([(2, None), (3, Some(0))], 10, 250), ids(&[3]));
    }

    // req: RFT-005
    #[test]
    fn a_moved_learner_waits_a_new_stabilisation_time() {
        use crate::health::assess;

        let figures = Some(Stats {
            last_contact_ns: 0,
            last_index: 10,
            last_term: 1,
        });
        let at_addr = |addr: &str| ServerHealth {
            addr: addr.into(),
            stats: figures,
            ..server(7, false, SerfState::Alive, false, 0)
        };
        let config = defaults();
        let judge = |prev: &HealthState, addr: &str, t: u64| {
            let servers = vec![at_addr(addr)];
            assess(
                prev,
                servers,
                Some((10, 1)),
                &config,
                GoTime::default(),
                at(t),
            )
        };
        let before = judge(&state(vec![]), "a:8300", 100);
        let stable = judge(&before, "a:8300", 150);
        let learners = ids(&[7]);
        let go = |h: &HealthState, t| promotions(h, &learners, &learners, &config, at(t), at(0));
        assert_eq!(go(&stable, 150), learners);
        // ruling M4d-Q71: the same node ID at another address is dated anew.
        let moved = judge(&stable, "b:8300", 155);
        assert_eq!(moved.servers[0].stable_from, at(155));
        assert_eq!(go(&moved, 160), ids(&[]));
        assert_eq!(go(&moved, 165), learners);
    }

    // req: RFT-005
    #[test]
    fn voter_that_answers_its_polls_is_kept() {
        let entry = |id, voter, serf, contact_ms: i64| ServerHealth {
            stats: Some(Stats {
                last_contact_ns: contact_ms * 1_000_000,
                last_index: 10,
                last_term: 1,
            }),
            ..server(id, voter, serf, false, 0)
        };
        // rulings M4d-Q72 (d), Q83: whatever Serf says, `5` is reached by Raft (50 ms, under
        // the 200 ms threshold); `6` is failing too. A learner needs no such proof.
        for serf in [SerfState::Failed, SerfState::Left, SerfState::Unknown] {
            let mut servers: Vec<ServerHealth> = (1..=4)
                .map(|i| server(i, true, SerfState::Alive, true, 0))
                .collect();
            servers.extend([
                entry(5, true, serf, 50),
                entry(6, true, serf, 300),
                entry(9, false, serf, 50),
            ]);
            let p = all(&state(servers), 1, &defaults());
            assert_eq!(p.remove, [9, 6], "{serf:?}");
        }
        // One Serf calls alive stays though it does not answer.
        let servers = vec![
            server(1, true, SerfState::Alive, true, 0),
            server(2, true, SerfState::Alive, true, 0),
            server(3, true, SerfState::Alive, false, 0),
        ];
        assert_eq!(all(&state(servers), 1, &defaults()), Prune::default());
    }

    // req: RFT-005
    #[test]
    fn learner_steps_remove_no_voter() {
        let servers = vec![
            server(1, true, SerfState::Alive, true, 0),
            server(2, true, SerfState::Alive, true, 0),
            server(3, true, SerfState::Failed, false, 0),
            server(4, false, SerfState::Failed, false, 0),
            server(5, false, SerfState::Unknown, false, 0),
        ];
        let voters = ids(&[1, 2, 3]);
        // ruling M4d-Q72 (b): a kick runs §9.6 (1) and (2) only.
        let p = removals(&state(servers), 1, &voters, &defaults(), Steps::Learners);
        assert_eq!(p.remove, [4, 5]);
        // ruling M4d-Q72 (c): the membership's voters count, not the health entries.
        let one = vec![
            server(2, false, SerfState::Alive, true, 0),
            server(3, true, SerfState::Failed, false, 0),
        ];
        assert_eq!(
            all(&state(one.clone()), 1, &defaults()).remove,
            [] as [u128; 0]
        );
        let counted = removals(&state(one), 1, &voters, &defaults(), Steps::All);
        assert_eq!(counted.remove, [3]);
    }

    // req: RFT-005
    #[test]
    fn cleanup_off_removes_nothing() {
        let servers = vec![
            server(1, true, SerfState::Alive, true, 0),
            server(2, true, SerfState::Alive, true, 0),
            server(3, true, SerfState::Failed, false, 0),
            server(4, false, SerfState::Failed, false, 0),
        ];
        let off = AutopilotConfig {
            cleanup_dead_servers: false,
            ..defaults()
        };
        assert_eq!(all(&state(servers), 1, &off), Prune::default());
    }

    /// A LAN pool that records the members forced out, which it then lists as left.
    #[derive(Default)]
    struct Forced {
        members: Mutex<Vec<MemberView>>,
        out: Mutex<Vec<String>>,
    }

    impl Forced {
        fn out(&self) -> Vec<String> {
            self.out.lock().unwrap().clone()
        }

        /// Sets the group tag of node `id`'s member, or removes it.
        fn tag(&self, id: u128, tag: Option<&str>) {
            let mut members = self.members.lock().unwrap();
            let m = members.iter_mut().find(|m| m.name == format!("s{id}"));
            let tags = &mut m.unwrap().tags;
            tags.remove(crate::gossip::GROUP_TAG);
            tags.extend(tag.map(|t| (crate::gossip::GROUP_TAG.into(), t.into())));
        }

        /// Sets the status of node `id`'s member.
        fn set(&self, id: u128, status: MemberStatus) {
            let mut members = self.members.lock().unwrap();
            let m = members.iter_mut().find(|m| m.name == format!("s{id}"));
            m.unwrap().status = status;
        }
    }

    impl Members for Forced {
        fn members(&self) -> Vec<MemberView> {
            self.members.lock().unwrap().clone()
        }

        fn local_name(&self) -> String {
            "s1".into()
        }

        fn user_event(&self, _: &str, _: &[u8]) -> Result<(), PoolError> {
            Ok(())
        }

        fn force_leave<'a>(
            &'a self,
            name: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<(), PoolError>> + Send + 'a>> {
            self.out.lock().unwrap().push(name.into());
            let mut members = self.members.lock().unwrap();
            if let Some(m) = members.iter_mut().find(|m| m.name == name) {
                m.status = MemberStatus::Left;
            }
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// Servers that advertise their IPs, as the LAN members name them.
    fn by_ip() -> Opts {
        Opts {
            ip_addrs: true,
            ..Opts::default()
        }
    }

    /// The group ID of the pool of [`observed`]. A server forces its members out once it has it.
    const OURS: [u8; 16] = [0x61; 16];

    /// Gives `s` the health of its membership's nodes, all answering their polls but `dead`,
    /// and returns a LAN pool of the same nodes, of group [`OURS`], alive but `failed`, and
    /// without `missing`.
    /// Member `s<id>` is node `id`.
    fn observed(s: &Server, dead: &[u128], failed: &[u128], missing: &[u128]) -> Arc<Forced> {
        let nodes = s.view().nodes;
        let entries = nodes.iter().map(|n| ServerHealth {
            addr: n.addr.clone(),
            ..server(n.id, n.voter, SerfState::Alive, !dead.contains(&n.id), 0)
        });
        *s.0.health.lock().unwrap() = state(entries.collect());
        let member = |n: &crate::health::Node| {
            let at: std::net::SocketAddr = n.addr.parse().unwrap();
            let tags = [
                ("role", "consul".to_owned()),
                ("dc", "dc1".to_owned()),
                ("port", at.port().to_string()),
                (crate::gossip::UNSU_TAG, "0.1.0".to_owned()),
                ("id", uuid::Uuid::from_u128(n.id).to_string()),
                (crate::gossip::GROUP_TAG, unsu_rpc::group_hex(&OURS)),
            ];
            MemberView {
                name: format!("s{}", n.id),
                addr: at,
                tags: tags.map(|(k, v)| (k.to_owned(), v)).into(),
                status: if failed.contains(&n.id) {
                    MemberStatus::Failed
                } else {
                    MemberStatus::Alive
                },
                vsn: kiyome_gossip::Vsn([1, 5, 2, 2, 5, 4]),
            }
        };
        let listed = nodes.iter().filter(|n| !missing.contains(&n.id));
        Arc::new(Forced {
            members: Mutex::new(listed.map(member).collect()),
            out: Mutex::default(),
        })
    }

    /// The other voters of leader `s`, by node ID.
    fn others(s: &Server) -> Vec<u128> {
        let view = s.view();
        let others = view.nodes.iter().filter(|n| n.voter && n.id != view.me);
        others.map(|n| n.id).collect()
    }

    /// Whether `id` is a member of `s`'s Raft configuration.
    fn is_member(s: &Server, id: u128) -> bool {
        s.view().nodes.iter().any(|n| n.id == id)
    }

    /// The largest log index of `s`.
    fn last_index(s: &Server) -> Option<u64> {
        s.metrics().borrow().last_log_index
    }

    // req: RFT-005
    #[test]
    fn a_kick_prunes_learners_at_once_and_voters_at_the_tick() {
        use crate::support::within;

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await?;
            let failed = others(&s)[0];
            let lan = observed(&s, &[7, failed], &[7, failed], &[]);
            let stop = CancellationToken::new();
            let clock: Arc<dyn Clock> = Arc::new(SimClock::new(0));
            let task = tokio::spawn(run(s.clone(), lan, clock, Duration::ZERO, stop.clone()));
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(is_member(&s, 7) && is_member(&s, failed));
            // server.md §9.1: a kick prunes at once; ruling M4d-Q72 (b): the learners only.
            s.kick_autopilot();
            within(Duration::from_secs(1), "the learner is removed", || {
                !is_member(&s, 7)
            })
            .await?;
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert!(is_member(&s, failed));
            // The tick (10 s from the start) removes the voter.
            within(Duration::from_secs(5), "the voter is removed", || {
                !is_member(&s, failed)
            })
            .await?;
            stop.cancel();
            task.await?;
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn the_ticks_count_from_the_start() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let dead = [7, 8, 9];
            for id in dead {
                s.add_nonvoter(id, format!("192.0.2.{id}:8300")).await?;
            }
            let lan = observed(&s, &dead, &[], &[]);
            let begin = tokio::time::Instant::now();
            let clock: Arc<dyn Clock> = Arc::new(SimClock::new(0));
            let ms = Duration::from_millis;
            // The server started at 0 s and became the leader at 7.6 s (server.md §9.5). It has lost
            // that again at 15 s and is the leader anew at 23.3 s: the ticks are at 10, 20 and 30 s.
            for (from, to, ticks) in [
                (7_600, 15_000, &[10_000][..]),
                (23_300, 41_000, &[30_000, 40_000]),
            ] {
                tokio::time::sleep_until(begin + ms(from)).await;
                let stop = CancellationToken::new();
                let clock = Arc::clone(&clock);
                let task = tokio::spawn(run(
                    s.clone(),
                    lan.clone(),
                    clock,
                    Duration::ZERO,
                    stop.clone(),
                ));
                for tick in ticks {
                    let id = *dead.iter().find(|id| is_member(&s, **id)).unwrap();
                    lan.set(id, MemberStatus::Failed);
                    tokio::time::sleep_until(begin + ms(tick - 100)).await;
                    assert!(is_member(&s, id), "{id} before {tick}");
                    tokio::time::sleep_until(begin + ms(tick + 500)).await;
                    assert!(!is_member(&s, id), "{id} after {tick}");
                }
                tokio::time::sleep_until(begin + ms(to)).await;
                stop.cancel();
                task.await?;
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    /// A tick 0.1 s after the election, while the health is that of an earlier term, in which a
    /// voter did not answer. Serf has not seen yet that it is back (ruling M4d-Q83).
    // req: RFT-005, RFT-004
    #[test]
    fn the_first_tick_waits_for_health() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await?;
            let back = others(&s)[0];
            let lan = observed(&s, &[7, back], &[7, back], &[]);
            let clock = SimClock::new(0);
            tokio::time::sleep(Duration::from_millis(9_900)).await;
            s.0.health.lock().unwrap().asked = at(9);
            let stop = CancellationToken::new();
            let (pool, ticks) = (lan.clone(), Arc::new(clock.clone()));
            tokio::spawn(run(s.clone(), pool, ticks, Duration::ZERO, stop.clone()));
            tokio::time::sleep(Duration::from_secs(3)).await;
            assert!(is_member(&s, back) && is_member(&s, 7));
            drop(observed(&s, &[7], &[], &[]));
            s.0.health.lock().unwrap().asked = clock.monotonic();
            // The tick goes on, and the next one keeps the phase.
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(is_member(&s, back) && !is_member(&s, 7));
            drop(observed(&s, &[back], &[], &[]));
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert!(is_member(&s, back));
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            assert!(!is_member(&s, back));
            stop.cancel();
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005, RFT-004
    #[test]
    fn isolated_leader_prunes_nothing() {
        use crate::support::{isolate, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            // One server is dead, and the other's last answer is still fresh.
            let dead = others(&s)[0];
            let lan = observed(&s, &[dead], &[dead], &[]);
            let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
            isolate(l, &rest);
            wait_until("heartbeats fail", || {
                s.metrics().borrow().millis_since_quorum_ack > Some(1000)
            })
            .await?;
            let last = last_index(&s);
            prune(&s, &*lan, Steps::All).await;
            // No quorum confirms it: nothing is forced out, and nothing is proposed.
            assert_eq!(lan.out(), [] as [String; 0]);
            assert_eq!(last_index(&s), last);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn unknown_server_is_removed_without_a_force_leave() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            assert!(s.0.group.keep(OURS));
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await?;
            let failed = others(&s)[0];
            let lan = observed(&s, &[7, failed], &[failed], &[7]);
            prune(&s, &*lan, Steps::All).await;
            // ruling M4d-Q57: the failed voter's member is forced out (server.md §5.4), the
            // unknown learner has none.
            assert_eq!(lan.out(), [format!("s{failed}")]);
            assert!(!is_member(&s, 7) && !is_member(&s, failed));
            assert_eq!(s.view().nodes.len(), 2);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005, RFT-004
    #[test]
    fn a_renamed_server_that_left_is_cleanups_to_remove() {
        use crate::reconcile::Reconciler;

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            assert!(s.0.group.keep(OURS));
            // The voter left under its new name; its old one is failed.
            let voter = others(&s)[0];
            let lan = observed(&s, &[voter], &[], &[]);
            lan.set(voter, MemberStatus::Left);
            let left = {
                let mut members = lan.members.lock().unwrap();
                let left = members.iter().find(|m| m.name == format!("s{voter}"));
                let left = left.unwrap().clone();
                members.push(MemberView {
                    name: "old".into(),
                    status: MemberStatus::Failed,
                    ..left.clone()
                });
                left
            };
            // ruling: M4d-Q112: the leave does not ask `MinQuorum`, so the entry is cleanup's.
            Reconciler::new(s.clone(), lan.clone())
                .handle(&left, false)
                .await;
            assert!(is_member(&s, voter));
            for (min_quorum, kept) in [(3, true), (0, false)] {
                let request = AutopilotSetConfigRequest {
                    config: AutopilotConfig {
                        min_quorum,
                        ..defaults()
                    },
                    ..AutopilotSetConfigRequest::default()
                };
                s.propose(entry(MessageType::Autopilot, &request).unwrap())
                    .await?;
                prune(&s, &*lan, Steps::All).await;
                assert_eq!(is_member(&s, voter), kept, "MinQuorum {min_quorum}");
            }
            assert_eq!(lan.out(), ["old"]);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005, RFT-004
    #[test]
    fn cleanup_keeps_a_live_voter_that_serf_calls_failed() {
        use crate::support::wait_until;

        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        let cc = c.clone();
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            c.converged(&c.all()).await?;
            let s = c.server(l).unwrap();
            assert!(s.0.group.keep(OURS));
            // `live` has the lower node ID, so it would go first.
            let (live, dead) = (others(&s)[0], others(&s)[1]);
            let host = c.all().into_iter().find(|i| node_id(*i, 3) == dead);
            c.crash(host.unwrap());
            wait_until("the crash", || c.running().len() == 2).await?;
            let lan = observed(&s, &[dead], &[live, dead], &[]);
            prune(&s, &*lan, Steps::All).await;
            // ruling M4d-Q83: without `live` the voters left could not commit.
            assert!(is_member(&s, live) && !is_member(&s, dead));
            assert_eq!(lan.out(), [format!("s{dead}")]);
            s.propose(kv_set("k", b"v".to_vec())).await?;
            Ok(())
        });
        cc.run(&mut sim);
    }

    // req: RFT-005
    #[test]
    fn a_server_that_came_back_is_not_removed() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 5, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            assert!(s.0.group.keep(OURS));
            let (first, second) = (others(&s)[0], others(&s)[1]);
            let lan = observed(&s, &[first, second], &[first, second], &[]);
            // The first removal waits for the lock while both servers come back.
            let held = s.membership_lock().lock().await;
            let pruning = tokio::spawn({
                let (s, lan) = (s.clone(), Arc::clone(&lan));
                async move { prune(&s, &*lan, Steps::All).await }
            });
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(lan.out(), [format!("s{first}")]);
            // One is alive in Serf again; the other answers its polls again.
            lan.set(first, MemberStatus::Alive);
            for e in &mut s.0.health.lock().unwrap().servers {
                e.stats = Some(Stats::default());
            }
            drop(held);
            pruning.await?;
            // ruling M4d-Q83: read again under the lock, and before the next force-leave.
            assert!(is_member(&s, first) && is_member(&s, second));
            assert_eq!(lan.out(), [format!("s{first}")]);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn a_prune_stops_at_its_first_failed_removal() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 5, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            assert!(s.0.group.keep(OURS));
            let (first, second) = (others(&s)[0], others(&s)[1]);
            let lan = observed(&s, &[first, second], &[first, second], &[]);
            // The removal times out on the lock.
            let held = s.membership_lock().lock().await;
            prune(&s, &*lan, Steps::All).await;
            // ruling M4d-Q72 (e)
            assert_eq!(lan.out(), [format!("s{first}")]);
            drop(held);
            assert!(is_member(&s, first) && is_member(&s, second));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn a_pause_holds_back_a_prune_past_its_confirmation() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            assert!(s.0.group.keep(OURS));
            let dead = others(&s)[0];
            let lan = observed(&s, &[dead], &[dead], &[]);
            let last = last_index(&s);
            tokio::join!(prune(&s, &*lan, Steps::All), async {
                // The prune is confirming the leadership now, a round trip.
                s.0.transfers.send_modify(|t| t.running = true);
                tokio::time::sleep(Duration::from_secs(1)).await;
                // ruling M4d-Q82
                assert_eq!(lan.out(), [] as [String; 0]);
                assert_eq!(last_index(&s), last);
                s.0.transfers.send_modify(|t| t.running = false);
            });
            assert_eq!(lan.out(), [format!("s{dead}")]);
            assert!(!is_member(&s, dead));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn a_learner_that_died_meanwhile_is_not_promoted() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            c.converged(&c.all()).await?;
            let s = c.server(l).unwrap();
            let (dies, lives) = (others(&s)[0], others(&s)[1]);
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([dies, lives]));
            s.0.raft.change_membership(demote, true).await?;
            let lan = observed(&s, &[], &[], &[]);
            // The change that promotes both waits for the lock.
            let held = s.membership_lock().lock().await;
            let clock = SimClock::new(0);
            tokio::join!(promote(&s, &*lan, &clock, clock.monotonic()), async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                for e in &mut s.0.health.lock().unwrap().servers {
                    e.healthy = e.id != dies;
                }
                drop(held);
            });
            assert_eq!(others(&s), [lives]);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn a_learner_that_names_another_group_is_not_promoted() {
        // ruling: M4d-Q97: rebuilt a moment ago under its old node ID, it answers its polls, and
        // the leader's last match with it is as good as any while nothing is written.
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            c.converged(&c.all()).await?;
            let s = c.server(l).unwrap();
            assert!(s.0.group.keep(OURS));
            let (rebuilt, lives) = (others(&s)[0], others(&s)[1]);
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([rebuilt, lives]));
            s.0.raft.change_membership(demote, true).await?;
            let lan = observed(&s, &[], &[], &[]);
            let theirs = "72".repeat(16);
            lan.tag(rebuilt, Some(&theirs));
            // The other one ran as a stray before, under another name, and at another address.
            {
                let mut members = lan.members.lock().unwrap();
                let now = members.iter().find(|m| m.name == format!("s{lives}"));
                let mut old = now.unwrap().clone();
                old.name = "old".into();
                old.tags.insert(crate::gossip::GROUP_TAG.into(), theirs);
                let mut moved = old.clone();
                old.status = MemberStatus::Failed;
                moved.name = "moved".into();
                moved.addr.set_ip([192, 0, 2, 9].into());
                members.extend([old, moved]);
            }
            let clock = SimClock::new(0);
            promote(&s, &*lan, &clock, clock.monotonic()).await;
            assert_eq!(others(&s), [lives]);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005, RFT-004
    #[test]
    fn only_a_member_of_this_group_is_forced_out() {
        // ruling: M4d-Q97: both groups share the pool.
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 5, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let (ours, theirs) = (Some("61".repeat(16)), Some("72".repeat(16)));
            for (id, tag, known) in [
                // It may be this server's group, but it need not.
                (6, ours.clone(), false),
                (7, None, false),
                (8, None, true),
                (9, Some("0".repeat(32)), true),
                (10, theirs, true),
                (11, ours, true),
            ] {
                if known {
                    s.0.group.keep(OURS);
                }
                s.add_nonvoter(id, format!("192.0.2.{id}:8300")).await?;
                let lan = observed(&s, &[id], &[id], &[]);
                lan.tag(id, tag.as_deref());
                prune(&s, &*lan, Steps::All).await;
                // The entry goes in any case.
                assert!(!is_member(&s, id), "{tag:?}");
                let out: &[&str] = if id == 11 { &["s11"] } else { &[] };
                assert_eq!(lan.out(), out, "{tag:?}, own ID known: {known}");
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn a_quiet_cluster_confirms_no_leadership() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let lan = observed(&s, &[], &[], &[]);
            // Without heartbeats, only a confirmation or an entry reaches the followers.
            s.0.raft.runtime_config().heartbeat(false);
            tokio::time::sleep(Duration::from_millis(500)).await;
            let follower = c.all().into_iter().find(|i| *i != l).unwrap();
            let follower = c.server(follower).unwrap();
            prune(&s, &*lan, Steps::All).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            // ruling M4d-Q82
            let age = follower.contact_age();
            assert!(age >= Duration::from_millis(400), "{age:?}");
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005, RFT-004
    #[test]
    fn a_joint_membership_a_lost_leader_left_is_finished() {
        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 4, &by_ip());
        let cc = c.clone();
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let one = BTreeSet::from([others(&s)[0]]);
            let demotion = ChangeMembers::RemoveVoters(one.clone());
            s.0.raft.change_membership(demotion, true).await?;
            // The leader is lost between the joint and the uniform step of a promotion.
            joint_step(&s, ChangeMembers::AddVoterIds(one)).await;
            let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
            wait_until("the joint step everywhere", || {
                let at = last_index(&s);
                rest.iter()
                    .all(|i| last_index(&c.server(*i).unwrap()) == at)
            })
            .await?;
            drop(s);
            c.crash(l);
            wait_until("the crash", || c.server(l).is_none()).await?;
            let new = c.server(c.wait_leader(&rest).await?).unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(joint_sets(&new), 2);
            let stop = CancellationToken::new();
            let clock: Arc<dyn Clock> = Arc::new(SimClock::new(0));
            let lan: Arc<dyn Members> = Arc::new(Forced::default());
            tokio::spawn(run(new.clone(), lan, clock, Duration::ZERO, stop.clone()));
            within(Duration::from_secs(11), "a uniform membership", || {
                joint_sets(&new) == 1
            })
            .await?;
            // The promotion took effect.
            let voters = new.view().nodes.into_iter().filter(|n| n.voter);
            assert_eq!(voters.count(), 4);
            stop.cancel();
            Ok(())
        });
        cc.run(&mut sim);
    }

    /// Starts `change` on leader `s` and stops it between the joint and the uniform step, as a
    /// leader that is lost there leaves it.
    async fn joint_step(s: &Server, change: ChangeMembers<u128, BasicNode>) {
        let raft = s.0.raft.clone();
        let change = tokio::spawn(async move { raft.change_membership(change, false).await });
        let mut metrics = s.metrics();
        while joint_sets(s) == 1 {
            metrics.changed().await.unwrap();
        }
        change.abort();
    }

    fn joint_sets(s: &Server) -> usize {
        let m = s.metrics();
        let m = m.borrow();
        m.membership_config.membership().get_joint_config().len()
    }

    // req: RFT-004
    #[test]
    fn a_live_server_that_an_open_change_drops_is_added_at_once() {
        // All left and came back, and the last to leave had begun to remove another.
        let mut sim = sim(200);
        let opts = NodeOpts {
            n: 3,
            ..NodeOpts::default()
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        let (cc, logs) = (c.clone(), capture::Logs::default());
        let (id_tx, id_rx) = std::sync::mpsc::channel();
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            wait_until("the pool", || crate::support::alive(&c, l) == 3).await?;
            // Past the young leader's first reconcile, and far from the next one.
            tokio::time::sleep(Duration::from_secs(5)).await;
            let dropped = others(&s)[0];
            id_tx.send(dropped)?;
            let member = || s.nodes().1.contains_key(&dropped);
            joint_step(&s, ChangeMembers::RemoveVoters(BTreeSet::from([dropped]))).await;
            assert!(member());
            within(Duration::from_secs(11), "the end of the change", || {
                joint_sets(&s) == 1
            })
            .await?;
            within(Duration::from_secs(2), "the server again", member).await
        });
        tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
        let dropped = uuid::Uuid::from_u128(id_rx.recv().unwrap());
        let lines = logs.lines();
        let finished: Vec<_> = lines
            .iter()
            .filter(|l| l.contains("that an earlier leader had begun"))
            .collect();
        assert_eq!(finished.len(), 1, "{lines:#?}");
        assert!(
            finished[0].contains(&format!("removed={dropped}")),
            "{finished:?}"
        );
    }

    // req: RFT-004
    #[test]
    fn a_change_in_progress_is_tried_again() {
        use crate::support::{heal, isolate};

        // ruling: M4d-Q124
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let raft = s.0.raft.clone();
            let wrong = BTreeMap::from([(s.nodes().0, BasicNode::new("192.0.2.9:8300"))]);
            raft.change_membership(ChangeMembers::SetNodes(wrong), true)
                .await?;
            wait_until("the wrong address", || s.elsewhere().is_some()).await?;
            // Another change that waits for its quorum, for less than an election takes.
            let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
            isolate(l, &rest);
            let node = BasicNode::new("192.0.2.7:8300");
            let other = tokio::spawn(async move { raft.add_learner(7, node, false).await });
            wait_until("the other change", || is_member(&s, 7)).await?;
            let stop = CancellationToken::new();
            let clock: Arc<dyn Clock> = Arc::new(SimClock::new(0));
            let lan: Arc<dyn Members> = Arc::new(Forced::default());
            let task = tokio::spawn(run(s.clone(), lan, clock, Duration::ZERO, stop.clone()));
            tokio::time::sleep(Duration::from_millis(400)).await;
            assert!(!other.is_finished() && s.elsewhere().is_some());
            heal(l, &rest);
            other.await??;
            assert!(s.elsewhere().is_some());
            // Not at the next run, 10 s later.
            let second = Duration::from_secs(1) + Duration::from_millis(20);
            within(second, "the address", || s.elsewhere().is_none()).await?;
            stop.cancel();
            task.await?;
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004
    #[test]
    fn a_leader_corrects_its_address_in_an_open_change() {
        // ruling: M4d-Q124: the change can be finished as before.
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 4, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let (me, own) = (s.nodes().0, s.0.rpc_addr.clone());
            let gone = others(&s)[0];
            let wrong = BTreeMap::from([(me, BasicNode::new("192.0.2.9:8300"))]);
            let raft = s.0.raft.clone();
            raft.change_membership(ChangeMembers::SetNodes(wrong), true)
                .await?;
            wait_until("the wrong address", || s.elsewhere().is_some()).await?;
            joint_step(&s, ChangeMembers::RemoveVoters(BTreeSet::from([gone]))).await;
            wait_until("the end of the joint step", || {
                let m = s.metrics();
                let m = m.borrow();
                m.last_applied.map(|a| a.index) == m.last_log_index
            })
            .await?;
            s.readdress(me, own.clone()).await?;
            assert_eq!((s.elsewhere(), joint_sets(&s)), (None, 2));
            s.finish_joint().await?;
            assert_eq!((s.elsewhere(), joint_sets(&s)), (None, 1));
            assert!(!s.nodes().1.contains_key(&gone));
            // Not another address, and not another voter.
            for (id, to) in [(me, "192.0.2.8:8300"), (others(&s)[0], &own)] {
                let e = s.readdress(id, to.to_owned()).await.unwrap_err();
                assert_eq!(
                    e,
                    MembershipError::Refused("a voter's address is not changed")
                );
            }
            // Nor one that another member has.
            let both = [(me, "192.0.2.9:8300"), (77, &own)].map(|(i, a)| (i, BasicNode::new(a)));
            raft.change_membership(ChangeMembers::SetNodes(both.into()), true)
                .await?;
            let e = s.readdress(me, own.clone()).await.unwrap_err();
            assert_eq!(e, MembershipError::Refused(ADDRESS_TAKEN));
            Ok(())
        });
        sim.run().unwrap();
    }

    /// A clock whose wall time a test moves; its monotonic time is the simulation's.
    #[derive(Debug, Clone)]
    struct Stepped(SimClock, Arc<AtomicI64>);

    impl Clock for Stepped {
        fn now(&self) -> jiff::Timestamp {
            self.0.now() + jiff::SignedDuration::from_secs(self.1.load(Ordering::SeqCst))
        }

        fn monotonic(&self) -> Duration {
            self.0.monotonic()
        }

        fn sleep(&self, d: Duration) -> kiyome_core::Sleep {
            self.0.sleep(d)
        }
    }

    /// Two learners, stable from 0 s and from 8 s of autopilot's time. The tick at 10 s waits
    /// for the membership lock until 16 s. The wall clock jumps by `jump` seconds before that
    /// tick and again within it. The first is promoted at that tick, the second at the next, at
    /// 20 s.
    fn promotions_across_wall_clock_jumps(jump: i64) {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &by_ip());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            c.converged(&c.all()).await?;
            let s = c.server(l).unwrap();
            let (first, second) = (others(&s)[0], others(&s)[1]);
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([first, second]));
            s.0.raft.change_membership(demote, true).await?;
            let wall = Arc::new(AtomicI64::new(0));
            let clock = Stepped(SimClock::new(0), Arc::clone(&wall));
            let lan = observed(&s, &[], &[], &[]);
            for e in &mut s.0.health.lock().unwrap().servers {
                e.stable_since = crate::health::go_now(&clock);
                e.stable_from = at(if e.id == second { 8 } else { 0 });
            }
            let start = tokio::time::Instant::now();
            let until = |t: u64| tokio::time::sleep_until(start + at(t));
            let stop = CancellationToken::new();
            let clock = Arc::new(clock);
            tokio::spawn(run(s.clone(), lan, clock, Duration::ZERO, stop.clone()));
            until(7).await;
            wall.store(jump, Ordering::SeqCst);
            until(9).await;
            let held = s.membership_lock().lock().await;
            until(12).await;
            wall.store(2 * jump, Ordering::SeqCst);
            until(16).await;
            assert_eq!(others(&s), [] as [u128; 0]);
            drop(held);
            until(19).await;
            assert_eq!(others(&s), [first]);
            until(21).await;
            assert_eq!(others(&s).len(), 2);
            stop.cancel();
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005, ARC-7
    #[test]
    fn a_wall_clock_jump_does_not_move_promotions() {
        promotions_across_wall_clock_jumps(3600);
        promotions_across_wall_clock_jumps(-3600);
    }

    // req: RFT-005
    #[test]
    fn default_config_request_follows_the_config() {
        let dir = tempfile::tempdir().unwrap();
        let extra = "autopilot {\n  cleanup_dead_servers = false\n  min_quorum = 3\n  server_stabilization_time = \"30s\"\n}\n";
        let cfg = config(dir.path(), "", extra);
        let r = default_config_request(&cfg);
        assert!(r.cas);
        assert_eq!(r.datacenter, "dc1");
        let c = &r.config;
        assert!(!c.cleanup_dead_servers);
        assert_eq!(
            (c.min_quorum, c.server_stabilization_time),
            (3, 30_000_000_000)
        );
        // config.md §5.1's defaults for the keys not set.
        assert_eq!(
            (c.last_contact_threshold, c.max_trailing_logs),
            (200_000_000, 250)
        );
        // rpc.md §9.17 q: CAS with index 0 writes only while none is stored.
        assert_eq!((c.modify_index, c.create_index), (0, 0));
    }

    // req: RFT-005
    #[test]
    fn operator_config_is_not_overwritten_by_the_default() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let set = AutopilotSetConfigRequest {
                config: AutopilotConfig {
                    min_quorum: 3,
                    ..autopilot_defaults()
                },
                ..AutopilotSetConfigRequest::default()
            };
            rpc(&addr(1), "Operator.AutopilotSetConfiguration", &enc(&set)).await?;
            let request = default_config_request(&s.0.config);
            let committed = s
                .propose(entry(MessageType::Autopilot, &request).unwrap())
                .await?;
            assert_eq!(committed.applied, Applied::Bool(false));
            let stored = s.reader().snapshot().autopilot_config().cloned().unwrap();
            assert_eq!(stored.min_quorum, 3);
            // The subsystem sees a stored config and ends without writing.
            let index = s.reader().snapshot().index();
            let clock: Arc<dyn Clock> = Arc::new(c.clock(1).clone());
            run_config(s.clone(), clock, CancellationToken::new()).await;
            assert_eq!(s.reader().snapshot().index(), index);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn default_config_is_written_once() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            assert!(s.reader().snapshot().autopilot_config().is_none());
            let clock: Arc<dyn Clock> = Arc::new(c.clock(1).clone());
            // A stopped subsystem writes nothing.
            let stop = CancellationToken::new();
            stop.cancel();
            run_config(s.clone(), Arc::clone(&clock), stop).await;
            assert!(s.reader().snapshot().autopilot_config().is_none());
            run_config(s.clone(), clock, CancellationToken::new()).await;
            let stored = s.reader().snapshot().autopilot_config().cloned().unwrap();
            let mut want = default_config_request(&s.0.config).config;
            want.create_index = stored.create_index;
            want.modify_index = stored.modify_index;
            assert_eq!(*stored, want);
            assert!(stored.create_index > 0);
            Ok(())
        });
        sim.run().unwrap();
    }
}
