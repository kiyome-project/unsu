//! The leader's autopilot subsystems (`server.md` §4 step 3, §9.4 to §9.6): `autopilot-config`
//! writes the default configuration once, unless one is stored (ruling M4d-Q54); `autopilot`
//! promotes stable learners and removes dead servers every 10 s (rulings M4d-Q56, Q57).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::Clock;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use unsu_config::Config;
use unsu_fsm::MessageType;
use unsu_structs::go::GoTime;
use unsu_structs::{AutopilotConfig, AutopilotSetConfigRequest};

use crate::Server;
use crate::endpoints::{autopilot_defaults, entry};
use crate::health::{HealthState, SerfState, ServerHealth, go_now};
use crate::leader::Members;

/// How often autopilot promotes and prunes (`server.md` §10, the membership interval).
pub(crate) const AUTOPILOT_INTERVAL: Duration = Duration::from_secs(10);

/// `server.md` §9.6: a voter removal would go below `MinQuorum`.
const BELOW_MIN_QUORUM: &str =
    "will not remove server as it would leave less voters than the minimum number allowed";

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

/// `t` in nanoseconds since Go's epoch.
fn nanos(t: GoTime) -> i128 {
    i128::from(t.sec) * 1_000_000_000 + i128::from(t.nsec)
}

/// The learners to promote now (`server.md` §9.5; ruling M4d-Q56): each one of `learners` that
/// is healthy, in `caught_up` (the leader's own replication reaches it), and stable for
/// `ServerStabilizationTime`, which counts as 0 while autopilot, started at `started`, is
/// younger than that.
pub(crate) fn promotions(
    health: &HealthState,
    learners: &BTreeSet<u128>,
    caught_up: &BTreeSet<u128>,
    config: &AutopilotConfig,
    now: GoTime,
    started: GoTime,
) -> BTreeSet<u128> {
    let wait = i128::from(config.server_stabilization_time);
    let young = nanos(now) - nanos(started) < wait;
    health
        .servers
        .iter()
        .filter(|s| s.healthy && learners.contains(&s.id) && caught_up.contains(&s.id))
        .filter(|s| young || nanos(now) - nanos(s.stable_since) >= wait)
        .map(|s| s.id)
        .collect()
}

/// The dead servers to remove, in order, and why the voters left are kept.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Prune {
    pub(crate) remove: Vec<u128>,
    pub(crate) refused: Option<&'static str>,
}

/// Which of `server.md` §9.6's steps a prune runs: a kick after a learner is added runs only
/// the learner steps, so voters are removed at most once per tick (ruling M4d-Q72 (b)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Steps {
    Learners,
    All,
}

/// Whether the health loop shows `s` failing: no stats from its last poll, or a `LastContact`
/// past the threshold (ruling M4d-Q72 (d)).
fn failing(s: &ServerHealth, config: &AutopilotConfig) -> bool {
    s.stats
        .is_none_or(|st| !(0..=config.last_contact_threshold).contains(&st.last_contact_ns))
}

/// `server.md` §9.6's three steps, in order (rulings M4d-Q57, Q72): learners `failed` or
/// `left`, then learners `unknown`, without limit; then, with [`Steps::All`], voters `failed`
/// or `left`, and `unknown` ones the health loop shows [`failing`], in node-ID order while
/// `voters − 1 ≥ MinQuorum` and `(voters − 1) / 2 ≥ 1`, each removal lowering both. `voters`
/// are the membership's, dead ones included; `local` is never removed; nothing is without
/// `CleanupDeadServers`.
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
    let mut doomed: Vec<u128> = dead(true)
        .filter(|s| gone(s) || failing(s, config))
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
        prune.remove.push(id);
        count -= 1;
        max -= 1;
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

/// The `autopilot` subsystem (`server.md` §9.1; rulings M4d-Q56, Q57): a tick every
/// [`AUTOPILOT_INTERVAL`] from its start, the phase fixed then, promotes and then prunes; a kick
/// ([`Server::kick_autopilot`]) prunes the learners at once (ruling M4d-Q72 (b)). `stop` ends it
/// within one await.
pub(crate) async fn run(
    server: Server,
    lan: Arc<dyn Members>,
    clock: Arc<dyn Clock>,
    stop: CancellationToken,
) {
    let started = go_now(&*clock);
    let ticks = async {
        let mut sleep = clock.sleep(AUTOPILOT_INTERVAL);
        loop {
            tokio::select! {
                biased;
                () = &mut sleep => {}
                () = server.0.autopilot_kick.notified() => {
                    prune(&server, &*lan, Steps::Learners).await;
                    continue;
                }
            }
            let began = clock.now();
            promote(&server, &*clock, started).await;
            prune(&server, &*lan, Steps::All).await;
            // The next tick keeps the phase; a wall clock that jumps moves it by at most one
            // interval.
            let spent = Duration::try_from(clock.now().duration_since(began)).unwrap_or_default();
            sleep = clock.sleep(AUTOPILOT_INTERVAL.saturating_sub(spent));
        }
    };
    stop.run_until_cancelled(ticks).await;
}

/// Promotes, in one change, every learner [`promotions`] gives (`server.md` §9.5), each bound to
/// the address its health was judged at (ruling M4d-Q71). Caught-up is read at the tick.
async fn promote(server: &Server, clock: &dyn Clock, started: GoTime) {
    let config = stored_config(server);
    let health = server.health_state();
    let (learners, caught) = {
        let m = server.metrics();
        let m = m.borrow();
        let learners: BTreeSet<u128> = m.membership_config.membership().learner_ids().collect();
        let matched = m.replication.iter().flatten();
        let matched = matched.map(|(id, l)| (*id, l.map(|l| l.index)));
        let last = m.last_log_index.unwrap_or(0);
        (learners, caught_up(matched, last, config.max_trailing_logs))
    };
    let ids = promotions(&health, &learners, &caught, &config, go_now(clock), started);
    if ids.is_empty() {
        return;
    }
    let mut pairs = BTreeMap::new();
    for s in health.servers.iter().filter(|s| ids.contains(&s.id)) {
        let id = uuid::Uuid::from_u128(s.id);
        info!(id = %id, name = %s.name, address = %s.addr, "Promoting server"); // server.md §9.5
        pairs.insert(s.id, s.addr.clone());
    }
    if let Err(e) = server.promote(pairs).await {
        // unsu text
        warn!(error = %e, "failed to promote servers");
    }
}

/// Removes, one at a time, the dead servers [`removals`] gives for `steps` (`server.md` §9.6),
/// when the stored config allows and a quorum confirms the leadership now: an isolated leader
/// sees every other server failed (ruling M4d-Q72 (a)). A `failed` or `left` server's member is
/// forced out first (`server.md` §5.4); an `unknown` one has none, so a new member at its
/// address or under its name stays (ruling M4d-Q57). The first removal that fails ends the
/// prune (ruling M4d-Q72 (e)): the confirmation may be stale by then.
async fn prune(server: &Server, lan: &dyn Members, steps: Steps) {
    let config = stored_config(server);
    if !config.cleanup_dead_servers {
        return;
    }
    let confirm = server.0.raft.ensure_linearizable();
    if !matches!(
        tokio::time::timeout(server.0.propose_timeout, confirm).await,
        Ok(Ok(_))
    ) {
        return;
    }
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
    let p = removals(&health, local, &voters, &config, steps);
    if let Some(why) = p.refused {
        warn!("{why}");
    }
    for s in p
        .remove
        .iter()
        .filter_map(|id| health.servers.iter().find(|s| s.id == *id))
    {
        let id = uuid::Uuid::from_u128(s.id);
        // server.md §9.6
        info!(id = %id, name = %s.name, address = %s.addr, "Attempting removal of failed server node");
        if matches!(s.serf, SerfState::Failed | SerfState::Left)
            && let Err(e) = lan.force_leave(&s.name).await
        {
            // unsu text
            warn!(name = %s.name, error = %e, "failed to force the dead server out");
        }
        if let Err(e) = server.remove_server(s.id).await {
            // unsu text
            warn!(id = %id, error = %e, "failed to remove the dead server");
            return;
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
            server.propose(e).await.map_err(|e| e.to_string())
        };
        match stop.run_until_cancelled(write).await {
            None => return,
            Some(Ok(_)) => {}
            // unsu text
            Some(Err(e)) => {
                warn!(error = %e, "failed to write the default autopilot configuration");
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
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use kiyome_gossip::PoolError;
    use unsu_fsm::Applied;

    use super::*;
    use crate::gossip::MemberView;
    use crate::health::ServerHealth;
    use crate::support::{Cluster, EPOCH, Opts, addr, config, enc, rpc, sim};

    /// `sec` seconds after [`EPOCH`].
    fn at(sec: i64) -> GoTime {
        GoTime::from_unix(EPOCH + sec, 0)
    }

    /// Server `id`, a voter or a learner, `healthy` and stable since `at(since)`.
    fn server(id: u128, voter: bool, serf: SerfState, healthy: bool, since: i64) -> ServerHealth {
        ServerHealth {
            id,
            name: format!("s{id}"),
            addr: format!("10.0.0.{id}:8300"),
            voter,
            leader: false,
            serf,
            stats: None,
            healthy,
            stable_since: at(since),
        }
    }

    fn state(servers: Vec<ServerHealth>) -> HealthState {
        HealthState {
            servers,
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
                refused: None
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
        let servers = vec![
            server(1, true, SerfState::Alive, true, 0),
            server(2, true, SerfState::Alive, true, 0),
            server(5, true, SerfState::Failed, false, 0),
            server(3, true, SerfState::Failed, false, 0),
            server(4, true, SerfState::Unknown, false, 0),
        ];
        let p = all(&state(servers), 1, &defaults());
        // server.md §9.6 AP6b: (5 − 1) / 2 = 2 at most, in node-ID order (ruling M4d-Q57).
        assert_eq!(p.remove, [3, 4]);
        assert_eq!(
            p.refused,
            Some("will not remove server: removal of a majority of servers is not safe")
        );
    }

    // req: RFT-005
    #[test]
    fn leader_is_never_removed() {
        for serf in [SerfState::Failed, SerfState::Left, SerfState::Unknown] {
            let servers = (1..=5)
                .map(|i| server(i, true, serf, false, 0))
                .collect::<Vec<_>>();
            let p = all(&state(servers), 3, &defaults());
            assert!(!p.remove.contains(&3), "{serf:?}: {p:?}");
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
        use crate::health::{Stats, assess};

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
        let lead = Some((10, 1));
        let config = defaults();
        let before = assess(
            &state(vec![]),
            vec![at_addr("a:8300")],
            lead,
            &config,
            at(0),
        );
        let stable = assess(&before, vec![at_addr("a:8300")], lead, &config, at(50));
        let learners = ids(&[7]);
        let go = |h: &HealthState, t| promotions(h, &learners, &learners, &config, at(t), at(-100));
        assert_eq!(go(&stable, 50), learners);
        // ruling M4d-Q71: the same node ID at another address is dated anew.
        let moved = assess(&stable, vec![at_addr("b:8300")], lead, &config, at(55));
        assert_eq!(moved.servers[0].stable_since, at(55));
        assert_eq!(go(&moved, 60), ids(&[]));
        assert_eq!(go(&moved, 65), learners);
    }

    // req: RFT-005
    #[test]
    fn unknown_voter_that_answers_its_polls_is_kept() {
        let figures = |contact_ms: i64| {
            Some(crate::health::Stats {
                last_contact_ns: contact_ms * 1_000_000,
                last_index: 10,
                last_term: 1,
            })
        };
        let unknown = |id, voter, contact_ms| ServerHealth {
            stats: figures(contact_ms),
            ..server(id, voter, SerfState::Unknown, false, 0)
        };
        let servers = vec![
            server(1, true, SerfState::Alive, true, 0),
            server(2, true, SerfState::Alive, true, 0),
            server(3, true, SerfState::Alive, true, 0),
            server(4, true, SerfState::Alive, true, 0),
            unknown(5, true, 50),
            unknown(6, true, 300),
            unknown(9, false, 50),
        ];
        // ruling M4d-Q72 (d): `5` is missing from gossip only, Raft reaches it (50 ms, under
        // the 200 ms threshold); `6` is failing too. A learner needs no such proof.
        assert_eq!(all(&state(servers), 1, &defaults()).remove, [9, 6]);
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
        let one = vec![server(3, true, SerfState::Failed, false, 0)];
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

    /// A LAN pool that records the members forced out.
    #[derive(Default)]
    struct Forced(Mutex<Vec<String>>);

    impl Members for Forced {
        fn members(&self) -> Vec<MemberView> {
            Vec::new()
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
            self.0.lock().unwrap().push(name.into());
            Box::pin(std::future::ready(Ok(())))
        }
    }

    // req: RFT-005
    #[test]
    fn a_kick_prunes_learners_at_once_and_voters_at_the_tick() {
        use crate::support::{SimClock, within};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await?;
            let view = s.view();
            let failed = view.nodes.iter().find(|n| n.voter && n.id != view.me);
            let failed = failed.unwrap().id;
            let entries = view
                .nodes
                .iter()
                .map(|n| {
                    let serf = if n.id == 7 || n.id == failed {
                        SerfState::Failed
                    } else {
                        SerfState::Alive
                    };
                    ServerHealth {
                        addr: n.addr.clone(),
                        ..server(n.id, n.voter, serf, serf == SerfState::Alive, 0)
                    }
                })
                .collect();
            *s.0.health.lock().unwrap() = state(entries);
            let stop = CancellationToken::new();
            let lan: Arc<dyn Members> = Arc::new(Forced::default());
            let clock: Arc<dyn Clock> = Arc::new(SimClock::new(0));
            let task = tokio::spawn(run(s.clone(), lan, clock, stop.clone()));
            let member = |id: u128| s.view().nodes.iter().any(|n| n.id == id);
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(member(7) && member(failed));
            // server.md §9.1: a kick prunes at once; ruling M4d-Q72 (b): the learners only.
            s.kick_autopilot();
            within(Duration::from_secs(1), "the learner is removed", || {
                !member(7)
            })
            .await?;
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert!(member(failed));
            // The tick (10 s from the start) removes the voter.
            within(Duration::from_secs(5), "the voter is removed", || {
                !member(failed)
            })
            .await?;
            stop.cancel();
            task.await?;
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005, RFT-004
    #[test]
    fn isolated_leader_prunes_nothing() {
        use crate::support::{isolate, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let view = s.view();
            // Every other server failed, as an isolated leader's Serf soon says.
            let entries = view
                .nodes
                .iter()
                .map(|n| {
                    let serf = if n.id == view.me {
                        SerfState::Alive
                    } else {
                        SerfState::Failed
                    };
                    ServerHealth {
                        addr: n.addr.clone(),
                        ..server(n.id, n.voter, serf, serf == SerfState::Alive, 0)
                    }
                })
                .collect();
            *s.0.health.lock().unwrap() = state(entries);
            let others: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
            isolate(l, &others);
            wait_until("heartbeats fail", || {
                s.metrics().borrow().millis_since_quorum_ack > Some(1000)
            })
            .await?;
            let lan = Forced::default();
            let last = s.metrics().borrow().last_log_index;
            prune(&s, &lan, Steps::All).await;
            // No quorum confirms it: nothing is forced out, and nothing is proposed.
            assert_eq!(*lan.0.lock().unwrap(), [] as [String; 0]);
            assert_eq!(s.metrics().borrow().last_log_index, last);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn unknown_server_is_removed_without_a_force_leave() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await?;
            let view = s.view();
            let failed = view.nodes.iter().find(|n| n.voter && n.id != view.me);
            let failed = failed.unwrap().id;
            let entries = view
                .nodes
                .iter()
                .map(|n| {
                    let serf = match n.id {
                        7 => SerfState::Unknown,
                        id if id == failed => SerfState::Failed,
                        _ => SerfState::Alive,
                    };
                    ServerHealth {
                        addr: n.addr.clone(),
                        ..server(n.id, n.voter, serf, serf == SerfState::Alive, 0)
                    }
                })
                .collect();
            *s.0.health.lock().unwrap() = state(entries);
            let lan = Forced::default();
            prune(&s, &lan, Steps::All).await;
            // ruling M4d-Q57: the failed voter's member is forced out (server.md §5.4), the
            // unknown learner has none.
            assert_eq!(*lan.0.lock().unwrap(), [format!("s{failed}")]);
            let nodes: Vec<u128> = s.view().nodes.iter().map(|n| n.id).collect();
            assert!(!nodes.contains(&7) && !nodes.contains(&failed), "{nodes:?}");
            assert_eq!(nodes.len(), 2);
            Ok(())
        });
        sim.run().unwrap();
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
