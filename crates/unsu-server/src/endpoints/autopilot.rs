//! `Operator.ServerHealth` and `Operator.AutopilotState` (`rpc.md` §5.1, §9.16 m, §9.17 w;
//! `server.md` §9.2 to §9.4; rulings M4c-Q108, Q137): computed on each call from openraft's
//! metrics, since there is no health loop before M4d.

use std::collections::BTreeSet;
use std::sync::PoisonError;

use indexmap::IndexMap;
use kiyome_raft::openraft::ServerState;
use unsu_structs::go::GoTime;
use unsu_structs::{
    AutopilotHealthReply, AutopilotServerHealth, AutopilotStateReply, AutopilotStateServer,
    AutopilotStateServerHealth, AutopilotStateServerInfo, AutopilotStateServerStats,
};

use super::operator::autopilot_defaults;
use crate::Server;
use crate::server::leading;

/// The version every server reports (OQ-03; ruling M4c-Q137).
const VERSION: &str = "2.1.1";

/// One server's figures (ruling M4c-Q137).
pub(crate) struct Figure {
    pub(crate) id: u128,
    pub(crate) addr: String,
    pub(crate) voter: bool,
    pub(crate) leader: bool,
    pub(crate) last_contact_ns: i64,
    pub(crate) last_index: u64,
    pub(crate) last_term: u64,
    pub(crate) healthy: bool,
    pub(crate) stable_since: GoTime,
}

impl Server {
    /// The membership in its order (ruling M4c-Q27) with each server's figures: the leader's
    /// view on the leader (ruling M4c-Q137), this server's own elsewhere (ruling M4c-Q108).
    pub(crate) fn figures(&self) -> Vec<Figure> {
        let s = self.reader().snapshot();
        let config = s
            .autopilot_config()
            .map_or_else(autopilot_defaults, |c| (**c).clone());
        // Before the metrics are borrowed (final review I1).
        let (_, contact) = self.contact_meta();
        // Taken before the term is read (final review B-M2), so two calls that straddle an
        // election cannot store the older term last.
        let mut guard = self
            .0
            .stable_since
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let term;
        let mut figures: Vec<Figure> = {
            let m = self.0.raft.metrics();
            let m = m.borrow();
            term = leading(&m);
            let leads = m.state == ServerState::Leader;
            let membership = m.membership_config.membership();
            let voters: BTreeSet<u128> = membership.voter_ids().collect();
            let own_index = m.last_log_index.unwrap_or(0);
            // ruling: M4c-Q137: openraft 0.9 has no per-follower contact time.
            let ack = m
                .millis_since_quorum_ack
                .unwrap_or(0)
                .saturating_mul(1_000_000);
            membership
                .nodes()
                .map(|(id, node)| {
                    let (last_contact_ns, last_index, last_term) = if *id == m.id {
                        (0, own_index, m.current_term)
                    } else if leads {
                        let matched = m.replication.as_ref().and_then(|r| r.get(id).copied());
                        let matched = matched.flatten();
                        (
                            i64::try_from(ack).unwrap_or(i64::MAX),
                            matched.map_or(0, |l| l.index),
                            matched.map_or(0, |l| l.leader_id.term),
                        )
                    } else if m.current_leader == Some(*id) {
                        // ruling: M4c-Q108: openraft 0.9 shows a follower no commit index; the
                        // applied one is at most it.
                        let applied = m.last_applied.map_or(0, |l| l.index);
                        (contact, applied, m.current_term)
                    } else {
                        (0, own_index, m.current_term)
                    };
                    Figure {
                        id: *id,
                        addr: node.addr.clone(),
                        voter: voters.contains(id),
                        leader: m.current_leader == Some(*id),
                        last_contact_ns,
                        last_index,
                        last_term,
                        healthy: false,
                        stable_since: GoTime::default(),
                    }
                })
                .collect()
        };
        // server.md §9.2: measured against the leader's own figures.
        let (lead_index, lead_term) = figures
            .iter()
            .find(|f| f.leader)
            .map_or((0, 0), |f| (f.last_index, f.last_term));
        let now = self.0.clock.now();
        let now = GoTime {
            // rpc.md §9.17 w: zone bytes `00 00`.
            offset_min: 0,
            ..GoTime::from_unix(
                now.as_second(),
                u32::try_from(now.subsec_nanosecond()).unwrap_or(0),
            )
        };
        let (since_term, stable) = &mut *guard;
        // ruling: M4c-Q137: a new leader starts from an empty state (server.md §9.2). The term
        // is read and checked under one hold of the lock, so no call sees the old term's
        // times.
        if *since_term != term {
            *since_term = term;
            stable.clear();
        }
        stable.retain(|id, _| figures.iter().any(|f| f.id == *id));
        for f in &mut figures {
            // server.md §9.2, in its order; serf status is alive for all before M4d.
            f.healthy = lead_index != 0
                && lead_term != 0
                && (0..=config.last_contact_threshold).contains(&f.last_contact_ns)
                && f.last_term == lead_term
                && f.last_index.saturating_add(config.max_trailing_logs) >= lead_index;
            // ruling: M4c-Q137: set when first seen and when the health flips.
            let seen = stable.entry(f.id).or_insert((f.healthy, now));
            if seen.0 != f.healthy {
                *seen = (f.healthy, now);
            }
            f.stable_since = seen.1;
        }
        figures
    }

    /// `Healthy`, and `FailureTolerance` (`server.md` §9.3): healthy voters minus the quorum of
    /// the voters, at least 0.
    fn tolerance(figures: &[Figure]) -> (bool, i64) {
        let voters = figures.iter().filter(|f| f.voter).count();
        let healthy_voters = figures.iter().filter(|f| f.voter && f.healthy).count();
        let tolerance = healthy_voters.saturating_sub(voters / 2 + 1);
        (
            figures.iter().all(|f| f.healthy),
            i64::try_from(tolerance).unwrap_or(i64::MAX),
        )
    }

    /// `Name`: this server's `node_name` for itself, `""` for the others (ruling M4c-Q97).
    fn name_of(&self, id: u128) -> String {
        let me = self.0.raft.metrics().borrow().id;
        if id == me {
            self.0.config.node_name.clone()
        } else {
            String::new()
        }
    }

    /// The `Operator.ServerHealth` reply (`rpc.md` §9.17 w).
    pub(crate) fn health(&self) -> AutopilotHealthReply {
        let figures = self.figures();
        let (healthy, failure_tolerance) = Self::tolerance(&figures);
        let servers = figures
            .into_iter()
            .map(|f| AutopilotServerHealth {
                address: f.addr,
                healthy: f.healthy,
                id: uuid::Uuid::from_u128(f.id).to_string(),
                last_contact: f.last_contact_ns,
                last_index: f.last_index,
                last_term: f.last_term,
                leader: f.leader,
                name: self.name_of(f.id),
                // rpc.md §9.17 w: 1 for an alive member.
                serf_status: 1,
                stable_since: f.stable_since,
                version: VERSION.to_owned(),
                voter: f.voter,
            })
            .collect();
        AutopilotHealthReply {
            failure_tolerance,
            healthy,
            servers: Some(servers),
        }
    }

    /// The `Operator.AutopilotState` reply (`rpc.md` §9.16 m, §9.17 w; `server.md` §9.4).
    pub(crate) fn autopilot_state(&self) -> AutopilotStateReply {
        let figures = self.figures();
        let (healthy, failure_tolerance) = Self::tolerance(&figures);
        let id = |f: &Figure| uuid::Uuid::from_u128(f.id).to_string();
        let leader = figures.iter().find(|f| f.leader);
        // rpc.md §9.17 w: the leader first.
        let voters = leader
            .filter(|f| f.voter)
            .into_iter()
            .chain(figures.iter().filter(|f| f.voter && !f.leader))
            .map(id)
            .collect();
        let leader = leader.map(id).unwrap_or_default();
        let servers = figures
            .iter()
            .map(|f| {
                // server.md §9.4: a learner is a non-voter.
                let state = match (f.leader, f.voter) {
                    (true, _) => "leader",
                    (false, true) => "voter",
                    (false, false) => "non-voter",
                };
                // rpc.md §9.16 m
                let meta = IndexMap::from([
                    ("consul-network-segment".to_owned(), String::new()),
                    ("consul-version".to_owned(), VERSION.to_owned()),
                ]);
                let server = AutopilotStateServer {
                    health: AutopilotStateServerHealth {
                        healthy: f.healthy,
                        stable_since: f.stable_since,
                    },
                    server: AutopilotStateServerInfo {
                        address: f.addr.clone(),
                        id: id(f),
                        is_leader: f.leader,
                        meta: Some(meta),
                        name: self.name_of(f.id),
                        node_status: "alive".to_owned(),
                        node_type: "voter".to_owned(),
                        raft_version: 3,
                        version: VERSION.to_owned(),
                        ..AutopilotStateServerInfo::default()
                    },
                    state: state.to_owned(),
                    stats: AutopilotStateServerStats {
                        last_contact: f.last_contact_ns,
                        last_index: f.last_index,
                        last_term: f.last_term,
                    },
                };
                (id(f), server)
            })
            .collect();
        AutopilotStateReply {
            failure_tolerance,
            healthy,
            leader,
            servers: Some(servers),
            voters: Some(voters),
            ..AutopilotStateReply::default()
        }
    }
}
