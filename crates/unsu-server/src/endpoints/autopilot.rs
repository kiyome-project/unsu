//! `Operator.ServerHealth` and `Operator.AutopilotState` (`rpc.md` §5.1, §9.16 m, §9.17 w;
//! `server.md` §9.2 to §9.4; ruling M4d-Q53): answered from the health loop's last tick on the
//! server that answers, the leader for a default call, this server for a stale one. For up to
//! one tick after a leader change, the new leader may still name the old one as `Leader`.

use indexmap::IndexMap;
use unsu_structs::{
    AutopilotHealthReply, AutopilotServerHealth, AutopilotStateReply, AutopilotStateServer,
    AutopilotStateServerHealth, AutopilotStateServerInfo, AutopilotStateServerStats,
};

use crate::Server;
use crate::health::ServerHealth;

/// The version every server reports (OQ-03; ruling M4c-Q137).
const VERSION: &str = "2.1.1";

/// The server ID, the UUID string of the node ID (ruling M4c-Q97).
fn id(s: &ServerHealth) -> String {
    uuid::Uuid::from_u128(s.id).to_string()
}

impl Server {
    /// The `Operator.ServerHealth` reply (`rpc.md` §9.17 w).
    pub(crate) fn health(&self) -> AutopilotHealthReply {
        let last = self.health_state();
        let servers = last
            .servers
            .iter()
            .map(|s| {
                let stats = s.stats.unwrap_or_default();
                AutopilotServerHealth {
                    address: s.addr.clone(),
                    healthy: s.healthy,
                    id: id(s),
                    last_contact: stats.last_contact_ns,
                    last_index: stats.last_index,
                    last_term: stats.last_term,
                    leader: s.leader,
                    name: s.name.clone(),
                    serf_status: s.serf.serf_status().into(),
                    stable_since: s.stable_since,
                    version: VERSION.to_owned(),
                    voter: s.voter,
                }
            })
            .collect();
        AutopilotHealthReply {
            failure_tolerance: last.failure_tolerance,
            healthy: last.healthy,
            servers: Some(servers),
        }
    }

    /// The `Operator.AutopilotState` reply (`rpc.md` §9.16 m, §9.17 w; `server.md` §9.4;
    /// `http-api.md` §7.4: a failed server keeps its `Status` role).
    pub(crate) fn autopilot_state(&self) -> AutopilotStateReply {
        let last = self.health_state();
        let leader = last.servers.iter().find(|s| s.leader);
        // rpc.md §9.17 w: the leader first.
        let voters = leader
            .filter(|s| s.voter)
            .into_iter()
            .chain(last.servers.iter().filter(|s| s.voter && !s.leader))
            .map(id)
            .collect();
        let leader = leader.map(id).unwrap_or_default();
        let servers = last
            .servers
            .iter()
            .map(|s| {
                // server.md §9.4: a learner is a non-voter.
                let role = match (s.leader, s.voter) {
                    (true, _) => "leader",
                    (false, true) => "voter",
                    (false, false) => "non-voter",
                };
                // rpc.md §9.16 m
                let meta = IndexMap::from([
                    ("consul-network-segment".to_owned(), String::new()),
                    ("consul-version".to_owned(), VERSION.to_owned()),
                ]);
                let stats = s.stats.unwrap_or_default();
                let server = AutopilotStateServer {
                    health: AutopilotStateServerHealth {
                        healthy: s.healthy,
                        stable_since: s.stable_since,
                    },
                    server: AutopilotStateServerInfo {
                        address: s.addr.clone(),
                        id: id(s),
                        is_leader: s.leader,
                        meta: Some(meta),
                        name: s.name.clone(),
                        node_status: s.serf.node_status().to_owned(),
                        node_type: "voter".to_owned(),
                        raft_version: 3,
                        version: VERSION.to_owned(),
                        ..AutopilotStateServerInfo::default()
                    },
                    state: role.to_owned(),
                    stats: AutopilotStateServerStats {
                        last_contact: stats.last_contact_ns,
                        last_index: stats.last_index,
                        last_term: stats.last_term,
                    },
                };
                (id(s), server)
            })
            .collect();
        AutopilotStateReply {
            failure_tolerance: last.failure_tolerance,
            healthy: last.healthy,
            leader,
            servers: Some(servers),
            voters: Some(voters),
            ..AutopilotStateReply::default()
        }
    }
}
