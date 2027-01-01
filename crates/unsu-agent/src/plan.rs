//! What a sync has to do (AE-003): `(local, remote) → operations`, without I/O.

use std::collections::{BTreeSet, HashMap};

use indexmap::IndexMap;
use unsu_config::Config;
use unsu_server::{BUILD_VERSION, tagged_addresses};
use unsu_state::{fold, folds_equal};
use unsu_structs::go::Opaque;
use unsu_structs::{HealthCheck, IndexedHealthChecks, IndexedNodeServiceList, Node, NodeService};

use crate::Local;
use crate::local::{CONSUL, SERF_HEALTH, ports};

/// The node of the agent, as the catalog should have it.
#[derive(Clone, Debug, PartialEq)]
pub struct Own {
    /// Its name.
    pub name: String,
    /// Its ID.
    pub id: String,
    /// Its address.
    pub address: String,
    /// `NodeMeta`, with `consul-version` and `consul-network-segment`.
    pub meta: IndexMap<String, String>,
    /// `TaggedAddresses`
    pub tagged_addresses: IndexMap<String, String>,
}

impl Own {
    /// That of the agent with `cfg` and the ID `node_id`.
    #[must_use]
    pub fn new(cfg: &Config, node_id: u128) -> Self {
        let meta = [
            ("consul-version", BUILD_VERSION),
            ("consul-network-segment", ""),
        ];
        let meta = meta.map(|(k, v)| (k.to_owned(), v.to_owned()));
        let ip = cfg.advertise_addr.unwrap_or(cfg.bind_addr).to_canonical();
        let wan = cfg.advertise_addr_wan.map_or(ip, |ip| ip.to_canonical());
        let mut tagged = tagged_addresses(ip, wan);
        tagged.extend(cfg.tagged_addresses.clone());
        Self {
            name: cfg.node_name.clone(),
            id: uuid::Uuid::from_u128(node_id).to_string(),
            address: ip.to_string(),
            meta: cfg.node_meta.clone().into_iter().chain(meta).collect(),
            tagged_addresses: tagged,
        }
    }
}

/// One request of a sync. The IDs of `Put` are those of [`Local`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Op {
    /// Register the node alone.
    Node,
    /// Register a service, or checks of the node or of a service that is there, or both.
    Put {
        /// The service.
        service: Option<String>,
        /// The checks.
        checks: Vec<String>,
    },
    /// Deregister a service. Its checks go with it.
    DropService(String),
    /// Deregister a check.
    DropCheck(String),
}

/// Why the answers of the catalog are not the whole truth about the node. Nothing may be removed then
/// (ruling M9-Q9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unread {
    /// The server has no leader, so it can know less than it should.
    #[error("the server that answered knows no leader")]
    NoLeader,
    /// The token may not read all of it.
    #[error("the answer is filtered by ACLs")]
    Filtered,
    /// Not the state, but that it is the same as before.
    #[error("the answer has no content")]
    NotModified,
    /// They are for another node, or for two states of this one.
    #[error("the answers do not belong together")]
    Mixed,
}

/// The node of the agent in the catalog, from two whole answers. There is no other way to make one.
pub struct Remote {
    node: Option<Node>,
    services: Vec<NodeService>,
    checks: Vec<HealthCheck>,
}

impl Remote {
    /// The answers of `Catalog.NodeServiceList` and `Health.NodeChecks` for the node `name`.
    ///
    /// # Errors
    /// They do not show all that the catalog has.
    pub fn read(
        name: &str,
        services: IndexedNodeServiceList,
        checks: IndexedHealthChecks,
    ) -> Result<Self, Unread> {
        if !services.known_leader || !checks.known_leader {
            return Err(Unread::NoLeader);
        }
        if services.results_filtered_by_ac_ls || checks.results_filtered_by_ac_ls {
            return Err(Unread::Filtered);
        }
        if services.not_modified || checks.not_modified {
            return Err(Unread::NotModified);
        }
        let node = services.node_services.node.map(|n| *n);
        let services = services.node_services.services.unwrap_or_default();
        let checks = checks.health_checks.unwrap_or_default();
        let other = node.as_ref().is_some_and(|n| !folds_equal(&n.node, name))
            || checks.iter().any(|c| !folds_equal(&c.node, name))
            || node.is_none() && !(services.is_empty() && checks.is_empty());
        if other {
            return Err(Unread::Mixed);
        }
        Ok(Self {
            node,
            services,
            checks,
        })
    }

    pub(crate) fn services(&self) -> &[NodeService] {
        &self.services
    }

    /// The name of the service or check that `op` removes.
    pub(crate) fn name_of(&self, op: &Op) -> &str {
        let name = match op {
            Op::DropService(id) => {
                let found = self.services.iter().find(|s| s.id == *id);
                found.map(|s| &*s.service)
            }
            Op::DropCheck(id) => {
                let found = self.checks.iter().find(|c| c.check_id == *id);
                found.map(|c| &*c.name)
            }
            Op::Node | Op::Put { .. } => None,
        };
        name.unwrap_or_default()
    }

    /// Whether the catalog has the node under another ID: the entries can be those of another agent
    /// with this name (`server.md` §5.6).
    pub(crate) fn is_of_another(&self, own: &Own) -> bool {
        let node = self.node.as_ref();
        node.is_some_and(|n| !n.id.is_empty() && !folds_equal(&n.id, &own.id))
    }
}

/// The requests that make the catalog agree with `local` (ruling M9-Q9, `agent.md` §3), in order.
/// Nothing is removed that the servers own: the service `consul`, the check `serfHealth`. Nor is
/// anything while the catalog has the node under another ID. `waiting` has the [`fold`]ed IDs of the
/// checks whose new output waits for its time (`agent.md` §2.2): it alone is no difference.
#[must_use]
pub fn plan(local: &Local, remote: &Remote, own: &Own, waiting: &BTreeSet<String>) -> Vec<Op> {
    let mut ops = Vec::new();
    let node = remote.node.as_ref();
    if !node.is_some_and(|n| same_node(n, own)) {
        ops.push(Op::Node);
    }
    if remote.is_of_another(own) {
        return ops;
    }
    let services = remote.services.iter().map(|s| (fold(&s.id), s));
    let services: HashMap<_, _> = services.collect();
    let checks = remote.checks.iter().map(|c| (fold(&c.check_id), c));
    let checks: HashMap<_, _> = checks.collect();

    // The checks to send, by service.
    let mut due: HashMap<Option<&String>, Vec<String>> = HashMap::new();
    for (key, check) in local.checks() {
        // Without its service it cannot be sent; it is not removed either.
        let Some(mut sent) = local.sent_check(key, &own.name) else {
            continue;
        };
        let there = checks.get(key);
        if let Some(there) = there.filter(|_| waiting.contains(key)) {
            sent.output.clone_from(&there.output);
        }
        if !there.is_some_and(|c| same_check(c, &sent)) {
            let of = due.entry(check.service.as_ref()).or_default();
            of.push(check.id.clone());
        }
    }
    for (key, service) in local.services() {
        let there = services.get(key);
        let checks = due.remove(&Some(key)).unwrap_or_default();
        if there.is_some_and(|there| same_service(there, &service.service)) {
            ops.extend(checks.into_iter().map(alone));
        } else {
            let service = Some(service.service.id.clone());
            ops.push(Op::Put { service, checks });
        }
    }
    let of_node = due.remove(&None).unwrap_or_default();
    ops.extend(of_node.into_iter().map(alone));

    let foreign = |key: &str| key != CONSUL && local.service(key).is_none();
    for s in remote.services.iter().filter(|s| foreign(&fold(&s.id))) {
        ops.push(Op::DropService(s.id.clone()));
    }
    for c in &remote.checks {
        let service = fold(&c.service_id);
        let goes = services.contains_key(&service) && foreign(&service);
        let known = local.check(&c.check_id).is_some() || folds_equal(&c.check_id, SERF_HEALTH);
        if !known && !goes {
            ops.push(Op::DropCheck(c.check_id.clone()));
        }
    }
    ops
}

fn alone(check: String) -> Op {
    Op::Put {
        service: None,
        checks: vec![check],
    }
}

// The leader has the address (server.md §5.1).
fn same_node(there: &Node, own: &Own) -> bool {
    folds_equal(&there.id, &own.id)
        && *there.meta.as_ref().unwrap_or(&IndexMap::new()) == own.meta
        && *there.tagged_addresses.as_ref().unwrap_or(&IndexMap::new()) == own.tagged_addresses
}

fn same_check(there: &HealthCheck, own: &HealthCheck) -> bool {
    let mut there = there.clone();
    (there.create_index, there.modify_index) = (0, 0);
    // The spelling of the node (server.md §5.6).
    there.node.clone_from(&own.node);
    let mut own = own.clone();
    for c in [&mut there, &mut own] {
        c.service_tags.get_or_insert_default();
    }
    there == own
}

/// The leader's address for a service in the mesh (http-api.md §9.20).
const VIRTUAL: &str = "consul-virtual";

fn same_service(there: &NodeService, own: &NodeService) -> bool {
    let mut there = there.clone();
    (there.create_index, there.modify_index) = (0, 0);
    if own.enable_tag_override {
        there.tags.clone_from(&own.tags);
    }
    let has = |s: &NodeService| {
        let tagged = s.tagged_addresses.as_ref();
        tagged.is_some_and(|t| t.contains_key(VIRTUAL))
    };
    if !has(own)
        && let Some(tagged) = &mut there.tagged_addresses
    {
        tagged.shift_remove(VIRTUAL);
    }
    let mut own = own.clone();
    for s in [&mut there, &mut own] {
        // Nil and empty are one.
        s.tags.get_or_insert_default();
        s.meta.get_or_insert_default();
        s.tagged_addresses.get_or_insert_default();
        match ports(s) {
            // The leader sets it to that of the default entry (http-api.md §9.20).
            Some(_) => s.port = 0,
            None => s.ports = Opaque::Nil,
        }
    }
    there == own
}

#[cfg(test)]
mod tests;
