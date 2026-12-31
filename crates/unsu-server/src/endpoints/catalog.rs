//! `Catalog.Register`, `Catalog.Deregister`, `Catalog.ListDatacenters`, `Catalog.ListNodes`,
//! `Catalog.ListServices`, `Catalog.ServiceNodes`, `Catalog.NodeServices` and
//! `Catalog.NodeServiceList` (`rpc.md` §5.1, §9.5, §9.12, §9.17 s to v; `http-api.md` §3.4.2,
//! §4.3; rulings M4c-Q126 to Q131). What each read reports and watches is `unsu-state`'s
//! `watch.rs` (ruling M4c-Q129).

use std::collections::{BTreeMap, HashSet};
use std::net::IpAddr;
use std::sync::Arc;

use indexmap::{IndexMap, IndexSet};
use kiyome_bexpr::Filter;
use kiyome_rpc::{EMPTY_MAP, ErrorReply, Reply};
use kiyome_state::WatchSet;
use serde::Serialize;
use tokio::time::Instant;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{
    Data, IndexKey, Snapshot, StateError, Table, TableIndexFor as _, WatchKey, check_node_id,
    folds_equal, node_key,
};
use unsu_structs::go::{Opaque, quote};
use unsu_structs::{
    DCSpecificRequest, DeregisterRequest, HealthCheck, IndexedNodeServiceList, IndexedNodeServices,
    IndexedNodes, IndexedServiceNodes, IndexedServices, Node, NodeService, NodeServiceList,
    NodeServices, NodeSpecificRequest, QueryMeta, RegisterRequest, ServiceNode, ServicePort,
    ServiceSpecificRequest, Weights,
};

use super::filter::{compile, evaluation_ends, keep};
use super::near::by_distance;
use super::read::not_modified;
use super::{
    Asked, ENTRY, Room, Served, WithMeta as _, are_large, copied, encode_instances, encode_of_node,
    encode_rows, entry, fits_alone, many, refused, sizes_are_large, unexpected, whole,
};
use crate::offload::{Kind, LARGE};
use crate::raft::MAX_ENTRY;
use crate::{REQUEST_TOO_LARGE, Server};

/// A service-node entry (`http-api.md` §4.3): the node's fields and the `Service*` fields of
/// `service`, with the instance's own indexes (`fixtures/api/recorded/catalog.json` step
/// `service-web`: `ext-1` at index 3, its `web1` entry at 2).
pub(super) fn service_node(node: &Node, service: &NodeService) -> ServiceNode {
    ServiceNode {
        id: node.id.clone(),
        node: node.node.clone(),
        address: node.address.clone(),
        datacenter: node.datacenter.clone(),
        tagged_addresses: node.tagged_addresses.clone(),
        node_meta: node.meta.clone(),
        peer_name: node.peer_name.clone(),
        service_ai: service.ai.clone(),
        service_address: service.address.clone(),
        service_connect: service.connect.clone(),
        service_enable_tag_override: service.enable_tag_override,
        service_id: service.id.clone(),
        service_kind: service.kind.clone(),
        service_locality: service.locality.clone(),
        service_meta: service.meta.clone(),
        service_name: service.service.clone(),
        service_port: service.port,
        service_ports: service.ports.clone(),
        service_proxy: service.proxy.clone(),
        service_socket_path: service.socket_path.clone(),
        service_tagged_addresses: service.tagged_addresses.clone(),
        service_tags: service.tags.clone(),
        // The state stores every written service with weights (ruling M4c-Q142); this is the
        // plain conversion of an `Option`.
        service_weights: service.weights.as_deref().cloned().unwrap_or_default(),
        create_index: service.create_index,
        modify_index: service.modify_index,
    }
}

/// Whether `node` has every pair of `filters` (`NodeMetaFilters`; ruling M4c-Q127).
pub(super) fn meta_matches(node: &Node, filters: Option<&IndexMap<String, String>>) -> bool {
    pairs_match(node.meta.as_ref(), filters)
}

/// Whether `have` holds every pair of `want`; anything matches without `want`.
pub(super) fn pairs_match(
    have: Option<&IndexMap<String, String>>,
    want: Option<&IndexMap<String, String>>,
) -> bool {
    want.is_none_or(|f| {
        f.iter()
            .all(|(k, v)| have.and_then(|m| m.get(k)) == Some(v))
    })
}

/// Whether the node named `node` passes `filters`; every node passes without them.
pub(super) fn node_meta_matches(
    s: &Data,
    node: &str,
    filters: Option<&IndexMap<String, String>>,
) -> bool {
    filters.is_none() || s.node(node).is_some_and(|n| meta_matches(n, filters))
}

/// The strings of `list`, each once, in the order of first occurrence.
// A request or a stored query can repeat one string 65 536 times; each
// instance is matched against the distinct strings only.
pub(super) fn distinct<'a>(list: impl IntoIterator<Item = &'a String>) -> IndexSet<&'a str> {
    list.into_iter().map(String::as_str).collect()
}

/// The tags `r` asks for (ruling M4c-Q127): none without `TagFilter`, else `ServiceTags` when
/// it is not empty, else `ServiceTag`.
pub(super) fn wanted_tags(r: &ServiceSpecificRequest) -> Option<IndexSet<&str>> {
    if !r.tag_filter {
        return None;
    }
    let tags = distinct(r.service_tags.iter().flatten());
    if !tags.is_empty() {
        Some(tags)
    } else if r.service_tag.is_empty() {
        // ruling: M4c-Q143: an empty `ServiceTag` filters nothing.
        None
    } else {
        Some(IndexSet::from([r.service_tag.as_str()]))
    }
}

/// Whether `service` has each of `wanted`, exactly; anything matches without `wanted`.
// The instance's tags are hashed once, so the cost is linear in both lists.
pub(super) fn tags_match(wanted: Option<&IndexSet<&str>>, service: &NodeService) -> bool {
    wanted.is_none_or(|w| {
        let have = distinct(service.tags.iter().flatten());
        w.iter().all(|t| have.contains(t))
    })
}

/// Watches the service `name`, and tables `Nodes` and `Services` when it has no instance
/// (`watch.rs`, ruling M4c-Q129), and gives its index.
pub(super) fn watch_service(s: &Snapshot, name: &str, set: &mut WatchSet<Table>) -> u64 {
    set.key(&WatchKey::service_name(name));
    if s.service_nodes(name).next().is_none() {
        set.table(Table::Nodes).table(Table::Services);
    }
    s.service_index(name)
}

/// The instances with the service address `address`, an IP in any spelling, by node then ID
/// (dns.md §24).
fn instances_at<'a>(
    s: &'a Data,
    address: &str,
) -> impl Iterator<Item = (&'a Arc<Node>, &'a Arc<NodeService>)> {
    let ip: Option<IpAddr> = address.parse().ok();
    s.instances().filter(move |(_, service)| {
        let own = &service.address;
        *own == address || (ip.is_some() && own.parse().ok() == ip)
    })
}

/// The instances of `r`'s service that pass `NodeMetaFilters` and the tags, by node then ID;
/// none for `Connect`, `Ingress` or a `PeerName` (ruling M4c-Q127).
pub(super) fn instances<'a>(
    s: &'a Data,
    r: &ServiceSpecificRequest,
) -> Vec<(&'a Arc<Node>, &'a Arc<NodeService>)> {
    if r.connect || r.ingress || !r.peer_name.is_empty() {
        return Vec::new();
    }
    let filters = r.node_meta_filters.as_ref();
    let wanted = wanted_tags(r);
    s.service_nodes(&r.service_name)
        .filter(|(node, service)| {
            meta_matches(node, filters) && tags_match(wanted.as_ref(), service)
        })
        .collect()
}

/// The `rows` whose `item` passes `filter`, sorted by their `node`'s distance from `source` (ruling
/// M4c-Q128), nil when none is left (ruling M4c-Q129). Rows hold the store's `Arc`s: a read that
/// waits keeps them and no copies. `parts` counts a row as [`fits_alone`] has it.
pub(super) fn listed<R, T: Serialize>(
    data: &Data,
    rows: impl IntoIterator<Item = R>,
    parts: impl Fn(&R, &mut Room) -> bool,
    item: impl Fn(&R) -> T,
    filter: Option<&Filter>,
    source: &str,
    node: impl Fn(&R) -> &str,
) -> Result<Option<Vec<R>>, ErrorReply> {
    let mut out = Vec::new();
    let until = evaluation_ends();
    for row in rows {
        if passes(filter, until, &row, &parts, &item)? {
            out.push(row);
        }
    }
    by_distance(data, source, &mut out, node);
    Ok((!out.is_empty()).then_some(out))
}

/// Whether the `item` of `row` passes `filter`, which works on copies of it, so a row that is too
/// large is refused before (ruling M8-Q23).
pub(super) fn passes<R, T: Serialize>(
    filter: Option<&Filter>,
    until: Instant,
    row: &R,
    parts: impl Fn(&R, &mut Room) -> bool,
    item: impl Fn(&R) -> T,
) -> Result<bool, ErrorReply> {
    if filter.is_none() {
        return Ok(true);
    }
    fits_alone(row, parts)?;
    keep(filter, until, &item(row))
}

/// The parts of a [`service_node`], as they are stored: its names of fields are a little longer.
fn parts<N: AsRef<Node>, S: AsRef<NodeService>>((node, service): &(N, S), room: &mut Room) -> bool {
    room.takes(node.as_ref()) && room.takes(service.as_ref())
}

/// The answer to an applied catalog write: `{}`, or the state's refusal bare (`rpc.md` §9.12;
/// ruling M4c-Q39).
fn written(applied: Applied) -> Served {
    match applied {
        Applied::None => Ok(EMPTY_MAP.to_vec()),
        Applied::Error(text) => Err(ErrorReply::from(text).into()),
        other => Err(unexpected(&other).into()),
    }
}

fn refusal(text: &str) -> Served {
    Err(ErrorReply::from(text.to_owned()).into())
}

/// The most bytes of the name of a node, and of the ID and the name of a service. Each check repeats
/// them, in its keys as well, so a short request with many checks would take a server's memory. DNS
/// carries names of up to 253 bytes.
// ruling: M5-Q67
pub const NAME_MAX: usize = 512;

/// The most bytes of the ID and the name of a check, and of the texts of a node that its checks do
/// not repeat in memory.
// ruling: M5-Q67, M5-Q72
pub const TEXT_MAX: usize = 4096;

/// Refuses the text `text`, which is the `what`, with more than `most` bytes.
///
/// # Errors
/// The text of the refusal.
pub fn short(what: &str, text: &str, most: usize) -> Result<(), String> {
    if text.len() <= most {
        return Ok(());
    }
    // unsu text
    Err(format!(
        "the {what} has {} bytes, at most {most} are allowed",
        text.len()
    ))
}

/// The most pairs in the metadata and in the tagged addresses of a node, and the most bytes of a key
/// and of a value: those of a service's `Meta` (`http-api.md` §4.3.1). Only the sizes count here.
/// The metadata of an agent has pairs of its own with the reserved prefix `consul-`, two for Consul
/// 2.1.1 (`config.md` §5.1), of which [`RESERVED_MAX`] more are taken.
// ruling: M5-Q72
const PAIRS_MAX: usize = 64;
const RESERVED_MAX: usize = 16;
const KEY_MAX: usize = 128;
const VALUE_MAX: usize = 512;

/// Refuses a registration, or a `set` or `cas` of a transaction, whose node has too large fields.
/// Each of its services and checks repeats them in a snapshot, and each instance in an answer.
pub(super) fn check_node_fields(node: &RegisterRequest) -> Result<(), String> {
    short("address of the node", &node.address, TEXT_MAX)?;
    short("datacenter of the node", &node.datacenter, TEXT_MAX)?;
    if let Some(locality) = &node.locality {
        short("region of the node", &locality.region, TEXT_MAX)?;
        short("zone of the node", &locality.zone, TEXT_MAX)?;
    }
    for (what, pairs) in [
        ("metadata", &node.node_meta),
        ("tagged addresses", &node.tagged_addresses),
    ] {
        // unsu texts
        let reserved = |key: &str| what == "metadata" && key.starts_with("consul-");
        let keys = || pairs.iter().flatten().map(|(key, _)| key);
        let count = keys().filter(|key| !reserved(key)).count();
        if count > PAIRS_MAX {
            return Err(format!(
                "the node has {count} pairs of {what}, at most {PAIRS_MAX} are allowed"
            ));
        }
        let count = keys().count() - count;
        if count > RESERVED_MAX {
            return Err(format!(
                "the node has {count} pairs of {what} with the prefix 'consul-', at most \
                 {RESERVED_MAX} are allowed"
            ));
        }
        for (key, value) in pairs.iter().flatten() {
            for (part, text, most) in [("key", key, KEY_MAX), ("value", value, VALUE_MAX)] {
                if text.len() > most {
                    return Err(format!(
                        "the node has a {part} of {what} of {} bytes, at most {most} are allowed",
                        text.len()
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Refuses names that are too long in a registration, or in a `set` or `cas` of a transaction.
pub(super) fn check_names<'a>(
    node: &str,
    service: Option<&NodeService>,
    checks: impl Iterator<Item = &'a HealthCheck>,
) -> Result<(), String> {
    short("name of the node", node, NAME_MAX)?;
    if let Some(s) = service {
        short("ID of the service", &s.id, NAME_MAX)?;
        short("name of the service", &s.service, NAME_MAX)?;
    }
    for c in checks {
        // The node in the spelling of the check.
        short("name of the node", &c.node, NAME_MAX)?;
        short("ID of the check", &c.check_id, TEXT_MAX)?;
        short("name of the check", &c.name, TEXT_MAX)?;
    }
    Ok(())
}

/// What `http-api.md` §9.14 stores for an absent field: `CheckID` from `Name`, `Status` `critical`.
pub(super) fn fill_check(check: &mut HealthCheck) {
    if check.check_id.is_empty() {
        check.check_id.clone_from(&check.name);
    }
    if check.status.is_empty() {
        "critical".clone_into(&mut check.status);
    }
}

/// What `http-api.md` §9.20 stores: `Weights` of 0 and 0 are 1 and 1, `[]` in
/// `Proxy.LocalServicePorts` is nil.
pub fn fill_service(service: &mut NodeService) {
    let weights = service.weights.get_or_insert_default();
    if **weights == Weights::default() {
        **weights = Weights {
            passing: 1,
            warning: 1,
        };
    }
    let ports = &mut service.proxy.local_service_ports;
    if *ports == Opaque::Array(vec![]) {
        *ports = Opaque::Nil;
    }
}

/// The checks of `r`, of `Check` and `Checks`.
fn checks(r: &RegisterRequest) -> impl Iterator<Item = &HealthCheck> {
    let one = r.check.as_deref().into_iter();
    one.chain(r.checks.iter().flatten())
}

/// The port of the default entry of `ports`, or the text for the first fault in them
/// (`http-api.md` §9.20).
fn default_port(ports: &[ServicePort]) -> Result<i64, String> {
    let mut names = HashSet::new();
    let mut default = None;
    for p in ports {
        if p.name.is_empty() {
            return Err("Ports.Name cannot be empty".into());
        }
        if p.port <= 0 {
            return Err("Ports.Port must be greater than zero".into());
        }
        if !names.insert(&p.name) {
            return Err(format!("Ports.Name {} has to be unique", quote(&p.name)));
        }
        if p.default && default.replace(p.port).is_some() {
            return Err("Only one port can be marked as default".into());
        }
    }
    default.ok_or_else(|| "One of the Ports must be marked as Default".into())
}

/// Refuses what `http-api.md` §9.20 refuses of a service, and makes the port of the default entry of
/// `Ports` its `Port`.
///
/// # Errors
/// The recorded text, with a line for each fault in the recorded order.
pub fn check_service(s: &mut NodeService) -> Result<(), String> {
    let ports = kiyome_codec::to_vec(&s.ports)
        .and_then(|b| kiyome_codec::from_slice::<Option<Vec<Option<ServicePort>>>>(&b));
    let Ok(ports) = ports else {
        // unsu text
        return Err("1 error occurred:\n\t* Ports is not a list of ports\n\n".into());
    };
    let ports = ports.unwrap_or_default();
    let ports: Vec<_> = ports.into_iter().map(Option::unwrap_or_default).collect();
    // The port of the default entry does not count.
    let no_port = s.port == 0 && s.socket_path.is_empty();
    let proxy = s.kind == "connect-proxy";
    let mut port = s.port;
    let mut faults = Vec::new();
    if s.ai != Opaque::Nil {
        faults.push("ai is ent only feature".to_owned());
    } else if proxy {
        if !ports.is_empty() {
            faults.push("Ports cannot be set for a connect-proxy".into());
        }
        if no_port {
            faults.push("Port or SocketPath must be set for a connect-proxy".into());
        }
    }
    if proxy && s.proxy.destination_service_name.is_empty() {
        faults.push(
            "Proxy.DestinationServiceName must be non-empty for Connect proxy services".into(),
        );
    }
    let sidecar = s.connect.sidecar_service.as_deref();
    if sidecar.is_some_and(|s| !s.id.is_empty()) {
        faults.push("A SidecarService cannot specify an ID as this is managed by the agent".into());
    }
    if s.connect.native && no_port {
        faults.push("Port or SocketPath must be set for a Connect native service.".into());
    }
    if !proxy && !ports.is_empty() {
        if s.port != 0 {
            faults.push("Cannot set both Port and Ports".into());
        }
        match default_port(&ports) {
            Ok(default) => port = default,
            Err(text) => faults.push(text),
        }
    }
    let errors = match faults.len() {
        0 => {
            s.port = port;
            return Ok(());
        }
        1 => "error",
        _ => "errors",
    };
    Err(format!(
        "{} {errors} occurred:\n\t* {}\n\n",
        faults.len(),
        faults.join("\n\t* ")
    ))
}

/// The text for a check of `r` that names another node (`http-api.md` §9.14, §9.24).
fn other_node(r: &RegisterRequest) -> Option<String> {
    let c = checks(r).find(|c| !c.node.is_empty() && !folds_equal(&c.node, &r.node))?;
    let id = [&c.check_id, &c.name].into_iter().find(|t| !t.is_empty());
    Some(format!(
        "Node '{}' for check '{}' doesn't match register request node '{}'",
        c.node,
        id.map_or("", |id| id),
        r.node
    ))
}

/// About the bytes that `r` takes as an entry once its checks have their node and their `CheckID`. A
/// long node name and many checks in one request come to gigabytes.
fn filled_size(r: &RegisterRequest) -> Result<usize, ErrorReply> {
    let copied = |c: &HealthCheck| {
        let node = if c.node.is_empty() { r.node.len() } else { 0 };
        let id = if c.check_id.is_empty() {
            c.name.len()
        } else {
            0
        };
        node.saturating_add(id)
    };
    let sent = entry(MessageType::Register, r)?.len();
    Ok(checks(r).map(copied).fold(sent, usize::saturating_add))
}

/// The text for a check of `r` with neither `CheckID` nor `Name` (`http-api.md` §9.14).
fn nameless(r: &RegisterRequest) -> Option<String> {
    checks(r).any(|c| c.check_id.is_empty()).then(|| {
        format!(
            "failed inserting check on node {}: failed health check lookup: index error: object \
             is missing a value for this index",
            quote(&r.node)
        )
    })
}

/// rpc.md §9.12: a `Check` or `Checks` entry whose `ServiceID` is neither the request's
/// service (its ID, or its name when the ID is empty) nor a service of the node, in the same
/// spelling (`server.md` §5.6).
// A keyed lookup, as it runs under the write lane.
fn unknown_service(s: &Data, r: &RegisterRequest) -> Option<String> {
    let own = r
        .service
        .as_deref()
        .map(|s| if s.id.is_empty() { &s.service } else { &s.id });
    checks(r)
        .find(|c| {
            let sid = &c.service_id;
            !sid.is_empty() && own != Some(sid) && s.service_of_check(&r.node, sid).is_none()
        })
        .map(|c| {
            format!(
                "Unknown service ID '{}' for check ID '{}'",
                c.service_id, c.check_id
            )
        })
}

impl Server {
    /// `r` with its absent fields filled, and its Raft entry.
    ///
    /// # Errors
    /// [`REQUEST_TOO_LARGE`] for an entry above [`MAX_ENTRY`], or a refusal of its service.
    pub(crate) fn filled(
        &self,
        r: &RegisterRequest,
    ) -> Result<(RegisterRequest, Vec<u8>), ErrorReply> {
        check_names(&r.node, r.service.as_deref(), checks(r)).map_err(ErrorReply::from)?;
        check_node_fields(r).map_err(ErrorReply::from)?;
        let too_large = || ErrorReply::from(REQUEST_TOO_LARGE.to_owned());
        // Before the clone.
        if filled_size(r)? > MAX_ENTRY {
            return Err(too_large());
        }
        let mut r = r.clone();
        // http-api.md §9.14; another one never gets here.
        r.datacenter.clone_from(&self.0.config.datacenter);
        if let Some(service) = &mut r.service {
            fill_service(service);
            check_service(service).map_err(ErrorReply::from)?;
        }
        let one = r.check.as_deref_mut().into_iter();
        for check in one.chain(r.checks.iter_mut().flatten()) {
            fill_check(check);
            if check.node.is_empty() {
                check.node.clone_from(&r.node);
            }
        }
        let entry = entry(MessageType::Register, &r)?;
        // The status and the longer headers of the texts are not in `filled_size`.
        if entry.len() > MAX_ENTRY {
            return Err(too_large());
        }
        Ok((r, entry))
    }

    /// Checks the request (rpc.md §9.17 v, ruling M4c-Q131, in its order; then http-api.md §9.14,
    /// §9.20), fills its absent fields before it is logged (ruling M5-Q53), and proposes it if its
    /// checks name known services on the leader's latest state (§9.12); `{}` after the commit.
    // Which of several faults is named is not recorded.
    pub(super) async fn catalog_register(&self, r: &RegisterRequest) -> Served {
        if r.node.is_empty() {
            return refusal(&StateError::MissingNode.to_string());
        }
        if r.address.is_empty() && !r.skip_node_update {
            return refusal(&StateError::MissingAddress.to_string());
        }
        if let Err(e) = check_node_id(&r.id) {
            return refusal(&e.to_string());
        }
        if let Some(s) = r.service.as_deref()
            && s.service.is_empty()
        {
            let missing = if s.id.is_empty() {
                StateError::MissingService
            } else {
                StateError::MissingServiceName
            };
            return refusal(&missing.to_string());
        }
        let peer = r.service.as_deref().map_or("", |s| &s.peer_name);
        let mut peers = checks(r).map(|c| &*c.peer_name).chain([peer, &r.peer_name]);
        if peers.any(|p| !p.is_empty()) {
            return refusal("cannot register requests with PeerName in them");
        }
        if let Some(text) = other_node(r) {
            return refusal(&text);
        }
        let (r, entry) = self.filled(r)?;
        let checked = self.propose_checked(entry, |snap, _| {
            let text = unknown_service(snap, &r).or_else(|| nameless(&r));
            text.map_or(Ok(()), Err)
        });
        match checked.await.map_err(|e| refused("", e))? {
            Ok(committed) => written(committed.applied),
            // rpc.md §9.12: bare.
            Err(text) => Err(ErrorReply::from(text).into()),
        }
    }

    /// Checks `Node` (rpc.md §9.17 v), then proposes; `{}` after the commit, also for what does
    /// not exist (§9.12).
    pub(super) async fn catalog_deregister(&self, r: &DeregisterRequest) -> Served {
        if r.node.is_empty() {
            return refusal(&StateError::MissingNode.to_string());
        }
        let committed = self.propose(entry(MessageType::Deregister, r)?).await;
        written(committed.map_err(|e| refused("", e))?.applied)
    }

    /// The local datacenter alone, without query meta (`http-api.md` §4.3; ruling M4c-Q131).
    pub(super) fn catalog_datacenters(&self) -> Reply {
        encode_reply(Method::CatalogListDatacenters, &[&self.0.config.datacenter])
    }

    /// The nodes by name, or by distance from `Source.Node`; index nodes and services, watching
    /// table `Nodes` (`http-api.md` §3.4.2 run W3).
    pub(super) async fn catalog_list_nodes(&self, r: &DCSpecificRequest) -> Reply {
        let filter = compile::<Node>(&r.filter).await?;
        let min_index = r.min_query_index;
        self.read_list(
            Asked {
                min_index,
                max_query_time: r.max_query_time,
                kind: Kind::filter(filter.is_some()),
            },
            |s, set| {
                set.table(Table::Nodes);
                let index = s.table_index_for(&[Table::Nodes, Table::Services]);
                (index, many(s.nodes()))
            },
            |s| {
                let found = s
                    .nodes()
                    .filter(|n| meta_matches(n, r.node_meta_filters.as_ref()))
                    .cloned();
                let near = &r.source.node;
                listed(s, found, whole, copied, filter.as_ref(), near, |n| &n.node)
            },
            |nodes| are_large(nodes.as_deref()),
            |mut nodes, meta| {
                let mut meta = meta.clone();
                if not_modified(r.allow_not_modified_response, min_index, &mut meta) {
                    nodes = None;
                }
                encode_rows(Method::CatalogListNodes, nodes, copied, |nodes| {
                    let reply = IndexedNodes {
                        nodes,
                        ..IndexedNodes::default()
                    };
                    reply.with_meta(&meta)
                })
            },
        )
        .await
    }

    /// Each service name with the union of its kept instances' tags, first seen first, in the
    /// order of `Data::services`; index and watch table `Services`.
    pub(super) async fn catalog_list_services(&self, r: &DCSpecificRequest) -> Reply {
        let filter = compile::<ServiceNode>(&r.filter).await?;
        let min_index = r.min_query_index;
        self.read_list(
            Asked {
                min_index,
                max_query_time: r.max_query_time,
                kind: Kind::filter(filter.is_some()),
            },
            |s, set| {
                set.table(Table::Services);
                // The answer has copies of the names and tags.
                let sizes = s.instances().map(|(_, service)| {
                    let tags = service.tags.iter().flatten().map(String::len);
                    service.service.len() + tags.sum::<usize>() + ENTRY
                });
                (
                    s.table_index_for(&[Table::Services]),
                    sizes_are_large(sizes),
                )
            },
            |s| union(s, r, filter.as_ref()),
            |services| !Room::json(LARGE).takes(services),
            |mut services, meta| {
                let mut meta = meta.clone();
                if not_modified(r.allow_not_modified_response, min_index, &mut meta) {
                    services = None;
                }
                let reply = IndexedServices {
                    services,
                    ..IndexedServices::default()
                };
                encode_reply(Method::CatalogListServices, &reply.with_meta(&meta))
            },
        )
        .await
    }

    /// The instances of `ServiceName` as service-node entries; index `service_index`. Without a name
    /// those at `ServiceAddress`, of any service (`agent.md` §10.1); with both the name alone counts.
    pub(super) async fn catalog_service_nodes(&self, r: &ServiceSpecificRequest) -> Reply {
        let item = |(n, svc): &(Arc<Node>, Arc<NodeService>)| {
            let mut node = service_node(n, svc);
            // Never nil, in this method alone (http-api.md §9.4, §9.14).
            node.service_tags.get_or_insert_default();
            node.service_meta.get_or_insert_default();
            node
        };
        let filter = compile::<ServiceNode>(&r.filter).await?;
        let name = &r.service_name;
        let address = Some(&*r.service_address).filter(|a| name.is_empty() && !a.is_empty());
        self.read_list(
            Asked {
                min_index: r.min_query_index,
                max_query_time: r.max_query_time,
                kind: Kind::filter(filter.is_some()),
            },
            |s, set| {
                if address.is_none() {
                    return (watch_service(s, name, set), many(s.service_nodes(name)));
                }
                let tables = [Table::Nodes, Table::Services];
                set.table(Table::Nodes).table(Table::Services);
                // The search looks at each.
                (s.table_index_for(&tables), many(s.instances()))
            },
            |s| {
                let rows = match address {
                    Some(address) => instances_at(s, address).collect(),
                    None => instances(s, r),
                };
                let rows = rows.into_iter();
                let rows = rows.map(|(n, svc)| (Arc::clone(n), Arc::clone(svc)));
                let near = &r.source.node;
                listed(s, rows, parts, item, filter.as_ref(), near, |x| &x.0.node)
            },
            |found| !Room::json(LARGE).takes_all(found.as_deref(), parts),
            |found, meta| {
                let method = Method::CatalogServiceNodes;
                encode_instances(method, found, parts, item, |service_nodes| {
                    let reply = IndexedServiceNodes {
                        service_nodes,
                        ..IndexedServiceNodes::default()
                    };
                    reply.with_meta(meta)
                })
            },
        )
        .await
    }

    /// The node and its services as a map by ID; nil for an unknown node.
    pub(super) async fn catalog_node_services(&self, r: &NodeSpecificRequest) -> Reply {
        let method = Method::CatalogNodeServices;
        self.read_node(r, |node, services, meta| {
            // The key of each in the map too.
            let parts = |x: &Arc<NodeService>, room: &mut Room| room.takes(&x.id) && whole(x, room);
            encode_of_node(method, node, services, parts, |services| {
                let services = services.map(|l| {
                    let by_id = l.into_iter().map(|x| (x.id.clone(), Some(x)));
                    by_id.collect()
                });
                let node_services = node.cloned().map(|node| {
                    Box::new(NodeServices {
                        node: Some(Box::new(node)),
                        services,
                    })
                });
                let reply = IndexedNodeServices {
                    node_services,
                    ..IndexedNodeServices::default()
                };
                reply.with_meta(meta)
            })
        })
        .await
    }

    /// The node and its services as a list.
    pub(super) async fn catalog_node_service_list(&self, r: &NodeSpecificRequest) -> Reply {
        let method = Method::CatalogNodeServiceList;
        self.read_node(r, |node, services, meta| {
            encode_of_node(method, node, services, whole, |services| {
                let reply = IndexedNodeServiceList {
                    node_services: NodeServiceList {
                        node: node.cloned().map(Box::new),
                        services,
                    },
                    ..IndexedNodeServiceList::default()
                };
                reply.with_meta(meta)
            })
        })
        .await
    }

    /// The node of `r` and its services, `encoded`; neither for an unknown node.
    async fn read_node(
        &self,
        r: &NodeSpecificRequest,
        encoded: impl FnOnce(Option<&Node>, Option<Vec<Arc<NodeService>>>, &QueryMeta) -> Reply,
    ) -> Reply {
        let filter = compile::<NodeService>(&r.filter).await?;
        self.read_list(
            Asked {
                min_index: r.min_query_index,
                max_query_time: r.max_query_time,
                kind: Kind::filter(filter.is_some()),
            },
            |s, set| (watch_node(s, &r.node, set), many(s.node_services(&r.node))),
            |s| node_services(s, &r.node, filter.as_ref()),
            |(_, services)| are_large(services.as_deref()),
            |(node, services), meta| encoded(node.as_deref(), services, meta),
        )
        .await
    }
}

/// Watches `node`, its services and its checks, and gives its `Node(n)` entry (`http-api.md`
/// §4.3: "an index of the node's entries"; ruling M4c-Q129).
fn watch_node(s: &Snapshot, node: &str, set: &mut WatchSet<Table>) -> u64 {
    set.key(&WatchKey::node(node))
        .key(&WatchKey::node_services(node))
        .key(&WatchKey::node_checks(node));
    s.index_entry(&IndexKey::Node(node_key(node)))
}

type NodeAndServices = (Option<Arc<Node>>, Option<Vec<Arc<NodeService>>>);

/// The node `name` and its services that pass `filter`; neither for an unknown node.
fn node_services(
    s: &Data,
    name: &str,
    filter: Option<&Filter>,
) -> Result<NodeAndServices, ErrorReply> {
    let services = s.node_services(name).cloned();
    let services = listed(s, services, whole, copied, filter, "", |_| "")?;
    Ok((s.node(name).cloned(), services))
}

/// The `Catalog.ListServices` map: each name with an instance that passes `NodeMetaFilters`
/// and `filter`, with the union of those instances' tags, first seen first; without either,
/// [`Data::services`].
fn union(
    s: &Data,
    r: &DCSpecificRequest,
    filter: Option<&Filter>,
) -> Result<Option<IndexMap<String, Vec<String>>>, ErrorReply> {
    let owned = |tags: Vec<&str>| tags.into_iter().map(str::to_owned).collect();
    let filters = r.node_meta_filters.as_ref().filter(|f| !f.is_empty());
    if filters.is_none() && filter.is_none() {
        let all: IndexMap<String, Vec<String>> = s
            .services()
            .into_iter()
            .map(|(name, tags)| (name.to_owned(), owned(tags)))
            .collect();
        return Ok((!all.is_empty()).then_some(all));
    }
    // One pass, however many spellings a name has, and insertion-ordered sets: linear in the
    // instances and their tags.
    let mut sets: BTreeMap<&str, IndexSet<&str>> = BTreeMap::new();
    let until = evaluation_ends();
    for row in s.instances() {
        let (node, service) = row;
        let item = |_: &_| service_node(node, service);
        if meta_matches(node, filters) && passes(filter, until, &row, parts, item)? {
            let tags = sets.entry(&service.service).or_default();
            tags.extend(service.tags.iter().flatten().map(String::as_str));
        }
    }
    let out: IndexMap<String, Vec<String>> = sets
        .into_iter()
        .map(|(name, tags)| (name.to_owned(), owned(tags.into_iter().collect())))
        .collect();
    Ok((!out.is_empty()).then_some(out))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::support::pass_time;

    // req: CAT-003, ARC-6
    #[tokio::test(start_paused = true)]
    async fn a_list_is_filtered_for_5_s_at_most() {
        let store = unsu_state::Store::new();
        let snapshot = store.snapshot();
        let filter = compile::<Node>("Node != a").await.unwrap();
        // Each item takes a second.
        let filtered = |items| {
            let items = std::iter::repeat_n(Node::default(), items)
                .inspect(|_| pass_time(Duration::from_secs(1)));
            let parts = |n: &Node, room: &mut Room| room.takes(n);
            let filter = filter.as_ref();
            listed(&snapshot, items, parts, Node::clone, filter, "", |n| {
                &n.node
            })
        };
        // ruling: M5-Q40: each run has its own 5 s.
        for _ in 0..2 {
            assert_eq!(filtered(4).unwrap().map(|l| l.len()), Some(4));
        }
        let e = filtered(5).unwrap_err().text;
        assert!(
            e.ends_with("the filter took longer than 5s for this list"),
            "{e}"
        );
    }

    // req: CAT-003, ARC-6
    #[test]
    fn repeated_service_tags_count_once() {
        // 65 536 copies of one tag answer like one.
        let tagged = |tags: Vec<String>| ServiceSpecificRequest {
            service_tags: Some(tags),
            tag_filter: true,
            ..ServiceSpecificRequest::default()
        };
        let (many, one) = (tagged(vec!["a".into(); 1 << 16]), tagged(vec!["a".into()]));
        assert_eq!(wanted_tags(&many), wanted_tags(&one));
        assert_eq!(wanted_tags(&many), Some(IndexSet::from(["a"])));
        let svc = |tags: &[&str]| NodeService {
            tags: Some(tags.iter().map(|t| (*t).to_owned()).collect()),
            ..NodeService::default()
        };
        assert!(tags_match(wanted_tags(&many).as_ref(), &svc(&["b", "a"])));
        assert!(!tags_match(wanted_tags(&many).as_ref(), &svc(&["b"])));
        // Many distinct tags on both sides, matched exactly.
        let names: Vec<String> = (0..4096).map(|i| format!("t{i}")).collect();
        let all: Vec<&str> = names.iter().map(String::as_str).collect();
        let request = tagged(names.clone());
        let wanted = wanted_tags(&request);
        assert!(tags_match(wanted.as_ref(), &svc(&all)));
        assert!(!tags_match(wanted.as_ref(), &svc(&all[1..])));
        let upper: Vec<String> = names.iter().map(|t| t.to_uppercase()).collect();
        let upper: Vec<&str> = upper.iter().map(String::as_str).collect();
        assert!(!tags_match(wanted.as_ref(), &svc(&upper)));
    }

    fn node_with(meta: &[(&str, &str)]) -> Node {
        Node {
            node: "n".into(),
            meta: Some(
                meta.iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
            ),
            ..Node::default()
        }
    }

    // req: CAT-003
    #[test]
    fn meta_filters_need_every_pair() {
        // rpc.md §9.17 t, http-api.md §7.7; ruling: M4c-Q127.
        let n = node_with(&[("env", "prod"), ("rack", "r1")]);
        let f = |pairs: &[(&str, &str)]| -> IndexMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        };
        assert!(meta_matches(&n, None));
        assert!(meta_matches(&n, Some(&f(&[("rack", "r1")]))));
        assert!(!meta_matches(
            &n,
            Some(&f(&[("env", "prod"), ("rack", "r2")]))
        ));
        assert!(!meta_matches(&Node::default(), Some(&f(&[("rack", "r1")]))));
    }
}
