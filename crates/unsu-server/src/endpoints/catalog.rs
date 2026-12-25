//! `Catalog.Register`, `Catalog.Deregister`, `Catalog.ListDatacenters`, `Catalog.ListNodes`,
//! `Catalog.ListServices`, `Catalog.ServiceNodes`, `Catalog.NodeServices` and
//! `Catalog.NodeServiceList` (`rpc.md` §5.1, §9.5, §9.12, §9.17 s to v; `http-api.md` §3.4.2,
//! §4.3; rulings M4c-Q126 to Q131). What each read reports and watches is `unsu-state`'s
//! `watch.rs` (ruling M4c-Q129).

use std::collections::BTreeMap;
use std::sync::Arc;

use indexmap::{IndexMap, IndexSet};
use kiyome_bexpr::Filter;
use kiyome_rpc::{EMPTY_MAP, ErrorReply, Reply};
use kiyome_state::WatchSet;
use serde::Serialize;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{Data, IndexKey, Snapshot, Table, TableIndexFor as _, WatchKey, node_key};
use unsu_structs::go::Opaque;
use unsu_structs::{
    DCSpecificRequest, DeregisterRequest, HealthCheck, IndexedNodeServiceList, IndexedNodeServices,
    IndexedNodes, IndexedServiceNodes, IndexedServices, Node, NodeService, NodeServiceList,
    NodeServices, NodeSpecificRequest, RegisterRequest, ServiceNode, ServiceSpecificRequest,
    Weights,
};

use super::filter::{compile, evaluation_ends, keep};
use super::near::by_distance;
use super::read::not_modified;
use super::{Served, WithMeta as _, copied, encode, encode_list, entry, refused, unexpected};
use crate::Server;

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
// Final review A-M1: a request or a stored query can repeat one string 65 536 times; each
// instance is matched against the distinct strings only.
pub(super) fn distinct<'a>(list: impl IntoIterator<Item = &'a String>) -> IndexSet<&'a str> {
    list.into_iter().map(String::as_str).collect()
}

/// The tags `r` asks for (ruling M4c-Q127): none without `TagFilter`, else `ServiceTags` when
/// it is not empty, else `ServiceTag`.
fn wanted_tags(r: &ServiceSpecificRequest) -> Option<IndexSet<&str>> {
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
// Security review F13: the instance's tags are hashed once, so the cost is linear in both lists.
fn tags_match(wanted: Option<&IndexSet<&str>>, service: &NodeService) -> bool {
    wanted.is_none_or(|w| {
        let have = distinct(service.tags.iter().flatten());
        w.iter().all(|t| have.contains(t))
    })
}

/// The instances of `r`'s service that pass `NodeMetaFilters` and the tags, by node then ID;
/// none for `Connect`, `Ingress` or a `PeerName` (ruling M4c-Q127). It watches the service's
/// instances and checks and each instance's node and node checks, before any filter, or tables
/// `Nodes` and `Services` when there is none (`watch.rs`, ruling M4c-Q129).
pub(super) fn instances<'a>(
    s: &'a Snapshot,
    r: &'a ServiceSpecificRequest,
    set: &mut WatchSet<Table>,
) -> Vec<(&'a Arc<Node>, &'a Arc<NodeService>)> {
    let name = &r.service_name;
    set.key(&WatchKey::service_name(name))
        .key(&WatchKey::service_checks(name));
    let all: Vec<_> = s.service_nodes(name).collect();
    for (node, _) in &all {
        set.key(&WatchKey::node(&node.node))
            .key(&WatchKey::node_checks(&node.node));
    }
    if all.is_empty() {
        set.table(Table::Nodes).table(Table::Services);
    }
    if r.connect || r.ingress || !r.peer_name.is_empty() {
        return Vec::new();
    }
    let filters = r.node_meta_filters.as_ref();
    let wanted = wanted_tags(r);
    all.into_iter()
        .filter(|(node, service)| {
            meta_matches(node, filters) && tags_match(wanted.as_ref(), service)
        })
        .collect()
}

/// The `rows` whose `item` passes `filter`, sorted by their `node`'s distance from `source` (ruling
/// M4c-Q128), nil when none is left (ruling M4c-Q129). Rows hold the store's `Arc`s: a blocked
/// read, and one that waits for a permit, keeps them and no copies.
pub(super) fn listed<R, T: Serialize>(
    data: &Data,
    rows: impl IntoIterator<Item = R>,
    item: impl Fn(&R) -> T,
    filter: Option<&Filter>,
    source: &str,
    node: impl Fn(&R) -> &str,
) -> Result<Option<Vec<R>>, ErrorReply> {
    let mut out = Vec::new();
    let until = evaluation_ends();
    for row in rows {
        if filter.is_none() || keep(filter, until, &item(&row))? {
            out.push(row);
        }
    }
    by_distance(data, source, &mut out, node);
    Ok((!out.is_empty()).then_some(out))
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
pub(super) fn fill_service(service: &mut NodeService) {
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

/// rpc.md §9.12: a `Check` or `Checks` entry whose `ServiceID` is neither the request's
/// service (its ID, or its name when the ID is empty) nor a service of the node, in the same
/// spelling (`server.md` §5.6).
// Final review A-M3: a keyed lookup, as it runs under the write lane.
fn unknown_service(s: &Data, r: &RegisterRequest) -> Option<String> {
    let own = r
        .service
        .as_deref()
        .map(|s| if s.id.is_empty() { &s.service } else { &s.id });
    r.check
        .as_deref()
        .into_iter()
        .chain(r.checks.iter().flatten())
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
    /// Fills the request's absent fields before it is logged (ruling M5-Q53), checks it (rpc.md
    /// §9.17 v, ruling M4c-Q131, in its order), then proposes it if its checks name known services
    /// on the leader's latest state (§9.12); `{}` after the commit.
    pub(super) async fn catalog_register(&self, r: &RegisterRequest) -> Served {
        let mut filled = r.clone();
        // http-api.md §9.14; another one never gets here.
        filled.datacenter.clone_from(&self.0.config.datacenter);
        if let Some(service) = &mut filled.service {
            fill_service(service);
        }
        let checks = filled.check.as_deref_mut().into_iter();
        for check in checks.chain(filled.checks.iter_mut().flatten()) {
            fill_check(check);
        }
        let r = &filled;
        if r.node.is_empty() {
            return refusal("Must provide node");
        }
        if r.address.is_empty() && !r.skip_node_update {
            return refusal("Must provide address if SkipNodeUpdate is not set");
        }
        if let Some(s) = r.service.as_deref()
            && s.service.is_empty()
        {
            return refusal(if s.id.is_empty() {
                "service name (Service.Service) is required; both Service ID (Service.ID) and \
                 Service Name cannot be empty"
            } else {
                "Must provide service name (Service.Service) when service ID is provided"
            });
        }
        let checked = self.propose_checked(entry(MessageType::Register, r)?, |snap, _| {
            unknown_service(snap, r).map_or(Ok(()), Err)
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
            return refusal("Must provide node");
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
        let filtered = filter.is_some();
        let (nodes, mut meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
                set.table(Table::Nodes);
                let found = s
                    .nodes()
                    .filter(|n| meta_matches(n, r.node_meta_filters.as_ref()))
                    .cloned();
                let index = s.table_index_for(&[Table::Nodes, Table::Services]);
                let nodes = listed(s, found, copied, filter.as_ref(), &r.source.node, |n| {
                    &n.node
                });
                (nodes, index)
            })
            .await?;
        let mut nodes = nodes;
        if not_modified(r.allow_not_modified_response, r.min_query_index, &mut meta) {
            nodes = None;
        }
        encode_list(Method::CatalogListNodes, nodes, copied, |nodes| {
            let reply = IndexedNodes {
                nodes,
                ..IndexedNodes::default()
            };
            reply.with_meta(&meta)
        })
        .await
    }

    /// Each service name with the union of its kept instances' tags, first seen first, in the
    /// order of `Data::services`; index and watch table `Services`.
    pub(super) async fn catalog_list_services(&self, r: &DCSpecificRequest) -> Reply {
        let filter = compile::<ServiceNode>(&r.filter).await?;
        let filtered = filter.is_some();
        let (services, mut meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
                set.table(Table::Services);
                let index = s.table_index_for(&[Table::Services]);
                (union(s, r, filter.as_ref()), index)
            })
            .await?;
        let mut services = services;
        if not_modified(r.allow_not_modified_response, r.min_query_index, &mut meta) {
            services = None;
        }
        let reply = IndexedServices {
            services,
            ..IndexedServices::default()
        };
        encode(Method::CatalogListServices, reply.with_meta(&meta)).await
    }

    /// The instances of `ServiceName` as service-node entries; index `service_index`.
    pub(super) async fn catalog_service_nodes(&self, r: &ServiceSpecificRequest) -> Reply {
        let item = |(n, svc): &(Arc<Node>, Arc<NodeService>)| {
            let mut node = service_node(n, svc);
            // Never nil, in this method alone (http-api.md §9.4, §9.14).
            node.service_tags.get_or_insert_default();
            node.service_meta.get_or_insert_default();
            node
        };
        let filter = compile::<ServiceNode>(&r.filter).await?;
        let filtered = filter.is_some();
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
                let rows = instances(s, r, set).into_iter();
                let rows = rows.map(|(n, svc)| (Arc::clone(n), Arc::clone(svc)));
                let found = listed(s, rows, item, filter.as_ref(), &r.source.node, |x| {
                    &x.0.node
                });
                (found, s.service_index(&r.service_name))
            })
            .await?;
        encode_list(Method::CatalogServiceNodes, found, item, |service_nodes| {
            let reply = IndexedServiceNodes {
                service_nodes,
                ..IndexedServiceNodes::default()
            };
            reply.with_meta(&meta)
        })
        .await
    }

    /// The node and its services as a map by ID; nil for an unknown node.
    pub(super) async fn catalog_node_services(&self, r: &NodeSpecificRequest) -> Reply {
        let filter = compile::<NodeService>(&r.filter).await?;
        let filtered = filter.is_some();
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
                let index = watch_node(s, &r.node, set);
                (node_services(s, &r.node, filter.as_ref()), index)
            })
            .await?;
        let (node, services) = found.unzip();
        let services = services.flatten();
        encode_list(Method::CatalogNodeServices, services, copied, |services| {
            let services = services.map(|l| {
                let by_id = l.into_iter().map(|x| (x.id.clone(), Some(x)));
                by_id.collect()
            });
            let node_services = node.map(|n| {
                Box::new(NodeServices {
                    node: Some(Box::new(copied(&n))),
                    services,
                })
            });
            let reply = IndexedNodeServices {
                node_services,
                ..IndexedNodeServices::default()
            };
            reply.with_meta(&meta)
        })
        .await
    }

    /// The node and its services as a list.
    pub(super) async fn catalog_node_service_list(&self, r: &NodeSpecificRequest) -> Reply {
        let filter = compile::<NodeService>(&r.filter).await?;
        let filtered = filter.is_some();
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
                let index = watch_node(s, &r.node, set);
                let found = node_services(s, &r.node, filter.as_ref());
                (found, index)
            })
            .await?;
        let (node, services) = found.unzip();
        let services = services.flatten();
        encode_list(
            Method::CatalogNodeServiceList,
            services,
            copied,
            |services| {
                let reply = IndexedNodeServiceList {
                    node_services: NodeServiceList {
                        node: node.map(|n| Box::new(copied(&n))),
                        services,
                    },
                    ..IndexedNodeServiceList::default()
                };
                reply.with_meta(&meta)
            },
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

type NodeAndServices = (Arc<Node>, Option<Vec<Arc<NodeService>>>);

/// The node `name` and its services that pass `filter`; `None` for an unknown node.
fn node_services(
    s: &Data,
    name: &str,
    filter: Option<&Filter>,
) -> Result<Option<NodeAndServices>, ErrorReply> {
    let Some(node) = s.node(name) else {
        return Ok(None);
    };
    let services = listed(
        s,
        s.node_services(name).cloned(),
        copied,
        filter,
        "",
        |_| "",
    )?;
    Ok(Some((Arc::clone(node), services)))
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
    // instances and their tags (security review S2).
    let mut sets: BTreeMap<&str, IndexSet<&str>> = BTreeMap::new();
    let until = evaluation_ends();
    for (node, service) in s.instances() {
        let kept = meta_matches(node, filters)
            && (filter.is_none() || keep(filter, until, &service_node(node, service))?);
        if kept {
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
            listed(&snapshot, items, Node::clone, filter.as_ref(), "", |n| {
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
        // Final review A-M1: 65 536 copies of one tag answer like one.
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
        // Security review F13: many distinct tags on both sides, matched exactly.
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
