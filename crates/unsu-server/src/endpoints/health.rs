//! `Health.NodeChecks`, `Health.ServiceChecks`, `Health.ServiceNodes` and
//! `Health.ChecksInState` (`rpc.md` §5.1, §9.17 s to u; `http-api.md` §3.4.2, §4.4, §7.7;
//! rulings M4c-Q126 to Q129). The check reads report and watch table `Checks`;
//! `Health.ServiceNodes` reports and watches as `Catalog.ServiceNodes` does (`watch.rs`).

use std::collections::HashMap;
use std::sync::Arc;

use kiyome_rpc::{ErrorReply, Reply};
use kiyome_state::WatchSet;
use unsu_rpc::Method;
use unsu_state::{Data, Snapshot, Table, TableIndexFor as _, fold};
use unsu_structs::{
    CheckServiceNode, ChecksInStateRequest, HealthCheck, IndexedCheckServiceNodes,
    IndexedHealthChecks, Node, NodeService, NodeSpecificRequest, QueryMeta, ServiceSpecificRequest,
};

use super::catalog::{
    instances, listed, meta_matches, node_meta_matches, passes, tags_match, wanted_tags,
    watch_service,
};
use super::filter::{compile, evaluation_ends};
use super::{
    Asked, INSTANCES_MAX, Room, WAY_OUT, WithMeta as _, are_large, copied, encode_instances,
    encode_of_node, encode_rows, many, too_large, whole,
};
use crate::Server;
use crate::offload::{Kind, LARGE, Permit, needs_place, offload, offload_on};

/// Whether an instance with `check` passes `HealthFilterType`, for all that this check says (ruling
/// M4c-Q127): 1 drops one with a critical check, 2 keeps one whose checks all pass, any other value
/// keeps all (`http-api.md` §4.4 statuses).
fn health_kept(kind: i64, check: &HealthCheck) -> bool {
    match kind {
        1 => check.status != "critical",
        2 => check.status == "passing",
        _ => true,
    }
}

/// Watches table `Checks` and gives its index.
fn checks_index(s: &Snapshot, set: &mut WatchSet<Table>) -> u64 {
    set.table(Table::Checks);
    s.table_index_for(&[Table::Checks])
}

fn checks_reply(method: Method, checks: Option<Vec<Arc<HealthCheck>>>, meta: &QueryMeta) -> Reply {
    encode_rows(method, checks, copied, |checks| indexed(checks, meta))
}

fn indexed(health_checks: Option<Vec<HealthCheck>>, meta: &QueryMeta) -> IndexedHealthChecks {
    let reply = IndexedHealthChecks {
        health_checks,
        ..IndexedHealthChecks::default()
    };
    reply.with_meta(meta)
}

type Checks = Arc<[Arc<HealthCheck>]>;

/// An instance with its checks.
pub(crate) struct Instance {
    pub(crate) node: Arc<Node>,
    pub(crate) service: Arc<NodeService>,
    /// One list for all instances of the node: there can be thousands of either.
    node_checks: Checks,
    own_checks: Checks,
}

impl Instance {
    /// Whether it fits in `room`: no copy is made for that, as a node can have any number of checks.
    pub(super) fn fits(&self, room: &mut Room) -> bool {
        let mut checks = self.node_checks.iter().chain(&*self.own_checks);
        room.takes(&*self.node) && room.takes(&*self.service) && checks.all(|c| room.takes(&**c))
    }

    /// Its checks, by check ID.
    pub(crate) fn checks(&self) -> Vec<&Arc<HealthCheck>> {
        let own = &*self.own_checks;
        let mut checks: Vec<_> = self.node_checks.iter().chain(own).collect();
        if !own.is_empty() {
            checks.sort_by_cached_key(|c| fold(&c.check_id));
        }
        checks
    }

    /// Whether the store holds the same for both.
    pub(crate) fn is_same(&self, other: &Self) -> bool {
        let same = |a: &Checks, b: &Checks| {
            a.len() == b.len() && a.iter().zip(&**b).all(|(a, b)| Arc::ptr_eq(a, b))
        };
        Arc::ptr_eq(&self.node, &other.node)
            && Arc::ptr_eq(&self.service, &other.service)
            && same(&self.node_checks, &other.node_checks)
            && same(&self.own_checks, &other.own_checks)
    }

    /// Whether the reply with `rows` is a [`LARGE`] one.
    pub(super) fn are_large(rows: Option<&[Self]>) -> bool {
        !Room::json(LARGE).takes_all(rows, Self::fits)
    }
}

/// From so many instances on, a lookup of DNS takes its place before it reads them: to read them for
/// each one that is refused took all processors (unsu value). Not so for HTTP and RPC, where a short
/// answer, as with a tag, would then wait for all long reads.
// ruling: M6-Q20
const MANY_FOR_DNS: usize = 200;

/// Whether the service `name` has [`many`] instances and checks of theirs, those of a node once for
/// each instance. The instances alone come first: they are counted for each refused lookup of DNS too.
pub(crate) fn many_checked(s: &Data, name: &str) -> bool {
    let instances = || s.service_nodes(name);
    (needs_place() && instances().nth(MANY_FOR_DNS - 1).is_some())
        || many(instances())
        || many(instances().flat_map(|(node, service)| {
            let checks = |of| s.bound_checks(&node.node, of).map(drop);
            std::iter::once(())
                .chain(checks(""))
                .chain(checks(&service.id))
        }))
}

/// The `rows` with their checks, but for those with a check that is not `kept`. The checks of a node
/// are looked at once, not again for each of its instances.
pub(crate) fn with_checks<'a>(
    s: &'a Data,
    rows: impl IntoIterator<Item = (&'a Arc<Node>, &'a Arc<NodeService>)>,
    kept: impl Fn(&HealthCheck) -> bool,
) -> impl Iterator<Item = Instance> {
    let mut nodes = HashMap::new();
    rows.into_iter().filter_map(move |(node, service)| {
        let checks = |of: &str| -> Option<Checks> {
            let checks = s.bound_checks(&node.node, of);
            checks.map(|c| kept(c).then(|| Arc::clone(c))).collect()
        };
        let of_node = nodes.entry(&node.node).or_insert_with(|| checks(""));
        let node_checks = of_node.clone()?;
        Some(Instance {
            node: Arc::clone(node),
            service: Arc::clone(service),
            node_checks,
            own_checks: checks(&service.id)?,
        })
    })
}

/// `instance` as the reads answer it, its checks by check ID.
pub(super) fn check_service_node(instance: &Instance) -> CheckServiceNode {
    let checks = instance.checks();
    CheckServiceNode {
        node: Some(Box::new(copied(&instance.node))),
        service: Some(Box::new(copied(&instance.service))),
        // rulings: M4c-Q129, Q136: an empty list is nil.
        checks: (!checks.is_empty()).then(|| checks.into_iter().map(copied).collect()),
    }
}

/// What `Health.ServiceNodes` answers to `request` when the service of its name has `rows`, by node then
/// ID: with its tags, its filter and its bounds, but without `Source`, and the permit for work with
/// the answer. For an agent that has the rows itself.
///
/// # Errors
/// The text of the endpoint: for a bad filter, or an answer that is too large.
pub async fn chosen(
    request: &ServiceSpecificRequest,
    rows: impl Iterator<Item = Arc<CheckServiceNode>> + Send,
) -> Result<(Vec<CheckServiceNode>, Permit), String> {
    let r = request;
    let filter = compile::<CheckServiceNode>(&r.filter).await;
    let filter = filter.map_err(|e| e.text)?;
    // ruling: M4c-Q127, as `instances` has it.
    if r.connect || r.ingress || !r.peer_name.is_empty() {
        return Ok(<_>::default());
    }
    let rows: Vec<_> = rows.collect();
    let kind = if filter.is_some() {
        Kind::Filter
    } else {
        let checks = rows.iter().flat_map(|row| row.checks.iter().flatten());
        Kind::from(many(&rows) || many(checks) || (needs_place() && rows.len() >= MANY_FOR_DNS))
    };
    let kept = offload(kind, || {
        let wanted = wanted_tags(r);
        let until = evaluation_ends();
        let mut kept = Vec::new();
        for row in rows {
            let (Some(node), Some(service)) = (&row.node, &row.service) else {
                continue;
            };
            let mut checks = row.checks.iter().flatten();
            if meta_matches(node, r.node_meta_filters.as_ref())
                && tags_match(wanted.as_ref(), service)
                && checks.all(|c| health_kept(r.health_filter_type, c))
                && passes(filter.as_ref(), until, &row, whole, copied)?
            {
                kept.push(row);
            }
        }
        Ok(kept)
    });
    let kept = kept.await.map_err(|e: ErrorReply| e.text)?;
    let (nodes, permit) = offload_on(are_large(Some(&kept)), || {
        // The bytes between servers need no count, which would take most of the time here: what an agent
        // keeps of a service is far below the limit, but as JSON a text can grow sixfold.
        if Room::json(INSTANCES_MAX).takes_all(Some(&kept), whole) {
            Ok(kept.iter().map(copied).collect())
        } else {
            Err(too_large(Some(&kept), whole, WAY_OUT).text)
        }
    })
    .await;
    Ok((nodes?, permit))
}

impl Server {
    /// The checks of `Node`, by check ID; `NodeMetaFilters` is ignored (rpc.md §9.17 t).
    pub(super) async fn health_node_checks(&self, r: &NodeSpecificRequest) -> Reply {
        let filter = compile::<HealthCheck>(&r.filter).await?;
        self.read_list(
            Asked {
                min_index: r.min_query_index,
                max_query_time: r.max_query_time,
                kind: Kind::filter(filter.is_some()),
            },
            |s, set| (checks_index(s, set), many(s.node_checks(&r.node))),
            |s| {
                let checks = s.node_checks(&r.node).cloned();
                listed(s, checks, whole, copied, filter.as_ref(), "", |_| "")
            },
            |found| are_large(found.as_deref()),
            |found, meta| {
                encode_of_node(
                    Method::HealthNodeChecks,
                    None::<&()>,
                    found,
                    whole,
                    |health_checks| indexed(health_checks, meta),
                )
            },
        )
        .await
    }

    /// The checks of the instances of `ServiceName`, by node, service ID, then check ID.
    pub(super) async fn health_service_checks(&self, r: &ServiceSpecificRequest) -> Reply {
        let filter = compile::<HealthCheck>(&r.filter).await?;
        let name = &r.service_name;
        self.read_list(
            Asked {
                min_index: r.min_query_index,
                max_query_time: r.max_query_time,
                kind: Kind::filter(filter.is_some()),
            },
            |s, set| (checks_index(s, set), many_checked(s, name)),
            |s| {
                // ruling: M4c-Q127: nil for the mesh and peering options.
                let unsupported = r.connect || r.ingress || !r.peer_name.is_empty();
                let checks = s
                    .service_checks(name)
                    .filter(|c| {
                        !unsupported && node_meta_matches(s, &c.node, r.node_meta_filters.as_ref())
                    })
                    .cloned();
                let near = &r.source.node;
                listed(s, checks, whole, copied, filter.as_ref(), near, |c| &c.node)
            },
            |found| are_large(found.as_deref()),
            |found, meta| checks_reply(Method::HealthServiceChecks, found, meta),
        )
        .await
    }

    /// The checks with `State`, by node then check ID (`any` is all; an unknown state is
    /// nil, rpc.md §9.17 t).
    pub(super) async fn health_checks_in_state(&self, r: &ChecksInStateRequest) -> Reply {
        let filter = compile::<HealthCheck>(&r.filter).await?;
        self.read_list(
            Asked {
                min_index: r.min_query_index,
                max_query_time: r.max_query_time,
                kind: Kind::filter(filter.is_some()),
            },
            |s, set| (checks_index(s, set), many(s.checks_in_state(&r.state))),
            |s| {
                let checks = s
                    .checks_in_state(&r.state)
                    .filter(|c| node_meta_matches(s, &c.node, r.node_meta_filters.as_ref()))
                    .cloned();
                let near = &r.source.node;
                listed(s, checks, whole, copied, filter.as_ref(), near, |c| &c.node)
            },
            |found| are_large(found.as_deref()),
            |found, meta| checks_reply(Method::HealthChecksInState, found, meta),
        )
        .await
    }

    /// The instances of `ServiceName` as `{Node, Service, Checks}`, `Checks` the node's checks
    /// and the service's (`http-api.md` §4.4); index `service_index`.
    pub(super) async fn health_service_nodes(&self, r: &ServiceSpecificRequest) -> Reply {
        let filter = compile::<CheckServiceNode>(&r.filter).await?;
        let name = &r.service_name;
        self.read_list(
            Asked {
                min_index: r.min_query_index,
                max_query_time: r.max_query_time,
                kind: Kind::filter(filter.is_some()),
            },
            |s, set| (watch_service(s, name, set), many_checked(s, name)),
            |s| {
                let kept = |c: &_| health_kept(r.health_filter_type, c);
                let entries = with_checks(s, instances(s, r), kept);
                let (item, near) = (check_service_node, &r.source.node);
                listed(
                    s,
                    entries,
                    Instance::fits,
                    item,
                    filter.as_ref(),
                    near,
                    |x| &x.node.node,
                )
            },
            |found| Instance::are_large(found.as_deref()),
            |found, meta| {
                let method = Method::HealthServiceNodes;
                encode_instances(method, found, Instance::fits, check_service_node, |nodes| {
                    let reply = IndexedCheckServiceNodes {
                        nodes,
                        ..IndexedCheckServiceNodes::default()
                    };
                    reply.with_meta(meta)
                })
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::Semaphore;
    use unsu_state::Store;
    use unsu_structs::RegisterRequest;

    use super::super::MANY;
    use super::*;
    use crate::offload::with_places;

    // req: DNS-006, ARC-3
    #[tokio::test]
    async fn a_service_is_many_from_200_instances_on_for_dns() {
        // ruling: M6-Q20
        for (n, http, dns) in [
            (199, false, false),
            (200, false, true),
            (MANY - 1, false, true),
            (MANY, true, true),
        ] {
            let mut store = Store::new();
            let mut w = unsu_state::write(&mut store, 1).unwrap();
            for i in 0..n {
                let registration = RegisterRequest {
                    node: format!("n{i}"),
                    address: "10.0.0.1".into(),
                    service: Some(Box::new(NodeService {
                        service: "web".into(),
                        ..NodeService::default()
                    })),
                    ..RegisterRequest::default()
                };
                w.ensure_registration(&registration).unwrap();
            }
            w.commit();
            let s = store.snapshot();
            assert_eq!(many_checked(&s, "web"), http, "{n}");
            let places = Arc::new(Semaphore::new(1));
            let of_dns = with_places(places, async { many_checked(&s, "web") }).await;
            assert_eq!(of_dns, Some(dns), "{n}");
        }
    }

    // req: CACHE-002, ARC-3 (ruling M12-Q8)
    #[tokio::test(start_paused = true)]
    async fn many_checks_of_few_instances_wait_for_a_permit() {
        let _held = crate::offload::all_permits().await;
        for (checks, waits) in [(MANY / 2 - 1, false), (MANY / 2, true)] {
            let row = Arc::new(CheckServiceNode {
                checks: Some(vec![HealthCheck::default(); checks]),
                ..CheckServiceNode::default()
            });
            let rows = [Arc::clone(&row), row];
            let request = ServiceSpecificRequest::default();
            let second = std::time::Duration::from_secs(1);
            let done = tokio::time::timeout(second, chosen(&request, rows.into_iter())).await;
            assert_eq!(done.is_err(), waits, "{checks}");
        }
    }

    // req: CAT-003
    #[test]
    fn health_filter_type_follows_section_9_17_t() {
        // rpc.md §9.17 t; ruling: M4c-Q127.
        let kept = |kind| {
            ["passing", "warning", "critical"].map(|status| {
                let check = HealthCheck {
                    status: status.into(),
                    ..HealthCheck::default()
                };
                health_kept(kind, &check)
            })
        };
        for kind in [0, 3, -1] {
            assert_eq!(kept(kind), [true, true, true]);
        }
        assert_eq!(kept(1), [true, true, false]);
        assert_eq!(kept(2), [true, false, false]);
    }
}
