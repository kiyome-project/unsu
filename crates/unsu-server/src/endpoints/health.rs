//! `Health.NodeChecks`, `Health.ServiceChecks`, `Health.ServiceNodes` and
//! `Health.ChecksInState` (`rpc.md` §5.1, §9.17 s to u; `http-api.md` §3.4.2, §4.4, §7.7;
//! rulings M4c-Q126 to Q129). The check reads report and watch table `Checks`;
//! `Health.ServiceNodes` reports and watches as `Catalog.ServiceNodes` does (`watch.rs`).

use std::collections::HashMap;
use std::sync::Arc;

use kiyome_rpc::Reply;
use kiyome_state::WatchSet;
use unsu_rpc::Method;
use unsu_state::{Data, Snapshot, Table, TableIndexFor as _, fold};
use unsu_structs::{
    CheckServiceNode, ChecksInStateRequest, HealthCheck, IndexedCheckServiceNodes,
    IndexedHealthChecks, Node, NodeService, NodeSpecificRequest, QueryMeta, ServiceSpecificRequest,
};

use super::catalog::{instances, listed, node_meta_matches};
use super::filter::compile;
use super::{WithMeta as _, copied, encode_instances, encode_list};
use crate::Server;
use crate::offload::Kind;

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

async fn checks_reply(
    method: Method,
    checks: Option<Vec<Arc<HealthCheck>>>,
    meta: &QueryMeta,
) -> Reply {
    encode_list(method, checks, copied, |health_checks| {
        let reply = IndexedHealthChecks {
            health_checks,
            ..IndexedHealthChecks::default()
        };
        reply.with_meta(meta)
    })
    .await
}

type Checks = Arc<[Arc<HealthCheck>]>;

/// An instance with its checks.
pub(super) struct Instance {
    pub(super) node: Arc<Node>,
    service: Arc<NodeService>,
    /// One list for all instances of the node: there can be thousands of either.
    node_checks: Checks,
    own_checks: Checks,
}

/// The `rows` with their checks, but for those with a check that is not `kept`. The checks of a node
/// are looked at once, not again for each of its instances.
pub(super) fn with_checks<'a>(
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
    let own = &*instance.own_checks;
    let mut checks: Vec<_> = instance.node_checks.iter().chain(own).collect();
    if !own.is_empty() {
        checks.sort_by_cached_key(|c| fold(&c.check_id));
    }
    CheckServiceNode {
        node: Some(Box::new(copied(&instance.node))),
        service: Some(Box::new(copied(&instance.service))),
        // rulings: M4c-Q129, Q136: an empty list is nil.
        checks: (!checks.is_empty()).then(|| checks.into_iter().map(copied).collect()),
    }
}

impl Server {
    /// The checks of `Node`, by check ID; `NodeMetaFilters` is ignored (rpc.md §9.17 t).
    pub(super) async fn health_node_checks(&self, r: &NodeSpecificRequest) -> Reply {
        let filter = compile::<HealthCheck>(&r.filter).await?;
        let kind = Kind::filter(filter.is_some());
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, kind, |s, set| {
                let index = checks_index(s, set);
                let checks = s.node_checks(&r.node).cloned();
                (
                    listed(s, checks, copied, filter.as_ref(), "", |_| ""),
                    index,
                )
            })
            .await?;
        checks_reply(Method::HealthNodeChecks, found, &meta).await
    }

    /// The checks of the instances of `ServiceName`, by node, service ID, then check ID.
    pub(super) async fn health_service_checks(&self, r: &ServiceSpecificRequest) -> Reply {
        let filter = compile::<HealthCheck>(&r.filter).await?;
        let kind = Kind::filter(filter.is_some());
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, kind, |s, set| {
                let index = checks_index(s, set);
                // ruling: M4c-Q127: nil for the mesh and peering options.
                let unsupported = r.connect || r.ingress || !r.peer_name.is_empty();
                let checks = s
                    .service_checks(&r.service_name)
                    .filter(|c| {
                        !unsupported && node_meta_matches(s, &c.node, r.node_meta_filters.as_ref())
                    })
                    .cloned();
                let near = &r.source.node;
                let found = listed(s, checks, copied, filter.as_ref(), near, |c| &c.node);
                (found, index)
            })
            .await?;
        checks_reply(Method::HealthServiceChecks, found, &meta).await
    }

    /// The checks with `State`, by node then check ID (`any` is all; an unknown state is
    /// nil, rpc.md §9.17 t).
    pub(super) async fn health_checks_in_state(&self, r: &ChecksInStateRequest) -> Reply {
        let filter = compile::<HealthCheck>(&r.filter).await?;
        let kind = Kind::filter(filter.is_some());
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, kind, |s, set| {
                let index = checks_index(s, set);
                let checks = s
                    .checks_in_state(&r.state)
                    .filter(|c| node_meta_matches(s, &c.node, r.node_meta_filters.as_ref()))
                    .cloned();
                let near = &r.source.node;
                let found = listed(s, checks, copied, filter.as_ref(), near, |c| &c.node);
                (found, index)
            })
            .await?;
        checks_reply(Method::HealthChecksInState, found, &meta).await
    }

    /// The instances of `ServiceName` as `{Node, Service, Checks}`, `Checks` the node's checks
    /// and the service's (`http-api.md` §4.4); index `service_index`.
    pub(super) async fn health_service_nodes(&self, r: &ServiceSpecificRequest) -> Reply {
        let filter = compile::<CheckServiceNode>(&r.filter).await?;
        let kind = self.instances_kind(filter.is_some(), &r.service_name);
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, kind, |s, set| {
                let kept = |c: &_| health_kept(r.health_filter_type, c);
                let entries = with_checks(s, instances(s, r, set), kept);
                let (item, near) = (check_service_node, &r.source.node);
                let found = listed(s, entries, item, filter.as_ref(), near, |x| &x.node.node);
                (found, s.service_index(&r.service_name))
            })
            .await?;
        encode_instances(
            Method::HealthServiceNodes,
            found,
            check_service_node,
            |nodes| {
                let reply = IndexedCheckServiceNodes {
                    nodes,
                    ..IndexedCheckServiceNodes::default()
                };
                reply.with_meta(&meta)
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
