//! `Health.NodeChecks`, `Health.ServiceChecks`, `Health.ServiceNodes` and
//! `Health.ChecksInState` (`rpc.md` §5.1, §9.17 s to u; `http-api.md` §3.4.2, §4.4, §7.7;
//! rulings M4c-Q126 to Q129). The check reads report and watch table `Checks`;
//! `Health.ServiceNodes` reports and watches as `Catalog.ServiceNodes` does (`watch.rs`).

use std::sync::Arc;

use kiyome_rpc::Reply;
use kiyome_state::WatchSet;
use unsu_rpc::Method;
use unsu_state::{Snapshot, Table, TableIndexFor as _};
use unsu_structs::{
    CheckServiceNode, ChecksInStateRequest, HealthCheck, IndexedCheckServiceNodes,
    IndexedHealthChecks, Node, NodeService, NodeSpecificRequest, QueryMeta, ServiceSpecificRequest,
};

use super::catalog::{instances, listed, node_meta_matches};
use super::filter::compile;
use super::{WithMeta as _, copied, encode_instances, encode_list};
use crate::Server;

/// Whether an instance with `checks` passes `HealthFilterType` (ruling M4c-Q127): 1 drops one
/// with a critical check, 2 keeps one whose checks all pass, any other value keeps all
/// (`http-api.md` §4.4 statuses).
fn health_kept(kind: i64, checks: &[Arc<HealthCheck>]) -> bool {
    match kind {
        1 => !checks.iter().any(|c| c.status == "critical"),
        2 => checks.iter().all(|c| c.status == "passing"),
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

/// An instance with the checks of its node and its own.
pub(super) type Instance = (Arc<Node>, Arc<NodeService>, Vec<Arc<HealthCheck>>);

pub(super) fn check_service_node((node, service, checks): &Instance) -> CheckServiceNode {
    CheckServiceNode {
        node: Some(Box::new(copied(node))),
        service: Some(Box::new(copied(service))),
        // rulings: M4c-Q129, Q136: an empty list is nil.
        checks: (!checks.is_empty()).then(|| checks.iter().map(copied).collect()),
    }
}

impl Server {
    /// The checks of `Node`, by check ID; `NodeMetaFilters` is ignored (rpc.md §9.17 t).
    pub(super) async fn health_node_checks(&self, r: &NodeSpecificRequest) -> Reply {
        let filter = compile::<HealthCheck>(&r.filter).await?;
        let filtered = filter.is_some();
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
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
        let filtered = filter.is_some();
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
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
        let filtered = filter.is_some();
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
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
        let filtered = filter.is_some();
        let (found, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, filtered, |s, set| {
                let entries = instances(s, r, set).into_iter().filter_map(|(node, svc)| {
                    let checks: Vec<_> = s.instance_checks(&node.node, &svc.id).cloned().collect();
                    health_kept(r.health_filter_type, &checks)
                        .then(|| (Arc::clone(node), Arc::clone(svc), checks))
                });
                let (item, near) = (check_service_node, &r.source.node);
                let found = listed(s, entries, item, filter.as_ref(), near, |x| &x.0.node);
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

    fn with(statuses: &[&str]) -> Vec<Arc<HealthCheck>> {
        let checks = statuses.iter().map(|s| HealthCheck {
            status: (*s).into(),
            ..HealthCheck::default()
        });
        checks.map(Arc::new).collect()
    }

    // req: CAT-003
    #[test]
    fn health_filter_type_follows_section_9_17_t() {
        // rpc.md §9.17 t; ruling: M4c-Q127.
        let (pass, warn, crit) = (
            with(&["passing"]),
            with(&["passing", "warning"]),
            with(&["critical"]),
        );
        for kind in [0, 3, -1] {
            assert!(
                health_kept(kind, &pass) && health_kept(kind, &warn) && health_kept(kind, &crit)
            );
        }
        assert_eq!(
            [&pass, &warn, &crit].map(|c| health_kept(1, c)),
            [true, true, false]
        );
        assert_eq!(
            [&pass, &warn, &crit].map(|c| health_kept(2, c)),
            [true, false, false]
        );
    }
}
