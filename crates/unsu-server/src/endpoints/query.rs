//! `PreparedQuery.Apply`, `List`, `Get`, `Execute` and `Explain` (`rpc.md` §5.1, §9.12, §9.17 s
//! and u; `http-api.md` §7.2; rulings M4c-Q133 to Q136). `List` and `Get` watch table
//! `PreparedQueries` and report its index; `Execute` and `Explain` answer `Index` 1.

use std::collections::HashSet;
use std::net::IpAddr;
use std::sync::Arc;

use kiyome_core::{Rng, rng::shuffle};
use kiyome_rpc::{ErrorReply, Reply};
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{Data, Snapshot, StateError, Table, TableIndexFor as _, fold};
use unsu_structs::go::duration::parse_go_signed;
use unsu_structs::{
    DCSpecificRequest, HealthCheck, IndexedPreparedQueries, NodeService, PreparedQuery,
    PreparedQueryExecuteRequest, PreparedQueryExecuteResponse, PreparedQueryExplainResponse,
    PreparedQueryRequest, PreparedQuerySpecificRequest, QueryMeta, ServiceQuery,
};

use super::catalog::{distinct, meta_matches, pairs_match};
use super::health::{Instance, check_service_node, many_checked, with_checks};
use super::near::by_distance;
use super::session::DRAWS;
use super::{
    RAFT_APPLY_FAILED, Served, WithMeta as _, encode, encode_instances, encode_list, entry, failed,
    many, refused, sizes_are_large, unexpected,
};
use crate::Server;
use crate::offload::{Kind, offload};

/// The length of a query ID (`http-api.md` §7.2).
const ID_LEN: usize = 36;

/// The longest `QueryIDOrName` that `Execute` and `Explain` resolve, in bytes.
// ruling: M4c-Q144
const QUERY_NAME_MAX: usize = 1 << 10;

/// `http-api.md` §7.2, `rpc.md` §3.1: an ID or name that names no query.
fn not_found() -> ErrorReply {
    ErrorReply::from("Query not found".to_owned())
}

/// The query `name` resolves to on `s` (ruling M4c-Q134), or the refusal: `Query not found`,
/// or the expansion's (ruling M4c-Q144).
fn resolved(s: &Data, name: &str) -> Result<PreparedQuery, ErrorReply> {
    match s.resolve_query(name) {
        Ok(Some(q)) => Ok(q),
        Ok(None) => Err(not_found()),
        Err(e) => Err(ErrorReply::from(e.to_string())),
    }
}

/// Refuses a `QueryIDOrName` over [`QUERY_NAME_MAX`] before it is resolved (ruling M4c-Q144).
fn name_checked(name: &str) -> Result<&str, ErrorReply> {
    if name.len() > QUERY_NAME_MAX {
        // unsu text
        return Err(ErrorReply::from(format!(
            "a prepared query ID or name is limited to {QUERY_NAME_MAX} bytes"
        )));
    }
    Ok(name)
}

/// Refuses a `DNS.TTL` that is no duration of 0 or more (http-api.md §9.14).
fn check_ttl(q: &PreparedQuery) -> Result<(), ErrorReply> {
    let ttl = &q.dns.ttl;
    if ttl.is_empty() {
        return Ok(());
    }
    let problem = match parse_go_signed(ttl) {
        Ok(nanos) if nanos < 0 => format!("DNS TTL '{nanos}', must be >=0"),
        Ok(_) => return Ok(()),
        Err(e) => format!("Bad DNS TTL '{ttl}': {e}"),
    };
    Err(ErrorReply::from(format!(
        "Invalid prepared query: {problem}"
    )))
}

/// The queries `found`, nil when there are none (ruling M4c-Q134), and the `PreparedQueries`
/// index.
fn listed<'a>(
    s: &Snapshot,
    found: impl Iterator<Item = &'a Arc<PreparedQuery>>,
) -> (Option<Vec<Arc<PreparedQuery>>>, u64) {
    let list: Vec<_> = found.cloned().collect();
    (
        (!list.is_empty()).then_some(list),
        s.table_index_for(&[Table::PreparedQueries]),
    )
}

async fn queries_reply(
    method: Method,
    queries: Option<Vec<Arc<PreparedQuery>>>,
    meta: &unsu_structs::QueryMeta,
) -> Reply {
    encode_list(method, queries, |queries| {
        let reply = IndexedPreparedQueries {
            queries,
            ..IndexedPreparedQueries::default()
        };
        reply.with_meta(meta)
    })
    .await
}

/// The `Tags` of a query, each once: those a service must have, and those it must not, which are
/// stored with a `!` (ruling M4c-Q136).
#[derive(Default)]
struct WantedTags<'a> {
    present: HashSet<&'a str>,
    absent: HashSet<&'a str>,
}

impl<'a> WantedTags<'a> {
    fn new(tags: impl IntoIterator<Item = &'a String>) -> Self {
        let mut wanted = Self::default();
        for tag in tags {
            match tag.strip_prefix('!') {
                Some(tag) => wanted.absent.insert(tag),
                None => wanted.present.insert(tag),
            };
        }
        wanted
    }

    /// By the tags of `service`, not by the wanted ones: a query can store 50 000 of these, and
    /// each instance is matched.
    fn matches(&self, service: &NodeService) -> bool {
        if self.present.is_empty() && self.absent.is_empty() {
            return true;
        }
        let have = distinct(service.tags.iter().flatten());
        let found = have.iter().filter(|tag| self.present.contains(*tag));
        found.count() == self.present.len() && !have.iter().any(|tag| self.absent.contains(tag))
    }
}

/// The checks `q` ignores (`IgnoreCheckIDs`), folded.
// ruling: M4d-Q111: these name a check in any spelling, as a session's `NodeChecks` do
// (`server.md` §5.6).
fn ignored(q: &ServiceQuery) -> HashSet<String> {
    let ids = q.ignore_check_i_ds.iter().flatten();
    ids.map(|id| fold(id)).collect()
}

/// Whether an instance with `check` is kept, for all that this check says (ruling M4c-Q136): it is
/// not critical, nor a warning one with `OnlyPassing`, or it is among the [`ignored`].
fn healthy(q: &ServiceQuery, ignored: &HashSet<String>, check: &HealthCheck) -> bool {
    let ill = check.status == "critical" || (q.only_passing && check.status == "warning");
    !ill || ignored.contains(&fold(&check.check_id))
}

/// Whether `q` has so many values, or so long ones, that to copy and to match it is long work.
// ruling: M6-Q20
fn is_large(q: &ServiceQuery) -> bool {
    let lists = [&q.tags, &q.ignore_check_i_ds, &q.failover.datacenters];
    let maps = [&q.node_meta, &q.service_meta];
    let targets = &q.failover.targets;
    let sizes = || {
        let lists = lists.into_iter().flatten().flatten().map(String::len);
        let maps = maps.into_iter().flatten().flatten();
        let targets = targets.iter().flatten();
        lists
            .chain(maps.map(|(k, v)| k.len() + v.len()))
            .chain(targets.map(|t| t.datacenter.len() + t.peer.len()))
    };
    let texts = [&q.service, &q.near, &q.peer, &q.sameness_group].map(String::len);
    many(sizes()) || sizes_are_large(sizes().chain(texts))
}

/// Whether to find and to encode the instances of `q` on `s` for `r` is long work. Of many it is;
/// `_ip` looks at all nodes.
fn is_long(s: &Data, q: &ServiceQuery, r: &PreparedQueryExecuteRequest) -> bool {
    let by_ip = q.near == "_ip" && r.source.node.is_empty();
    is_large(q) || many_checked(s, &q.service) || (by_ip && many(s.nodes()))
}

/// The first node with this address.
// shortcut: looks at every node, an index by address once `_ip` is seen to be slow.
fn node_with<'a>(s: &'a Data, ip: &str) -> Option<&'a str> {
    let canonical = |ip: &str| ip.parse::<IpAddr>().ok().map(|ip| ip.to_canonical());
    let ip = canonical(ip)?;
    let mut nodes = s.nodes().filter(|n| canonical(&n.address) == Some(ip));
    nodes.next().map(|n| &*n.node)
}

/// The instances `q` answers on `s` for `r` (`http-api.md` §7.2, rulings M4c-Q128, Q136),
/// shuffled with `rng`, sorted by distance from the source and cut at `Limit`. Those past the limit
/// have their checks not looked at.
fn instances(
    s: &Data,
    q: &ServiceQuery,
    r: &PreparedQueryExecuteRequest,
    rng: &dyn Rng,
) -> Vec<Instance> {
    // ruling: M4c-Q136: none until the mesh and peering phases.
    if q.connect || r.connect || !q.peer.is_empty() || !q.sameness_group.is_empty() {
        return Vec::new();
    }
    let tags = WantedTags::new(q.tags.iter().flatten());
    let ignored = ignored(q);
    let mut nodes: Vec<_> = s
        .service_nodes(&q.service)
        .filter(|(node, svc)| {
            meta_matches(node, q.node_meta.as_ref())
                && pairs_match(svc.meta.as_ref(), q.service_meta.as_ref())
                && tags.matches(svc)
        })
        .collect();
    // ruling: M4c-Q128
    shuffle(rng, &mut nodes);
    // ruling: M4c-Q128: `Source.Node`, else `Service.Near`; `_agent` is the request's agent. dns.md
    // §27: `_ip` is the node with the address of the client.
    let source = match (r.source.node.as_str(), q.near.as_str()) {
        ("", "_agent") => r.agent.node.as_str(),
        ("", "_ip") => node_with(s, &r.source.ip).unwrap_or_default(),
        ("", near) => near,
        (node, _) => node,
    };
    if !source.is_empty() {
        by_distance(s, source, &mut nodes, |n| &n.0.node);
    }
    let limit = usize::try_from(r.limit).ok().filter(|limit| *limit > 0);
    // ruling: M4c-Q136: the instances have the ignored checks too.
    with_checks(s, nodes, |c| healthy(q, &ignored, c))
        .take(limit.unwrap_or(usize::MAX))
        .collect()
}

impl Server {
    /// Creates a query under a new ID and answers the ID, or updates or deletes one and answers
    /// `""` (`rpc.md` §5.1). `Data::check_prepared_query` refuses a request before its proposal;
    /// an unknown `Session` is proposed and refused by the apply (ruling M4c-Q133). Which
    /// texts have the prefix of an apply is as recorded (ruling M5-Q54).
    pub(super) async fn query_apply(&self, r: &PreparedQueryRequest) -> Served {
        let mut r = r.clone();
        if r.op == "create" {
            if r.query.as_ref().is_some_and(|q| !q.id.is_empty()) {
                // http-api.md §9.14; ruling: M5-Q54.
                let text = "ID must be empty when creating a new prepared query".to_owned();
                return Err(ErrorReply::from(text).into());
            }
            // ruling: M4c-Q133: a new ID, drawn again while taken.
            let snap = self.reader().snapshot();
            let id = std::iter::repeat_with(|| self.0.ids.generate().to_string())
                .take(DRAWS)
                .find(|id| snap.prepared_query(id).is_none())
                .unwrap_or_default();
            r.query.get_or_insert_default().id = id;
        }
        if r.op != "delete"
            && let Some(q) = &r.query
        {
            check_ttl(q)?;
        }
        let checked = self.propose_checked(entry(MessageType::PreparedQuery, &r)?, |s, _| match s
            .check_prepared_query(&r)
        {
            Err(StateError::InvalidSession(_)) | Ok(()) => Ok(()),
            Err(e) => Err(e),
        });
        let committed = match checked.await.map_err(|e| refused(RAFT_APPLY_FAILED, e))? {
            Ok(committed) => committed,
            // As if the apply had refused them (`fixtures/api/recorded-server/query.json`).
            Err(
                e @ (StateError::BadTemplate(_)
                | StateError::QueryNameAliases(_)
                | StateError::QueryTemplateEmptyName),
            ) => return Err(failed(RAFT_APPLY_FAILED, e).into()),
            Err(e) => return Err(ErrorReply::from(e.to_string()).into()),
        };
        let reply = match committed.applied {
            Applied::Id(id) => encode_reply(Method::PreparedQueryApply, &id),
            // rpc.md §9.12; ruling: M4c-Q133.
            Applied::Error(text) => Err(failed(RAFT_APPLY_FAILED, text)),
            other => Err(unexpected(&other)),
        };
        Ok(reply?)
    }

    /// Every query, by ID; `Filter` is ignored (`rpc.md` §9.17 s).
    pub(super) async fn query_list(&self, r: &DCSpecificRequest) -> Reply {
        let (queries, meta) = self
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
                set.table(Table::PreparedQueries);
                listed(s, s.prepared_queries())
            })
            .await;
        queries_reply(Method::PreparedQueryList, queries, &meta).await
    }

    /// The query with ID `QueryID` (ruling M4c-Q134); an unknown one is refused at once, also
    /// by a blocking read.
    pub(super) async fn query_get(&self, r: &PreparedQuerySpecificRequest) -> Reply {
        let id = r.query_id.as_str();
        if id.len() != ID_LEN {
            // http-api.md §7.2
            return Err(ErrorReply::from(
                "failed prepared query lookup: index error: UUID must be 36 characters".to_owned(),
            ));
        }
        let kind = Kind::Short;
        let (queries, meta) = self
            .read_or_fail(r.min_query_index, r.max_query_time, kind, |s, set| {
                set.table(Table::PreparedQueries);
                let found = s.prepared_query(id).filter(|q| q.id == id);
                match found {
                    Some(q) => {
                        let (queries, index) = listed(s, std::iter::once(q));
                        (Ok(queries), index)
                    }
                    None => (Err(not_found()), 0),
                }
            })
            .await?;
        queries_reply(Method::PreparedQueryGet, queries, &meta).await
    }

    /// `run` on the query `QueryIDOrName` names, with `Index` 1. The regexp of a template is
    /// compiled as long work, and a large query is copied so (rulings M5-Q40, M5-Q69, M6-Q20).
    async fn read_resolved<T>(
        &self,
        r: &PreparedQueryExecuteRequest,
        mut run: impl FnMut(&Data, PreparedQuery) -> T,
    ) -> Result<(T, QueryMeta), ErrorReply> {
        let name = name_checked(&r.query_id_or_name)?;
        // One written just now may still be read as short work: that does no harm.
        let snapshot = self.reader().snapshot();
        let long = snapshot
            .query_for(name)
            .is_some_and(|(q, by_regexp)| by_regexp || is_large(&q.service));
        drop(snapshot);
        let (answer, meta) = self
            .read_until(0, r.max_query_time, long, |s, _| {
                // http-api.md §7.2; ruling: M4c-Q134.
                (resolved(s, name).map(|q| run(s, q)), 1, false)
            })
            .await;
        Ok((answer?, meta))
    }

    /// The instances of the query `QueryIDOrName` names (`http-api.md` §7.2, ruling M4c-Q136),
    /// with `Index` 1.
    pub(super) async fn query_execute(&self, r: &PreparedQueryExecuteRequest) -> Reply {
        let (q, meta) = self.read_resolved(r, |_, q| q).await?;
        let (query, dns, rng) = (q.service, q.dns, &*self.0.rng);
        let name = query.service.clone();
        // Of the state as it is once there is a permit: a snapshot kept until then would keep all
        // that is overwritten meanwhile.
        let rows = || {
            let found = instances(&self.reader().snapshot(), &query, r, rng);
            (!found.is_empty()).then_some(found)
        };
        let encoded = |rows| {
            let method = Method::PreparedQueryExecute;
            encode_instances(method, rows, Instance::fits, check_service_node, |nodes| {
                let reply = PreparedQueryExecuteResponse {
                    service: name,
                    nodes,
                    dns,
                    // http-api.md §7.2: missing failover datacenters are skipped.
                    datacenter: self.0.config.datacenter.clone(),
                    ..PreparedQueryExecuteResponse::default()
                };
                reply.with_meta(&meta)
            })
        };
        // As in `read_list`: many wait for no permit of their own.
        if is_long(&self.reader().snapshot(), &query, r) {
            return offload(true, || encoded(rows())).await;
        }
        let few = rows();
        offload(Instance::are_large(few.as_deref()), || encoded(few)).await
    }

    /// The query `QueryIDOrName` names, a template expanded for it (`http-api.md` §7.2), with
    /// `Index` 1.
    pub(super) async fn query_explain(&self, r: &PreparedQueryExecuteRequest) -> Reply {
        let (query, meta) = self.read_resolved(r, |_, q| q).await?;
        let reply = PreparedQueryExplainResponse {
            query,
            ..PreparedQueryExplainResponse::default()
        };
        encode(Method::PreparedQueryExplain, reply.with_meta(&meta)).await
    }
}

#[cfg(test)]
mod tests {
    use unsu_structs::QueryFailoverTarget;

    use super::super::MANY;
    use super::*;
    use crate::offload::LARGE;

    fn svc(tags: &[&str]) -> NodeService {
        NodeService {
            tags: Some(tags.iter().map(|t| (*t).to_owned()).collect()),
            ..NodeService::default()
        }
    }

    fn check(id: &str, status: &str) -> HealthCheck {
        HealthCheck {
            check_id: id.into(),
            status: status.into(),
            ..HealthCheck::default()
        }
    }

    // req: PQ-001
    #[test]
    fn tags_and_health_follow_http_api_7_2() {
        let want = |t: &[&str]| t.iter().map(|t| (*t).to_owned()).collect::<Vec<_>>();
        let tags = want(&["a", "!b"]);
        let tags = WantedTags::new(&tags);
        assert!(tags.matches(&svc(&["a"])) && tags.matches(&svc(&["a", "c", "a"])));
        assert!(!tags.matches(&svc(&["a", "b"])));
        assert!(!tags.matches(&svc(&["c"])) && !tags.matches(&svc(&[])));
        assert!(WantedTags::default().matches(&svc(&[])));

        let mut q = ServiceQuery::default();
        let none = HashSet::new();
        let (warn, crit) = (check("W", "warning"), check("c", "critical"));
        assert!(healthy(&q, &none, &warn) && !healthy(&q, &none, &crit));
        q.only_passing = true;
        assert!(!healthy(&q, &none, &warn));
        assert!(healthy(&q, &none, &check("p", "passing")));
        // server.md §5.6: `w` is the check `W`, and `C` is `c`.
        q.ignore_check_i_ds = Some(want(&["w", "C"]));
        let ignored = ignored(&q);
        assert!(healthy(&q, &ignored, &warn) && healthy(&q, &ignored, &crit));
    }

    // req: PQ-001, ARC-6
    #[test]
    fn repeated_tags_and_check_ids_count_once() {
        // 65 536 copies of one string answer like one.
        let many = |t: &str| vec![t.to_owned(); 1 << 16];
        let (a, not_b, w) = (many("a"), many("!b"), many("w"));
        assert_eq!(WantedTags::new(&a).present, HashSet::from(["a"]));
        assert_eq!(WantedTags::new(&not_b).absent, HashSet::from(["b"]));
        let q = ServiceQuery {
            only_passing: true,
            ignore_check_i_ds: Some(w),
            ..ServiceQuery::default()
        };
        assert_eq!(ignored(&q).len(), 1);
        assert!(WantedTags::new(&a).matches(&svc(&["a"])));
        assert!(!WantedTags::new(&not_b).matches(&svc(&["b"])));
        assert!(healthy(&q, &ignored(&q), &check("w", "warning")));

        // Many distinct wanted and absent tags against many service tags.
        let mut want: Vec<String> = (0..4096).map(|i| format!("t{i}")).collect();
        let have: Vec<&str> = want.iter().map(String::as_str).collect();
        let service = svc(&have);
        want.extend((0..4096).map(|i| format!("!x{i}")));
        assert!(WantedTags::new(&want).matches(&service));
        want.push("!t4095".into());
        assert!(!WantedTags::new(&want).matches(&service));
        assert!(!WantedTags::new(&["T0".to_owned()]).matches(&service));
    }

    fn with_tags(n: usize) -> ServiceQuery {
        ServiceQuery {
            service: "web".into(),
            tags: Some((0..n).map(|i| format!("!t{i}")).collect()),
            ..ServiceQuery::default()
        }
    }

    // req: PQ-001, ARC-3
    #[test]
    fn a_query_with_many_values_is_large() {
        // ruling: M6-Q20
        let list = |n: usize| Some(vec!["x".to_owned(); n]);
        let map = |n: usize| Some((0..n).map(|i| (i.to_string(), String::new())).collect());
        let of = |fill: &dyn Fn(&mut ServiceQuery)| {
            let mut q = ServiceQuery::default();
            fill(&mut q);
            q
        };
        for (n, large) in [(MANY - 1, false), (MANY, true)] {
            for q in [
                of(&|q| q.tags = list(n)),
                of(&|q| q.ignore_check_i_ds = list(n)),
                of(&|q| q.failover.datacenters = list(n)),
                of(&|q| q.failover.targets = Some(vec![QueryFailoverTarget::default(); n])),
                of(&|q| q.node_meta = map(n)),
                of(&|q| q.service_meta = map(n)),
                of(&|q| (q.tags, q.node_meta) = (list(n - 500), map(500))),
            ] {
                assert_eq!(is_large(&q), large, "{n}");
                let r = PreparedQueryExecuteRequest::default();
                assert_eq!(is_long(&unsu_state::Store::new().snapshot(), &q, &r), large);
            }
        }
        // Few values, but long ones.
        for (len, large) in [(LARGE, false), (LARGE + 1, true)] {
            let text = || "x".repeat(len);
            for q in [
                of(&|q| q.service = text()),
                of(&|q| q.near = text()),
                of(&|q| q.peer = text()),
                of(&|q| q.sameness_group = text()),
                of(&|q| q.tags = Some(vec![text()])),
                of(&|q| {
                    q.failover.targets = Some(vec![QueryFailoverTarget {
                        datacenter: text(),
                        ..QueryFailoverTarget::default()
                    }]);
                }),
                of(&|q| {
                    q.failover.targets = Some(vec![QueryFailoverTarget {
                        peer: text(),
                        ..QueryFailoverTarget::default()
                    }]);
                }),
                of(&|q| q.service_meta = Some([(text(), String::new())].into())),
                of(&|q| q.node_meta = Some([(String::new(), text())].into())),
            ] {
                assert_eq!(is_large(&q), large, "{len}");
            }
        }
    }

    // req: PQ-001, ARC-3
    #[test]
    fn a_large_query_or_a_regexp_is_long_work() {
        use std::time::Duration;

        use unsu_structs::QueryTemplateOptions;

        use crate::offload::all_permits;
        use crate::support::{Cluster, Opts, addr, enc, rpc, sim};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let of = |service: &str| ServiceQuery {
                service: service.into(),
                ..ServiceQuery::default()
            };
            for (name, r#type, regexp, large) in [
                ("a-static", "", "", None),
                ("b-", "name_prefix_match", "", None),
                ("a-", "name_prefix_match", "^a-(.*)$", None),
                ("large", "", "", Some(with_tags(MANY))),
                ("c-", "name_prefix_match", "", Some(with_tags(MANY))),
            ] {
                let query = PreparedQuery {
                    name: name.into(),
                    template: QueryTemplateOptions {
                        r#type: r#type.into(),
                        regexp: regexp.into(),
                        ..QueryTemplateOptions::default()
                    },
                    service: large.unwrap_or_else(|| of("web")),
                    ..PreparedQuery::default()
                };
                let request = enc(&PreparedQueryRequest {
                    op: "create".into(),
                    query: Some(Box::new(query)),
                    ..PreparedQueryRequest::default()
                });
                rpc(&addr(1), Method::PreparedQueryApply.name(), &request).await?;
            }
            let held = all_permits().await;
            let call = async |method: Method, name: &str| {
                let request = enc(&PreparedQueryExecuteRequest {
                    query_id_or_name: name.into(),
                    ..PreparedQueryExecuteRequest::default()
                });
                let at = addr(1);
                let call = rpc(&at, method.name(), &request);
                let done = tokio::time::timeout(Duration::from_secs(2), call).await;
                done.map(|r| r.unwrap()).is_err()
            };
            // ruling: M5-Q40, M5-Q69
            for method in [Method::PreparedQueryExecute, Method::PreparedQueryExplain] {
                for (name, waits) in [
                    ("a-static", false),
                    ("b-x", false),
                    ("a-x", true),
                    ("large", true),
                    ("c-x", true),
                ] {
                    assert_eq!(call(method, name).await, waits, "{} {name}", method.name());
                }
            }
            drop(held);
            assert!(!call(Method::PreparedQueryExplain, "a-x").await);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: PQ-001, ARC-3
    #[test]
    fn many_nodes_are_searched_for_an_address_under_a_permit() {
        use std::time::Duration;

        use unsu_structs::{QuerySource, RegisterRequest};

        use crate::offload::all_permits;
        use crate::support::{Cluster, Opts, addr, enc, rpc, sim};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            for (name, near) in [("ip", "_ip"), ("node", "n1")] {
                let mut query = PreparedQuery {
                    name: name.into(),
                    ..PreparedQuery::default()
                };
                query.service.service = "web".into();
                query.service.near = near.into();
                let request = enc(&PreparedQueryRequest {
                    op: "create".into(),
                    query: Some(Box::new(query)),
                    ..PreparedQueryRequest::default()
                });
                rpc(&addr(1), Method::PreparedQueryApply.name(), &request).await?;
            }
            let waits = async |name: &str, source: &str| {
                let request = enc(&PreparedQueryExecuteRequest {
                    query_id_or_name: name.into(),
                    source: QuerySource {
                        node: source.into(),
                        ip: "10.0.0.1".into(),
                        ..QuerySource::default()
                    },
                    ..PreparedQueryExecuteRequest::default()
                });
                let at = addr(1);
                let call = rpc(&at, Method::PreparedQueryExecute.name(), &request);
                let done = tokio::time::timeout(Duration::from_secs(2), call).await;
                done.map(|r| r.unwrap()).is_err()
            };
            let held = all_permits().await;
            assert!(!waits("ip", "").await);
            drop(held);
            for i in 0..MANY {
                let request = enc(&RegisterRequest {
                    node: format!("n{i}"),
                    address: "10.0.0.2".into(),
                    ..RegisterRequest::default()
                });
                rpc(&addr(1), Method::CatalogRegister.name(), &request).await?;
            }
            let held = all_permits().await;
            // No other source needs the scan.
            for (name, source, want) in [("ip", "", true), ("ip", "n1", false), ("node", "", false)]
            {
                assert_eq!(waits(name, source).await, want, "{name} {source:?}");
            }
            drop(held);
            assert!(!waits("ip", "").await);
            Ok(())
        });
        sim.run().unwrap();
    }
}
