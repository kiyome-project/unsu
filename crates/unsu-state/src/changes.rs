//! What a write changes in the objects a snapshot saves (ruling M4d-Q99).

use std::sync::Arc;

use imbl::OrdMap;
use imbl::ordmap::DiffItem;
use unsu_structs::{
    AutopilotConfig, Coordinate, DirEntry, HealthCheck, Node, NodeService, PreparedQuery, Session,
    SystemMetadataEntry,
};

use crate::data::Data;

/// A stored object that a snapshot saves as one record.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Object<'a> {
    /// A node, without what is on it.
    Node(&'a Node),
    /// A service, whose record repeats its node.
    Service {
        /// The node it is on.
        node: &'a Node,
        /// The service.
        service: &'a NodeService,
    },
    /// A check, whose record repeats its node.
    Check {
        /// The node it is on.
        node: &'a Node,
        /// The check.
        check: &'a HealthCheck,
    },
    /// A KV entry.
    Kv(&'a DirEntry),
    /// A KV tombstone.
    Tombstone(&'a DirEntry),
    /// A coordinate.
    Coordinate(&'a Coordinate),
    /// A session.
    Session(&'a Session),
    /// A prepared query.
    Query(&'a PreparedQuery),
    /// A system metadata entry.
    Metadata(&'a SystemMetadataEntry),
    /// The autopilot configuration.
    Autopilot(&'a AutopilotConfig),
}

/// A node that was updated: the records of what is on it, which repeat it, change with it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NodeChange<'a> {
    /// The node before.
    pub old: &'a Node,
    /// The node after.
    pub new: &'a Node,
    /// How many of its services and checks are equal before and after; [`Changes`] does not
    /// list them.
    pub unchanged: u64,
}

/// The objects that differ between two states.
#[derive(Debug, Default, PartialEq)]
pub struct Changes<'a> {
    /// The objects as they were before, of a delete or an update.
    pub removed: Vec<Object<'a>>,
    /// The objects as they are after, of an insert or an update.
    pub added: Vec<Object<'a>>,
    /// The updated nodes, which are in both lists too.
    pub nodes: Vec<NodeChange<'a>>,
    /// Whether a node, service or check has a key that none had before. What else is created is not
    /// told: a registration that ends a session can leave a tombstone (ruling M4d-Q100).
    pub creates: bool,
}

impl<'a> Changes<'a> {
    /// Lists what differs between one table of two states, each given with its [`Data`], from
    /// which `object` takes the node of a service or check; true if a key is new.
    fn table<K: Ord, V>(
        &mut self,
        (before, old): (&'a Data, &'a OrdMap<K, Arc<V>>),
        (after, new): (&'a Data, &'a OrdMap<K, Arc<V>>),
        object: impl Fn(&'a Data, &'a K, &'a V) -> Option<Object<'a>>,
    ) -> bool
    where
        Arc<V>: PartialEq,
    {
        let mut creates = false;
        for item in old.diff(new) {
            let (old, new) = match item {
                DiffItem::Add(k, v) => (None, Some((k, v))),
                DiffItem::Remove(k, v) => (Some((k, v)), None),
                DiffItem::Update { old, new } => (Some(old), Some(new)),
            };
            creates |= old.is_none();
            self.removed
                .extend(old.and_then(|(k, v)| object(before, k, v)));
            self.added
                .extend(new.and_then(|(k, v)| object(after, k, v)));
        }
        creates
    }
}

/// What differs from `before` in `after`, a state that writes made of it. Subtrees that the two
/// share are skipped, so the cost follows the changes and not the state.
#[must_use]
pub fn changes<'a>(before: &'a Data, after: &'a Data) -> Changes<'a> {
    // Destructured so that a new field cannot be left out by accident.
    let Data {
        nodes,
        nodes_by_id: _,
        services,
        services_by_name: _,
        checks,
        checks_by_service: _,
        checks_by_status: _,
        kvs,
        kvs_by_session: _,
        tombstones,
        lock_delays: _,
        sessions,
        sessions_by_node: _,
        sessions_by_check: _,
        coordinates,
        queries,
        queries_by_name: _,
        queries_by_session: _,
        metadata,
        autopilot,
        // `restore::index_changes` compares them.
        index_entries: _,
        other_index,
        opaque,
    } = before;
    debug_assert!(
        *other_index == after.other_index && *opaque == after.opaque,
        "only a restore changes what unsu does not model"
    );
    let mut c = Changes::default();
    let node = c.table((before, nodes), (after, &after.nodes), |_, _, n| {
        Some(Object::Node(n))
    });
    let service = c.table((before, services), (after, &after.services), |d, k, s| {
        Some(Object::Service {
            node: d.nodes.get(&k.0)?,
            service: s,
        })
    });
    let check = c.table((before, checks), (after, &after.checks), |d, k, c| {
        Some(Object::Check {
            node: d.nodes.get(&k.0)?,
            check: c,
        })
    });
    c.creates = node || service || check;
    c.table((before, kvs), (after, &after.kvs), |_, _, e| {
        Some(Object::Kv(e))
    });
    c.table(
        (before, tombstones),
        (after, &after.tombstones),
        |_, _, t| Some(Object::Tombstone(t)),
    );
    c.table(
        (before, coordinates),
        (after, &after.coordinates),
        |_, _, c| Some(Object::Coordinate(c)),
    );
    c.table((before, sessions), (after, &after.sessions), |_, _, s| {
        Some(Object::Session(s))
    });
    c.table((before, queries), (after, &after.queries), |_, _, q| {
        Some(Object::Query(q))
    });
    c.table((before, metadata), (after, &after.metadata), |_, _, e| {
        Some(Object::Metadata(e))
    });
    if *autopilot != after.autopilot {
        c.removed
            .extend(autopilot.as_deref().map(Object::Autopilot));
        c.added
            .extend(after.autopilot.as_deref().map(Object::Autopilot));
    }
    for item in nodes.diff(&after.nodes) {
        if let DiffItem::Update {
            old: (_, old),
            new: (_, new),
        } = item
        {
            // The cost grows with the services and checks on the node, which are walked and not
            // encoded.
            let here =
                after.node_services(&new.node).count() + after.node_checks(&new.node).count();
            let written = c.added.iter().filter(|o| match o {
                Object::Service { node, .. } | Object::Check { node, .. } => {
                    std::ptr::eq(*node, Arc::as_ptr(new))
                }
                _ => false,
            });
            let unchanged = here.saturating_sub(written.count());
            c.nodes.push(NodeChange {
                old,
                new,
                unchanged: u64::try_from(unchanged).unwrap_or(u64::MAX),
            });
        }
    }
    c
}

#[cfg(test)]
mod tests {
    use unsu_structs::CoordinateCoordinate;
    use unsu_structs::go::Opaque;

    use super::*;

    fn node(name: &str, address: &str) -> Node {
        Node {
            node: name.into(),
            address: address.into(),
            ..Node::default()
        }
    }

    fn check(node: &str, id: &str, output: &str) -> HealthCheck {
        HealthCheck {
            node: node.into(),
            check_id: id.into(),
            output: output.into(),
            ..HealthCheck::default()
        }
    }

    fn service(id: &str, port: i64) -> NodeService {
        NodeService {
            id: id.into(),
            service: "web".into(),
            port,
            ..NodeService::default()
        }
    }

    fn put_node(d: &mut Data, n: Node) {
        d.put_node(crate::node_key(&n.node), String::new(), Arc::new(n));
    }

    fn put_check(d: &mut Data, c: HealthCheck) {
        let k = crate::catalog::key(&c.node, &c.check_id);
        d.put_check(k, Arc::new(c));
    }

    fn put_service(d: &mut Data, node: &str, s: NodeService) {
        d.put_service(crate::catalog::key(node, &s.id), Arc::new(s));
    }

    /// `(removed, added, creates)` of the step from `before` to `after`, which changes no node.
    fn lists<'a>(before: &'a Data, after: &'a Data) -> (Vec<Object<'a>>, Vec<Object<'a>>, bool) {
        let c = changes(before, after);
        assert_eq!(c.nodes, []);
        (c.removed, c.added, c.creates)
    }

    // req: SNAP-001, ARC-6
    #[test]
    #[allow(clippy::too_many_lines, reason = "one row per variant")]
    fn changes_name_what_moved() {
        type Put = fn(&mut Data, &str);
        type Take = fn(&mut Data);
        /// The one object of its kind on a state.
        type Get = for<'a> fn(&'a Data) -> Option<Object<'a>>;
        let rows: [(Put, Take, Get); 9] = [
            (
                |d, v| put_service(d, "N1", service("web", i64::from(v == "b"))),
                |d| _ = d.services.remove(&crate::catalog::key("n1", "web")),
                |d| {
                    let service = d.services.values().next()?;
                    let node = d.node("n1")?;
                    Some(Object::Service { node, service })
                },
            ),
            (
                |d, v| put_check(d, check("N1", "c", v)),
                |d| _ = d.checks.remove(&crate::catalog::key("n1", "c")),
                |d| {
                    let check = d.checks.values().next()?;
                    let node = d.node("n1")?;
                    Some(Object::Check { node, check })
                },
            ),
            (
                |d, v| {
                    d.put_kv(Arc::new(DirEntry {
                        key: "k".into(),
                        session: v.into(),
                        ..DirEntry::default()
                    }));
                },
                |d| _ = d.kvs.remove("k"),
                |d| d.kvs.values().next().map(|e| Object::Kv(e)),
            ),
            (
                |d, v| {
                    let t = DirEntry {
                        session: v.into(),
                        ..DirEntry::default()
                    };
                    d.tombstones.insert("k".into(), Arc::new(t));
                },
                |d| _ = d.tombstones.remove("k"),
                |d| d.tombstones.values().next().map(|e| Object::Tombstone(e)),
            ),
            (
                |d, v| {
                    let c = Coordinate {
                        node: "n1".into(),
                        coord: Some(Box::new(CoordinateCoordinate {
                            height: if v == "b" { 1.0 } else { 0.5 },
                            ..CoordinateCoordinate::default()
                        })),
                        ..Coordinate::default()
                    };
                    let k = crate::catalog::exact_key("n1", "");
                    d.coordinates.insert(k, Arc::new(c));
                },
                |d| _ = d.coordinates.remove(&crate::catalog::exact_key("n1", "")),
                |d| d.coordinates.values().next().map(|c| Object::Coordinate(c)),
            ),
            (
                |d, v| {
                    d.put_session(Arc::new(Session {
                        id: "s".into(),
                        name: v.into(),
                        ..Session::default()
                    }));
                },
                |d| _ = d.sessions.remove("s"),
                |d| d.sessions.values().next().map(|s| Object::Session(s)),
            ),
            (
                |d, v| {
                    d.put_query(Arc::new(PreparedQuery {
                        id: "q".into(),
                        name: v.into(),
                        ..PreparedQuery::default()
                    }));
                },
                |d| _ = d.queries.remove("q"),
                |d| d.queries.values().next().map(|q| Object::Query(q)),
            ),
            (
                |d, v| {
                    let e = SystemMetadataEntry {
                        value: v.into(),
                        ..SystemMetadataEntry::default()
                    };
                    d.metadata.insert("m".into(), Arc::new(e));
                },
                |d| _ = d.metadata.remove("m"),
                |d| d.metadata.values().next().map(|e| Object::Metadata(e)),
            ),
            (
                |d, v| {
                    d.autopilot = Some(Arc::new(AutopilotConfig {
                        redundancy_zone_tag: v.into(),
                        ..AutopilotConfig::default()
                    }));
                },
                |d| d.autopilot = None,
                |d| d.autopilot.as_deref().map(Object::Autopilot),
            ),
        ];
        let mut empty = Data::default();
        put_node(&mut empty, node("n1", "a"));
        for (i, (put, take, get)) in rows.into_iter().enumerate() {
            let mut one = empty.clone();
            put(&mut one, "a");
            let mut other = one.clone();
            put(&mut other, "b");
            let mut gone = other.clone();
            take(&mut gone);
            let (a, b) = (get(&one).unwrap(), get(&other).unwrap());
            assert_ne!(a, b, "row {i}");
            // ruling: M4d-Q100: of these a service and a check count as created.
            assert_eq!(lists(&empty, &one), (vec![], vec![a], i < 2), "add {i}");
            assert_eq!(lists(&one, &other), (vec![a], vec![b], false), "update {i}");
            assert_eq!(lists(&other, &gone), (vec![b], vec![], false), "delete {i}");
            assert_eq!(changes(&one, &one.clone()), Changes::default(), "none {i}");
        }

        // A node, with what is on it.
        let (old, new) = (node("n1", "a"), node("N1", "b"));
        let mut before = Data::default();
        assert_eq!(
            lists(&before, &empty),
            (vec![], vec![Object::Node(&old)], true)
        );
        assert_eq!(
            lists(&empty, &before),
            (vec![Object::Node(&old)], vec![], false)
        );
        put_node(&mut before, old.clone());
        // Another node's things count for nothing.
        put_node(&mut before, node("n2", "c"));
        put_check(&mut before, check("n2", "c1", "a"));
        for id in ["c1", "c2", "c3"] {
            put_check(&mut before, check("n1", id, "a"));
        }
        let mut after = before.clone();
        put_node(&mut after, new.clone());
        put_check(&mut after, check("n1", "c2", "b"));
        let (a, b) = (check("n1", "c2", "a"), check("n1", "c2", "b"));
        let on = |node, check| Object::Check { node, check };
        assert_eq!(
            changes(&before, &after),
            Changes {
                removed: vec![Object::Node(&old), on(&old, &a)],
                added: vec![Object::Node(&new), on(&new, &b)],
                nodes: vec![NodeChange {
                    old: &old,
                    new: &new,
                    unchanged: 2,
                }],
                creates: false,
            }
        );
        // A service counts as a check does, and one that comes with the update does not.
        put_service(&mut before, "n1", service("web", 1));
        let mut after = before.clone();
        put_node(&mut after, new.clone());
        put_check(&mut after, check("n1", "c4", "a"));
        let c = changes(&before, &after);
        assert_eq!(c.nodes[0].unchanged, 4);
        assert!(c.creates);
    }

    // req: SNAP-001, ARC-6
    #[test]
    fn one_kv_write_changes_two_objects() {
        let entry = |i: u32, flags| DirEntry {
            key: format!("k/{i:05}"),
            flags,
            ..DirEntry::default()
        };
        let mut before = Data::default();
        for i in 0..10_000 {
            before.put_kv(Arc::new(entry(i, 0)));
        }
        let mut after = before.clone();
        after.put_kv(Arc::new(entry(5000, 1)));
        assert_eq!(
            lists(&before, &after),
            (
                vec![Object::Kv(&entry(5000, 0))],
                vec![Object::Kv(&entry(5000, 1))],
                false
            )
        );
    }

    // req: SNAP-001, ARC-6
    #[test]
    fn a_shared_service_with_a_nan_is_unchanged() {
        // `Arc<T>` compares by pointer first only for `T: Eq`: the types that can be large.
        fn is_eq<T: Eq>() {}
        is_eq::<Node>();
        is_eq::<NodeService>();
        is_eq::<HealthCheck>();
        is_eq::<DirEntry>();
        is_eq::<Session>();
        is_eq::<PreparedQuery>();
        is_eq::<SystemMetadataEntry>();

        let mut before = Data::default();
        put_node(&mut before, node("n1", "a"));
        let mut nan = service("web", 1);
        nan.ai = Opaque::F64(f64::NAN);
        put_service(&mut before, "n1", nan);
        // The sibling's write copies the leaf that holds both.
        let mut after = before.clone();
        put_service(&mut after, "n1", service("web2", 1));
        let (removed, added, creates) = lists(&before, &after);
        assert_eq!(removed, []);
        assert_eq!(
            added,
            [Object::Service {
                node: &node("n1", "a"),
                service: &service("web2", 1),
            }]
        );
        assert!(creates);
    }
}
