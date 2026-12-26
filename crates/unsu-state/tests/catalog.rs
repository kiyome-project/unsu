//! Catalog tables: Consul's register and deregister semantics, the reported
//! index per route and the secondary indexes (`http-api.md` §3.4.2, §4.3, §4.4).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::unnecessary_wraps
)] // test-only

use std::collections::BTreeSet;
use std::future::Future;
use std::path::Path;

use indexmap::IndexMap;
use kiyome_state::WatchSet;
use proptest::prelude::*;
use serde_json::Value;
use unsu_state::{
    Data, IndexKey, KvRead, Restore, Snapshot, StateError, Store, Table, TableIndexFor, WatchKey,
    Write, fold, folds_equal, index_records, node_key, write,
};
use unsu_structs::go::Bytes;
use unsu_structs::{
    Coordinate, DeregisterRequest, DirEntry, HealthCheck, IndexEntry, KVSRequest, Locality, Node,
    NodeService, PreparedQuery, PreparedQueryRequest, RegisterRequest, ServiceQuery, Session,
    SessionRequest, TxnCheckOp, TxnError, TxnNodeOp, TxnOp, TxnRequest, TxnResult, TxnServiceOp,
};

// IDs of nodes.
const OLD: &str = "00000000-0000-4000-8000-000000000001";
const NEW: &str = "00000000-0000-4000-8000-000000000002";
const ID_1: &str = "00000000-0000-4000-8000-000000000003";
const ID_2: &str = "00000000-0000-4000-8000-000000000004";

fn root() -> &'static Path {
    Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
}

/// Applies `f` in one write at `index` and commits it.
fn apply(
    store: &mut Store,
    index: u64,
    f: impl FnOnce(&mut Write<'_>) -> Result<(), StateError>,
) -> Result<Snapshot, StateError> {
    let mut w = write(store, index).unwrap();
    f(&mut w)?;
    Ok(w.commit())
}

fn register(store: &mut Store, index: u64, req: &RegisterRequest) -> Snapshot {
    apply(store, index, |w| w.ensure_registration(req)).unwrap()
}

fn map(pairs: &[(&str, &str)]) -> Option<IndexMap<String, String>> {
    Some(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
    )
}

fn service(id: &str, name: &str, tags: &[&str]) -> Option<Box<NodeService>> {
    Some(Box::new(NodeService {
        id: id.into(),
        service: name.into(),
        tags: Some(tags.iter().map(|t| (*t).to_owned()).collect()),
        port: 8080,
        ..NodeService::default()
    }))
}

fn check(id: &str, service_id: &str, status: &str) -> HealthCheck {
    HealthCheck {
        check_id: id.into(),
        name: id.into(),
        service_id: service_id.into(),
        status: status.into(),
        ..HealthCheck::default()
    }
}

fn node_req(node: &str) -> RegisterRequest {
    RegisterRequest {
        node: node.into(),
        address: "192.0.2.51".into(),
        ..RegisterRequest::default()
    }
}

fn ids<'a, T: 'a>(
    items: impl Iterator<Item = &'a std::sync::Arc<T>>,
    f: fn(&T) -> &str,
) -> Vec<String> {
    items.map(|i| f(i).to_owned()).collect()
}

// req: CAT-001, STS-2
#[test]
fn register_node_service_and_check() {
    let mut store = Store::new();
    let req = RegisterRequest {
        id: "0000a1b2-0000-4000-8000-000000000000".into(),
        datacenter: "unsu-ref".into(),
        node_meta: map(&[("rack", "r1")]),
        tagged_addresses: map(&[("lan", "192.0.2.51")]),
        locality: Some(Box::new(Locality {
            region: "r1".into(),
            zone: "z1".into(),
        })),
        peer_name: "peer1".into(),
        service: service("web1", "web", &["v1", "primary"]),
        check: Some(Box::new(check("web1-check", "web1", "passing"))),
        checks: Some(vec![check("disk", "", "warning")]),
        ..node_req("ext-1")
    };
    let snap = register(&mut store, 7, &req);

    let node = snap.node("ext-1").unwrap();
    assert_eq!(node.address, "192.0.2.51");
    assert_eq!(node.id, "0000a1b2-0000-4000-8000-000000000000");
    assert_eq!(node.datacenter, "unsu-ref");
    assert_eq!(node.meta, map(&[("rack", "r1")]));
    assert_eq!(node.tagged_addresses, req.tagged_addresses);
    assert_eq!(node.locality, req.locality);
    assert_eq!(node.peer_name, "peer1");
    assert_eq!((node.create_index, node.modify_index), (7, 7));
    assert_eq!(ids(snap.nodes(), |n| &n.node), ["ext-1"]);

    let (n, s) = snap.service_nodes("web").next().unwrap();
    assert_eq!((n.node.as_str(), s.id.as_str()), ("ext-1", "web1"));
    assert_eq!((s.create_index, s.modify_index), (7, 7));
    assert_eq!(ids(snap.node_services("ext-1"), |s| &s.id), ["web1"]);
    let services = snap.services();
    assert_eq!(services.len(), 1);
    assert_eq!(services["web"], ["v1", "primary"]);

    // The bound check carries the service's name and tags; the node check none.
    let checks: Vec<_> = snap.node_checks("ext-1").collect();
    assert_eq!(
        ids(checks.iter().copied(), |c| &c.check_id),
        ["disk", "web1-check"]
    );
    let bound = checks[1];
    assert_eq!(bound.node, "ext-1");
    assert_eq!(bound.service_name, "web");
    assert_eq!(
        bound.service_tags,
        Some(vec!["v1".into(), "primary".into()])
    );
    assert_eq!((bound.create_index, bound.modify_index), (7, 7));
    assert_eq!(checks[0].service_name, "");
    assert_eq!(
        ids(snap.service_checks("web"), |c| &c.check_id),
        ["web1-check"]
    );
    assert_eq!(
        ids(snap.checks_in_state("passing"), |c| &c.check_id),
        ["web1-check"]
    );
    assert_eq!(
        ids(snap.checks_in_state("warning"), |c| &c.check_id),
        ["disk"]
    );
    assert_eq!(snap.checks_in_state("any").count(), 2);
    assert_eq!(snap.checks_in_state("bogus").count(), 0);

    for t in [Table::Nodes, Table::Services, Table::Checks] {
        assert_eq!(snap.table_index(t), 7, "{t:?}");
    }
    assert_eq!(snap.table_index_for(&[Table::Kvs, Table::Sessions]), 0);
    assert_eq!(snap.index_entry(&IndexKey::Node("ext-1".into())), 7);
    assert_eq!(snap.service_index("web"), 7);
    assert_eq!(snap.index_entry(&IndexKey::ServiceKind), 7);
    // A name without instances reports the service kind entry.
    assert_eq!(snap.service_index("nope"), 7);

    // Tags of several instances: first-seen order, each once (catalog.json `services`).
    let other = RegisterRequest {
        service: service("web2", "web", &["v2", "v1"]),
        ..node_req("ext-2")
    };
    let snap = register(&mut store, 8, &other);
    assert_eq!(snap.services()["web"], ["v1", "primary", "v2"]);
    // A second instance of a name moves the name's entry, not the kind's names.
    assert_eq!(snap.service_index("web"), 8);
    assert_eq!(snap.index_entry(&IndexKey::KindServiceNames), 7);

    // The same registration again changes nothing: no index moves.
    let again = register(&mut store, 9, &req);
    assert_eq!(
        again.table_index_for(&[Table::Nodes, Table::Services, Table::Checks]),
        8
    );
    assert_eq!(again.node("ext-1").unwrap().modify_index, 7);
}

// req: CAT-001
#[test]
fn a_check_keeps_its_spelling_of_the_node() {
    // http-api.md §9.24; an older log can hold a check of another node, which stays the request's.
    for (sent, want) in [("CASE1", "CASE1"), ("", "case1"), ("other", "case1")] {
        let mut c = check("c", "", "passing");
        c.node = sent.into();
        let req = RegisterRequest {
            check: Some(Box::new(c)),
            ..node_req("case1")
        };
        let snap = register(&mut Store::new(), 7, &req);
        let nodes = ids(snap.node_checks("case1"), |c| &c.node);
        assert_eq!(nodes, [want], "{sent}");
    }
}

// req: CAT-001
#[test]
fn reregister_replaces_node_fields() {
    let mut store = Store::new();
    let first = RegisterRequest {
        id: "0000a1b2-0000-4000-8000-000000000000".into(),
        node_meta: map(&[("rack", "r1")]),
        tagged_addresses: map(&[("lan", "192.0.2.51"), ("wan", "198.51.100.51")]),
        service: service("web1", "web", &[]),
        ..node_req("ext-1")
    };
    register(&mut store, 1, &first);
    let second = RegisterRequest {
        service: service("api1", "api", &[]),
        ..node_req("ext-1")
    };
    let snap = register(&mut store, 2, &second);

    let node = snap.node("ext-1").unwrap();
    assert_eq!(node.id, "");
    assert_eq!(node.meta, None);
    assert_eq!(node.tagged_addresses, None);
    assert_eq!((node.create_index, node.modify_index), (1, 2));
    assert_eq!(
        ids(snap.node_services("ext-1"), |s| &s.id),
        ["api1", "web1"]
    );
    assert_eq!(snap.table_index(Table::Nodes), 2);

    // A service re-registered under its ID replaces the old one and moves
    // it to its new name.
    let renamed = RegisterRequest {
        service: service("api1", "api2", &["x"]),
        ..node_req("ext-1")
    };
    let snap = register(&mut store, 3, &renamed);
    assert_eq!(snap.service_nodes("api").count(), 0);
    let (_, s) = snap.service_nodes("api2").next().unwrap();
    assert_eq!((s.create_index, s.modify_index), (2, 3));
    assert_eq!(snap.table_index(Table::Nodes), 2);

    // An empty service ID takes the service name.
    let unnamed = RegisterRequest {
        service: service("", "db", &[]),
        ..node_req("ext-1")
    };
    let snap = register(&mut store, 4, &unnamed);
    assert_eq!(snap.service_nodes("db").next().unwrap().1.id, "db");

    // A check that names another service leaves the one it was bound to.
    let bind = |sid: &str| RegisterRequest {
        check: Some(Box::new(check("c1", sid, "passing"))),
        ..node_req("ext-1")
    };
    register(&mut store, 5, &bind("web1"));
    let snap = register(&mut store, 6, &bind("api1"));
    assert_eq!(snap.service_checks("web").count(), 0);
    assert_eq!(ids(snap.service_checks("api2"), |c| &c.check_id), ["c1"]);
}

// req: CAT-001
#[test]
fn skip_node_update_keeps_node() {
    let mut store = Store::new();
    let first = RegisterRequest {
        node_meta: map(&[("rack", "r1")]),
        ..node_req("ext-1")
    };
    register(&mut store, 1, &first);
    // The agent's sync: no address, only a service.
    let sync = RegisterRequest {
        node: "ext-1".into(),
        skip_node_update: true,
        service: service("web1", "web", &[]),
        ..RegisterRequest::default()
    };
    let snap = register(&mut store, 2, &sync);
    let node = snap.node("ext-1").unwrap();
    assert_eq!(node.address, "192.0.2.51");
    assert_eq!(node.meta, map(&[("rack", "r1")]));
    assert_eq!(node.modify_index, 1);
    assert_eq!(snap.table_index(Table::Nodes), 1);
    assert_eq!(snap.table_index(Table::Services), 2);

    // SkipNodeUpdate for a node that does not exist yet creates it.
    let new = RegisterRequest {
        skip_node_update: true,
        ..node_req("ext-2")
    };
    let snap = register(&mut store, 3, &new);
    assert_eq!(snap.node("ext-2").unwrap().create_index, 3);
}

// req: CAT-001
#[test]
fn check_for_unknown_service_is_rejected() {
    let mut store = Store::new();
    let req = RegisterRequest {
        check: Some(Box::new(check("c1", "nope", "passing"))),
        ..node_req("ext-1")
    };
    let err = apply(&mut store, 1, |w| w.ensure_registration(&req)).unwrap_err();
    assert_eq!(
        err.to_string(),
        r#"unknown service ID "nope" for check ID "c1""#
    );
    // Nothing of the failed registration was written.
    let mut w = write(&mut store, 1).unwrap();
    assert_eq!(w.ensure_registration(&req), Err(err));
    let snap = w.commit();
    assert!(snap.node("ext-1").is_none());
    assert_eq!(snap.table_index(Table::Nodes), 0);

    // A service on another node does not count.
    register(
        &mut store,
        2,
        &RegisterRequest {
            service: service("web1", "web", &[]),
            ..node_req("ext-2")
        },
    );
    let req = RegisterRequest {
        check: Some(Box::new(check("c1", "web1", "passing"))),
        ..node_req("ext-1")
    };
    let err = apply(&mut store, 3, |w| w.ensure_registration(&req)).unwrap_err();
    assert_eq!(
        err,
        StateError::UnknownServiceForCheck {
            service: "web1".into(),
            check: "c1".into()
        }
    );

    // The other recorded validation texts (http-api.md §3.7, §4.7).
    let cases = [
        (
            RegisterRequest {
                address: "192.0.2.53".into(),
                ..RegisterRequest::default()
            },
            "Must provide node",
        ),
        (
            RegisterRequest {
                node: "ext-3".into(),
                ..RegisterRequest::default()
            },
            "Must provide address if SkipNodeUpdate is not set",
        ),
        (
            RegisterRequest {
                service: service("s1", "", &[]),
                ..node_req("ext-3")
            },
            "Must provide service name (Service.Service) when service ID is provided",
        ),
    ];
    for (req, text) in cases {
        let err = apply(&mut store, 4, |w| w.ensure_registration(&req)).unwrap_err();
        assert_eq!(err.to_string(), text);
    }

    // The single writes check the same bindings.
    let mut w = write(&mut store, 4).unwrap();
    let orphan = HealthCheck {
        node: "nobody".into(),
        ..check("c", "", "passing")
    };
    assert_eq!(
        w.ensure_check(orphan).unwrap_err().to_string(),
        "Missing node registration"
    );
    let svc = *service("s", "s", &[]).unwrap();
    assert_eq!(
        w.ensure_service("nobody", svc).unwrap_err().to_string(),
        "Missing node registration"
    );
    let unnamed = unsu_structs::Node::default();
    assert_eq!(
        w.ensure_node(unnamed).unwrap_err().to_string(),
        "Must provide node"
    );
    let unbound = HealthCheck {
        node: "ext-2".into(),
        ..check("c", "nope", "passing")
    };
    assert!(matches!(
        w.ensure_check(unbound),
        Err(StateError::UnknownServiceForCheck { .. })
    ));
}

/// `n` checks of the service `big`.
fn big_checks(n: usize) -> Vec<HealthCheck> {
    let id = |i| format!("c{i:03}");
    (0..n).map(|i| check(&id(i), "big", "passing")).collect()
}

/// A store with a service `big`, whose name and tags count 1 MiB for each check that gets them:
/// 1 KiB of name, and 1024 tags of 999 bytes and 24 for the tag itself.
fn big_service() -> Store {
    let mut store = Store::new();
    let tag = "t".repeat(999);
    let req = RegisterRequest {
        service: service("big", &"n".repeat(1024), &vec![tag.as_str(); 1024]),
        ..node_req("n1")
    };
    register(&mut store, 1, &req);
    store
}

// M5-Q63.
// req: CAT-001
#[test]
fn one_registration_copies_64_mib_into_checks() {
    let mut store = big_service();
    let checks = |n| RegisterRequest {
        checks: Some(big_checks(n)),
        ..node_req("n1")
    };
    let before = store.reader().snapshot();
    // Not `unwrap_err`, which would print the state.
    let err = apply(&mut store, 2, |w| w.ensure_registration(&checks(65)))
        .err()
        .unwrap();
    assert_eq!(err, StateError::CheckCopiesTooLarge);
    assert_eq!(
        err.to_string(),
        "the checks would copy more than 67108864 bytes of service names and tags, register fewer \
         at once"
    );
    let after = store.reader().snapshot();
    assert!(**after == **before && after.index() == before.index());

    // Each entry has the whole limit, so the state can hold more, and a restore takes it.
    register(&mut store, 2, &checks(64));
    let last = RegisterRequest {
        check: big_checks(65).pop().map(Box::new),
        ..node_req("n1")
    };
    let snap = register(&mut store, 3, &last);
    assert_eq!(snap.node_checks("n1").count(), 65);
    // Not `assert_eq!`, which would print both.
    let same = **rebuilt(&snap).snapshot() == **snap;
    assert!(same);
}

/// Node checks: their IDs and statuses.
type Checks<'a> = &'a [(&'a str, &'a str)];

/// Registers node `name` with `id` at 192.0.2.51 and puts on it: the service `{name}-svc`,
/// the node checks `checks`, a coordinate, and the session `{name}-s` without
/// checks, which holds the key `{name}-key`.
fn full_node(store: &mut Store, index: u64, name: &str, id: &str, checks: Checks) {
    let svc = format!("{name}-svc");
    let session = format!("{name}-s");
    apply(store, index, |w| {
        w.ensure_registration(&RegisterRequest {
            id: id.into(),
            service: service(&svc, &svc, &[]),
            checks: Some(checks.iter().map(|(c, st)| check(c, "", st)).collect()),
            ..node_req(name)
        })?;
        w.session_apply(&SessionRequest {
            op: "create".into(),
            session: Session {
                id: session.clone(),
                node: name.into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        })?;
        assert!(w.kvs_apply(&KVSRequest {
            op: "lock".into(),
            dir_ent: DirEntry {
                key: format!("{name}-key"),
                session,
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        })?);
        w.coordinate_batch_update(&[Coordinate {
            node: name.into(),
            coord: Some(Box::default()),
            ..Coordinate::default()
        }]);
        Ok(())
    })
    .unwrap();
}

/// What [`full_node`] put on `name`: its services, checks, sessions, coordinates (0 or 1) and
/// the holder of its key.
#[derive(Debug, Clone, PartialEq, Default)]
struct OnNode {
    services: Vec<NodeService>,
    checks: Vec<HealthCheck>,
    sessions: Vec<Session>,
    coordinates: usize,
    holder: String,
}

fn on_node(snap: &Snapshot, name: &str) -> OnNode {
    OnNode {
        services: snap.node_services(name).map(|s| (**s).clone()).collect(),
        checks: snap.node_checks(name).map(|c| (**c).clone()).collect(),
        sessions: snap.node_sessions(name).map(|s| (**s).clone()).collect(),
        coordinates: usize::from(snap.coordinate(name, "").is_some()),
        holder: snap
            .kv_get(&format!("{name}-key"))
            .0
            .unwrap()
            .session
            .clone(),
    }
}

/// Writes the node `name` with `id` at `address`, as `Catalog.Register` or, for `txn`, as a
/// transaction's node `set`. A refusal answers its text, without the prefix that only
/// `Catalog.Register` puts before it, and must leave the state as it was.
fn set_node(
    store: &mut Store,
    index: u64,
    (name, id, address): (&str, &str, &str),
    txn: bool,
) -> Result<Snapshot, String> {
    let before = store.snapshot();
    let mut w = write(store, index).unwrap();
    let refusal = if txn {
        let op = TxnOp {
            node: Some(Box::new(TxnNodeOp {
                node: Node {
                    node: name.into(),
                    id: id.into(),
                    address: address.into(),
                    ..Node::default()
                },
                verb: "set".into(),
            })),
            ..TxnOp::default()
        };
        let req = TxnRequest {
            ops: Some(vec![op]),
            ..TxnRequest::default()
        };
        w.txn(&req).err().map(|e| e.unwrap()[0].what.clone())
    } else {
        let req = RegisterRequest {
            id: id.into(),
            address: address.into(),
            ..node_req(name)
        };
        w.ensure_registration(&req).err().map(|e| {
            let text = e.to_string();
            text.strip_prefix("failed inserting node: ")
                .unwrap()
                .to_owned()
        })
    };
    let Some(text) = refusal else {
        return Ok(w.commit());
    };
    drop(w);
    assert_eq!(data(&store.snapshot()), data(&before));
    Err(text)
}

fn data(snap: &Snapshot) -> &Data {
    snap
}

// req: CAT-001
#[test]
fn id_change_follows_the_recorded_table() {
    // server.md §5.6, first table: the stored checks, and whether they refuse another ID.
    let rows: [(Checks, bool); 7] = [
        (&[("disk", "critical"), ("serfHealth", "passing")], true),
        // ruling: M4d-Q111
        (&[("SERFHEALTH", "passing")], true),
        (&[("disk", "passing"), ("serfHealth", "warning")], true),
        (&[("disk", "passing"), ("serfHealth", "critical")], false),
        (&[], false),
        (&[("disk", "passing")], false),
        (&[("disk", "critical")], false),
    ];
    for (checks, protects) in rows {
        for old_id in [OLD, ""] {
            for txn in [false, true] {
                let case = format!("{checks:?}, ID {old_id:?}, txn {txn}");
                let mut store = Store::new();
                full_node(&mut store, 1, "n1", old_id, checks);
                let before = on_node(&store.snapshot(), "n1");
                let set = set_node(&mut store, 2, ("n1", NEW, "192.0.2.52"), txn);
                if protects && !old_id.is_empty() {
                    assert_eq!(
                        set.unwrap_err(),
                        format!(
                            "Error while renaming Node ID: \"{NEW}\": Node name n1 is reserved \
                             by node {OLD} with name n1 (192.0.2.51)"
                        ),
                        "{case}"
                    );
                    continue;
                }
                let snap = set.expect(&case);
                let node = snap.node("n1").unwrap();
                assert_eq!(
                    (node.id.as_str(), node.address.as_str()),
                    (NEW, "192.0.2.52"),
                    "{case}"
                );
                assert_eq!((node.create_index, node.modify_index), (1, 2), "{case}");
                assert_eq!(on_node(&snap, "n1"), before, "{case}");
                assert_eq!((before.checks.len(), before.coordinates), (checks.len(), 1));
                assert_eq!(before.holder, "n1-s");
                // The old ID is free: another node takes it, and `n1` stays.
                let snap = set_node(&mut store, 3, ("n2", OLD, "192.0.2.53"), txn).unwrap();
                assert_eq!(ids(snap.nodes(), |n| &n.id), [NEW, OLD], "{case}");
            }
        }
    }
}

// req: CAT-001
#[test]
fn an_empty_id_clears_the_stored_one() {
    // server.md §5.6: also while `serfHealth` passes.
    for txn in [false, true] {
        let mut store = Store::new();
        full_node(&mut store, 1, "n1", ID_1, &[("serfHealth", "passing")]);
        let before = on_node(&store.snapshot(), "n1");
        let snap = set_node(&mut store, 2, ("n1", "", "192.0.2.52"), txn).unwrap();
        let node = snap.node("n1").unwrap();
        assert_eq!(
            (node.id.as_str(), node.address.as_str()),
            ("", "192.0.2.52")
        );
        assert_eq!(on_node(&snap, "n1"), before);
        // The ID names nobody now, so its next user renames nothing.
        let snap = set_node(&mut store, 3, ("n2", ID_1, "192.0.2.53"), txn).unwrap();
        assert_eq!(ids(snap.nodes(), |n| &n.node), ["n1", "n2"]);
    }
}

// req: CAT-001
#[test]
fn serf_health_in_the_request_does_not_count() {
    // server.md §5.6: `a3` (passing) and `X-d1` (critical), the stored one passing.
    for status in ["passing", "critical"] {
        let mut store = Store::new();
        full_node(&mut store, 1, "n1", OLD, &[("serfHealth", "passing")]);
        let req = RegisterRequest {
            id: NEW.into(),
            check: Some(Box::new(check("serfHealth", "", status))),
            ..node_req("n1")
        };
        let err = apply(&mut store, 2, |w| w.ensure_registration(&req)).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "failed inserting node: Error while renaming Node ID: \"{NEW}\": Node name n1 is \
                 reserved by node {OLD} with name n1 (192.0.2.51)"
            )
        );
    }
}

// req: CAT-001
#[test]
fn skip_node_update_with_another_id_writes_only_the_checks() {
    // server.md §5.6, `X-d2`.
    let mut store = Store::new();
    full_node(&mut store, 1, "n1", OLD, &[("serfHealth", "passing")]);
    let node = store.snapshot().node("n1").cloned();
    let req = RegisterRequest {
        id: NEW.into(),
        address: "192.0.2.52".into(),
        skip_node_update: true,
        check: Some(Box::new(check("serfHealth", "", "critical"))),
        ..node_req("n1")
    };
    let snap = register(&mut store, 2, &req);
    assert_eq!(snap.node("n1").cloned(), node);
    let status = |snap: &Snapshot| ids(snap.node_checks("n1"), |c| &c.status);
    assert_eq!(status(&snap), ["critical"]);
    // Without the flag the ID is taken now.
    let snap = set_node(&mut store, 3, ("n1", NEW, "192.0.2.52"), false).unwrap();
    assert_eq!(snap.node("n1").unwrap().id, NEW);
    assert_eq!(status(&snap), ["critical"]);

    // server.md §5.6, `SkipNodeUpdate` (NI-M): a new name with a held ID is a rename, whatever
    // the holder's `serfHealth`.
    let all: [Checks; 3] = [
        &[("serfHealth", "passing")],
        &[("serfHealth", "critical")],
        &[],
    ];
    for checks in all {
        let mut store = Store::new();
        full_node(&mut store, 1, "n1", ID_1, checks);
        let created = RegisterRequest {
            id: ID_1.into(),
            address: "192.0.2.52".into(),
            skip_node_update: true,
            service: service("web1", "web", &[]),
            check: Some(Box::new(check("c1", "", "passing"))),
            ..node_req("n2")
        };
        let snap = register(&mut store, 2, &created);
        assert_eq!(ids(snap.nodes(), |n| &n.node), ["n2"], "{checks:?}");
        assert_eq!(on_node(&snap, "n1"), OnNode::default(), "{checks:?}");
        let node = snap.node("n2").unwrap();
        assert_eq!((&*node.id, &*node.address), (ID_1, "192.0.2.52"));
        assert_eq!(ids(snap.node_services("n2"), |s| &s.id), ["web1"]);
        assert_eq!(ids(snap.node_checks("n2"), |c| &c.check_id), ["c1"]);
    }
}

// req: CAT-001
#[test]
fn an_id_in_another_case_is_the_same_id() {
    // server.md §5.6, `index-{1,2}.txt`, "ID in upper case": `serfHealth` passes.
    let (lower, upper) = (
        "00000000-0000-4000-8000-00000000abcd",
        "00000000-0000-4000-8000-00000000ABCD",
    );
    for (old, new) in [(lower, upper), (upper, lower)] {
        for txn in [false, true] {
            let mut store = Store::new();
            full_node(&mut store, 1, "n1", old, &[("serfHealth", "passing")]);
            let before = on_node(&store.snapshot(), "n1");
            // Under the same name the node takes the request's spelling and keeps the rest.
            let snap = set_node(&mut store, 2, ("n1", new, "192.0.2.52"), txn).unwrap();
            let node = snap.node("n1").unwrap();
            assert_eq!((&*node.id, &*node.address), (new, "192.0.2.52"));
            assert_eq!((node.create_index, node.modify_index), (1, 2));
            assert_eq!(on_node(&snap, "n1"), before);
            // Under another name it is a rename.
            let snap = set_node(&mut store, 3, ("n2", old, "192.0.2.53"), txn).unwrap();
            assert_eq!(ids(snap.nodes(), |n| &n.node), ["n2"]);
            assert_eq!(snap.node("n2").unwrap().create_index, 1);
        }
    }
}

/// Pairs of names that are one node (server.md §5.6, `X-e` and "Which names are one").
const ONE_NODE: [(&str, &str); 6] = [
    ("n1", "N1"),
    ("É1", "é1"),
    ("Σ2", "σ2"),
    ("\u{212a}4", "k4"),
    ("İ5", "i5"),
    ("Ü-6", "ü-6"),
];

// req: CAT-001, KV-001, TXN-001
#[test]
fn names_differing_in_case_are_one_node() {
    let passing: Checks = &[("serfHealth", "passing")];
    for (a, b) in ONE_NODE {
        for (stored, asked, txn) in [(a, b, false), (b, a, false), (a, b, true), (b, a, true)] {
            let mut store = Store::new();
            full_node(&mut store, 1, stored, ID_1, passing);
            // Its key is `{stored}-key`, so only the objects by node are read by both names.
            let on = |snap: &Snapshot, name: &str| {
                let checks: Vec<_> = snap.node_checks(name).cloned().collect();
                let services: Vec<_> = snap.node_services(name).cloned().collect();
                let sessions: Vec<_> = snap.node_sessions(name).cloned().collect();
                let svc = format!("{stored}-svc");
                assert_eq!(snap.node_service(name, &svc), services.first(), "{name}");
                let of_node: Vec<_> = snap.bound_checks(name, "").cloned().collect();
                assert_eq!(of_node, checks, "{name}");
                (
                    checks,
                    services,
                    sessions,
                    snap.coordinate(name, "").cloned(),
                )
            };
            let snap = store.snapshot();
            let before = on(&snap, stored);
            assert_eq!((before.0.len(), before.1.len(), before.2.len()), (1, 1, 1));
            assert!(before.3.is_some());
            assert_eq!(on(&snap, asked), before, "{asked}");
            assert_eq!(snap.node(asked), snap.node(stored));
            assert_eq!(ids(snap.nodes(), |n| &n.node), [stored]);

            // The request's spelling comes first, the stored one second.
            assert_eq!(
                set_node(&mut store, 2, (asked, ID_2, "192.0.2.52"), txn).unwrap_err(),
                format!(
                    "Error while renaming Node ID: \"{ID_2}\": Node name {asked} is reserved by node \
                     {ID_1} with name {stored} (192.0.2.51)"
                )
            );
            // With its own ID, and with none, the node takes the new spelling; what is on it
            // keeps its own ("What keeps the old spelling after a change of case").
            for (index, id) in [(2, ID_1), (3, "")] {
                let snap = set_node(&mut store, index, (asked, id, "192.0.2.52"), txn).unwrap();
                assert_eq!(ids(snap.nodes(), |n| &n.node), [asked]);
                let node = snap.node(stored).unwrap();
                assert_eq!((&*node.id, node.create_index), (id, 1));
                assert_eq!(on(&snap, asked), before, "{asked}");
                assert_eq!(on(&snap, stored), before, "{stored}");
                assert_eq!(before.0[0].node, stored);
                assert_eq!(
                    (&*before.2[0].node, &*before.3.as_ref().unwrap().node),
                    (stored, stored)
                );
                // One index entry, by the key.
                let entries: Vec<_> = snap
                    .index_entries()
                    .filter(|(k, _)| matches!(k, IndexKey::Node(_)))
                    .collect();
                assert_eq!(entries, [(&IndexKey::Node(node_key(asked)), index)]);
            }
            // A deregistration under the first spelling takes everything.
            let snap = apply(&mut store, 4, |w| {
                w.deregister(&DeregisterRequest {
                    node: stored.into(),
                    ..DeregisterRequest::default()
                })
            })
            .unwrap();
            assert_eq!(on(&snap, asked), (vec![], vec![], vec![], None));
            assert_eq!((snap.nodes().count(), snap.sessions().count()), (0, 0));
            assert_eq!(snap.index_entry(&IndexKey::Node(node_key(asked))), 0);
        }
    }
    // The final sigma is a letter of its own.
    let mut store = Store::new();
    register(&mut store, 1, &node_req("Σ3"));
    let snap = register(&mut store, 2, &node_req("ς3"));
    assert_eq!(snap.nodes().count(), 2);
}

// req: CAT-001
#[test]
fn a_node_key_is_its_own_key() {
    // Keys are folded again on some paths, and `lower` takes one character for one.
    for c in char::MIN..=char::MAX {
        let key = node_key(&c.to_string());
        assert_eq!(node_key(&key), key, "{c:?}");
        assert_eq!(key.chars().count(), 1, "{c:?}");
        assert!(c == 'İ' || c.to_lowercase().count() == 1, "{c:?}");
    }
    // The table comes with the toolchain and is replicated semantics (M4d-Q90): a new version
    // needs a migration plan for clusters whose servers differ. `./dev cov` runs on a nightly with
    // a newer table; no server is built with it.
    #[cfg(not(coverage_nightly))]
    assert_eq!(char::UNICODE_VERSION, (17, 0, 0));
}

// req: STS-3, CAT-001
#[test]
fn node_watchers_wake_under_either_spelling() {
    let mut store = Store::new();
    register(&mut store, 1, &node_req("n1"));
    let set = |key: WatchKey| {
        let mut set = WatchSet::new();
        set.key(&key);
        set
    };
    let mut watched = |index: u64, key: WatchKey, req: RegisterRequest| {
        let mut watch = store.reader().watch(&set(key), index - 1);
        assert!(!fired(&mut watch), "{index}");
        register(&mut store, index, &req);
        assert!(fired(&mut watch), "{index}");
    };
    let respelled = RegisterRequest {
        address: "192.0.2.52".into(),
        ..node_req("n1")
    };
    watched(2, WatchKey::node("N1"), respelled.clone());
    let with_service = RegisterRequest {
        service: service("s1", "web", &[]),
        ..respelled.clone()
    };
    watched(3, WatchKey::node_services("N1"), with_service);
    let with_check = RegisterRequest {
        check: Some(Box::new(check("c1", "", "passing"))),
        ..respelled
    };
    watched(4, WatchKey::node_checks("N1"), with_check);
    watched(5, WatchKey::node("n1"), node_req("N1"));
}

// req: STS-3, CAT-001
#[test]
fn service_watchers_wake_under_either_spelling() {
    let mut store = Store::new();
    let with = |name: &str, status: &str| RegisterRequest {
        service: service("s1", name, &[]),
        check: Some(Box::new(check("c1", "s1", status))),
        ..node_req("n1")
    };
    register(&mut store, 1, &with("web", "passing"));
    let mut watched = |index: u64, key: WatchKey, req: RegisterRequest| {
        let mut set = WatchSet::new();
        set.key(&key);
        let mut watch = store.reader().watch(&set, index - 1);
        assert!(!fired(&mut watch), "{index}");
        register(&mut store, index, &req);
        assert!(fired(&mut watch), "{index}");
    };
    watched(2, WatchKey::service_name("WEB"), with("web", "warning"));
    watched(3, WatchKey::service_name("web"), with("Web", "warning"));
    watched(4, WatchKey::service_name("web"), with("db", "warning"));
}

// req: CAT-001
#[test]
fn a_check_spells_its_service_as_it_is_stored() {
    // server.md §5.6, the exception (`fold-{1,2}.txt`): a service in another spelling is unknown
    // to a check, unless the request has it in that spelling.
    let mut store = Store::new();
    let bind = |sid: &str, own: Option<&str>| RegisterRequest {
        service: own.and_then(|id| service(id, "web", &[])),
        check: Some(Box::new(check("c1", sid, "passing"))),
        ..node_req("n1")
    };
    register(&mut store, 1, &bind("web1", Some("web1")));
    for (sid, own) in [
        ("WEB1", None),
        ("Web1", None),
        ("Web1", Some("WEB1")),
        // ruling: M4d-Q111: the stored `web1` is `WEB1` when the check is written.
        ("web1", Some("WEB1")),
    ] {
        let err = apply(&mut store, 2, |w| w.ensure_registration(&bind(sid, own))).unwrap_err();
        let unknown = StateError::UnknownServiceForCheck {
            service: sid.into(),
            check: "c1".into(),
        };
        assert_eq!(err, unknown, "{sid} {own:?}");
        // ruling: M4d-Q111: `Txn` alike, where the state before it decides (http-api.md §4.7), also
        // for a service that an earlier operation spells as the check does.
        let own = own.map(|id| TxnOp {
            service: Some(Box::new(TxnServiceOp {
                node: "n1".into(),
                service: *service(id, "web", &[]).unwrap(),
                verb: "set".into(),
            })),
            ..TxnOp::default()
        });
        let sid = if own.is_some() { "WEB1" } else { sid };
        let bound = TxnOp {
            check: Some(Box::new(TxnCheckOp {
                check: HealthCheck {
                    node: "n1".into(),
                    ..check("c1", sid, "passing")
                },
                verb: "set".into(),
            })),
            ..TxnOp::default()
        };
        let req = TxnRequest {
            ops: Some(own.into_iter().chain([bound]).collect()),
            ..TxnRequest::default()
        };
        let mut w = write(&mut store, 2).unwrap();
        let errors = w.txn(&req).unwrap_err().unwrap();
        let text = format!("unknown service ID \"{sid}\" for check ID \"c1\"");
        assert_eq!(errors[0].what, text);
    }
    register(&mut store, 2, &bind("web1", None));
    register(&mut store, 3, &bind("WEB1", Some("WEB1")));
}

/// Applies `verb` to `object`, a service or check, on `n1` over `Txn`, and gives the results.
fn txn_op(store: &mut Store, index: u64, verb: &str, object: &TxnOp) -> (Vec<TxnResult>, Snapshot) {
    let mut op = object.clone();
    if let Some(s) = &mut op.service {
        s.verb = verb.into();
    }
    if let Some(c) = &mut op.check {
        c.verb = verb.into();
    }
    let req = TxnRequest {
        ops: Some(vec![op]),
        ..TxnRequest::default()
    };
    let mut results = Vec::new();
    let snap = apply(store, index, |w| {
        results = w.txn(&req).unwrap().unwrap_or_default();
        Ok(())
    });
    (results, snap.unwrap())
}

// req: CAT-001
#[test]
fn service_and_check_ids_differing_in_case_are_one() {
    // server.md §5.6 (`more-{1,2}.txt`, `fold-{1,2}.txt`).
    for (first, second, third) in [
        ("svc", "SVC", "Svc"),
        ("é", "É", "é"),
        ("K", "\u{212a}", "k"),
    ] {
        let of_service = |id: &str| TxnOp {
            service: Some(Box::new(TxnServiceOp {
                node: "N1".into(),
                service: *service(id, "web", &[]).unwrap(),
                ..TxnServiceOp::default()
            })),
            ..TxnOp::default()
        };
        let of_check = |id: &str| TxnOp {
            check: Some(Box::new(TxnCheckOp {
                check: HealthCheck {
                    node: "n1".into(),
                    ..check(id, "", "warning")
                },
                ..TxnCheckOp::default()
            })),
            ..TxnOp::default()
        };
        for txn in [false, true] {
            let mut store = Store::new();
            register(
                &mut store,
                1,
                &RegisterRequest {
                    service: service(first, "web", &[]),
                    checks: Some(vec![
                        check(first, "", "passing"),
                        check("b", first, "passing"),
                    ]),
                    ..node_req("n1")
                },
            );
            let snap = if txn {
                // ruling: M4d-Q111: the verbs as `register` and `deregister`.
                txn_op(&mut store, 2, "set", &of_service(second));
                txn_op(&mut store, 3, "set", &of_check(second));
                let (got, _) = txn_op(&mut store, 4, "get", &of_service(third));
                assert_eq!(got[0].service.as_ref().unwrap().id, second);
                let (got, snap) = txn_op(&mut store, 5, "get", &of_check(third));
                assert_eq!(got[0].check.as_ref().unwrap().check_id, second);
                snap
            } else {
                register(
                    &mut store,
                    2,
                    &RegisterRequest {
                        service: service(second, "web", &[]),
                        checks: Some(vec![check(second, "", "warning")]),
                        ..node_req("n1")
                    },
                )
            };
            // The later spelling, in the entry of the first.
            assert_eq!(ids(snap.node_services("n1"), |s| &s.id), [second]);
            let s = snap.node_service("n1", third).unwrap();
            assert_eq!((s.create_index, s.modify_index), (1, 2));
            let checks = ids(snap.node_checks("n1"), |c| &c.check_id);
            assert_eq!(checks, ["b", second]);
            let warning = ids(snap.checks_in_state("warning"), |c| &c.check_id);
            assert_eq!(warning, [second]);
            // The service's check is still its check, and says what it was written with.
            let bound: Vec<_> = snap.service_checks("web").collect();
            assert_eq!((bound.len(), &*bound[0].service_id), (1, first));
            assert_eq!(snap.bound_checks("n1", third).count(), 1);
            assert_eq!(snap.bound_checks("n1", "").count(), 1);

            // Any spelling removes.
            let snap = if txn {
                txn_op(&mut store, 6, "delete", &of_check(third));
                txn_op(&mut store, 7, "delete", &of_service(third)).1
            } else {
                apply(&mut store, 3, |w| {
                    w.deregister(&DeregisterRequest {
                        node: "n1".into(),
                        service_id: third.into(),
                        check_id: third.into(),
                        ..DeregisterRequest::default()
                    })
                })
                .unwrap()
            };
            assert_eq!(snap.node_services("n1").count(), 0);
            assert_eq!(snap.checks_in_state("any").count(), 0);
        }
    }
}

// req: CAT-001
#[test]
fn service_names_differing_in_case_answer_as_one() {
    // server.md §5.6 (`more-{1,2}.txt`): names `api` and `API` on two nodes.
    let mut store = Store::new();
    let with = |node: &str, name: &str| RegisterRequest {
        service: service("s1", name, &[name]),
        check: Some(Box::new(check("c1", "s1", "passing"))),
        ..node_req(node)
    };
    let entries = |snap: &Snapshot| {
        [
            IndexKey::service("api"),
            IndexKey::KindServiceNames,
            IndexKey::ServiceLastExtinction,
        ]
        .map(|k| snap.index_entry(&k))
    };
    let snap = register(&mut store, 1, &with("n3a", "api"));
    assert_eq!(entries(&snap), [1, 1, 0]);
    let snap = register(&mut store, 2, &with("n3b", "API"));
    // ruling: M4d-Q111: another spelling is no new name.
    assert_eq!(entries(&snap), [2, 1, 0]);
    for name in ["api", "API", "Api"] {
        let nodes: Vec<_> = snap.service_nodes(name).map(|(n, _)| &*n.node).collect();
        assert_eq!(nodes, ["n3a", "n3b"], "{name}");
        assert_eq!(snap.service_checks(name).count(), 2, "{name}");
        assert_eq!(snap.service_index(name), 2, "{name}");
    }
    let listed: Vec<_> = snap.services().into_iter().collect();
    assert_eq!(listed, [("API", vec!["API"]), ("api", vec!["api"])]);

    // The last instance of one spelling goes: no extinction, and the entry moves up, not back.
    let gone = |store: &mut Store, index: u64, node: &str| {
        let req = DeregisterRequest {
            node: node.into(),
            service_id: "s1".into(),
            ..DeregisterRequest::default()
        };
        apply(store, index, |w| w.deregister(&req)).unwrap()
    };
    let snap = gone(&mut store, 3, "n3b");
    assert_eq!(entries(&snap), [3, 1, 0]);
    assert_eq!(snap.service_index("API"), 3);
    // The only instance changes its spelling.
    let snap = register(&mut store, 4, &with("n3a", "Api"));
    assert_eq!(entries(&snap), [4, 1, 0]);
    let snap = gone(&mut store, 5, "n3a");
    assert_eq!(entries(&snap), [0, 5, 5]);
}

// req: STS-3, CAT-001
#[test]
fn a_rename_wakes_the_watchers_of_both_names() {
    let mut store = Store::new();
    full_node(&mut store, 1, "n1", ID_1, &[("serfHealth", "passing")]);
    let reader = store.reader();
    let keys = [
        WatchKey::node("n1"),
        WatchKey::node_services("n1"),
        WatchKey::node_checks("n1"),
        WatchKey::Session("n1-s".into()),
        WatchKey::node("n2"),
    ];
    let mut watches: Vec<_> = keys
        .iter()
        .map(|key| {
            let mut set = WatchSet::new();
            set.key(key);
            reader.watch(&set, 1)
        })
        .collect();
    assert!(!watches.iter_mut().any(fired));
    set_node(&mut store, 2, ("n2", ID_1, "192.0.2.52"), false).unwrap();
    for (key, watch) in keys.iter().zip(&mut watches) {
        assert!(fired(watch), "{key:?}");
    }
}

// req: CAT-001, KV-001
#[test]
fn rename_drops_the_old_node_with_everything_on_it() {
    // server.md §5.6, "The same ID with a new name" and "Sessions and coordinates": whatever the
    // old node's `serfHealth`.
    for status in ["passing", "warning", "critical"] {
        for txn in [false, true] {
            let mut store = Store::new();
            full_node(&mut store, 1, "n1", ID_1, &[("serfHealth", status)]);
            let snap = set_node(&mut store, 2, ("n2", ID_1, "192.0.2.52"), txn).unwrap();
            assert_eq!(ids(snap.nodes(), |n| &n.node), ["n2"]);
            // The key stays, held by nobody.
            assert_eq!(on_node(&snap, "n1"), OnNode::default());
            assert!(snap.session("n1-s").is_none());
            assert_eq!(snap.services().len(), 0);
            assert_eq!(snap.checks_in_state("any").count(), 0);
            assert_eq!(snap.coordinates().count(), 0);
            assert_eq!(snap.index_entry(&IndexKey::Node("n1".into())), 0);
            // The new name keeps the `CreateIndex` (server.md §5.6, `index-{1,2}.txt`).
            let node = snap.node("n2").unwrap();
            assert_eq!(node.id, ID_1);
            assert_eq!((node.create_index, node.modify_index), (1, 2));
        }
    }
}

// req: CAT-001
#[test]
fn rename_onto_a_taken_name_follows_that_names_serf_health() {
    // server.md §5.6, `X-a`. The old node's own `serfHealth` does not count.
    // And "Further renames" (NI-M): so it is for a name without an ID, and over `Txn`.
    let rows: [(Checks, bool); 4] = [
        (&[("serfHealth", "passing")], true),
        (&[("serfHealth", "warning")], true),
        (&[("serfHealth", "critical")], false),
        (&[("disk", "passing")], false),
    ];
    let cases = |(checks, refused)| {
        let of = move |m_id| [false, true].map(|txn| (checks, refused, m_id, txn));
        [ID_1, ""].into_iter().flat_map(of)
    };
    for (checks, refused, m_id, txn) in rows.into_iter().flat_map(cases) {
        let case = format!("{checks:?}, ID {m_id:?}, txn {txn}");
        let mut store = Store::new();
        full_node(&mut store, 1, "n", ID_2, &[("serfHealth", "passing")]);
        full_node(&mut store, 2, "m", m_id, checks);
        let before = on_node(&store.snapshot(), "m");
        let set = set_node(&mut store, 3, ("m", ID_2, "192.0.2.53"), txn);
        if refused {
            assert_eq!(
                set.unwrap_err(),
                format!(
                    "Error while renaming Node ID: \"{ID_2}\" (192.0.2.53): Node name m is \
                         reserved by node {m_id} with name m (192.0.2.51)"
                ),
                "{case}"
            );
            continue;
        }
        let snap = set.expect(&case);
        assert_eq!(ids(snap.nodes(), |n| &n.node), ["m"], "{case}");
        assert_eq!(on_node(&snap, "n"), OnNode::default(), "{case}");
        assert_eq!(on_node(&snap, "m"), before, "{case}");
        let node = snap.node("m").unwrap();
        assert_eq!(
            (node.id.as_str(), node.address.as_str()),
            (ID_2, "192.0.2.53"),
            "{case}"
        );
        // server.md §5.6, `index-{1,2}.txt`: the `CreateIndex` of `n`, which was renamed.
        assert_eq!((node.create_index, node.modify_index), (1, 3), "{case}");
    }
}

/// Consul's refusal in `limits-1.txt` of the service `Meta` case `title` over `path`, from the
/// row that begins with `row`, or `None` for an accepted write.
fn recorded_meta_refusal(path: &str, title: &str, row: &str) -> Option<String> {
    let log = root().join("fixtures/server/m4d2-meta/logs/limits-1.txt");
    let log = std::fs::read_to_string(log).unwrap();
    let header = format!("== {path} ServiceMeta {title}");
    let line = log
        .lines()
        .skip_while(|l| *l != header && !l.starts_with(&format!("{header}: ")))
        .skip(1)
        .take_while(|l| !l.starts_with("== "))
        .find_map(|l| l.trim_start().strip_prefix(row))
        .unwrap_or_else(|| panic!("no row {row:?} under {header:?}"));
    if line.contains("HTTP 200") {
        return None;
    }
    let text = if path == "txn" {
        let reply: Value = serde_json::from_str(&line[line.find('{').unwrap()..]).unwrap();
        assert_eq!(reply["Errors"][0]["OpIndex"], 0);
        reply["Errors"][0]["What"].as_str().unwrap().to_owned()
    } else {
        line[line.find("failed ").unwrap()..].to_owned()
    };
    // `<c*N>` in the log stands for N characters c.
    let mut parts = text.split('<');
    let mut out = parts.next().unwrap().to_owned();
    for part in parts {
        let (run, rest) = part.split_once('>').unwrap();
        let (c, n) = run.split_once('*').unwrap();
        out.push_str(&c.repeat(n.parse().unwrap()));
        out.push_str(rest);
    }
    Some(out)
}

/// A registration of `n1` with the service `s1` and `meta`.
fn meta_req(meta: &IndexMap<String, String>) -> RegisterRequest {
    let mut service = service("s1", "s1", &[]).unwrap();
    service.meta = Some(meta.clone());
    RegisterRequest {
        service: Some(service),
        ..node_req("n1")
    }
}

/// The refusals of the service `s1` with `meta` on `n1` over `Catalog.Register` and as a
/// transaction's set, each on a new store. A refused write stores nothing.
fn meta_refusals(meta: &IndexMap<String, String>) -> [Option<String>; 2] {
    let req = meta_req(meta);
    let stored = |snap: &Snapshot| {
        let found = snap.node_service("n1", "s1").map(|s| s.meta.clone());
        assert_eq!(found, Some(Some(meta.clone())));
    };

    let mut store = Store::new();
    let registered = match apply(&mut store, 1, |w| w.ensure_registration(&req)) {
        Ok(snap) => {
            stored(&snap);
            None
        }
        Err(e) => {
            assert!(store.snapshot().node("n1").is_none());
            Some(e.to_string())
        }
    };

    let mut store = Store::new();
    register(&mut store, 1, &node_req("n1"));
    let set = TxnOp {
        service: Some(Box::new(TxnServiceOp {
            node: "n1".into(),
            service: *req.service.unwrap(),
            verb: "set".into(),
        })),
        ..TxnOp::default()
    };
    let mut w = write(&mut store, 2).unwrap();
    let done = w.txn(&TxnRequest {
        ops: Some(vec![set]),
        ..TxnRequest::default()
    });
    let set = match done {
        Ok(_) => {
            stored(&w.commit());
            None
        }
        Err(errors) => {
            drop(w);
            assert_eq!(store.snapshot().node_services("n1").count(), 0);
            let [TxnError { op_index: 0, what }] = &errors.unwrap()[..] else {
                panic!("one error of op 0");
            };
            Some(what.clone())
        }
    };
    [registered, set]
}

// req: CAT-001, TXN-001
#[test]
fn service_meta_limits_match_the_recording() {
    // http-api.md §4.3.1; ruling: M4d-Q78.
    let one = |k: &str, v: &str| map(&[(k, v)]).unwrap();
    let pairs = |n: usize| -> IndexMap<String, String> {
        (0..n).map(|i| (format!("k{i}"), "v".to_owned())).collect()
    };
    let k = |n: usize| "k".repeat(n);
    let v = |n: usize| "v".repeat(n);
    let mut pairs_and_bad = pairs(64);
    pairs_and_bad.insert("a.b".into(), "v".into());
    let whole = "";
    let cases = [
        ("pairs", "64:", pairs(64)),
        ("pairs", "65:", pairs(65)),
        ("key length", "128:", one(&k(128), "v")),
        ("key length", "129:", one(&k(129), "v")),
        ("value length", "512:", one("k", &v(512))),
        ("value length", "513:", one("k", &v(513))),
        ("key characters a?b", "' ':", one("a b", "v")),
        ("key characters a?b", "'.':", one("a.b", "v")),
        ("key characters a?b", "'/':", one("a/b", "v")),
        ("key characters a?b", "'é':", one("aéb", "v")),
        ("empty key", whole, one("", "v")),
        ("empty value", whole, one("a", "")),
        ("key consul-x", whole, one("consul-x", "v")),
        ("key consul-", whole, one("consul-", "v")),
        ("key consul-version", whole, one("consul-version", "v")),
        ("key consul", whole, one("consul", "v")),
        ("key consul_x", whole, one("consul_x", "v")),
        ("key Consul-x", whole, one("Consul-x", "v")),
        ("key rfc1035-x", whole, one("rfc1035-x", "v")),
        (
            "value of 256 e-acute (512 bytes)",
            whole,
            one("a", &"é".repeat(256)),
        ),
        (
            "value of 257 e-acute (514 bytes)",
            whole,
            one("a", &"é".repeat(257)),
        ),
        ("value with newline and NUL", whole, one("a", "x\n\0y")),
        // Two faults: the order of the checks.
        ("65 pairs, one with a bad key", whole, pairs_and_bad),
        (
            "bad key of 129 characters",
            whole,
            one(&format!("a.{}", k(127)), "v"),
        ),
        ("bad key, value of 513", whole, one("a.b", &v(513))),
        (
            "reserved key of 129 characters",
            whole,
            one(&format!("consul-{}", k(122)), "v"),
        ),
        (
            "reserved key with a bad character",
            whole,
            one("consul-a.b", "v"),
        ),
        (
            "reserved key, value of 513",
            whole,
            one("consul-x", &v(513)),
        ),
    ];
    for (title, row, meta) in cases {
        let recorded = ["catalog", "txn"].map(|path| recorded_meta_refusal(path, title, row));
        assert_eq!(meta_refusals(&meta), recorded, "{title} {row}");
    }

    // The whole character set, one key at a time.
    let log = root().join("fixtures/server/m4d2-meta/logs/limits-1.txt");
    let log = std::fs::read_to_string(log).unwrap();
    let (_, accepted) = log
        .split_once("== catalog ServiceMeta key characters a?b: accepted '")
        .unwrap();
    let (accepted, _) = accepted.split_once('\'').unwrap();
    assert_eq!(accepted.len(), 64);
    for c in (0..=127_u8).map(char::from).chain(['é', '日']) {
        let refused = meta_refusals(&one(&format!("a{c}b"), "v"));
        assert_eq!(refused[0].is_none(), accepted.contains(c), "{c:?}");
        assert_eq!(refused[1].is_none(), accepted.contains(c), "{c:?}");
    }

    // ruling: M4d-Q78: of several bad pairs the first in key order is named, whatever their order
    // in the request.
    let bad = map(&[("c", &v(513)), ("b.b", "v"), ("b/b", "v")]).unwrap();
    for refusal in meta_refusals(&bad) {
        assert!(refusal.unwrap().contains("pair ('b.b', 'v')"));
    }
}

// req: CAT-001
#[test]
fn deregister_node_removes_services_and_checks() {
    let mut store = Store::new();
    let req = RegisterRequest {
        service: service("web1", "web", &[]),
        checks: Some(vec![
            check("web1-check", "web1", "passing"),
            check("disk", "", "passing"),
        ]),
        ..node_req("ext-1")
    };
    register(&mut store, 1, &req);
    register(
        &mut store,
        2,
        &RegisterRequest {
            service: service("web2", "web", &[]),
            ..node_req("ext-2")
        },
    );

    let dereg = |node: &str, service: &str, check: &str| DeregisterRequest {
        node: node.into(),
        service_id: service.into(),
        check_id: check.into(),
        ..DeregisterRequest::default()
    };

    // One check.
    let snap = apply(&mut store, 3, |w| w.deregister(&dereg("ext-1", "", "disk"))).unwrap();
    assert_eq!(
        ids(snap.node_checks("ext-1"), |c| &c.check_id),
        ["web1-check"]
    );
    assert_eq!(snap.table_index(Table::Checks), 3);
    assert_eq!(snap.table_index(Table::Services), 2);

    // A service takes its checks with it.
    register(
        &mut store,
        4,
        &RegisterRequest {
            checks: Some(vec![check("disk", "", "passing")]),
            ..node_req("ext-1")
        },
    );
    let snap = apply(&mut store, 5, |w| w.deregister(&dereg("ext-1", "web1", ""))).unwrap();
    assert_eq!(snap.node_services("ext-1").count(), 0);
    assert_eq!(ids(snap.node_checks("ext-1"), |c| &c.check_id), ["disk"]);
    assert_eq!(
        ids(snap.service_nodes("web").map(|(_, s)| s), |s| &s.id),
        ["web2"]
    );
    assert_eq!(snap.table_index_for(&[Table::Services, Table::Checks]), 5);
    assert_eq!(snap.table_index(Table::Nodes), 2);

    // The node takes everything with it.
    register(
        &mut store,
        6,
        &RegisterRequest {
            service: service("web1", "web", &[]),
            ..node_req("ext-1")
        },
    );
    let snap = apply(&mut store, 7, |w| w.deregister(&dereg("ext-1", "", ""))).unwrap();
    assert!(snap.node("ext-1").is_none());
    assert_eq!(snap.node_services("ext-1").count(), 0);
    assert_eq!(snap.node_checks("ext-1").count(), 0);
    assert_eq!(snap.checks_in_state("any").count(), 0);
    assert_eq!(snap.services().len(), 1);
    for t in [Table::Nodes, Table::Services, Table::Checks] {
        assert_eq!(snap.table_index(t), 7, "{t:?}");
    }

    // Deregistering what is not there is no error and moves nothing.
    let snap = apply(&mut store, 8, |w| {
        w.deregister(&dereg("ext-1", "", ""))?;
        w.deregister(&dereg("ext-2", "nope", "nope"))
    })
    .unwrap();
    assert_eq!(
        snap.table_index_for(&[Table::Nodes, Table::Services, Table::Checks]),
        7
    );

    let err = apply(&mut store, 9, |w| {
        w.deregister(&DeregisterRequest::default())
    })
    .unwrap_err();
    assert_eq!(err.to_string(), "Must provide node");

    // The named entries: the node's went with it; the last instance of a
    // name takes its entry and moves the last extinction.
    assert_eq!(snap.index_entry(&IndexKey::Node("ext-1".into())), 0);
    assert_eq!(snap.index_entry(&IndexKey::Service("web".into())), 7);
    let snap = apply(&mut store, 9, |w| w.deregister(&dereg("ext-2", "web2", ""))).unwrap();
    assert_eq!(snap.index_entry(&IndexKey::Service("web".into())), 0);
    assert_eq!(snap.index_entry(&IndexKey::ServiceLastExtinction), 9);
    assert_eq!(snap.service_index("web"), 9);
    let entries: Vec<_> = snap.index_entries().map(|(k, i)| (k.name(), i)).collect();
    assert_eq!(
        entries,
        [
            ("peer.~:node.ext-2".to_owned(), 9),
            ("peer.~:service_kind.typical".to_owned(), 9),
            ("peer.~:service_last_extinction".to_owned(), 9),
            ("kind_service_names.typical".to_owned(), 9),
        ]
    );
}

// req: STS-3, BQ-1
#[test]
fn blocked_reads_wake_per_the_wake_table() {
    let mut store = Store::new();
    register(&mut store, 1, &node_req("n1"));
    let before = store.snapshot();
    let mut nodes = WatchSet::new();
    nodes.table(Table::Nodes);
    let mut by_name = WatchSet::new();
    by_name.key(&WatchKey::service_name("web"));
    let mut node_services = WatchSet::new();
    node_services.key(&WatchKey::node_services("n1"));

    // A service register wakes its name and node, not the nodes table (W3).
    let snap = register(
        &mut store,
        2,
        &RegisterRequest {
            service: service("web1", "web", &[]),
            ..node_req("n1")
        },
    );
    assert!(!nodes.changed_after(&snap, before.index()));
    assert!(by_name.changed_after(&snap, before.index()));
    assert!(node_services.changed_after(&snap, before.index()));

    // A check wakes the key of the node's checks and that of the service.
    let snap = register(
        &mut store,
        3,
        &RegisterRequest {
            check: Some(Box::new(check("c", "web1", "passing"))),
            ..node_req("n1")
        },
    );
    let mut checks = WatchSet::new();
    checks
        .key(&WatchKey::node_checks("n1"))
        .key(&WatchKey::service_name("web"));
    assert!(checks.changed_after(&snap, 2));
    let mut node = WatchSet::new();
    node.key(&WatchKey::node("n1"));
    assert!(!node.changed_after(&snap, 1));

    // A node deregister wakes the node and everything that went with it.
    let snap = apply(&mut store, 4, |w| {
        w.deregister(&DeregisterRequest {
            node: "n1".into(),
            ..DeregisterRequest::default()
        })
    })
    .unwrap();
    for set in [&nodes, &by_name, &node_services, &checks, &node] {
        assert!(set.changed_after(&snap, 3));
    }
}

/// Whether `watch` has fired, without waiting.
fn fired(watch: &mut kiyome_state::Watch) -> bool {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    std::pin::Pin::new(watch).poll(&mut cx).is_ready()
}

// req: STS-3, CAT-001
#[test]
fn a_rename_wakes_the_readers_of_the_new_name() {
    let mut store = Store::new();
    let req = RegisterRequest {
        service: service("s1", "a", &[]),
        check: Some(Box::new(check("c1", "s1", "passing"))),
        ..node_req("n1")
    };
    register(&mut store, 1, &req);
    let reader = store.reader();
    let mut set = WatchSet::new();
    set.key(&WatchKey::service_name("b"));

    // The service is renamed under its ID: readers of its new name wake.
    let mut watch = reader.watch(&set, 1);
    assert!(!fired(&mut watch));
    let snap = register(
        &mut store,
        2,
        &RegisterRequest {
            service: service("s1", "b", &[]),
            ..node_req("n1")
        },
    );
    assert!(fired(&mut watch));
    assert_eq!(ids(snap.service_checks("b"), |c| &c.check_id), ["c1"]);

    // The check still says `a` (ruling 7), but its deregister wakes `b`'s readers.
    let mut watch = reader.watch(&set, 2);
    assert!(!fired(&mut watch));
    apply(&mut store, 3, |w| {
        w.deregister(&DeregisterRequest {
            node: "n1".into(),
            check_id: "c1".into(),
            ..DeregisterRequest::default()
        })
    })
    .unwrap();
    assert!(fired(&mut watch));
}

/// The index a catalog, health, session or KV route of `http-api.md`
/// §3.4.2 reports, by path; `None` for other routes.
fn reported(snap: &Snapshot, path: &str) -> Option<u64> {
    let name = |prefix: &str| path.strip_prefix(prefix).map(|n| snap.service_index(n));
    if path.starts_with("/v1/catalog/nodes") {
        return Some(snap.table_index_for(&[Table::Nodes, Table::Services]));
    }
    if path.starts_with("/v1/health/state/") {
        return Some(snap.table_index_for(&[Table::Checks]));
    }
    if path.starts_with("/v1/session/") {
        return Some(snap.table_index_for(&[Table::Sessions]));
    }
    if let Some(key) = path.strip_prefix("/v1/kv/") {
        return Some(match key.strip_suffix("?recurse") {
            Some(prefix) => snap.kv_list(prefix).1,
            None => snap.kv_get(key).1,
        });
    }
    name("/v1/catalog/service/").or_else(|| name("/v1/health/service/"))
}

/// The recorded KV or session write `method path body` as a state write;
/// the session is `sx` on `client-1`.
fn kv_or_session(w: &mut Write<'_>, method: &str, path: &str, body: &Value) -> bool {
    let session = |op: &str| SessionRequest {
        op: op.into(),
        session: Session {
            id: "sx".into(),
            node: "client-1".into(),
            ..Session::default()
        },
        ..SessionRequest::default()
    };
    if path == "/v1/session/create" {
        return w.session_apply(&session("create")).unwrap() == "sx";
    }
    if path.starts_with("/v1/session/destroy/") {
        return w.session_apply(&session("destroy")).is_ok();
    }
    let Some(key) = path.strip_prefix("/v1/kv/") else {
        return false;
    };
    let (key, acquire) = key
        .split_once("?acquire=")
        .map_or((key, false), |(k, _)| (k, true));
    let op = match (method, acquire) {
        ("DELETE", _) => "delete",
        (_, true) => "lock",
        _ => "set",
    };
    w.kvs_apply(&KVSRequest {
        op: op.into(),
        dir_ent: DirEntry {
            key: key.into(),
            session: if acquire { "sx" } else { "" }.into(),
            value: body["text"].as_str().map(|t| Bytes(t.as_bytes().to_vec())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    })
    .unwrap()
}

// req: BQ-2, CAT-001, KV-001
#[test]
fn indexes_follow_the_reported_index_table() {
    let text =
        std::fs::read_to_string(root().join("fixtures/api/recorded/index-tables.json")).unwrap();
    let rec: Value = serde_json::from_str(&text).unwrap();
    let mut store = Store::new();
    let mut index = 0;
    // (recorded rank, our index, step) of every catalog read.
    let mut reads: Vec<(u64, u64, String)> = Vec::new();
    for step in rec["steps"].as_array().unwrap() {
        let req = &step["request"];
        let path = req["path"].as_str().unwrap();
        if req["method"] == "GET" {
            let Some(ours) = reported(&store.snapshot(), path) else {
                continue;
            };
            let header = step["response"]["headers"]["x-consul-index"]
                .as_str()
                .unwrap();
            let rank = header
                .trim_start_matches("<index:")
                .trim_end_matches('>')
                .parse()
                .unwrap();
            reads.push((rank, ours, step["name"].as_str().unwrap().to_owned()));
            continue;
        }
        index += 1;
        let body = req["body"].clone();
        let method = req["method"].as_str().unwrap();
        // Query writes stand in as writes to other tables.
        apply(&mut store, index, |w| {
            if index == 1 {
                // The session's node, written with the warm-up.
                w.ensure_registration(&RegisterRequest {
                    node: "client-1".into(),
                    address: "192.0.2.2".into(),
                    ..RegisterRequest::default()
                })?;
            }
            match path {
                "/v1/catalog/register" => {
                    w.ensure_registration(&serde_json::from_value(body).unwrap())
                }
                "/v1/catalog/deregister" => w.deregister(&serde_json::from_value(body).unwrap()),
                _ if path.starts_with("/v1/query") => Ok(()),
                _ => {
                    assert!(kv_or_session(w, method, path, &body), "{path}");
                    Ok(())
                }
            }
        })
        .unwrap();
    }
    // Nodes, service, health service, checks, sessions and three KV reads.
    assert_eq!(reads.len(), 17 * 8);
    for (rank_a, ours_a, a) in &reads {
        for (rank_b, ours_b, b) in &reads {
            assert_eq!(
                rank_a.cmp(rank_b),
                ours_a.cmp(ours_b),
                "{a} ({rank_a}, ours {ours_a}) vs {b} ({rank_b}, ours {ours_b})"
            );
        }
    }
}

// req: SNAP-001, STS-2
#[test]
fn table_names_are_the_snapshot_index_keys() {
    let archive =
        std::fs::read(root().join("fixtures/snapshot/consul-2.1.1/snapshot.snap")).unwrap();
    let keys: BTreeSet<String> = kiyome_testkit::wire::snapshot_records(&archive, "phase1")
        .unwrap()
        .into_iter()
        .filter(|m| m.label == "snapshot 16")
        .map(|m| {
            kiyome_codec::from_slice::<IndexEntry>(&m.bytes)
                .unwrap()
                .key
        })
        .collect();
    assert_eq!(keys.len(), 31);
    for t in Table::ALL {
        assert!(keys.contains(t.name()), "{t:?}");
        assert_eq!(Table::from_name(t.name()), Some(t));
    }
    assert_eq!(Table::from_name("connect-intentions"), None);
    // Named entries map one to one to their keys; the rest are kept as is.
    let mut named = 0;
    for k in &keys {
        if let Some(entry) = IndexKey::from_name(k) {
            assert_eq!(&entry.name(), k);
            named += 1;
        }
    }
    // 6 nodes, 4 services, the service kind and the kind's names (no service
    // went extinct).
    assert_eq!(named, 12);
    assert_eq!(IndexKey::from_name("peer.~:services"), None);
    assert_eq!(
        IndexKey::from_name("kind_service_names.typical"),
        Some(IndexKey::KindServiceNames)
    );
    assert_eq!(Store::new().snapshot().other_index_entries().count(), 0);
}

#[derive(Debug, Clone)]
enum Op {
    Register {
        /// The node [`node_name`]`(node)`, as in every op.
        node: u8,
        /// The ID [`node_id`]`(id)`.
        id: u8,
        /// Which of two addresses the request carries.
        addr: bool,
        skip_node_update: bool,
        service: Option<(u8, u8)>,
        check: Option<(u8, Option<u8>, u8)>,
    },
    DeregisterNode(u8),
    DeregisterService(u8, u8),
    DeregisterCheck(u8, u8),
    /// A session `x{id}` on a node, using one of its checks or none.
    SessionCreate {
        id: u8,
        node: u8,
        check: Option<u8>,
        delete: bool,
    },
    SessionDestroy(u8),
    /// A query `q{id}`, bound to the session `x{session}` or to none.
    QueryCreate {
        id: u8,
        session: Option<u8>,
    },
    QueryDelete(u8),
    /// A coordinate update for a node.
    Coordinate(u8),
    /// `lock` or `unlock` of key `k{key}` by session `x{session}`.
    Kv {
        op: &'static str,
        key: u8,
        session: u8,
    },
}

const STATUSES: [&str; 3] = ["passing", "warning", "critical"];

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (
            0..6u8,
            0..7u8,
            any::<bool>(),
            any::<bool>(),
            proptest::option::of((0..6u8, 0..4u8)),
            proptest::option::of((0..6u8, proptest::option::of(0..6u8), 0..3u8))
        )
            .prop_map(
                |(node, id, addr, skip_node_update, service, check)| Op::Register {
                    node,
                    id,
                    addr,
                    skip_node_update,
                    service,
                    check
                }
            ),
        (0..6u8).prop_map(Op::DeregisterNode),
        (0..6u8, 0..6u8).prop_map(|(n, s)| Op::DeregisterService(n, s)),
        (0..6u8, 0..6u8).prop_map(|(n, c)| Op::DeregisterCheck(n, c)),
        (0..3u8, 0..6u8, proptest::option::of(0..6u8), any::<bool>()).prop_map(
            |(id, node, check, delete)| Op::SessionCreate {
                id,
                node,
                check,
                delete
            }
        ),
        (0..3u8).prop_map(Op::SessionDestroy),
        (0..3u8, proptest::option::of(0..3u8))
            .prop_map(|(id, session)| Op::QueryCreate { id, session }),
        (0..3u8).prop_map(Op::QueryDelete),
        (0..6u8).prop_map(Op::Coordinate),
        (
            prop::sample::select(&["lock", "unlock", "set", "delete"][..]),
            0..3u8,
            0..3u8
        )
            .prop_map(|(op, key, session)| Op::Kv { op, key, session }),
    ]
}

/// Expected node names, addresses and IDs, by the number of the name without its spelling.
type Nodes = std::collections::BTreeMap<u8, (String, String, String)>;

/// Three nodes, each in two spellings: 0 and 3 are `n0` and `N0`. The first also changes its
/// length: `Ⱥ` has two bytes, `ⱥ` three.
fn node_name(n: u8) -> String {
    let id = n % 3;
    match (id, n < 3) {
        (0, true) => "ⱥ0".into(),
        (0, false) => "Ⱥ0".into(),
        (_, true) => format!("n{id}"),
        (_, false) => format!("N{id}"),
    }
}

fn address(addr: bool) -> String {
    if addr { "192.0.2.52" } else { "192.0.2.51" }.to_owned()
}

/// None for 0, else one of three IDs, each in two spellings.
fn node_id(id: u8) -> String {
    match id {
        0 => String::new(),
        1..=3 => format!("00000000-0000-4000-8000-00000000000{:x}", id + 9),
        _ => node_id(id - 3).to_uppercase(),
    }
}

/// Three IDs, each in two spellings; the first is that of the check that protects its node's ID
/// (`server.md` §5.6).
fn check_id(n: u8) -> String {
    match n {
        0 => "serfHealth".into(),
        1 | 2 => format!("c{n}"),
        3 => "SERFHEALTH".into(),
        _ => format!("C{}", n - 3),
    }
}

/// Three IDs, each in two spellings.
fn service_id(n: u8) -> String {
    format!("{}{}", if n < 3 { "s" } else { "S" }, n % 3)
}

/// Two names, each in two spellings.
fn service_name(n: u8) -> String {
    format!("{}{}", if n < 2 { "é" } else { "É" }, n % 2)
}

/// Applies `op` to `w`, and its effect on the nodes to `model`, as if it were not refused.
#[allow(clippy::too_many_lines, reason = "one arm per op")]
fn run(w: &mut Write<'_>, op: &Op, model: &mut Nodes) -> Result<(), StateError> {
    match op {
        Op::Register {
            node,
            id,
            addr,
            skip_node_update,
            ..
        } => {
            let n = node % 3;
            if !*skip_node_update || !model.contains_key(&n) {
                // A rename: the ID leaves its old name.
                let id = node_id(*id);
                model.retain(|_, (_, _, held)| held.is_empty() || !held.eq_ignore_ascii_case(&id));
                model.insert(n, (node_name(*node), address(*addr), id));
            }
        }
        Op::DeregisterNode(n) => {
            model.remove(&(n % 3));
        }
        _ => {}
    }
    match op {
        Op::Register {
            node,
            id,
            addr,
            skip_node_update,
            service: svc,
            check: chk,
        } => w.ensure_registration(&RegisterRequest {
            id: node_id(*id),
            address: address(*addr),
            skip_node_update: *skip_node_update,
            service: svc.and_then(|(id, name)| {
                service(&service_id(id), &service_name(name), &[&format!("t{id}")])
            }),
            check: chk.map(|(id, sid, st)| {
                Box::new(check(
                    &check_id(id),
                    &sid.map(service_id).unwrap_or_default(),
                    STATUSES[usize::from(st)],
                ))
            }),
            ..node_req(&node_name(*node))
        }),
        Op::DeregisterNode(n) => w.deregister(&DeregisterRequest {
            node: node_name(*n),
            ..DeregisterRequest::default()
        }),
        Op::DeregisterService(n, s) => w.deregister(&DeregisterRequest {
            node: node_name(*n),
            service_id: service_id(*s),
            ..DeregisterRequest::default()
        }),
        Op::DeregisterCheck(n, c) => w.deregister(&DeregisterRequest {
            node: node_name(*n),
            check_id: check_id(*c),
            ..DeregisterRequest::default()
        }),
        Op::SessionCreate {
            id,
            node,
            check,
            delete,
        } => w
            .session_apply(&SessionRequest {
                op: "create".into(),
                session: Session {
                    id: format!("x{id}"),
                    node: node_name(*node),
                    behavior: if *delete { "delete" } else { "release" }.into(),
                    node_checks: check.map(|c| vec![check_id(c)]),
                    ..Session::default()
                },
                ..SessionRequest::default()
            })
            .map(drop),
        Op::SessionDestroy(id) => w
            .session_apply(&SessionRequest {
                op: "destroy".into(),
                session: Session {
                    id: format!("x{id}"),
                    ..Session::default()
                },
                ..SessionRequest::default()
            })
            .map(drop),
        Op::QueryCreate { id, session } => w
            .prepared_query_apply(&PreparedQueryRequest {
                op: "create".into(),
                query: Some(Box::new(PreparedQuery {
                    id: query_id(*id),
                    name: format!("q{id}"),
                    session: session.map(|s| format!("x{s}")).unwrap_or_default(),
                    service: ServiceQuery {
                        service: "web".into(),
                        ..ServiceQuery::default()
                    },
                    ..PreparedQuery::default()
                })),
                ..PreparedQueryRequest::default()
            })
            .map(drop),
        Op::QueryDelete(id) => w
            .prepared_query_apply(&PreparedQueryRequest {
                op: "delete".into(),
                query: Some(Box::new(PreparedQuery {
                    id: query_id(*id),
                    ..PreparedQuery::default()
                })),
                ..PreparedQueryRequest::default()
            })
            .map(drop),
        Op::Coordinate(n) => {
            w.coordinate_batch_update(&[Coordinate {
                node: node_name(*n),
                coord: Some(Box::default()),
                ..Coordinate::default()
            }]);
            Ok(())
        }
        Op::Kv { op, key, session } => w
            .kvs_apply(&KVSRequest {
                op: (*op).into(),
                dir_ent: DirEntry {
                    key: format!("k{key}"),
                    session: format!("x{session}"),
                    value: Some(Bytes(vec![*session])),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            })
            .map(drop),
    }
}

fn query_id(n: u8) -> String {
    format!("00000000-0000-0000-0000-{n:012}")
}

/// No query is bound to a session that does not exist, none is missing from
/// its name, and every coordinate belongs to a node in the catalog.
fn check_queries(snap: &Snapshot) {
    for q in snap.prepared_queries() {
        assert!(
            q.session.is_empty() || snap.session(&q.session).is_some(),
            "{} bound to the gone session {}",
            q.name,
            q.session
        );
        assert_eq!(snap.prepared_query(&q.name).map(|f| &f.id), Some(&q.id));
    }
    for c in snap.coordinates() {
        assert!(
            snap.node(&c.node).is_some(),
            "coordinate of the gone {}",
            c.node
        );
    }
}

/// No lock is held by a session that does not exist, and every session's
/// node and checks exist, none of them critical.
fn check_sessions(snap: &Snapshot) {
    for e in snap.kv_list("").0 {
        assert!(
            e.session.is_empty() || snap.session(&e.session).is_some(),
            "{} held by the gone session {}",
            e.key,
            e.session
        );
    }
    let mut by_node = 0;
    for node in snap.nodes() {
        by_node += snap.node_sessions(&node.node).count();
    }
    assert_eq!(by_node, snap.sessions().count(), "node_sessions");
    for s in snap.sessions() {
        assert!(snap.node(&s.node).is_some(), "{} on a gone node", s.id);
        assert!(snap.node_sessions(&s.node).any(|t| t.id == s.id));
        for c in s.node_checks.iter().flatten() {
            let check = snap
                .node_checks(&s.node)
                .find(|k| folds_equal(&k.check_id, c));
            assert!(
                check.is_some_and(|k| k.status != "critical"),
                "{} uses {c}: {check:?}",
                s.id
            );
        }
    }
}

/// What a read of the service `name` answers: its index, and its instances with their checks.
fn answer(snap: &Snapshot, name: &str) -> (u64, impl PartialEq + std::fmt::Debug) {
    let rows: Vec<_> = snap
        .service_nodes(name)
        .map(|(n, s)| {
            let checks = ["", &s.id].map(|id| snap.bound_checks(&n.node, id).cloned());
            let [of_node, own] = checks.map(Iterator::collect::<Vec<_>>);
            (n.clone(), s.clone(), of_node, own)
        })
        .collect();
    (snap.service_index(name), rows)
}

/// Whatever else a read of a service with instances answers after a write than before it, its one
/// key hears of the write, and the index the read reports is this write's: else a blocked read would
/// miss it.
fn check_service_key(before: &Snapshot, after: &Snapshot) {
    for name in (0..3).map(service_name) {
        let had = before.service_nodes(&name).next().is_some();
        let has = after.service_nodes(&name).next().is_some();
        if (had || has) && answer(before, &name) != answer(after, &name) {
            let key = WatchKey::service_name(&name);
            assert_eq!(after.key_index(&key), after.index(), "{name}");
            assert_eq!(after.service_index(&name), after.index(), "{name}");
        }
    }
}

/// Every index read agrees with a scan of the primary tables.
fn check_indexes(snap: &Snapshot) {
    // A check can spell its node's name otherwise.
    let on = |node: &str, c: &HealthCheck| folds_equal(node, &c.node);
    // And its service's ID, when the service came again in another case.
    let bound = |node: &str, s: &NodeService, c: &HealthCheck| {
        on(node, c) && folds_equal(&s.id, &c.service_id)
    };
    let mut services: Vec<(String, std::sync::Arc<NodeService>)> = Vec::new();
    let mut checks = Vec::new();
    for node in snap.nodes() {
        services.extend(
            snap.node_services(&node.node)
                .map(|s| (node.node.clone(), s.clone())),
        );
        checks.extend(snap.node_checks(&node.node).cloned());
    }
    for name in snap.services().keys() {
        let got: Vec<_> = snap
            .service_nodes(name)
            .map(|(n, s)| (n.node.clone(), s.id.clone()))
            .collect();
        let want: Vec<_> = services
            .iter()
            .filter(|(_, s)| folds_equal(&s.service, name))
            .map(|(n, s)| (n.clone(), s.id.clone()))
            .collect();
        assert_eq!(got, want, "service_nodes({name})");
        let got: BTreeSet<_> = snap
            .service_checks(name)
            .map(|c| (c.node.clone(), c.check_id.clone()))
            .collect();
        let want: BTreeSet<_> = checks
            .iter()
            .filter(|c| {
                services
                    .iter()
                    .any(|(n, s)| bound(n, s, c) && folds_equal(&s.service, name))
            })
            .map(|c| (c.node.clone(), c.check_id.clone()))
            .collect();
        assert_eq!(got, want, "service_checks({name})");
    }
    let names: BTreeSet<_> = services.iter().map(|(_, s)| s.service.as_str()).collect();
    assert_eq!(names, snap.services().keys().copied().collect());
    for (c, m) in snap
        .nodes()
        .map(|n| (n.create_index, n.modify_index))
        .chain(
            services
                .iter()
                .map(|(_, s)| (s.create_index, s.modify_index)),
        )
        .chain(checks.iter().map(|c| (c.create_index, c.modify_index)))
    {
        assert!(0 < c && c <= m && m <= snap.index(), "indexes {c} {m}");
    }
    // Named entries exist exactly for the live service names and nodes.
    let mut entry_services = BTreeSet::new();
    let mut entry_nodes = BTreeSet::new();
    for (k, _) in snap.index_entries() {
        match k {
            IndexKey::Service(s) => entry_services.insert(s.as_str()),
            IndexKey::Node(n) => entry_nodes.insert(n.as_str()),
            _ => false,
        };
    }
    let folded: Vec<String> = names.iter().map(|n| fold(n)).collect();
    assert_eq!(entry_services, folded.iter().map(String::as_str).collect());
    let keys: Vec<String> = snap.nodes().map(|n| node_key(&n.node)).collect();
    assert_eq!(entry_nodes, keys.iter().map(String::as_str).collect());
    for status in STATUSES {
        let got: Vec<_> = snap
            .checks_in_state(status)
            .map(|c| (c.node.clone(), c.check_id.clone()))
            .collect();
        let want: Vec<_> = checks
            .iter()
            .filter(|c| c.status == status)
            .map(|c| (c.node.clone(), c.check_id.clone()))
            .collect();
        assert_eq!(got, want, "checks_in_state({status})");
    }
    assert_eq!(snap.checks_in_state("any").count(), checks.len());
    for c in &checks {
        assert!(
            c.service_id.is_empty() || services.iter().any(|(n, s)| bound(n, s, c)),
            "dangling {c:?}"
        );
    }
}

/// The state of `snap` built anew from its snapshot records, as a server that installs it has it.
fn rebuilt(snap: &Snapshot) -> Store {
    let mut r = Restore::new();
    for req in snap.register_records() {
        // Refused when two nodes hold one ID or one name.
        r.register(req).unwrap();
    }
    r.coordinates(snap.coordinates().map(|c| (**c).clone()).collect());
    for s in snap.sessions() {
        r.session((**s).clone());
    }
    for e in snap.kv_list("").0 {
        r.kv((*e).clone());
    }
    for t in snap.tombstones() {
        r.tombstone((**t).clone());
    }
    for q in snap.prepared_queries() {
        r.prepared_query((**q).clone());
    }
    for e in index_records(snap) {
        r.index(e);
    }
    let mut store = Store::new();
    r.install(&mut store, snap.index()).unwrap();
    store
}

proptest! {
    // req: STS-2, CAT-001, FSM-3
    #[test]
    fn ids_are_indexed(
        groups in proptest::collection::vec(proptest::collection::vec(op(), 1..=3), 1..30),
        restore_at in 1..30usize,
    ) {
        let mut store = Store::new();
        for (i, ops) in groups.iter().enumerate() {
            if i == restore_at && store.snapshot().index() > 0 {
                store = rebuilt(&store.snapshot());
            }
            let mut w = write(&mut store, i as u64 + 1).unwrap();
            if ops.iter().try_for_each(|op| run(&mut w, op, &mut Nodes::new())).is_ok() {
                // The rebuilt index comes from the nodes alone, so a live one that holds more or
                // less than theirs differs.
                let snap = w.commit();
                let fresh = rebuilt(&snap).snapshot();
                prop_assert_eq!(data(&snap), data(&fresh));
            }
        }
    }

    // req: STS-2, CAT-001, KV-001
    #[test]
    fn secondary_indexes_agree_with_primary(
        groups in proptest::collection::vec(proptest::collection::vec(op(), 1..=3), 1..30)
    ) {
        let mut store = Store::new();
        let mut model = Nodes::new();
        for (i, ops) in groups.iter().enumerate() {
            let before = store.snapshot();
            let mut w = write(&mut store, i as u64 + 1).unwrap();
            let mut next = model.clone();
            // A write with a rejected operation is dropped whole, as the FSM does.
            if ops.iter().try_for_each(|op| run(&mut w, op, &mut next)).is_ok() {
                let snap = w.commit();
                check_indexes(&snap);
                check_service_key(&before, &snap);
                check_sessions(&snap);
                check_queries(&snap);
                let got: BTreeSet<_> = snap
                    .nodes()
                    .map(|n| (n.node.clone(), n.address.clone(), n.id.clone()))
                    .collect();
                prop_assert_eq!(snap.nodes().count(), next.len());
                prop_assert_eq!(got, next.values().cloned().collect());
                model = next;
            }
        }
    }
}
