//! Rebuilding the state from snapshot records (FSM-3, BQ-2).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use unsu_state::{IndexKey, KvRead, Restore, Store, Table, index_records, write};
use unsu_structs::{
    DirEntry, HealthCheck, IndexEntry, NodeService, PreparedQuery, RegisterRequest, ServiceQuery,
    Session,
};

const SID: &str = "11111111-2222-3333-4444-555555555555";
const QID: &str = "99999999-2222-3333-4444-555555555555";

fn index(key: &str, value: u64) -> IndexEntry {
    IndexEntry {
        key: key.into(),
        value,
    }
}

fn restore(index_records: &[(&str, u64)]) -> Restore {
    let mut r = Restore::new();
    r.register(RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.1".into(),
        create_index: 3,
        modify_index: 4,
        ..RegisterRequest::default()
    })
    .unwrap();
    for (k, v) in index_records {
        r.index(index(k, *v));
    }
    r.opaque(13, &[0x80]);
    r
}

// req: FSM-3, BQ-2
#[test]
fn restore_files_index_records_and_installs_at_any_index() {
    let records = [
        ("nodes", 4),
        ("peer.~:node.n1", 4),
        ("peer.~:nodes", 999),
        ("connect-ca-roots", 2),
    ];
    let mut store = Store::new();
    write(&mut store, 50).unwrap().commit();
    assert!(restore(&records).install(&mut store, 0).is_err(), "index 0");
    assert_eq!(store.snapshot().index(), 50);

    // Backwards from 50 to 10.
    let snap = restore(&records).install(&mut store, 10).unwrap();
    assert_eq!(snap.index(), 10);
    assert_eq!(snap.node("n1").unwrap().modify_index, 4);
    assert_eq!(snap.table_index(Table::Nodes), 4);
    assert_eq!(snap.index_entry(&IndexKey::Node("n1".into())), 4);
    assert_eq!(
        snap.other_index_entries().collect::<Vec<_>>(),
        [("connect-ca-roots", 2)]
    );
    assert_eq!(
        snap.opaque_records().collect::<Vec<_>>(),
        [(13, &[0x80][..])]
    );
    // The mirror is not restored: the save derives it from `nodes`.
    let names: Vec<_> = index_records(&snap)
        .into_iter()
        .map(|e| (e.key, e.value))
        .collect();
    assert_eq!(
        names,
        [
            ("connect-ca-roots".to_owned(), 2),
            ("nodes".to_owned(), 4),
            ("peer.~:node.n1".to_owned(), 4),
            ("peer.~:nodes".to_owned(), 4),
        ]
    );
}

// req: FSM-3
#[test]
fn restored_objects_join_every_secondary_index() {
    let mut r = Restore::new();
    let node = RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.1".into(),
        ..RegisterRequest::default()
    };
    r.register(node.clone()).unwrap();
    r.register(RegisterRequest {
        service: Some(Box::new(NodeService {
            service: "web".into(),
            create_index: 5,
            modify_index: 5,
            ..NodeService::default()
        })),
        checks: Some(vec![HealthCheck {
            node: "elsewhere".into(),
            check_id: "c1".into(),
            service_id: "web".into(),
            service_name: "web".into(),
            status: "passing".into(),
            ..HealthCheck::default()
        }]),
        ..node
    })
    .unwrap();
    r.session(Session {
        id: SID.into(),
        node: "n1".into(),
        behavior: "release".into(),
        ..Session::default()
    });
    r.kv(DirEntry {
        key: "lock".into(),
        session: SID.into(),
        lock_index: 1,
        create_index: 7,
        modify_index: 7,
        ..DirEntry::default()
    });
    r.prepared_query(PreparedQuery {
        id: QID.into(),
        name: "q".into(),
        session: SID.into(),
        service: ServiceQuery {
            service: "web".into(),
            ..ServiceQuery::default()
        },
        ..PreparedQuery::default()
    });
    r.index(index("peer.~:service.web", 5));
    let mut store = Store::new();
    let snap = r.install(&mut store, 10).unwrap();

    let (n, s) = snap.service_nodes("web").next().unwrap();
    assert_eq!(
        (n.node.as_str(), s.id.as_str(), s.create_index),
        ("n1", "web", 5)
    );
    // The check belongs to the record's node, under its service.
    assert_eq!(snap.service_checks("web").count(), 1);
    assert_eq!(snap.checks_in_state("passing").next().unwrap().node, "n1");
    assert_eq!(snap.node_sessions("n1").count(), 1);
    assert_eq!(snap.prepared_query("q").unwrap().id, QID);
    assert_eq!(snap.service_index("web"), 5);
    assert_eq!(snap.index_entry(&IndexKey::Service("web".into())), 5);

    // Writes after the restore find the restored indexes: the session's
    // invalidation frees its lock and takes its query along.
    let mut w = write(&mut store, 11).unwrap();
    w.invalidate_session(SID);
    let snap = w.commit();
    assert_eq!(snap.kv_get("lock").0.unwrap().session, "");
    assert!(snap.prepared_query("q").is_none());
    // A delete of the node removes the restored service and check.
    let mut w = write(&mut store, 12).unwrap();
    w.delete_node("n1");
    let snap = w.commit();
    assert_eq!(snap.service_nodes("web").count(), 0);
    assert_eq!(snap.checks_in_state("any").count(), 0);
}

// req: FSM-3, CAT-001
#[test]
fn a_restored_service_keeps_a_meta_over_the_limits() {
    // ruling: M4d-Q78: the limits of http-api.md §4.3.1 bind writes, not archives.
    let meta: IndexMap<String, String> = (0..65)
        .map(|i| (format!("a.{i}"), "v".repeat(513)))
        .collect();
    let mut r = Restore::new();
    r.register(RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.1".into(),
        service: Some(Box::new(NodeService {
            id: "s1".into(),
            service: "s1".into(),
            meta: Some(meta.clone()),
            ..NodeService::default()
        })),
        ..RegisterRequest::default()
    })
    .unwrap();
    let mut store = Store::new();
    let snap = r.install(&mut store, 10).unwrap();
    let kept = snap.node_service("n1", "s1").unwrap();
    assert_eq!(kept.meta, Some(meta));
}

// req: FSM-3, CAT-001
#[test]
fn restored_ids_are_indexed_and_name_one_node() {
    let node = |name: &str, id: &str| RegisterRequest {
        node: name.into(),
        id: id.into(),
        address: "192.0.2.1".into(),
        ..RegisterRequest::default()
    };
    let mut r = Restore::new();
    // The last record of a node wins, its ID included; nodes without an ID do not collide.
    for (name, id) in [
        ("n1", "i1"),
        ("n1", "i2"),
        ("n2", "i1"),
        ("n3", ""),
        ("n4", ""),
    ] {
        r.register(node(name, id)).unwrap();
    }
    // ruling: M4d-Q109.
    let err = r.clone().register(node("n5", "i2")).unwrap_err();
    assert_eq!(
        err.to_string(),
        "nodes \"n1\" and \"n5\" of the snapshot both have the ID \"i2\""
    );
    let mut store = Store::new();
    r.install(&mut store, 10).unwrap();
    // A write finds the restored ID: a rename.
    let mut w = write(&mut store, 11).unwrap();
    w.ensure_registration(&node("n5", "i2")).unwrap();
    let snap = w.commit();
    let names: Vec<_> = snap.nodes().map(|n| n.node.as_str()).collect();
    assert_eq!(names, ["n2", "n3", "n4", "n5"]);
}
