//! Rebuilding the state from snapshot records (FSM-3, BQ-2).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use unsu_state::{
    Data, IndexKey, KvRead, Restore, Snapshot, Store, Table, index_records, node_key, write,
};
use unsu_structs::{
    Coordinate, DirEntry, HealthCheck, IndexEntry, NodeService, PreparedQuery, RegisterRequest,
    ServiceQuery, Session, SessionRequest, TxnCheckOp, TxnOp, TxnRequest,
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
    assert_eq!(snap.index_entry(&IndexKey::service("web")), 5);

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
        ("n1", "00000000-0000-4000-8000-0000000000a1"),
        ("n1", "00000000-0000-4000-8000-0000000000a2"),
        ("n2", "00000000-0000-4000-8000-0000000000a1"),
        ("n3", ""),
        ("n4", ""),
    ] {
        r.register(node(name, id)).unwrap();
    }
    // ruling: M4d-Q109.
    let err = r
        .clone()
        .register(node("n5", "00000000-0000-4000-8000-0000000000a2"))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "nodes \"n1\" and \"n5\" of the snapshot both have the ID \"00000000-0000-4000-8000-0000000000a2\""
    );
    // server.md §5.6, `index-{1,2}.txt`: an ID in another case is the same.
    let err = r
        .clone()
        .register(node("n5", "00000000-0000-4000-8000-0000000000A2"))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "nodes \"n1\" and \"n5\" of the snapshot both have the ID \"00000000-0000-4000-8000-0000000000A2\""
    );
    // Two names that are one, whatever their IDs.
    for (name, id) in [
        ("N1", "00000000-0000-4000-8000-0000000000a2"),
        ("N1", "00000000-0000-4000-8000-0000000000a9"),
        ("N1", ""),
    ] {
        let err = r.clone().register(node(name, id)).unwrap_err();
        assert_eq!(
            err.to_string(),
            "nodes \"n1\" and \"N1\" of the snapshot have names that differ only in case"
        );
    }
    let mut store = Store::new();
    r.install(&mut store, 10).unwrap();
    // A write finds the restored ID: a rename.
    let mut w = write(&mut store, 11).unwrap();
    w.ensure_registration(&node("n5", "00000000-0000-4000-8000-0000000000a2"))
        .unwrap();
    let snap = w.commit();
    let names: Vec<_> = snap.nodes().map(|n| n.node.as_str()).collect();
    assert_eq!(names, ["n2", "n3", "n4", "n5"]);
}

// req: FSM-3, CAT-001, KV-001
#[test]
fn a_restored_node_whose_id_is_no_uuid_turns_critical() {
    // http-api.md §9.20 refuses the ID from a client; what is restored must still fail.
    let node = |status: &str| RegisterRequest {
        node: "n".into(),
        id: "nope".into(),
        address: "192.0.2.1".into(),
        skip_node_update: true,
        check: Some(Box::new(HealthCheck {
            status: status.into(),
            ..check("n", "serfHealth")
        })),
        ..RegisterRequest::default()
    };
    let mut r = Restore::new();
    r.register(node("passing")).unwrap();
    r.session(Session {
        id: SID.into(),
        node: "n".into(),
        node_checks: Some(vec!["serfHealth".into()]),
        ..Session::default()
    });
    let mut store = Store::new();
    let snap = r.install(&mut store, 10).unwrap();
    assert_eq!(snap.sessions().count(), 1);
    // As the leader marks a failed member.
    let mut w = write(&mut store, 11).unwrap();
    w.ensure_registration(&node("critical")).unwrap();
    let snap = w.commit();
    assert_eq!(snap.node_checks("n").next().unwrap().status, "critical");
    assert_eq!(snap.sessions().count(), 0);
}

/// The state of `snap` as a server that installs its records has it.
fn installed(snap: &Snapshot) -> Snapshot {
    let mut r = Restore::new();
    for req in snap.register_records() {
        r.register(req).unwrap();
    }
    r.coordinates(snap.coordinates().map(|c| (**c).clone()).collect());
    for s in snap.sessions() {
        r.session((**s).clone());
    }
    for e in index_records(snap) {
        r.index(e);
    }
    r.install(&mut Store::new(), snap.index()).unwrap()
}

/// `check` on `node`.
fn check(node: &str, id: &str) -> HealthCheck {
    HealthCheck {
        node: node.into(),
        check_id: id.into(),
        status: "passing".into(),
        ..HealthCheck::default()
    }
}

/// The service `id` (its name if empty) named `name`.
#[allow(clippy::unnecessary_wraps)] // a request's field
fn service(id: &str, name: &str) -> Option<Box<NodeService>> {
    Some(Box::new(NodeService {
        id: id.into(),
        service: name.into(),
        ..NodeService::default()
    }))
}

/// One write of [`case_change_installs_as_the_live_state`].
type Step = fn(&mut unsu_state::Write<'_>);

/// A registration of the node with ID `…11` as `name`.
fn req(name: &str) -> RegisterRequest {
    RegisterRequest {
        node: name.into(),
        id: "00000000-0000-4000-8000-000000000011".into(),
        address: "192.0.2.1".into(),
        ..RegisterRequest::default()
    }
}

// req: FSM-3, CAT-001
#[test]
fn case_change_installs_as_the_live_state() {
    // server.md §5.6, "What keeps the old spelling after a change of case"; snapshot.md §6.1.
    let mut store = Store::new();
    let steps: [(&str, Step); 6] = [
        ("registered", |w| {
            w.ensure_registration(&RegisterRequest {
                service: service("", "web"),
                checks: Some(vec![check("", "c1"), check("", "c9")]),
                ..req("Bb")
            })
            .unwrap();
            w.session_apply(&SessionRequest {
                op: "create".into(),
                session: Session {
                    id: SID.into(),
                    node: "Bb".into(),
                    ..Session::default()
                },
                ..SessionRequest::default()
            })
            .unwrap();
            w.coordinate_batch_update(&[Coordinate {
                node: "Bb".into(),
                coord: Some(Box::default()),
                ..Coordinate::default()
            }]);
        }),
        ("change of case", |w| {
            w.ensure_registration(&req("BB")).unwrap();
        }),
        ("SkipNodeUpdate", |w| {
            w.ensure_registration(&RegisterRequest {
                skip_node_update: true,
                check: Some(Box::new(check("", "c2"))),
                ..req("bB")
            })
            .unwrap();
        }),
        ("service and check IDs in another case", |w| {
            w.ensure_registration(&RegisterRequest {
                service: service("WEB", "Web"),
                check: Some(Box::new(check("", "C9"))),
                ..req("BB")
            })
            .unwrap();
        }),
        ("a second spelling of a service name", |w| {
            w.ensure_registration(&RegisterRequest {
                service: service("w2", "web"),
                check: Some(Box::new(HealthCheck {
                    service_id: "w2".into(),
                    ..check("", "w")
                })),
                ..req("BB")
            })
            .unwrap();
        }),
        ("Txn", |w| {
            let op = TxnOp {
                check: Some(Box::new(TxnCheckOp {
                    check: check("bb", "c3"),
                    verb: "set".into(),
                })),
                ..TxnOp::default()
            };
            w.txn(&TxnRequest {
                ops: Some(vec![op]),
                ..TxnRequest::default()
            })
            .unwrap();
        }),
    ];
    for (index, (what, step)) in (1..).zip(steps) {
        let mut w = write(&mut store, index).unwrap();
        step(&mut w);
        let live = w.commit();
        let (live, fresh): (&Data, &Data) = (&live, &installed(&live));
        assert_eq!(live, fresh, "{what}");
    }
    let snap = store.snapshot();
    let spelled: Vec<_> = snap.node_checks("bb").map(|c| &*c.node).collect();
    assert_eq!(spelled, ["Bb", "bB", "bb", "BB", "BB"]);
    assert_eq!(snap.node("bb").unwrap().node, "BB");

    // A check that names another node gets its record's name.
    let mut r = Restore::new();
    r.register(RegisterRequest {
        checks: Some(vec![check("elsewhere", "c1"), check("", "c2")]),
        ..req("BB")
    })
    .unwrap();
    let snap = r.install(&mut Store::new(), 1).unwrap();
    let spelled: Vec<_> = snap.node_checks("BB").map(|c| &*c.node).collect();
    assert_eq!(spelled, ["BB", "BB"]);
}

// req: FSM-3, CAT-001
#[test]
fn ids_that_differ_only_in_case_are_refused() {
    // ruling: M4d-Q111, as M4d-Q109 for names.
    let of_service = |id: &str, name: &str| RegisterRequest {
        service: service(id, name),
        ..req("n1")
    };
    let of_check = |id: &str| RegisterRequest {
        check: Some(Box::new(check("n1", id))),
        ..req("n1")
    };
    let mut r = Restore::new();
    // The last record of one ID wins.
    for record in [
        of_service("svc", "a"),
        of_service("svc", "b"),
        of_check("chk"),
        of_check("chk"),
    ] {
        r.register(record).unwrap();
    }
    let elsewhere = RegisterRequest {
        node: "n2".into(),
        id: "i2".into(),
        ..of_service("SVC", "a")
    };
    r.register(elsewhere).unwrap();
    for (record, kind, first, second) in [
        (of_service("SVC", "a"), "service", "svc", "SVC"),
        // An empty ID is the name.
        (of_service("", "Svc"), "service", "svc", "Svc"),
        (of_check("CHK"), "check", "chk", "CHK"),
    ] {
        let err = r.clone().register(record).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "{kind}s \"{first}\" and \"{second}\" on node \"n1\" of the snapshot have IDs that \
                 differ only in case"
            )
        );
    }
}

// req: SNAP-001, CAT-001
#[test]
fn a_service_name_in_two_spellings_has_one_index_record() {
    // ruling: M4d-Q111.
    let records = |snap: &Snapshot| -> Vec<(String, u64)> {
        let all = index_records(snap).into_iter();
        all.filter_map(|e| Some((e.key.strip_prefix("peer.~:service.")?.to_owned(), e.value)))
            .collect()
    };
    let record = |name: &str, value| (name.to_owned(), value);
    let mut store = Store::new();
    for (index, node, name) in [
        (1, "n1", "Web"),
        (2, "n2", "web"),
        (3, "n2", "api"),
        (4, "n1", "Zed"),
    ] {
        let mut w = write(&mut store, index).unwrap();
        w.ensure_registration(&RegisterRequest {
            node: node.into(),
            address: "192.0.2.1".into(),
            service: service("", name),
            ..RegisterRequest::default()
        })
        .unwrap();
        w.commit();
    }
    let live = store.snapshot();
    let want = [record("api", 3), record("Web", 2), record("Zed", 4)];
    let steady = |live: &Snapshot, want: &[(String, u64)]| {
        assert_eq!(records(live), want);
        assert_eq!(records(&installed(live)), want);
        let (live, fresh): (&Data, &Data) = (live, &installed(live));
        assert_eq!(live, fresh);
    };
    steady(&live, &want);
    // The first instance goes, on the live server and on one that installed its archive: both save
    // the spelling that is left.
    let mut other = Store::new();
    let mut r = Restore::new();
    for req in live.register_records() {
        r.register(req).unwrap();
    }
    for e in index_records(&live) {
        r.index(e);
    }
    r.install(&mut other, 4).unwrap();
    for store in [&mut store, &mut other] {
        let mut w = write(store, 5).unwrap();
        w.delete_service("n1", "web");
        let snap = w.commit();
        steady(
            &snap,
            &[record("api", 3), record("web", 5), record("Zed", 4)],
        );
    }
    assert_eq!(
        index_records(&store.snapshot()),
        index_records(&other.snapshot())
    );

    // An archive with a record for each spelling: the later change, in any order.
    for values in [[7, 9], [9, 7]] {
        let mut r = Restore::new();
        for (name, value) in ["web", "Web"].into_iter().zip(values) {
            let key = format!("peer.~:service.{name}");
            r.index(IndexEntry { key, value });
        }
        let snap = r.install(&mut Store::new(), 10).unwrap();
        assert_eq!(snap.index_entry(&IndexKey::service("WEB")), 9);
    }
}

// req: SNAP-001, CAT-001
#[test]
fn records_are_in_the_order_of_names_without_case() {
    // snapshot.md §6.1, its table: the names in the order of their registration, then the same
    // IDs in another case; `d-é` and `D-É` are not in it.
    let mut store = Store::new();
    let set = |store: &mut Store, index: u64, names: &[(&str, &str)]| {
        let mut w = write(store, index).unwrap();
        for (name, id) in names {
            w.ensure_registration(&RegisterRequest {
                node: (*name).into(),
                id: format!("00000000-0000-4000-8000-00000000000{id}"),
                address: "192.0.2.1".into(),
                ..RegisterRequest::default()
            })
            .unwrap();
        }
        w.commit()
    };
    let nodes = |snap: &Snapshot| -> Vec<String> {
        let records: Vec<_> = snap.register_records().map(|r| r.node).collect();
        let indexes: Vec<_> = index_records(snap)
            .into_iter()
            .filter_map(|e| Some(e.key.strip_prefix("peer.~:node.")?.to_owned()))
            .collect();
        assert_eq!(records, indexes);
        records
    };
    let names = [
        ("Bb", "1"),
        ("aa", "2"),
        ("Cc", "3"),
        ("solo", "4"),
        ("d-é", "5"),
    ];
    let snap = set(&mut store, 1, &names);
    assert_eq!(nodes(&snap), ["aa", "Bb", "Cc", "d-é", "solo"]);
    let snap = set(&mut store, 2, &[("BB", "1"), ("AA", "2"), ("D-É", "5")]);
    assert_eq!(nodes(&snap), ["AA", "BB", "Cc", "D-É", "solo"]);
    assert_eq!(snap.index_entry(&IndexKey::Node(node_key("BB"))), 2);
}
