//! Sessions: create and destroy, validation with Consul's texts, and
//! invalidation by node and check deletes and by a critical check
//! (KV-001, CAT-001; `http-api.md` §3.7, §4.6).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use kiyome_state::WatchSet;
use proptest::prelude::*;
use unsu_state::{
    KvRead, Snapshot, StateError, Store, Table, TableIndexFor, WatchKey, Write, index_records,
    write,
};
use unsu_structs::go::Bytes;
use unsu_structs::{
    DeregisterRequest, DirEntry, HealthCheck, KVSRequest, Node, NodeService, RegisterRequest,
    ServiceCheck, Session, SessionRequest,
};

fn apply<T>(
    store: &mut Store,
    index: u64,
    f: impl FnOnce(&mut Write<'_>) -> Result<T, StateError>,
) -> Result<(T, Snapshot), StateError> {
    let mut w = write(store, index).unwrap();
    let out = f(&mut w)?;
    Ok((out, w.commit()))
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

/// Registers `node` with a `serfHealth` check of `status`, a service `web1`
/// and its check `web-check`, at `index`.
fn node(store: &mut Store, index: u64, node: &str, status: &str) {
    let r = RegisterRequest {
        node: node.into(),
        address: "192.0.2.51".into(),
        service: Some(Box::new(NodeService {
            id: "web1".into(),
            service: "web".into(),
            ..NodeService::default()
        })),
        checks: Some(vec![
            check("serfHealth", "", status),
            check("web-check", "web1", "passing"),
        ]),
        ..RegisterRequest::default()
    };
    apply(store, index, |w| w.ensure_registration(&r)).unwrap();
}

fn create(session: Session) -> SessionRequest {
    SessionRequest {
        op: "create".into(),
        session,
        ..SessionRequest::default()
    }
}

fn sess(id: &str, node: &str, behavior: &str, node_checks: &[&str]) -> Session {
    Session {
        id: id.into(),
        node: node.into(),
        behavior: behavior.into(),
        node_checks: Some(node_checks.iter().map(|c| (*c).to_owned()).collect()),
        ..Session::default()
    }
}

fn open(store: &mut Store, index: u64, s: Session) -> Snapshot {
    apply(store, index, |w| w.session_apply(&create(s)))
        .unwrap()
        .1
}

fn lock(store: &mut Store, index: u64, key: &str, session: &str) {
    let r = KVSRequest {
        op: "lock".into(),
        dir_ent: DirEntry {
            key: key.into(),
            session: session.into(),
            value: Some(Bytes(b"held".to_vec())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    };
    assert!(apply(store, index, |w| w.kvs_apply(&r)).unwrap().0);
}

fn ids(snap: &Snapshot) -> Vec<String> {
    snap.sessions().map(|s| s.id.clone()).collect()
}

fn holder(snap: &Snapshot, key: &str) -> Option<String> {
    snap.kv_get(key).0.map(|e| e.session.clone())
}

fn register_check(store: &mut Store, index: u64, node: &str, c: HealthCheck) {
    let r = RegisterRequest {
        node: node.into(),
        skip_node_update: true,
        check: Some(Box::new(c)),
        ..RegisterRequest::default()
    };
    apply(store, index, |w| w.ensure_registration(&r)).unwrap();
}

// req: KV-001, CAT-001
#[test]
fn session_create_reads_and_destroy() {
    let mut store = Store::new();
    node(&mut store, 1, "n1", "passing");
    node(&mut store, 2, "n2", "passing");
    let (id, snap) = apply(&mut store, 3, |w| {
        w.session_apply(&create(Session {
            lock_delay: 15_000_000_000,
            ..sess("s1", "n1", "", &["serfHealth"])
        }))
    })
    .unwrap();
    assert_eq!(id, "s1");
    let s = snap.session("s1").unwrap();
    // An empty Behavior is `release` (`session` recording, create-defaults).
    assert_eq!(s.behavior, "release");
    assert_eq!((s.create_index, s.modify_index), (3, 3));
    assert_eq!(s.lock_delay, 15_000_000_000);
    assert_eq!(snap.table_index_for(&[Table::Sessions]), 3);

    let snap = open(
        &mut store,
        4,
        Session {
            ttl: "10s".into(),
            service_checks: Some(vec![ServiceCheck {
                id: "web-check".into(),
                namespace: String::new(),
            }]),
            ..sess("s0", "n2", "delete", &[])
        },
    );
    assert_eq!(ids(&snap), ["s0", "s1"]);
    let on_n1: Vec<&str> = snap.node_sessions("n1").map(|s| s.id.as_str()).collect();
    assert_eq!(on_n1, ["s1"]);
    assert_eq!(snap.node_sessions("nope").count(), 0);

    let mut set = WatchSet::new();
    set.key(&WatchKey::Session("s1".into()));
    let (out, snap) = apply(&mut store, 5, |w| {
        w.session_apply(&SessionRequest {
            op: "destroy".into(),
            session: Session {
                id: "s1".into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        })
    })
    .unwrap();
    assert_eq!(out, "");
    assert!(set.changed_after(&snap, 4));
    assert_eq!(ids(&snap), ["s0"]);
    assert_eq!(snap.node_sessions("n1").count(), 0);
    assert_eq!(snap.table_index_for(&[Table::Sessions]), 5);

    // Destroying an unknown session is no error and writes nothing.
    let ((), snap) = apply(&mut store, 6, |w| {
        w.invalidate_session("s1");
        Ok(())
    })
    .unwrap();
    assert_eq!(snap.table_index_for(&[Table::Sessions]), 5);
}

// req: KV-001, CAT-001
#[test]
fn session_ttl_minimum_is_enforced() {
    let mut store = Store::new();
    node(&mut store, 1, "n1", "passing");
    let fail = |store: &mut Store, s: Session| {
        let next = store.snapshot().index() + 1;
        apply(store, next, |w| w.session_apply(&create(s)))
            .unwrap_err()
            .to_string()
    };
    let with_ttl = |ttl: &str| Session {
        ttl: ttl.into(),
        ..sess("s1", "n1", "release", &[])
    };
    assert_eq!(
        fail(&mut store, with_ttl("1s")),
        "Invalid Session TTL '1000000000', must be between [10s=24h0m0s]"
    );
    assert_eq!(
        fail(&mut store, with_ttl("24h0m1s")),
        "Invalid Session TTL '86401000000000', must be between [10s=24h0m0s]"
    );
    assert_eq!(
        fail(&mut store, with_ttl("abc")),
        "time: invalid duration \"abc\""
    );
    for ok in ["10s", "24h", "", "0s"] {
        let mut w = write(&mut store, 2).unwrap();
        assert_eq!(
            w.session_apply(&create(with_ttl(ok))).unwrap(),
            "s1",
            "{ok}"
        );
    }

    // The other recorded validation texts.
    assert_eq!(
        fail(&mut store, sess("s1", "n1", "explode", &[])),
        "Invalid Behavior setting 'explode'"
    );
    assert_eq!(
        fail(&mut store, sess("s1", "nope", "release", &[])),
        "Missing node registration"
    );
    assert_eq!(
        fail(&mut store, sess("s1", "n1", "release", &["nope"])),
        "Missing check 'nope' registration"
    );
    let svc = Session {
        service_checks: Some(vec![ServiceCheck {
            id: "nope".into(),
            namespace: String::new(),
        }]),
        ..sess("s1", "n1", "release", &[])
    };
    assert_eq!(fail(&mut store, svc), "Missing check 'nope' registration");
    assert_eq!(
        fail(&mut store, sess("", "n1", "release", &[])),
        "invalid session ID \"\""
    );
    open(&mut store, 2, sess("s1", "n1", "release", &[]));
    assert_eq!(
        fail(&mut store, sess("s1", "n1", "release", &[])),
        "invalid session ID \"s1\""
    );
}

// req: KV-001, CAT-001
#[test]
fn node_deregister_invalidates_its_sessions() {
    let mut store = Store::new();
    node(&mut store, 1, "n1", "passing");
    node(&mut store, 2, "n2", "passing");
    open(&mut store, 3, sess("rel", "n1", "release", &["serfHealth"]));
    open(&mut store, 4, sess("del", "n1", "delete", &[]));
    open(
        &mut store,
        5,
        sess("other", "n2", "release", &["serfHealth"]),
    );
    lock(&mut store, 6, "k/rel", "rel");
    lock(&mut store, 7, "k/del", "del");
    lock(&mut store, 8, "k/other", "other");

    let ((), snap) = apply(&mut store, 9, |w| {
        w.deregister(&DeregisterRequest {
            node: "n1".into(),
            ..DeregisterRequest::default()
        })
    })
    .unwrap();
    assert_eq!(ids(&snap), ["other"]);
    assert_eq!(snap.node_sessions("n1").count(), 0);
    // `release` frees its key, `delete` deletes it (with a tombstone).
    let e = snap.kv_get("k/rel").0.unwrap();
    assert_eq!(
        (e.session.as_str(), e.lock_index, e.modify_index),
        ("", 1, 9)
    );
    assert_eq!(snap.kv_get("k/del").0, None);
    let tomb: Vec<&str> = snap.tombstones().map(|t| t.key.as_str()).collect();
    assert_eq!(tomb, ["k/del"]);
    assert_eq!(holder(&snap, "k/other").unwrap(), "other");
    // One write: the session and KV indexes move together.
    assert_eq!(snap.table_index_for(&[Table::Sessions]), 9);
    assert_eq!(snap.kv_list("k/").1, 9);
}

// req: KV-001, CAT-001
#[test]
fn a_rename_ends_sessions_by_their_behavior_and_lock_delay() {
    // server.md §5.6, "Sessions with `Behavior` `delete`, lock delay and prepared queries across
    // a rename" (NI-M): as a deregistration of the node.
    let set = |store: &mut Store, index: u64, name: &str| {
        apply(store, index, |w| {
            w.set_now(1_000);
            w.ensure_node(Node {
                node: name.into(),
                id: "i1".into(),
                ..Node::default()
            })
        })
        .unwrap()
        .1
    };
    let mut store = Store::new();
    set(&mut store, 1, "n1");
    for (index, id, behavior) in [(2, "rel", "release"), (4, "del", "delete")] {
        let s = Session {
            lock_delay: 20_000,
            ..sess(id, "n1", behavior, &[])
        };
        open(&mut store, index, s);
        lock(&mut store, index + 1, &format!("k/{id}"), id);
    }
    let snap = set(&mut store, 6, "n2");
    assert_eq!(ids(&snap), Vec::<String>::new());
    assert_eq!(holder(&snap, "k/rel").unwrap(), "");
    assert_eq!(holder(&snap, "k/del"), None);
    let tomb: Vec<&str> = snap.tombstones().map(|t| t.key.as_str()).collect();
    assert_eq!(tomb, ["k/del"]);
    for key in ["k/rel", "k/del"] {
        assert!(snap.kv_lock_delayed(key, 20_999), "{key}");
        assert!(!snap.kv_lock_delayed(key, 21_000), "{key}");
    }
}

// req: KV-001, CAT-001
#[test]
fn a_session_names_its_checks_in_any_case() {
    // server.md §5.6 (`fold-{1,2}.txt`).
    let mut store = Store::new();
    node(&mut store, 1, "n1", "passing");
    open(&mut store, 2, sess("s", "n1", "release", &["SERFhealth"]));
    register_check(&mut store, 3, "n1", check("serfhealth", "", "critical"));
    assert_eq!(ids(&store.snapshot()), Vec::<String>::new());
    let critical = sess("s", "n1", "release", &["serfHealth"]);
    let err = apply(&mut store, 4, |w| w.session_apply(&create(critical))).unwrap_err();
    assert_eq!(err, StateError::CriticalCheck("serfHealth".into()));
    // http-api.md §9.14
    let unnamed = sess("s", "n1", "release", &[""]);
    let err = apply(&mut store, 4, |w| w.session_apply(&create(unnamed))).unwrap_err();
    assert_eq!(err, StateError::UnnamedCheck);
}

// req: KV-001, CAT-001
#[test]
fn check_critical_invalidates_sessions_using_it() {
    let mut store = Store::new();
    node(&mut store, 1, "n1", "passing");
    open(
        &mut store,
        2,
        sess("node-check", "n1", "release", &["serfHealth"]),
    );
    open(
        &mut store,
        3,
        Session {
            service_checks: Some(vec![ServiceCheck {
                id: "web-check".into(),
                namespace: String::new(),
            }]),
            ..sess("svc-check", "n1", "release", &[])
        },
    );
    open(
        &mut store,
        4,
        Session {
            checks: Some(vec!["serfHealth".into()]),
            ..sess("legacy", "n1", "release", &[])
        },
    );
    open(&mut store, 5, sess("no-check", "n1", "release", &[]));
    lock(&mut store, 6, "k/a", "node-check");

    // A warning keeps the sessions; critical invalidates those using the check.
    register_check(&mut store, 7, "n1", check("serfHealth", "", "warning"));
    assert_eq!(store.snapshot().sessions().count(), 4);
    register_check(&mut store, 8, "n1", check("serfHealth", "", "critical"));
    let snap = store.snapshot();
    assert_eq!(ids(&snap), ["no-check", "svc-check"]);
    assert_eq!(holder(&snap, "k/a").unwrap(), "");
    assert_eq!(snap.table_index_for(&[Table::Sessions]), 8);

    // A session cannot use a critical check.
    let err = apply(&mut store, 9, |w| {
        w.session_apply(&create(sess("late", "n1", "release", &["serfHealth"])))
    })
    .unwrap_err();
    assert_eq!(err.to_string(), "Check 'serfHealth' is in critical state");

    // Deleting a check invalidates the sessions using it, also a service
    // check that goes with its service.
    let ((), snap) = apply(&mut store, 9, |w| {
        w.deregister(&DeregisterRequest {
            node: "n1".into(),
            service_id: "web1".into(),
            ..DeregisterRequest::default()
        })
    })
    .unwrap();
    assert_eq!(ids(&snap), ["no-check"]);
}

const N: u64 = 3000;

// req: KV-001
#[test]
fn destroying_a_session_with_many_locks_delays_exactly_those_keys() {
    let mut store = Store::new();
    node(&mut store, 1, "n1", "passing");
    let mut s = sess("s1", "n1", "release", &[]);
    s.lock_delay = 5_000_000_000;
    open(&mut store, 2, s);
    for i in 0..N {
        lock(&mut store, 3 + i, &format!("many/{i}"), "s1");
    }
    let destroy = SessionRequest {
        op: "destroy".into(),
        session: Session {
            id: "s1".into(),
            ..Session::default()
        },
        ..SessionRequest::default()
    };
    let (_, snap) = apply(&mut store, 4000, |w| {
        w.set_now(1_000);
        w.session_apply(&destroy)
    })
    .unwrap();
    for i in 0..N {
        assert!(snap.kv_lock_delayed(&format!("many/{i}"), 1_000));
        assert_eq!(holder(&snap, &format!("many/{i}")).as_deref(), Some(""));
    }
    assert!(!snap.kv_lock_delayed("many/3000", 1_000));
}

/// One write of the properties below, over nodes `n1`..`n3`, their checks `c1` and `c2`, also
/// spelled `C1` and `C2`, their services `a` and `b`, sessions `s1`..`s4` and keys `k1`..`k4`.
#[derive(Debug, Clone)]
enum Op {
    /// A session on a node, using a subset of its checks, `delete` or `release`.
    Create {
        id: u8,
        node: u8,
        checks: (bool, bool),
        delete: bool,
    },
    Destroy(u8),
    /// A KV `lock`, `unlock` or `delete` of a key by a session.
    Kv {
        op: &'static str,
        key: u8,
        id: u8,
    },
    /// A check registered with a status (the node with it, when missing).
    Status {
        node: u8,
        check: &'static str,
        status: u8,
    },
    /// A service registered with a name.
    Service {
        node: u8,
        id: u8,
        name: &'static str,
    },
    ServiceDelete {
        node: u8,
        id: u8,
    },
    CheckDelete {
        node: u8,
        check: &'static str,
    },
    Deregister(u8),
}

fn op() -> impl Strategy<Value = Op> {
    let check = || prop::sample::select(&["c1", "C1", "c2", "C2"][..]);
    prop_oneof![
        (1..=4u8, 1..=3u8, any::<(bool, bool)>(), any::<bool>()).prop_map(
            |(id, node, checks, delete)| Op::Create {
                id,
                node,
                checks,
                delete
            }
        ),
        (1..=4u8).prop_map(Op::Destroy),
        (
            prop::sample::select(&["lock", "unlock", "delete"][..]),
            1..=4u8,
            1..=4u8
        )
            .prop_map(|(op, key, id)| Op::Kv { op, key, id }),
        (1..=3u8, check(), 0..3u8).prop_map(|(node, check, status)| Op::Status {
            node,
            check,
            status
        }),
        (1..=3u8, 1..=2u8, prop::sample::select(&["a", "b"][..]))
            .prop_map(|(node, id, name)| Op::Service { node, id, name }),
        (1..=3u8, 1..=2u8).prop_map(|(node, id)| Op::ServiceDelete { node, id }),
        (1..=3u8, check()).prop_map(|(node, check)| Op::CheckDelete { node, check }),
        (1..=3u8).prop_map(Op::Deregister),
    ]
}

fn run(w: &mut Write<'_>, op: &Op) -> Result<(), StateError> {
    match op {
        Op::Create {
            id,
            node,
            checks,
            delete,
        } => {
            let used = [(checks.0, "c1"), (checks.1, "c2")];
            let used = used
                .iter()
                .filter(|(on, _)| *on)
                .map(|(_, c)| *c)
                .collect::<Vec<_>>();
            let behavior = if *delete { "delete" } else { "release" };
            let s = sess(&format!("s{id}"), &format!("n{node}"), behavior, &used);
            w.session_apply(&create(s)).map(drop)
        }
        Op::Destroy(id) => w
            .session_apply(&SessionRequest {
                op: "destroy".into(),
                session: Session {
                    id: format!("s{id}"),
                    ..Session::default()
                },
                ..SessionRequest::default()
            })
            .map(drop),
        Op::Kv { op, key, id } => w
            .kvs_apply(&KVSRequest {
                op: (*op).into(),
                dir_ent: DirEntry {
                    key: format!("k{key}"),
                    session: format!("s{id}"),
                    value: Some(Bytes(vec![*id])),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            })
            .map(drop),
        Op::Status {
            node,
            check: c,
            status,
        } => w.ensure_registration(&RegisterRequest {
            node: format!("n{node}"),
            address: "192.0.2.51".into(),
            check: Some(Box::new(check(
                c,
                "",
                ["passing", "warning", "critical"][usize::from(*status)],
            ))),
            ..RegisterRequest::default()
        }),
        Op::Service { node, id, name } => w.ensure_registration(&RegisterRequest {
            node: format!("n{node}"),
            address: "192.0.2.51".into(),
            service: Some(Box::new(NodeService {
                id: id.to_string(),
                service: (*name).into(),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        }),
        Op::ServiceDelete { node, id } => w.deregister(&DeregisterRequest {
            node: format!("n{node}"),
            service_id: id.to_string(),
            ..DeregisterRequest::default()
        }),
        Op::CheckDelete { node, check } => w.deregister(&DeregisterRequest {
            node: format!("n{node}"),
            check_id: (*check).into(),
            ..DeregisterRequest::default()
        }),
        Op::Deregister(node) => w.deregister(&DeregisterRequest {
            node: format!("n{node}"),
            ..DeregisterRequest::default()
        }),
    }
}

/// Whether the node of `s` exists with each check that `s` lists registered and not `critical`.
fn is_valid(snap: &Snapshot, s: &Session) -> bool {
    let holds = |c: &String| {
        let mut on_node = snap.node_checks(&s.node);
        on_node.any(|k| k.check_id.eq_ignore_ascii_case(c) && k.status != "critical")
    };
    snap.node(&s.node).is_some() && s.node_checks.iter().flatten().all(holds)
}

/// Every lock names a session in the state, and every session is valid.
fn no_invalid_holder(snap: &Snapshot) -> Result<(), TestCaseError> {
    for e in snap.kv_list("").0 {
        prop_assert!(
            e.session.is_empty() || snap.session(&e.session).is_some(),
            "{} held by the gone session {}",
            e.key,
            e.session
        );
    }
    for s in snap.sessions() {
        prop_assert!(is_valid(snap, s), "{s:?}");
    }
    Ok(())
}

/// What a client can see of the state, with every index from `start` on as `start`.
fn seen(snap: &Snapshot, start: u64) -> String {
    let indexes: Vec<_> = index_records(snap)
        .into_iter()
        .map(|e| (e.key, e.value.min(start)))
        .collect();
    let names = ["a", "b"].map(|name| snap.service_index(name).min(start));
    let at = |create: &mut u64, modify: &mut u64| {
        (*create, *modify) = ((*create).min(start), (*modify).min(start));
    };
    let mut records: Vec<_> = snap.register_records().collect();
    for r in &mut records {
        at(&mut r.create_index, &mut r.modify_index);
        if let Some(s) = &mut r.service {
            at(&mut s.create_index, &mut s.modify_index);
        }
        if let Some(c) = &mut r.check {
            at(&mut c.create_index, &mut c.modify_index);
        }
    }
    let mut sessions: Vec<_> = snap.sessions().map(|s| (**s).clone()).collect();
    for s in &mut sessions {
        at(&mut s.create_index, &mut s.modify_index);
    }
    let kvs = snap
        .kv_list("")
        .0
        .into_iter()
        .chain(snap.tombstones().cloned());
    let mut kvs: Vec<_> = kvs.map(|e| (*e).clone()).collect();
    for e in &mut kvs {
        at(&mut e.create_index, &mut e.modify_index);
    }
    format!("{indexes:?}\n{names:?}\n{records:?}\n{sessions:?}\n{kvs:?}")
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // req: KV-001
    // spec 05 §3: no lock outlives the session that holds it, and no session outlives its node
    // or a check it uses going critical or away.
    #[test]
    fn property_no_lock_is_held_by_an_invalid_session(
        ops in proptest::collection::vec(op(), 1..=40)
    ) {
        let mut store = Store::new();
        for (index, op) in (1..).zip(&ops) {
            let mut w = write(&mut store, index).unwrap();
            // A refused write is dropped whole, as the FSM does.
            if run(&mut w, op).is_ok() {
                no_invalid_holder(&w.commit())?;
            }
        }
    }

    // req: KV-001, CAT-001
    // A session ends only with its node, a check it uses, or by its own destroy.
    #[test]
    fn property_a_valid_session_stays(ops in proptest::collection::vec(op(), 1..=40)) {
        let mut store = Store::new();
        for (index, op) in (1..).zip(&ops) {
            let before = store.snapshot();
            let mut w = write(&mut store, index).unwrap();
            if run(&mut w, op).is_err() {
                continue;
            }
            let after = w.commit();
            for s in before.sessions().filter(|s| is_valid(&after, s)) {
                let destroyed = matches!(op, Op::Destroy(id) if s.id == format!("s{id}"));
                prop_assert_eq!(after.session(&s.id).is_none(), destroyed, "{:?}", s);
            }
        }
    }

    // req: FSM-1, CAT-001
    // Writes in one entry do what they do in an entry each, and move the same indexes.
    #[test]
    fn property_one_entry_does_what_its_writes_do(
        first in proptest::collection::vec(op(), 0..=20),
        ops in proptest::collection::vec(op(), 1..=20)
    ) {
        const START: u64 = 100;
        let [mut one, mut each] = [Store::new(), Store::new()];
        for store in [&mut one, &mut each] {
            for (index, op) in (1..).zip(&first) {
                let mut w = write(store, index).unwrap();
                if run(&mut w, op).is_ok() {
                    w.commit();
                }
            }
        }
        let mut taken = vec![];
        for (index, op) in (START..).zip(&ops) {
            let mut w = write(&mut each, index).unwrap();
            if run(&mut w, op).is_ok() {
                w.commit();
                taken.push(op);
            }
        }
        let mut w = write(&mut one, START).unwrap();
        for op in taken {
            prop_assert!(run(&mut w, op).is_ok(), "{:?}", op);
        }
        prop_assert_eq!(seen(&w.commit(), START), seen(&each.snapshot(), START));
    }
}
