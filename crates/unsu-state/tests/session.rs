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
use unsu_state::{
    KvRead, Snapshot, StateError, Store, Table, TableIndexFor, WatchKey, Write, write,
};
use unsu_structs::go::Bytes;
use unsu_structs::{
    DeregisterRequest, DirEntry, HealthCheck, KVSRequest, NodeService, RegisterRequest,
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

// req: KV-001
#[test]
fn destroying_a_session_with_many_locks_delays_exactly_those_keys() {
    let mut store = Store::new();
    node(&mut store, 1, "n1", "passing");
    let mut s = sess("s1", "n1", "release", &[]);
    s.lock_delay = 5_000_000_000;
    open(&mut store, 2, s);
    const N: u64 = 3000;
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
