//! Transactions: results, atomicity and reads of their own writes (TXN-001;
//! `http-api.md` §4.7, the `txn` recording).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use kiyome_state::WatchSet;
use proptest::prelude::*;
use std::cell::Cell;
use unsu_state::{Data, KvRead, Snapshot, Store, Table, WatchKey, write};
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, HealthCheck, KVSRequest, Node, NodeService, RegisterRequest, Session, TxnCheckOp,
    TxnError, TxnKVOp, TxnNodeOp, TxnOp, TxnRequest, TxnResult, TxnServiceOp, TxnSessionOp,
};

fn kv(verb: &str, key: &str, value: Option<&str>, index: u64) -> TxnOp {
    TxnOp {
        kv: Some(Box::new(TxnKVOp {
            dir_ent: DirEntry {
                key: key.into(),
                value: value.map(|v| Bytes(v.as_bytes().to_vec())),
                modify_index: index,
                ..DirEntry::default()
            },
            verb: verb.into(),
        })),
        ..TxnOp::default()
    }
}

fn node(verb: &str, name: &str) -> TxnOp {
    TxnOp {
        node: Some(Box::new(TxnNodeOp {
            node: Node {
                node: name.into(),
                address: "192.0.2.70".into(),
                ..Node::default()
            },
            verb: verb.into(),
        })),
        ..TxnOp::default()
    }
}

fn service(verb: &str, node: &str, id: &str, name: &str) -> TxnOp {
    TxnOp {
        service: Some(Box::new(TxnServiceOp {
            node: node.into(),
            service: NodeService {
                id: id.into(),
                service: name.into(),
                ..NodeService::default()
            },
            verb: verb.into(),
        })),
        ..TxnOp::default()
    }
}

fn check(verb: &str, node: &str, id: &str, service_id: &str) -> TxnOp {
    TxnOp {
        check: Some(Box::new(TxnCheckOp {
            check: HealthCheck {
                node: node.into(),
                check_id: id.into(),
                name: "c".into(),
                service_id: service_id.into(),
                status: "passing".into(),
                ..HealthCheck::default()
            },
            verb: verb.into(),
        })),
        ..TxnOp::default()
    }
}

fn req(ops: Vec<TxnOp>) -> TxnRequest {
    TxnRequest {
        ops: Some(ops),
        ..TxnRequest::default()
    }
}

/// Runs `ops` in a write at `index`; commits if they succeed.
fn run(
    store: &mut Store,
    index: u64,
    ops: Vec<TxnOp>,
) -> Result<(Vec<TxnResult>, Snapshot), Vec<TxnError>> {
    let mut w = write(store, index).unwrap();
    match w.txn(&req(ops)) {
        Ok(r) => Ok((r.unwrap(), w.commit())),
        Err(e) => Err(e.unwrap()),
    }
}

fn what(e: &[TxnError]) -> Vec<(i64, &str)> {
    e.iter().map(|e| (e.op_index, e.what.as_str())).collect()
}

// req: TXN-001
#[test]
fn failed_txn_applies_nothing() {
    let mut store = Store::new();
    run(&mut store, 2, vec![kv("set", "t/a", Some("x"), 0)]).unwrap();
    let before = store.snapshot();
    let mut keys = WatchSet::new();
    keys.key(&WatchKey::KvKey("t/c".into()));
    keys.table(Table::Kvs);
    keys.table(Table::Nodes);

    let err = run(
        &mut store,
        3,
        vec![
            kv("set", "t/c", Some("c"), 0),
            node("set", "n1"),
            kv("cas", "t/a", Some("x"), 1),
            kv("check-not-exists", "t/a", None, 0),
        ],
    )
    .unwrap_err();
    // Every failing op is listed, as the `rollback` recording does.
    assert_eq!(
        what(&err),
        [
            (2, "failed to set key \"t/a\", index is stale"),
            (3, "key \"t/a\" exists")
        ]
    );
    let after = store.snapshot();
    assert_eq!(after.index(), before.index());
    assert_eq!(after.kv_get("t/c"), (None, 2));
    assert!(after.node("n1").is_none());
    assert!(!keys.changed_after(&after, 2));
}

// M5-Q63.
// req: TXN-001
#[test]
fn one_txn_copies_64_mib_into_checks() {
    let mut store = Store::new();
    // Its name and tags count 1 MiB: 24 bytes for the tag itself.
    let mut big = service("set", "n1", "big", "big");
    big.service.as_mut().unwrap().service.tags = Some(vec!["t".repeat((1 << 20) - 3 - 24)]);
    let small = service("set", "n1", "small", "small");
    let (_, before) = run(&mut store, 1, vec![node("set", "n1"), big, small]).unwrap();
    let checks = |n| -> Vec<TxnOp> {
        let id = |i| format!("c{i}");
        (0..n).map(|i| check("set", "n1", &id(i), "big")).collect()
    };

    // What comes after the refusal copies nothing more, and says so as briefly.
    let mut ops = checks(65);
    ops.push(check("set", "n1", "last", "small"));
    ops.push(node("set", "n2"));
    // Not `unwrap_err`, which would print the state.
    let err = run(&mut store, 2, ops).err().unwrap();
    let text = "the checks would copy more than 67108864 bytes of service names and tags, \
                register fewer at once";
    assert_eq!(what(&err), [(64, text), (65, text)]);
    let after = store.snapshot();
    assert!(**after == **before && after.index() == before.index());

    let (results, _) = run(&mut store, 2, checks(64)).unwrap();
    assert_eq!(results.len(), 64);
}

// req: TXN-001
#[test]
fn txn_results_shapes() {
    let mut store = Store::new();
    let (r, snap) = run(
        &mut store,
        2,
        vec![
            kv("set", "t/a", Some("alpha"), 0),
            kv("set", "t/b", Some("beta"), 0),
            kv("get", "t/a", None, 0),
            kv("get-tree", "t/", None, 0),
            kv("check-not-exists", "t/none", None, 0),
            kv("get-tree", "none/", None, 0),
        ],
    )
    .unwrap();
    let got: Vec<(&str, bool)> = r
        .iter()
        .map(|r| {
            let e = r.kv.as_ref().unwrap();
            (e.key.as_str(), e.value.is_some())
        })
        .collect();
    // set: value null; get and get-tree: the value; checks and empty trees: nothing.
    assert_eq!(
        got,
        [
            ("t/a", false),
            ("t/b", false),
            ("t/a", true),
            ("t/a", true),
            ("t/b", true)
        ]
    );
    assert_eq!(r[0].kv.as_ref().unwrap().modify_index, 2);
    assert_eq!(snap.kv_get("t/a").0.unwrap().modify_index, 2);

    // check-index answers the entry without its value; deletes answer nothing.
    let (r, _) = run(
        &mut store,
        3,
        vec![
            kv("check-index", "t/a", None, 2),
            kv("delete", "t/b", None, 0),
        ],
    )
    .unwrap();
    assert_eq!(r.len(), 1);
    assert!(r[0].kv.as_ref().unwrap().value.is_none());
    let (r, _) = run(&mut store, 4, vec![kv("delete-tree", "t/", None, 0)]).unwrap();
    assert_eq!(r.len(), 0);
}

// req: TXN-001
#[test]
fn kv_error_texts() {
    let mut store = Store::new();
    run(&mut store, 2, vec![kv("set", "t/b", Some("b"), 0)]).unwrap();
    let mut unlock = kv("unlock", "t/b", None, 0);
    unlock.kv.as_mut().unwrap().dir_ent.session = "s1".into();
    let err = run(
        &mut store,
        3,
        vec![
            kv("get", "t/none", None, 0),
            kv("check-index", "t/b", None, 9),
            kv("check-index", "t/none", None, 0),
            kv("delete-cas", "t/b", None, 9),
            kv("frobnicate", "t/x", None, 0),
            kv("lock", "t/b", None, 0),
            kv("unlock", "t/b", None, 0),
            unlock,
        ],
    )
    .unwrap_err();
    let w = what(&err);
    assert_eq!(w[0], (0, "key \"t/none\" doesn't exist"));
    assert_eq!(
        w[1],
        (
            1,
            "failed index check for key \"t/b\", current modify index 2 != 9"
        )
    );
    assert_eq!(w[2], (2, "key \"t/none\" doesn't exist"));
    assert_eq!(w[3], (3, "failed to delete key \"t/b\", index is stale"));
    assert_eq!(w[4], (4, "unknown KV operation: frobnicate"));
    // http-api.md §9.21
    assert_eq!(w[5], (5, "missing session"));
    assert_eq!(w[6], (6, "missing session"));
    assert!(
        w[7].1
            .starts_with("unlock of key \"t/b\" failed: not held by session")
    );
}

// req: TXN-001
#[test]
fn txn_reads_its_own_writes() {
    let mut store = Store::new();
    let (r, _) = run(
        &mut store,
        2,
        vec![
            node("set", "txn-node"),
            service("set", "txn-node", "svc1", "txn-svc"),
            node("get", "txn-node"),
            service("get", "txn-node", "svc1", ""),
            kv("set", "k", Some("v"), 0),
            kv("get", "k", None, 0),
        ],
    )
    .unwrap();
    assert_eq!(r.len(), 6);
    assert_eq!(r[2].node.as_ref().unwrap().create_index, 2);
    assert_eq!(r[3].service.as_ref().unwrap().service, "txn-svc");
    assert!(r[5].kv.as_ref().unwrap().value.is_some());
}

// req: TXN-001, FSM-2
#[test]
fn failed_txn_leaves_tombstones_and_lock_delays_unchanged() {
    const SEC: u64 = 1_000_000_000;
    let t = 1_000 * SEC;
    let mut store = Store::new();
    let session = TxnOp {
        session: Some(Box::new(TxnSessionOp {
            session: Session {
                id: "s1".into(),
                node: "n".into(),
                checks: Some(vec!["c1".into()]),
                lock_delay: 5_000_000_000,
                ..Session::default()
            },
            verb: "set".into(),
        })),
        ..TxnOp::default()
    };
    let mut lock = kv("lock", "held", Some("v"), 0);
    lock.kv.as_mut().unwrap().dir_ent.session = "s1".into();
    run(
        &mut store,
        2,
        vec![
            node("set", "n"),
            check("set", "n", "c1", ""),
            session,
            lock,
            kv("set", "gone", Some("v"), 0),
        ],
    )
    .unwrap();
    let before = store.snapshot();
    assert_eq!(before.tombstones().count(), 0);
    assert!(!before.kv_lock_delayed("held", t));

    let mut w = write(&mut store, 3).unwrap();
    w.set_now(t);
    let err = w
        .txn(&req(vec![
            kv("delete", "gone", None, 0),
            check("delete", "n", "c1", ""),
            kv("check-index", "gone", None, 99),
        ]))
        .unwrap_err()
        .unwrap();
    assert_eq!(err.len(), 1);
    drop(w);

    let after = store.snapshot();
    assert_eq!(after.tombstones().count(), 0);
    assert!(!after.kv_lock_delayed("held", t));
    assert_eq!(after.index(), before.index());
    assert!(same(&after, &before));
    assert!(after.session("s1").is_some());
}

// req: TXN-001
#[test]
fn check_needs_committed_service() {
    let mut store = Store::new();
    let err = run(
        &mut store,
        2,
        vec![
            node("set", "txn-node"),
            service("set", "txn-node", "svc1", "txn-svc"),
            check("set", "txn-node", "chk1", "svc1"),
        ],
    )
    .unwrap_err();
    assert_eq!(
        what(&err),
        [(2, "unknown service ID \"svc1\" for check ID \"chk1\"")]
    );
    assert_eq!(store.snapshot().index(), 0);

    run(
        &mut store,
        3,
        vec![
            node("set", "txn-node"),
            service("set", "txn-node", "svc1", "txn-svc"),
        ],
    )
    .unwrap();
    let (r, _) = run(
        &mut store,
        4,
        vec![
            check("set", "txn-node", "chk1", "svc1"),
            check("get", "txn-node", "chk1", ""),
        ],
    )
    .unwrap();
    assert_eq!(r[0].check.as_ref().unwrap().service_name, "txn-svc");
    assert_eq!(r[1].check.as_ref().unwrap().create_index, 4);

    // A service deleted earlier in the transaction is gone for the check too.
    let err = run(
        &mut store,
        5,
        vec![
            service("delete", "txn-node", "svc1", "txn-svc"),
            check("set", "txn-node", "c2", "svc1"),
        ],
    )
    .unwrap_err();
    assert_eq!(err.len(), 1);

    let (r, _) = run(
        &mut store,
        5,
        vec![
            check("delete", "txn-node", "chk1", ""),
            service("delete", "txn-node", "svc1", "txn-svc"),
            node("delete", "txn-node"),
        ],
    )
    .unwrap();
    assert_eq!(r.len(), 0);
}

// req: TXN-001
#[test]
fn service_delete_needs_name() {
    let mut store = Store::new();
    let err = run(
        &mut store,
        2,
        vec![node("set", "n"), service("delete", "n", "svc1", "")],
    )
    .unwrap_err();
    assert_eq!(
        what(&err),
        [(
            1,
            "Must provide service name (Service.Service) when service ID is provided"
        )]
    );
}

// req: TXN-001
#[test]
fn other_verbs_and_ops() {
    let mut store = Store::new();
    let err = run(
        &mut store,
        2,
        vec![
            node("get", "ghost"),
            node("frob", "n"),
            node("delete", ""),
            service("get", "ghost", "s", ""),
            service("frob", "ghost", "s", "s"),
            check("get", "ghost", "c", ""),
            check("frob", "ghost", "c", ""),
            TxnOp::default(),
            TxnOp {
                session: Some(Box::new(TxnSessionOp {
                    session: Session::default(),
                    verb: "get".into(),
                })),
                ..TxnOp::default()
            },
        ],
    )
    .unwrap_err();
    let w = what(&err);
    assert_eq!(w.len(), 9);
    assert_eq!(w[0].1, "node \"ghost\" doesn't exist");
    assert_eq!(w[1].1, "unknown Node operation: frob");
    assert_eq!(w[2].1, "Must provide node");
    assert_eq!(w[3].1, "service \"s\" on node \"ghost\" doesn't exist");
    assert_eq!(w[4].1, "unknown Service operation: frob");
    assert_eq!(w[5].1, "check \"c\" on node \"ghost\" doesn't exist");
    assert_eq!(w[6].1, "unknown Check operation: frob");
    assert_eq!(w[7].1, "intention operations are not supported");
    assert_eq!(w[8].1, "unknown Session operation: get");

    // An empty request is an empty success.
    let mut w = write(&mut store, 2).unwrap();
    assert_eq!(w.txn(&TxnRequest::default()).unwrap(), Some(vec![]));
}

// req: TXN-001, KV-001
#[test]
fn locks_and_sessions_in_a_txn() {
    let mut store = Store::new();
    let session = |id: &str, verb: &str| TxnOp {
        session: Some(Box::new(TxnSessionOp {
            session: Session {
                id: id.into(),
                node: "n".into(),
                ..Session::default()
            },
            verb: verb.into(),
        })),
        ..TxnOp::default()
    };
    let lock = |verb: &str, s: &str| {
        let mut op = kv(verb, "t/lock", Some("v"), 0);
        op.kv.as_mut().unwrap().dir_ent.session = s.into();
        op
    };
    let (r, snap) = run(
        &mut store,
        2,
        vec![node("set", "n"), session("s1", "set"), lock("lock", "s1")],
    )
    .unwrap();
    assert_eq!(r[1].kv.as_ref().unwrap().lock_index, 1);
    assert_eq!(snap.session("s1").unwrap().id, "s1");

    // The unlock answers the entry as it was before: still held.
    let (r, snap) = run(&mut store, 3, vec![lock("unlock", "s1")]).unwrap();
    assert_eq!(r[0].kv.as_ref().unwrap().session, "s1");
    assert_eq!(snap.kv_get("t/lock").0.unwrap().session, "");

    // Held by another session, then released by the destroy of its holder.
    run(
        &mut store,
        4,
        vec![session("s2", "set"), lock("lock", "s2")],
    )
    .unwrap();
    let err = run(&mut store, 5, vec![lock("lock", "s1")]).unwrap_err();
    assert!(
        err[0]
            .what
            .starts_with("lock of key \"t/lock\" failed: session \"s1\" cannot")
    );
    let (_, snap) = run(&mut store, 6, vec![session("s2", "delete")]).unwrap();
    assert!(snap.session("s2").is_none());
    assert_eq!(snap.kv_get("t/lock").0.unwrap().session, "");
}

// A model op: the same operation as a txn op and applied one by one.
#[derive(Debug, Clone)]
enum M {
    Kv(&'static str, u8, u8),
    Node(&'static str, u8),
    Service(&'static str, u8, u8),
    Check(&'static str, u8),
    Lock(&'static str, u8, u8),
    Session(&'static str, u8),
}

fn m_op() -> impl Strategy<Value = M> {
    prop_oneof![
        (
            prop::sample::select(&["set", "cas", "delete", "delete-cas", "delete-tree"][..]),
            0..3u8,
            0..4u8
        )
            .prop_map(|(v, k, i)| M::Kv(v, k, i)),
        (prop::sample::select(&["set", "delete"][..]), 0..2u8).prop_map(|(v, n)| M::Node(v, n)),
        (prop::sample::select(&["set", "delete"][..]), 0..2u8, 0..2u8)
            .prop_map(|(v, n, s)| M::Service(v, n, s)),
        (prop::sample::select(&["set", "delete"][..]), 0..2u8).prop_map(|(v, c)| M::Check(v, c)),
        (
            prop::sample::select(&["lock", "unlock"][..]),
            0..2u8,
            0..2u8
        )
            .prop_map(|(v, k, s)| M::Lock(v, k, s)),
        (prop::sample::select(&["set", "delete"][..]), 0..2u8).prop_map(|(v, s)| M::Session(v, s)),
    ]
}

fn to_op(m: &M) -> TxnOp {
    match m {
        M::Kv(v, k, i) => kv(v, &format!("k{k}"), Some("v"), u64::from(*i)),
        M::Node(v, n) => node(v, &format!("n{n}")),
        M::Service(v, n, s) => service(v, &format!("n{n}"), &format!("s{s}"), "svc"),
        M::Check(v, c) => check(v, "n0", &format!("c{c}"), ""),
        M::Session(v, s) => TxnOp {
            session: Some(Box::new(TxnSessionOp {
                session: Session {
                    id: format!("ss{s}"),
                    node: "n0".into(),
                    // Even sessions delete their keys, odd ones release them.
                    behavior: if s % 2 == 0 { "delete" } else { "release" }.into(),
                    checks: Some(vec!["c0".into()]),
                    lock_delay: 5_000_000_000,
                    ..Session::default()
                },
                verb: (*v).into(),
            })),
            ..TxnOp::default()
        },
        M::Lock(v, k, s) => {
            let mut op = kv(v, &format!("l{k}"), Some("v"), 0);
            op.kv.as_mut().unwrap().dir_ent.session = format!("ss{s}");
            op
        }
    }
}

fn data(s: &Snapshot) -> &Data {
    s
}

/// Whether two snapshots hold equal state at the same index.
fn same(a: &Snapshot, b: &Snapshot) -> bool {
    a.index() == b.index() && data(a) == data(b)
}

/// Applies `m` straight through the writes the txn is built from; false on a
/// rejection.
fn direct(w: &mut unsu_state::Write<'_>, m: &M) -> bool {
    let op = to_op(m);
    match m {
        M::Kv(..) | M::Lock(..) => {
            let k = op.kv.unwrap();
            w.kvs_apply(&KVSRequest {
                op: k.verb,
                dir_ent: k.dir_ent,
                ..KVSRequest::default()
            })
            .unwrap_or(false)
        }
        M::Node(..) => {
            let n = op.node.unwrap();
            if n.verb == "set" {
                w.ensure_node(n.node).is_ok()
            } else {
                w.delete_node(&n.node.node);
                true
            }
        }
        M::Check(..) => {
            let c = op.check.unwrap();
            if c.verb == "set" {
                w.ensure_check(c.check).is_ok()
            } else {
                w.delete_check(&c.check.node, &c.check.check_id);
                true
            }
        }
        M::Session(v, _) => w
            .session_apply(&unsu_structs::SessionRequest {
                op: if *v == "set" { "create" } else { "destroy" }.into(),
                session: op.session.unwrap().session,
                ..Default::default()
            })
            .is_ok(),
        M::Service(..) => {
            let s = op.service.unwrap();
            if s.verb == "set" {
                w.ensure_service(&s.node, s.service).is_ok()
            } else {
                w.delete_service(&s.node, &s.service.id);
                true
            }
        }
    }
}

// req: TXN-001
#[test]
fn txn_matches_sequential_writes_with_checks_sessions_and_locks() {
    use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
    let strategy = proptest::collection::vec(proptest::collection::vec(m_op(), 1..8), 1..16);
    let mut runner = TestRunner::new_with_rng(
        Config::with_cases(256),
        TestRng::deterministic_rng(RngAlgorithm::ChaCha),
    );
    // Locks taken, delays armed and batches committed over the whole run.
    let (locks, delays, commits) = (Cell::new(0usize), Cell::new(0usize), Cell::new(0usize));
    runner
        .run(&strategy, |batches| {
            let mut store = Store::new();
            let mut oracle = Store::new();
            // Sessions need their node and check to exist.
            for s in [&mut store, &mut oracle] {
                run(s, 1, vec![node("set", "n0"), check("set", "n0", "c0", "")]).unwrap();
            }
            for (i, batch) in batches.iter().enumerate() {
                let index = i as u64 + 2;
                let now = index * 1_000_000_000; // a 5 s lock delay spans several batches
                let before = store.snapshot();
                let mut expected_ok = true;
                let mut w = write(&mut oracle, index).unwrap();
                w.set_now(now);
                for m in batch {
                    expected_ok &= direct(&mut w, m);
                }
                let oracle_snap = if expected_ok { Some(w.commit()) } else { None };

                let ops = batch.iter().map(to_op).collect();
                let mut w = write(&mut store, index).unwrap();
                w.set_now(now);
                if w.txn(&req(ops)).is_ok() {
                    let snap = w.commit();
                    prop_assert!(expected_ok);
                    let o = oracle_snap.unwrap();
                    prop_assert!(same(&snap, &o));
                    for k in ["l0", "l1"] {
                        let d = snap.kv_lock_delayed(k, now);
                        prop_assert_eq!(d, o.kv_lock_delayed(k, now));
                        delays.set(delays.get() + usize::from(d));
                    }
                    commits.set(commits.get() + 1);
                    locks.set(
                        locks.get()
                            + batch
                                .iter()
                                .filter(|m| matches!(m, M::Lock("lock", ..)))
                                .count(),
                    );
                } else {
                    drop(w);
                    prop_assert!(!expected_ok);
                    prop_assert!(same(&store.snapshot(), &before));
                }
            }
            Ok(())
        })
        .unwrap();
    let (locks, delays, commits) = (locks.get(), delays.get(), commits.get());
    eprintln!("coverage: locks={locks} delays={delays} commits={commits}");
    assert!(locks >= 10 && delays >= 5 && commits >= 300); // deterministic run; floors keep it from going vacuous
}

/// The answer in `pernode-1.txt` on the line that begins with `start`.
fn recorded(start: &str) -> String {
    let log = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/server/m4d2-meta/logs/pernode-1.txt"
    );
    let log = std::fs::read_to_string(log).unwrap();
    let line = log.lines().find_map(|l| l.strip_prefix(start));
    line.unwrap().to_owned()
}

// req: TXN-001, CAT-001
#[test]
fn a_bad_service_meta_takes_the_new_node_back() {
    // http-api.md §4.3.1; ruling: M4d-Q78.
    let mut set = service("set", "both", "s1", "s1");
    set.service.as_mut().unwrap().service.meta = Some([("a.b".into(), "v".into())].into());
    let mut store = Store::new();
    let err = run(&mut store, 2, vec![node("set", "both"), set]).unwrap_err();
    let answer = recorded("txn of a new node and its service with a bad Meta key: ");
    let [(1, what)] = what(&err)[..] else {
        panic!("{err:?}");
    };
    assert!(answer.contains(&format!("\"OpIndex\":1,\"What\":\"{what}\"")));
    assert!(store.snapshot().node("both").is_none());
}

// req: TXN-001, CAT-001
#[test]
fn a_node_set_needs_a_name_and_no_address() {
    // http-api.md §4.3.1.
    let mut store = Store::new();
    let err = run(&mut store, 2, vec![node("set", "")]).unwrap_err();
    assert_eq!(what(&err), [(0, "Must provide node")]);
    let mut set = node("set", "bare");
    set.node.as_mut().unwrap().node.address = String::new();
    let (_, snap) = run(&mut store, 2, vec![set]).unwrap();
    assert_eq!(snap.node("bare").unwrap().address, "");
}

// req: TXN-001, CAT-001
#[test]
fn txn_text_has_no_prefix() {
    // server.md §5.6, `X-f`; `Catalog.Register` puts `failed inserting node: ` before the text.
    let set = |id: &str| {
        let mut op = node("set", "n1");
        op.node.as_mut().unwrap().node.id = id.into();
        op
    };
    let mut store = Store::new();
    let serf_health = check("set", "n1", "serfHealth", "");
    let [old, new] = [1, 2].map(|i| format!("00000000-0000-4000-8000-00000000000{i}"));
    run(&mut store, 1, vec![set(&old), serf_health]).unwrap();
    let text = format!(
        "Error while renaming Node ID: \"{new}\": Node name n1 is reserved by node {old} with \
         name n1 (192.0.2.70)"
    );
    let err = run(&mut store, 2, vec![set(&new)]).unwrap_err();
    assert_eq!(what(&err), [(0, &*text)]);
    let err = write(&mut store, 2)
        .unwrap()
        .ensure_registration(&RegisterRequest {
            node: "n1".into(),
            id: new,
            address: "192.0.2.71".into(),
            ..RegisterRequest::default()
        })
        .unwrap_err();
    assert_eq!(err.to_string(), format!("failed inserting node: {text}"));
}
