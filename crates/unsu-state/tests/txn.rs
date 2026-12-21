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
use unsu_state::{KvRead, Snapshot, Store, Table, WatchKey, write};
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, HealthCheck, KVSRequest, Node, NodeService, Session, TxnCheckOp, TxnError, TxnKVOp,
    TxnNodeOp, TxnOp, TxnRequest, TxnResult, TxnServiceOp, TxnSessionOp,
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
    assert_eq!(w[5], (5, "invalid session \"\""));
    assert!(
        w[6].1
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
    ]
}

fn to_op(m: &M) -> TxnOp {
    match m {
        M::Kv(v, k, i) => kv(v, &format!("k{k}"), Some("v"), u64::from(*i)),
        M::Node(v, n) => node(v, &format!("n{n}")),
        M::Service(v, n, s) => service(v, &format!("n{n}"), &format!("s{s}"), "svc"),
    }
}

/// The observable state, with every index.
fn fingerprint(s: &Snapshot) -> String {
    let kvs: Vec<_> = s.kv_list("").0.iter().map(|e| format!("{e:?}")).collect();
    let nodes: Vec<_> = s.nodes().map(|n| format!("{n:?}")).collect();
    let services: Vec<_> = s
        .nodes()
        .flat_map(|n| s.node_services(&n.node).map(|x| format!("{}{x:?}", n.node)))
        .collect();
    format!("{} {kvs:?} {nodes:?} {services:?}", s.index())
}

/// Applies `m` straight through the writes the txn is built from; false on a
/// rejection.
fn direct(w: &mut unsu_state::Write<'_>, m: &M) -> bool {
    let op = to_op(m);
    match m {
        M::Kv(..) => {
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

proptest! {
    // req: TXN-001
    #[test]
    fn txn_is_atomic_and_equals_one_by_one(
        batches in proptest::collection::vec(proptest::collection::vec(m_op(), 1..6), 1..12)
    ) {
        let mut store = Store::new();
        let mut oracle = Store::new();
        for (i, batch) in batches.iter().enumerate() {
            let index = i as u64 + 1;
            let before = fingerprint(&store.snapshot());
            let mut expected_ok = true;
            let mut w = write(&mut oracle, index).unwrap();
            for m in batch {
                expected_ok &= direct(&mut w, m);
            }
            let oracle_snap = if expected_ok { Some(w.commit()) } else { None };

            let ops = batch.iter().map(to_op).collect();
            if let Ok((_, snap)) = run(&mut store, index, ops) {
                prop_assert!(expected_ok);
                prop_assert_eq!(fingerprint(&snap), fingerprint(&oracle_snap.unwrap()));
            } else {
                prop_assert!(!expected_ok);
                prop_assert_eq!(fingerprint(&store.snapshot()), before);
            }
        }
    }
}
