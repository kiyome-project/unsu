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
    DirEntry, HealthCheck, IntentionRequest, KVSRequest, Node, NodeService, RegisterRequest,
    Session, TxnCheckOp, TxnError, TxnKVOp, TxnNodeOp, TxnOp, TxnRequest, TxnResult, TxnServiceOp,
    TxnSessionOp,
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
    let mut want: Vec<_> = (31..64).map(|i| (i, TOO_LARGE)).collect();
    want.extend([(64, text), (65, text), (66, TOO_LARGE)]);
    assert_eq!(what(&err), want);
    let after = store.snapshot();
    assert!(**after == **before && after.index() == before.index());

    // ruling: M5-Q64: the answer holds as many copies.
    let (results, _) = run(&mut store, 2, checks(31)).unwrap();
    assert_eq!(results.len(), 31);
}

/// The refusal of ruling M5-Q64.
const TOO_LARGE: &str =
    "the answer to the transaction would take more than 33554432 bytes, ask for less at once";

// req: TXN-001, ARC-6
#[test]
fn the_results_of_a_txn_are_limited() {
    // ruling: M5-Q64
    const MIB: usize = 1 << 20;
    let mut store = Store::new();
    let mut large = check("set", "n", "large", "");
    large.check.as_mut().unwrap().check.output = "x".repeat(MIB);
    let mut many = check("set", "n", "many", "");
    many.check.as_mut().unwrap().check.service_tags = Some(vec![String::new(); 60_000]);
    let value = "v".repeat(MIB);
    let mut ops = vec![node("set", "n"), large, many];
    ops.extend((0..31).map(|i| kv("set", &format!("k/{i}"), Some(&value), 0)));
    run(&mut store, 1, ops).unwrap();
    let get = |id: &str| check("get", "n", id, "");
    // What still fits, and one more. An element counts 64 bytes.
    let tree = kv("get-tree", "k/", None, 0);
    for (fits, more, results) in [
        (vec![get("large"); 31], get("large"), 31),
        (vec![get("many"); 8], get("many"), 8),
        (vec![tree.clone()], tree.clone(), 31),
        (vec![tree], kv("get", "k/0", None, 0), 31),
    ] {
        let last = i64::try_from(fits.len()).unwrap();
        let index = store.snapshot().index();
        let mut over = fits.clone();
        over.extend([more, get("none"), kv("set", "new", None, 0)]);
        let err = run(&mut store, index + 1, over).err().unwrap();
        // What comes after it is still looked at, and its own error is shown.
        let none = "check \"none\" on node \"n\" doesn't exist";
        let want = [(last, TOO_LARGE), (last + 1, none), (last + 2, TOO_LARGE)];
        assert_eq!(what(&err), want);
        assert_eq!(store.snapshot().index(), index);
        assert!(store.snapshot().kv_get("new").0.is_none());
        let (got, _) = run(&mut store, index + 1, fits).unwrap();
        assert_eq!(got.len(), results);
    }
    // Texts that quote a long name.
    let long = "k".repeat(MIB);
    let index = store.snapshot().index();
    let gets = vec![kv("get", &long, None, 0); 128];
    let err = run(&mut store, index + 1, gets).err().unwrap();
    let shown = err.iter().filter(|e| e.what.contains("doesn't exist"));
    assert_eq!((err.len(), shown.count()), (128, 31));
    assert_eq!(err[31].what, TOO_LARGE);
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
            kv("delete-cas", "t/b", None, 9),
            kv("frobnicate", "t/x", None, 0),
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
    assert_eq!(w[2], (2, "failed to delete key \"t/b\", index is stale"));
    assert_eq!(w[3], (3, "unknown KV operation: frobnicate"));
    // http-api.md §9.21
    let text = "failed to unlock key \"t/b\", lock isn't held, or is held by another session";
    assert_eq!(w[4], (4, text));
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

/// `http-api.md` §9.21, "A check with a `ServiceID` and its service in one transaction".
// req: TXN-001
#[test]
fn a_check_finds_its_service_by_name() {
    const NO_ID: Option<&str> = Some("unknown service ID \"s1\" for check ID \"c\"");
    const NO_SERVICE: Option<&str> = Some("Missing service registration");
    const NO_NODE: Option<&str> = Some("Missing node registration");
    // What is there before, the order of the operations (n: node, s: service, c: check, d: delete of
    // the service), the check's `ServiceID` and `ServiceName`, its refusal, and the stored name.
    let rows = [
        ("ns", "c", "s1", "", None, "web"),
        ("", "nsc", "s1", "", NO_ID, ""),
        ("", "nc", "s1", "", NO_ID, ""),
        ("", "nsc", "s1", "web", None, "web"),
        ("", "nsc", "s1", "other", None, "web"),
        ("ns", "c", "s1", "other", None, "web"),
        ("", "ncs", "s1", "web", NO_SERVICE, ""),
        ("", "nc", "s1", "web", NO_SERVICE, ""),
        ("ns", "dc", "s1", "web", NO_SERVICE, ""),
        ("", "c", "s1", "web", NO_NODE, ""),
        ("", "nsc", "", "web", None, "web"),
        ("", "nc", "", "web", None, "web"),
    ];
    for verb in ["set", "cas"] {
        for (before, order, sid, name, refusal, stored) in rows {
            let case = format!("{verb}: {before}, {order}, {sid:?}, {name:?}");
            let ops = |order: &str| -> Vec<TxnOp> {
                let op = |o| match o {
                    'n' => node("set", "n"),
                    's' => service("set", "n", "s1", "web"),
                    'd' => service("delete", "n", "s1", "web"),
                    _ => {
                        let mut op = check(verb, "n", "c", sid);
                        op.check.as_mut().unwrap().check.service_name = name.into();
                        op
                    }
                };
                order.chars().map(op).collect()
            };
            let mut store = Store::new();
            if !before.is_empty() {
                run(&mut store, 2, ops(before)).unwrap();
            }
            match (run(&mut store, 3, ops(order)), refusal) {
                (Ok((results, _)), None) => {
                    let check = results.last().unwrap().check.as_ref().unwrap();
                    assert_eq!(check.service_name, stored, "{case}");
                    assert_eq!(check.service_id, sid, "{case}");
                }
                (Err(e), Some(text)) => {
                    let at = order.find('c').unwrap();
                    assert_eq!(what(&e), [(i64::try_from(at).unwrap(), text)], "{case}");
                }
                (other, _) => panic!("{case}: {other:?}"),
            }
        }
    }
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

/// The one refusal of `op` by itself.
fn refusal(store: &mut Store, op: TxnOp) -> String {
    let index = store.snapshot().index();
    let err = run(store, index + 1, vec![op]).err().unwrap();
    assert_eq!((err.len(), err[0].op_index), (1, 0));
    assert_eq!(store.snapshot().index(), index);
    err[0].what.clone()
}

/// The results of `op` by itself, in the next entry.
fn done(store: &mut Store, op: TxnOp) -> Vec<TxnResult> {
    let index = store.snapshot().index() + 1;
    run(store, index, vec![op]).unwrap().0
}

/// `op` on a node, service or check with the `ModifyIndex` `index`.
fn at(mut op: TxnOp, index: u64) -> TxnOp {
    if let Some(op) = &mut op.node {
        op.node.modify_index = index;
    }
    if let Some(op) = &mut op.service {
        op.service.modify_index = index;
    }
    if let Some(op) = &mut op.check {
        op.check.modify_index = index;
    }
    op
}

/// The `CreateIndex` and the `ModifyIndex` of the one object of `results`.
fn indexes(results: &[TxnResult]) -> (u64, u64) {
    let [r] = results else {
        panic!("{results:?}");
    };
    let node = r.node.iter().map(|o| (o.create_index, o.modify_index));
    let service = r.service.iter().map(|o| (o.create_index, o.modify_index));
    let check = r.check.iter().map(|o| (o.create_index, o.modify_index));
    let all: Vec<_> = node.chain(service).chain(check).collect();
    assert_eq!(all.len(), 1);
    all[0]
}

/// The op with a verb on the object with an ID.
type MakeOp<'a> = &'a dyn Fn(&str, &str) -> TxnOp;

// req: TXN-001, CAT-001
#[test]
fn verbs_of_objects() {
    // http-api.md §9.21, "Verbs"; `w5`
    let service_op = |verb: &str, id: &str| service(verb, "n", id, id);
    let check_op = |verb: &str, id: &str| check(verb, "n", id, "");
    let kinds: [(&str, MakeOp<'_>); 3] = [
        ("node \"{}\"", &node),
        ("service \"{}\" on node \"n\"", &service_op),
        ("check \"{}\" on node \"n\"", &check_op),
    ];
    for (name, op) in kinds {
        let mut store = Store::new();
        run(&mut store, 10, vec![node("set", "n")]).unwrap();
        let missing = name.replace("{}", "none");
        assert_eq!(
            refusal(&mut store, op("get", "none")),
            format!("{missing} doesn't exist")
        );
        let stale = |verb: &str, name: &str| format!("failed to {verb} {name}, index is stale");
        let sent = at(op("cas", "none"), 5);
        assert_eq!(refusal(&mut store, sent), stale("set", &missing));
        for index in [0, 5] {
            let sent = at(op("delete-cas", "none"), index);
            assert_eq!(refusal(&mut store, sent), stale("delete", &missing));
        }
        assert_eq!(done(&mut store, op("delete", "none")), []);

        // 0 creates what is missing.
        assert_eq!(indexes(&done(&mut store, op("cas", "x"))), (12, 12));
        assert_eq!(indexes(&done(&mut store, op("get", "x"))), (12, 12));
        let there = name.replace("{}", "x");
        for index in [0, 11] {
            let sent = at(op("cas", "x"), index);
            assert_eq!(refusal(&mut store, sent), stale("set", &there));
            let sent = at(op("delete-cas", "x"), index);
            assert_eq!(refusal(&mut store, sent), stale("delete", &there));
        }
        let mut changed = at(op("cas", "x"), 12);
        // Another object than the stored one, which the answer shows.
        if let Some(op) = &mut changed.node {
            op.node.address = "192.0.2.71".into();
        }
        if let Some(op) = &mut changed.service {
            op.service.port = 7;
        }
        if let Some(op) = &mut changed.check {
            op.check.output = "new".into();
        }
        let answer = done(&mut store, changed);
        assert_eq!(indexes(&answer), (12, 14));
        let [r] = &*answer else { panic!("{answer:?}") };
        assert!(
            r.node.iter().all(|n| n.address == "192.0.2.71")
                && r.service.iter().all(|s| s.port == 7)
                && r.check.iter().all(|c| c.output == "new")
        );
        assert_eq!(done(&mut store, op("get", "x")), answer);
        assert_eq!(indexes(&done(&mut store, op("set", "x"))), (12, 16));
        assert_eq!(done(&mut store, at(op("delete-cas", "x"), 16)), []);
        refusal(&mut store, op("get", "x"));
        done(&mut store, op("set", "x"));
        assert_eq!(done(&mut store, op("delete", "x")), []);
        refusal(&mut store, op("get", "x"));
    }
}

/// `op` on a key, with a session.
fn by(mut op: TxnOp, session: &str) -> TxnOp {
    op.kv.as_mut().unwrap().dir_ent.session = session.into();
    op
}

/// A create or destroy of the session `id` on the node `n`.
fn session(verb: &str, id: &str) -> TxnOp {
    TxnOp {
        session: Some(Box::new(TxnSessionOp {
            session: Session {
                id: id.into(),
                node: "n".into(),
                ..Session::default()
            },
            verb: verb.into(),
        })),
        ..TxnOp::default()
    }
}

// req: TXN-001, KV-001
#[test]
#[allow(clippy::too_many_lines, reason = "one row per text")]
fn kv_verbs() {
    // http-api.md §9.21, "KV verb"; `w5`
    let mut store = Store::new();
    let setup = vec![
        node("set", "n"),
        session("set", "S1"),
        session("set", "S2"),
        kv("set", "k", Some("v"), 0),
    ];
    run(&mut store, 63, setup).unwrap();
    let entry = |key: &str, value: Option<&str>, session: &str, (lock, create, modify)| DirEntry {
        key: key.into(),
        value: value.map(|v| Bytes(v.as_bytes().to_vec())),
        session: session.into(),
        lock_index: lock,
        create_index: create,
        modify_index: modify,
        ..DirEntry::default()
    };
    let one = |store: &mut Store, op: TxnOp| {
        let [r] = &mut *done(store, op) else {
            panic!("not one result");
        };
        *r.kv.take().unwrap()
    };

    let mut sent = by(kv("get-or-empty", "none", Some("v"), 9), "S1");
    let e = &mut sent.kv.as_mut().unwrap().dir_ent;
    (e.flags, e.lock_index, e.create_index) = (3, 9, 9);
    let mut want = entry("none", None, "S1", (0, 0, 0));
    want.flags = 3;
    assert_eq!(one(&mut store, sent), want);
    let k = entry("k", Some("v"), "", (0, 63, 63));
    for verb in ["get-or-empty", "get"] {
        assert_eq!(one(&mut store, kv(verb, "k", None, 0)), k);
    }
    // What holds is shown without its value.
    let k = entry("k", None, "", (0, 63, 63));
    assert_eq!(one(&mut store, kv("check-session", "k", None, 0)), k);
    assert_eq!(one(&mut store, kv("check-index", "k", None, 63)), k);

    let index = store.snapshot().index() + 1;
    let held = by(kv("lock", "l", Some("v"), 0), "S1");
    let want = entry("l", None, "S1", (1, index, index));
    assert_eq!(one(&mut store, held.clone()), want);
    // Again by the holder.
    let mut again = by(kv("lock", "l", Some("w"), 0), "S1");
    again.kv.as_mut().unwrap().dir_ent.flags = 5;
    let got = one(&mut store, again);
    assert_eq!((got.flags, got.lock_index), (5, 1));
    assert_eq!((got.create_index, got.modify_index), (index, index + 1));
    let checked = by(kv("check-session", "l", None, 0), "S1");
    assert_eq!(one(&mut store, checked).session, "S1");

    let unlock = "failed to unlock key {}, lock isn't held, or is held by another session";
    for (op, text) in [
        (kv("get", "none", None, 0), "key \"none\" doesn't exist"),
        (
            by(kv("check-session", "l", None, 0), "S2"),
            "failed session check for key \"l\", current session \"S1\" != \"S2\"",
        ),
        (
            kv("check-session", "l", None, 0),
            "failed session check for key \"l\", current session \"S1\" != \"\"",
        ),
        (
            kv("check-session", "none", None, 0),
            "failed to check session, key \"none\" doesn't exist",
        ),
        (
            by(kv("check-session", "none", None, 0), "S1"),
            "failed to check session, key \"none\" doesn't exist",
        ),
        (
            kv("check-index", "k", None, 1),
            "failed index check for key \"k\", current modify index 63 != 1",
        ),
        (
            kv("check-index", "k", None, 0),
            "failed index check for key \"k\", current modify index 63 != 0",
        ),
        (
            kv("check-index", "none", None, 0),
            "failed to check index, key \"none\" doesn't exist",
        ),
        (
            kv("check-index", "none", None, 5),
            "failed to check index, key \"none\" doesn't exist",
        ),
        (kv("check-not-exists", "k", None, 0), "key \"k\" exists"),
        (
            by(kv("lock", "l", None, 0), "S2"),
            "failed to lock key \"l\", lock is already held",
        ),
        (kv("lock", "l", None, 0), "missing session"),
        (kv("unlock", "l", None, 0), "missing session"),
        (kv("unlock", "none", None, 0), "missing session"),
        (
            by(kv("lock", "l", None, 0), "nope"),
            "invalid session \"nope\"",
        ),
        (
            by(kv("unlock", "l", None, 0), "S2"),
            &unlock.replace("{}", "\"l\""),
        ),
        (
            by(kv("unlock", "none", None, 0), "S1"),
            &unlock.replace("{}", "\"none\""),
        ),
        (
            kv("cas", "k", None, 0),
            "failed to set key \"k\", index is stale",
        ),
        (
            kv("cas", "none", None, 5),
            "failed to set key \"none\", index is stale",
        ),
        (
            kv("delete-cas", "k", None, 0),
            "failed to delete key \"k\", index is stale",
        ),
        (
            kv("delete-cas", "k", None, 1),
            "failed to delete key \"k\", index is stale",
        ),
    ] {
        assert_eq!(refusal(&mut store, op), text);
    }

    for (verb, index) in [
        ("check-not-exists", 0),
        ("delete-cas", 0),
        ("delete-cas", 5),
        ("delete", 0),
        ("delete-tree", 0),
        ("get-tree", 0),
    ] {
        assert_eq!(
            done(&mut store, kv(verb, "none", None, index)),
            [],
            "{verb}"
        );
    }
    assert_eq!(one(&mut store, kv("cas", "new", Some("v"), 0)).value, None);
    // §9.24, `w18`: each entry shows the key after its own operation.
    let index = store.snapshot().index() + 1;
    let ops = vec![
        by(kv("unlock", "l", Some("w"), 0), "S1"),
        held.clone(),
        kv("set", "l", Some("v"), 0),
        held.clone(),
        by(kv("unlock", "l", Some("v"), 0), "S1"),
        by(kv("lock", "l", Some("v"), 0), "S2"),
    ];
    let (results, snap) = run(&mut store, index, ops).unwrap();
    let shown: Vec<(u64, &str)> = results
        .iter()
        .map(|r| r.kv.as_ref().unwrap())
        .map(|e| (e.lock_index, e.session.as_str()))
        .collect();
    let want = [(1, ""), (2, "S1"), (0, "S1"), (0, "S1"), (0, ""), (1, "S2")];
    assert_eq!(shown, want);
    assert_eq!(snap.kv_get("l").0.unwrap().session, "S2");
}

// req: TXN-001, CAT-001
#[test]
fn objects_that_lack_something() {
    // http-api.md §9.21, "Objects that lack something"; `w4`
    let mut store = Store::new();
    run(&mut store, 1, vec![node("set", "n")]).unwrap();
    let nothing = "service name (Service.Service) is required; both Service ID (Service.ID) and \
                   Service Name cannot be empty";
    let unnamed = "Must provide service name (Service.Service) when service ID is provided";
    let lookup = "failed check lookup: index error: object is missing a value for this index";
    let failed = format!("check lookup failed: {lookup}");
    for (op, text) in [
        (node("", ""), "unknown node operation: "),
        (service("", "", "", ""), "unknown service operation: "),
        (check("", "", "", ""), "unknown check operation: "),
        (node("set", ""), "Must provide node"),
        (node("cas", ""), "Must provide node"),
        (node("get", ""), "node \"\" doesn't exist"),
        (service("set", "n", "", ""), nothing),
        (service("set", "n", "s", ""), unnamed),
        (service("delete", "n", "s", ""), unnamed),
        (service("set", "", "", "s"), "Missing node registration"),
        (
            service("set", "nope", "s", "s"),
            "Missing node registration",
        ),
        (
            service("get", "n", "", "s"),
            "service \"\" on node \"n\" doesn't exist",
        ),
        (check("set", "", "c", ""), &failed),
        (check("set", "n", "", ""), &failed),
        (check("cas", "n", "", ""), &failed),
        (check("get", "", "c", ""), lookup),
        (check("get", "n", "", ""), lookup),
    ] {
        assert_eq!(refusal(&mut store, op), text);
    }
    let set = done(&mut store, service("set", "n", "", "s"));
    assert_eq!(set[0].service.as_ref().unwrap().id, "s");
    assert_eq!(done(&mut store, service("get", "n", "s", "")), set);
    assert_eq!(done(&mut store, service("delete", "n", "", "s")), []);
    assert_eq!(store.snapshot().node_services("n").count(), 0);
}

// req: TXN-001
#[test]
fn unknown_verbs() {
    // http-api.md §9.15, §9.21; `f14`
    let mut store = Store::new();
    for (op, text) in [
        (node("frob", "n"), "unknown node operation: frob"),
        (
            service("frob", "n", "s", "s"),
            "unknown service operation: frob",
        ),
        (check("frob", "n", "c", ""), "unknown check operation: frob"),
        // The verbs of keys are not those of objects.
        (
            node("get-or-empty", "n"),
            "unknown node operation: get-or-empty",
        ),
        (kv("frob", "k", None, 0), "unknown KV operation: frob"),
        (kv("", "k", None, 0), "unknown KV operation: "),
        // unsu text: no session gets here over HTTP (§9.21).
        (session("get", "s"), "unknown Session operation: get"),
    ] {
        assert_eq!(refusal(&mut store, op), text);
    }
}

// req: TXN-001
#[test]
fn an_empty_operation_does_nothing() {
    // http-api.md §9.15, `f14`
    let set = |key: &str| kv("set", key, Some("v"), 0);
    let mut store = Store::new();
    let ops = vec![set("a"), TxnOp::default(), set("b")];
    let (results, snap) = run(&mut store, 1, ops).unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(snap.kv_list("").0.len(), 2);
    let mut w = write(&mut store, 2).unwrap();
    assert_eq!(w.txn(&TxnRequest::default()).unwrap(), Some(vec![]));
    drop(w);
    let intention = TxnOp {
        intention: Some(IntentionRequest::default()),
        ..TxnOp::default()
    };
    let text = "intention operations are not supported";
    assert_eq!(refusal(&mut store, intention), text);
    // §9.21, `w4`: of several in one operation the first counts.
    let mut both = node("set", "both");
    both.kv = set("both").kv;
    assert!(done(&mut store, both)[0].kv.is_some());
    let mut both = service("set", "both2", "s", "s");
    both.node = node("set", "both2").node;
    assert!(done(&mut store, both)[0].node.is_some());
    let snap = store.snapshot();
    assert!(snap.node("both").is_none());
    assert_eq!(snap.node_services("both2").count(), 0);
}

// req: TXN-001, CAT-001
#[test]
fn peers_and_bad_ids() {
    // http-api.md §9.21; `w4`
    let mut store = Store::new();
    run(&mut store, 1, vec![node("set", "n")]).unwrap();
    let peers = "modifying peer-imported catalog objects is not supported";
    for verb in ["set", "cas", "delete", "delete-cas", "get"] {
        let mut node = node(verb, "n");
        node.node.as_mut().unwrap().node.peer_name = "p".into();
        let mut service = service(verb, "n", "s", "s");
        service.service.as_mut().unwrap().service.peer_name = "p".into();
        let mut check = check(verb, "n", "c", "");
        check.check.as_mut().unwrap().check.peer_name = "p".into();
        for op in [node, service, check] {
            assert_eq!(refusal(&mut store, op), peers, "{verb}");
        }
    }
    let with_id = |verb: &str, id: &str| {
        let mut op = node(verb, "other");
        op.node.as_mut().unwrap().node.id = id.into();
        op
    };
    let id = "00000000-0000-4000-8000-0000000000f1";
    // §9.20, `w20`
    for verb in ["set", "cas"] {
        for (bad, text) in [
            ("x", "uuid string is wrong length"),
            (&id[1..], "uuid string is wrong length"),
            (&"g".repeat(36), "uuid is improperly formatted"),
            (
                &id.replace("f1", "fg"),
                "encoding/hex: invalid byte: U+0067 'g'",
            ),
        ] {
            let got = refusal(&mut store, with_id(verb, bad));
            assert_eq!(got, format!("Bad node ID: {text}"), "{bad}");
        }
    }
    for id in ["", &id.to_uppercase(), id] {
        let set = done(&mut store, with_id("set", id));
        assert_eq!(set[0].node.as_ref().unwrap().id, id);
    }
}

// req: TXN-001
#[test]
fn errors_of_every_operation() {
    // http-api.md §9.15, `f14`
    let mut store = Store::new();
    run(&mut store, 2, vec![kv("set", "a", Some("v"), 0)]).unwrap();
    let ops = vec![kv("get", "x", None, 0), kv("get", "y", None, 0)];
    let err = run(&mut store, 3, ops).err().unwrap();
    let want = [
        (0, "key \"x\" doesn't exist"),
        (1, "key \"y\" doesn't exist"),
    ];
    assert_eq!(what(&err), want);
    assert_eq!(store.snapshot().index(), 2);
}

// req: TXN-001, KV-001
#[test]
fn locks_and_sessions_in_a_txn() {
    let mut store = Store::new();
    let lock = |verb: &str, s: &str| by(kv(verb, "t/lock", Some("v"), 0), s);
    let (r, snap) = run(
        &mut store,
        2,
        vec![node("set", "n"), session("set", "s1"), lock("lock", "s1")],
    )
    .unwrap();
    assert_eq!(r[1].kv.as_ref().unwrap().lock_index, 1);
    assert_eq!(snap.session("s1").unwrap().id, "s1");

    // http-api.md §9.21, §9.24; `txn` recording, `lock-unlock`: the entry after it.
    let (r, snap) = run(&mut store, 3, vec![lock("unlock", "s1")]).unwrap();
    assert_eq!(r[0].kv.as_ref().unwrap().session, "");
    assert_eq!(snap.kv_get("t/lock").0.unwrap().session, "");

    // Held by another session, then released by the destroy of its holder.
    run(
        &mut store,
        4,
        vec![session("set", "s2"), lock("lock", "s2")],
    )
    .unwrap();
    let err = run(&mut store, 5, vec![lock("lock", "s1")]).unwrap_err();
    let text = "failed to lock key \"t/lock\", lock is already held";
    assert_eq!(what(&err), [(0, text)]);
    let (_, snap) = run(&mut store, 6, vec![session("delete", "s2")]).unwrap();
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
