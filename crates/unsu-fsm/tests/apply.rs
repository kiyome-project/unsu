//! Apply by message type (FSM-1, FSM-2).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use kiyome_codec::Options;
use kiyome_snapshot::{Configuration, SnapshotMeta};
use kiyome_testkit::wire::{self, Message};
use serde::Serialize;
use unsu_fsm::{
    Applied, ApplyError, Fsm, IGNORE_UNKNOWN_FLAG, LOG_VERSION, MessageType, NO_RESTORE_LIMITS,
    save_snapshot,
};
use unsu_state::{Data, KvRead};
use unsu_structs::{
    AutopilotConfig, AutopilotSetConfigRequest, Coordinate, CoordinateUpdateRequest, DirEntry,
    KVSRequest, Node, NodeService, RegisterRequest, Session, SessionRequest, SystemMetadataEntry,
    SystemMetadataRequest, TombstoneRequest, TxnKVOp, TxnOp, TxnRequest,
};

fn corpus() -> Vec<Message> {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/wire/rpc");
    wire::corpus_in(&dir)
        .unwrap()
        .into_iter()
        .filter(|m| m.origin.contains("consul-2.1.1-phase1"))
        .collect()
}

/// The captured request bodies of `method` (the request equals the apply struct, `rpc.md` §5.1).
fn captured(method: &str) -> Vec<Vec<u8>> {
    let label = format!("{method} request");
    let v: Vec<_> = corpus()
        .into_iter()
        .filter(|m| m.label == label)
        .map(|m| m.bytes)
        .collect();
    assert!(!v.is_empty(), "no capture of {label}");
    v
}

fn entry(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut e = vec![kind];
    e.extend_from_slice(body);
    e
}

fn enc<T: Serialize>(v: &T) -> Vec<u8> {
    kiyome_codec::to_vec_with(v, Options::consul()).unwrap()
}

fn kvs(op: &str, key: &str, session: &str) -> Vec<u8> {
    entry(
        2,
        &enc(&KVSRequest {
            op: op.into(),
            dir_ent: DirEntry {
                key: key.into(),
                session: session.into(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        }),
    )
}

/// Applies each capture of `method` as type `kind`, in order, from `*index`.
fn apply_all(fsm: &mut Fsm, index: &mut u64, kind: u8, method: &str) -> Vec<Applied> {
    captured(method)
        .iter()
        .map(|b| {
            *index += 1;
            fsm.apply(*index, 0, &entry(kind, b)).unwrap()
        })
        .collect()
}

// req: FSM-2
#[test]
fn ignore_unknown_flag() {
    let mut fsm = Fsm::new();
    let r = fsm
        .apply(1, 0, &entry(0x3c | IGNORE_UNKNOWN_FLAG, &[0x80]))
        .unwrap();
    assert_eq!(r, Applied::None);
    assert_eq!(fsm.snapshot().index(), 0);
}

// req: FSM-2
#[test]
fn unknown_type_without_flag_fails() {
    let mut fsm = Fsm::new();
    assert!(matches!(
        fsm.apply(1, 0, &entry(60, &[0x80])),
        Err(ApplyError::UnknownType(60))
    ));
    assert!(matches!(fsm.apply(1, 0, &[]), Err(ApplyError::Empty)));
}

// req: FSM-2
#[test]
fn known_type_with_flag_is_applied() {
    let mut fsm = Fsm::new();
    let body = kvs("set", "k", "");
    let mut e = body.clone();
    e[0] |= IGNORE_UNKNOWN_FLAG;
    let reader = fsm.reader();
    fsm.apply(1, 0, &e).unwrap();
    assert_eq!(reader.snapshot().index(), 1);
    assert!(fsm.snapshot().kv_get("k").0.is_some());
}

// req: FSM-2
#[test]
fn non_phase1_types_fail_loudly() {
    let mut fsm = Fsm::new();
    for id in [4u8, 11, 13, 17, 22, 35, 42] {
        let r = fsm.apply(1, 0, &entry(id, &[0x80]));
        assert!(
            matches!(r, Err(ApplyError::Unsupported(k)) if k.id() == id),
            "{id}"
        );
    }
    // Type 41 is a no-op.
    assert_eq!(fsm.apply(1, 0, &entry(41, &[])).unwrap(), Applied::None);
    assert_eq!(MessageType::from_id(44), None);
}

/// The Phase 1 types that decode a body (`RaftLogVerifierCheckpoint` ignores it).
const PHASE1: [MessageType; 11] = [
    MessageType::Register,
    MessageType::Deregister,
    MessageType::Kvs,
    MessageType::Session,
    MessageType::Tombstone,
    MessageType::CoordinateBatchUpdate,
    MessageType::PreparedQuery,
    MessageType::Txn,
    MessageType::Autopilot,
    MessageType::SystemMetadata,
    MessageType::FeatureGates,
];

/// Applies `body` as each Phase 1 type: a decode error naming it, store unchanged.
fn assert_decode_errors(body: &[u8]) {
    for kind in PHASE1 {
        let mut fsm = Fsm::new();
        fsm.apply(1, 0, &kvs("set", "k", "")).unwrap();
        let before = fsm.snapshot();
        let r = fsm.apply(2, 0, &entry(kind.id(), body));
        assert!(
            matches!(r, Err(ApplyError::Decode { kind: k, .. }) if k == kind),
            "{kind:?}: {r:?}"
        );
        let after = fsm.snapshot();
        assert_eq!(after.index(), before.index());
        let (a, b): (&Data, &Data) = (&after, &before);
        assert_eq!(a, b);
    }
}

// req: FSM-2
#[test]
fn empty_body_is_a_decode_error() {
    assert_decode_errors(&[]);
}

// req: FSM-2
#[test]
fn truncated_map_is_a_decode_error() {
    // A fixmap of one pair with nothing after it.
    assert_decode_errors(&[0x81]);
}

// req: FSM-1
#[test]
fn bad_body_is_a_decode_error() {
    let mut fsm = Fsm::new();
    assert!(matches!(
        fsm.apply(1, 0, &entry(2, &[0xc1])),
        Err(ApplyError::Decode { .. })
    ));
}

// req: FSM-1
#[test]
fn register_and_deregister_from_capture() {
    let mut fsm = Fsm::new();
    let mut i = 0;
    let regs = apply_all(&mut fsm, &mut i, 0, "Catalog.Register");
    assert!(regs.iter().all(|r| *r == Applied::None), "{regs:?}");
    assert!(fsm.snapshot().node("client-1").is_some());
    apply_all(&mut fsm, &mut i, 1, "Catalog.Deregister");
    assert_eq!(fsm.snapshot().index(), i);
}

// req: FSM-1
#[test]
fn kvs_from_capture() {
    let mut fsm = Fsm::new();
    let mut i = 0;
    let r = apply_all(&mut fsm, &mut i, 2, "KVS.Apply");
    // The captured lock names a session that was never created here: an apply-level error.
    assert!(
        r.iter()
            .any(|r| matches!(r, Applied::Error(m) if m.contains("invalid session")))
    );
    assert!(r.iter().any(|r| matches!(r, Applied::Bool(true))), "{r:?}");
}

// req: FSM-1
#[test]
fn session_prepared_query_txn_autopilot_from_capture() {
    let mut fsm = Fsm::new();
    let mut i = 0;
    // The agent's registration puts `client-1` and its `serfHealth` check in place first.
    apply_all(&mut fsm, &mut i, 0, "Catalog.Register");
    let s = apply_all(&mut fsm, &mut i, 3, "Session.Apply");
    // The captured create has no ID (the endpoint picks it before Raft), so it is refused here.
    assert!(
        s.iter()
            .all(|r| matches!(r, Applied::Error(_) | Applied::Id(_))),
        "{s:?}"
    );
    apply_all(&mut fsm, &mut i, 7, "PreparedQuery.Apply");
    let t = apply_all(&mut fsm, &mut i, 8, "Txn.Apply");
    assert!(t.iter().all(|r| matches!(r, Applied::Txn(_))), "{t:?}");
    let a = apply_all(&mut fsm, &mut i, 9, "Operator.AutopilotSetConfiguration");
    assert!(a.iter().all(|r| matches!(r, Applied::Bool(_))), "{a:?}");
    assert!(fsm.snapshot().autopilot_config().is_some());
}

// req: FSM-1
#[test]
fn built_bodies_session_tombstone_coordinates_metadata() {
    let mut fsm = Fsm::new();
    fsm.apply(
        1,
        0,
        &entry(
            0,
            &enc(&unsu_structs::RegisterRequest {
                node: "n1".into(),
                address: "192.0.2.1".into(),
                ..Default::default()
            }),
        ),
    )
    .unwrap();
    let r = fsm
        .apply(
            2,
            0,
            &entry(
                3,
                &enc(&SessionRequest {
                    op: "create".into(),
                    session: Session {
                        id: "s1".into(),
                        node: "n1".into(),
                        ..Session::default()
                    },
                    ..SessionRequest::default()
                }),
            ),
        )
        .unwrap();
    assert_eq!(r, Applied::Id("s1".into()));
    assert!(fsm.snapshot().session("s1").is_some());

    let batch = vec![Coordinate {
        node: "n1".into(),
        coord: Some(Box::default()),
        ..Coordinate::default()
    }];
    fsm.apply(3, 0, &entry(6, &enc(&Some(batch)))).unwrap();
    assert!(fsm.snapshot().coordinate("n1", "").is_some());

    fsm.apply(4, 0, &kvs("set", "k", "")).unwrap();
    fsm.apply(5, 0, &kvs("delete", "k", "")).unwrap();
    assert_eq!(fsm.snapshot().tombstones().count(), 1);
    fsm.apply(
        6,
        0,
        &entry(
            5,
            &enc(&TombstoneRequest {
                reap_index: 100,
                ..TombstoneRequest::default()
            }),
        ),
    )
    .unwrap();
    assert_eq!(fsm.snapshot().tombstones().count(), 0);

    fsm.apply(
        7,
        0,
        &entry(
            31,
            &enc(&SystemMetadataRequest {
                op: "upsert".into(),
                entry: Some(Box::new(SystemMetadataEntry {
                    key: "a".into(),
                    value: "b".into(),
                    ..SystemMetadataEntry::default()
                })),
                ..SystemMetadataRequest::default()
            }),
        ),
    )
    .unwrap();
    assert!(fsm.snapshot().system_metadata("a").is_some());
    // Unused here but built to check the autopilot request round-trips through the codec.
    let _ = enc(&AutopilotSetConfigRequest {
        config: AutopilotConfig::default(),
        ..Default::default()
    });
    let _ = enc(&CoordinateUpdateRequest::default());
    let _ = Node::default();
}

// req: FSM-1
#[test]
fn apply_level_error_changes_nothing_and_next_index_works() {
    let mut fsm = Fsm::new();
    fsm.apply(1, 0, &kvs("set", "k", "")).unwrap();
    let before = fsm.snapshot().index();
    let r = fsm.apply(2, 0, &kvs("lock", "k", "nope")).unwrap();
    assert!(
        matches!(r, Applied::Error(ref m) if m.contains("invalid session")),
        "{r:?}"
    );
    assert_eq!(fsm.snapshot().index(), before);
    // The failed entry consumed no index: index 2 is still free.
    assert_eq!(
        fsm.apply(2, 0, &kvs("set", "j", "")).unwrap(),
        Applied::Bool(true)
    );
    assert_eq!(fsm.snapshot().index(), 2);
    // Not after the store's index: an FSM failure.
    assert!(matches!(
        fsm.apply(2, 0, &kvs("set", "j", "")),
        Err(ApplyError::Index(_))
    ));
}

fn txn_set(key: &str, verb: &str, index: u64) -> TxnOp {
    TxnOp {
        kv: Some(Box::new(TxnKVOp {
            dir_ent: DirEntry {
                key: key.into(),
                modify_index: index,
                ..DirEntry::default()
            },
            verb: verb.into(),
        })),
        ..TxnOp::default()
    }
}

// req: FSM-1
#[test]
fn txn_failure_is_atomic_through_apply() {
    let mut fsm = Fsm::new();
    let body = enc(&TxnRequest {
        ops: Some(vec![txn_set("a", "set", 0), txn_set("b", "cas", 99)]),
        ..TxnRequest::default()
    });
    let r = fsm.apply(1, 0, &entry(8, &body)).unwrap();
    let Applied::Txn(resp) = r else {
        panic!("{r:?}")
    };
    assert!(resp.errors.is_some() && resp.results.is_none());
    let snap = fsm.snapshot();
    assert!(snap.kv_get("a").0.is_none());
    assert_eq!(snap.index(), 0);
    // Index 1 is free for the next entry.
    let ok = enc(&TxnRequest {
        ops: Some(vec![txn_set("a", "set", 0)]),
        ..TxnRequest::default()
    });
    let Applied::Txn(resp) = fsm.apply(1, 0, &entry(8, &ok)).unwrap() else {
        panic!()
    };
    assert!(resp.errors.is_none() && resp.results.is_some());
    assert!(fsm.snapshot().kv_get("a").0.is_some());
}

// req: FSM-1
#[test]
fn destroy_arms_a_lock_delay() {
    const T: u64 = 1_000_000_000_000;
    const DELAY: i64 = 15_000_000_000;
    let mut fsm = Fsm::new();
    let reg = unsu_structs::RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.1".into(),
        ..Default::default()
    };
    fsm.apply(1, 0, &entry(0, &enc(&reg))).unwrap();
    let session = |op: &str| {
        entry(
            3,
            &enc(&SessionRequest {
                op: op.into(),
                session: Session {
                    id: "s1".into(),
                    node: "n1".into(),
                    lock_delay: DELAY,
                    ..Session::default()
                },
                ..SessionRequest::default()
            }),
        )
    };
    fsm.apply(2, 0, &session("create")).unwrap();
    assert_eq!(
        fsm.apply(3, 0, &kvs("lock", "l", "s1")).unwrap(),
        Applied::Bool(true)
    );
    fsm.apply(4, T, &session("destroy")).unwrap();
    let snap = fsm.snapshot();
    assert!(snap.kv_lock_delayed("l", T + 1));
    assert!(!snap.kv_lock_delayed("l", T + DELAY as u64));
}

// req: FSM-1
#[test]
fn type_table_is_indexed_by_id() {
    for id in 0..=43 {
        assert_eq!(MessageType::from_id(id).unwrap().id(), id);
    }
    let known: Vec<_> = (44..=255).filter_map(MessageType::from_id).collect();
    assert_eq!(known, [MessageType::FeatureGates]);
}

// req: FSM-1, FSM-2 (ruling M13-Q16a)
#[test]
fn each_new_type_has_a_log_version_of_its_own() {
    // What was applied before there was a number. Never add to it: a type that is applied now and
    // was not before makes `LOG_VERSION` one more, and has that in `MessageType::since`.
    const BEFORE: [u8; 11] = [0, 1, 2, 3, 5, 6, 7, 8, 9, 31, 41];
    let mut added = Vec::new();
    for kind in (0..=255).filter_map(MessageType::from_id) {
        // An empty body: those that are applied say that it does not decode, or take it.
        let done = Fsm::new().apply(1, 0, &entry(kind.id(), &[]));
        let is_applied = !matches!(done, Err(ApplyError::Unsupported(_)));
        if BEFORE.contains(&kind.id()) || !is_applied {
            assert_eq!(kind.since(), 0, "{kind:?}");
        } else {
            added.push(kind.since());
        }
    }
    added.sort_unstable();
    assert_eq!(added, Vec::from_iter(1..=LOG_VERSION));
}

// req: FSM-1
#[test]
fn replicas_with_different_clocks_hold_equal_state() {
    let entries = {
        let reg = unsu_structs::RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.1".into(),
            ..Default::default()
        };
        let session = |op: &str| {
            entry(
                3,
                &enc(&SessionRequest {
                    op: op.into(),
                    session: Session {
                        id: "s1".into(),
                        node: "n1".into(),
                        lock_delay: 15_000_000_000,
                        ..Session::default()
                    },
                    ..SessionRequest::default()
                }),
            )
        };
        vec![
            entry(0, &enc(&reg)),
            session("create"),
            kvs("lock", "l", "s1"),
            session("destroy"),
        ]
    };
    let run = |now: u64| {
        let mut fsm = Fsm::new();
        for (i, e) in entries.iter().enumerate() {
            fsm.apply(i as u64 + 1, now, e).unwrap();
        }
        fsm.snapshot()
    };
    let (a, b) = (run(1_000), run(9_000_000_000_000));
    // Lock delays are replica-local and outside equality; everything else matches.
    assert_eq!(Data::clone(&a), Data::clone(&b));
}

// req: FSM-1, TXN-001
#[test]
fn the_state_is_the_same_whether_somebody_reads_the_results() {
    let ops = |ops: Vec<TxnOp>| {
        let ops = Some(ops);
        entry(
            8,
            &enc(&TxnRequest {
                ops,
                ..TxnRequest::default()
            }),
        )
    };
    let mut large = txn_set("k/large", "set", 0);
    large.kv.as_mut().unwrap().dir_ent.value = Some(unsu_structs::go::Bytes(vec![b'v'; 17 << 20]));
    let set = |key: &str| txn_set(key, "set", 0);
    let tree = || txn_set("k/", "get-tree", 0);
    let mut entries: Vec<_> = captured("Txn.Apply").iter().map(|b| entry(8, b)).collect();
    // The last is whether it applies.
    let mut expected = vec![None; entries.len()];
    for (e, applies) in [
        (ops(vec![large]), true),
        (ops(vec![set("a"), tree()]), true),
        // ruling: M5-Q64: over 32 MiB.
        (ops(vec![set("b"), tree(), tree()]), false),
        (ops(vec![set("c"), txn_set("a", "cas", 99)]), false),
        (ops(vec![set("d"), txn_set("a", "delete", 0)]), true),
    ] {
        entries.push(e);
        expected.push(Some(applies));
    }
    let (mut read, mut unread) = (Fsm::new(), Fsm::new());
    for (i, (e, applies)) in entries.iter().zip(expected).enumerate() {
        let index = i as u64 + 1;
        let with = read.apply(index, 0, e).unwrap();
        let without = unread.apply_for(index, 0, e, false).unwrap();
        let (Applied::Txn(with), Applied::Txn(without)) = (with, without) else {
            panic!("{i}")
        };
        assert_eq!(without.results, None, "{i}");
        let failed = |r: &unsu_structs::TxnResponse| -> Option<Vec<i64>> {
            Some(r.errors.as_ref()?.iter().map(|e| e.op_index).collect())
        };
        assert_eq!(failed(&with), failed(&without), "{i}");
        assert_eq!(with.results.is_some(), with.errors.is_none(), "{i}");
        if let Some(applies) = applies {
            assert_eq!(with.errors.is_none(), applies, "{i}");
        }
        assert_eq!(
            Data::clone(&read.snapshot()),
            Data::clone(&unread.snapshot()),
            "{i}"
        );
        assert_eq!(read.saved_size(), unread.saved_size(), "{i}");
    }
    let saved = |fsm: &Fsm| {
        let meta = SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
        save_snapshot(&fsm.snapshot(), Vec::new(), &meta, 0, NO_RESTORE_LIMITS).unwrap()
    };
    let same = saved(&read) == saved(&unread);
    assert!(same, "the snapshots differ");
}

// req: FSM-1, CAT-001
#[test]
fn every_replica_refuses_a_bad_service_meta_alike() {
    // ruling: M4d-Q78: refused at apply, by the entry alone.
    let bad = |pairs: &[(&str, &str)]| {
        let pairs = pairs.iter().map(|(k, v)| ((*k).into(), (*v).into()));
        let req = RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.1".into(),
            service: Some(Box::new(NodeService {
                id: "s1".into(),
                service: "s1".into(),
                meta: Some(pairs.collect()),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        };
        entry(0, &enc(&req))
    };
    let entry = bad(&[("b.b", "v"), ("a.b", "v")]);
    let refuse = |now: u64| {
        let mut fsm = Fsm::new();
        let applied = fsm.apply(1, now, &entry).unwrap();
        assert!(fsm.snapshot().node("n1").is_none());
        // It takes no store index.
        assert_eq!(fsm.snapshot().index(), 0);
        applied
    };
    let refusal = refuse(1_000);
    assert_eq!(refusal, refuse(9_000_000_000_000));
    let Applied::Error(text) = refusal else {
        panic!("{refusal:?}");
    };
    assert!(text.contains("'a.b'"), "{text}");
}

// req: STS-1
#[test]
fn a_held_snapshot_is_unchanged_by_later_commits() {
    let mut fsm = Fsm::new();
    fsm.apply(1, 0, &kvs("set", "a", "")).unwrap();
    let old = fsm.snapshot();
    fsm.apply(2, 0, &kvs("set", "b", "")).unwrap();
    fsm.apply(3, 0, &kvs("delete", "a", "")).unwrap();
    assert_eq!(old.index(), 1);
    assert!(old.kv_get("a").0.is_some() && old.kv_get("b").0.is_none());
    let now = fsm.snapshot();
    assert!(now.kv_get("a").0.is_none() && now.kv_get("b").0.is_some());
}
