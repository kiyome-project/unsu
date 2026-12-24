//! The saved size that [`Fsm`] tracks (ruling M4d-Q99): after every entry it is the size of a
//! full count, on a server that applied the entries and on one that installed their state.

#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only

use std::cell::RefCell;
use std::collections::BTreeMap;

use kiyome_codec::Options;
use kiyome_snapshot::{Configuration, SnapshotMeta, StateBin, write_archive};
use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;
use proptest::sample::select;
use proptest::test_runner::TestRunner;
use serde::Serialize;
use unsu_fsm::{Applied, Fsm, IGNORE_UNKNOWN_FLAG, MessageType as M, SavedSize, saved_size};
use unsu_state::{Snapshot, folds_equal, index_records};
use unsu_structs::go::Bytes;
use unsu_structs::{
    AutopilotConfig, AutopilotSetConfigRequest, Coordinate, CoordinateCoordinate,
    DeregisterRequest, DirEntry, HealthCheck, IndexEntry, KVSRequest, Node, NodeService,
    PreparedQuery, PreparedQueryRequest, RegisterRequest, ServiceQuery, Session, SessionRequest,
    SystemMetadataEntry, SystemMetadataRequest, TombstoneRequest, TxnCheckOp, TxnKVOp, TxnNodeOp,
    TxnOp, TxnRequest, TxnResponse, TxnServiceOp, TxnSessionOp,
};

/// The Phase 1 snapshot (`snapshot.md` §8), with records of types unsu does not model.
const PHASE1: &[u8] = include_bytes!("../../../fixtures/snapshot/consul-2.1.1/snapshot.snap");

// `K` is U+212A, three bytes long, and folds to `k`; `Ⱥ` has two bytes and its lower case three.
const NODES: [&str; 6] = ["n1", "N1", "k2", "K2", "\u{212a}2", "Ⱥ"];
const NODE_IDS: [&str; 4] = ["", "id-a", "ID-A", "id-\u{212a}"];
const SERVICES: [&str; 5] = ["web", "WEB", "\u{212a}v", "kv", "db"];
const SERVICE_IDS: [&str; 5] = ["", "web", "Web", "\u{212a}v", "kv"];
const CHECKS: [&str; 5] = ["serfHealth", "c1", "C1", "ck", "c\u{212a}"];
const STATUSES: [&str; 3] = ["passing", "warning", "critical"];
const KEYS: [&str; 4] = ["k/a", "k/b", "k/", "a"];
const SESSIONS: u8 = 2;

/// One step of a case.
#[derive(Debug, Clone)]
enum Op {
    Entry(M, Vec<u8>),
    /// A type that is not in the table, with the flag that skips it.
    Unknown,
    /// Saves the state and restores it.
    Restore,
    /// Restores [`PHASE1`].
    RestoreGo,
}

fn entry<T: Serialize>(kind: M, body: &T) -> Op {
    let mut raw = vec![kind.id()];
    raw.extend(kiyome_codec::to_vec_with(body, Options::consul()).unwrap());
    Op::Entry(kind, raw)
}

fn uuid(prefix: char, n: u8) -> String {
    format!("{prefix}0000000-0000-0000-0000-0000000000{n:02}")
}

fn of(names: &'static [&'static str]) -> impl Strategy<Value = String> {
    select(names).prop_map(str::to_owned)
}

/// Text whose length is under and over the borders of the msgpack length prefixes.
fn text() -> impl Strategy<Value = String> {
    prop_oneof![Just(0_usize), 1..40_usize, 250..260_usize].prop_map(|n| "x".repeat(n))
}

fn node() -> impl Strategy<Value = Node> {
    (of(&NODES), of(&NODE_IDS), 1..3_u8, option::of(text())).prop_map(|(node, id, addr, meta)| {
        Node {
            node,
            id,
            address: format!("192.0.2.{addr}"),
            meta: meta.map(|m| [("m".to_owned(), m)].into()),
            ..Node::default()
        }
    })
}

fn service() -> impl Strategy<Value = NodeService> {
    (of(&SERVICE_IDS), of(&SERVICES), option::of(text())).prop_map(|(id, service, tag)| {
        NodeService {
            id,
            service,
            tags: tag.map(|t| vec![t]),
            ..NodeService::default()
        }
    })
}

fn check() -> impl Strategy<Value = HealthCheck> {
    let service = prop_oneof![5 => Just(String::new()), 1 => of(&SERVICE_IDS)];
    (of(&NODES), of(&CHECKS), service, of(&STATUSES), text()).prop_map(
        |(node, check_id, service_id, status, output)| HealthCheck {
            node,
            check_id,
            service_id,
            status,
            output,
            ..HealthCheck::default()
        },
    )
}

fn kv() -> impl Strategy<Value = DirEntry> {
    let index = prop_oneof![Just(0), 1..60_u64];
    (of(&KEYS), text(), 0..SESSIONS, 0..300_u64, index).prop_map(|(key, value, s, flags, index)| {
        DirEntry {
            key,
            value: Some(Bytes(value.into_bytes())),
            session: uuid('5', s),
            flags,
            modify_index: index,
            ..DirEntry::default()
        }
    })
}

fn session() -> impl Strategy<Value = Session> {
    let checks = option::weighted(0.2, vec(of(&CHECKS), 1..3));
    (0..SESSIONS, of(&NODES), checks, 0..3_u8).prop_map(|(id, node, node_checks, behavior)| {
        Session {
            id: uuid('5', id),
            node,
            node_checks,
            behavior: if behavior > 0 { "delete" } else { "release" }.into(),
            ..Session::default()
        }
    })
}

fn txn_op() -> impl Strategy<Value = TxnOp> {
    const WRITES: [&str; 3] = ["set", "set", "delete"];
    const KV: [&str; 9] = [
        "set",
        "set",
        "cas",
        "delete",
        "delete-tree",
        "lock",
        "unlock",
        "get-tree",
        "check-not-exists",
    ];
    prop_oneof![
        3 => (of(&KV), kv()).prop_map(|(verb, dir_ent)| TxnOp {
            kv: Some(Box::new(TxnKVOp { verb, dir_ent })),
            ..TxnOp::default()
        }),
        2 => (of(&WRITES), node()).prop_map(|(verb, node)| TxnOp {
            node: Some(Box::new(TxnNodeOp { verb, node })),
            ..TxnOp::default()
        }),
        2 => (of(&WRITES), of(&NODES), service()).prop_map(|(verb, node, service)| TxnOp {
            service: Some(Box::new(TxnServiceOp { verb, node, service })),
            ..TxnOp::default()
        }),
        2 => (of(&WRITES), check()).prop_map(|(verb, check)| TxnOp {
            check: Some(Box::new(TxnCheckOp { verb, check })),
            ..TxnOp::default()
        }),
        1 => (of(&WRITES), session()).prop_map(|(verb, session)| TxnOp {
            session: Some(Box::new(TxnSessionOp { verb, session })),
            ..TxnOp::default()
        }),
    ]
}

fn register() -> impl Strategy<Value = Op> {
    let service = option::of(service().prop_map(Box::new));
    (node(), service, vec(check(), 0..3), any::<bool>()).prop_map(|(n, service, checks, skip)| {
        entry(
            M::Register,
            &RegisterRequest {
                node: n.node,
                id: n.id,
                address: n.address,
                node_meta: n.meta,
                service,
                checks: Some(checks),
                skip_node_update: skip,
                ..RegisterRequest::default()
            },
        )
    })
}

fn deregister() -> impl Strategy<Value = Op> {
    let ids = (option::of(of(&SERVICE_IDS)), option::of(of(&CHECKS)));
    (of(&NODES), ids).prop_map(|(node, (service, check))| {
        entry(
            M::Deregister,
            &DeregisterRequest {
                node,
                service_id: service.unwrap_or_default(),
                check_id: check.unwrap_or_default(),
                ..DeregisterRequest::default()
            },
        )
    })
}

fn query() -> impl Strategy<Value = Op> {
    const OPS: [&str; 5] = ["create", "create", "update", "delete", "bogus"];
    let session = option::of(0..SESSIONS);
    (of(&OPS), 0..3_u8, 0..3_u8, session, text()).prop_map(|(op, id, name, session, token)| {
        let query = PreparedQuery {
            id: uuid('9', id),
            name: format!("q{name}"),
            session: session.map(|s| uuid('5', s)).unwrap_or_default(),
            token,
            service: ServiceQuery {
                service: "web".into(),
                ..ServiceQuery::default()
            },
            ..PreparedQuery::default()
        };
        entry(
            M::PreparedQuery,
            &PreparedQueryRequest {
                op,
                query: Some(Box::new(query)),
                ..PreparedQueryRequest::default()
            },
        )
    })
}

fn coordinates() -> impl Strategy<Value = Op> {
    vec((of(&NODES), of(&["", "seg"]), 0..9_usize), 0..3).prop_map(|batch| {
        let batch = batch.into_iter().map(|(node, segment, n)| Coordinate {
            node,
            segment,
            coord: Some(Box::new(CoordinateCoordinate {
                vec: Some(vec![0.5; n]),
                ..CoordinateCoordinate::default()
            })),
            ..Coordinate::default()
        });
        entry(M::CoordinateBatchUpdate, &Some(batch.collect::<Vec<_>>()))
    })
}

fn autopilot() -> impl Strategy<Value = Op> {
    (any::<bool>(), text()).prop_map(|(cas, tag)| {
        entry(
            M::Autopilot,
            &AutopilotSetConfigRequest {
                cas,
                config: AutopilotConfig {
                    redundancy_zone_tag: tag,
                    ..AutopilotConfig::default()
                },
                ..AutopilotSetConfigRequest::default()
            },
        )
    })
}

fn metadata() -> impl Strategy<Value = Op> {
    const OPS: [&str; 3] = ["upsert", "upsert", "delete"];
    // The first is saved at another place than the others (`snapshot.md` §5).
    const METADATA: [&str; 3] = ["feature-gates-state", "m", ""];
    (of(&OPS), of(&METADATA), text()).prop_map(|(op, key, value)| {
        entry(
            M::SystemMetadata,
            &SystemMetadataRequest {
                op,
                entry: Some(Box::new(SystemMetadataEntry {
                    key,
                    value,
                    ..SystemMetadataEntry::default()
                })),
                ..SystemMetadataRequest::default()
            },
        )
    })
}

fn op() -> impl Strategy<Value = Op> {
    const KV: [&str; 12] = [
        "set",
        "set",
        "lock",
        "lock",
        "lock",
        "lock",
        "unlock",
        "cas",
        "delete",
        "delete-cas",
        "delete-tree",
        "bogus",
    ];
    let kvs = (of(&KV), kv()).prop_map(|(op, dir_ent)| {
        entry(
            M::Kvs,
            &KVSRequest {
                op,
                dir_ent,
                ..KVSRequest::default()
            },
        )
    });
    let sessions = (of(&["create", "create", "destroy"]), session()).prop_map(|(op, session)| {
        entry(
            M::Session,
            &SessionRequest {
                op,
                session,
                ..SessionRequest::default()
            },
        )
    });
    let txn = vec(txn_op(), 1..5).prop_map(|ops| {
        entry(
            M::Txn,
            &TxnRequest {
                ops: Some(ops),
                ..TxnRequest::default()
            },
        )
    });
    let reap = prop_oneof![0..80_u64, 0..1_000_000_u64].prop_map(|reap_index| {
        entry(
            M::Tombstone,
            &TombstoneRequest {
                reap_index,
                ..TombstoneRequest::default()
            },
        )
    });
    prop_oneof![
        30 => register(),
        6 => deregister(),
        24 => kvs,
        16 => sessions,
        14 => txn,
        2 => reap,
        4 => coordinates(),
        8 => query(),
        2 => autopilot(),
        4 => metadata(),
        1 => Just(Op::Entry(M::RaftLogVerifierCheckpoint, vec![M::RaftLogVerifierCheckpoint.id()])),
        1 => Just(Op::Unknown),
        // A body that does not decode.
        1 => Just(Op::Entry(M::Kvs, vec![M::Kvs.id(), 0xc1])),
        1 => Just(Op::Restore),
        1 => Just(Op::RestoreGo),
    ]
}

/// An [`Op`] and how far after the store's index it is applied: far enough to take the index over
/// the borders of its msgpack lengths.
fn step_op() -> impl Strategy<Value = (Op, u64)> {
    (op(), select([1, 1, 1, 130, 40_000].as_slice()))
}

/// Applies `op` at `gap` after the store's index; `None` for an entry that cannot be applied at all.
fn step(fsm: &mut Fsm, (op, gap): &(Op, u64), now: u64) -> Option<Applied> {
    let index = fsm.snapshot().index();
    match op {
        Op::Entry(_, raw) => fsm.apply(index + gap, now, raw).ok(),
        Op::Unknown => fsm
            .apply(index + gap, now, &[IGNORE_UNKNOWN_FLAG | 0x7f])
            .ok(),
        Op::Restore if index == 0 => None,
        Op::Restore => {
            let saved = saved(fsm);
            fsm.restore(saved.as_slice()).unwrap();
            Some(Applied::None)
        }
        Op::RestoreGo => {
            fsm.restore(PHASE1).unwrap();
            Some(Applied::None)
        }
    }
}

fn saved(fsm: &Fsm) -> Vec<u8> {
    let index = fsm.snapshot().index();
    let meta = SnapshotMeta::new(1, index, 0, Configuration::default(), 0);
    fsm.save(Vec::new(), &meta, 0).unwrap()
}

/// The size of a full count, with the longest header.
fn counted(fsm: &Fsm) -> SavedSize {
    saved_size(&fsm.snapshot(), u64::MAX).unwrap()
}

/// How often the cases did what a tracked size can get wrong.
#[derive(Default)]
struct Seen(BTreeMap<&'static str, u32>);

impl Seen {
    fn count(&mut self, what: &'static str, happened: bool) {
        *self.0.entry(what).or_default() += u32::from(happened);
    }

    fn step(&mut self, op: &Op, answer: Option<&Applied>, before: &Snapshot, after: &Snapshot) {
        let kind = match op {
            Op::Entry(kind, _) => Some(*kind),
            _ => None,
        };
        let refused = match answer {
            Some(Applied::Error(_)) => true,
            Some(Applied::Txn(TxnResponse { errors, .. })) => errors.is_some(),
            _ => false,
        };
        self.count("refused entry", refused);
        self.count("refused Txn", refused && kind == Some(M::Txn));
        self.count("undecodable entry", answer.is_none());
        self.count(
            "restore of the own state",
            matches!(op, Op::Restore) && answer.is_some(),
        );
        self.count("restore of another state", matches!(op, Op::RestoreGo));
        let Some(kind) = kind.filter(|_| after.index() > before.index()) else {
            return;
        };
        self.count("Txn that is applied", kind == M::Txn);
        // A named entry that moves has a longer record from each of these on.
        for (what, border) in [
            ("index entry past 2^7", 1 << 7),
            ("index entry past 2^8", 1 << 8),
            ("index entry past 2^16", 1 << 16),
        ] {
            let grew = before
                .index_entries()
                .any(|(k, old)| (1..border).contains(&old) && after.index_entry(k) >= border);
            self.count(what, grew);
        }
        // Whether a child of `n` came in another spelling of its ID, and whether one stayed.
        for n in before.nodes() {
            let renamed = after
                .node_by_id(&n.id)
                .is_some_and(|m| !folds_equal(&m.node, &n.node));
            self.count("node rename", renamed);
            let Some(new) = after.node(&n.node) else {
                self.count("node delete", !renamed);
                continue;
            };
            self.count("node case change", new.node != n.node);
            self.count(
                "node case change that is longer or shorter",
                new.node.len() != n.node.len(),
            );
            let services = before.node_services(&n.node);
            let checks = before.node_checks(&n.node);
            let same = services
                .filter(|s| after.node_service(&n.node, &s.id) == Some(*s))
                .count()
                + checks
                    .filter(|c| after.node_checks(&n.node).any(|d| d == *c))
                    .count();
            self.count("node update under unchanged objects", new != n && same > 0);
            for s in before.node_services(&n.node) {
                let new = after.node_service(&n.node, &s.id);
                self.count("service case change", new.is_some_and(|t| t.id != s.id));
                self.count(
                    "service name case change",
                    new.is_some_and(|t| {
                        t.service != s.service && folds_equal(&t.service, &s.service)
                    }),
                );
            }
            for c in before.node_checks(&n.node) {
                let mut new = after.node_checks(&n.node);
                let respelled =
                    new.any(|d| d.check_id != c.check_id && folds_equal(&d.check_id, &c.check_id));
                self.count("check case change", respelled);
            }
        }
        let sessions = |s: &Snapshot| s.sessions().count();
        let tombstones = |s: &Snapshot| s.tombstones().count();
        let gone = sessions(after) < sessions(before);
        self.count("session end", gone);
        self.count(
            "session end that leaves tombstones",
            gone && kind != M::Txn && tombstones(after) > tombstones(before),
        );
        self.count(
            "tombstones reaped",
            kind == M::Tombstone && tombstones(after) < tombstones(before),
        );
        self.count(
            "coordinate write",
            !after.coordinates().eq(before.coordinates()),
        );
        self.count(
            "prepared query write",
            !after.prepared_queries().eq(before.prepared_queries()),
        );
        let metadata = |s: &Snapshot| -> Vec<_> { s.system_metadata_entries().cloned().collect() };
        self.count("metadata write", metadata(after) != metadata(before));
        self.count(
            "autopilot write",
            after.autopilot_config() != before.autopilot_config(),
        );
    }
}

// req: SNAP-001, ARC-6
#[test]
fn tracked_size_equals_the_full_count() {
    // ruling: M4d-Q99.
    let seen = RefCell::new(Seen::default());
    let config = ProptestConfig {
        source_file: Some(file!()),
        ..ProptestConfig::with_cases(256)
    };
    TestRunner::new(config)
        .run(&vec(step_op(), 20..=60), |ops| {
            let mut fsm = Fsm::new();
            prop_assert_eq!(fsm.saved_size(), counted(&fsm), "a new state machine");
            for (i, op) in ops.iter().enumerate() {
                let before = (fsm.snapshot(), fsm.saved_size());
                let answer = step(&mut fsm, op, 0);
                let after = fsm.snapshot();
                prop_assert_eq!(fsm.saved_size(), counted(&fsm), "entry {}: {:?}", i, answer);
                if matches!(answer, None | Some(Applied::Error(_))) {
                    prop_assert_eq!(fsm.saved_size(), before.1, "entry {}: {:?}", i, answer);
                }
                let mut seen = seen.borrow_mut();
                seen.step(&op.0, answer.as_ref(), &before.0, &after);
                if let Op::Entry(M::Register, raw) = &op.0
                    && answer == Some(Applied::None)
                {
                    let req: RegisterRequest = kiyome_codec::from_slice(&raw[1..]).unwrap();
                    let no_id = req.service.is_some_and(|s| s.id.is_empty());
                    seen.count("service without an ID", no_id);
                }
            }
            Ok(())
        })
        .unwrap();
    let seen = seen.into_inner().0;
    for (what, n) in &seen {
        eprintln!("{n:>6} {what}");
        // The rarest happens some 25 times: a proof that never meets a case does not cover it.
        assert!(*n > 5, "{what}: {n}");
    }
}

// req: SNAP-001, ARC-6
#[test]
fn a_respelled_name_counts_when_its_index_entry_does_not_move() {
    // An archive can give an entry the index of a later write (`Restore::index` takes it as it
    // is): that write then changes the length of the record's name and not its value.
    let register = |node: &str, service: &str| RegisterRequest {
        node: node.into(),
        address: "192.0.2.1".into(),
        service: Some(Box::new(NodeService {
            id: "s".into(),
            service: service.into(),
            ..NodeService::default()
        })),
        ..RegisterRequest::default()
    };
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, 9).unwrap();
    let mut put = |op: Op| {
        if let Op::Entry(kind, raw) = op {
            StateBin::write_record(&mut bin, kind.id(), &raw[1..]);
        }
    };
    put(entry(M::Register, &register("k2", "kv")));
    for key in ["peer.~:node.k2", "peer.~:service.kv"] {
        let key = key.to_owned();
        put(entry(M::Index, &IndexEntry { key, value: 10 }));
    }
    let meta = SnapshotMeta::new(1, 9, 0, Configuration::default(), 0);
    let archive = write_archive(Vec::new(), &meta, &bin, 0).unwrap();
    let mut fsm = Fsm::new();
    fsm.restore(archive.as_slice()).unwrap();
    let respelled = entry(M::Register, &register("\u{212a}2", "\u{212a}v"));
    assert_eq!(step(&mut fsm, &(respelled, 1), 0), Some(Applied::None));
    let names: Vec<_> = (index_records(&fsm.snapshot()).into_iter())
        .filter(|e| e.key.contains('\u{212a}'))
        .map(|e| e.value)
        .collect();
    assert_eq!(names, [10, 10]);
    assert_eq!(fsm.saved_size(), counted(&fsm));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // req: SNAP-001, RFT-003, ARC-6
    #[test]
    fn installed_state_has_the_same_size(
        ops in vec(step_op(), 20..=60),
        next in vec(step_op(), 20),
    ) {
        // ruling: M4d-Q99: else a follower that installed would refuse other writes than its
        // leader (Q79).
        let mut leader = Fsm::new();
        for op in &ops {
            step(&mut leader, op, 0);
        }
        prop_assume!(leader.snapshot().index() > 0);
        let mut follower = Fsm::new();
        follower.restore(saved(&leader).as_slice()).unwrap();
        prop_assert_eq!(follower.saved_size(), leader.saved_size());
        prop_assert_eq!(follower.saved_size(), counted(&follower));
        for (i, op) in next.iter().enumerate() {
            // Their clocks differ.
            let answers = (step(&mut leader, op, 1), step(&mut follower, op, 1 << 60));
            prop_assert_eq!(&answers.0, &answers.1, "entry {}", i);
            prop_assert_eq!(follower.saved_size(), leader.saved_size(), "entry {}", i);
        }
    }
}
