//! The saved size that [`Fsm`] tracks (ruling M4d-Q99): after every entry it is the size of a
//! full count, on a server that applied the entries and on one that installed their state. And
//! the writes it refuses by that size (ruling M4d-Q100).

#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only

use std::cell::RefCell;
use std::collections::BTreeMap;

use kiyome_codec::Options;
use kiyome_snapshot::{Configuration, Limits, SnapshotMeta, StateBin, write_archive};
use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;
use proptest::sample::select;
use proptest::test_runner::TestRunner;
use serde::Serialize;
use unsu_fsm::{
    Applied, Fsm, IGNORE_UNKNOWN_FLAG, MessageType as M, RestoreLimits, STATE_CEILING, STATE_FULL,
    SavedSize, saved_size,
};
use unsu_state::{Data, KvRead, Snapshot, folds_equal, index_records};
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
// The state takes an ID that is no UUID from a registration in the log.
const NODE_IDS: [&str; 5] = [
    "",
    "00000000-0000-4000-8000-00000000abcd",
    "00000000-0000-4000-8000-00000000ABCD",
    "00000000-0000-4000-8000-000000000001",
    "id-\u{212a}",
];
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

/// The usual ceiling, or one near the sizes that the cases reach.
fn tight() -> impl Strategy<Value = RestoreLimits> {
    prop_oneof![
        2 => Just(STATE_CEILING),
        1 => (2..8_u64, 100..600_u64).prop_map(|(kib, units)| ceiling(kib << 10, units)),
    ]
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
        .run(&(vec(step_op(), 20..=60), tight()), |(ops, limits)| {
            let mut fsm = Fsm::new().with_state_limits(limits);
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
                seen.count("entry refused by the size", answer == Some(full()));
                let over = fsm.saved_size().bytes > limits.archive.state_bin;
                let entry = matches!(op.0, Op::Entry(..)) && after.index() > before.0.index();
                seen.count("entry applied above the ceiling", entry && over);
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
        // A proof that never meets a case does not cover it.
        assert!(*n > 0, "{what}: {n}");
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

/// A ceiling of `bytes` of `state.bin`, and of name copies, and of `units`.
fn ceiling(bytes: u64, units: u64) -> RestoreLimits {
    RestoreLimits {
        archive: Limits {
            state_bin: bytes,
            small_member: 1 << 20,
        },
        max_elements: units,
        decoded_bytes: u64::MAX,
        max_structs: usize::MAX,
        max_depth: usize::MAX,
    }
}

const CEILING: u64 = 64 << 10;
/// The write limit under [`CEILING`]: 3/4 of it (ruling M4d-Q100).
const LIMIT: u64 = 48 << 10;
const UNITS: u64 = 1024;

fn full() -> Applied {
    Applied::Error(STATE_FULL.to_owned())
}

fn apply<T: Serialize>(fsm: &mut Fsm, kind: M, body: &T) -> Applied {
    step(fsm, &(entry(kind, body), 1), 0).unwrap()
}

fn kvs(op: &str, key: &str, len: usize, session: Option<u8>) -> KVSRequest {
    KVSRequest {
        op: op.into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: Some(Bytes(vec![b'x'; len])),
            session: session.map(|n| uuid('5', n)).unwrap_or_default(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    }
}

fn registered(node: &str, service: Option<&str>, checks: &[(&str, &str, &str)]) -> RegisterRequest {
    let checks = checks.iter().map(|(id, status, output)| HealthCheck {
        check_id: (*id).into(),
        status: (*status).into(),
        output: (*output).into(),
        ..HealthCheck::default()
    });
    RegisterRequest {
        node: node.into(),
        address: "192.0.2.1".into(),
        service: service.map(|s| {
            Box::new(NodeService {
                id: s.into(),
                service: s.into(),
                ..NodeService::default()
            })
        }),
        checks: Some(checks.collect()),
        ..RegisterRequest::default()
    }
}

/// What the leader writes for a member (`reconcile.rs`).
fn member(node: &str, service: Option<&str>, status: &str, output: &str) -> RegisterRequest {
    let mut req = registered(node, service, &[("serfHealth", status, output)]);
    req.check = req.checks.take().unwrap().pop().map(Box::new);
    req
}

fn sessions(op: &str, id: u8, behavior: &str, checks: &[&str]) -> SessionRequest {
    SessionRequest {
        op: op.into(),
        session: Session {
            id: uuid('5', id),
            node: "n1".into(),
            behavior: behavior.into(),
            node_checks: Some(checks.iter().map(|c| (*c).to_owned()).collect()),
            ..Session::default()
        },
        ..SessionRequest::default()
    }
}

fn queries(op: &str, id: u8) -> PreparedQueryRequest {
    PreparedQueryRequest {
        op: op.into(),
        query: Some(Box::new(PreparedQuery {
            id: uuid('9', id),
            name: format!("q{id}"),
            service: ServiceQuery {
                service: "web".into(),
                ..ServiceQuery::default()
            },
            ..PreparedQuery::default()
        })),
        ..PreparedQueryRequest::default()
    }
}

fn batch(nodes: &[&str]) -> Vec<Coordinate> {
    let coordinate = |node: &&str| Coordinate {
        node: (*node).into(),
        coord: Some(Box::default()),
        ..Coordinate::default()
    };
    nodes.iter().map(coordinate).collect()
}

fn txn_kv(verb: &str, key: &str, len: usize, session: Option<u8>) -> TxnOp {
    let dir_ent = kvs("", key, len, session).dir_ent;
    TxnOp {
        kv: Some(Box::new(TxnKVOp {
            verb: verb.into(),
            dir_ent,
        })),
        ..TxnOp::default()
    }
}

fn txn_service(verb: &str, node: &str, id: &str, name: &str) -> TxnOp {
    TxnOp {
        service: Some(Box::new(TxnServiceOp {
            verb: verb.into(),
            node: node.into(),
            service: NodeService {
                id: id.into(),
                service: name.into(),
                ..NodeService::default()
            },
        })),
        ..TxnOp::default()
    }
}

fn txn_check(verb: &str, node: &str, id: &str) -> TxnOp {
    TxnOp {
        check: Some(Box::new(TxnCheckOp {
            verb: verb.into(),
            check: HealthCheck {
                node: node.into(),
                check_id: id.into(),
                ..HealthCheck::default()
            },
        })),
        ..TxnOp::default()
    }
}

fn txn_node(verb: &str, node: &str) -> TxnOp {
    TxnOp {
        node: Some(Box::new(TxnNodeOp {
            verb: verb.into(),
            node: Node {
                node: node.into(),
                address: "192.0.2.1".into(),
                ..Node::default()
            },
        })),
        ..TxnOp::default()
    }
}

fn txn_session(verb: &str, id: u8) -> TxnOp {
    TxnOp {
        session: Some(Box::new(TxnSessionOp {
            verb: verb.into(),
            session: sessions("", id, "", &[]).session,
        })),
        ..TxnOp::default()
    }
}

fn txn(ops: Vec<TxnOp>) -> Op {
    let ops = Some(ops);
    entry(
        M::Txn,
        &TxnRequest {
            ops,
            ..TxnRequest::default()
        },
    )
}

/// Sets the key `fill` so that the state has `bytes` bytes.
fn fill(fsm: &mut Fsm, bytes: u64) {
    let mut len = 1000;
    // The second time the length of its own header is known.
    for _ in 0..3 {
        apply(fsm, M::Kvs, &kvs("set", "fill", len, None));
        len = usize::try_from(bytes + len as u64 - fsm.saved_size().bytes).unwrap();
    }
    assert_eq!(fsm.saved_size().bytes, bytes);
}

/// A state of `bytes` bytes at an index of 300 and some, whose length is that of up to 2^16, with
/// a ceiling of [`CEILING`] and [`UNITS`]. It has one of everything that an entry can free.
fn filled(bytes: u64) -> Fsm {
    let mut fsm = Fsm::new();
    let first = entry(
        M::Register,
        &registered(
            "n1",
            Some("web"),
            &[("serfHealth", "passing", ""), ("c1", "passing", "")],
        ),
    );
    assert_eq!(step(&mut fsm, &(first, 300), 0), Some(Applied::None));
    for (kind, body) in [
        (
            M::Session,
            entry(M::Session, &sessions("create", 0, "release", &[])),
        ),
        (
            M::Session,
            entry(M::Session, &sessions("create", 1, "delete", &["c1"])),
        ),
        (M::Kvs, entry(M::Kvs, &kvs("lock", "held", 10, Some(0)))),
        (M::Kvs, entry(M::Kvs, &kvs("lock", "doomed", 0, Some(1)))),
        (M::Kvs, entry(M::Kvs, &kvs("set", "k/a", 0, None))),
        (M::Kvs, entry(M::Kvs, &kvs("set", "k/b", 0, None))),
        (M::Kvs, entry(M::Kvs, &kvs("set", "gone", 0, None))),
        (M::Kvs, entry(M::Kvs, &kvs("delete", "gone", 0, None))),
        (
            M::PreparedQuery,
            entry(M::PreparedQuery, &queries("create", 0)),
        ),
    ] {
        let answer = step(&mut fsm, &(body, 1), 0).unwrap();
        assert!(!matches!(answer, Applied::Error(_)), "{kind:?}: {answer:?}");
    }
    fill(&mut fsm, bytes);
    assert!(fsm.saved_size().units < UNITS / 4 * 3);
    fsm.with_state_limits(ceiling(CEILING, UNITS))
}

/// Applies `op` to `fsm`, and says whether it was accepted. A refusal is [`STATE_FULL`] and
/// changes nothing.
fn accepts(fsm: &mut Fsm, op: &(Op, u64)) -> bool {
    let before = (fsm.snapshot(), fsm.saved_size());
    let answer = step(fsm, op, 0).unwrap();
    assert_eq!(fsm.saved_size(), counted(fsm));
    if answer == full() {
        let after = fsm.snapshot();
        assert_eq!(**after, **before.0, "{op:?}");
        assert_eq!(after.index(), before.0.index(), "{op:?}");
        assert_eq!(fsm.saved_size(), before.1, "{op:?}");
        return false;
    }
    let failed = matches!(
        &answer,
        Applied::Error(_)
            | Applied::Bool(false)
            | Applied::Txn(TxnResponse {
                errors: Some(_),
                ..
            })
    );
    assert!(!failed, "{op:?}: {answer:?}");
    true
}

/// The entries that write something new, one of each kind.
fn growing() -> Vec<Op> {
    let metadata = SystemMetadataRequest {
        op: "upsert".into(),
        entry: Some(Box::new(SystemMetadataEntry {
            key: "m".into(),
            value: "v".into(),
            ..SystemMetadataEntry::default()
        })),
        ..SystemMetadataRequest::default()
    };
    let mut moved = registered("n1", None, &[]);
    moved.address = "192.0.2.100".into();
    // Each differs in one field from what the leader writes for a member.
    let other = |id: &str, name: &str, check_id: &str, service_id: &str| {
        let mut req = member("n2", Some(id), "passing", "");
        req.service.as_mut().unwrap().service = name.into();
        let check = req.check.as_mut().unwrap();
        (check.check_id, check.service_id) = (check_id.into(), service_id.into());
        entry(M::Register, &req)
    };
    vec![
        other("web", "consul", "serfHealth", ""),
        other("consul", "web", "serfHealth", ""),
        other("consul", "consul", "c", ""),
        other("consul", "consul", "serfHealth", "consul"),
        entry(M::Kvs, &kvs("set", "new", 1, None)),
        entry(M::Kvs, &kvs("cas", "new", 1, None)),
        entry(M::Kvs, &kvs("lock", "k/a", 1, Some(0))),
        // ruling: M4d-Q100 (amended): a release writes its value.
        entry(M::Kvs, &kvs("unlock", "held", 100, Some(0))),
        entry(M::Register, &registered("n2", None, &[])),
        entry(M::Register, &registered("n1", Some("db"), &[])),
        entry(
            M::Register,
            &registered("n1", None, &[("c2", "passing", "")]),
        ),
        entry(M::Register, &moved),
        // More than the leader writes for a member.
        entry(
            M::Register,
            &registered("n2", None, &[("serfHealth", "passing", ""), ("c", "", "")]),
        ),
        entry(M::Register, &member("n2", Some("web"), "passing", "")),
        entry(M::Session, &sessions("create", 2, "release", &[])),
        entry(M::PreparedQuery, &queries("create", 1)),
        entry(M::SystemMetadata, &metadata),
        txn(vec![txn_kv("set", "new", 1, None)]),
        txn(vec![txn_kv("unlock", "held", 100, Some(0))]),
        txn(vec![txn_node("set", "n2")]),
        txn(vec![txn_service("set", "n1", "db", "db")]),
        txn(vec![txn_check("set", "n1", "c2")]),
        txn(vec![txn_session("set", 2)]),
    ]
}

/// The entries of M4d-Q100 (c), one of each kind.
fn freeing() -> Vec<Op> {
    let gone = |node: &str, service: &str, check: &str| {
        let req = DeregisterRequest {
            node: node.into(),
            service_id: service.into(),
            check_id: check.into(),
            ..DeregisterRequest::default()
        };
        entry(M::Deregister, &req)
    };
    let mut cas = kvs("delete-cas", "k/a", 0, None);
    // The entry that wrote it is the sixth of `filled`.
    cas.dir_ent.modify_index = 305;
    let reap = TombstoneRequest {
        reap_index: 1 << 20,
        ..TombstoneRequest::default()
    };
    vec![
        gone("n1", "", ""),
        gone("n1", "web", ""),
        gone("n1", "", "c1"),
        entry(M::Session, &sessions("destroy", 0, "", &[])),
        // Leaves the tombstone of `doomed`.
        entry(M::Session, &sessions("destroy", 1, "", &[])),
        entry(M::Tombstone, &reap),
        entry(M::Kvs, &kvs("delete", "k/a", 0, None)),
        entry(M::Kvs, &cas),
        entry(M::Kvs, &kvs("delete-tree", "k/", 0, None)),
        entry(M::PreparedQuery, &queries("delete", 0)),
        txn(vec![
            txn_kv("get", "k/b", 0, None),
            txn_kv("get-tree", "k/", 0, None),
            txn_kv("check-not-exists", "new", 0, None),
            txn_kv("delete", "k/a", 0, None),
        ]),
        txn(vec![{
            let mut op = txn_kv("delete-cas", "k/a", 0, None);
            op.kv.as_mut().unwrap().dir_ent.modify_index = 305;
            op
        }]),
        txn(vec![
            {
                let mut op = txn_kv("check-index", "k/a", 0, None);
                op.kv.as_mut().unwrap().dir_ent.modify_index = 305;
                op
            },
            txn_kv("delete-tree", "k/", 0, None),
        ]),
        txn(vec![
            txn_node("get", "n1"),
            txn_service("get", "n1", "web", "web"),
            txn_check("get", "n1", "c1"),
            txn_check("delete", "n1", "c1"),
        ]),
        txn(vec![txn_service("delete", "n1", "web", "web")]),
        txn(vec![txn_node("delete", "n1")]),
        // `filled` writes the node and all that is on it at 300.
        txn(vec![{
            let mut op = txn_check("delete-cas", "n1", "c1");
            op.check.as_mut().unwrap().check.modify_index = 300;
            op
        }]),
        txn(vec![{
            let mut op = txn_service("delete-cas", "n1", "web", "web");
            op.service.as_mut().unwrap().service.modify_index = 300;
            op
        }]),
        txn(vec![{
            let mut op = txn_node("delete-cas", "n1");
            op.node.as_mut().unwrap().node.modify_index = 300;
            op
        }]),
        txn(vec![txn_session("delete", 1)]),
    ]
}

// req: SNAP-001, ARC-6
#[test]
fn write_over_the_limit_is_refused_alike() {
    // ruling: M4d-Q100: the decision is a function of the state and the entry.
    for op in growing() {
        assert!(
            accepts(&mut filled(LIMIT - 3000), &(op.clone(), 1)),
            "{op:?}"
        );
        let mut answers = Vec::new();
        for now in [0, 1, u64::MAX] {
            let mut fsm = filled(LIMIT);
            assert!(!accepts(&mut fsm, &(op.clone(), 1)), "{op:?}");
            answers.push((step(&mut fsm, &(op.clone(), 1), now), fsm.saved_size()));
        }
        // One that installed the state.
        let mut restored = Fsm::new().with_state_limits(ceiling(CEILING, UNITS));
        restored.restore(saved(&filled(LIMIT)).as_slice()).unwrap();
        answers.push((
            step(&mut restored, &(op.clone(), 1), 7),
            restored.saved_size(),
        ));
        assert!(
            answers.iter().all(|a| *a == answers[0]),
            "{op:?}: {answers:?}"
        );
        assert_eq!(answers[0].0, Some(full()));
    }
}

// req: SNAP-001, ARC-6
#[test]
fn each_dimension_is_limited() {
    let mut fsm = Fsm::new();
    let long = "n".repeat(400);
    apply(&mut fsm, M::Register, &registered(&long, None, &[]));
    for i in 0..10 {
        let id = format!("c{i}");
        apply(
            &mut fsm,
            M::Register,
            &registered(&long, None, &[(&id, "", "")]),
        );
    }
    let size = fsm.saved_size();
    assert!(size.copies > size.bytes, "{size:?}");
    let archive = saved(&fsm);
    let check = entry(M::Register, &registered(&long, None, &[("new", "", "")]));
    let key = entry(M::Kvs, &kvs("set", "new", 0, None));
    // The smallest ceiling whose 3/4 hold `n`.
    let over = |n: u64| n.div_ceil(3) * 4;
    let rows = [
        // The name copies grow past their limit, the bytes stay below it; a key copies nothing.
        (ceiling(over(size.copies), u64::MAX), &check, false),
        (ceiling(over(size.copies), u64::MAX), &key, true),
        (ceiling(u64::MAX, over(size.units)), &key, false),
        (ceiling(u64::MAX, over(size.units) + 40), &key, true),
        (ceiling(u64::MAX, u64::MAX), &check, true),
    ];
    for (limits, op, passes) in rows {
        let mut fsm = Fsm::new().with_state_limits(limits);
        fsm.restore(archive.as_slice()).unwrap();
        assert_eq!(
            accepts(&mut fsm, &(op.clone(), 1)),
            passes,
            "{limits:?} {op:?}"
        );
    }
    // Bytes above the copies.
    let mut fsm = filled(LIMIT);
    assert!(fsm.saved_size().copies < LIMIT / 2);
    assert!(!accepts(&mut fsm, &(key, 1)));
}

// req: SNAP-001, ARC-6
#[test]
fn freeing_entries_pass_at_the_limit() {
    let mut grew = 0;
    for op in freeing() {
        // At the write limit, between the limits, at the ceiling and above it; and with an index
        // that takes two bytes more in every record that is written.
        for bytes in [LIMIT, 56 << 10, CEILING, 70 << 10] {
            for gap in [1, 1 << 16] {
                let mut fsm = filled(bytes);
                let before = (fsm.snapshot(), fsm.saved_size());
                assert!(accepts(&mut fsm, &(op.clone(), gap)), "{bytes} {op:?}");
                assert_ne!(**fsm.snapshot(), **before.0, "{op:?}");
                grew += u32::from(fsm.saved_size().bytes > before.1.bytes);
            }
        }
    }
    // Else (b) would do.
    assert!(grew > 0);
    let mut fsm = filled(CEILING);
    let end = entry(M::Session, &sessions("destroy", 1, "", &[]));
    assert!(accepts(&mut fsm, &(end, 1)));
    let snap = fsm.snapshot();
    assert!(snap.tombstones().any(|t| t.key == "doomed"));
}

// req: SNAP-001, ARC-6, CAT-002
#[test]
fn upkeep_passes_up_to_the_ceiling() {
    const OUTPUT: &str = "a longer output";
    let autopilot = AutopilotSetConfigRequest {
        config: AutopilotConfig {
            redundancy_zone_tag: "zone".into(),
            ..AutopilotConfig::default()
        },
        cas: true,
        ..AutopilotSetConfigRequest::default()
    };
    // As the leader marks a failed member.
    let mut failed = member("n1", None, "critical", OUTPUT);
    failed.skip_node_update = true;
    let mut moved = member("n1", Some("consul"), "passing", OUTPUT);
    moved.address = "192.0.2.100".into();
    let mut respelled = member("N1", None, "passing", OUTPUT);
    respelled.address = "192.0.2.100".into();
    for op in [
        entry(
            M::Register,
            &registered("n1", None, &[("serfHealth", "critical", OUTPUT)]),
        ),
        // Ends session 1, which leaves a tombstone; the request adds nothing.
        entry(
            M::Register,
            &registered("n1", Some("web"), &[("c1", "critical", OUTPUT)]),
        ),
        entry(M::Register, &failed),
        entry(M::Register, &moved),
        entry(M::Register, &respelled),
        entry(M::Register, &member("n2", None, "passing", OUTPUT)),
        entry(
            M::Register,
            &member("n2", Some("consul"), "passing", OUTPUT),
        ),
        entry(M::CoordinateBatchUpdate, &Some(batch(&["n1"]))),
        entry(M::Autopilot, &autopilot),
    ] {
        // The session that ends frees more than the output adds, but for a long one.
        let mut fsm = filled(56 << 10);
        let before = fsm.saved_size();
        assert!(accepts(&mut fsm, &(op.clone(), 1)), "{op:?}");
        let grows = fsm.saved_size().bytes > before.bytes || fsm.saved_size().units > before.units;
        assert_eq!(
            accepts(&mut filled(CEILING), &(op.clone(), 1)),
            !grows,
            "{op:?}"
        );
        assert!(
            !accepts(&mut filled(CEILING + 1000), &(op.clone(), 1)),
            "{op:?}"
        );
    }
    // With an output that is longer than the session it ends.
    let long = "x".repeat(2000);
    let ends = entry(
        M::Register,
        &registered("n1", None, &[("c1", "critical", &long)]),
    );
    let mut fsm = filled(56 << 10);
    assert!(accepts(&mut fsm, &(ends.clone(), 1)));
    assert!(fsm.snapshot().tombstones().any(|t| t.key == "doomed"));
    assert!(fsm.saved_size().bytes > 56 << 10);
    assert!(!accepts(&mut filled(CEILING), &(ends, 1)));
    for op in growing() {
        assert!(!accepts(&mut filled(56 << 10), &(op.clone(), 1)), "{op:?}");
    }
}

// req: SNAP-001, ARC-6, TXN-001
#[test]
fn a_txn_that_mixes_a_delete_and_a_set_is_no_freeing_entry() {
    for bytes in [LIMIT, 56 << 10, CEILING] {
        let delete = || txn_kv("delete", "k/a", 0, None);
        for grows in [
            txn_kv("set", "new", 100, None),
            txn_node("set", "n2"),
            txn_service("set", "n1", "db", "db"),
            txn_check("set", "n1", "c2"),
            txn_session("set", 2),
        ] {
            let op = txn(vec![delete(), grows]);
            assert!(!accepts(&mut filled(bytes), &(op.clone(), 1)), "{op:?}");
        }
        // What it frees is more: (b).
        let swap = txn(vec![
            txn_kv("delete", "fill", 0, None),
            txn_kv("set", "new", 100, None),
        ]);
        assert!(accepts(&mut filled(bytes), &(swap, 1)));
        let release = txn(vec![delete(), txn_kv("unlock", "held", 10, Some(0))]);
        assert!(accepts(&mut filled(bytes), &(release, 1)));
    }
}

// req: SNAP-001, ARC-6
#[test]
fn an_update_that_does_not_grow_passes() {
    let set = |byte: u8| {
        let mut req = kvs("set", "held", 10, None);
        req.dir_ent.value = Some(Bytes(vec![byte; 10]));
        entry(M::Kvs, &req)
    };
    for bytes in [LIMIT, 56 << 10, CEILING] {
        let mut fsm = filled(bytes);
        assert!(accepts(&mut fsm, &(set(b'a'), 1)));
        assert_eq!(fsm.saved_size().bytes, bytes);
        // Documented, not avoided: from 2^16 on the `ModifyIndex` takes two bytes more.
        assert!(!accepts(&mut fsm, &(set(b'b'), 1 << 16)));
    }
}

// req: SNAP-001, ARC-6, KV-001
#[test]
fn a_release_is_judged_like_a_set() {
    // ruling: M4d-Q100 (amended).
    let release = |len| entry(M::Kvs, &kvs("unlock", "held", len, Some(0)));
    let held = |fsm: &Fsm| !fsm.snapshot().kv_get("held").0.unwrap().session.is_empty();
    for bytes in [LIMIT, 56 << 10, CEILING] {
        let mut fsm = filled(bytes);
        assert!(!accepts(&mut fsm, &(release(100), 1)));
        assert!(held(&fsm));
        // The old value, or the end of the session.
        assert!(accepts(&mut fsm, &(release(10), 1)));
        assert!(!held(&fsm));
        let mut fsm = filled(bytes);
        let end = entry(M::Session, &sessions("destroy", 0, "", &[]));
        assert!(accepts(&mut fsm, &(end, 1)));
        assert!(!held(&fsm));
    }
}

/// A state with session 0 on `n1` under a ceiling of [`CEILING`] bytes.
fn with_session() -> Fsm {
    let mut fsm = Fsm::new().with_state_limits(ceiling(CEILING, 1 << 20));
    let node = entry(M::Register, &registered("n1", None, &[]));
    assert_eq!(step(&mut fsm, &(node, 1 << 16), 0), Some(Applied::None));
    let id = apply(&mut fsm, M::Session, &sessions("create", 0, "release", &[]));
    assert_eq!(id, Applied::Id(uuid('5', 0)));
    fsm
}

// req: SNAP-001, ARC-6, KV-001
#[test]
fn releases_do_not_pass_the_ceiling() {
    // ruling: M4d-Q100 (amended): each of these took the state to several times its ceiling.
    let mut fsm = with_session();
    let kv = |op: &str, i: usize, len| {
        (
            entry(M::Kvs, &kvs(op, &format!("k{i:04}"), len, Some(0))),
            1,
        )
    };
    for i in 0..100 {
        assert!(accepts(&mut fsm, &kv("lock", i, 1)));
    }
    let passed = (0..100)
        .filter(|i| accepts(&mut fsm, &kv("unlock", *i, 4000)))
        .count();
    assert!((1..15).contains(&passed), "{passed}");
    assert!(fsm.saved_size().bytes <= LIMIT);

    // No lock held at the limit: a lock with an empty value shrinks the key.
    let mut fsm = with_session();
    let keys = (0..100)
        .take_while(|i| accepts(&mut fsm, &kv("set", *i, 1000)))
        .count();
    for i in 0..keys {
        assert!(accepts(&mut fsm, &kv("lock", i, 0)));
        accepts(&mut fsm, &kv("unlock", i, 4000));
        assert!(fsm.saved_size().bytes <= LIMIT);
    }
}

// req: SNAP-001, ARC-6, CAT-001
#[test]
fn rounds_of_a_deregistration_and_a_swap_stop_at_the_ceiling() {
    // ruling: M4d-Q100 (amended): the index record of a service name takes the spelling of its
    // first instance, one byte a letter or three, so the deregistration of that one lengthens it.
    let (short, long) = ("k".repeat(4000), "\u{212a}".repeat(4000));
    let node = "c".repeat(400);
    let mut fsm = Fsm::new();
    for n in ["a", "b", &node] {
        step(
            &mut fsm,
            &(entry(M::Register, &registered(n, None, &[])), 1 << 16),
            0,
        );
    }
    for i in 0..16 {
        apply(
            &mut fsm,
            M::Register,
            &registered(&node, None, &[(&format!("c{i:02}"), "", "")]),
        );
    }
    let pair = || {
        [
            txn_service("set", "a", "s", &short),
            txn_service("set", "b", "s", &long),
        ]
    };
    assert!(accepts(&mut fsm, &(txn(pair().into()), 1)));
    fill(&mut fsm, LIMIT);
    let mut fsm = fsm.with_state_limits(ceiling(CEILING, 1 << 20));
    let first = DeregisterRequest {
        node: "a".into(),
        service_id: "s".into(),
        ..DeregisterRequest::default()
    };
    let first = (entry(M::Deregister, &first), 1);
    let mut rounds = 0;
    loop {
        let before = fsm.saved_size().bytes;
        assert!(before <= CEILING);
        assert!(accepts(&mut fsm, &first));
        let grown = fsm.saved_size().bytes;
        assert!(grown > before);
        // Both spellings again, for the units and name copies of two checks; and a value longer
        // by what these and the deregistration leave room for.
        let old = fsm
            .snapshot()
            .kv_get("fill")
            .0
            .unwrap()
            .value
            .clone()
            .unwrap()
            .0
            .len();
        let len = old + usize::try_from(grown - before).unwrap() + 1900;
        let mut ops = vec![txn_service("delete", "b", "s", &long)];
        ops.extend(pair());
        ops.extend(
            [2 * rounds, 2 * rounds + 1].map(|i| txn_check("delete", &node, &format!("c{i:02}"))),
        );
        ops.push(txn_kv("set", "fill", len, None));
        if !accepts(&mut fsm, &(txn(ops), 1)) {
            assert!(grown > CEILING, "round {rounds}: {grown}");
            break;
        }
        rounds += 1;
    }
    assert!(rounds > 1, "{rounds}");
    // One such growth past the ceiling, and no way on from there.
    assert!(fsm.saved_size().bytes < CEILING + 4000);
}

// req: SNAP-001, ARC-6
#[test]
fn above_the_ceiling_only_freeing_entries_pass() {
    // ruling: M4d-Q100 (amended): (b) and (d) hold up to the ceiling.
    let shrinks = |fsm: &mut Fsm| accepts(fsm, &(entry(M::Kvs, &kvs("set", "held", 5, None)), 1));
    let release = (entry(M::Kvs, &kvs("unlock", "held", 5, Some(0))), 1);
    let check = |output| {
        let req = registered("n1", None, &[("serfHealth", "warning", output)]);
        (entry(M::Register, &req), 1)
    };
    let mut fsm = filled(CEILING + 900);
    assert!(!shrinks(&mut fsm));
    assert!(!accepts(&mut fsm, &release));
    assert!(!accepts(&mut fsm, &check("")));
    // Deletes lead back below.
    for op in &freeing()[1..3] {
        assert!(fsm.saved_size().bytes > CEILING);
        assert!(accepts(&mut fsm, &(op.clone(), 1)));
    }
    assert!((LIMIT + 1000..CEILING).contains(&fsm.saved_size().bytes));
    assert!(shrinks(&mut fsm));
    assert!(accepts(&mut fsm, &release));
    assert!(accepts(&mut fsm, &check("grown")));
    let delete = entry(M::Kvs, &kvs("delete", "fill", 0, None));
    assert!(accepts(&mut fsm, &(delete, 1)));
    let set = entry(M::Kvs, &kvs("set", "new", 1000, None));
    assert!(accepts(&mut fsm, &(set, 1)));
}

/// Every table and secondary index, but for the lock delays (`Data`'s equality), and the index
/// records.
fn same_state(a: &Fsm, b: &Fsm) -> Result<(), TestCaseError> {
    let (a, b) = (a.snapshot(), b.snapshot());
    let data: (&Data, &Data) = (&a, &b);
    prop_assert_eq!(data.0, data.1);
    prop_assert_eq!(a.index(), b.index());
    prop_assert!(a.table_indexes().eq(b.table_indexes()));
    prop_assert_eq!(index_records(&a), index_records(&b));
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // req: SNAP-001, RFT-003, ARC-6
    #[test]
    fn installed_state_has_the_same_size(
        ops in vec(step_op(), 20..=60),
        next in vec(step_op(), 20),
        room in 0..2000_u64,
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
        same_state(&follower, &leader)?;
        // With the write limit just above the state.
        let size = leader.saved_size();
        let over = |n: u64| (n + room) / 3 * 4;
        let limits = ceiling(over(size.bytes.max(size.copies)), over(size.units));
        let mut leader = leader.with_state_limits(limits);
        let mut follower = follower.with_state_limits(limits);
        for (i, op) in next.iter().enumerate() {
            // Their clocks differ.
            let answers = (step(&mut leader, op, 1), step(&mut follower, op, 1 << 60));
            prop_assert_eq!(&answers.0, &answers.1, "entry {}", i);
            prop_assert_eq!(follower.saved_size(), leader.saved_size(), "entry {}", i);
        }
        same_state(&follower, &leader)?;
    }
}
