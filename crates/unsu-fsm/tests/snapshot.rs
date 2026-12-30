//! Snapshot save and restore (FSM-3, SNAP-001, SNAP-002, BQ-2).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::cell::Cell;
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};

use kiyome_codec::{Options, Value};
use kiyome_snapshot::{
    ArchiveError, Configuration, Limits, SnapshotMeta, StateBin, read_archive, write_archive,
};
use kiyome_state::WatchSet;
use proptest::prelude::*;
use serde::Serialize;
use serde_json::{Value as Json, json};
use unsu_fsm::{
    DEFAULT_RESTORE_LIMITS, Fsm, NO_RESTORE_LIMITS, RestoreLimits, SnapshotError, prepare_restore,
};
use unsu_state::{Data, IndexKey, KvRead, Snapshot, Table};
use unsu_structs::go::Bytes;
use unsu_structs::{
    Coordinate, CoordinateCoordinate, DeregisterRequest, DirEntry, HealthCheck, IndexEntry,
    KVSRequest, NodeService, PreparedQuery, PreparedQueryRequest, RegisterRequest, ServiceCheck,
    ServiceQuery, Session, SessionRequest, SystemMetadataEntry, TombstoneRequest,
};

/// The Phase 1 snapshot (`snapshot.md` §8).
const PHASE1: &str = "fixtures/snapshot/consul-2.1.1";
/// Every Consul 2.1.1 snapshot in the repository: the Phase 1 one and the
/// two wire captures (Phase 0 and Phase 1 RPC runs).
const ALL: [&str; 3] = [
    PHASE1,
    "fixtures/wire/rpc/consul-2.1.1",
    "fixtures/wire/rpc/consul-2.1.1-phase1",
];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn archive(dir: &str) -> Vec<u8> {
    std::fs::read(root().join(dir).join("snapshot.snap")).unwrap()
}

fn json(dir: &str, file: &str) -> Json {
    serde_json::from_slice(&std::fs::read(root().join(dir).join(file)).unwrap()).unwrap()
}

fn restored(dir: &str) -> Fsm {
    let mut fsm = Fsm::new();
    fsm.restore(archive(dir).as_slice()).unwrap();
    fsm
}

fn data(s: &Snapshot) -> &Data {
    s
}

/// `(kind, raw)` of every record of a `state.bin`.
fn records(bin: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let (_, recs) = StateBin::parse(bin).unwrap();
    recs.map(|r| r.map(|r| (r.kind, r.raw.to_vec())).unwrap())
        .collect()
}

fn state_bin(archive: &[u8]) -> Vec<u8> {
    read_archive(archive).unwrap().state_bin
}

fn meta(index: u64) -> SnapshotMeta {
    SnapshotMeta::new(1, index, 0, Configuration::default(), 0)
}

fn enc<T: Serialize>(v: &T) -> Vec<u8> {
    kiyome_codec::to_vec_with(v, Options::consul()).unwrap()
}

fn entry<T: Serialize>(kind: u8, body: &T) -> Vec<u8> {
    let mut e = vec![kind];
    e.extend(enc(body));
    e
}

fn fired(watch: &mut kiyome_state::Watch) -> bool {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    std::pin::Pin::new(watch).poll(&mut cx).is_ready()
}

// req: SNAP-001
#[test]
fn restores_the_go_snapshot() {
    let mut fsm = Fsm::new();
    let meta = fsm.restore(archive(PHASE1).as_slice()).unwrap();
    assert_eq!((meta.index, meta.term), (55, 2));
    let snap = fsm.snapshot();
    assert_eq!(snap.index(), 55);

    // Per-table counts: `inspect.json` counts records per type label.
    let inspect = json(PHASE1, "inspect.json");
    let count = |label: &str| -> usize {
        let stats = inspect["Stats"].as_array().unwrap();
        let s = stats.iter().find(|s| s["Name"] == label).unwrap();
        usize::try_from(s["Count"].as_u64().unwrap()).unwrap()
    };
    let nodes = snap.nodes().count();
    let services: usize = snap
        .nodes()
        .map(|n| snap.node_services(&n.node).count())
        .sum();
    let checks = snap.checks_in_state("any").count();
    // One Register record per node, per service and per check (§6, §8.2).
    assert_eq!((nodes, services, checks), (6, 7, 8));
    assert_eq!(nodes + services + checks, count("Register"));
    assert_eq!(snap.kv_list("").0.len(), count("KVS"));
    assert_eq!(snap.sessions().count(), count("Session"));
    assert_eq!(snap.tombstones().count(), count("Tombstone"));
    assert_eq!(snap.coordinates().count(), count("CoordinateBatchUpdate"));
    assert_eq!(snap.prepared_queries().count(), count("PreparedQuery"));
    assert_eq!(
        usize::from(snap.autopilot_config().is_some()),
        count("Autopilot")
    );
    assert_eq!(
        snap.system_metadata_entries().count(),
        count("SystemMetadata")
    );
    let opaque = |kind: u8| snap.opaque_records().filter(|(k, _)| *k == kind).count();
    assert_eq!(opaque(13), count("ConnectCA"));
    assert_eq!(opaque(14), count("ConnectCAProviderState"));
    assert_eq!(opaque(15), count("ConnectCAConfig"));
    assert_eq!(opaque(30), count("FederationState"));
    assert_eq!(snap.opaque_records().count(), 4);
    // The chunking state is empty, which the save writes when there is none.
    assert_eq!(count("ChunkingState"), 1);
    assert_eq!(opaque(29), 0);
    // Index records: 9 tables, 12 named entries, 6 tables unsu does not
    // model, and 4 mirrors the save derives (`peer.~:nodes`, `peer.~:services`,
    // `peer.~:checks`, `service_kind.typical`).
    assert_eq!(snap.table_indexes().count(), 9);
    assert_eq!(snap.index_entries().count(), 12);
    assert_eq!(snap.other_index_entries().count(), 6);
    assert_eq!(9 + 12 + 6 + 4, count("Index"));
    assert_eq!(snap.table_index(Table::Nodes), 54);
    assert_eq!(snap.table_index(Table::Coordinates), 55);
    assert_eq!(snap.index_entry(&IndexKey::Node("server-2".into())), 54);
    assert_eq!(snap.index_entry(&IndexKey::KindServiceNames), 22);
    assert_eq!(snap.service_index("web"), 22);
    oracle_spot_checks(&mut fsm);
}

/// Spot checks of the restored Phase 1 snapshot against the live cluster's
/// answers (`oracle.raw.json`).
fn oracle_spot_checks(fsm: &mut Fsm) {
    let snap = fsm.snapshot();
    let oracle = json(PHASE1, "oracle.raw.json");
    // A KV value: `YmV0YQ==` is base64 of `beta`.
    let want = &oracle["/v1/kv/app/config/b"][0];
    assert_eq!(want["Value"], "YmV0YQ==");
    let (got, index) = snap.kv_get("app/config/b");
    let got = got.unwrap();
    assert_eq!(got.value, Some(Bytes(b"beta".to_vec())));
    assert_eq!(got.flags, want["Flags"].as_u64().unwrap());
    assert_eq!(index, want["ModifyIndex"].as_u64().unwrap());
    // A session's lock holder.
    let want = &oracle["/v1/kv/locks/leader"][0];
    let lock = snap.kv_get("locks/leader").0.unwrap();
    assert_eq!(lock.session, want["Session"].as_str().unwrap());
    assert_eq!(lock.lock_index, want["LockIndex"].as_u64().unwrap());
    let holder = snap.session(&lock.session).unwrap();
    let info = &oracle[format!("/v1/session/info/{}", lock.session).as_str()][0];
    assert_eq!(holder.name, info["Name"].as_str().unwrap());
    assert_eq!(holder.behavior, info["Behavior"].as_str().unwrap());
    // The held keys are indexed by their session: invalidating it frees them.
    let destroy = SessionRequest {
        op: "destroy".into(),
        session: Session {
            id: lock.session.clone(),
            ..Session::default()
        },
        ..SessionRequest::default()
    };
    fsm.apply(56, 0, &entry(3, &destroy)).unwrap();
    let after = fsm.snapshot();
    assert_eq!(after.kv_get("locks/leader").0.unwrap().session, "");
    assert_eq!(after.kv_get("locks/second").0.unwrap().session, "");
    // A query template.
    let id = "d383f545-4e69-99d0-551d-c02f3d1a1c52";
    let want = &oracle[format!("/v1/query/{id}").as_str()][0];
    let q = snap.query_template_for("geo-db").unwrap();
    assert_eq!(q.id, id);
    assert_eq!(
        q.template.regexp,
        want["Template"]["Regexp"].as_str().unwrap()
    );
    assert_eq!(
        q.template.r#type,
        want["Template"]["Type"].as_str().unwrap()
    );
    assert_eq!(
        q.service.service,
        want["Service"]["Service"].as_str().unwrap()
    );
    assert_eq!(snap.prepared_query("web-q").unwrap().name, "web-q");
    // The autopilot configuration (the oracle shows durations as Go strings).
    let want = &oracle["/v1/operator/autopilot/configuration"];
    let a = snap.autopilot_config().unwrap();
    assert_eq!(a.cleanup_dead_servers, want["CleanupDeadServers"]);
    assert_eq!(a.disable_upgrade_migration, want["DisableUpgradeMigration"]);
    assert_eq!(want["LastContactThreshold"], "300ms");
    assert_eq!(a.last_contact_threshold, 300_000_000);
    assert_eq!(want["ServerStabilizationTime"], "20s");
    assert_eq!(a.server_stabilization_time, 20_000_000_000);
    assert_eq!(
        a.max_trailing_logs,
        want["MaxTrailingLogs"].as_u64().unwrap()
    );
    assert_eq!(a.min_quorum, want["MinQuorum"].as_u64().unwrap());
    assert_eq!(
        a.redundancy_zone_tag,
        want["RedundancyZoneTag"].as_str().unwrap()
    );
    assert_eq!(
        a.upgrade_version_tag,
        want["UpgradeVersionTag"].as_str().unwrap()
    );
    assert_eq!(
        (a.create_index, a.modify_index),
        (
            want["CreateIndex"].as_u64().unwrap(),
            want["ModifyIndex"].as_u64().unwrap()
        )
    );
}

/// `raw` with the entries of every map sorted by key: two records with the
/// same canonical form differ at most in Go's random map order (`rpc.md` §4).
fn canonical(raw: &[u8]) -> Vec<u8> {
    fn sort(v: &mut Value) {
        match v {
            Value::Map(m) => {
                for (k, v) in m.iter_mut() {
                    sort(k);
                    sort(v);
                }
                m.sort_by_key(|(k, _)| kiyome_codec::to_vec(k).unwrap());
            }
            Value::Array(a) => a.iter_mut().for_each(sort),
            _ => {}
        }
    }
    let mut v: Value = kiyome_codec::from_slice(raw).unwrap();
    sort(&mut v);
    kiyome_codec::to_vec(&v).unwrap()
}

// req: FSM-3, SNAP-002, SNAP-004
#[test]
fn unmodelled_records_round_trip() {
    // Per snapshot: how many Register records (of 21, 5 and 12) come back
    // with their node's maps in another order. Go writes each record's `NodeMeta` and
    // `TaggedAddresses` in random order, and every service and check record
    // repeats the node; unsu keeps one node (the last record's, last wins), so a
    // repeat whose maps Go happened to order differently cannot match.
    let reordered = [(PHASE1, 6), (ALL[1], 3), (ALL[2], 2)];
    for (dir, want_reordered) in reordered {
        let original = archive(dir);
        let mut fsm = Fsm::new();
        let meta = fsm.restore(original.as_slice()).unwrap();
        let saved = fsm.save(Vec::new(), &meta, 0).unwrap();
        assert_eq!(read_archive(saved.as_slice()).unwrap().meta, meta, "{dir}");
        let (want, got) = (state_bin(&original), state_bin(&saved));
        let (want_recs, got_recs) = (records(&want), records(&got));
        assert_eq!(got_recs.len(), want_recs.len(), "{dir}");

        // Every opaque record (13, 14, 15, 30, and 29, here the empty
        // chunking state) comes back byte for byte, in its place.
        let opaque = |recs: &[(u8, Vec<u8>)]| -> Vec<(usize, u8, Vec<u8>)> {
            recs.iter()
                .enumerate()
                .filter(|(_, (k, _))| [13, 14, 15, 29, 30].contains(k))
                .map(|(i, (k, raw))| (i, *k, raw.clone()))
                .collect()
        };
        assert_eq!(opaque(&got_recs), opaque(&want_recs), "{dir}");
        assert_eq!(opaque(&want_recs).len(), 5, "{dir}");

        // Every record has its type in the same place: the save reproduces the
        // 2.1.1 order, the early `feature-gates-state` record included (§5).
        // Every modelled record re-encodes byte for byte, except a Register
        // record whose node maps Go wrote in another order.
        let mut n = 0;
        for (i, (w, g)) in want_recs.iter().zip(&got_recs).enumerate() {
            assert_eq!(g.0, w.0, "{dir}: type of record {i}");
            if g.1 == w.1 {
                continue;
            }
            assert_eq!(w.0, 0, "{dir}: record {i} (type {}) differs", w.0);
            assert_eq!(canonical(&g.1), canonical(&w.1), "{dir}: record {i}");
            n += 1;
        }
        assert_eq!(n, want_reordered, "{dir}");
        // So `state.bin` is byte-identical only when no map moved: none of
        // the three Go snapshots, but every snapshot unsu wrote itself
        // (`restore_of_persist_is_identity`).
        assert_eq!(got == want, n == 0, "{dir}");
    }
}

// req: FSM-3, SNAP-002
#[test]
fn a_fresh_state_saves_the_records_consul_always_writes() {
    let mut fsm = Fsm::new();
    let reg = RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.1".into(),
        ..RegisterRequest::default()
    };
    fsm.apply(1, 0, &entry(0, &reg)).unwrap();
    let saved = fsm.save(Vec::new(), &meta(1), 7).unwrap();
    let recs = records(&state_bin(&saved));
    let kinds: Vec<u8> = recs.iter().map(|(k, _)| *k).collect();
    // The node, the index records (`nodes`, the node's entry, the service
    // kind and their mirrors, by name), and an empty chunking state last.
    assert_eq!(kinds, [0, 16, 16, 16, 16, 16, 29]);
    let phase1 = records(&state_bin(&archive(PHASE1)));
    assert_eq!(recs.last(), phase1.last());
    let names: Vec<String> = recs
        .iter()
        .filter(|(k, _)| *k == 16)
        .map(|(_, raw)| {
            kiyome_codec::from_slice::<unsu_structs::IndexEntry>(raw)
                .unwrap()
                .key
        })
        .collect();
    assert_eq!(
        names,
        [
            "nodes",
            "peer.~:node.n1",
            "peer.~:nodes",
            "peer.~:service_kind.typical",
            "service_kind.typical"
        ]
    );
    // An empty store saves an empty state (and a header).
    let empty = Fsm::new().save(Vec::new(), &meta(1), 0).unwrap();
    assert_eq!(records(&state_bin(&empty)).len(), 1);
}

// req: FSM-3, SNAP-002
#[test]
fn opaque_records_keep_their_place_in_the_persist_order() {
    // Shuffled: a resource, a chunking state with a chunk in flight, a
    // virtual IP, an ACL token, a legacy intention, a peering, a second
    // virtual IP, and one modelled record.
    let chunking = b"\x81\xa8ChunkMap\x81\x01\x90";
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, 9).unwrap();
    let kv = enc(&DirEntry {
        key: "k".into(),
        create_index: 9,
        modify_index: 9,
        ..DirEntry::default()
    });
    for (kind, raw) in [
        (42, &b"\xa1a"[..]),
        (29, &chunking[..]),
        (32, b"\xa1b"),
        (17, b"\xa1c"),
        (2, &kv),
        (12, b"\xa1d"),
        (35, b"\xa1e"),
        (32, b"\xa1f"),
    ] {
        StateBin::write_record(&mut bin, kind, raw);
    }
    let mut fsm = Fsm::new();
    fsm.restore(
        write_archive(Vec::new(), &meta(9), &bin, 0)
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    let saved = records(&state_bin(&fsm.save(Vec::new(), &meta(9), 0).unwrap()));
    let order: Vec<(u8, &[u8])> = saved
        .iter()
        .filter(|(k, _)| *k != 16)
        .map(|(k, raw)| (*k, raw.as_slice()))
        .collect();
    // Virtual IPs first (in restored order), ACLs before KV, intentions after
    // it, then the index records, peering, resources, and the chunking state
    // (kept, as it is not empty) last.
    assert_eq!(
        order,
        [
            (32, &b"\xa1b"[..]),
            (32, b"\xa1f"),
            (17, b"\xa1c"),
            (2, &kv),
            (12, b"\xa1d"),
            (35, b"\xa1e"),
            (42, b"\xa1a"),
            (29, chunking),
        ]
    );
}

/// `fsm` saved at `index`, which must be the bytes of `tests/saved/<name>.snap`: written before the
/// save streamed (ruling M4d-Q101), when it held the whole `state.bin` in memory.
fn saves_as(fsm: &Fsm, index: u64, name: &str) -> Vec<u8> {
    let saved = fsm.save(Vec::new(), &meta(index), 7).unwrap();
    let kept = root().join(format!("crates/unsu-fsm/tests/saved/{name}.snap"));
    let kept = std::fs::read(kept).unwrap();
    assert!(state_bin(&saved) == state_bin(&kept), "{name}: state.bin");
    assert!(saved == kept, "{name}: the archive");
    saved
}

// req: FSM-3, SNAP-001, SNAP-002
#[test]
fn streamed_save_is_byte_identical() {
    saves_as(&restored(PHASE1), 55, "phase1");

    // Every kind of record: the modelled ones of Phase 1, and two of each other type that a
    // snapshot keeps (`snapshot.md` §5).
    let mut recs = records(&state_bin(&archive(PHASE1)));
    recs.retain(|(kind, _)| *kind != 29);
    for i in 0..2 {
        for kind in [
            32, 33, 17, 19, 23, 25, 27, 12, 13, 14, 15, 22, 30, 35, 38, 40, 42, 29,
        ] {
            recs.push((kind, enc(&format!("opaque {kind} {i}"))));
        }
    }
    let mut fsm = Fsm::new();
    fsm.restore(archive_of(55, &recs).as_slice()).unwrap();
    let saved = saves_as(&fsm, 55, "every-kind");
    let mut kinds: Vec<u8> = records(&state_bin(&saved)).iter().map(|r| r.0).collect();
    kinds.sort_unstable();
    kinds.dedup();
    let kept = [
        0, 2, 3, 5, 6, 7, 9, 12, 13, 14, 15, 16, 17, 19, 22, 23, 25, 27, 29, 30, 31, 32, 33, 35,
        38, 40, 42,
    ];
    assert_eq!(kinds, kept);
}

/// An archive at `index` holding `records`.
fn archive_of(index: u64, records: &[(u8, Vec<u8>)]) -> Vec<u8> {
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, index).unwrap();
    for (kind, raw) in records {
        StateBin::write_record(&mut bin, *kind, raw);
    }
    write_archive(Vec::new(), &meta(index), &bin, 0).unwrap()
}

fn node_rec(node: &str, address: &str) -> RegisterRequest {
    RegisterRequest {
        node: node.into(),
        address: address.into(),
        ..RegisterRequest::default()
    }
}

fn session_rec(id: &str, node: &str, name: &str) -> Vec<u8> {
    enc(&Session {
        id: id.into(),
        node: node.into(),
        name: name.into(),
        ..Session::default()
    })
}

fn kv_rec(key: &str, value: &[u8], session: &str) -> Vec<u8> {
    enc(&DirEntry {
        key: key.into(),
        value: Some(Bytes(value.to_vec())),
        session: session.into(),
        lock_index: u64::from(!session.is_empty()),
        ..DirEntry::default()
    })
}

/// The default restore limits with `archive` and `max_elements` replaced as given.
fn limits(state_bin: u64, max_elements: u64) -> RestoreLimits {
    RestoreLimits {
        archive: Limits {
            state_bin,
            ..DEFAULT_RESTORE_LIMITS.archive
        },
        max_elements,
        ..DEFAULT_RESTORE_LIMITS
    }
}

/// `fsm` with one key written at index 1, so a refused restore has a state to keep.
fn with_one_key(mut fsm: Fsm) -> Fsm {
    let set_kv = KVSRequest {
        op: "set".into(),
        dir_ent: DirEntry {
            key: "kept".into(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    };
    fsm.apply(1, 0, &entry(2, &set_kv)).unwrap();
    fsm
}

/// Restores `archive` into `fsm`, expects a failure, and checks that the
/// store kept its index and its data.
fn refused(fsm: &mut Fsm, archive: &[u8]) -> SnapshotError {
    let before = fsm.snapshot();
    let err = fsm.restore(archive).unwrap_err();
    let now = fsm.snapshot();
    assert_eq!(now.index(), before.index());
    assert_eq!(data(&now), data(&before));
    err
}

/// Decode units of one msgpack value under the `Options::max_elements` rules:
/// one per map or array entered and one per entry.
fn units(v: &Value) -> u64 {
    match v {
        Value::Array(items) => 1 + items.iter().map(|i| 1 + units(i)).sum::<u64>(),
        Value::Map(entries) => {
            1 + entries
                .iter()
                .map(|(k, v)| 1 + units(k) + units(v))
                .sum::<u64>()
        }
        _ => 0,
    }
}

// req: FSM-3, ARC-6
#[test]
fn restore_refuses_an_archive_over_its_limits() {
    assert_eq!(
        DEFAULT_RESTORE_LIMITS,
        RestoreLimits {
            archive: Limits {
                state_bin: 1 << 30,
                small_member: 1 << 20
            },
            max_elements: 1 << 26,
            decoded_bytes: 1 << 30,
            max_structs: usize::MAX,
            max_depth: usize::MAX,
        }
    );
    let size = u64::try_from(state_bin(&archive(PHASE1)).len()).unwrap();
    let mut fsm = with_one_key(Fsm::new().with_restore_limits(limits(size - 1, 1 << 22)));
    let err = refused(&mut fsm, &archive(PHASE1));
    assert!(
        matches!(
            err,
            SnapshotError::TooLarge {
                member: "state.bin",
                ..
            }
        ),
        "{err}"
    );
    // At exactly its size it restores.
    let mut fsm = Fsm::new().with_restore_limits(limits(size, 1 << 22));
    assert_eq!(fsm.restore(archive(PHASE1).as_slice()).unwrap().index, 55);
}

// req: FSM-3, ARC-6
#[test]
fn archive_limits_are_applied_as_given() {
    let mut fsm = with_one_key(Fsm::new().with_restore_limits(limits(1024, 1 << 22)));
    let err = refused(&mut fsm, &archive(PHASE1));
    assert!(
        matches!(
            err,
            SnapshotError::TooLarge {
                member: "state.bin",
                limit: 1024
            }
        ),
        "{err}"
    );
}

// req: FSM-3, ARC-6
#[test]
fn budget_is_exact_on_the_phase1_snapshot() {
    let dir = "fixtures/wire/rpc/consul-2.1.1-phase1";
    let need: u64 = records(&state_bin(&archive(dir)))
        .iter()
        // ruling: M4c-Q9 (amended): each record costs one unit besides its elements.
        .map(|(_, raw)| 1 + units(&kiyome_codec::from_slice::<Value>(raw).unwrap()))
        .sum();
    assert!(need > 0);
    let at = |max_elements| Fsm::new().with_restore_limits(limits(1 << 30, max_elements));
    let mut fsm = at(need);
    assert_eq!(fsm.restore(archive(dir).as_slice()).unwrap().index, 50);
    let mut fsm = with_one_key(at(need - 1));
    let err = refused(&mut fsm, &archive(dir));
    assert!(
        matches!(err, SnapshotError::Budget { limit } if limit == need - 1),
        "{err}"
    );
    assert_eq!(
        err.to_string(),
        format!(
            "snapshot needs more than {} decoded elements (limits.restore_max_elements)",
            need - 1
        )
    );
}

// req: FSM-3, ARC-6
#[test]
fn scalar_records_are_charged() {
    // `snapshot.md` §5: type 13 (ConnectCA) is persisted, and unsu keeps it opaque; `0xc0` is
    // msgpack nil, which costs no element units of its own.
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, 1).unwrap();
    for _ in 0..=(1_u32 << 22) {
        StateBin::write_record(&mut bin, 13, &[0xc0]);
    }
    let bytes = write_archive(Vec::new(), &meta(1), &bin, 0).unwrap();
    let mut fsm = with_one_key(Fsm::new().with_restore_limits(limits(1 << 30, 1 << 22)));
    let err = refused(&mut fsm, &bytes);
    assert!(
        matches!(err, SnapshotError::Budget { limit: 4_194_304 }),
        "{err}"
    );
}

// req: FSM-3, ARC-6
#[test]
fn default_limits_restore_every_committed_snapshot() {
    for dir in ALL {
        let mut fsm = Fsm::new().with_restore_limits(DEFAULT_RESTORE_LIMITS);
        fsm.restore(archive(dir).as_slice()).unwrap();
    }
}

// req: FSM-3
#[test]
fn duplicate_records_last_wins() {
    let sid = "11111111-0000-0000-0000-000000000000";
    let with_dups = [
        (0, enc(&node_rec("n1", "192.0.2.1"))),
        (0, enc(&node_rec("n2", "192.0.2.2"))),
        (0, enc(&node_rec("n1", "192.0.2.9"))),
        (3, session_rec(sid, "n1", "first")),
        (3, session_rec(sid, "n2", "second")),
        (2, kv_rec("k", b"one", sid)),
        (2, kv_rec("k", b"two", "")),
    ];
    let mut fsm = Fsm::new();
    fsm.restore(archive_of(5, &with_dups).as_slice()).unwrap();
    let snap = fsm.snapshot();
    assert_eq!(snap.node("n1").unwrap().address, "192.0.2.9");
    let s = snap.session(sid).unwrap();
    assert_eq!((s.name.as_str(), s.node.as_str()), ("second", "n2"));
    assert_eq!(snap.node_sessions("n1").count(), 0);
    assert_eq!(snap.node_sessions("n2").count(), 1);
    let k = snap.kv_get("k").0.unwrap();
    assert_eq!(
        (k.value.clone(), k.session.as_str()),
        (Some(Bytes(b"two".to_vec())), "")
    );
    // The same state, secondary indexes included, as from the last records alone.
    let last = [
        (0, enc(&node_rec("n2", "192.0.2.2"))),
        (0, enc(&node_rec("n1", "192.0.2.9"))),
        (3, session_rec(sid, "n2", "second")),
        (2, kv_rec("k", b"two", "")),
    ];
    let mut only_last = Fsm::new();
    only_last.restore(archive_of(5, &last).as_slice()).unwrap();
    assert_eq!(data(&snap), data(&only_last.snapshot()));
}

// req: FSM-3, CAT-001
#[test]
fn an_archive_with_an_id_twice_or_folded_names_is_refused() {
    // ruling: M4d-Q111
    let with_check = |id: &str| {
        enc(&RegisterRequest {
            check: Some(Box::new(HealthCheck {
                check_id: id.into(),
                ..HealthCheck::default()
            })),
            ..node_rec("n1", "192.0.2.1")
        })
    };
    let first = with_check("c1");
    // ruling: M4d-Q109.
    let with_id = |node: &str, id: &str| {
        enc(&RegisterRequest {
            id: id.into(),
            ..node_rec(node, "192.0.2.1")
        })
    };
    for (first, second, text) in [
        (
            first,
            with_check("C1"),
            "checks \"c1\" and \"C1\" on node \"n1\" of the snapshot have IDs that differ only in case",
        ),
        (
            with_id("n1", "i1"),
            with_id("n2", "i1"),
            "nodes \"n1\" and \"n2\" of the snapshot both have the ID \"i1\"",
        ),
        (
            with_id("n1", "i1"),
            with_id("N1", "i2"),
            "nodes \"n1\" and \"N1\" of the snapshot have names that differ only in case",
        ),
    ] {
        let twice = archive_of(5, &[(0, first), (0, second)]);
        let err = prepare_restore(|| Ok(twice.as_slice()), NO_RESTORE_LIMITS).unwrap_err();
        assert_eq!(err.to_string(), text);
        let err = refused(&mut with_one_key(Fsm::new()), &twice);
        assert_eq!(err.to_string(), text);
    }
}

// req: FSM-3
#[test]
fn restore_keeps_dangling_references_as_stored() {
    // A check record for a node no earlier record stored, bound to a service
    // the node does not have; a session on a node that does not exist; a lock
    // held by a session that does not exist.
    let ghost = RegisterRequest {
        check: Some(Box::new(HealthCheck {
            check_id: "c1".into(),
            service_id: "nope".into(),
            status: "passing".into(),
            ..HealthCheck::default()
        })),
        ..node_rec("ghost", "192.0.2.3")
    };
    let sid = "22222222-0000-0000-0000-000000000000";
    let records = [
        (0, enc(&ghost)),
        (3, session_rec(sid, "missing", "orphan")),
        (2, kv_rec("held", b"v", "dead")),
    ];
    let mut fsm = Fsm::new();
    fsm.restore(archive_of(5, &records).as_slice()).unwrap();
    let snap = fsm.snapshot();
    // The record creates its node; the check keeps its binding.
    assert_eq!(snap.node("ghost").unwrap().address, "192.0.2.3");
    let c = snap.node_checks("ghost").next().unwrap();
    assert_eq!((c.check_id.as_str(), c.service_id.as_str()), ("c1", "nope"));
    assert_eq!(snap.node_sessions("missing").next().unwrap().id, sid);
    assert_eq!(snap.kv_get("held").0.unwrap().session, "dead");

    // Writes go on: the node's delete takes its check, and the dangling lock
    // stays held (no session can be invalidated to free it) until the key is
    // deleted.
    let dereg = DeregisterRequest {
        node: "ghost".into(),
        ..DeregisterRequest::default()
    };
    fsm.apply(6, 0, &entry(1, &dereg)).unwrap();
    let destroy = SessionRequest {
        op: "destroy".into(),
        session: Session {
            id: "dead".into(),
            ..Session::default()
        },
        ..SessionRequest::default()
    };
    fsm.apply(7, 0, &entry(3, &destroy)).unwrap();
    let snap = fsm.snapshot();
    assert!(snap.node("ghost").is_none());
    assert_eq!(snap.checks_in_state("any").count(), 0);
    assert_eq!(snap.kv_get("held").0.unwrap().session, "dead");
    let delete = KVSRequest {
        op: "delete".into(),
        dir_ent: DirEntry {
            key: "held".into(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    };
    fsm.apply(8, 0, &entry(2, &delete)).unwrap();
    assert!(fsm.snapshot().kv_get("held").0.is_none());
}

/// What a failed restore must have returned.
type Is = fn(&SnapshotError) -> bool;

// req: FSM-3, SNAP-001
#[test]
fn unknown_record_type_fails_restore() {
    let mut fsm = restored(PHASE1);
    let before = fsm.snapshot();
    let reader = fsm.reader();
    let mut set = WatchSet::new();
    set.table(Table::Kvs);
    let mut watch = reader.watch(&set, before.index());

    let kv = enc(&DirEntry {
        key: "new".into(),
        ..DirEntry::default()
    });
    let bad = |kind: u8, body: &[u8], index: u64| {
        let mut bin = Vec::new();
        StateBin::write_header(&mut bin, index).unwrap();
        StateBin::write_record(&mut bin, 2, &kv);
        StateBin::write_record(&mut bin, kind, body);
        write_archive(Vec::new(), &meta(index), &bin, 0).unwrap()
    };
    let cases: [(Vec<u8>, Is); 7] = [
        // Not in the §5 table.
        (bad(63, &[0xc0], 99), |e| {
            matches!(e, SnapshotError::UnknownRecord(63))
        }),
        // In the table, but never persisted: the restorer has no handler.
        (bad(1, &[0xc0], 99), |e| {
            matches!(e, SnapshotError::UnknownRecord(1))
        }),
        // Enterprise IDs.
        (bad(64, &[0xc0], 99), |e| {
            matches!(e, SnapshotError::Enterprise(64))
        }),
        (bad(200, &[0xc0], 99), |e| {
            matches!(e, SnapshotError::Enterprise(200))
        }),
        // A modelled record that does not decode as its type.
        (bad(3, &[0x01], 99), |e| {
            matches!(e, SnapshotError::Decode { kind: 3, .. })
        }),
        // A cut record.
        (bad(2, &[0x81], 99), |e| {
            matches!(e, SnapshotError::StateBin(_))
        }),
        // Index 0.
        (bad(2, &kv, 0), |e| matches!(e, SnapshotError::Install(_))),
    ];
    for (input, is) in cases {
        let err = fsm.restore(input.as_slice()).unwrap_err();
        assert!(is(&err), "{err}");
        let now = fsm.snapshot();
        assert_eq!(now.index(), 55);
        assert_eq!(data(&now), data(&before));
        assert!(now.kv_get("new").0.is_none());
        assert!(!fired(&mut watch));
    }
    // A broken archive and a header that is not `{LastIndex}`.
    assert!(matches!(
        fsm.restore(&b"not gzip"[..]),
        Err(SnapshotError::Archive(_))
    ));
    let no_header = write_archive(Vec::new(), &meta(9), &[0x01], 0).unwrap();
    assert!(matches!(
        fsm.restore(no_header.as_slice()),
        Err(SnapshotError::StateBin(_))
    ));
    assert_eq!(
        SnapshotError::Enterprise(64).to_string(),
        "snapshot record type 64 is an Enterprise record that unsu cannot restore"
    );
    assert_eq!(
        SnapshotError::UnknownRecord(63).to_string(),
        "unrecognized snapshot record type 63"
    );
}

// req: BQ-2
#[test]
fn index_moves_backwards_after_restore() {
    let mut fsm = restored(PHASE1);
    let set_kv = KVSRequest {
        op: "set".into(),
        dir_ent: DirEntry {
            key: "later".into(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    };
    fsm.apply(60, 0, &entry(2, &set_kv)).unwrap();
    let reader = fsm.reader();
    let snap = reader.snapshot();
    assert_eq!(snap.index(), 60);
    // A watch on a table the snapshot does not change still fires.
    let mut set = WatchSet::new();
    set.table(Table::PreparedQueries);
    let mut watch = reader.watch(&set, snap.index());
    assert!(!fired(&mut watch));

    fsm.restore(archive(PHASE1).as_slice()).unwrap();
    assert!(fired(&mut watch));
    let snap = reader.snapshot();
    assert_eq!(snap.index(), 55);
    assert!(snap.kv_get("later").0.is_none());
    assert_eq!(snap.kv_get("missing").1, 42, "the restored kvs index");
    // The next entry follows the restored index.
    fsm.apply(56, 0, &entry(2, &set_kv)).unwrap();
    assert_eq!(fsm.snapshot().index(), 56);
}

// req: FSM-3
#[test]
fn save_reports_a_failing_writer() {
    #[derive(Debug)]
    struct Broken;
    impl std::io::Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("disk full"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let fsm = restored(PHASE1);
    let err = fsm.save(Broken, &meta(55), 0).unwrap_err();
    assert!(matches!(err, SnapshotError::Archive(_)), "{err}");
}

/// A write the property test applies.
#[derive(Debug, Clone)]
enum Op {
    Register {
        node: u8,
        service: Option<(u8, u8)>,
        check: Option<(u8, bool, u8)>,
    },
    Deregister {
        node: u8,
        service: Option<u8>,
    },
    Kv {
        op: u8,
        key: u8,
        session: u8,
        value: Vec<u8>,
    },
    SessionCreate {
        id: u8,
        node: u8,
        delete: bool,
        delay: bool,
    },
    SessionDestroy(u8),
    Query {
        id: u8,
        name: u8,
        session: Option<u8>,
        template: bool,
    },
    Coordinate(u8),
    Reap(u64),
}

const NODES: [&str; 3] = ["a", "b", "server-1"];
const SERVICES: [&str; 3] = ["web", "db", "consul"];
const STATUSES: [&str; 3] = ["passing", "warning", "critical"];
const KV_OPS: [&str; 5] = ["set", "delete", "delete-tree", "lock", "unlock"];
const KEYS: [&str; 4] = ["k/a", "k/b", "k/", "locks/leader"];

fn uuid(prefix: char, n: u8) -> String {
    format!("{prefix}0000000-0000-0000-0000-0000000000{n:02}")
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (
            0..3u8,
            proptest::option::of((0..3u8, 0..3u8)),
            proptest::option::of((0..3u8, any::<bool>(), 0..3u8))
        )
            .prop_map(|(node, service, check)| Op::Register {
                node,
                service,
                check
            }),
        (0..3u8, proptest::option::of(0..3u8))
            .prop_map(|(node, service)| Op::Deregister { node, service }),
        (
            0..5u8,
            0..4u8,
            0..3u8,
            proptest::collection::vec(any::<u8>(), 0..3)
        )
            .prop_map(|(op, key, session, value)| Op::Kv {
                op,
                key,
                session,
                value
            }),
        (0..3u8, 0..3u8, any::<bool>(), any::<bool>()).prop_map(|(id, node, delete, delay)| {
            Op::SessionCreate {
                id,
                node,
                delete,
                delay,
            }
        }),
        (0..3u8).prop_map(Op::SessionDestroy),
        (0..3u8, 0..3u8, proptest::option::of(0..3u8), any::<bool>()).prop_map(
            |(id, name, session, template)| Op::Query {
                id,
                name,
                session,
                template
            }
        ),
        (0..3u8).prop_map(Op::Coordinate),
        (0..80u64).prop_map(Op::Reap),
    ]
}

#[allow(clippy::too_many_lines, reason = "one arm per op")]
fn op_entry(op: &Op) -> Vec<u8> {
    let at = |n: u8| usize::from(n);
    match op {
        Op::Register {
            node,
            service,
            check,
        } => entry(
            0,
            &RegisterRequest {
                node: NODES[at(*node)].into(),
                address: format!("192.0.2.{node}"),
                service: service.map(|(id, name)| {
                    Box::new(NodeService {
                        id: format!("s{id}"),
                        service: SERVICES[at(name)].into(),
                        tags: Some(vec![format!("t{id}")]),
                        ..NodeService::default()
                    })
                }),
                check: check.map(|(id, bound, status)| {
                    Box::new(HealthCheck {
                        check_id: format!("c{id}"),
                        service_id: service
                            .filter(|_| bound)
                            .map(|(s, _)| format!("s{s}"))
                            .unwrap_or_default(),
                        status: STATUSES[at(status)].into(),
                        ..HealthCheck::default()
                    })
                }),
                ..RegisterRequest::default()
            },
        ),
        Op::Deregister { node, service } => entry(
            1,
            &DeregisterRequest {
                node: NODES[at(*node)].into(),
                service_id: service.map(|s| format!("s{s}")).unwrap_or_default(),
                ..DeregisterRequest::default()
            },
        ),
        Op::Kv {
            op,
            key,
            session,
            value,
        } => entry(
            2,
            &KVSRequest {
                op: KV_OPS[at(*op)].into(),
                dir_ent: DirEntry {
                    key: KEYS[at(*key)].into(),
                    value: Some(Bytes(value.clone())),
                    session: uuid('5', *session),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            },
        ),
        Op::SessionCreate {
            id,
            node,
            delete,
            delay,
        } => entry(
            3,
            &SessionRequest {
                op: "create".into(),
                session: Session {
                    id: uuid('5', *id),
                    node: NODES[at(*node)].into(),
                    behavior: if *delete { "delete" } else { "release" }.into(),
                    lock_delay: if *delay { 15_000_000_000 } else { 0 },
                    ..Session::default()
                },
                ..SessionRequest::default()
            },
        ),
        Op::SessionDestroy(id) => entry(
            3,
            &SessionRequest {
                op: "destroy".into(),
                session: Session {
                    id: uuid('5', *id),
                    ..Session::default()
                },
                ..SessionRequest::default()
            },
        ),
        Op::Query {
            id,
            name,
            session,
            template,
        } => {
            let mut q = PreparedQuery {
                id: uuid('9', *id),
                name: format!("q{name}"),
                session: session.map(|s| uuid('5', s)).unwrap_or_default(),
                service: ServiceQuery {
                    service: "web".into(),
                    ..ServiceQuery::default()
                },
                ..PreparedQuery::default()
            };
            if *template {
                q.template.r#type = "name_prefix_match".into();
            }
            entry(
                7,
                &PreparedQueryRequest {
                    op: "create".into(),
                    query: Some(Box::new(q)),
                    ..PreparedQueryRequest::default()
                },
            )
        }
        Op::Coordinate(node) => entry(
            6,
            &Some(vec![Coordinate {
                node: NODES[at(*node)].into(),
                coord: Some(Box::new(CoordinateCoordinate {
                    vec: Some(vec![0.5; 8]),
                    ..CoordinateCoordinate::default()
                })),
                ..Coordinate::default()
            }]),
        ),
        Op::Reap(index) => entry(
            5,
            &TombstoneRequest {
                reap_index: *index,
                ..TombstoneRequest::default()
            },
        ),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // req: FSM-3
    #[test]
    fn restore_of_persist_is_identity(
        from_go in any::<bool>(),
        ops in proptest::collection::vec(op(), 0..40),
    ) {
        let mut fsm = if from_go { restored(PHASE1) } else { Fsm::new() };
        let mut index = fsm.snapshot().index();
        for (i, op) in ops.iter().enumerate() {
            index += 1;
            // Lock delays start at the write's time; they stay replica-local.
            let now = u64::try_from(i).unwrap();
            fsm.apply(index, now, &op_entry(op)).unwrap();
        }
        let a = fsm.snapshot();
        prop_assume!(a.index() > 0);
        let saved = fsm.save(Vec::new(), &meta(a.index()), 0).unwrap();
        let mut back = Fsm::new();
        back.restore(saved.as_slice()).unwrap();
        let b = back.snapshot();
        prop_assert_eq!(b.index(), a.index());
        prop_assert_eq!(
            b.table_indexes().collect::<Vec<_>>(),
            a.table_indexes().collect::<Vec<_>>()
        );
        // Every table and secondary index; lock delays are left out (`Data`'s equality).
        prop_assert_eq!(data(&b), data(&a));
        // Saving the restored state writes the same bytes.
        let again = back.save(Vec::new(), &meta(a.index()), 0).unwrap();
        prop_assert!(state_bin(&again) == state_bin(&saved));
    }
}

// req: FSM-3, SNAP-001
#[test]
fn restore_refuses_a_header_above_meta_index() {
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, 7).unwrap();
    let bytes = write_archive(Vec::new(), &meta(6), &bin, 0).unwrap();
    let mut fsm = Fsm::new();
    let err = fsm.restore(bytes.as_slice()).unwrap_err();
    assert!(
        matches!(err, SnapshotError::IndexMismatch { header: 7, meta: 6 }),
        "{err}"
    );
    assert_eq!(fsm.snapshot().index(), 0);
    // A lower header is what the Phase 1 wire capture has (49 under 50).
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, 5).unwrap();
    let bytes = write_archive(Vec::new(), &meta(6), &bin, 0).unwrap();
    assert_eq!(fsm.restore(bytes.as_slice()).unwrap().index, 6);
}

// req: FSM-3
#[test]
fn save_snapshot_writes_a_held_state() {
    let mut fsm = restored(PHASE1);
    let held = fsm.snapshot();
    let at = held.index();
    fsm.apply(
        at + 1,
        0,
        &entry(
            2,
            &KVSRequest {
                op: "set".into(),
                dir_ent: DirEntry {
                    key: "later".into(),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            },
        ),
    )
    .unwrap();
    let via_fn =
        unsu_fsm::save_snapshot(&held, Vec::new(), &meta(at), 0, NO_RESTORE_LIMITS).unwrap();
    let mut again = Fsm::new();
    again.restore(via_fn.as_slice()).unwrap();
    assert!(again.snapshot().kv_get("later").0.is_none());
    assert_eq!(data(&again.snapshot()), data(&held));
}

// req: FSM-3, ARC-6
#[test]
fn restore_limit_errors_name_the_config_key() {
    // ruling: M4c-Q51; the operator sees which key to raise (M4c-Q10).
    let mut fsm = with_one_key(Fsm::new().with_restore_limits(limits(1024, 1 << 22)));
    let err = refused(&mut fsm, &archive(PHASE1)).to_string();
    assert_eq!(
        err,
        "snapshot state.bin is larger than the limit of 1024 bytes (limits.restore_max_bytes)"
    );
    let mut fsm = with_one_key(Fsm::new().with_restore_limits(limits(1 << 30, 10)));
    let err = refused(&mut fsm, &archive(PHASE1)).to_string();
    assert_eq!(
        err,
        "snapshot needs more than 10 decoded elements (limits.restore_max_elements)"
    );
}

/// `archive` with another checksum for `state.bin`.
fn with_a_wrong_sum(archive: &[u8]) -> Vec<u8> {
    let mut tar = Vec::new();
    flate2::read::GzDecoder::new(archive)
        .read_to_end(&mut tar)
        .unwrap();
    // `snapshot.md` §1: `<64 hex digits>  state.bin`.
    let line = b"  state.bin\n";
    let at = tar.windows(line.len()).rposition(|w| w == line).unwrap() - 1;
    tar[at] = if tar[at] == b'0' { b'1' } else { b'0' };
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&tar).unwrap();
    gz.finish().unwrap()
}

/// A record that no session decodes from; it costs one unit.
const NO_SESSION: (u8, &[u8]) = (3, &[0x01]);

// req: FSM-3, SNAP-001, ARC-6
#[test]
fn errors_keep_their_order() {
    let kv = kv_rec("k", b"v", "");
    // `LastIndex` over `Index` 6 or not, a record that does not decode, and one that does.
    let bin = |last_index| {
        let mut bin = Vec::new();
        StateBin::write_header(&mut bin, last_index).unwrap();
        StateBin::write_record(&mut bin, NO_SESSION.0, NO_SESSION.1);
        StateBin::write_record(&mut bin, 2, &kv);
        bin
    };
    let pack = |bin: &[u8]| write_archive(Vec::new(), &meta(6), bin, 0).unwrap();
    let bad_header = [&[0xc1][..], &bin(7)].concat();
    let size = bin(7).len() as u64;
    let many = 1 << 22;
    let cases: [(&str, Vec<u8>, RestoreLimits, Is); 6] = [
        (
            "the size before the sum",
            with_a_wrong_sum(&pack(&bin(7))),
            limits(size - 1, 1),
            |e| {
                matches!(
                    e,
                    SnapshotError::TooLarge {
                        member: "state.bin",
                        ..
                    }
                )
            },
        ),
        (
            "the sum before the header",
            with_a_wrong_sum(&pack(&bad_header)),
            limits(1 << 30, 1),
            |e| {
                matches!(
                    e,
                    SnapshotError::Archive(ArchiveError::Checksum("state.bin"))
                )
            },
        ),
        (
            "the header before the rest",
            pack(&bad_header),
            limits(1 << 30, 1),
            |e| matches!(e, SnapshotError::StateBin(_)),
        ),
        (
            "the index before the budget",
            pack(&bin(7)),
            limits(1 << 30, 1),
            |e| matches!(e, SnapshotError::IndexMismatch { header: 7, meta: 6 }),
        ),
        (
            "the budget before the record",
            pack(&bin(6)),
            limits(1 << 30, 1),
            |e| matches!(e, SnapshotError::Budget { limit: 1 }),
        ),
        ("the record", pack(&bin(6)), limits(1 << 30, many), |e| {
            matches!(e, SnapshotError::Decode { kind: 3, .. })
        }),
    ];
    for (name, archive, limits, is) in cases {
        let mut fsm = with_one_key(Fsm::new().with_restore_limits(limits));
        let err = refused(&mut fsm, &archive);
        assert!(is(&err), "{name}: {err}");
    }
}

// req: FSM-3, ARC-6
#[test]
fn nothing_is_decoded_before_the_budget() {
    let kv = kv_rec("k", b"v", "");
    let need = 2 + units(&kiyome_codec::from_slice::<Value>(&kv).unwrap());
    let archive = archive_of(6, &[(NO_SESSION.0, NO_SESSION.1.to_vec()), (2, kv)]);
    let prepare = |units| prepare_restore(|| Ok(&archive[..]), limits(1 << 30, units));
    let err = prepare(need - 1).unwrap_err();
    assert!(
        matches!(err, SnapshotError::Budget { limit } if limit == need - 1),
        "{err}"
    );
    let err = prepare(need).unwrap_err();
    assert!(
        matches!(err, SnapshotError::Decode { kind: 3, .. }),
        "{err}"
    );
}

// req: FSM-3, SNAP-001, ARC-6
#[test]
fn an_archive_is_opened_twice() {
    // ruling: M5-Q76
    let good = archive(PHASE1);
    let opened = Cell::new(0);
    let prepare = |archive: &[u8], limits, fails_at| {
        opened.set(0);
        prepare_restore(
            || {
                opened.set(opened.get() + 1);
                if opened.get() == fails_at {
                    return Err(io::Error::other("gone"));
                }
                Ok(archive)
            },
            limits,
        )
    };
    assert_eq!(
        prepare(&good, NO_RESTORE_LIMITS, 0).unwrap().meta().index,
        55
    );
    assert_eq!(opened.get(), 2);
    for (bad, limits) in [
        (&b"not gzip"[..], NO_RESTORE_LIMITS),
        (&with_a_wrong_sum(&good)[..], NO_RESTORE_LIMITS),
        (&good[..], limits(1 << 30, 10)),
    ] {
        prepare(bad, limits, 0).unwrap_err();
        assert_eq!(opened.get(), 1);
    }
    for at in [1, 2] {
        let err = prepare(&good, NO_RESTORE_LIMITS, at).unwrap_err();
        assert_eq!(opened.get(), at);
        assert!(
            matches!(&err, SnapshotError::Archive(ArchiveError::Io(e)) if e.to_string() == "gone"),
            "{err}"
        );
    }
}

// req: FSM-3, ARC-6
#[test]
fn a_record_that_decodes_to_more_than_its_limit_is_refused() {
    // ruling: M5-Q91: 50 000 empty checks, 50 KB, are some 40 MiB decoded, and take as much
    // again and 15 MiB when they are stored; two such
    // records share the limit.
    let record = |checks: u16| {
        let checks = [
            &[0xdc][..],
            &checks.to_be_bytes(),
            &vec![0x80; checks.into()],
        ]
        .concat();
        [&b"\x82\xa4Node\xa1n\xa6Checks"[..], &checks].concat()
    };
    let decoded = |bytes| RestoreLimits {
        decoded_bytes: bytes,
        ..DEFAULT_RESTORE_LIMITS
    };
    let one = archive_of(6, &[(0, record(50_000))]);
    let two = archive_of(6, &[(0, record(50_000)), (0, record(50_000))]);
    let prepare = |archive: &[u8], bytes| prepare_restore(|| Ok(archive), decoded(bytes));
    prepare(&one, 128 << 20).unwrap();
    let err = prepare(&two, 128 << 20).unwrap_err();
    assert!(
        matches!(err, SnapshotError::DecodedTooLarge { limit } if limit == 128 << 20),
        "{err}"
    );
    assert_eq!(
        err.to_string(),
        "snapshot decodes to more than 134217728 bytes (limits.restore_max_bytes)"
    );
    prepare(&two, u64::MAX).unwrap();
}

// req: FSM-3, ARC-6
#[test]
fn a_list_longer_than_its_struct_is_refused() {
    // Index records (type 16) as `[Key, Value]`, and with a third element.
    let list = |raw: &[u8]| archive_of(6, &[(16, raw.to_vec())]);
    let mut fsm = Fsm::new();
    fsm.restore(&list(b"\x92\xa3kvs\x05")).unwrap();
    assert_eq!(fsm.snapshot().table_index(Table::Kvs), 5);
    let err = refused(&mut fsm, &list(b"\x93\xa3kvs\x05\x07"));
    assert!(
        matches!(err, SnapshotError::Decode { kind: 16, .. }),
        "{err}"
    );
}

// req: FSM-3, ARC-6
#[test]
fn records_kept_as_they_are_count_as_memory() {
    // ruling: M5-Q91: type 13 (ConnectCA, `snapshot.md` §5) of one byte each, 40 more in memory.
    let archive = archive_of(6, &vec![(13, vec![0xc0]); 100]);
    let prepare = |bytes| {
        let limits = RestoreLimits {
            decoded_bytes: bytes,
            ..DEFAULT_RESTORE_LIMITS
        };
        prepare_restore(|| Ok(&archive[..]), limits)
    };
    // And two for the buffer of the largest record.
    prepare(4102).unwrap();
    let err = prepare(4101).unwrap_err();
    assert!(
        matches!(err, SnapshotError::DecodedTooLarge { limit: 4101 }),
        "{err}"
    );
}

/// `N` objects of `size` bytes, whose names `prepare_restore` holds `copies` times, are charged
/// 300 bytes each beside that (ruling M5-Q91). `records` makes the records from the names.
fn charged(kind: u8, size: usize, copies: usize, records: impl Fn(&[String]) -> Vec<Json>) {
    const N: usize = 100;
    for len in [4, 2000] {
        let names: Vec<String> = (0..N).map(|i| format!("{i:0len$}")).collect();
        let records: Vec<_> = (records(&names).iter()).map(|r| (kind, enc(r))).collect();
        let largest = records.iter().map(|(_, r)| r.len()).max().unwrap();
        let archive = archive_of(6, &records);
        let prepare = |bytes: usize| {
            let limits = RestoreLimits {
                decoded_bytes: bytes as u64,
                ..DEFAULT_RESTORE_LIMITS
            };
            prepare_restore(|| Ok(&archive[..]), limits).map(drop)
        };
        let least = N * (size + 300 + copies * len) + 2 * largest;
        let err = prepare(least - 1).unwrap_err();
        assert!(
            matches!(err, SnapshotError::DecodedTooLarge { .. }),
            "type {kind}: {err}"
        );
        // Short other strings, and for a list the record around it.
        prepare(least + N * 40 + 1000).unwrap_or_else(|e| panic!("type {kind}: {e}"));
    }
}

// req: FSM-3, ARC-6
#[test]
fn each_stored_object_is_charged() {
    let each = |record: fn(&str) -> Json| {
        move |names: &[String]| names.iter().map(|n| record(n)).collect::<Vec<_>>()
    };
    let register = size_of::<RegisterRequest>();
    charged(0, register, 3, each(|n| json!({"Node": n})));
    let service = |n: &str| json!({"Node": "n", "Service": {"ID": n}});
    charged(0, register + size_of::<NodeService>(), 3, each(service));
    let check = |n: &str| json!({"Node": "n", "Check": {"CheckID": n}});
    charged(0, register + size_of::<HealthCheck>(), 4, each(check));
    charged(2, size_of::<DirEntry>(), 3, each(|n| json!({"Key": n})));
    charged(5, size_of::<DirEntry>(), 2, each(|n| json!({"Key": n})));
    charged(3, size_of::<Session>(), 4, each(|n| json!({"ID": n})));
    charged(7, size_of::<PreparedQuery>(), 4, each(|n| json!({"ID": n})));
    charged(16, size_of::<IndexEntry>(), 1, each(|n| json!({"Key": n})));
    let metadata = size_of::<SystemMetadataEntry>();
    charged(31, metadata, 2, each(|n| json!({"Key": n})));
    // A list is held until all it has are stored. A session's checks are each filed.
    charged(0, 2 * size_of::<HealthCheck>(), 4, |names| {
        let checks: Vec<_> = names.iter().map(|n| json!({"CheckID": n})).collect();
        vec![json!({"Node": "n", "Checks": checks})]
    });
    charged(6, 2 * size_of::<Coordinate>(), 2, |names| {
        vec![names.iter().map(|n| json!({"Node": n})).collect()]
    });
    for list in ["Checks", "NodeChecks"] {
        charged(3, size_of::<String>(), 1, |names| {
            vec![json!({"ID": "s", list: names})]
        });
    }
    charged(3, size_of::<ServiceCheck>(), 1, |names| {
        let checks: Vec<_> = names.iter().map(|n| json!({"ID": n})).collect();
        vec![json!({"ID": "s", "ServiceChecks": checks})]
    });
}
