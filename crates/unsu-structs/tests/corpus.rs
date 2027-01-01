//! Every captured Consul 2.1.1 msgpack object decodes into its generated type and
//! re-encodes byte-identically with the Consul codec option (WIRE-007, SNAP-001;
//! ADR-0013, ADR-0014).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use kiyome_codec::{Error, Options, Value};
use kiyome_testkit::wire::{self, Connection, Message};
use serde::Serialize;
use serde::de::DeserializeOwned;
use unsu_structs::{
    AutopilotConfig, AutopilotHealthReply, AutopilotSetConfigRequest, AutopilotStateReply,
    CAConfiguration, CAConsulProviderState, CARoot, ChecksInStateRequest, ChunkingState,
    CoordinateUpdateRequest, Coordinates, DCSpecificRequest, DatacenterMap, DatacentersRequest,
    DeregisterRequest, DirEntry, EventFireRequest, FeatureGateGetRequest, FeatureGateGetResponse,
    FederationStateRequest, IndexEntry, IndexedCheckServiceNodes, IndexedCoordinates,
    IndexedDirEntries, IndexedHealthChecks, IndexedKeyList, IndexedNodeServiceList,
    IndexedNodeServices, IndexedNodes, IndexedPreparedQueries, IndexedServiceNodes,
    IndexedServices, IndexedSessions, KVSRequest, KeyListRequest, KeyRequest, NodeSpecificRequest,
    PreparedQuery, PreparedQueryExecuteRequest, PreparedQueryExecuteResponse,
    PreparedQueryExplainResponse, PreparedQueryRequest, PreparedQuerySpecificRequest,
    RaftConfigurationResponse, RaftRemovePeerRequest, RegisterRequest, ServiceSpecificRequest,
    Session, SessionRequest, SessionSpecificRequest, SnapshotRequest, SnapshotResponse,
    SystemMetadataEntry, TxnRequest, TxnResponse,
};

/// Totals of both captures (rpc.md sections 4 and 5.1, snapshot.md sections 4 and 8): msgpack-RPC
/// bodies, records of the two `rpc/*/snapshot.snap` archives and of the Phase 1 snapshot, and the
/// snapshot-connection headers (3 connections, request and response each).
const RPC_BODIES: usize = 206;
const SNAPSHOT_RECORDS: usize = 99;
const PHASE1_SNAPSHOT_RECORDS: usize = 84;
const SNAPSHOT_HEADERS: usize = 6;
/// Error replies (header `Error` set): `"{method} error"`, body `0x80`.
const ERROR_REPLIES: usize = 3;
/// `"-"` samples (samples.toml): Go `struct{}` replies and one request (the autopilot `State` reply is typed).
const UNTYPED: usize = 24;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn capture(name: &str) -> Vec<u8> {
    std::fs::read(root().join("fixtures/wire/rpc/consul-2.1.1").join(name)).unwrap()
}

/// `samples.toml`: label -> type name.
fn samples() -> BTreeMap<String, String> {
    let text = std::fs::read_to_string(root().join("docs/protocol/schema/samples.toml")).unwrap();
    let table: toml::Table = toml::from_str(&text).unwrap();
    let mut out = BTreeMap::new();
    for (section, prefix) in [("rpc", ""), ("snapshot", "snapshot ")] {
        for (k, v) in table[section].as_table().unwrap() {
            out.insert(format!("{prefix}{k}"), v.as_str().unwrap().to_owned());
        }
    }
    out
}

fn round_trip<T: DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<Vec<u8>, Error> {
    let value: T = kiyome_codec::from_slice(bytes)?;
    kiyome_codec::to_vec_with(&value, Options::consul())
}

/// Decodes `bytes` as the named type and encodes it again with Consul's rules.
fn reencode(ty: &str, bytes: &[u8]) -> Result<Vec<u8>, Error> {
    macro_rules! dispatch {
        ($($t:ident),* $(,)?) => {
            match ty {
                "bool" => round_trip::<bool>(bytes),
                "string" => round_trip::<String>(bytes),
                "[]string" => round_trip::<Vec<String>>(bytes),
                "[]DatacenterMap" => round_trip::<Vec<DatacenterMap>>(bytes),
                // Outside the schema: still decoded and re-encoded, as a generic value.
                "-" => round_trip::<Value>(bytes),
                $(stringify!($t) => round_trip::<$t>(bytes),)*
                other => panic!("no type {other} in the test's dispatch"),
            }
        };
    }
    dispatch!(
        AutopilotConfig,
        AutopilotHealthReply,
        AutopilotSetConfigRequest,
        AutopilotStateReply,
        CAConfiguration,
        CAConsulProviderState,
        CARoot,
        ChecksInStateRequest,
        ChunkingState,
        CoordinateUpdateRequest,
        Coordinates,
        DCSpecificRequest,
        DatacentersRequest,
        DeregisterRequest,
        DirEntry,
        EventFireRequest,
        FeatureGateGetRequest,
        FeatureGateGetResponse,
        FederationStateRequest,
        IndexEntry,
        IndexedCheckServiceNodes,
        IndexedCoordinates,
        IndexedDirEntries,
        IndexedHealthChecks,
        IndexedKeyList,
        IndexedNodeServiceList,
        IndexedNodeServices,
        IndexedNodes,
        IndexedPreparedQueries,
        IndexedServiceNodes,
        IndexedServices,
        IndexedSessions,
        KVSRequest,
        KeyListRequest,
        KeyRequest,
        NodeSpecificRequest,
        PreparedQuery,
        PreparedQueryExecuteRequest,
        PreparedQueryExecuteResponse,
        PreparedQueryExplainResponse,
        PreparedQueryRequest,
        PreparedQuerySpecificRequest,
        RaftConfigurationResponse,
        RaftRemovePeerRequest,
        RegisterRequest,
        ServiceSpecificRequest,
        Session,
        SessionRequest,
        SessionSpecificRequest,
        SnapshotRequest,
        SnapshotResponse,
        SystemMetadataEntry,
        TxnRequest,
        TxnResponse,
    )
}

/// The `state.bin` header (snapshot.md section 4: `{LastIndex: uint}`). Not a
/// schema type: Consul's snapshot writer, not `agent/structs`, defines it.
#[derive(serde::Deserialize, Serialize)]
struct SnapshotHeader {
    #[serde(rename = "LastIndex")]
    last_index: u64,
}

/// Compares one re-encoding with the capture; a failure names the first differing byte.
fn check(m: &Message, ty: &str, failures: &mut Vec<String>) {
    match reencode(ty, &m.bytes) {
        Ok(bytes) if bytes == m.bytes => {}
        Ok(bytes) => {
            let at = bytes
                .iter()
                .zip(&m.bytes)
                .position(|(a, b)| a != b)
                .unwrap_or(bytes.len().min(m.bytes.len()));
            failures.push(format!(
                "{} as {ty} from {}: differs at byte {at} (len {} vs {}): ours {:02x?} go {:02x?}",
                m.label,
                m.origin,
                bytes.len(),
                m.bytes.len(),
                &bytes[at..(at + 12).min(bytes.len())],
                &m.bytes[at..(at + 12).min(m.bytes.len())]
            ));
        }
        Err(e) => failures.push(format!("{} as {ty} from {}: {e}", m.label, m.origin)),
    }
}

/// Snapshot-connection headers of one capture: the save (`conns/001`) and, in the Phase 1
/// capture, the restore (`conns/002`; rpc.md section 6). The restore's request is the
/// header followed by the archive, which `consul_connection` splits off.
fn snapshot_headers(version: &str, conns: &[&str]) -> Vec<(Message, &'static str)> {
    let dir = root().join("fixtures/wire/rpc").join(version).join("conns");
    let mut out = Vec::new();
    for conn in conns {
        let read = |ext: &str| std::fs::read(dir.join(format!("{conn}.{ext}"))).unwrap();
        let Connection::Snapshot {
            request, response, ..
        } = wire::consul_connection(&read("c2s"), &read("s2c"), conn).unwrap()
        else {
            panic!("{version}/conns/{conn} is not a snapshot connection");
        };
        let origin = format!("{version}/conns/{conn}");
        for (label, bytes, ty) in [
            ("snapshot request", request, "SnapshotRequest"),
            ("snapshot response", response, "SnapshotResponse"),
        ] {
            let m = Message {
                label: label.into(),
                origin: origin.clone(),
                bytes,
            };
            out.push((m, ty));
        }
    }
    out
}

// req: WIRE-007, SNAP-001
#[test]
fn every_captured_object_round_trips_byte_identically() {
    let samples = samples();
    // Both captures (`consul-2.1.1`, `consul-2.1.1-phase1`): their msgpack-RPC bodies and
    // the records of their `snapshot.snap`.
    let corpus = wire::corpus_in(&root().join("fixtures/wire/rpc")).unwrap();
    let (records, bodies): (Vec<&Message>, Vec<&Message>) = corpus
        .iter()
        .partition(|m| m.label.starts_with("snapshot "));
    assert_eq!(bodies.len(), RPC_BODIES);
    assert_eq!(records.len(), SNAPSHOT_RECORDS);

    // The Phase 1 snapshot (snapshot.md section 8) is a third archive: its records too.
    let phase1_snap = root().join("fixtures/snapshot/consul-2.1.1/snapshot.snap");
    let phase1_records = wire::snapshot_records(
        &std::fs::read(&phase1_snap).unwrap(),
        "fixtures/snapshot/consul-2.1.1/snapshot.snap",
    )
    .unwrap();
    assert_eq!(phase1_records.len(), PHASE1_SNAPSHOT_RECORDS);

    // The snapshot connections' request and response headers (rpc.md section 6), and
    // the state.bin header of each archive (snapshot.md section 4).
    let mut extra = snapshot_headers("consul-2.1.1", &["001"]);
    extra.extend(snapshot_headers("consul-2.1.1-phase1", &["001", "002"]));
    assert_eq!(extra.len(), SNAPSHOT_HEADERS);
    let archives = [
        capture("snapshot.snap"),
        std::fs::read(root().join("fixtures/wire/rpc/consul-2.1.1-phase1/snapshot.snap")).unwrap(),
        std::fs::read(&phase1_snap).unwrap(),
    ];

    let mut failures = Vec::new();
    let mut untyped = Vec::new();
    let mut errors = Vec::new();
    for m in corpus.iter().chain(&phase1_records) {
        // An error reply's body is the empty map 0x80 (rpc.md section 3.1), whatever the method.
        let ty = if m.label.ends_with(" error") {
            assert_eq!(m.bytes, [0x80], "{} from {}", m.label, m.origin);
            errors.push(m.label.clone());
            "-"
        } else {
            samples
                .get(&m.label)
                .unwrap_or_else(|| panic!("samples.toml has no type for {}", m.label))
        };
        if ty == "-" && !m.label.ends_with(" error") {
            untyped.push(m.label.clone());
        }
        check(m, ty, &mut failures);
    }
    for (m, ty) in &extra {
        check(m, ty, &mut failures);
    }
    for archive in &archives {
        let state = wire::snapshot_state_bin(archive).unwrap();
        let (_, used) = kiyome_codec::from_slice_partial::<Value>(&state).unwrap();
        let header = &state[..used];
        let decoded: SnapshotHeader = kiyome_codec::from_slice(header).unwrap();
        assert_eq!(
            kiyome_codec::to_vec_with(&decoded, Options::consul()).unwrap(),
            header,
            "state.bin header"
        );
    }

    assert!(
        failures.is_empty(),
        "{} of {} failed:\n{}",
        failures.len(),
        corpus.len() + phase1_records.len() + extra.len(),
        failures.join("\n")
    );

    assert_eq!(errors.len(), ERROR_REPLIES);
    assert_eq!(untyped.len(), UNTYPED);
}

// snapshot.md section 6: `time.Time` is a 15-byte raw string (`af 01`, seconds, nanoseconds,
// offset); the zero time is `01`, 12 zero bytes, `ff ff`.
// req: SNAP-001
#[test]
fn ca_root_times_follow_the_15_byte_rule() {
    let records = wire::snapshot_records(&capture("snapshot.snap"), "snap").unwrap();
    let record = records.iter().find(|m| m.label == "snapshot 13").unwrap();
    let root: CARoot = kiyome_codec::from_slice(&record.bytes).unwrap();
    assert_eq!(root.rotated_out_at, unsu_structs::go::GoTime::default());
    assert_eq!(
        root.rotated_out_at.to_binary(),
        [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff]
    );
    assert_eq!(root.not_before.sec, 63_933_391_079);
    assert_eq!((root.not_before.nsec, root.not_before.offset_min), (0, -1));
    let mut zero = vec![0xaf];
    zero.extend(root.rotated_out_at.to_binary());
    let encoded = kiyome_codec::to_vec_with(&root, Options::consul()).unwrap();
    assert!(encoded.windows(16).any(|w| w == zero));
}
