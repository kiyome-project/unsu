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
    AutopilotConfig, CAConfiguration, CAConsulProviderState, CARoot, ChunkingState,
    DCSpecificRequest, DeregisterRequest, DirEntry, FeatureGateGetRequest, FeatureGateGetResponse,
    FederationStateRequest, IndexEntry, IndexedCheckServiceNodes, IndexedDirEntries,
    IndexedHealthChecks, IndexedNodeServiceList, IndexedServices, KVSRequest, KeyRequest,
    NodeSpecificRequest, RegisterRequest, ServiceSpecificRequest, SessionRequest, SnapshotRequest,
    SnapshotResponse, SystemMetadataEntry, TxnRequest, TxnResponse,
};

/// Totals from docs/protocol/rpc.md section 4 and snapshot.md section 4.
const RPC_BODIES: usize = 43;
const SNAPSHOT_RECORDS: usize = 42;
/// `"-"` samples (samples.toml): the two Go `struct{}` replies, 3 messages.
const UNTYPED: usize = 3;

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
                // Outside the schema: still decoded and re-encoded, as a generic value.
                "-" => round_trip::<Value>(bytes),
                $(stringify!($t) => round_trip::<$t>(bytes),)*
                other => panic!("no type {other} in the test's dispatch"),
            }
        };
    }
    dispatch!(
        AutopilotConfig,
        CAConfiguration,
        CAConsulProviderState,
        CARoot,
        ChunkingState,
        DCSpecificRequest,
        DeregisterRequest,
        DirEntry,
        FeatureGateGetRequest,
        FeatureGateGetResponse,
        FederationStateRequest,
        IndexEntry,
        IndexedCheckServiceNodes,
        IndexedDirEntries,
        IndexedHealthChecks,
        IndexedNodeServiceList,
        IndexedServices,
        KVSRequest,
        KeyRequest,
        NodeSpecificRequest,
        RegisterRequest,
        ServiceSpecificRequest,
        SessionRequest,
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

// req: WIRE-007, SNAP-001
#[test]
fn every_captured_object_round_trips_byte_identically() {
    let samples = samples();
    let corpus = wire::corpus_in(&root().join("fixtures/wire/rpc")).unwrap();
    let (records, bodies): (Vec<&Message>, Vec<&Message>) = corpus
        .iter()
        .partition(|m| m.label.starts_with("snapshot "));
    assert_eq!(bodies.len(), RPC_BODIES);
    assert_eq!(records.len(), SNAPSHOT_RECORDS);

    // The snapshot connection's request and response headers (rpc.md section 6), and
    // the state.bin header (snapshot.md section 4).
    let Connection::Snapshot {
        request, response, ..
    } = wire::consul_connection(&capture("conns/001.c2s"), &capture("conns/001.s2c"), "001")
        .unwrap()
    else {
        panic!("conns/001 is not a snapshot connection");
    };
    let snapshot = |label: &str, bytes: Vec<u8>| Message {
        label: label.into(),
        origin: "conns/001".into(),
        bytes,
    };
    let state = wire::snapshot_state_bin(&capture("snapshot.snap")).unwrap();
    let (_, used) = kiyome_codec::from_slice_partial::<Value>(&state).unwrap();
    let extra = [
        (snapshot("snapshot request", request), "SnapshotRequest"),
        (snapshot("snapshot response", response), "SnapshotResponse"),
    ];

    let mut failures = Vec::new();
    let mut untyped = Vec::new();
    for m in &corpus {
        let ty = samples
            .get(&m.label)
            .unwrap_or_else(|| panic!("samples.toml has no type for {}", m.label));
        if ty == "-" {
            untyped.push(m.label.clone());
        }
        check(m, ty, &mut failures);
    }
    for (m, ty) in &extra {
        check(m, ty, &mut failures);
    }
    let header = &state[..used];
    let decoded: SnapshotHeader = kiyome_codec::from_slice(header).unwrap();
    assert_eq!(
        kiyome_codec::to_vec_with(&decoded, Options::consul()).unwrap(),
        header,
        "state.bin header"
    );

    assert!(
        failures.is_empty(),
        "{} of {} failed:\n{}",
        failures.len(),
        corpus.len() + extra.len(),
        failures.join("\n")
    );
    assert_eq!(
        untyped,
        [
            "Catalog.Register response",
            "Catalog.Register response",
            "Catalog.Deregister response"
        ],
        "untyped samples"
    );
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
