//! The Raft entry of the feature gates, type 45, and what it makes (`agent-operations.md` §11.3;
//! ruling M13-Q16).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use kiyome_codec::Options;
use kiyome_snapshot::{Configuration, SnapshotMeta, StateBin, read_archive};
use proptest::prelude::*;
use serde_json::Value;
use unsu_fsm::{Applied, Fsm, IGNORE_UNKNOWN_FLAG, MessageType};
use unsu_state::{FEATURE_GATES_STATE, FeatureGates};
use unsu_structs::{FeatureGateStateRequest, SystemMetadataEntry, SystemMetadataRequest};

const LOG: &str = include_str!("../../../fixtures/server/m13/logs/e4wire-1.txt");

/// The entries of the second log of `LOG` with the index of each: that by which the next one, or the
/// snapshot, knows it.
fn recorded() -> Vec<(u64, Vec<u8>)> {
    let bytes = LOG
        .lines()
        .filter_map(|l| l.trim().strip_prefix("| bytes: ad"));
    let bytes: Vec<_> = bytes.skip(2).take(5).collect();
    let unhex = |text: &str| {
        let pairs = (0..text.len()).step_by(2);
        pairs
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect::<Vec<u8>>()
    };
    let entries = bytes.into_iter().map(|text| unhex(&format!("ad{text}")));
    [7, 34, 38, 39, 40].into_iter().zip(entries).collect()
}

/// The record of the gates in the snapshot that `LOG` calls `name`.
fn snapshot(name: &str) -> SystemMetadataEntry {
    let start = format!("snapshot, {name}: type 31 ");
    let line = LOG.lines().find_map(|l| l.split_once(&start)).unwrap().1;
    let entry: Value = serde_json::from_str(line).unwrap();
    SystemMetadataEntry {
        create_index: entry["CreateIndex"].as_u64().unwrap(),
        key: entry["Key"].as_str().unwrap().to_owned(),
        modify_index: entry["ModifyIndex"].as_u64().unwrap(),
        value: entry["Value"].as_str().unwrap().to_owned(),
    }
}

/// The record of `fsm` with its value read.
fn kept(fsm: &Fsm) -> (SystemMetadataEntry, Value) {
    let found = fsm
        .snapshot()
        .system_metadata(FEATURE_GATES_STATE)
        .unwrap()
        .clone();
    let value = serde_json::from_str(&found.value).unwrap();
    (SystemMetadataEntry::clone(&found), value)
}

fn same_as(fsm: &Fsm, want: &SystemMetadataEntry) {
    let (got, value) = kept(fsm);
    assert_eq!(value, serde_json::from_str::<Value>(&want.value).unwrap());
    let value = want.value.clone();
    assert_eq!(&SystemMetadataEntry { value, ..got }, want);
}

fn after_the_recorded() -> Fsm {
    let mut fsm = Fsm::new();
    for (index, entry) in recorded() {
        assert_eq!(fsm.apply(index, 0, &entry).unwrap(), Applied::Bool(true));
    }
    fsm
}

fn enc<T: serde::Serialize>(v: &T) -> Vec<u8> {
    kiyome_codec::to_vec_with(v, Options::consul()).unwrap()
}

// req: FSM-1, WIRE-001
#[test]
fn the_recorded_entries_give_the_recorded_answers() {
    let mut fsm = Fsm::new();
    for (index, entry) in recorded() {
        assert_eq!(
            entry[0],
            MessageType::FeatureGates.id() | IGNORE_UNKNOWN_FLAG
        );
        let request: FeatureGateStateRequest = kiyome_codec::from_slice(&entry[1..]).unwrap();
        assert_eq!(enc(&request), entry[1..], "entry {index}");
        assert_eq!(fsm.apply(index, 0, &entry).unwrap(), Applied::Bool(true));
        match index {
            7 => same_as(&fsm, &snapshot("before")),
            34 => same_as(&fsm, &snapshot("set")),
            40 => same_as(&fsm, &snapshot("both set")),
            _ => assert_eq!(kept(&fsm).0.modify_index, index),
        }
    }
}

// req: FSM-1
#[test]
fn a_late_entry_changes_nothing() {
    let mut fsm = after_the_recorded();
    let before = kept(&fsm);
    for (at, (_, entry)) in (41..).zip(recorded()) {
        assert_eq!(fsm.apply(at, 0, &entry).unwrap(), Applied::Bool(false));
        assert_eq!(kept(&fsm), before);
    }
    // One of the two is enough.
    let (_, last) = recorded().pop().unwrap();
    let mut request: FeatureGateStateRequest = kiyome_codec::from_slice(&last[1..]).unwrap();
    request.expected_policy_index = 40;
    let entry = [&[0xad][..], &enc(&request)].concat();
    assert_eq!(fsm.apply(50, 0, &entry).unwrap(), Applied::Bool(false));
    request.expected_status_index = 40;
    let entry = [&[0xad][..], &enc(&request)].concat();
    assert_eq!(fsm.apply(51, 0, &entry).unwrap(), Applied::Bool(true));
}

// req: FSM-3, SNAP-001
#[test]
fn the_snapshot_has_type_31_only() {
    let fsm = after_the_recorded();
    let meta = SnapshotMeta::new(1, 40, 0, Configuration::default(), 0);
    let saved = fsm.save(Vec::new(), &meta, 0).unwrap();
    let bin = read_archive(&*saved).unwrap().state_bin;
    let (_, records) = StateBin::parse(&bin).unwrap();
    let records: Vec<_> = records
        .map(|r| r.unwrap())
        .map(|r| (r.kind, r.raw.to_vec()))
        .collect();
    assert!(
        records
            .iter()
            .all(|(kind, _)| kind & !IGNORE_UNKNOWN_FLAG != 45)
    );
    let gates = records.iter().filter(|(kind, _)| *kind == 31);
    let gates: Vec<SystemMetadataEntry> = gates
        .map(|(_, raw)| kiyome_codec::from_slice(raw).unwrap())
        .collect();
    assert_eq!(gates, [kept(&fsm).0]);

    let mut other = Fsm::new();
    other.restore(&saved).unwrap();
    assert_eq!(kept(&other), kept(&fsm));
    assert_eq!(
        other.snapshot().feature_gates(),
        fsm.snapshot().feature_gates()
    );
}

// req: FSM-1, SNAP-002
#[test]
fn a_snapshot_of_consul_with_a_set_gate_is_read() {
    // As its record of type 31; an entry after it builds on it.
    let mut fsm = Fsm::new();
    let want = snapshot("set");
    let upsert = SystemMetadataRequest {
        op: "upsert".into(),
        entry: Some(Box::new(want.clone())),
        ..SystemMetadataRequest::default()
    };
    fsm.apply(34, 0, &[&[31][..], &enc(&upsert)].concat())
        .unwrap();
    let (gates, index) = fsm.snapshot().feature_gates();
    assert_eq!(index, 34);
    assert!(gates.policy.settings.unwrap()["localized-dns"].enabled);
    let status = gates.status.features.unwrap();
    assert_eq!(status["localized-dns"].reason, "operator-enabled");
    assert!(!status["api-gateway-upstream-routing"].desired_enabled);
    let (_, third) = recorded().swap_remove(2);
    assert_eq!(fsm.apply(38, 0, &third).unwrap(), Applied::Bool(true));
    let (gates, index) = fsm.snapshot().feature_gates();
    assert_eq!((index, gates.policy.create_index), (38, 7));
}

// req: FSM-1
#[test]
fn a_value_that_does_not_read_is_none() {
    for value in ["", "{", "{}", "[]", "{\"Policy\":7}"] {
        let mut fsm = Fsm::new();
        let upsert = SystemMetadataRequest {
            op: "upsert".into(),
            entry: Some(Box::new(SystemMetadataEntry {
                key: FEATURE_GATES_STATE.into(),
                value: value.into(),
                ..SystemMetadataEntry::default()
            })),
            ..SystemMetadataRequest::default()
        };
        fsm.apply(3, 0, &[&[31][..], &enc(&upsert)].concat())
            .unwrap();
        let (gates, index) = fsm.snapshot().feature_gates();
        assert_eq!((gates, index), (FeatureGates::default(), 3), "{value}");
    }
}

// req: FSM-1
#[test]
fn gates_that_nobody_knows_stay() {
    let (index, entry) = recorded().swap_remove(0);
    let mut request: FeatureGateStateRequest = kiyome_codec::from_slice(&entry[1..]).unwrap();
    let features = request.status.features.as_mut().unwrap();
    let one = features["localized-dns"].clone();
    features.insert("of-tomorrow".into(), one.clone());
    let mut fsm = Fsm::new();
    let entry = [&[0xad][..], &enc(&request)].concat();
    assert_eq!(fsm.apply(index, 0, &entry).unwrap(), Applied::Bool(true));
    let (gates, _) = fsm.snapshot().feature_gates();
    assert_eq!(gates.status.features.unwrap()["of-tomorrow"], one);
}

proptest! {
    // req: FSM-1, FSM-2
    #[test]
    fn any_entry_is_no_panic(
        bytes in prop::collection::vec(any::<u8>(), 0..64),
        at in any::<prop::sample::Index>(),
        with in any::<u8>(),
    ) {
        let (index, mut entry) = recorded().swap_remove(1);
        // The recorded one with one other byte, and noise.
        let at = 1 + at.index(entry.len() - 1);
        entry[at] = with;
        let mut fsm = Fsm::new();
        let _ = fsm.apply(index, 0, &entry);
        let _ = fsm.apply(index + 1, 0, &[&[0xad][..], &bytes].concat());
        let _ = fsm.snapshot().feature_gates();
    }
}
