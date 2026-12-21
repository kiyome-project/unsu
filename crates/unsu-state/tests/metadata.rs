//! System metadata: upsert and delete (STS-2; `snapshot.md` §5, §8).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use unsu_state::{Snapshot, StateError, Store, Table, TableIndexFor, write};
use unsu_structs::{SystemMetadataEntry, SystemMetadataRequest};

fn apply(store: &mut Store, index: u64, op: &str, key: &str, value: &str) -> Snapshot {
    run(store, index, op, key, value).unwrap()
}

fn run(
    store: &mut Store,
    index: u64,
    op: &str,
    key: &str,
    value: &str,
) -> Result<Snapshot, StateError> {
    let mut w = write(store, index).unwrap();
    w.system_metadata_apply(&SystemMetadataRequest {
        op: op.into(),
        entry: Some(Box::new(SystemMetadataEntry {
            key: key.into(),
            value: value.into(),
            ..SystemMetadataEntry::default()
        })),
        ..SystemMetadataRequest::default()
    })?;
    Ok(w.commit())
}

// req: STS-2
#[test]
fn system_metadata_upsert_delete() {
    let mut store = Store::new();
    let snap = apply(&mut store, 3, "upsert", "feature-gates-state", "{}");
    let e = snap.system_metadata("feature-gates-state").unwrap();
    assert_eq!(
        (e.create_index, e.modify_index, e.value.as_str()),
        (3, 3, "{}")
    );
    assert_eq!(snap.table_index_for(&[Table::SystemMetadata]), 3);

    let snap = apply(&mut store, 4, "upsert", "feature-gates-state", "{\"a\":1}");
    let e = snap.system_metadata("feature-gates-state").unwrap();
    assert_eq!(
        (e.create_index, e.modify_index, e.value.as_str()),
        (3, 4, "{\"a\":1}")
    );
    // The same value again moves nothing.
    let snap = apply(&mut store, 5, "upsert", "feature-gates-state", "{\"a\":1}");
    assert_eq!(snap.table_index_for(&[Table::SystemMetadata]), 4);

    apply(&mut store, 6, "upsert", "a", "1");
    let snap = store.snapshot();
    let keys: Vec<_> = snap
        .system_metadata_entries()
        .map(|e| e.key.as_str())
        .collect();
    assert_eq!(keys, ["a", "feature-gates-state"]);

    let snap = apply(&mut store, 7, "delete", "a", "ignored");
    assert!(snap.system_metadata("a").is_none());
    assert_eq!(snap.table_index_for(&[Table::SystemMetadata]), 7);
    // Deleting a missing key writes nothing.
    let snap = apply(&mut store, 8, "delete", "a", "");
    assert_eq!(snap.table_index_for(&[Table::SystemMetadata]), 7);

    assert_eq!(
        run(&mut store, 9, "frobnicate", "a", "")
            .unwrap_err()
            .to_string(),
        "unknown system metadata operation: frobnicate"
    );
    assert_eq!(
        run(&mut store, 9, "upsert", "", "x")
            .unwrap_err()
            .to_string(),
        "system metadata needs a key"
    );
    let mut w = write(&mut store, 9).unwrap();
    let none = SystemMetadataRequest {
        op: "delete".into(),
        ..SystemMetadataRequest::default()
    };
    assert_eq!(
        w.system_metadata_apply(&none).unwrap_err().to_string(),
        "system metadata needs a key"
    );
}
