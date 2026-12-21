//! Coordinates: batched updates, one per node and segment (STS-2;
//! `http-api.md` §7.1).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use unsu_state::{Snapshot, StateError, Store, Table, TableIndexFor, Write, write};
use unsu_structs::{Coordinate, CoordinateCoordinate, RegisterRequest};

fn apply<T>(
    store: &mut Store,
    index: u64,
    f: impl FnOnce(&mut Write<'_>) -> Result<T, StateError>,
) -> Snapshot {
    let mut w = write(store, index).unwrap();
    f(&mut w).unwrap();
    w.commit()
}

fn node(store: &mut Store, index: u64, name: &str) {
    let r = RegisterRequest {
        node: name.into(),
        address: "192.0.2.51".into(),
        ..RegisterRequest::default()
    };
    apply(store, index, |w| w.ensure_registration(&r));
}

fn coord(node: &str, segment: &str, x: f64) -> Coordinate {
    Coordinate {
        node: node.into(),
        segment: segment.into(),
        coord: Some(Box::new(CoordinateCoordinate {
            vec: Some(vec![x, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]),
            ..CoordinateCoordinate::default()
        })),
        ..Coordinate::default()
    }
}

fn update(store: &mut Store, index: u64, batch: &[Coordinate]) -> Snapshot {
    apply(store, index, |w| {
        w.coordinate_batch_update(batch);
        Ok(())
    })
}

fn x(c: &Coordinate) -> f64 {
    c.coord.as_ref().unwrap().vec.as_ref().unwrap()[0]
}

// req: STS-2
#[test]
fn coordinate_update_replaces_per_node_and_segment() {
    let mut store = Store::new();
    node(&mut store, 1, "b");
    node(&mut store, 2, "a");
    let snap = update(
        &mut store,
        3,
        &[
            coord("b", "", 1.0),
            coord("a", "", 2.0),
            coord("a", "seg1", 3.0),
        ],
    );
    // Sorted by node, then segment.
    let all: Vec<_> = snap
        .coordinates()
        .map(|c| (c.node.as_str(), c.segment.as_str(), x(c)))
        .collect();
    assert_eq!(all, [("a", "", 2.0), ("a", "seg1", 3.0), ("b", "", 1.0)]);
    assert_eq!(snap.table_index_for(&[Table::Coordinates]), 3);

    // A later update replaces the earlier, also within one batch.
    let snap = update(&mut store, 4, &[coord("a", "", 5.0), coord("a", "", 6.0)]);
    assert_eq!(x(snap.coordinate("a", "").unwrap()), 6.0);
    assert_eq!(x(snap.coordinate("a", "seg1").unwrap()), 3.0);
    assert_eq!(snap.coordinates().count(), 3);
    assert_eq!(snap.table_index_for(&[Table::Coordinates]), 4);
    assert!(snap.coordinate("zz", "").is_none());
}

// req: STS-2
#[test]
fn coordinate_for_unknown_node_is_accepted_and_never_readable() {
    let mut store = Store::new();
    node(&mut store, 1, "a");
    // Nothing is stored and no index moves; a coordinate without Coord is dropped too.
    let none = Coordinate {
        node: "a".into(),
        ..Coordinate::default()
    };
    let snap = update(&mut store, 2, &[coord("ghost", "", 1.0), none]);
    assert_eq!(snap.coordinates().count(), 0);
    assert_eq!(snap.table_index_for(&[Table::Coordinates]), 0);
    // Registering the node later does not bring it back.
    node(&mut store, 3, "ghost");
    assert!(store.snapshot().coordinate("ghost", "").is_none());
}

// req: STS-2
#[test]
fn node_deregister_removes_its_coordinates() {
    let mut store = Store::new();
    node(&mut store, 1, "a");
    node(&mut store, 2, "b");
    update(
        &mut store,
        3,
        &[
            coord("a", "", 1.0),
            coord("a", "s", 1.0),
            coord("b", "", 1.0),
        ],
    );
    let snap = apply(&mut store, 4, |w| {
        w.delete_node("a");
        Ok(())
    });
    assert_eq!(
        snap.coordinates()
            .map(|c| c.node.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
    // The table index moves with the delete (§3.4.2).
    assert_eq!(snap.table_index_for(&[Table::Coordinates]), 4);
    // Deleting a node without a coordinate leaves it alone.
    let snap = apply(&mut store, 5, |w| {
        w.delete_node("b");
        w.delete_node("nobody");
        Ok(())
    });
    assert_eq!(snap.table_index_for(&[Table::Coordinates]), 5);
    let snap = apply(&mut store, 6, |w| {
        w.ensure_registration(&RegisterRequest {
            node: "c".into(),
            address: "x".into(),
            ..RegisterRequest::default()
        })?;
        w.delete_node("c");
        Ok(())
    });
    assert_eq!(snap.table_index_for(&[Table::Coordinates]), 5);
}
