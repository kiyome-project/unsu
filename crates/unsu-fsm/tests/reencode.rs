//! How much a restored record grows when it is saved again (ruling M4d-Q58, M4c final review
//! A-M8): the measurement behind `unsu_config::REENCODE_UNIT_GROWTH` and
//! `REENCODE_EXTRA_BYTES_PER_UNIT`, and the user restore bounds derived from them.
//! `cargo nextest run -p unsu-fsm --test reencode --no-capture` prints the table, so the
//! constants are re-measured by running it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::cast_precision_loss
)] // test-only

use kiyome_snapshot::{Configuration, SnapshotMeta, StateBin, read_archive, write_archive};
use serde_json::{Value as Json, json};
use unsu_config::{
    REENCODE_EXTRA_BYTES_PER_UNIT, REENCODE_UNIT_GROWTH, RESTORE_MAX_BYTES_CEILING,
    RESTORE_MAX_ELEMENTS_CEILING, RESTORE_USER_MAX_BYTES, RESTORE_USER_MAX_ELEMENTS,
};
use unsu_fsm::{
    Fsm, MessageType as M, NO_RESTORE_LIMITS, prepare_restore, restore_units, save_snapshot,
};

/// The length of every list (and map of structs) a probe sets.
const LIST: usize = 1024;

/// The probes: a record type and a path of struct (`.Field`), list-of-structs (`[]`) and
/// map-of-structs (`{}`) fields, every such field of the type at every depth. An empty path is
/// the type's smallest kept record. `CoordinateBatchUpdate` records are themselves a list.
// ruling: C11: every struct, list-of-structs and map-of-structs field at every depth (the field
// list follows `unsu-structs`); the one recursive chain (`SidecarService.Connect`) is probed two
// levels down, each level repeating the types of the one above.
const PROBES: &[(M, &str)] = &[
    (M::Register, ""),
    (M::Register, "Check"),
    (M::Register, "Check.Definition"),
    (M::Register, "Checks[]"),
    (M::Register, "Checks[].Definition"),
    (M::Register, "Locality"),
    (M::Register, "Service"),
    (M::Register, "Service.Connect"),
    (M::Register, "Service.Connect.PeerMeta"),
    (M::Register, "Service.Connect.SidecarService"),
    (M::Register, "Service.Connect.SidecarService.Check"),
    (M::Register, "Service.Connect.SidecarService.Checks[]"),
    (M::Register, "Service.Connect.SidecarService.Connect"),
    (
        M::Register,
        "Service.Connect.SidecarService.Connect.SidecarService",
    ),
    (
        M::Register,
        "Service.Connect.SidecarService.Connect.SidecarService.Connect.SidecarService",
    ),
    (M::Register, "Service.Connect.SidecarService.Locality"),
    (M::Register, "Service.Connect.SidecarService.Proxy"),
    (
        M::Register,
        "Service.Connect.SidecarService.Proxy.AccessLogs",
    ),
    (
        M::Register,
        "Service.Connect.SidecarService.Proxy.EnvoyExtensions[]",
    ),
    (M::Register, "Service.Connect.SidecarService.Proxy.Expose"),
    (
        M::Register,
        "Service.Connect.SidecarService.Proxy.Expose.Paths[]",
    ),
    (
        M::Register,
        "Service.Connect.SidecarService.Proxy.MeshGateway",
    ),
    (
        M::Register,
        "Service.Connect.SidecarService.Proxy.TransparentProxy",
    ),
    (
        M::Register,
        "Service.Connect.SidecarService.Proxy.Upstreams[]",
    ),
    (
        M::Register,
        "Service.Connect.SidecarService.Proxy.Upstreams[].MeshGateway",
    ),
    (
        M::Register,
        "Service.Connect.SidecarService.TaggedAddresses{}",
    ),
    (M::Register, "Service.Connect.SidecarService.Weights"),
    (M::Register, "Service.Locality"),
    (M::Register, "Service.Proxy"),
    (M::Register, "Service.Proxy.AccessLogs"),
    (M::Register, "Service.Proxy.EnvoyExtensions[]"),
    (M::Register, "Service.Proxy.Expose"),
    (M::Register, "Service.Proxy.Expose.Paths[]"),
    (M::Register, "Service.Proxy.MeshGateway"),
    (M::Register, "Service.Proxy.TransparentProxy"),
    (M::Register, "Service.Proxy.Upstreams[]"),
    (M::Register, "Service.Proxy.Upstreams[].MeshGateway"),
    (M::Register, "Service.TaggedAddresses{}"),
    (M::Register, "Service.Weights"),
    (M::Kvs, ""),
    (M::Session, ""),
    (M::Session, "ServiceChecks[]"),
    (M::Tombstone, ""),
    (M::CoordinateBatchUpdate, ""),
    (M::CoordinateBatchUpdate, "[]"),
    (M::CoordinateBatchUpdate, "[].Coord"),
    (M::PreparedQuery, ""),
    (M::PreparedQuery, "DNS"),
    (M::PreparedQuery, "Service"),
    (M::PreparedQuery, "Service.Failover"),
    (M::PreparedQuery, "Service.Failover.Targets[]"),
    (M::PreparedQuery, "Template"),
    (M::Autopilot, ""),
    (M::SystemMetadata, ""),
    (M::Index, ""),
];

/// The smallest map the restore keeps at `path` (a record type, then field names with `[]` or
/// `{}` for an element), element `i` of its list: its identifying field alone, distinct where
/// the restore keys elements by it (`Checks` by `CheckID`, coordinates by `Node`).
fn kept(path: &str, i: usize) -> Json {
    match path {
        "Register" => json!({"Node": "n"}),
        "Kvs" | "Tombstone" | "SystemMetadata" | "Index" => json!({"Key": "k"}),
        "Session" | "Register.Service" => json!({"ID": "s"}),
        "PreparedQuery" => json!({"ID": "q"}),
        "CoordinateBatchUpdate[]" => json!({"Node": format!("n{i}")}),
        "Register.Check" => json!({"CheckID": "c"}),
        "Register.Checks[]" => json!({"CheckID": format!("c{i}")}),
        _ => json!({}),
    }
}

/// The value at `path`, element `i`, with the fields of `rest` set below it.
fn value(path: &str, rest: &[&str], i: usize) -> Json {
    let mut v = kept(path, i);
    if let Some((seg, rest)) = rest.split_first() {
        let child = format!("{path}.{seg}");
        let (name, field) = if let Some(name) = seg.strip_suffix("[]") {
            let items = (0..LIST).map(|j| value(&child, rest, j)).collect();
            (name, Json::Array(items))
        } else if let Some(name) = seg.strip_suffix("{}") {
            let items = (0..LIST).map(|j| (format!("a{j}"), value(&child, rest, j)));
            (name, Json::Object(items.collect()))
        } else {
            (*seg, value(&child, rest, 0))
        };
        v[name] = field;
    }
    v
}

/// A probe's record value.
fn probe(kind: M, path: &str) -> Json {
    let root = format!("{kind:?}");
    if kind == M::CoordinateBatchUpdate {
        let (n, rest) = match path.strip_prefix("[]") {
            Some(rest) => (LIST, rest.trim_start_matches('.')),
            None => (1, path),
        };
        let rest: Vec<&str> = rest.split('.').filter(|s| !s.is_empty()).collect();
        let list = format!("{root}[]");
        return Json::Array((0..n).map(|i| value(&list, &rest, i)).collect());
    }
    let rest: Vec<&str> = path.split('.').filter(|s| !s.is_empty()).collect();
    value(&root, &rest, 0)
}

/// `(units, bytes)` of a `state.bin`: the records' restore units, and its length.
fn cost(bin: &[u8]) -> (u64, u64) {
    let (_, records) = StateBin::parse(bin).unwrap();
    let units = records
        .map(|r| {
            let r = r.unwrap();
            restore_units(r.kind, r.raw).unwrap()
        })
        .sum();
    (units, bin.len() as u64)
}

// req: SNAP-001, ARC-6
#[test]
fn reencoded_size_per_element_is_bounded() {
    let meta = SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
    let (mut max_growth, mut max_extra) = (0_f64, 0_f64);
    eprintln!(
        "{:<22} {:<75} {:>8} {:>8} {:>9} {:>9}",
        "kind", "field", "in u", "out u", "in B", "out B"
    );
    for &(kind, path) in PROBES {
        let raw = kiyome_codec::to_vec(&probe(kind, path)).unwrap();
        let mut bin = Vec::new();
        StateBin::write_header(&mut bin, 1).unwrap();
        StateBin::write_record(&mut bin, kind.id(), &raw);
        let (in_units, in_bytes) = cost(&bin);
        let archive = write_archive(Vec::new(), &meta, &bin, 0).unwrap();

        let mut fsm = Fsm::new();
        fsm.install_restore(
            prepare_restore(archive.as_slice(), NO_RESTORE_LIMITS).unwrap(),
            1,
        )
        .unwrap();
        let saved = save_snapshot(&fsm.snapshot(), Vec::new(), &meta, 0).unwrap();
        let (out_units, out_bytes) = cost(&read_archive(saved.as_slice()).unwrap().state_bin);

        eprintln!(
            "{:<22} {:<75} {in_units:>8} {out_units:>8} {in_bytes:>9} {out_bytes:>9}",
            format!("{kind:?}"),
            path
        );
        max_growth = max_growth.max(out_units as f64 / in_units as f64);
        max_extra = max_extra.max(out_bytes.saturating_sub(in_bytes) as f64 / in_units as f64);
        assert!(
            out_units <= REENCODE_UNIT_GROWTH * in_units,
            "{kind:?} {path}: {out_units} units from {in_units}"
        );
        assert!(
            out_bytes <= in_bytes + REENCODE_EXTRA_BYTES_PER_UNIT * in_units,
            "{kind:?} {path}: {out_bytes} bytes from {in_bytes} ({in_units} units)"
        );
    }
    eprintln!(
        "max units out per unit in: {max_growth:.2}; max extra bytes per unit in: {max_extra:.2}"
    );
}

/// Whether a restore of `n` units and [`RESTORE_USER_MAX_BYTES`] re-encodes within the apply
/// ceiling.
fn fits(n: u64) -> bool {
    let units = n.checked_mul(REENCODE_UNIT_GROWTH);
    let bytes = n
        .checked_mul(REENCODE_EXTRA_BYTES_PER_UNIT)
        .and_then(|b| b.checked_add(RESTORE_USER_MAX_BYTES));
    units.is_some_and(|u| u <= RESTORE_MAX_ELEMENTS_CEILING)
        && bytes.is_some_and(|b| b <= RESTORE_MAX_BYTES_CEILING)
}

// req: SNAP-001, ARC-6
#[test]
fn user_restore_ceilings_fit_the_apply_ceiling() {
    // ruling: M4d-Q58.
    assert_eq!(RESTORE_USER_MAX_BYTES, 8 << 30);
    assert!(RESTORE_USER_MAX_ELEMENTS.is_power_of_two());
    assert!(fits(RESTORE_USER_MAX_ELEMENTS));
    assert!(!fits(2 * RESTORE_USER_MAX_ELEMENTS));
    assert!(REENCODE_UNIT_GROWTH.is_power_of_two());
    assert!(REENCODE_EXTRA_BYTES_PER_UNIT.is_power_of_two());
}
