//! How much a restored record grows when it is saved again (ruling M4d-Q58):
//! the measurement behind `unsu_config::REENCODE_UNIT_GROWTH` and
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
use proptest::prelude::*;
use serde_json::{Value as Json, json};
use unsu_config::{
    REENCODE_EXTRA_BYTES_PER_UNIT, REENCODE_UNIT_GROWTH, RESTORE_MAX_BYTES_CEILING,
    RESTORE_MAX_ELEMENTS_CEILING, RESTORE_USER_MAX_BYTES, RESTORE_USER_MAX_ELEMENTS,
};
use unsu_fsm::{
    Fsm, MessageType as M, NO_RESTORE_LIMITS, RestoreLimits, SavedSize, prepare_restore,
    restore_units, save_snapshot, saved_size,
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
    (M::Register, "Service.Connect.SidecarService.Ports[]"),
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

/// The size of a `state.bin`, measured from its records.
fn cost(bin: &[u8]) -> SavedSize {
    let (_, records) = StateBin::parse(bin).unwrap();
    let mut size = SavedSize {
        bytes: bin.len() as u64,
        ..SavedSize::default()
    };
    for r in records {
        let r = r.unwrap();
        size.units += restore_units(r.kind, r.raw).unwrap();
        if r.kind == M::Register.id() {
            size.copies +=
                unsu_state::register_copy_bytes(&kiyome_codec::from_slice(r.raw).unwrap());
        }
    }
    size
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
        let (in_units, in_bytes) = (cost(&bin).units, cost(&bin).bytes);
        let archive = write_archive(Vec::new(), &meta, &bin, 0).unwrap();

        let mut fsm = Fsm::new();
        fsm.install_restore(
            prepare_restore(|| Ok(archive.as_slice()), NO_RESTORE_LIMITS).unwrap(),
            1,
        )
        .unwrap();
        let saved =
            save_snapshot(&fsm.snapshot(), Vec::new(), &meta, 0, NO_RESTORE_LIMITS).unwrap();
        let out = cost(&read_archive(saved.as_slice()).unwrap().state_bin);
        let (out_units, out_bytes) = (out.units, out.bytes);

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

/// Register records whose node's fields repeat in each of `n` checks (ruling M4d-Q75): large
/// `NodeMeta`, `TaggedAddresses`, a long node name, and the node record last, after its checks
/// (the last node record wins).
fn amplifying(n: usize) -> Vec<(&'static str, Vec<Json>)> {
    let map = |prefix: &str| -> Json {
        Json::Object(
            (0..n)
                .map(|i| (format!("{prefix}{i}"), json!("")))
                .collect(),
        )
    };
    let checks = || -> Json {
        Json::Array(
            (0..n)
                .map(|i| json!({"CheckID": format!("c{i}")}))
                .collect(),
        )
    };
    let services = || -> Vec<Json> {
        (0..n)
            .map(|i| json!({"Node": "n", "Service": {"Service": format!("s{i}")}}))
            .collect()
    };
    let long = "x".repeat(n * 16);
    let mut meta_last = services();
    meta_last.push(json!({"Node": "n", "NodeMeta": map("m")}));
    vec![
        (
            "NodeMeta × Checks",
            vec![json!({"Node": "n", "NodeMeta": map("m"), "Checks": checks()})],
        ),
        (
            "TaggedAddresses × Checks",
            vec![json!({"Node": "n", "TaggedAddresses": map("t"), "Checks": checks()})],
        ),
        (
            "long Node × Checks",
            vec![json!({"Node": long, "Checks": checks()})],
        ),
        ("Services, then NodeMeta", meta_last),
        (
            "long Service name",
            vec![json!({"Node": "n", "Service": {"Service": long}})],
        ),
    ]
}

/// A `state.bin` of `records` (of `kind`), restored, and the snapshot of its store.
fn restored(kind: M, records: &[Json]) -> (unsu_fsm::PreparedRestore, Fsm) {
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, 1).unwrap();
    for r in records {
        StateBin::write_record(&mut bin, kind.id(), &kiyome_codec::to_vec(r).unwrap());
    }
    let archive = write_archive(Vec::new(), &meta(), &bin, 0).unwrap();
    let prepared = || prepare_restore(|| Ok(archive.as_slice()), NO_RESTORE_LIMITS).unwrap();
    let mut fsm = Fsm::new();
    fsm.install_restore(prepared(), 1).unwrap();
    (prepared(), fsm)
}

fn meta() -> SnapshotMeta {
    SnapshotMeta::new(1, 1, 0, Configuration::default(), 0)
}

// req: SNAP-001, ARC-6
#[test]
fn saved_size_is_the_size_of_the_save() {
    // ruling: M4d-Q75: the count the restore check and the save limit rely on is exact.
    let mut cases: Vec<(String, M, Vec<Json>)> = PROBES
        .iter()
        .map(|&(kind, path)| (format!("{kind:?} {path}"), kind, vec![probe(kind, path)]))
        .collect();
    for (name, records) in amplifying(256) {
        cases.push((name.to_owned(), M::Register, records));
    }
    for (name, kind, records) in cases {
        let (prepared, fsm) = restored(kind, &records);
        let snap = fsm.snapshot();
        let saved = save_snapshot(&snap, Vec::new(), &meta(), 0, NO_RESTORE_LIMITS).unwrap();
        let size = cost(&read_archive(saved.as_slice()).unwrap().state_bin);
        assert_eq!(saved_size(&snap, 1).unwrap(), size, "{name}");
        // The check counts the longest header: `LastIndex` u64::MAX is 8 bytes more than 1.
        let checked = prepared.check_saved(NO_RESTORE_LIMITS).unwrap();
        assert_eq!(
            checked,
            SavedSize {
                bytes: size.bytes + 8,
                ..size
            },
            "{name}"
        );
    }
    // And the recorded Consul snapshots (`snapshot.md` §8).
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for dir in [
        "fixtures/snapshot/consul-2.1.1",
        "fixtures/wire/rpc/consul-2.1.1",
        "fixtures/wire/rpc/consul-2.1.1-phase1",
    ] {
        let archive = std::fs::read(root.join(dir).join("snapshot.snap")).unwrap();
        let mut fsm = Fsm::new();
        let m = fsm.restore(archive.as_slice()).unwrap();
        let snap = fsm.snapshot();
        let saved = save_snapshot(&snap, Vec::new(), &m, 0, NO_RESTORE_LIMITS).unwrap();
        let size = cost(&read_archive(saved.as_slice()).unwrap().state_bin);
        assert_eq!(saved_size(&snap, m.index).unwrap(), size, "{dir}");
    }
}

/// Restore limits of `max_elements` units and `state_bin` bytes.
fn limits(max_elements: u64, state_bin: u64) -> RestoreLimits {
    RestoreLimits {
        archive: kiyome_snapshot::Limits {
            state_bin,
            small_member: 1 << 20,
        },
        max_elements,
    }
}

// req: SNAP-001, ARC-6
#[test]
fn restore_that_saves_over_its_limits_is_refused() {
    // ruling: M4d-Q75: a node's fields repeat in each of its checks, so 256 meta entries and
    // 256 checks (a few KiB) save as hundreds of KiB.
    for (name, records) in amplifying(256) {
        let (prepared, _) = restored(M::Register, &records);
        let size = prepared.check_saved(NO_RESTORE_LIMITS).unwrap();
        let at = prepared
            .check_saved(limits(size.units, size.bytes.max(size.copies)))
            .unwrap();
        assert_eq!(at, size, "{name}");
        for over in [
            limits(size.units - 1, size.bytes.max(size.copies)),
            limits(size.units, size.bytes.max(size.copies) - 1),
        ] {
            let err = prepared.check_saved(over).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!(
                    "restored state would save as {} elements and {} bytes of state.bin, copying \
                     {} bytes of names when restored, over the restore ceiling of {} elements \
                     and {} bytes",
                    size.units, size.bytes, size.copies, over.max_elements, over.archive.state_bin
                ),
                "{name}"
            );
        }
    }
}

// req: SNAP-001, ARC-6
#[test]
fn save_over_its_limits_fails_before_writing() {
    // ruling: M4d-Q75: over either bound, the ones an install is held to.
    let (_, records) = amplifying(256).swap_remove(0);
    let (_, fsm) = restored(M::Register, &records);
    let snap = fsm.snapshot();
    let size = saved_size(&snap, 1).unwrap();
    for over in [
        limits(u64::MAX, size.bytes.max(size.copies) - 1),
        limits(size.units - 1, u64::MAX),
    ] {
        let mut out = Vec::new();
        let err = save_snapshot(&snap, &mut out, &meta(), 0, over).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "snapshot state.bin would be {} bytes and {} elements, copying {} bytes of names \
                 when restored, over the save limit of {} bytes and {} elements",
                size.bytes, size.units, size.copies, over.archive.state_bin, over.max_elements
            )
        );
        assert_eq!(out, Vec::<u8>::new());
    }
    let mut out = Vec::new();
    save_snapshot(
        &snap,
        &mut out,
        &meta(),
        0,
        limits(size.units, size.bytes.max(size.copies)),
    )
    .unwrap();
    assert_eq!(
        read_archive(out.as_slice()).unwrap().state_bin.len() as u64,
        size.bytes
    );
}

// req: SNAP-001, ARC-6
#[test]
fn restore_copies_are_charged_to_the_byte_budget() {
    // ruling: M4d-Q76: each check copies its record's node name four times. A 16 KiB name with
    // 1024 checks would copy 64 MiB; a budget of 1 MiB refuses it before any copy.
    let archive = |name: &str| {
        let checks: Vec<Json> = (0..1024)
            .map(|i| json!({"CheckID": format!("c{i}")}))
            .collect();
        let record = kiyome_codec::to_vec(&json!({"Node": name, "Checks": checks})).unwrap();
        let mut bin = Vec::new();
        StateBin::write_header(&mut bin, 1).unwrap();
        StateBin::write_record(&mut bin, M::Register.id(), &record);
        assert!(bin.len() < 1 << 20);
        write_archive(Vec::new(), &meta(), &bin, 0).unwrap()
    };
    let budget = limits(1 << 22, 1 << 20);
    let long = archive(&"x".repeat(16 << 10));
    assert_eq!(
        prepare_restore(|| Ok(long.as_slice()), budget)
            .unwrap_err()
            .to_string(),
        "snapshot restore copies more than 1048576 bytes of names into its records \
         (limits.restore_max_bytes)"
    );
    // A short name with the same checks fits.
    let short = archive("n");
    prepare_restore(|| Ok(short.as_slice()), budget).unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // req: SNAP-001, ARC-6
    #[test]
    fn an_accepted_save_passes_the_same_restore_limits(
        name in 1_usize..2048,
        id in 1_usize..256,
        children in 0_usize..32,
        meta_len in 0_usize..2048,
        // The byte limit, in percent of the saved bytes and of the copies.
        percent in 80_u64..120,
        by_copies in any::<bool>(),
    ) {
        // ruling: M4d-Q80: what `check_save` accepts, an install under the same limits takes.
        let node = "x".repeat(name);
        let id = "i".repeat(id);
        let mut records = vec![json!({
            "Node": node,
            "NodeMeta": {"m": "v".repeat(meta_len)},
            "Checks": (0..children)
                .map(|i| json!({"CheckID": format!("{id}{i}"), "Status": "passing"}))
                .collect::<Vec<_>>(),
        })];
        for i in 0..children / 4 {
            records.insert(0, json!({"Node": node, "Service": {"Service": format!("{id}{i}")}}));
        }
        let (_, fsm) = restored(M::Register, &records);
        let snap = fsm.snapshot();
        let size = saved_size(&snap, 1).unwrap();
        let of = if by_copies { size.copies } else { size.bytes };
        let limits = limits(size.units, of * percent / 100);
        let fits = size.bytes.max(size.copies) <= limits.archive.state_bin;
        let saved = save_snapshot(&snap, Vec::new(), &meta(), 0, limits);
        prop_assert_eq!(saved.is_ok(), fits);
        if let Ok(saved) = saved {
            prop_assert!(prepare_restore(|| Ok(saved.as_slice()), limits).is_ok());
        } else {
            // And what it refuses, the install refuses too.
            let any = save_snapshot(&snap, Vec::new(), &meta(), 0, NO_RESTORE_LIMITS).unwrap();
            prop_assert!(prepare_restore(|| Ok(any.as_slice()), limits).is_err());
        }
    }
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
