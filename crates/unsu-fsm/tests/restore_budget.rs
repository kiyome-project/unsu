//! The restore element budget against a small hostile archive (FSM-3,
//! ARC-6; ruling M4c-Q9). Its own test binary, so `dhat` can be the global
//! allocator.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::{Mutex, PoisonError};

use kiyome_codec::Options;
use kiyome_snapshot::{Configuration, SnapshotMeta, StateBin, write_archive};
use unsu_fsm::{DEFAULT_RESTORE_LIMITS, Fsm, RestoreLimits, SnapshotError, prepare_restore};
use unsu_state::Data;
use unsu_structs::{DirEntry, HealthCheck, KVSRequest, RegisterRequest};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// Held by the test that counts: there is one profiler in a process.
static COUNTS: Mutex<()> = Mutex::new(());

/// The units of the test's budget.
const BUDGET: u32 = 1 << 22;

// req: FSM-3, ARC-6
#[test]
fn small_archive_of_default_structs_is_refused_before_allocating() {
    let _counts = COUNTS.lock().unwrap_or_else(PoisonError::into_inner);
    // `snapshot.md` §4: the header `{LastIndex}`, then `[type u8][msgpack value]` records. Type 0
    // is Register (§5); `0x80` is an empty msgpack map, which decodes to a default struct. The
    // first record, `0x01`, does not decode as a Register, so only a budget checked before the
    // decode returns `Budget`; a decode that charged as it went would fail on it first.
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, 1).unwrap();
    StateBin::write_record(&mut bin, 0, &[0x01]);
    for _ in 0..BUDGET {
        StateBin::write_record(&mut bin, 0, &[0x80]);
    }
    let meta = SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
    let archive = write_archive(Vec::new(), &meta, &bin, 0).unwrap();
    drop(bin);
    assert!(archive.len() < 1 << 20, "gzip is {} bytes", archive.len());

    let mut fsm = Fsm::new().with_restore_limits(RestoreLimits {
        max_elements: BUDGET.into(),
        ..DEFAULT_RESTORE_LIMITS
    });
    let set_kv = KVSRequest {
        op: "set".into(),
        dir_ent: DirEntry {
            key: "kept".into(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    };
    // `snapshot.md` §5: type 2 is KVS.
    let mut entry = vec![2];
    entry.extend(kiyome_codec::to_vec_with(&set_kv, Options::consul()).unwrap());
    fsm.apply(1, 0, &entry).unwrap();
    let before_snap = fsm.snapshot();

    // Counted from here, so building the archive does not count.
    let _profiler = dhat::Profiler::builder().testing().build();
    let before = dhat::HeapStats::get();
    let err = fsm.restore(archive.as_slice()).unwrap_err();
    let after = dhat::HeapStats::get();
    let peak = after.max_bytes - before.max_bytes;
    eprintln!("peak heap growth during the refused restore: {peak} bytes");

    assert!(
        matches!(err, SnapshotError::Budget { limit: 4_194_304 }),
        "{err}"
    );
    // Not even the 8 MiB of `state.bin` (ruling M5-Q76).
    assert!(peak < 1 << 20, "peak heap growth {peak} bytes");
    let now = fsm.snapshot();
    assert_eq!(now.index(), 1);
    let (now, before_snap): (&Data, &Data) = (&now, &before_snap);
    assert_eq!(now, before_snap);
}

// req: FSM-3, ARC-6
#[test]
fn a_restore_does_not_hold_its_state_bin() {
    // ruling: M5-Q76: each check record repeats the 32 KiB of its node (`snapshot.md` §6).
    let _counts = COUNTS.lock().unwrap_or_else(PoisonError::into_inner);
    let node = RegisterRequest {
        node: "n".into(),
        address: "192.0.2.1".into(),
        node_meta: Some([("m".to_owned(), "v".repeat(32 << 10))].into()),
        checks: Some(
            (0..1000)
                .map(|i| HealthCheck {
                    check_id: format!("c{i}"),
                    ..HealthCheck::default()
                })
                .collect(),
        ),
        ..RegisterRequest::default()
    };
    let mut fsm = Fsm::new();
    // `snapshot.md` §5: type 0 is Register.
    let entry = kiyome_codec::to_vec_with(&node, Options::consul()).unwrap();
    fsm.apply(1, 0, &[&[0][..], &entry].concat()).unwrap();
    let meta = SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
    let archive = fsm.save(Vec::new(), &meta, 0).unwrap();
    assert!(fsm.saved_size().bytes > 32_000_000);

    let mut back = Fsm::new();
    let _profiler = dhat::Profiler::builder().testing().build();
    let before = dhat::HeapStats::get();
    back.restore(&archive).unwrap();
    let peak = dhat::HeapStats::get().max_bytes - before.max_bytes;
    eprintln!("peak heap growth during the restore: {peak} bytes");
    assert!(peak < 4 << 20, "peak heap growth {peak} bytes");
    let (back, now): (&Data, &Data) = (&back.snapshot(), &fsm.snapshot());
    assert_eq!(back, now);
}

// req: FSM-3, ARC-6
#[test]
fn millions_of_empty_checks_are_refused_near_the_byte_budget() {
    // ruling: M5-Q91: 4 MB of `{}` in one record, some 3 GB as checks.
    const LIMIT: u64 = 64 << 20;
    let _counts = COUNTS.lock().unwrap_or_else(PoisonError::into_inner);
    let checks = 4_000_000_u32;
    let mut record = b"\x82\xa4Node\xa1n\xa6Checks\xdd".to_vec();
    record.extend(checks.to_be_bytes());
    record.resize(record.len() + 4_000_000, 0x80);
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, 1).unwrap();
    StateBin::write_record(&mut bin, 0, &record);
    let meta = SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
    let archive = write_archive(Vec::new(), &meta, &bin, 0).unwrap();
    assert!(archive.len() < 8 << 10, "gzip is {} bytes", archive.len());
    let limits = RestoreLimits {
        decoded_bytes: LIMIT,
        ..DEFAULT_RESTORE_LIMITS
    };

    let _profiler = dhat::Profiler::builder().testing().build();
    let before = dhat::HeapStats::get();
    let err = prepare_restore(|| Ok(&archive[..]), limits).unwrap_err();
    let peak = dhat::HeapStats::get().max_bytes - before.max_bytes;
    eprintln!("peak heap growth during the refused restore: {peak} bytes");
    assert!(
        matches!(err, SnapshotError::DecodedTooLarge { limit: LIMIT }),
        "{err}"
    );
    // A list doubles its room when it grows; the record itself is held too, in a buffer of up to
    // twice its size.
    let most = usize::try_from(2 * LIMIT).unwrap() + (9 << 20);
    assert!(peak < most, "peak heap growth {peak} bytes");
}
