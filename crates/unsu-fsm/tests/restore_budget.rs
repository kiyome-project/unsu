//! The restore element budget against a small hostile archive (FSM-3,
//! ARC-6; ruling M4c-Q9). Its own test binary, so `dhat` can be the global
//! allocator.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use kiyome_codec::Options;
use kiyome_snapshot::{Configuration, SnapshotMeta, StateBin, write_archive};
use unsu_fsm::{Fsm, SnapshotError};
use unsu_state::Data;
use unsu_structs::{DirEntry, KVSRequest};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// The default budget, 2^22 units (ruling M4c-Q9).
const BUDGET: u32 = 1 << 22;

// req: FSM-3, ARC-6
#[test]
fn small_archive_of_default_structs_is_refused_before_allocating() {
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

    let mut fsm = Fsm::new();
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
    assert!(peak < 64 << 20, "peak heap growth {peak} bytes");
    let now = fsm.snapshot();
    assert_eq!(now.index(), 1);
    let (now, before_snap): (&Data, &Data) = (&now, &before_snap);
    assert_eq!(now, before_snap);
}
