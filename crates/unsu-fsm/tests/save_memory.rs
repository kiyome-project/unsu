//! The memory a save takes (ruling M4d-Q101). Its own test binary, so `dhat` can be the global
//! allocator.

#![allow(clippy::unwrap_used)] // test-only

use kiyome_codec::Options;
use kiyome_snapshot::{Configuration, SnapshotMeta};
use unsu_fsm::{Applied, Fsm, NO_RESTORE_LIMITS, check_save, save_snapshot};
use unsu_structs::{HealthCheck, RegisterRequest};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

// req: FSM-3, SNAP-001, ARC-6
#[test]
fn build_holds_no_whole_state_bin() {
    // Each check's record repeats the 64 KiB of its node (`snapshot.md` §6).
    let checks = (0..1024).map(|i| HealthCheck {
        node: "n".into(),
        check_id: format!("c{i}"),
        ..HealthCheck::default()
    });
    let request = RegisterRequest {
        node: "n".into(),
        address: "192.0.2.1".into(),
        node_meta: Some(
            [("k".to_owned(), "v".repeat(64 << 10))]
                .into_iter()
                .collect(),
        ),
        checks: Some(checks.collect()),
        ..RegisterRequest::default()
    };
    // `snapshot.md` §5: type 0 is Register.
    let mut entry = vec![0];
    entry.extend(kiyome_codec::to_vec_with(&request, Options::consul()).unwrap());
    let mut fsm = Fsm::new();
    assert_eq!(fsm.apply(1, 0, &entry).unwrap(), Applied::None);
    let snap = fsm.snapshot();
    let size = check_save(&snap, 1, NO_RESTORE_LIMITS).unwrap().bytes;
    assert!(size > 64 << 20, "state.bin is {size} bytes");

    // Counted from here, so the state does not count.
    let _profiler = dhat::Profiler::builder().testing().build();
    let meta = SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
    save_snapshot(&snap, std::io::sink(), &meta, 0, NO_RESTORE_LIMITS).unwrap();
    let peak = dhat::HeapStats::get().max_bytes;
    eprintln!("peak heap growth during the save: {peak} bytes");
    assert!(peak < 4 << 20, "peak heap growth {peak} bytes");
}
