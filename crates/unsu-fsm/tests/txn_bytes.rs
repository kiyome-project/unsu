//! The memory that the answer of a transaction takes. Its own test binary, so `dhat` can be the
//! global allocator.

#![allow(clippy::unwrap_used)] // test-only

use unsu_state::{Store, write};
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, HealthCheck, KVSRequest, RegisterRequest, TxnCheckOp, TxnKVOp, TxnOp, TxnRequest,
};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const MIB: usize = 1 << 20;

fn kv(verb: &str, key: &str) -> TxnOp {
    TxnOp {
        kv: Some(Box::new(TxnKVOp {
            verb: verb.into(),
            dir_ent: DirEntry {
                key: key.into(),
                ..DirEntry::default()
            },
        })),
        ..TxnOp::default()
    }
}

fn check(id: &str) -> HealthCheck {
    HealthCheck {
        node: "n".into(),
        check_id: id.into(),
        ..HealthCheck::default()
    }
}

// req: TXN-001, ARC-6
#[test]
fn the_results_of_a_txn_are_limited() {
    // ruling: M5-Q64
    let _profiler = dhat::Profiler::builder().testing().build();
    let mut store = Store::new();
    let mut w = write(&mut store, 1).unwrap();
    w.ensure_registration(&RegisterRequest {
        node: "n".into(),
        address: "192.0.2.1".into(),
        checks: Some(vec![
            HealthCheck {
                output: "x".repeat(MIB),
                ..check("large")
            },
            // One byte each between servers, 24 in memory.
            HealthCheck {
                service_tags: Some(vec![String::new(); 60_000]),
                ..check("many")
            },
        ]),
        ..RegisterRequest::default()
    })
    .unwrap();
    for i in 0..64 {
        let set = KVSRequest {
            op: "set".into(),
            dir_ent: DirEntry {
                key: format!("k/{i}"),
                value: Some(Bytes(vec![b'v'; MIB])),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        };
        w.kvs_apply(&set).unwrap();
    }
    w.commit();
    let get = |id: &str| TxnOp {
        check: Some(Box::new(TxnCheckOp {
            verb: "get".into(),
            check: check(id),
        })),
        ..TxnOp::default()
    };
    let long = "k".repeat(MIB);
    for (name, ops) in [
        ("checks", vec![get("large"); 64]),
        ("tags", vec![get("many"); 128]),
        ("a tree", vec![kv("get-tree", "k/")]),
        ("trees", vec![kv("get-tree", "k/"); 128]),
        ("texts", vec![kv("get", &long); 64]),
    ] {
        let request = TxnRequest {
            ops: Some(ops),
            ..TxnRequest::default()
        };
        let mut w = write(&mut store, 2).unwrap();
        let before = dhat::HeapStats::get();
        // Not `unwrap_err`, which would print the state.
        let errors = w.txn(&request).err().unwrap();
        let after = dhat::HeapStats::get();
        assert!(errors.is_some());
        // The peak of the whole run: each case ends before it can hide in the one before.
        let peak = after.max_bytes.saturating_sub(before.curr_bytes);
        // One more object while it is counted, and the text of an error while it is made.
        assert!(peak < 36 * MIB, "{name}: {peak}");
        drop(w);
        assert_eq!(store.snapshot().index(), 1);
    }
}
