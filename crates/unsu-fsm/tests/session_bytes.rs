//! The bytes that a session create allocates on a node with a long name. Its own test binary, so
//! `dhat` can be the global allocator.

#![allow(clippy::unwrap_used)] // test-only

use unsu_state::{Store, write};
use unsu_structs::{HealthCheck, RegisterRequest, Session, SessionRequest};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

// req: ARC-6, CAT-001
#[test]
fn a_session_copies_its_node_name_once_for_all_checks() {
    const NAME: usize = 100_000;
    let _profiler = dhat::Profiler::builder().testing().build();
    let node = "n".repeat(NAME);
    let mut store = Store::new();
    let mut w = write(&mut store, 1).unwrap();
    w.ensure_registration(&RegisterRequest {
        node: node.clone(),
        address: "192.0.2.51".into(),
        check: Some(Box::new(HealthCheck {
            check_id: "c".into(),
            status: "passing".into(),
            ..HealthCheck::default()
        })),
        ..RegisterRequest::default()
    })
    .unwrap();
    let request = SessionRequest {
        op: "create".into(),
        session: Session {
            id: "s".into(),
            node,
            // One check in two spellings.
            node_checks: Some(
                ["c", "C"]
                    .repeat(1_000)
                    .iter()
                    .map(|c| (*c).into())
                    .collect(),
            ),
            ..Session::default()
        },
        ..SessionRequest::default()
    };
    let before = dhat::HeapStats::get().total_bytes;
    w.session_apply(&request).unwrap();
    let copies = (dhat::HeapStats::get().total_bytes - before) / u64::try_from(NAME).unwrap();
    // The stored session, the lookup of the node, the key of the checks and that of the session.
    assert!(copies < 10, "{copies} times the name for 2 000 checks");
}
