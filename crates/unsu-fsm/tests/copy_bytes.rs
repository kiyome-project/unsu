//! `unsu_state::register_copy_bytes` against what `Restore::register` allocates (ruling
//! M4d-Q76): it is counted by hand beside `put_service` and `put_check`, and decides whether a
//! `Restore` entry applies. Its own test binary, so `dhat` can be the global allocator.

#![allow(clippy::unwrap_used)] // test-only

use unsu_state::{Restore, register_copy_bytes};
use unsu_structs::{HealthCheck, NodeService, RegisterRequest};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// How long each string of a record is.
#[derive(Clone, Copy)]
struct Lens {
    /// The character the node name is made of, and how its checks spell it: `None` for no name.
    letter: char,
    checks_node: Option<char>,
    node: usize,
    node_id: usize,
    service: usize,
    id: usize,
    check: usize,
    service_id: usize,
    status: usize,
}

fn record(l: Lens) -> RegisterRequest {
    let check = |c: &str| HealthCheck {
        node: l
            .checks_node
            .map(|c| c.to_string().repeat(l.node))
            .unwrap_or_default(),
        check_id: c.repeat(l.check),
        service_id: "s".repeat(l.service_id),
        status: "p".repeat(l.status),
        ..HealthCheck::default()
    };
    RegisterRequest {
        node: l.letter.to_string().repeat(l.node),
        id: "d".repeat(l.node_id),
        service: Some(Box::new(NodeService {
            id: "i".repeat(l.id),
            service: "w".repeat(l.service),
            ..NodeService::default()
        })),
        check: Some(Box::new(check("a"))),
        checks: Some(vec![check("b"), check("c")]),
        ..RegisterRequest::default()
    }
}

/// The bytes `register` allocates for `record(l)`, and the count.
fn measure(l: Lens) -> (u64, u64) {
    let req = record(l);
    let counted = register_copy_bytes(&req);
    let mut restore = Restore::new();
    let before = dhat::HeapStats::get().total_bytes;
    restore.register(req).unwrap();
    (dhat::HeapStats::get().total_bytes - before, counted)
}

/// As [`measure`], for `record(l)` after another record of the same node, as every service and
/// check has one.
fn measure_again(l: Lens) -> (u64, u64) {
    let mut restore = Restore::new();
    restore.register(record(l)).unwrap();
    let req = RegisterRequest {
        service: None,
        check: None,
        checks: None,
        ..record(l)
    };
    let counted = register_copy_bytes(&req);
    let before = dhat::HeapStats::get().total_bytes;
    restore.register(req).unwrap();
    (dhat::HeapStats::get().total_bytes - before, counted)
}

// req: SNAP-001, ARC-6
#[test]
fn register_copies_what_the_count_says() {
    let _profiler = dhat::Profiler::builder().testing().build();
    let base = Lens {
        letter: 'n',
        checks_node: None,
        node: 10,
        node_id: 10,
        service: 10,
        id: 10,
        check: 10,
        service_id: 10,
        status: 10,
    };
    let no_id = Lens { id: 0, ..base };
    let no_node_id = Lens { node_id: 0, ..base };
    // Checks that name their node, in its spelling or another, keep that name.
    let kept = Lens {
        checks_node: Some('N'),
        ..base
    };
    // `Ⱥ` has two bytes and its lower case three; U+212A has three and `k` one.
    let longer_key = Lens {
        letter: 'Ⱥ',
        ..base
    };
    let shorter_key = Lens {
        letter: '\u{212a}',
        checks_node: Some('k'),
        ..base
    };
    let longer = |from: Lens| Lens { node: 1010, ..from };
    // Lengthening one string changes only its copies: the maps and objects stay the same size.
    for (name, from, to) in [
        ("node", base, longer(base)),
        ("kept", kept, longer(kept)),
        ("longer key", longer_key, longer(longer_key)),
        ("shorter key", shorter_key, longer(shorter_key)),
        ("node without ID", no_node_id, longer(no_node_id)),
        (
            "node ID",
            base,
            Lens {
                node_id: 1010,
                ..base
            },
        ),
        (
            "service",
            base,
            Lens {
                service: 1010,
                ..base
            },
        ),
        ("id", base, Lens { id: 1010, ..base }),
        (
            "service as id",
            no_id,
            Lens {
                service: 1010,
                ..no_id
            },
        ),
        (
            "check",
            base,
            Lens {
                check: 1010,
                ..base
            },
        ),
        (
            "service_id",
            base,
            Lens {
                service_id: 1010,
                ..base
            },
        ),
        (
            "status",
            base,
            Lens {
                status: 1010,
                ..base
            },
        ),
    ] {
        let ((a, counted_a), (b, counted_b)) = (measure(from), measure(to));
        assert!(counted_b > counted_a, "{name}");
        assert_eq!(b - a, counted_b - counted_a, "{name}");
    }
    let long_id = Lens {
        node_id: 1010,
        ..base
    };
    let ((a, counted_a), (b, counted_b)) = (measure_again(base), measure_again(long_id));
    assert_eq!(b - a, counted_b - counted_a, "node ID again");
}
