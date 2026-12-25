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
    /// The character the other names and IDs are made of, if not a letter of their own.
    ids: Option<char>,
    node: usize,
    node_id: usize,
    service: usize,
    id: usize,
    check: usize,
    service_id: usize,
    status: usize,
}

/// `l` changed by `set`.
fn with(mut l: Lens, set: fn(&mut Lens)) -> Lens {
    set(&mut l);
    l
}

fn record(l: Lens) -> RegisterRequest {
    let text = |c: &str, n: usize| match l.ids {
        Some(x) if n > 0 => x.to_string().repeat(n) + c,
        _ => c.repeat(n),
    };
    let check = |c: &str| HealthCheck {
        node: l
            .checks_node
            .map(|c| c.to_string().repeat(l.node))
            .unwrap_or_default(),
        check_id: text(c, l.check),
        service_id: text("s", l.service_id),
        status: "p".repeat(l.status),
        ..HealthCheck::default()
    };
    RegisterRequest {
        node: l.letter.to_string().repeat(l.node),
        id: "d".repeat(l.node_id),
        service: Some(Box::new(NodeService {
            id: text("i", l.id),
            service: text("w", l.service),
            ..NodeService::default()
        })),
        check: Some(Box::new(check("a"))),
        checks: Some(vec![check("b"), check("c")]),
        ..RegisterRequest::default()
    }
}

/// The least of ten measurements, all equal but for what other threads allocate meanwhile: `dhat`
/// counts every thread, and libtest's main thread allocates while the test starts.
fn measure(l: Lens, again: bool) -> (u64, u64) {
    let all = (0..10).map(|_| measure_once(l, again));
    all.min().unwrap()
}

/// The bytes `register` allocates for `record(l)`, after that same record if `again`, and the
/// count.
fn measure_once(l: Lens, again: bool) -> (u64, u64) {
    let mut restore = Restore::new();
    if again {
        restore.register(record(l)).unwrap();
    }
    let req = record(l);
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
        ids: None,
        node: 10,
        node_id: 10,
        service: 10,
        id: 10,
        check: 10,
        service_id: 10,
        status: 10,
    };
    let no_id = with(base, |l| l.id = 0);
    let no_node_id = with(base, |l| l.node_id = 0);
    // Checks that name their node, in its spelling or another, keep that name.
    let kept = with(base, |l| l.checks_node = Some('N'));
    // `Ⱥ` has two bytes and its lower case three; U+212A has three and `k` one.
    let longer_key = with(base, |l| l.letter = 'Ⱥ');
    let shorter_key = with(base, |l| {
        l.letter = '\u{212a}';
        l.checks_node = Some('k');
    });
    let longer_ids = with(base, |l| l.ids = Some('Ⱥ'));
    let shorter_ids = with(base, |l| l.ids = Some('\u{212a}'));
    let longer_name = with(longer_ids, |l| l.id = 0);
    let longer = |from| with(from, |l| l.node = 1010);
    let long_ids = |from| {
        with(from, |l| {
            (l.service, l.id) = (1010, 1010);
            (l.check, l.service_id) = (1010, 1010);
        })
    };
    // Lengthening one string changes only its copies: the maps and objects stay the same size.
    for (name, from, to) in [
        ("node", base, longer(base)),
        ("kept", kept, longer(kept)),
        ("longer key", longer_key, longer(longer_key)),
        ("shorter key", shorter_key, longer(shorter_key)),
        ("longer IDs", longer_ids, long_ids(longer_ids)),
        ("shorter IDs", shorter_ids, long_ids(shorter_ids)),
        (
            "longer name as ID",
            longer_name,
            with(longer_name, |l| l.service = 1010),
        ),
        ("node without ID", no_node_id, longer(no_node_id)),
        ("node ID", base, with(base, |l| l.node_id = 1010)),
        ("service", base, with(base, |l| l.service = 1010)),
        ("id", base, with(base, |l| l.id = 1010)),
        ("service as id", no_id, with(no_id, |l| l.service = 1010)),
        ("check", base, with(base, |l| l.check = 1010)),
        ("service_id", base, with(base, |l| l.service_id = 1010)),
        ("status", base, with(base, |l| l.status = 1010)),
    ] {
        for again in [false, true] {
            let ((a, counted_a), (b, counted_b)) = (measure(from, again), measure(to, again));
            assert!(counted_b > counted_a, "{name}");
            assert_eq!(b - a, counted_b - counted_a, "{name}, again: {again}");
        }
    }
}
