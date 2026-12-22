//! The Phase 1 capture (`fixtures/wire/rpc/consul-2.1.1-phase1/`, `rpc.md` §3.1, §5.1) replayed
//! against one unsu server: each reply has the recorded reply's `Error` and shape.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::mem::discriminant;
use std::path::{Path, PathBuf};

use kiyome_codec::Value;
use support::{Cluster, Opts, Raw, addr, sim};

fn capture(file: &str) -> Vec<u8> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/wire/rpc/consul-2.1.1-phase1");
    std::fs::read(Path::new(&dir).join(file)).unwrap()
}

/// Per stream, the raw bytes of each msgpack value of its yamux data frames (`rpc.md` §2: a
/// 12-byte header, then the payload of a data frame, type 0); a value cut off at the end is
/// left out. After `crates/unsu-rpc/tests/replay.rs`.
fn raw_values(mut buf: &[u8]) -> Vec<Vec<Vec<u8>>> {
    let mut bytes: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    while let Some(h) = buf.get(..12) {
        let id = u32::from_be_bytes([h[4], h[5], h[6], h[7]]);
        let len = u32::from_be_bytes([h[8], h[9], h[10], h[11]]) as usize;
        let data = h[1] == 0;
        let payload = if data { &buf[12..12 + len] } else { &[][..] };
        if data && id != 0 {
            bytes.entry(id).or_default().extend_from_slice(payload);
        }
        buf = &buf[12 + payload.len()..];
    }
    bytes
        .into_values()
        .map(|mut rest| {
            let mut values = Vec::new();
            while let Ok((_, used)) = kiyome_codec::from_slice_partial::<Value>(rest.as_slice()) {
                values.push(rest.drain(..used).collect());
            }
            values
        })
        .collect()
}

fn value(raw: &[u8]) -> Value {
    kiyome_codec::from_slice(raw).unwrap()
}

/// `(header, body)` pairs of a recorded direction by `Seq` (`rpc.md` §3: a header value, then a
/// body value; `Seq` is one counter for the session, §2).
fn by_seq(buf: &[u8]) -> BTreeMap<u64, (Value, Vec<u8>)> {
    let mut out = BTreeMap::new();
    for values in raw_values(buf) {
        for pair in values.chunks(2) {
            let head = value(&pair[0]);
            let seq = head.get("Seq").and_then(Value::as_u64).unwrap();
            if let Some(body) = pair.get(1) {
                out.insert(seq, (head, body.clone()));
            }
        }
    }
    out
}

fn text<'a>(head: &'a Value, key: &str) -> &'a str {
    head.get(key).and_then(Value::as_str).unwrap()
}

/// A map's top-level keys, or `None` for any other value.
fn keys(v: &Value) -> Option<BTreeSet<String>> {
    match v {
        Value::Map(m) => Some(
            m.iter()
                .map(|(k, _)| k.as_str().unwrap().to_owned())
                .collect(),
        ),
        _ => None,
    }
}

/// Replaces each recorded ID in `body` by unsu's (same length).
fn replace(body: &mut [u8], ids: &BTreeMap<Vec<u8>, Vec<u8>>) {
    for (from, to) in ids {
        let mut i = 0;
        while let Some(w) = body.get(i..i + from.len()) {
            if w == from.as_slice() {
                body[i..i + from.len()].copy_from_slice(to);
                i += from.len();
            } else {
                i += 1;
            }
        }
    }
}

// req: WIRE-004
// req: WIRE-007
// rpc.md §3.1, §5.1: the 81 answered calls of `conns/000`, in `Seq` order on one stream, against
// a server restored from the capture's snapshot. Each reply has the recorded `Error` (the three
// errors of §3.1 exactly) and, for a map, the recorded top-level keys, else the recorded msgpack
// type. No exceptions.
#[test]
fn replies_match_the_phase1_capture_key_sets() {
    let requests = by_seq(&capture("conns/000.c2s")[1..]);
    let replies = by_seq(&capture("conns/000.s2c"));
    // rpc.md §5.1: 82 calls; one, a blocking `Operator.FeatureGateGet`, has no reply.
    assert_eq!(requests.len(), 82);
    let (calls, unanswered): (Vec<_>, Vec<_>) = requests
        .into_iter()
        .map(|(seq, (head, body))| (seq, text(&head, "ServiceMethod").to_owned(), body))
        .partition(|(seq, ..)| replies.contains_key(seq));
    assert_eq!(unanswered.len(), 1);
    assert_eq!(unanswered[0].1, "Operator.FeatureGateGet");
    assert_eq!(calls.len(), 81);

    let mut sim = sim(900);
    let opts = Opts {
        // rpc.md §5: the capture's datacenter.
        hcl: "datacenter = \"unsu-ref\"".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        // The snapshot holds node `client-1` and its `serfHealth` check, which the recorded
        // `Session.Apply` create names (rpc.md §5.1), so nothing is seeded before the replay.
        c.server(1)
            .unwrap()
            .restore(capture("snapshot.snap"))
            .await?;
        let mut raw = Raw::open(&addr(1)).await?;
        let mut ids = BTreeMap::new();
        let mut bad = Vec::new();
        for (seq, method, body) in calls {
            let mut body = body;
            replace(&mut body, &ids);
            let (error, got) = raw.call(&method, &body).await?;
            let (head, want) = &replies[&seq];
            let want_error = text(head, "Error");
            let (got, want_v) = (value(&got), value(want));
            if error != want_error {
                bad.push(format!(
                    "{seq} {method}: Error {error:?}, recorded {want_error:?}"
                ));
            }
            match (keys(&got), keys(&want_v)) {
                (Some(g), Some(w)) if g != w => bad.push(format!(
                    "{seq} {method}: keys {:?} extra, {:?} missing",
                    g.difference(&w).collect::<Vec<_>>(),
                    w.difference(&g).collect::<Vec<_>>()
                )),
                (Some(_), Some(_)) => {}
                _ if discriminant(&got) != discriminant(&want_v) => {
                    bad.push(format!("{seq} {method}: {got:?}, recorded {want_v:?}"));
                }
                _ => {}
            }
            // The created ID, a 36-byte string in both (rpc.md §5.1).
            let create = value(&body).get("Op").and_then(Value::as_str) == Some("create");
            if create && matches!(method.as_str(), "Session.Apply" | "PreparedQuery.Apply") {
                let id = |v: &Value| v.as_str().unwrap().as_bytes().to_vec();
                ids.insert(id(&want_v), id(&got));
            }
        }
        raw.driver.abort();
        // One session and one prepared query created; their IDs reached the later calls (a
        // `PreparedQuery.Get` of an unknown ID would answer `Query not found`, rpc.md §3.1).
        assert_eq!(ids.len(), 2);
        assert!(
            bad.is_empty(),
            "{} mismatches:\n{}",
            bad.len(),
            bad.join("\n")
        );
        Ok(())
    });
    sim.run().unwrap();
}
