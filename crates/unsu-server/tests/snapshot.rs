//! The snapshot stream `0x05` (`rpc.md` §6, §9.7, §9.11, §9.17 r; rulings M4c-Q37, Q38, Q93,
//! Q102, Q105), on turmoil clusters.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod support;

use std::io::{Read as _, Write as _};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde::de::DeserializeOwned;
use support::{
    Cluster, Opts, TICK, addr, archive_with, enc, kv_set, random, read_all, register, rpc,
    session_create, sim, snapshot_call, snapshot_header, snapshot_open, snapshot_raw,
    snapshot_reply, wait_until, within,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::time::Instant;
use unsu_fsm::Fsm;
use unsu_server::Server;
use unsu_structs::{
    IndexedDirEntries, IndexedSessions, KeyRequest, QueryMeta, SessionSpecificRequest,
    SnapshotRequest, SnapshotResponse,
};

/// "At once": within this of the send (Task 18).
const AT_ONCE: Duration = Duration::from_millis(10);
/// `rpc.md` §6: `Op` 0 saves, 1 restores.
const SAVE: i64 = 0;
const RESTORE: i64 = 1;
/// The config's datacenter (config.md: `datacenter` defaults to `dc1`).
const DC: &str = "dc1";

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

fn last_log_index(s: &Server) -> u64 {
    s.metrics().borrow().last_log_index.unwrap_or(0)
}

fn restored(archive: &[u8]) -> unsu_state::Data {
    let mut fsm = Fsm::new();
    fsm.restore(archive).unwrap();
    (**fsm.snapshot()).clone()
}

/// An archive of three keys, the last at `Index` 50, padded to about 256 KiB so it does not
/// fit one read.
fn archive() -> Vec<u8> {
    let kv = vec![
        ("a".to_owned(), b"1".to_vec()),
        ("b".to_owned(), b"2".to_vec()),
        ("pad".to_owned(), random(1, 256 << 10)),
    ];
    archive_with(50, &kv)
}

/// A refusal before anything: the text, `Index` 0, `KnownLeader` false, `LastContact` 0
/// (`rpc.md` §9.11, §9.17 r).
fn refused(reply: &SnapshotResponse, text: &str) {
    assert_eq!(reply.error, text);
    assert_eq!(
        (reply.index, reply.known_leader, reply.last_contact),
        (0, false, 0)
    );
}

/// The follower hosts of `l` among `c`'s.
fn followers(c: &Cluster, l: usize) -> Vec<usize> {
    c.all().into_iter().filter(|i| *i != l).collect()
}

// req: WIRE-004, SNAP-001
#[test]
fn snapshot_save_restore_round_trips_over_0x05() {
    let saved = Arc::new(std::sync::Mutex::new(None));
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let out = saved.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        for k in ["a", "b", "c"] {
            c.propose(&c.all(), kv_set(k, k.as_bytes().to_vec()))
                .await?;
        }
        // An archive longer than the header's read chunk (ruling M4c-Q119).
        c.propose(&c.all(), kv_set("pad", random(5, 4 << 10)))
            .await?;
        let (reply, archive) =
            snapshot_call(&addr(l), &snapshot_header(SAVE, false, DC), None, false).await?;
        assert_eq!(reply.error, "");
        assert_eq!((reply.known_leader, reply.last_contact), (true, 0));
        // rpc.md §6: the reply's Index is the archive's.
        let read = kiyome_snapshot::read_archive(&archive[..])?;
        assert_eq!(read.meta.index, reply.index);
        assert_eq!(
            reply.index,
            c.server(l).unwrap().reader().snapshot().index()
        );
        *out.lock().unwrap() = Some((archive, c.data(l).unwrap()));
        Ok(())
    });
    sim.run().unwrap();

    let (archive, data) = saved.lock().unwrap().take().unwrap();
    let mut sim = support::sim(120);
    let b = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        b.started().await?;
        b.wait_leader(&[1]).await?;
        // ruling: M4c-Q119: the header and the archive in one segment; the archive is restored
        // byte for byte, the part read with the header included.
        let one = [&snapshot_header(RESTORE, false, DC)[..], &archive[..]].concat();
        assert!(archive.len() > 1 << 10);
        let (reply, rest) = snapshot_call(&addr(1), &one, None, true).await?;
        // rpc.md §9.7: Error "", Index 0, KnownLeader false; nothing follows.
        refused(&reply, "");
        assert_eq!(rest, [] as [u8; 0]);
        // B holds A's state at the save.
        assert_eq!(restored(&archive), data);
        assert_eq!(b.data(1).unwrap(), data);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn restore_with_allow_stale_is_refused() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let archive = archive();
        for i in [l, followers(&c, l)[0]] {
            let before = last_log_index(&c.server(l).unwrap());
            let start = Instant::now();
            let header = snapshot_header(RESTORE, true, DC);
            let (reply, rest, end) = snapshot_raw(&addr(i), &header, Some(&archive), true).await?;
            assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
            // rpc.md §9.11.
            refused(&reply, "stale not allowed for restore");
            assert_eq!(rest, [] as [u8; 0]);
            // The archive is not read: the close is a reset.
            assert!(end.is_err(), "s{i}: {end:?}");
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(last_log_index(&c.server(l).unwrap()), before);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn no_leader_refuses_save_and_restore_at_once() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        let c = cc;
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let f = followers(&c, l);
        c.crash(l);
        c.crash(f[1]);
        let s = f[0];
        support::wait_until("the survivor to lose its leader", || {
            c.server(s).is_some_and(|s| s.leader_addr().is_none())
        })
        .await?;
        let archive = archive();
        for (op, sent) in [(SAVE, None), (RESTORE, Some(&archive[..]))] {
            let start = Instant::now();
            let header = snapshot_header(op, false, DC);
            let (reply, rest, end) = snapshot_raw(&addr(s), &header, sent, true).await?;
            // rpc.md §9.11: at once, no hold.
            assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
            refused(&reply, "No cluster leader");
            assert_eq!(rest, [] as [u8; 0]);
            // A save is closed; a restore's unread archive makes the close a reset.
            assert_eq!(end.is_err(), op == RESTORE, "{end:?}");
        }
        Ok(())
    });
    c.run(&mut sim);
}

// req: WIRE-004, SNAP-001
#[test]
fn follower_save_waits_for_the_half_close() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("a", b"1".to_vec())).await?;
        let f = followers(&c, l)[0];
        let mut s = snapshot_open(&addr(f), &snapshot_header(SAVE, false, DC), None).await?;
        // rpc.md §9.11: nothing within 30 s without the half-close.
        let mut one = [0u8; 1];
        let waited = tokio::time::timeout(Duration::from_secs(30), s.read(&mut one)).await;
        assert!(waited.is_err(), "{waited:?}");
        s.shutdown().await?;
        let (bytes, end) = read_all(&mut s).await;
        end?;
        let (reply, archive) = snapshot_reply(&bytes).await?;
        // ruling: M4c-Q38: the leader's reply and archive.
        assert_eq!(reply.error, "");
        assert_eq!((reply.known_leader, reply.last_contact), (true, 0));
        assert_eq!(
            reply.index,
            c.server(l).unwrap().reader().snapshot().index()
        );
        let read = kiyome_snapshot::read_archive(&archive[..])?;
        assert_eq!(read.meta.index, reply.index);
        let follower_ip = turmoil::lookup(support::host(f));
        assert!(
            c.accepted(l).contains(&(follower_ip, 0x05)),
            "{:?}",
            c.accepted(l)
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn stale_save_on_a_follower_is_local() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("a", b"1".to_vec())).await?;
        let f = followers(&c, l)[0];
        let follower_ip = turmoil::lookup(support::host(f));
        let before = c.accepted(l);
        tokio::time::sleep(Duration::from_millis(500)).await;
        // rpc.md §9.11: answered without the half-close, from the follower's own state.
        let (reply, archive) =
            snapshot_call(&addr(f), &snapshot_header(SAVE, true, DC), None, false).await?;
        assert_eq!(reply.error, "");
        assert!(reply.known_leader);
        assert!(reply.last_contact > 0, "{}", reply.last_contact);
        assert_eq!(
            reply.index,
            c.server(f).unwrap().reader().snapshot().index()
        );
        let read = kiyome_snapshot::read_archive(&archive[..])?;
        assert_eq!(read.meta.index, reply.index);
        assert!(!c.accepted(l)[before.len()..].contains(&(follower_ip, 0x05)));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn restore_answers_after_half_close() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let archive = archive();
        let header = snapshot_header(RESTORE, false, DC);
        // rpc.md §9.7: no reply before the half-close.
        let mut s = snapshot_open(&addr(l), &header, Some(&archive)).await?;
        let mut one = [0u8; 1];
        let waited = tokio::time::timeout(Duration::from_secs(30), s.read(&mut one)).await;
        assert!(waited.is_err(), "{waited:?}");
        s.shutdown().await?;
        let (bytes, end) = read_all(&mut s).await;
        end?;
        let (reply, rest) = snapshot_reply(&bytes).await?;
        refused(&reply, "");
        assert_eq!(rest, [] as [u8; 0]);
        c.converged(&c.all()).await?;
        // A half-close after half the archive.
        let before = last_log_index(&c.server(l).unwrap());
        let half = &archive[..archive.len() / 2];
        let (reply, ..) = snapshot_raw(&addr(l), &header, Some(half), true).await?;
        assert!(
            reply.error.starts_with("failed to read snapshot file: "),
            "{}",
            reply.error
        );
        assert_eq!((reply.index, reply.known_leader), (0, false));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(last_log_index(&c.server(l).unwrap()), before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn restore_on_a_follower_is_relayed() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let f = followers(&c, l)[0];
        let archive = archive();
        let header = snapshot_header(RESTORE, false, DC);
        let (reply, rest) = snapshot_call(&addr(f), &header, Some(&archive), true).await?;
        // rpc.md §9.11: as on the leader.
        refused(&reply, "");
        assert_eq!(rest, [] as [u8; 0]);
        let snap = c.converged(&c.all()).await?;
        assert_eq!(**snap, restored(&archive));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn restore_wakes_every_blocked_read_with_the_old_answer() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        for e in [
            kv_set("k", b"v".to_vec()),
            register("n1"),
            session_create("8b5c7a40-0000-4000-8000-000000000001", "n1"),
        ] {
            c.propose(&c.all(), e).await?;
        }
        let wait = i64::try_from(Duration::from_secs(30).as_nanos())?;
        let list = move |min| {
            enc(&KeyRequest {
                min_query_index: min,
                max_query_time: wait,
                ..KeyRequest::default()
            })
        };
        let sessions = move |min| {
            enc(&SessionSpecificRequest {
                min_query_index: min,
                max_query_time: wait,
                ..SessionSpecificRequest::default()
            })
        };
        let kv_before = rpc(&addr(l), "KVS.List", &list(0)).await?;
        let sessions_before = rpc(&addr(l), "Session.List", &sessions(0)).await?;
        let kv_index = de::<QueryMeta>(&kv_before).index;
        let session_index = de::<QueryMeta>(&sessions_before).index;
        let a = l;
        let blocked_kv = tokio::spawn(async move {
            let r = rpc(&addr(a), "KVS.List", &list(kv_index)).await;
            (r, Instant::now())
        });
        let blocked_sessions = tokio::spawn(async move {
            let r = rpc(&addr(a), "Session.List", &sessions(session_index)).await;
            (r, Instant::now())
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let start = Instant::now();
        let header = snapshot_header(RESTORE, false, DC);
        let (reply, _) = snapshot_call(&addr(l), &header, Some(&archive()), true).await?;
        let replied = Instant::now();
        refused(&reply, "");
        // http-api.md §3.4.3 run R: the old body and index, at the restore.
        let (kv, kv_at) = blocked_kv.await?;
        let (sessions, sessions_at) = blocked_sessions.await?;
        let (kv, sessions) = (kv?, sessions?);
        for at in [kv_at, sessions_at] {
            assert!(at >= start, "answered before the restore");
            assert!(at <= replied + AT_ONCE, "{:?}", at - replied);
        }
        assert_eq!(de::<IndexedDirEntries>(&kv), de(&kv_before));
        assert_eq!(de::<IndexedSessions>(&sessions), de(&sessions_before));
        Ok(())
    });
    sim.run().unwrap();
}

/// A save header of exactly `len` bytes: `Token` padded (`rpc.md` §9.11).
fn padded_header(len: usize) -> Vec<u8> {
    let bare = snapshot_header(SAVE, false, DC).len();
    // The empty Token is a 1-byte fixstr; a padded one a 5-byte str32 header.
    let token = "t".repeat(len + 1 - bare - 5);
    let h = enc(&SnapshotRequest {
        datacenter: DC.into(),
        token,
        ..SnapshotRequest::default()
    });
    assert_eq!(h.len(), len);
    h
}

// req: WIRE-004, SNAP-001, ARC-6
#[test]
fn oversized_snapshot_header_is_refused() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        // ruling: M4c-Q37: exactly 4 MiB is answered.
        let (reply, archive) =
            snapshot_call(&addr(l), &padded_header(4 << 20), None, false).await?;
        assert_eq!(reply.error, "");
        kiyome_snapshot::read_archive(&archive[..])?;
        // One byte more closes without a reply.
        let header = padded_header((4 << 20) + 1);
        let mut s = snapshot_open(&addr(l), &header, None).await?;
        let (bytes, _) = read_all(&mut s).await;
        assert_eq!(bytes, [] as [u8; 0]);
        // The header's read budget is returned.
        let server = c.server(l).unwrap();
        assert_eq!(server.listener_budget_free(), unsu_rpc::LISTENER_BUDGET);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001, ARC-6
#[test]
fn restore_over_config_limits_is_refused_over_0x05() {
    let mut sim = sim(120);
    let opts = Opts {
        hcl: "limits {\n  restore_max_elements = 10\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let kv: Vec<_> = (0..20).map(|i| (format!("k{i}"), b"v".to_vec())).collect();
        let archive = archive_with(50, &kv);
        let before = last_log_index(&c.server(l).unwrap());
        let header = snapshot_header(RESTORE, false, DC);
        let (reply, _) = snapshot_call(&addr(l), &header, Some(&archive), true).await?;
        // ruling: M4c-Q105: bare, naming the key (unsu text, M4c-Q10).
        assert_eq!(
            reply.error,
            "snapshot needs more than 10 decoded elements (limits.restore_max_elements)"
        );
        assert_eq!((reply.index, reply.known_leader), (0, false));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(last_log_index(&c.server(l).unwrap()), before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn snapshot_header_refusals() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let archive = archive();
        // rpc.md §9.17 r: another datacenter, a restore: the archive is not read.
        let header = snapshot_header(RESTORE, false, "dc2");
        let start = Instant::now();
        let (reply, rest, end) = snapshot_raw(&addr(l), &header, Some(&archive), true).await?;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        refused(&reply, "No path to datacenter");
        assert!(rest.is_empty() && end.is_err(), "{end:?}");
        // Review M1, ruling M4c-Q119: an archive that arrives with its header, in one segment,
        // is read at most to the end of the header's 1 KiB chunk (§9.17 r used a 4 326-byte
        // archive): the rest stays unread, a reset.
        let small = archive_with(50, &[("a".into(), random(6, 4000))]);
        assert!(small.len() > 1 << 10);
        let one = [&header[..], &small[..]].concat();
        let (reply, rest, end) = snapshot_raw(&addr(l), &one, None, true).await?;
        refused(&reply, "No path to datacenter");
        assert!(rest.is_empty() && end.is_err(), "{end:?}");
        // The accepted cost: an archive inside that chunk is all read, so the close is a FIN.
        let tiny = archive_with(50, &[("a".into(), b"1".to_vec())]);
        assert!(header.len() + tiny.len() <= 1 << 10);
        let one = [&header[..], &tiny[..]].concat();
        let (reply, rest, end) = snapshot_raw(&addr(l), &one, None, true).await?;
        refused(&reply, "No path to datacenter");
        assert!(rest.is_empty() && end.is_ok(), "{end:?}");
        // A save: at once, a close, and no archive.
        let header = snapshot_header(SAVE, false, "dc2");
        let start = Instant::now();
        let (reply, rest, end) = snapshot_raw(&addr(l), &header, None, false).await?;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        refused(&reply, "No path to datacenter");
        assert_eq!(rest, [] as [u8; 0]);
        end?;
        // Op 2: the archive is not read.
        let header = snapshot_header(2, false, DC);
        let (reply, rest, end) = snapshot_raw(&addr(l), &header, Some(&archive), true).await?;
        refused(&reply, "unrecognized snapshot op 2");
        assert!(rest.is_empty() && end.is_err(), "{end:?}");
        // ruling: M4c-Q56: an empty Datacenter is the local one.
        let header = snapshot_header(SAVE, false, "");
        let (reply, saved) = snapshot_call(&addr(l), &header, None, false).await?;
        assert_eq!(reply.error, "");
        kiyome_snapshot::read_archive(&saved[..])?;
        // ruling: M4c-Q93: a header that is not a map closes without a reply.
        let mut s = snapshot_open(&addr(l), &enc(&"save"), None).await?;
        let (bytes, _) = read_all(&mut s).await;
        assert_eq!(bytes, [] as [u8; 0]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001, ARC-6
#[test]
fn restore_that_stops_sending_is_closed_after_the_client_timeout() {
    let mut sim = sim(120);
    let opts = Opts {
        hcl: "limits {\n  rpc_client_timeout = \"5s\"\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let archive = archive();
        let header = snapshot_header(RESTORE, false, DC);
        let start = Instant::now();
        let mut s = snapshot_open(&addr(l), &header, Some(&archive[..archive.len() / 2])).await?;
        let (bytes, _) = read_all(&mut s).await;
        let took = start.elapsed();
        // ruling: M4c-Q93: a close without a reply after rpc_client_timeout.
        assert_eq!(bytes, [] as [u8; 0]);
        assert!(took >= Duration::from_secs(5), "{took:?}");
        assert!(took <= Duration::from_secs(5) + 10 * TICK, "{took:?}");
        Ok(())
    });
    sim.run().unwrap();
}

/// `archive` decompressed, changed by `f`, and compressed again.
fn repack(archive: &[u8], f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut tar = Vec::new();
    flate2::read::GzDecoder::new(archive)
        .read_to_end(&mut tar)
        .unwrap();
    f(&mut tar);
    gzip(&tar)
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(bytes).unwrap();
    gz.finish().unwrap()
}

// req: WIRE-004, SNAP-001
#[test]
fn restore_refusals_follow_section_9_17_r() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let good = archive_with(50, &[("a".into(), b"1".to_vec())]);
        let changed_sum = repack(&good, |tar| {
            let line = tar.windows(11).position(|w| w == b"  state.bin").unwrap();
            let digit = &mut tar[line - 64];
            *digit = if *digit == b'0' { b'1' } else { b'0' };
        });
        let padded = repack(&good, |tar| tar.extend_from_slice(&[0; 3072]));
        // rpc.md §9.17 r; ruling: M4c-Q105.
        let cases: [(Vec<u8>, &str, bool); 6] = [
            (Vec::new(), "failed to decompress snapshot: EOF", true),
            (
                vec![0; 100],
                "failed to decompress snapshot: gzip: invalid header",
                true,
            ),
            (
                gzip(&[b'x'; 1024]),
                "failed to read snapshot file: failed reading snapshot: ",
                false,
            ),
            (
                changed_sum,
                "failed to read snapshot file: failed checking integrity of snapshot: \
                 hash check failed for \"state.bin\"",
                true,
            ),
            (padded, "3072 unread uncompressed bytes remain", true),
            // ruling: M4c-Q105: cut inside the gzip header (unsu text after the prefix).
            (vec![0x1f, 0x8b], "failed to decompress snapshot: ", false),
        ];
        let header = snapshot_header(RESTORE, false, DC);
        for (archive, text, exact) in cases {
            let before = last_log_index(&c.server(l).unwrap());
            let (reply, rest) = snapshot_call(&addr(l), &header, Some(&archive), true).await?;
            if exact {
                assert_eq!(reply.error, text);
            } else {
                assert!(reply.error.starts_with(text), "{}", reply.error);
            }
            assert_eq!(
                (reply.index, reply.known_leader, reply.last_contact),
                (0, false, 0)
            );
            assert_eq!(rest, [] as [u8; 0]);
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(last_log_index(&c.server(l).unwrap()), before, "{text}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001, ARC-6
#[test]
fn restore_archive_over_the_read_bound_is_refused_while_reading() {
    let mut sim = sim(120);
    let opts = Opts {
        hcl: "limits {\n  restore_max_bytes = 1048576\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        // ruling: M4c-Q15: restore_max_bytes + 2 × 1 MiB + 1 MiB.
        let bound = (1 << 20) + 2 * (1 << 20) + (1 << 20);
        // ruling: M4c-Q93, Q105: the limit's text, bare (unsu text, M4c-Q10).
        let too_large =
            "snapshot archive is larger than the limit of 4194304 bytes (limits.restore_max_bytes)";
        let header = snapshot_header(RESTORE, false, DC);
        let big = random(2, 8 << 20);
        // Refused before the half-close, with the bound and one byte sent.
        let mut s = snapshot_open(&addr(l), &header, Some(&big[..=bound])).await?;
        let (bytes, _) = tokio::time::timeout(Duration::from_secs(5), read_all(&mut s)).await?;
        let (reply, _) = snapshot_reply(&bytes).await?;
        assert_eq!(reply.error, too_large);
        assert_eq!((reply.index, reply.known_leader), (0, false));
        // An archive of 8 MiB, one write per KiB. The server has read at most what was
        // written, and turmoil holds at most 64 writes unread (its default tcp_capacity).
        let s = snapshot_open(&addr(l), &header, None).await?;
        let (mut rd, mut wr) = s.into_split();
        let written = Arc::new(AtomicUsize::new(0));
        let (w, chunks) = (Arc::clone(&written), big.clone());
        let writer = tokio::spawn(async move {
            for chunk in chunks.chunks(1 << 10) {
                if wr.write_all(chunk).await.is_err() {
                    break;
                }
                w.fetch_add(chunk.len(), Ordering::SeqCst);
            }
        });
        let mut bytes = Vec::new();
        let mut buf = vec![0; 64 << 10];
        while let Ok(n @ 1..) =
            tokio::time::timeout(Duration::from_secs(5), rd.read(&mut buf)).await?
        {
            bytes.extend_from_slice(&buf[..n]);
        }
        writer.abort();
        let (reply, _) = snapshot_reply(&bytes).await?;
        assert_eq!(reply.error, too_large);
        // ruling: M4c-Q15, Q93 (preflight F16): read stops one byte past the bound.
        let written = written.load(Ordering::SeqCst);
        assert!(written > bound, "{written}");
        assert!(written <= bound + (8 << 10) + (64 << 10), "{written}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001, ARC-6
#[test]
fn second_snapshot_operation_is_refused_before_its_archive_is_read() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let archive = archive();
        let header = snapshot_header(RESTORE, false, DC);
        // A slow restore: half its archive, then a pause.
        let mut slow =
            snapshot_open(&addr(l), &header, Some(&archive[..archive.len() / 2])).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        // ruling: M4c-Q102: at once, and the second archive is not read.
        let start = Instant::now();
        let (reply, rest, end) = snapshot_raw(&addr(l), &header, Some(&archive), true).await?;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        refused(&reply, "a snapshot restore is already running");
        assert!(rest.is_empty() && end.is_err(), "{end:?}");
        let start = Instant::now();
        let save = snapshot_header(SAVE, false, DC);
        let (reply, rest, _) = snapshot_raw(&addr(l), &save, None, false).await?;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        refused(&reply, "a snapshot save is already running");
        assert_eq!(rest, [] as [u8; 0]);
        // The slow restore still completes.
        slow.write_all(&archive[archive.len() / 2..]).await?;
        slow.shutdown().await?;
        let (bytes, end) = read_all(&mut slow).await;
        end?;
        let (reply, _) = snapshot_reply(&bytes).await?;
        refused(&reply, "");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn relayed_restore_carries_the_leaders_refusal() {
    let mut sim = sim(120);
    // Host 1 leads (its followers' raft_multiplier 5, config.md §9.7) and has the smaller
    // restore bound.
    let opts = Opts {
        host_performance: vec![
            String::new(),
            "raft_multiplier = 5".into(),
            "raft_multiplier = 5".into(),
        ],
        host_hcl: vec!["limits {\n  restore_max_bytes = 1048576\n}".into()],
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let c = cc;
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        assert_eq!(l, 1);
        let f = 2;
        let header = snapshot_header(RESTORE, false, DC);
        let archive = archive();
        // The leader busy (ruling M4c-Q102): its refusal, not the reset after it (Q38).
        let mut slow =
            snapshot_open(&addr(l), &header, Some(&archive[..archive.len() / 2])).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (reply, rest, _) = snapshot_raw(&addr(f), &header, Some(&archive), true).await?;
        refused(&reply, "a snapshot restore is already running");
        assert_eq!(rest, [] as [u8; 0]);
        slow.write_all(&archive[archive.len() / 2..]).await?;
        slow.shutdown().await?;
        let (bytes, _) = read_all(&mut slow).await;
        refused(&snapshot_reply(&bytes).await?.0, "");
        // Over the leader's bound, under the follower's (ruling M4c-Q93).
        let big = archive_with(60, &[("big".into(), random(3, 5 << 20))]);
        let (reply, ..) = snapshot_raw(&addr(f), &header, Some(&big), true).await?;
        refused(
            &reply,
            "snapshot archive is larger than the limit of 4194304 bytes (limits.restore_max_bytes)",
        );
        // The leader without a leader, while the follower still names it: host 3 is cut off
        // from host 1, and cannot reach host 2, and falls behind; its higher term then deposes
        // host 1, which refuses it its vote, and host 2 hears from neither for its election
        // timeout of 5 s or more.
        let (f2, term) = (3, |i| c.server(i).unwrap().metrics().borrow().current_term);
        turmoil::partition(support::host(l), support::host(f2));
        turmoil::partition_oneway(support::host(f2), support::host(f));
        c.propose(&[l, f], kv_set("behind", b"v".to_vec())).await?;
        support::wait_until("host 3 to campaign", || term(f2) > term(l)).await?;
        turmoil::repair(support::host(l), support::host(f2));
        support::wait_until("host 1 to lose its leadership", || {
            c.server(l).unwrap().leader_addr().is_none()
                && c.server(f).unwrap().leader_addr() == Some(addr(l))
        })
        .await?;
        let (reply, ..) = snapshot_raw(&addr(f), &header, Some(&archive), true).await?;
        refused(&reply, "No cluster leader");
        Ok(())
    });
    c.run(&mut sim);
}

// req: WIRE-004, SNAP-001
#[test]
fn relay_that_cannot_reach_the_leader_answers_the_forwarded_error() {
    let mut sim = sim(120);
    // Both dials fail before the followers elect a new leader.
    let opts = Opts {
        hcl: "limits {\n  rpc_handshake_timeout = \"200ms\"\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let c = cc;
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let f = followers(&c, l)[0];
        c.crash(l);
        support::wait_until("the leader to crash", || c.server(l).is_none()).await?;
        let archive = archive();
        // ruling: M4c-Q118: unsu text after Consul's prefix (rpc.md §9.4). The second
        // operation also shows that the first freed the follower's slot.
        for (op, sent) in [(SAVE, None), (RESTORE, Some(&archive[..]))] {
            assert_eq!(c.server(f).unwrap().leader_addr(), Some(addr(l)));
            let header = snapshot_header(op, false, DC);
            let (reply, rest, end) = snapshot_raw(&addr(f), &header, sent, true).await?;
            assert!(
                reply.error.starts_with("rpc error making call: "),
                "{}",
                reply.error
            );
            assert_eq!((reply.index, reply.known_leader), (0, false));
            assert_eq!(rest, [] as [u8; 0]);
            end?;
        }
        Ok(())
    });
    c.run(&mut sim);
}

// req: WIRE-004, SNAP-001, ARC-6
#[test]
fn follower_save_drops_bytes_after_the_header() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let f = followers(&c, l)[0];
        let header = snapshot_header(SAVE, false, DC);
        // ruling: M4c-Q118: up to 4 MiB after a save header is dropped.
        let (reply, archive) = snapshot_call(&addr(f), &header, Some(&[7; 1024]), true).await?;
        assert_eq!(reply.error, "");
        kiyome_snapshot::read_archive(&archive[..])?;
        // More closes without a reply.
        let junk = vec![7; (4 << 20) + 1];
        let mut s = snapshot_open(&addr(f), &header, Some(&junk)).await?;
        s.shutdown().await?;
        let (bytes, _) = read_all(&mut s).await;
        assert_eq!(bytes, [] as [u8; 0]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn relay_whose_upload_fails_answers_the_forwarded_error() {
    let mut sim = sim(120);
    let opts = Opts {
        hcl: "limits {\n  rpc_client_timeout = \"2s\"\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let f = followers(&c, l)[0];
        let big = archive_with(60, &[("big".into(), random(4, 3 << 20))]);
        let header = snapshot_header(RESTORE, false, DC);
        let mut s = snapshot_open(&addr(f), &header, Some(&big)).await?;
        s.shutdown().await?;
        // The leader goes out of the follower's reach while the archive is uploaded: the
        // upload's write times out and no reply comes.
        tokio::time::sleep(Duration::from_millis(5)).await;
        support::isolate(l, &[f]);
        let cut = Instant::now();
        let (bytes, end) = read_all(&mut s).await;
        end?;
        // Final review M3: the write's timeout, then at most one more for a reply, not the
        // relay's wait for the leader's apply (two parts of `rpc_hold_timeout` 7 s, plus 2 s).
        let took = cut.elapsed();
        assert!(took <= Duration::from_secs(5), "{took:?}");
        let (reply, rest) = snapshot_reply(&bytes).await?;
        // ruling: M4c-Q118: unsu text after Consul's prefix (rpc.md §9.4).
        refused(
            &reply,
            "rpc error making call: the peer read nothing within the timeout",
        );
        assert_eq!(rest, [] as [u8; 0]);
        Ok(())
    });
    sim.run().unwrap();
}

/// The names in `dir`, and how many files of it that have no name are still open.
fn files(dir: &Path) -> (Vec<String>, usize) {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    let unnamed = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.unwrap().path()).ok())
        .filter(|to| to.starts_with(dir) && to.to_string_lossy().ends_with(" (deleted)"));
    (names, unnamed.count())
}

// req: WIRE-004, SNAP-001, ARC-6
#[test]
fn user_save_leaves_no_file() {
    // ruling: M4d-Q101.
    let mut sim = sim(120);
    let opts = Opts {
        hcl: "limits {\n  rpc_client_timeout = \"5s\"\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        // More than the network holds for a client that does not read.
        for i in 0..4 {
            c.propose(&[1], kv_set(&format!("pad{i}"), random(i, 512 << 10)))
                .await?;
        }
        let dir = c.snapshots(1);
        let (names, _) = files(&dir);
        let clean = (names.clone(), 0);
        let header = snapshot_header(SAVE, false, DC);
        let whole = async || {
            let (reply, archive) = snapshot_call(&addr(1), &header, None, false).await?;
            assert_eq!(reply.error, "");
            assert_eq!(restored(&archive), c.data(1).unwrap());
            support::Result::Ok(())
        };
        whole().await?;
        assert_eq!(files(&dir), clean);

        // The connection of a client that read half.
        let half = async || {
            let mut s = snapshot_open(&addr(1), &header, None).await?;
            s.read_exact(&mut vec![0; 1 << 20]).await?;
            assert_eq!(files(&dir), (names.clone(), 1));
            support::Result::Ok(s)
        };
        // It goes away.
        drop(half().await?);
        within(Duration::from_secs(1), "the file closed", || {
            files(&dir) == clean
        })
        .await?;
        whole().await?;
        // It stops reading.
        let start = Instant::now();
        let stalled = half().await?;
        wait_until("the file closed", || files(&dir) == clean).await?;
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(5), "{took:?}");
        assert!(took <= Duration::from_secs(6), "{took:?}");
        whole().await?;
        drop(stalled);
        // The server stops during the save; and between the file's creation and its unlink.
        let _cut = half().await?;
        c.crash(1);
        wait_until("crash", || c.running().is_empty()).await?;
        std::fs::write(dir.join("user-save.tmp"), b"part")?;
        c.restart(1);
        c.started().await?;
        assert_eq!(files(&dir), clean);
        c.wait_leader(&[1]).await?;
        whole().await?;
        assert_eq!(files(&dir), clean);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-004, SNAP-001, FSM-2
#[test]
fn a_full_disk_fails_only_the_save() {
    // ruling: M4d-Q101. No file can be created in a directory that is gone, also as root.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        c.propose(&[1], kv_set("a", b"1".to_vec())).await?;
        let dir = c.snapshots(1);
        let away = dir.with_extension("away");
        std::fs::rename(&dir, &away)?;
        let header = snapshot_header(SAVE, false, DC);
        let (reply, rest) = snapshot_call(&addr(1), &header, None, false).await?;
        assert!(reply.error.contains("No such file"), "{}", reply.error);
        assert_eq!(rest, [] as [u8; 0]);
        c.propose(&[1], kv_set("b", b"2".to_vec())).await?;
        std::fs::rename(&away, &dir)?;
        let (reply, archive) = snapshot_call(&addr(1), &header, None, false).await?;
        assert_eq!(reply.error, "");
        assert_eq!(restored(&archive), c.data(1).unwrap());
        Ok(())
    });
    sim.run().unwrap();
}
