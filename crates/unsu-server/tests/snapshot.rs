//! The snapshot stream `0x05` (`rpc.md` §6, §9.7, §9.11, §9.17 r; rulings M4c-Q37, Q38, Q93,
//! Q102, Q105), on turmoil clusters.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod support;

use std::io::{self, Cursor, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use kiyome_rpc::{ClientTls, Preamble, TurmoilNet};
use kiyome_snapshot::{Configuration, SnapshotMeta};
use serde::de::DeserializeOwned;
use support::{
    Cluster, Opts, TICK, addr, archive_with, enc, kv_set, members, node_id, random, read_all,
    register, rpc, session_create, sim, snapshot_call, snapshot_header, snapshot_open,
    snapshot_raw, snapshot_reply, tar_gz, wait_until, within,
};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _, ReadBuf};
use tokio::sync::Notify;
use tokio::time::Instant;
use unsu_fsm::Fsm;
use unsu_rpc::Target;
use unsu_server::{Archive, Server};
use unsu_structs::{
    HealthCheck, IndexedDirEntries, IndexedSessions, KeyRequest, QueryMeta, RegisterRequest,
    SessionSpecificRequest, SnapshotRequest, SnapshotResponse,
};

/// "At once": within this of the send.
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

// req: WIRE-004, SNAP-001, ARC-7
#[test]
fn a_backup_of_100_000_checks_restores_under_the_default_limits() {
    // ruling: M5-Q91.
    let mut fsm = Fsm::new();
    for i in 0..100 {
        let check = |j| HealthCheck {
            check_id: format!("check-{j}"),
            name: format!("the check {j}"),
            status: "passing".into(),
            output: "HTTP GET http://192.0.2.1:8080/health: 200 OK".into(),
            ..HealthCheck::default()
        };
        let node = RegisterRequest {
            node: format!("node-{i}"),
            address: "192.0.2.1".into(),
            checks: Some((0..1000).map(check).collect()),
            ..RegisterRequest::default()
        };
        // `snapshot.md` §5: type 0 is Register.
        fsm.apply(i + 1, 0, &[&[0][..], &enc(&node)].concat())
            .unwrap();
    }
    let meta = SnapshotMeta::new(1, 100, 0, Configuration::default(), 0);
    let archive = fsm.save(Vec::new(), &meta, 0).unwrap();
    // Simulated time runs while the server decodes in real time.
    let mut sim = sim(7200);
    let opts = Opts {
        hcl: "limits {\n  rpc_client_timeout = \"1h\"\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let header = snapshot_header(RESTORE, false, DC);
        let (reply, _) = snapshot_call(&addr(1), &header, Some(&archive), true).await?;
        refused(&reply, "");
        assert_eq!(c.data(1).unwrap(), **fsm.snapshot());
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
            c.accepted(l).contains(&(follower_ip, 0x56)),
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
        assert!(!c.accepted(l)[before.len()..].contains(&(follower_ip, 0x56)));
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
        // Ruling M4c-Q119: an archive that arrives with its header, in one segment,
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
        let cases: [(Vec<u8>, &str, bool); 9] = [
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
            // http-api.md §7.5, §9.26, ruling: M5-Q80: shorter than a gzip header.
            (
                vec![b'x'; 9],
                "failed to decompress snapshot: unexpected EOF",
                true,
            ),
            (
                vec![b'x'; 10],
                "failed to decompress snapshot: gzip: invalid header",
                true,
            ),
            (
                b"garbage".to_vec(),
                "failed to decompress snapshot: unexpected EOF",
                true,
            ),
            (
                vec![0x1f, 0x8b],
                "failed to decompress snapshot: unexpected EOF",
                true,
            ),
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

/// The rows of the table "Archives that are none" (`http-api.md` §9.26), made of the archive
/// `good`: the body, and Consul's text or why ours differs.
#[allow(clippy::too_many_lines, reason = "one row per text")]
fn archives_that_are_none(good: &[u8]) -> Vec<(String, Vec<u8>, Result<String, &'static str>)> {
    let m = members(good);
    let [(_, meta), (_, state), (_, sums)] = &m[..] else {
        panic!("{} members", m.len());
    };
    let pack =
        |meta: Option<&[u8]>, state: Option<&[u8]>, sums: Option<&[u8]>, x: Option<&[u8]>| {
            let named = [
                ("meta.json", meta),
                ("state.bin", state),
                ("SHA256SUMS", sums),
                ("x", x),
            ];
            let there: Vec<_> = named
                .into_iter()
                .filter_map(|(name, data)| Some((name, b'0', data?)))
                .collect();
            tar_gz(&there)
        };
    let flip = |bytes: &[u8], at: usize| {
        let mut bytes = bytes.to_vec();
        bytes[at] ^= 0xff;
        bytes
    };
    // Two lines of a hash each; the digit stays one.
    let wrong = |line: usize| {
        let mut sums = sums.clone();
        let at = line * sums.iter().position(|&b| b == b'\n').unwrap() + line;
        sums[at] = if sums[at] == b'0' { b'1' } else { b'0' };
        sums
    };
    let line = |line: usize| sums.split_inclusive(|&b| b == b'\n').nth(line).unwrap();
    let (meta, state) = (Some(&meta[..]), Some(&state[..]));
    let all = Some(&sums[..]);
    let end = good.len();

    let gunzip = |text: &str| Ok(format!("failed to decompress snapshot: {text}"));
    let file = |text: &str| Ok(format!("failed to read snapshot file: {text}"));
    let read = |text: &str| file(&format!("failed reading snapshot: {text}"));
    let sum = |text: &str| file(&format!("failed checking integrity of snapshot: {text}"));
    let bare = |text: &str| Ok(text.to_owned());
    let hash = "hash check failed for";
    let missing = "file missing for";
    let either = "both files are at fault, and Consul names one or the other";
    let unpacked = "in Consul too it depends on what the byte unpacks to";

    let mut rows = vec![
        ("empty", Vec::new(), gunzip("EOF")),
        ("1f 8b", vec![0x1f, 0x8b], gunzip("unexpected EOF")),
        ("cut after 10", good[..10].to_vec(), read("unexpected EOF")),
        (
            "cut after 100",
            good[..100].to_vec(),
            read("unexpected EOF"),
        ),
        ("gzip of 100 x", gzip(&[b'x'; 100]), read("unexpected EOF")),
        (
            "cut in the middle",
            good[..end / 2].to_vec(),
            file("failed to read or write snapshot data: unexpected EOF"),
        ),
        (
            "without its last byte",
            good[..end - 1].to_vec(),
            bare("unexpected EOF"),
        ),
        (
            "without its last 8",
            good[..end - 8].to_vec(),
            bare("unexpected EOF"),
        ),
        (
            "wrong CRC",
            flip(good, end - 8),
            bare("gzip: invalid checksum"),
        ),
        (
            "gzip of 1024 x",
            gzip(&[b'x'; 1024]),
            read("archive/tar: invalid tar header"),
        ),
        (
            "wrong sum of state.bin",
            pack(meta, state, Some(&wrong(1)), None),
            sum(&format!("{hash} \"state.bin\"")),
        ),
        (
            "wrong sum of meta.json",
            pack(meta, state, Some(&wrong(0)), None),
            sum(&format!("{hash} \"meta.json\"")),
        ),
        (
            "changed byte in state.bin",
            pack(meta, Some(&flip(state.unwrap(), 5000)), all, None),
            sum(&format!("{hash} \"state.bin\"")),
        ),
        (
            "changed byte in meta.json",
            pack(Some(&flip(meta.unwrap(), 100)), state, all, None),
            sum(&format!("{hash} \"meta.json\"")),
        ),
        (
            "without state.bin",
            pack(meta, None, all, None),
            sum(&format!("{hash} \"state.bin\"")),
        ),
        (
            "without meta.json",
            pack(None, state, all, None),
            sum(&format!("{hash} \"meta.json\"")),
        ),
        (
            "without the line of state.bin",
            pack(meta, state, Some(line(0)), None),
            sum(&format!("{missing} \"state.bin\"")),
        ),
        (
            "without the line of meta.json",
            pack(meta, state, Some(line(1)), None),
            sum(&format!("{missing} \"meta.json\"")),
        ),
        (
            "one more file",
            pack(meta, state, all, Some(b"x")),
            file("unexpected file \"x\" in snapshot"),
        ),
        (
            "and one more byte",
            [good, b"x"].concat(),
            bare("unexpected EOF"),
        ),
        (
            "and 100 more x",
            [good, &[b'x'; 100]].concat(),
            bare("gzip: invalid header"),
        ),
        (
            "twice",
            [good, good].concat(),
            Err(
                "our reader stops at the end of the first gzip stream, so it does not know the \
                 size of the second tar",
            ),
        ),
        (
            "without SHA256SUMS",
            pack(meta, state, None, None),
            Err(either),
        ),
        ("gzip of nothing", gzip(b""), Err(either)),
        (
            "changed byte in the middle",
            flip(good, end / 2),
            Err(unpacked),
        ),
    ]
    .into_iter()
    .map(|(row, body, text)| (row.to_owned(), body, text))
    .collect::<Vec<_>>();
    for n in [1, 9, 10, 11, 100, 1000] {
        let text = if n < 10 {
            "unexpected EOF"
        } else {
            "gzip: invalid header"
        };
        for byte in [b'x', 0] {
            rows.push((format!("{n} bytes {byte:#x}"), vec![byte; n], gunzip(text)));
        }
    }
    rows
}

// req: WIRE-004, SNAP-001
#[test]
fn archives_that_are_none_are_refused_with_consuls_texts() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let f = followers(&c, l)[0];
        let (leader, follower) = (c.server(l).unwrap(), c.server(f).unwrap());
        let path = "/../../fixtures/wire/rpc/consul-2.1.1-phase1/snapshot.snap";
        let good = std::fs::read(format!("{}{path}", env!("CARGO_MANIFEST_DIR")))?;
        // Rebuilt, it is restored, so each refusal is of what the row changes.
        let m = members(&good);
        let m: Vec<_> = m.iter().map(|(n, d)| (n.as_str(), b'0', &d[..])).collect();
        restore(&leader, Cursor::new(tar_gz(&m))).await?;
        let (index, data) = (last_log_index(&leader), c.data(l));
        let header = snapshot_header(RESTORE, false, DC);
        let mut wrong = Vec::new();
        for (row, body, text) in archives_that_are_none(&good) {
            let (reply, _) = snapshot_call(&addr(l), &header, Some(&body), true).await?;
            let relayed = restore(&follower, Cursor::new(body)).await;
            assert_eq!(relayed, Err(reply.error.clone()), "{row}");
            match text {
                Ok(text) if text != reply.error => {
                    wrong.push(format!("{row}: {}\n  not {text}", reply.error));
                }
                Ok(_) => {}
                Err(why) => {
                    assert_ne!(reply.error, "", "{row}");
                    println!("{row}: {} ({why})", reply.error);
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        assert_eq!((last_log_index(&leader), c.data(l)), (index, data));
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
        // The write's timeout, then at most one more for a reply, not the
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
    (names, unnamed(dir).len())
}

/// The open files of `dir` that have no name, by their path in `/proc`.
fn unnamed(dir: &Path) -> Vec<PathBuf> {
    let fds = std::fs::read_dir("/proc/self/fd").unwrap();
    fds.map(|fd| fd.unwrap().path())
        .filter(|fd| {
            std::fs::read_link(fd)
                .is_ok_and(|to| to.starts_with(dir) && to.to_string_lossy().ends_with(" (deleted)"))
        })
        .collect()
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

/// A request in the process, with the other `op` than the call it is for, which sets its own.
fn request(allow_stale: bool, datacenter: &str, op: i64) -> SnapshotRequest {
    SnapshotRequest {
        allow_stale,
        datacenter: datacenter.into(),
        op: 1 - op,
        token: String::new(),
    }
}

/// A save of `s` in the process, whole.
async fn save(s: &Server, allow_stale: bool) -> support::Result<(SnapshotResponse, Vec<u8>)> {
    let (reply, mut archive) = s.save_snapshot(request(allow_stale, DC, SAVE)).await?;
    let mut bytes = Vec::new();
    archive.read_to_end(&mut bytes).await?;
    Ok((reply, bytes))
}

async fn restore(
    s: &Server,
    archive: impl AsyncRead + Send + Unpin + 'static,
) -> Result<(), String> {
    s.restore_snapshot(request(false, DC, RESTORE), archive)
        .await
}

/// Writes 2 MiB, more than the network and the server hold for a reader that waits.
async fn fill(c: &Cluster) -> support::Result {
    for i in 0..4 {
        c.propose(&c.all(), kv_set(&format!("pad{i}"), random(i, 512 << 10)))
            .await?;
    }
    c.converged(&c.all()).await?;
    Ok(())
}

// req: WIRE-004, SNAP-001
#[test]
fn save_in_the_process() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("pad", random(5, 256 << 10)))
            .await?;
        c.converged(&c.all()).await?;
        let f = followers(&c, l)[0];
        let index = c.server(l).unwrap().reader().snapshot().index();
        let header = snapshot_header(SAVE, false, DC);
        let (_, over_0x05) = snapshot_call(&addr(l), &header, None, false).await?;
        // ruling: M5-Q78: nothing changes on 0x05, on a follower either.
        let (reply, relayed) = snapshot_call(&addr(f), &header, None, true).await?;
        assert_eq!((reply.index, reply.last_contact), (index, 0));
        assert_eq!(relayed, over_0x05);
        for i in [l, f] {
            let (reply, archive) = save(&c.server(i).unwrap(), false).await?;
            // rpc.md §9.11: a follower's reply is the leader's.
            assert_eq!(reply.error, "");
            assert_eq!((reply.known_leader, reply.last_contact), (true, 0), "s{i}");
            assert_eq!(reply.index, index);
            assert_eq!(
                kiyome_snapshot::read_archive(&archive[..])?.meta.index,
                index
            );
            assert_eq!(archive, over_0x05, "s{i}");
        }
        // rpc.md §9.11: the follower's own state, without the leader.
        let before = c.accepted(l).len();
        let (reply, archive) = save(&c.server(f).unwrap(), true).await?;
        assert!(reply.known_leader && reply.last_contact > 0, "{reply:?}");
        assert_eq!(restored(&archive), c.data(f).unwrap());
        assert!(c.accepted(l)[before..].iter().all(|(_, b)| *b != 0x56));
        // A server takes it back, so it passes `check_user`.
        restore(&c.server(l).unwrap(), Cursor::new(archive)).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn restore_in_the_process() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        for (n, i) in [l, followers(&c, l)[0]].into_iter().enumerate() {
            let archive = archive_with(50, &[(format!("k{n}"), random(6, 256 << 10))]);
            restore(&c.server(i).unwrap(), Cursor::new(archive.clone())).await?;
            assert_eq!(**c.converged(&c.all()).await?, restored(&archive), "s{i}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Ends the file of the save that host `l` sends after `len` bytes, so it stops and closes the
/// connection.
fn cut_save(c: &Cluster, l: usize, len: u64) {
    let files = unnamed(&c.snapshots(l));
    assert_eq!(files.len(), 1);
    let file = std::fs::File::options().write(true).open(&files[0]);
    file.unwrap().set_len(len).unwrap();
}

/// Reads `archive` on: an error, and never an end. The bytes before it.
async fn broken_off(archive: &mut Archive) -> usize {
    let mut rest = Vec::new();
    let e = archive.read_to_end(&mut rest).await.unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof, "{e}");
    let again = archive.read(&mut [0; 1]).await.unwrap_err();
    assert_eq!(again.kind(), io::ErrorKind::UnexpectedEof, "{again}");
    rest.len()
}

// req: WIRE-004, SNAP-001, SNAP-002
#[test]
fn a_cut_save_is_an_error() {
    // rulings: M5-Q77, Q78.
    const HALF: usize = 1 << 20;
    let mut sim = sim(200);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        fill(&c).await?;
        let f = c.server(followers(&c, l)[0]).unwrap();
        let whole = save(&f, false).await?.1;
        assert!(whole.len() > 2 * HALF);
        let halve = || cut_save(&c, l, HALF as u64);

        // What the leader sends another server: the length between the reply and the archive.
        let relayed = async || {
            let mut s = turmoil::net::TcpStream::connect(addr(l)).await?;
            let to = Target {
                group: [0; 16],
                node: node_id(l, 3),
            };
            let header = snapshot_header(SAVE, false, DC);
            s.write_all(&[&[0x56][..], &to.to_bytes(), &header].concat())
                .await?;
            s.shutdown().await?;
            support::Result::Ok(s)
        };
        let (bytes, end) = read_all(&mut relayed().await?).await;
        end?;
        let (_, rest) = snapshot_reply(&bytes).await?;
        let (len, archive) = rest.split_at(8);
        assert_eq!(u64::from_be_bytes(len.try_into()?), whole.len() as u64);
        assert_eq!(archive, whole);
        // One that is cut has the same clean end: only the length tells.
        let mut s = relayed().await?;
        let mut head = vec![0; bytes.len() - archive.len()];
        s.read_exact(&mut head).await?;
        halve();
        let (cut, end) = read_all(&mut s).await;
        end?;
        assert_eq!(
            (head, cut),
            (
                bytes[..bytes.len() - whole.len()].into(),
                whole[..HALF].into()
            )
        );

        let start = Instant::now();
        let (_, mut archive) = f.save_snapshot(request(false, DC, SAVE)).await?;
        halve();
        assert_eq!(broken_off(&mut archive).await, HALF);
        assert!(start.elapsed() < Duration::from_secs(1), "a timeout");
        // The same on the leader itself.
        let server = c.server(l).unwrap();
        let (_, mut archive) = server.save_snapshot(request(false, DC, SAVE)).await?;
        halve();
        assert_eq!(broken_off(&mut archive).await, HALF);
        assert_eq!(save(&f, false).await?.1, whole);

        // The leader stops.
        let (_, mut archive) = f.save_snapshot(request(false, DC, SAVE)).await?;
        archive.read_exact(&mut vec![0; HALF]).await?;
        c.crash(l);
        assert!(broken_off(&mut archive).await < HALF);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-004, WIRE-006, SNAP-001
#[test]
fn a_cut_save_over_tls_has_no_clean_end() {
    // ruling: M5-Q78: on 0x05 through a follower, without `close_notify`.
    let pki = support::Pki::new();
    let opts = Opts {
        hcl: pki.hcl("verify_incoming = true"),
        ..Opts::default()
    };
    let client = pki.client("client.dc1.consul");
    let mut sim = sim(200);
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        // Far more than the servers and the network hold.
        for i in 0..12 {
            c.propose(&c.all(), kv_set(&format!("pad{i}"), random(i, 512 << 10)))
                .await?;
        }
        let preamble = Preamble {
            tls: Some(ClientTls {
                byte: Some(0x03),
                config: client,
                server_name: "server.dc1.consul".try_into()?,
            }),
            byte: 0x05,
        };
        let f = addr(followers(&c, l)[0]);
        for cut in [false, true] {
            let mut s = kiyome_rpc::dial(&TurmoilNet, &f, &preamble, AT_ONCE * 100).await?;
            s.write_all(&snapshot_header(SAVE, false, DC)).await?;
            s.shutdown().await?;
            let mut bytes = vec![0; 1 << 10];
            s.read_exact(&mut bytes).await?;
            if cut {
                cut_save(&c, l, 1 << 20);
            }
            let end = s.read_to_end(&mut bytes).await.map_err(|e| e.kind());
            let archive = snapshot_reply(&bytes).await?.1;
            if cut {
                assert_eq!(end, Err(io::ErrorKind::UnexpectedEof));
                assert!(archive.len() < 3 << 20, "{}", archive.len());
            } else {
                end.unwrap();
                kiyome_snapshot::read_archive(&archive[..])?;
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001, SNAP-002
#[test]
fn a_relayed_restore_needs_its_announced_length() {
    // ruling: M5-Q78, the other way round: an upload that dies has the clean end of a whole one.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("old", b"1".to_vec())).await?;
        let old = c.converged(&c.all()).await?;
        let archive = archive();
        let relayed = async |len: usize| {
            let to = Target {
                group: [0; 16],
                node: node_id(l, 3),
            };
            let header = snapshot_header(RESTORE, false, DC);
            let len = (len as u64).to_be_bytes();
            let mut s = turmoil::net::TcpStream::connect(addr(l)).await?;
            s.write_all(&[&[0x56][..], &to.to_bytes(), &header, &len, &archive].concat())
                .await?;
            s.shutdown().await?;
            let (bytes, end) = read_all(&mut s).await;
            end?;
            support::Result::Ok(snapshot_reply(&bytes).await?.0)
        };
        let before = last_log_index(&c.server(l).unwrap());
        // Junk was to follow the archive; then more came than was announced.
        for len in [archive.len() + 4, archive.len() - 1] {
            refused(
                &relayed(len).await?,
                "the archive does not have the length it was announced with",
            );
        }
        assert_eq!(last_log_index(&c.server(l).unwrap()), before);
        assert_eq!(**c.converged(&c.all()).await?, **old);
        refused(&relayed(archive.len()).await?, "");
        assert_eq!(**c.converged(&c.all()).await?, restored(&archive));
        Ok(())
    });
    sim.run().unwrap();
}

/// A stream that fails: the end of an HTTP body that was cut.
struct Broken;

impl AsyncRead for Broken {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::other("the body was cut")))
    }
}

// req: WIRE-004, SNAP-001, SNAP-002
#[test]
fn a_cut_restore_restores_nothing() {
    // ruling: M5-Q77.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("old", b"1".to_vec())).await?;
        let old = c.converged(&c.all()).await?;
        for i in [l, followers(&c, l)[0]] {
            let s = c.server(i).unwrap();
            let before = last_log_index(&c.server(l).unwrap());
            let cut = tokio::io::AsyncReadExt::chain(Cursor::new(archive()), Broken);
            assert_eq!(restore(&s, cut).await, Err("the body was cut".into()));
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(last_log_index(&c.server(l).unwrap()), before);
            assert_eq!(**c.converged(&c.all()).await?, **old);
        }
        // The slots are free.
        restore(&c.server(l).unwrap(), Cursor::new(archive())).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001, ARC-6
#[test]
fn one_at_a_time() {
    // ruling: M4c-Q102.
    const SAVES: &str = "a snapshot save is already running";
    const RESTORES: &str = "a snapshot restore is already running";
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        fill(&c).await?;
        let archive = archive();
        for i in [l, followers(&c, l)[0]] {
            let s = c.server(i).unwrap();
            let busy = async || {
                let start = Instant::now();
                let e = s.save_snapshot(request(false, DC, SAVE)).await.err();
                assert_eq!(e.as_deref(), Some(SAVES), "s{i}");
                let e = restore(&s, Cursor::new(archive.clone())).await;
                assert_eq!(e, Err(RESTORES.into()), "s{i}");
                assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
            };
            let (_, mut first) = s.save_snapshot(request(false, DC, SAVE)).await?;
            first.read_exact(&mut [0; 1]).await?;
            busy().await;
            drop(first);
            tokio::time::sleep(Duration::from_secs(1)).await;
            // That of the leader too, which a save through a follower holds.
            for i in [i, l] {
                save(&c.server(i).unwrap(), false).await?;
            }

            // A restore whose archive is still to come.
            let begin = async || {
                let (mut to, from) = tokio::io::duplex(1 << 20);
                to.write_all(&archive[..1000]).await?;
                let s = s.clone();
                let first = tokio::spawn(async move { restore(&s, from).await });
                tokio::time::sleep(Duration::from_millis(100)).await;
                support::Result::Ok((to, first))
            };
            let (to, first) = begin().await?;
            busy().await;
            first.abort();
            assert!(first.await.unwrap_err().is_cancelled());
            drop(to);
            let (mut to, first) = begin().await?;
            busy().await;
            to.write_all(&archive[1000..]).await?;
            drop(to);
            first.await??;
            fill(&c).await?;
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Tells when the reader of `archive` has seen its end.
struct Told(Cursor<Vec<u8>>, Arc<Notify>);

impl AsyncRead for Told {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.0.position() == self.0.get_ref().len() as u64 {
            self.1.notify_one();
        }
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

// req: WIRE-004, SNAP-001
#[test]
fn a_restore_outlives_its_caller() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        for (n, i) in [l, followers(&c, l)[0]].into_iter().enumerate() {
            let archive = archive_with(50, &[(format!("k{n}"), random(7, 256 << 10))]);
            let new = restored(&archive);
            let s = c.server(i).unwrap();
            let ended = Arc::new(Notify::new());
            let told = Told(Cursor::new(archive), Arc::clone(&ended));
            {
                let call = restore(&s, told);
                tokio::select! {
                    biased;
                    done = call => panic!("s{i}: {done:?} before the caller went away"),
                    () = ended.notified() => {}
                }
            }
            assert_ne!(c.data(l).unwrap(), new);
            wait_until("the restore", || {
                c.all().iter().all(|j| c.data(*j).unwrap() == new)
            })
            .await?;
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// A stale save of the last of three servers, which had led or had followed.
fn stale_save_without_a_leader(led: bool) {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("a", b"1".to_vec())).await?;
        c.converged(&c.all()).await?;
        let f = followers(&c, l);
        let (s, killed) = if led { (l, f[0]) } else { (f[0], l) };
        c.crash(killed);
        c.crash(f[1]);
        let server = c.server(s).unwrap();
        // On the test's clock, for the calls in the process.
        wait_until("the survivor to lose its leader", || {
            server.leader_addr().is_none()
        })
        .await?;
        let read = async || {
            let list = enc(&KeyRequest {
                allow_stale: true,
                ..KeyRequest::default()
            });
            let body = rpc(&addr(s), "KVS.List", &list).await?;
            support::Result::Ok(de::<QueryMeta>(&body))
        };
        // On its own clock, which can be behind.
        let before = loop {
            let read = read().await?;
            if !read.known_leader {
                break read;
            }
            tokio::time::sleep(TICK).await;
        };
        // http-api.md §9.26: an archive, X-Consul-Knownleader false, the age as of other reads.
        let header = snapshot_header(SAVE, true, DC);
        let asked = snapshot_call(&addr(s), &header, None, false).await?;
        let after = read().await?;
        let ages = before.last_contact..=after.last_contact;
        assert!(before.last_contact > 0);
        assert!(ages.contains(&asked.0.last_contact), "{ages:?}");
        // In the process its age is on the test's clock, which is not the server's.
        let saves = [asked, save(&server, true).await?];
        for (reply, archive) in saves {
            assert_eq!(reply.error, "");
            assert!(!reply.known_leader);
            assert!(reply.last_contact > 0);
            assert_eq!(reply.index, server.reader().snapshot().index());
            assert_eq!(restored(&archive), c.data(s).unwrap());
        }
        // Without it nothing changes.
        let header = snapshot_header(SAVE, false, DC);
        let (reply, rest) = snapshot_call(&addr(s), &header, None, false).await?;
        refused(&reply, "No cluster leader");
        assert_eq!(rest, [] as [u8; 0]);
        let done = server.save_snapshot(request(false, DC, SAVE)).await;
        assert_eq!(done.err().as_deref(), Some("No cluster leader"));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-004, SNAP-001
#[test]
fn stale_save_without_a_leader_on_a_former_leader() {
    stale_save_without_a_leader(true);
}

// req: WIRE-004, SNAP-001
#[test]
fn stale_save_without_a_leader_on_a_former_follower() {
    stale_save_without_a_leader(false);
}

// req: WIRE-004, SNAP-001
#[test]
fn stale_save_without_raft_state_is_refused() {
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        // rpc.md §9.3, §9.11: no archive of nothing, and no hold.
        let start = Instant::now();
        let header = snapshot_header(SAVE, true, DC);
        let (reply, rest) = snapshot_call(&addr(1), &header, None, false).await?;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        refused(&reply, "No cluster leader");
        assert_eq!(rest, [] as [u8; 0]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, SNAP-001
#[test]
fn refusals_in_the_process() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let f = followers(&c, l);
        // The archive is not read.
        let refused = async |i: usize, stale: bool, dc: &str, text: &str| {
            let server = c.server(i).unwrap();
            let start = Instant::now();
            let done = server.restore_snapshot(request(stale, dc, RESTORE), Broken);
            assert_eq!(done.await, Err(text.into()), "s{i}");
            assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        };
        let refused_save = async |i: usize, dc: &str, text: &str| {
            let server = c.server(i).unwrap();
            let start = Instant::now();
            let done = server.save_snapshot(request(false, dc, SAVE)).await;
            assert_eq!(done.err().as_deref(), Some(text), "s{i}");
            assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        };
        for i in [l, f[0]] {
            // rpc.md §9.11, §9.17 r; http-api.md §7.5.
            refused(i, false, "nope", "No path to datacenter").await;
            refused_save(i, "nope", "No path to datacenter").await;
            refused(i, true, DC, "stale not allowed for restore").await;
            let e = restore(&c.server(i).unwrap(), &b"garbage"[..]).await;
            let text = "failed to decompress snapshot: unexpected EOF";
            assert_eq!(e, Err(text.into()), "s{i}");
        }
        c.crash(l);
        c.crash(f[1]);
        wait_until("the survivor to lose its leader", || {
            c.server(f[0]).is_some_and(|s| s.leader_addr().is_none())
        })
        .await?;
        // rpc.md §9.11: at once, no hold.
        refused(f[0], false, DC, "No cluster leader").await;
        refused_save(f[0], DC, "No cluster leader").await;
        Ok(())
    });
    cc.run(&mut sim);
}
