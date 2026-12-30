//! User restores through the Raft log in parts (rulings M4c-Q36, Q91, Q92, Q102, Q104), on
//! turmoil clusters.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod support;

use kiyome_rpc::EMPTY_MAP;
use kiyome_snapshot::{StateBin, write_archive};
use serde::de::DeserializeOwned;
use support::{
    Cluster, NodeOpts, Opts, addr, archive_with, capture, enc, host, ip_addr, kv_set, members,
    random, rpc, sim, tar_gz, until, wait_until, within,
};
use tokio::io::AsyncReadExt as _;
use unsu_fsm::{Fsm, RestoreLimits, STATE_FULL, saved_size};
use unsu_server::raft::RESTORE_PART;
use unsu_server::{RestoreError, Server};
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, IndexedDirEntries, KVSRequest, KeyRequest, Session, SessionRequest, SnapshotRequest,
    TxnKVOp, TxnOp, TxnRequest,
};

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

fn last_log_index(s: &Server) -> u64 {
    s.metrics().borrow().last_log_index.unwrap_or(0)
}

/// An archive of incompressible values above `2 × RESTORE_PART`, so 3 parts.
fn big_archive() -> Vec<u8> {
    let kv: Vec<_> = (0..5)
        .map(|i| (format!("k{i}"), random(i, RESTORE_PART / 2)))
        .collect();
    let archive = archive_with(10, &kv);
    assert!(archive.len() > 2 * RESTORE_PART);
    archive
}

/// `n` small entries, the last at `Index` 200.
fn entries(n: usize) -> Vec<u8> {
    let kv: Vec<_> = (0..n).map(|i| (format!("e{i}"), b"v".to_vec())).collect();
    archive_with(200, &kv)
}

fn parts(archive: &[u8]) -> u64 {
    archive.len().div_ceil(RESTORE_PART) as u64
}

fn restored(archive: &[u8]) -> unsu_state::Data {
    let mut fsm = Fsm::new();
    fsm.restore(archive).unwrap();
    (**fsm.snapshot()).clone()
}

// req: RFT-003, SNAP-001, FSM-2, ARC-7
#[test]
fn restore_parts_apply_on_every_server() {
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let s = c.server(l).unwrap();
        let archive = big_archive();
        let before = last_log_index(&s);
        s.restore(archive.clone()).await?;
        assert_eq!(last_log_index(&s), before + parts(&archive) + 1);
        let snap = c.converged(&c.all()).await?;
        assert_eq!(**snap, restored(&archive));
        for i in c.all() {
            assert_eq!(c.server(i).unwrap().halted(), None);
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Waits until every log of `ids` is purged up to `index`, which it must be at once: far fewer
/// entries follow than a snapshot waits for.
async fn purged(c: &Cluster, ids: &[usize], index: u64) -> support::Result {
    let purged = |i: usize| c.server(i).unwrap().metrics().borrow().purged;
    within(std::time::Duration::from_secs(20), "the purge", || {
        ids.iter()
            .all(|i| purged(*i).is_some_and(|p| p.index >= index))
    })
    .await
}

// req: RFT-003, SNAP-001
#[test]
fn restores_do_not_stay_in_the_log() {
    // ruling: M5-Q94.
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let archive = archive_with(10, &[("k".into(), random(1, RESTORE_PART / 2))]);
        let size = |i: usize| {
            let log = c.dir(i).join("raft/raft.redb");
            std::fs::metadata(log).unwrap().len()
        };
        let mut sizes = Vec::new();
        for _ in 0..6 {
            let s = c.server(l).unwrap();
            s.restore(archive.clone()).await?;
            let restore = last_log_index(&s);
            purged(&c, &c.all(), restore).await?;
            sizes.push(c.all().into_iter().map(size).collect::<Vec<_>>());
        }
        // The file keeps the pages of the restores before, and uses them again.
        for i in 0..3 {
            let at = |n: usize| sizes[n][i];
            assert!(at(5) <= at(1), "{sizes:?}");
        }
        for i in c.all() {
            c.crash(i);
        }
        wait_until("the crash", || c.running().is_empty()).await?;
        for i in c.all() {
            c.restart(i);
        }
        c.started().await?;
        c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("after", b"v".to_vec())).await?;
        let snap = c.converged(&c.all()).await?;
        assert_eq!(snap.kv_entries().count(), 2);
        for i in c.all() {
            assert_eq!(*c.server(i).unwrap().restores().borrow(), 0, "s{i}");
        }
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-002, RFT-003, SNAP-001
#[test]
fn a_follower_that_missed_a_restore_gets_the_snapshot() {
    // ruling: M5-Q94.
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let away = c.all().into_iter().find(|i| *i != l).unwrap();
        let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != away).collect();
        c.crash(away);
        wait_until("the crash", || !c.running().contains(&away)).await?;
        let (s, archive) = (c.server(l).unwrap(), big_archive());
        s.restore(archive.clone()).await?;
        purged(&c, &rest, last_log_index(&s)).await?;
        c.propose(&rest, kv_set("after", b"v".to_vec())).await?;
        c.restart(away);
        c.started().await?;
        let snap = c.converged(&c.all()).await?;
        assert_eq!(snap.kv_entries().count(), 6);
        let s = c.server(away).unwrap();
        assert!(s.metrics().borrow().snapshot.is_some());
        assert_eq!(*s.restores().borrow(), 0);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-003, FSM-2, SNAP-001
#[test]
fn a_restore_whose_snapshot_fails_stays_in_the_log() {
    // ruling: M5-Q94: one attempt, not a loop; the next restore tries again.
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        // The file of each build is a link to nowhere, so none can write. One that failed removes
        // its link.
        let links: Vec<_> = (1..50)
            .map(|n| c.snapshots(1).join(format!("{n:020}.snap.tmp")))
            .collect();
        for link in &links {
            std::os::unix::fs::symlink("missing/file", link)?;
        }
        let failed = || links.iter().filter(|l| !l.is_symlink()).count();
        let archive = entries(3);
        s.restore(archive.clone()).await?;
        wait_until("the failed build", || failed() == 1).await?;
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        assert_eq!(failed(), 1);
        assert_eq!(s.metrics().borrow().purged, None);
        assert_eq!(s.halted(), None);
        // Neither does a build that failed, or fails, hold up the next restore.
        let start = tokio::time::Instant::now();
        for _ in 0..3 {
            s.restore(archive.clone()).await?;
        }
        assert!(start.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(s.metrics().borrow().purged, None);
        for link in &links {
            let _ = std::fs::remove_file(link);
        }
        s.restore(archive).await?;
        purged(&c, &[1], last_log_index(&s)).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-003, SNAP-001
#[test]
fn restore_lifts_the_index_above_the_archive() {
    // rpc.md §9.10, ruling M4c-Q36.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let archive = archive_with(319, &[("k".into(), b"v".to_vec())]);
        let committed = s.restore(archive).await?;
        assert!(committed.index >= 320, "{}", committed.index);
        let list = KeyRequest {
            key: String::new(),
            ..KeyRequest::default()
        };
        let listed: IndexedDirEntries = de(&rpc(&addr(1), "KVS.List", &enc(&list)).await?);
        assert_eq!(listed.index, 319);
        let set = enc(&KVSRequest {
            op: "set".into(),
            dir_ent: DirEntry {
                key: "next".into(),
                value: Some(Bytes(b"v".to_vec())),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        });
        rpc(&addr(1), "KVS.Apply", &set).await?;
        let get = KeyRequest {
            key: "next".into(),
            ..KeyRequest::default()
        };
        let got: IndexedDirEntries = de(&rpc(&addr(1), "KVS.Get", &enc(&get)).await?);
        assert_eq!(got.entries.unwrap()[0].create_index, committed.index + 1);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-003, FSM-2, ARC-7
#[test]
fn restore_limits_are_checked_before_propose_not_at_apply() {
    // rulings M4c-Q51, Q92, M8-Q18: the proposer's limits, none at apply.
    for key in ["limits.restore_max_elements", "limits.restore_max_bytes"] {
        limit_is_the_proposers(key);
    }
}

fn limit_is_the_proposers(key: &'static str) {
    let mut sim = sim(300);
    let limited = format!("{key} = 10").replace("limits.", "limits {\n  ") + "\n}";
    // Host 1 times out first (config.md §9.7: `raft_multiplier` scales the timeouts), so it
    // leads; the others carry the limit.
    let slow = "  raft_multiplier = 5".to_owned();
    let opts = Opts {
        host_hcl: vec![String::new(), limited.clone(), limited],
        host_performance: vec![String::new(), slow.clone(), slow],
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        assert_eq!(c.wait_leader(&c.all()).await?, 1);
        let archive = entries(100);
        c.server(1).unwrap().restore(archive.clone()).await?;
        let snap = c.converged(&c.all()).await?;
        assert_eq!(**snap, restored(&archive));
        for i in c.all() {
            assert_eq!(c.server(i).unwrap().halted(), None);
        }
        c.crash(1);
        let l = c.wait_leader(&[2, 3]).await?;
        let s = c.server(l).unwrap();
        let before = last_log_index(&s);
        let err = s.restore(archive).await.unwrap_err();
        assert!(matches!(err, RestoreError::Refused(_)), "{err}");
        assert!(err.to_string().contains(key), "{err}");
        assert_eq!(last_log_index(&s), before);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-003, FSM-2, SNAP-001
#[test]
fn restore_with_an_unknown_record_type_is_refused_and_the_server_stays_up() {
    // rpc.md §9.17 r: Consul's leader panics on this archive; unsu refuses it before proposing.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let good = kiyome_snapshot::read_archive(&archive_with(5, &[])[..])?;
        let mut bin = good.state_bin.clone();
        StateBin::write_record(&mut bin, 99, &[0x80]);
        let bad = write_archive(Vec::new(), &good.meta, &bin, 0)?;
        let before = last_log_index(&s);
        let files = support_files(&c);
        let err = s.restore(bad).await.unwrap_err();
        assert!(matches!(err, RestoreError::Refused(_)), "{err}");
        assert!(err.to_string().contains("99"), "{err}");
        assert_eq!(last_log_index(&s), before);
        assert_eq!(support_files(&c), files);
        assert!(!c.snapshots(1).join("staging").exists());
        assert_eq!(s.halted(), None);
        let leader: String = de(&rpc(&addr(1), "Status.Leader", &EMPTY_MAP).await?);
        assert_eq!(leader, addr(1));
        let get = KeyRequest {
            key: "k".into(),
            ..KeyRequest::default()
        };
        rpc(&addr(1), "KVS.Get", &enc(&get)).await?;
        Ok(())
    });
    sim.run().unwrap();
}

/// The files in host 1's snapshot directory.
fn support_files(c: &Cluster) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(c.snapshots(1))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

// req: RFT-003
#[test]
fn second_restore_is_busy() {
    // ruling: M4c-Q102.
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let s = c.server(l).unwrap();
        let first = tokio::spawn({
            let s = s.clone();
            async move { s.restore(big_archive()).await }
        });
        let before = last_log_index(&s);
        support::wait_until("the first restore to propose", || {
            last_log_index(&s) > before || first.is_finished()
        })
        .await?;
        assert!(!first.is_finished());
        let err = s.restore(entries(1)).await.unwrap_err();
        assert!(matches!(err, RestoreError::Busy), "{err}");
        assert_eq!(err.to_string(), "a snapshot restore is already running");
        first.await??;
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-003, FSM-2
#[test]
fn archive_index_above_2_62_is_refused_before_propose() {
    // ruling: M5-Q93.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let (before, index) = (last_log_index(&s), s.reader().snapshot().index());
        let err = s
            .restore(archive_with((1 << 62) + 1, &[("k".into(), b"v".to_vec())]))
            .await
            .unwrap_err();
        assert!(matches!(err, RestoreError::Refused(_)), "{err}");
        assert_eq!(
            err.to_string(),
            "the snapshot's Index 4611686018427387905 is too large to restore: it must be at most 2^62, or the index of this cluster"
        );
        assert_eq!(last_log_index(&s), before);
        assert_eq!(s.reader().snapshot().index(), index);
        let next = s.propose(kv_set("after", b"v".to_vec())).await?;
        assert!(next.index > index);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-003, FSM-2
#[test]
fn archive_index_of_2_62_and_what_follows_it_are_accepted() {
    // ruling: M5-Q93, M4c-Q36: also the cluster's own backups, whose index is higher.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let committed = s
            .restore(archive_with(1 << 62, &[("k".into(), b"v".to_vec())]))
            .await?;
        assert_eq!(committed.index, (1 << 62) + 1);
        let next = s.propose(kv_set("after", b"v".to_vec())).await?;
        assert_eq!(next.index, committed.index + 1);
        let (_, mut saved) = s.save_snapshot(SnapshotRequest::default()).await?;
        let mut backup = Vec::new();
        saved.read_to_end(&mut backup).await?;
        drop(saved);
        s.propose(kv_set("later", b"v".to_vec())).await?;
        let index = s.restore(backup).await?.index;
        let snap = s.reader().snapshot();
        assert_eq!(snap.kv_entries().count(), 2);
        // One above what is there now is no backup of it.
        let above = archive_with(index + 1, &[("k".into(), b"v".to_vec())]);
        let e = s.restore(above).await.unwrap_err();
        assert!(matches!(e, RestoreError::Refused(_)), "{e}");
        assert_eq!(s.halted(), None);
        Ok(())
    });
    sim.run().unwrap();
}

/// Host 1's last log index after `archive` is refused with `text` on a single server with
/// `hcl`.
fn refused_before_propose(hcl: &str, archive: Vec<u8>, text: String) {
    let mut sim = sim(120);
    let opts = Opts {
        hcl: hcl.into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let before = last_log_index(&s);
        let err = s.restore(archive).await.unwrap_err();
        assert!(matches!(err, RestoreError::Refused(_)), "{err}");
        assert_eq!(err.to_string(), text);
        assert_eq!(last_log_index(&s), before);
        assert!(!c.snapshots(1).join("staging").exists());
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-003, ARC-6
#[test]
fn archive_longer_than_its_bound_is_refused_before_propose() {
    // ruling: M4c-Q115: `state.bin` + 2 × 1 MiB + 1 MiB, as `begin_receiving_snapshot`'s bound.
    let bound = 4096 + 3 * (1 << 20);
    let hcl = "limits {\n  restore_max_bytes = 4096\n}";
    let mut archive = archive_with(5, &[]);
    archive.resize(bound + 1, 0);
    refused_before_propose(
        hcl,
        archive.clone(),
        format!(
            "snapshot archive is larger than the limit of {bound} bytes (limits.restore_max_bytes)"
        ),
    );
    // At the bound it is read, and refused for what follows its gzip stream.
    archive.truncate(bound);
    refused_before_propose(hcl, archive, "gzip: invalid header".into());
}

// req: RFT-003, ARC-6
#[test]
fn archive_with_trailing_bytes_is_refused_before_propose() {
    // ruling: M4c-Q115; http-api.md §9.26; rpc.md §9.17 r: a tar padded with zero blocks after its end.
    use std::io::{Read as _, Write as _};
    let good = archive_with(5, &[("k".into(), b"v".to_vec())]);
    let mut junk = good.clone();
    junk.extend_from_slice(b"junk");
    refused_before_propose("", junk, "unexpected EOF".into());
    let mut tar = Vec::new();
    flate2::read::GzDecoder::new(&good[..])
        .read_to_end(&mut tar)
        .unwrap();
    tar.resize(tar.len() + 3072, 0);
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&tar).unwrap();
    refused_before_propose(
        "",
        gz.finish().unwrap(),
        "3072 unread uncompressed bytes remain".into(),
    );
}

/// Host 1 restores `archive`, or refuses it before proposing anything.
fn restored_or_refused(archive: Vec<u8>) -> Result<(), String> {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    let out = std::sync::Arc::new(std::sync::Mutex::new(None));
    let o = out.clone();
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let before = last_log_index(&s);
        let r = s.restore(archive).await;
        if r.is_err() {
            assert_eq!(last_log_index(&s), before);
        }
        *o.lock().unwrap() = Some(r.map(drop).map_err(|e| e.to_string()));
        Ok(())
    });
    sim.run().unwrap();
    out.lock().unwrap().take().unwrap()
}

// req: RFT-003, ARC-6, SNAP-001
#[test]
fn archive_with_pax_or_extra_members_is_refused_before_propose() {
    // ruling: M4c-Q116: exactly the three regular files of snapshot.md §1, in order.
    let m = members(&archive_with(5, &[("k".into(), b"v".to_vec())]));
    let names: Vec<&str> = m.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["meta.json", "state.bin", "SHA256SUMS"]);
    let (meta, state, sums) = (&m[0].1[..], &m[1].1[..], &m[2].1[..]);
    // The rebuilt archive is accepted, so each refusal below is the layout's.
    restored_or_refused(tar_gz(&[
        ("meta.json", b'0', meta),
        ("state.bin", b'0', state),
        ("SHA256SUMS", b'0', sums),
    ]))
    .unwrap();
    let pax = tar_gz(&[
        ("meta.json", b'0', meta),
        ("PaxHeaders/state.bin", b'x', b"18 path=state.bin\n"),
        ("state.bin", b'0', state),
        ("SHA256SUMS", b'0', sums),
    ]);
    // The archive reader of kiyome-crates v0.16.0 refuses it first, with a text of its own.
    let refused = restored_or_refused(pax).unwrap_err();
    assert!(refused.contains("PaxHeaders/state.bin"), "{refused}");
    let reordered = tar_gz(&[
        ("meta.json", b'0', meta),
        ("SHA256SUMS", b'0', sums),
        ("state.bin", b'0', state),
    ]);
    assert_eq!(
        restored_or_refused(reordered).unwrap_err(),
        "snapshot archive: expected the regular file state.bin, found \"SHA256SUMS\" of tar type '0'"
    );
    let extra = tar_gz(&[
        ("meta.json", b'0', meta),
        ("state.bin", b'0', state),
        ("SHA256SUMS", b'0', sums),
        ("extra", b'0', b"x"),
    ]);
    assert!(restored_or_refused(extra).is_err());
}

/// `KVS.Apply` of `op` on `key` through the server at `at`; the error's text when refused.
async fn kvs(at: usize, op: &str, key: &str, len: usize, session: &str) -> Result<bool, String> {
    let req = KVSRequest {
        op: op.into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: Some(Bytes(vec![b'x'; len])),
            session: session.into(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    };
    let reply = rpc(&ip_addr(at), "KVS.Apply", &enc(&req)).await;
    reply.map(|r| de(&r)).map_err(|e| e.to_string())
}

/// Sets keys under `prefix` with values of `len` bytes until one is refused, and returns why.
async fn fill(at: usize, prefix: &str, len: usize) -> String {
    for i in 0..500 {
        if let Err(e) = kvs(at, "set", &format!("{prefix}/{i:04}"), len, "").await {
            return e;
        }
    }
    "no write was refused".into()
}

// req: RFT-003, RFT-004, ARC-6, KV-001, CAT-002
#[test]
fn full_state_keeps_the_cluster_working() {
    // ruling: M4d-Q100.
    const LIMIT: u64 = 48 << 10;
    let logs = capture::Logs::default();
    let mut sim = sim(240);
    let opts = NodeOpts {
        n: 3,
        hcl: "raft_snapshot_threshold = 20\nraft_trailing_logs = 0".into(),
        // s4 is added at 100 s.
        start_after: [0, 0, 0, 100].map(std::time::Duration::from_secs).into(),
        snapshot_limits: Some(RestoreLimits {
            archive: kiyome_snapshot::Limits {
                state_bin: LIMIT / 3 * 4,
                small_member: 1 << 20,
            },
            ..unsu_fsm::STATE_CEILING
        }),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    let captured = logs.clone();
    sim.client("test", async move {
        let secs = std::time::Duration::from_secs;
        let (first, l) = (vec![1, 2, 3], c.wait_leader(&[1, 2, 3]).await?);
        let state = || c.server(l).unwrap().reader().snapshot();
        let bytes = || saved_size(&state(), u64::MAX).unwrap().bytes;
        let member = |i: usize| state().node_checks(&host(i)).any(|c| c.status == "passing");
        wait_until("the members", || first.iter().all(|i| member(*i))).await?;

        let create = SessionRequest {
            op: "create".into(),
            session: Session {
                node: host(l),
                behavior: "delete".into(),
                ttl: "10s".into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        };
        let session: String = de(&rpc(&ip_addr(l), "Session.Apply", &enc(&create)).await?);
        assert_eq!(kvs(l, "lock", "held", 10, &session).await, Ok(true));

        // Filled, over a follower too; the refusal reaches the client as its text.
        let f = if l == 1 { 2 } else { 1 };
        assert!(fill(f, "a", 1000).await.contains(STATE_FULL));
        assert!(fill(l, "b", 10).await.contains(STATE_FULL));
        let set = TxnKVOp {
            verb: "set".into(),
            dir_ent: DirEntry {
                key: "txn".into(),
                value: Some(Bytes(vec![b'x'; 1000])),
                ..DirEntry::default()
            },
        };
        let txn = TxnRequest {
            ops: Some(vec![TxnOp {
                kv: Some(Box::new(set)),
                ..TxnOp::default()
            }]),
            ..TxnRequest::default()
        };
        let refused = rpc(&ip_addr(l), "Txn.Apply", &enc(&txn)).await.unwrap_err();
        assert!(refused.to_string().ends_with(STATE_FULL), "{refused}");
        assert!((LIMIT - 1000..=LIMIT).contains(&bytes()), "{}", bytes());

        // A snapshot is still built, and the log purged: refused writes are entries too.
        let metrics = |i: usize| c.server(i).unwrap().metrics().borrow().clone();
        let last = metrics(l).last_log_index;
        while !first
            .iter()
            .all(|i| metrics(*i).purged.map(|p| p.index) >= last)
        {
            assert!(kvs(l, "set", "more", 1000, "").await.is_err());
        }

        // The session ends, and what it held goes.
        within(secs(40), "the session's end", || {
            state().session(&session).is_none()
        })
        .await?;
        assert!(state().tombstones().any(|t| t.key == "held"));

        // A server leaves.
        let gone = (1..=3).find(|i| *i != l && *i != f).unwrap();
        c.shutdown_node(gone, true).await?;
        wait_until("the leave", || state().node(&host(gone)).is_none()).await?;
        // Another joins at the limit: what the leader writes for it goes over.
        assert!(fill(l, "c", 10).await.contains(STATE_FULL));
        until(secs(99)).await;
        wait_until("s4 in the catalog", || c.server(4).is_some() && member(4)).await?;
        assert!(bytes() > LIMIT, "{}", bytes());
        assert!(kvs(l, "set", "more", 1000, "").await.is_err());
        let left = [l, f, 4];
        c.converged(&left).await?;

        // Deletes pass, and then writes again.
        for prefix in ["a/", "b/", "c/"] {
            kvs(l, "delete-tree", prefix, 0, "").await?;
        }
        kvs(l, "set", "after", 1000, "").await?;
        let snap = c.converged(&left).await?;
        assert!(unsu_state::KvRead::kv_get(&*snap, "after").0.is_some());
        for i in left {
            assert_eq!(c.server(i).unwrap().halted(), None);
        }
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run().unwrap());
    let count = |text| captured.lines().iter().filter(|l| l.contains(text)).count();
    // One line each on the first three, and s4 may replay a refused write; s3 is gone by then.
    let full = count("state size limit reached, refusing writes");
    assert!((3..=4).contains(&full), "{full}");
    let relieved = count("state size is below its limit, accepting writes again");
    assert_eq!(relieved, full - 1);
    assert_eq!(count("failed to reconcile member"), 0);
}
