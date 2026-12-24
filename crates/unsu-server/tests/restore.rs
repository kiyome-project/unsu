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
    Cluster, NodeOpts, Opts, addr, archive_with, capture, enc, host, ip_addr, kv_set, random, rpc,
    sim, until, wait_until, within,
};
use unsu_fsm::{Fsm, RestoreLimits, STATE_FULL, saved_size};
use unsu_server::raft::RESTORE_PART;
use unsu_server::{RestoreError, Server};
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, IndexedDirEntries, KVSRequest, KeyRequest, Session, SessionRequest, TxnKVOp, TxnOp,
    TxnRequest,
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
    // rulings M4c-Q51, Q92: the proposer's limits, none at apply.
    let mut sim = sim(300);
    let limited = "limits {\n  restore_max_elements = 10\n}".to_owned();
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
        assert!(
            err.to_string().contains("limits.restore_max_elements"),
            "{err}"
        );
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
fn archive_index_at_2_63_is_refused_before_propose() {
    // ruling: M4c-Q114.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let (before, index) = (last_log_index(&s), s.reader().snapshot().index());
        let err = s
            .restore(archive_with(1 << 63, &[("k".into(), b"v".to_vec())]))
            .await
            .unwrap_err();
        assert!(matches!(err, RestoreError::Refused(_)), "{err}");
        assert_eq!(
            err.to_string(),
            "snapshot index 9223372036854775808 is too large to restore: it must be below 2^63"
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
fn archive_index_below_2_63_is_accepted() {
    // ruling: M4c-Q114, M4c-Q36.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let committed = s
            .restore(archive_with((1 << 63) - 1, &[("k".into(), b"v".to_vec())]))
            .await?;
        assert_eq!(committed.index, 1 << 63);
        let next = s.propose(kv_set("after", b"v".to_vec())).await?;
        assert_eq!(next.index, committed.index + 1);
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
    let after = bound - archive_with(5, &[]).len();
    refused_before_propose(
        hcl,
        archive,
        format!("snapshot archive has {after} bytes after its gzip stream"),
    );
}

// req: RFT-003, ARC-6
#[test]
fn archive_with_trailing_bytes_is_refused_before_propose() {
    // ruling: M4c-Q115; rpc.md §9.17 r: a tar padded with zero blocks after its end.
    use std::io::{Read as _, Write as _};
    let good = archive_with(5, &[("k".into(), b"v".to_vec())]);
    let mut junk = good.clone();
    junk.extend_from_slice(b"junk");
    refused_before_propose(
        "",
        junk,
        "snapshot archive has 4 bytes after its gzip stream".into(),
    );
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

/// The members of `archive`'s tar, by name and data.
fn members(archive: &[u8]) -> Vec<(String, Vec<u8>)> {
    use std::io::Read as _;
    let mut tar = Vec::new();
    flate2::read::GzDecoder::new(archive)
        .read_to_end(&mut tar)
        .unwrap();
    let mut out = Vec::new();
    let mut at = 0;
    while tar[at..at + 512].iter().any(|&b| b != 0) {
        let h = &tar[at..at + 512];
        let name = String::from_utf8(h[..100].split(|&b| b == 0).next().unwrap().to_vec()).unwrap();
        let size = usize::from_str_radix(
            std::str::from_utf8(&h[124..135])
                .unwrap()
                .trim_matches(['\0', ' ']),
            8,
        )
        .unwrap();
        out.push((name, tar[at + 512..at + 512 + size].to_vec()));
        at += 512 + size.next_multiple_of(512);
    }
    out
}

/// A gzip of a tar of `entries` (name, tar type, data), with its two end blocks.
fn tar_gz(entries: &[(&str, u8, &[u8])]) -> Vec<u8> {
    use std::io::Write as _;
    let mut tar = Vec::new();
    for (name, kind, data) in entries {
        let mut h = [0_u8; 512];
        h[..name.len()].copy_from_slice(name.as_bytes());
        h[100..108].copy_from_slice(b"0000600\0");
        h[108..116].copy_from_slice(b"0000000\0");
        h[116..124].copy_from_slice(b"0000000\0");
        h[124..136].copy_from_slice(format!("{:011o}\0", data.len()).as_bytes());
        h[136..148].copy_from_slice(b"00000000000\0");
        h[148..156].copy_from_slice(b"        ");
        h[156] = *kind;
        h[257..263].copy_from_slice(b"ustar\0");
        h[263..265].copy_from_slice(b"00");
        let sum: u32 = h.iter().map(|&b| u32::from(b)).sum();
        h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        tar.extend_from_slice(&h);
        tar.extend_from_slice(data);
        tar.resize(tar.len().next_multiple_of(512), 0);
    }
    tar.resize(tar.len() + 1024, 0);
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&tar).unwrap();
    gz.finish().unwrap()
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
    assert_eq!(
        restored_or_refused(pax).unwrap_err(),
        "snapshot archive: expected the regular file state.bin, found \"PaxHeaders/state.bin\" of tar type 'x'"
    );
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
            max_elements: 1 << 20,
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
