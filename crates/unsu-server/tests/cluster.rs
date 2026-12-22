//! Three in-process servers on turmoil with `Bootstrap::Members` (spec 08 §2, M4-Q15; RFT-001,
//! RFT-002, RFT-003, WIRE-004, ARC-7).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use kiyome_core::Clock as _;
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair};
use support::{
    Cluster, ELECTION_MIN, Opts, addr, call, enc, heal, isolate, kv_set, raw, sim, wait_until,
};
use unsu_server::ProposeError;
use unsu_server::raft::UNSU_RAFT_FRAME;
use unsu_state::KvRead as _;
use unsu_structs::{DirEntry, KVSRequest, RegisterRequest, Session, SessionRequest};

const SECOND: u64 = 1_000_000_000;

/// The others of `all` but `i`.
fn but(c: &Cluster, i: usize) -> Vec<usize> {
    c.all().into_iter().filter(|j| *j != i).collect()
}

/// The highest-numbered host that does not lead.
fn follower(c: &Cluster, leader: usize) -> usize {
    c.all().into_iter().rev().find(|i| *i != leader).unwrap()
}

/// Task 10's session entries: register `n1`, create session `s1` with `LockDelay` 10 s, lock
/// `k` with it, destroy it.
fn session_entries() -> Vec<Vec<u8>> {
    let session = |op: &str| {
        raw(
            3,
            &enc(&SessionRequest {
                op: op.into(),
                session: Session {
                    id: "s1".into(),
                    node: "n1".into(),
                    lock_delay: 10_000_000_000,
                    ..Session::default()
                },
                ..SessionRequest::default()
            }),
        )
    };
    let register = raw(
        0,
        &enc(&RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.1".into(),
            ..RegisterRequest::default()
        }),
    );
    let lock = raw(
        2,
        &enc(&KVSRequest {
            op: "lock".into(),
            dir_ent: DirEntry {
                key: "k".into(),
                session: "s1".into(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        }),
    );
    vec![register, session("create"), lock, session("destroy")]
}

// req: RFT-001, ARC-7
#[test]
fn followers_apply_the_leaders_time() {
    let mut sim = sim(120);
    let opts = Opts {
        offsets: vec![0, 3, -7],
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let s = c.server(leader).unwrap();
        let other = c.all().into_iter().find(|i| *i != leader).unwrap();
        assert_eq!(
            c.server(other)
                .unwrap()
                .propose(kv_set("k", b"v".to_vec()))
                .await,
            Err(ProposeError::NotLeader {
                leader: Some(addr(leader))
            })
        );
        // M4-Q7: the leader stamps its wall time; its clock does not move.
        let t = u64::try_from(c.clock(leader).now().as_nanosecond())?;
        for e in session_entries() {
            s.propose(e).await?;
        }
        c.converged(&c.all()).await?;
        for i in c.all() {
            let snap = c.server(i).unwrap().reader().snapshot();
            assert!(snap.kv_lock_delayed("k", t + 9 * SECOND), "s{i}");
            assert!(!snap.kv_lock_delayed("k", t + 10 * SECOND), "s{i}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002, RFT-003, WIRE-004
#[test]
fn lagging_follower_catches_up_from_a_consul_format_snapshot() {
    let mut sim = sim(300);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let lag = follower(&c, leader);
        let rest = but(&c, lag);
        isolate(lag, &rest);
        for i in 0..50 {
            c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        let l = c.server(c.leader(&rest).unwrap()).unwrap();
        wait_until("log purge", || l.raft().metrics().borrow().purged.is_some()).await?;
        heal(lag, &rest);
        let data = c.converged(&c.all()).await?;
        assert!(data.kv_get("k49").0.is_some());
        assert!(
            c.server(lag)
                .unwrap()
                .raft()
                .metrics()
                .borrow()
                .snapshot
                .is_some()
        );

        let mut snaps: Vec<_> = std::fs::read_dir(c.snapshots(lag))?
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "snap"))
            .collect();
        snaps.sort();
        let newest = snaps.last().unwrap();
        // snapshot.md §2: a Consul archive whose Configuration lists the voters.
        let archive = kiyome_snapshot::read_archive(std::fs::File::open(newest)?)?;
        assert_eq!(archive.meta.configuration.servers.len(), 3);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-001, WIRE-004
#[test]
fn status_peers_follow_the_raft_configuration_order() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        // ruling: M4c-Q27: ascending node ID; s3 has the lowest.
        let order = vec![addr(3), addr(2), addr(1)];
        for i in c.all() {
            assert_eq!(call::<Vec<String>>(&addr(i), "Status.Peers").await, order);
            assert_eq!(
                call::<String>(&addr(i), "Status.Leader").await,
                addr(leader)
            );
        }
        let rest = but(&c, leader);
        isolate(leader, &rest);
        wait_until("a new leader", || {
            c.leader(&rest).is_some_and(|l| l != leader)
        })
        .await?;
        // rpc.md §9.15: the same on every server, unchanged by the leader change.
        for i in c.all() {
            assert_eq!(call::<Vec<String>>(&addr(i), "Status.Peers").await, order);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-001, RFT-003
#[test]
fn crashed_server_recovers_from_disk() {
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&c.all()).await?;
        for i in 0..20 {
            c.propose(&c.all(), kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        c.crash(2);
        wait_until("crash", || !c.running().contains(&2)).await?;
        let rest = but(&c, 2);
        for i in 20..30 {
            c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        c.restart(2);
        c.started().await?;
        let data = c.converged(&c.all()).await?;
        assert!((0..30).all(|i| data.kv_get(&format!("k{i}")).0.is_some()));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-001
#[test]
fn isolated_leader_cannot_commit() {
    let mut sim = sim(300);
    let timeout = 2 * ELECTION_MIN;
    let opts = Opts {
        propose_timeout: Some(timeout),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let old = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("before", b"v".to_vec())).await?;
        let rest = but(&c, old);
        isolate(old, &rest);
        let start = tokio::time::Instant::now();
        // ruling: M4c-Q30.
        let lost = c
            .server(old)
            .unwrap()
            .propose(kv_set("lost", b"x".to_vec()))
            .await;
        assert_eq!(lost, Err(ProposeError::Timeout));
        assert!(
            start.elapsed() <= timeout + ELECTION_MIN,
            "{:?}",
            start.elapsed()
        );

        wait_until("a new leader", || c.leader(&rest).is_some_and(|l| l != old)).await?;
        for i in 0..5 {
            c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        heal(old, &rest);
        let data = c.converged(&c.all()).await?;
        assert!(data.kv_get("lost").0.is_none());
        assert!(data.kv_get("k4").0.is_some());
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002
#[test]
fn large_writes_replicate_under_the_frame_limit() {
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let lag = follower(&c, leader);
        let rest = but(&c, lag);
        isolate(lag, &rest);
        let value = vec![b'x'; 3 << 20];
        for i in 0..20 {
            c.propose(&rest, kv_set(&format!("k{i}"), value.clone()))
                .await?;
        }
        c.frames(lag).lock().unwrap().clear();
        heal(lag, &rest);
        c.converged(&c.all()).await?;
        // ruling: M4c-Q29: the AppendEntries partial send keeps each frame under the cap.
        let frames = c.frames(lag).lock().unwrap().clone();
        let max = frames.iter().copied().max().unwrap();
        assert!(max <= UNSU_RAFT_FRAME, "{max}");
        let large = frames.iter().filter(|n| **n >= 3 << 20).count();
        assert!(large >= 20, "{large} frames with an entry: {frames:?}");
        Ok(())
    });
    sim.run().unwrap();
}

/// A CA and one certificate for `server.dc1.consul` (rpc.md §8.3) with server and client usage,
/// as PEM files in a temporary directory.
fn pki() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_cert = ca.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca, ca_key);
    let key = KeyPair::generate().unwrap();
    let mut leaf = CertificateParams::new(vec!["server.dc1.consul".to_owned()]).unwrap();
    leaf.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let cert = leaf.signed_by(&key, &issuer).unwrap();
    std::fs::write(dir.path().join("ca.pem"), ca_cert.pem()).unwrap();
    std::fs::write(dir.path().join("cert.pem"), cert.pem()).unwrap();
    std::fs::write(dir.path().join("key.pem"), key.serialize_pem()).unwrap();
    dir
}

// req: RFT-002, WIRE-004
#[test]
fn raft_runs_over_tls_with_verify_server_hostname() {
    // ruling: M4c-Q22: with verify_server_hostname, Raft peers present a certificate for
    // server.<dc>.<domain>; verify_incoming is off, so the listener must still ask for it.
    let pki = pki();
    let p = |f: &str| pki.path().join(f).display().to_string();
    let hcl = format!(
        "tls {{\n  internal_rpc {{\n    ca_file = \"{}\"\n    cert_file = \"{}\"\n    key_file = \"{}\"\n    verify_server_hostname = true\n  }}\n}}",
        p("ca.pem"),
        p("cert.pem"),
        p("key.pem")
    );
    let mut sim = sim(120);
    let c = Cluster::start(
        &mut sim,
        3,
        &Opts {
            hcl,
            ..Opts::default()
        },
    );
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("k", b"v".to_vec())).await?;
        let data = c.converged(&c.all()).await?;
        assert!(data.kv_get("k").0.is_some());
        // Without verify_incoming a plain 0x04 session is still served.
        assert_eq!(call::<Vec<String>>(&addr(1), "Status.Peers").await.len(), 3);
        drop(pki);
        Ok(())
    });
    sim.run().unwrap();
}
