//! One server with `bootstrap = true` on turmoil (RFT-001, ARC-7), and the options it reads from
//! the config (M4c-Q10, Q16).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::case_sensitive_file_extension_comparisons
)] // test-only crate

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::future::poll_fn;
use std::os::unix::fs::PermissionsExt as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::StreamNetworkFactory;
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork as _, RaftNetworkFactory as _};
use kiyome_raft::openraft::raft::VoteRequest;
use kiyome_raft::openraft::storage::{RaftLogStorage as _, RaftLogStorageExt as _};
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Entry, EntryPayload, LogId, Membership, SnapshotMeta, Vote,
};
use kiyome_rpc::rustls::ClientConfig;
use kiyome_rpc::rustls::pki_types::ServerName;
use kiyome_rpc::{ClientTls, Preamble, RequestHeader, ResponseHeader, TurmoilNet, ValueReader};
use kiyome_testkit::{FakeClock, SeqIdGen};
use support::{Cluster, ELECTION_MAX, Opts, PORT, Pki, Raw, TICK, addr, call, config, kv_set, sim};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_util::compat::{FuturesAsyncReadCompatExt as _, TokioAsyncReadCompatExt as _};
use tracing::instrument::WithSubscriber as _;
use unsu_fsm::DEFAULT_RESTORE_LIMITS;
use unsu_rpc::{GROUP_LEN, Group, RaftConnector};
use unsu_server::raft::{MAX_ENTRY, MachineError, RAFT_BUDGET, TypeConfig, UNSU_RAFT_FRAME};
use unsu_server::{ProposeError, Server, ServerOptions, StartError, start_warnings};
use unsu_state::KvRead as _;

// req: RFT-001, ARC-7
#[test]
fn bootstrap_true_single_server_elects_itself_and_answers_status_leader() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let s = c.server(1).unwrap();
        // The Raft log's directory is the owner's only.
        let raft = std::fs::metadata(c.dir(1).join("raft")).unwrap();
        assert_eq!(raft.permissions().mode() & 0o777, 0o700);
        assert_eq!(c.wait_leader(&[1]).await?, 1);
        assert!(turmoil::sim_elapsed().unwrap() <= 2 * ELECTION_MAX);
        assert!(s.leadership().borrow().is_some());
        // ruling: M8-Q9: a leader asks nobody.
        support::within(2 * TICK, "the end of the start", || s.caught_up()).await?;
        assert_eq!(s.leader_addr().as_deref(), Some("s1:8300"));
        assert_eq!(s.peers(), ["s1:8300"]);
        // rpc.md §9.3: the leader's RPC address; the voters' addresses.
        assert_eq!(call::<String>(&addr(1), "Status.Leader").await, "s1:8300");
        assert_eq!(
            call::<Vec<String>>(&addr(1), "Status.Peers").await,
            ["s1:8300"]
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-001, RFT-003
#[test]
fn restart_does_not_initialise_again() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let before = c.server(1).unwrap();
        c.propose(&[1], kv_set("k", b"v".to_vec())).await?;
        let (id, membership) = {
            let m = before.metrics();
            let m = m.borrow();
            (m.id, *m.membership_config.log_id())
        };
        assert_eq!(membership.map(|l| l.index), Some(0));
        let index = before.reader().snapshot().index();

        c.crash(1);
        support::wait_until("crash", || c.running().is_empty()).await?;
        c.restart(1);
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let after = c.server(1).unwrap();
        // The same node (data_dir/node-id), the same membership entry, the state kept.
        let m = after.metrics().borrow().clone();
        assert_eq!(m.id, id);
        assert_eq!(*m.membership_config.log_id(), membership);
        assert!(m.current_term > membership.unwrap().leader_id.term);
        let snap = after.reader().snapshot();
        assert!(snap.index() >= index);
        assert!(snap.kv_get("k").0.is_some());
        c.propose(&[1], kv_set("k2", b"v".to_vec())).await?;
        assert!(after.reader().snapshot().kv_get("k2").0.is_some());
        Ok(())
    });
    cc.run(&mut sim);
}

// req: FSM-2
#[test]
fn apply_error_halts_the_server() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        // Type 127 without the ignore flag is unknown: FSM-2 halts.
        assert!(s.propose(vec![0x7f, 0x80]).await.is_err());
        let reason = s.halted().unwrap();
        assert!(reason.contains("127"), "{reason}");
        assert_eq!(
            s.propose(kv_set("k", b"v".to_vec())).await,
            Err(ProposeError::Halted(reason))
        );
        Ok(())
    });
    sim.run().unwrap();
}

/// The Phase 1 snapshot restored through [`Server::restore`](unsu_server::Server::restore) on
/// one server with `hcl`, and the store index after it.
fn restore_phase1(hcl: &str) -> (u64, Result<(), String>) {
    let mut sim = sim(60);
    let opts = Opts {
        hcl: hcl.into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    let out = Arc::new(std::sync::Mutex::new(None));
    let o = Arc::clone(&out);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/wire/rpc/consul-2.1.1-phase1/snapshot.snap"
        );
        let r = s
            .restore(std::fs::read(path)?)
            .await
            .map(drop)
            .map_err(|e| e.to_string());
        *o.lock().unwrap() = Some((s.reader().snapshot().index(), r));
        Ok(())
    });
    sim.run().unwrap();
    out.lock().unwrap().take().unwrap()
}

// req: RFT-003, FSM-3
#[test]
fn restore_limits_come_from_config() {
    // ruling: M4c-Q10, M4c-Q51.
    // ruling: M4c-Q12: a fresh server's store index is 0, so a refusal changed nothing.
    let (index, r) = restore_phase1("limits {\n  restore_max_elements = 10\n}");
    assert_eq!(
        r.unwrap_err(),
        "snapshot needs more than 10 decoded elements (limits.restore_max_elements)"
    );
    assert_eq!(index, 0);
    let (index, r) = restore_phase1("limits {\n  restore_max_bytes = 1024\n}");
    assert_eq!(
        r.unwrap_err(),
        "snapshot state.bin is larger than the limit of 1024 bytes (limits.restore_max_bytes)"
    );
    assert_eq!(index, 0);
    // ruling: M5-Q91: its `state.bin` of 13 434 bytes takes some 24 000 decoded.
    let (index, r) = restore_phase1("limits {\n  restore_max_bytes = 16384\n}");
    assert_eq!(
        r.unwrap_err(),
        "snapshot decodes to more than 16384 bytes (limits.restore_max_bytes)"
    );
    assert_eq!(index, 0);
    // rpc.md §9.10: the restore sits above the archive's `Index`, 50 here.
    let (index, r) = restore_phase1("");
    r.unwrap();
    assert!(index > 50, "{index}");
    let tmp = tempfile::tempdir().unwrap();
    let defaults = ServerOptions::from_config(config(tmp.path(), "", ""), &SeqIdGen::default())
        .unwrap()
        .restore_limits();
    assert_eq!(defaults, DEFAULT_RESTORE_LIMITS);
}

// req: RFT-003, FSM-2
#[test]
fn the_apply_takes_what_the_largest_keys_let_through() {
    // ruling: M8-Q18: a restore that the proposer accepted must not fail on every server. The
    // decoded bytes are counted by the size of Rust types, so there it takes twice as much.
    let tmp = tempfile::tempdir().unwrap();
    let hcl = format!(
        "limits {{\n  restore_max_bytes = {}\n  restore_max_elements = {}\n}}",
        unsu_config::RESTORE_USER_MAX_BYTES,
        unsu_config::RESTORE_MAX_ELEMENTS_CEILING,
    );
    let user = ServerOptions::from_config(config(tmp.path(), "", &hcl), &SeqIdGen::default())
        .unwrap()
        .restore_limits();
    let apply = unsu_server::raft::APPLY_RESTORE_LIMITS;
    assert_eq!(apply.decoded_bytes, 2 * user.decoded_bytes);
    assert!(user.archive.state_bin <= apply.archive.state_bin);
    assert!(user.archive.small_member <= apply.archive.small_member);
    assert!(user.max_elements <= apply.max_elements);
    // What the cluster can hold (M4d-Q100), at the two and a half times of small checks.
    assert!(user.decoded_bytes / 5 * 2 > unsu_fsm::STATE_CEILING.archive.state_bin / 4 * 3);
}

// req: RFT-002
#[test]
fn oversized_entry_is_refused_before_propose() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let index = s.metrics().borrow().last_log_index;
        // ruling: M4c-Q18.
        assert_eq!(
            s.propose(vec![0; MAX_ENTRY + 1]).await,
            Err(ProposeError::TooLarge)
        );
        assert_eq!(s.metrics().borrow().last_log_index, index);
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-7
#[test]
fn shutdown_drains_for_leave_drain_time() {
    let mut sim = sim(60);
    let opts = Opts {
        performance: "  leave_drain_time = \"2s\"".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let io = kiyome_rpc::dial(
            &TurmoilNet,
            &addr(1),
            &kiyome_rpc::Preamble {
                tls: None,
                byte: 0x04,
            },
            Duration::from_secs(5),
        )
        .await?;
        let mut conn =
            yamux::Connection::new(io.compat(), yamux::Config::default(), yamux::Mode::Client);
        let stream = poll_fn(|cx| conn.poll_new_outbound(cx)).await?;
        let driver = tokio::spawn(poll_fn(move |cx| {
            loop {
                match conn.poll_next_inbound(cx) {
                    Poll::Ready(Some(Ok(_))) => {}
                    Poll::Ready(_) => return Poll::Ready(()),
                    Poll::Pending => return Poll::Pending,
                }
            }
        }));
        let mut stream = ValueReader::new(stream.compat(), 1 << 20);
        // The header now: the call is in progress until its body arrives (M4c-Q5).
        let head = RequestHeader {
            seq: 1,
            service_method: "Status.Leader".into(),
        };
        let head = kiyome_codec::to_vec_with(&head, kiyome_codec::Options::consul())?;
        stream.get_mut().write_all(&head).await?;
        stream.get_mut().flush().await?;
        tokio::time::sleep(10 * TICK).await;

        let start = tokio::time::Instant::now();
        let shutdown = tokio::spawn(c.server(1).unwrap().shutdown());
        tokio::time::sleep(Duration::from_secs(1)).await;
        stream.get_mut().write_all(&kiyome_rpc::EMPTY_MAP).await?;
        stream.get_mut().flush().await?;
        let reply: ResponseHeader = kiyome_codec::from_slice(&stream.next().await?.unwrap())?;
        assert_eq!((reply.seq, reply.error.as_str()), (1, ""));
        let body: String = kiyome_codec::from_slice(&stream.next().await?.unwrap())?;
        assert_eq!(body, "s1:8300");
        shutdown.await?;
        let took = start.elapsed();
        let s = c.server(1).unwrap();
        support::wait_until("leadership to end", || s.leadership().borrow().is_none()).await?;
        assert!(took >= Duration::from_secs(1), "{took:?}");
        assert!(took <= Duration::from_secs(2) + TICK, "{took:?}");
        driver.abort();
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-7
#[test]
fn idle_raft_connection_is_closed() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        // A length prefix, then nothing of the frame.
        let mut s = raft_conn(&100_u32.to_be_bytes()).await;
        let start = tokio::time::Instant::now();
        let mut buf = [0u8; 1];
        let read = s.read(&mut buf).await;
        assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
        // ruling: after the prefix the 0x55 deadline is limits.rpc_client_timeout, 60 s
        // (config.md §5.7).
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(60), "{took:?}");
        assert!(took <= Duration::from_secs(60) + 10 * TICK, "{took:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006
#[test]
fn a_refused_client_is_logged_once_a_minute() {
    // ruling: M8-Q29
    const REFUSED: &str = "refused a client on the RPC port";
    let pki = Pki::new();
    let opts = Opts {
        hcl: pki.hcl("verify_incoming = true"),
        ..Opts::default()
    };
    let mut sim = sim(200);
    let c = Cluster::start(&mut sim, 1, &opts);
    let logs = support::capture::Logs::default();
    let seen = logs.clone();
    sim.client("test", async move {
        c.started().await?;
        let dial = async |tls: Option<ClientTls>| {
            let preamble = Preamble { tls, byte: 0x04 };
            let wait = Duration::from_secs(5);
            // With TLS 1.3 the client learns of it only when it reads.
            if let Ok(mut io) = kiyome_rpc::dial(&TurmoilNet, &addr(1), &preamble, wait).await {
                let read = tokio::time::timeout(wait, io.read(&mut [0; 1])).await;
                assert!(matches!(read, Ok(Ok(0) | Err(_))), "{read:?}");
            }
        };
        let without_certificate = ClientTls {
            byte: Some(0x03),
            config: pki.stranger(),
            server_name: ServerName::try_from("server.dc1.consul").unwrap(),
        };
        let lines = || {
            let lines = seen.lines().into_iter();
            lines.filter(|l| l.contains(REFUSED)).collect::<Vec<_>>()
        };
        // One that says nothing can be a health check.
        drop(turmoil::net::TcpStream::connect(addr(1)).await?);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(lines(), [""; 0]);
        dial(Some(without_certificate)).await;
        assert_eq!(lines().len(), 1);
        let line = lines().remove(0);
        for text in [" peer=192.168.0.", " left_out=0", "TLS handshake failed: "] {
            assert!(line.contains(text), "{line}");
        }
        dial(None).await;
        assert_eq!(lines().len(), 1);
        tokio::time::sleep(Duration::from_secs(60)).await;
        dial(None).await;
        assert_eq!(lines().len(), 2);
        let line = lines().remove(1);
        for text in [" left_out=1", "TLS is required"] {
            assert!(line.contains(text), "{line}");
        }
        assert_eq!(seen.count(tracing::Level::WARN, REFUSED), 2);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run()).unwrap();
}

// req: RFT-004
#[test]
fn a_peers_file_is_named_as_not_read() {
    // ruling: M8-Q29
    const NOT_READ: &str = "raft/peers.json in the data directory is not read";
    let dir = tempfile::tempdir().unwrap();
    for (there, lines) in [(false, 0), (true, 1)] {
        let path = dir.path().to_owned();
        let file = path.join("raft/peers.json");
        if there {
            std::fs::write(&file, "[]").unwrap();
        }
        let mut sim = sim(10);
        sim.client("test", async move {
            let logs = support::capture::Logs::default();
            start_on(&path, &logs).await?.unwrap().shutdown().await;
            assert_eq!(logs.count(tracing::Level::WARN, NOT_READ), lines);
            Ok(())
        });
        sim.run().unwrap();
        assert_eq!(file.exists(), there);
    }
}

// req: ARC-7, AGT-004
#[test]
fn node_id_is_kept_in_the_data_dir() {
    // ruling: M4c-Q16.
    let parent = tempfile::tempdir().unwrap();
    let tmp = parent.path().join("data");
    let tmp = tmp.as_path();
    let ids = SeqIdGen::default();
    let first = ServerOptions::from_config(config(tmp, "", ""), &ids).unwrap();
    assert_eq!(first.node_id, 1);
    // Written once the start holds the directory's lock.
    assert!(!tmp.exists());
    let mut sim = sim(10);
    sim.client("test", async move {
        let logs = support::capture::Logs::default();
        start_with(first, &logs).await?.unwrap().shutdown().await;
        Ok(())
    });
    sim.run().unwrap();
    // A data directory unsu creates is the owner's only.
    let mode = std::fs::metadata(tmp).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700);
    let file = tmp.join("node-id");
    assert_eq!(
        std::fs::read_to_string(&file).unwrap().trim(),
        "00000000-0000-0000-0000-000000000001"
    );
    assert_eq!(
        std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let again = ServerOptions::from_config(config(tmp, "", ""), &ids).unwrap();
    assert_eq!(again.node_id, 1);

    // The config's node_id wins; the RPC address is the advertise address and the server port.
    let set = ServerOptions::from_config(
        config(
            tmp,
            "",
            "node_id = \"00000000-0000-4000-8000-000000000007\"\nadvertise_addr = \"10.0.0.7\"",
        ),
        &ids,
    )
    .unwrap();
    assert_eq!(set.node_id, 0x0000_0000_0000_4000_8000_0000_0000_0007);
    assert_eq!(set.rpc_addr, "10.0.0.7:8300");
    assert_eq!(set.propose_timeout, Duration::from_secs(7));

    let bad = ServerOptions::from_config(config(tmp, "", "node_id = \"nope\""), &ids);
    assert!(matches!(bad, Err(StartError::NodeId(_))), "{bad:?}");
    std::fs::write(&file, "garbage").unwrap();
    let bad = ServerOptions::from_config(config(tmp, "", ""), &ids);
    assert!(matches!(bad, Err(StartError::NodeId(_))), "{bad:?}");
}

// req: RFT-001
#[test]
fn server_without_bootstrap_waits_unelected() {
    let mut sim = sim(30);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let s = c.server(1).unwrap();
        tokio::time::sleep(2 * ELECTION_MAX).await;
        assert!(s.metrics().borrow().membership_config.log_id().is_none());
        assert_eq!(s.leadership().borrow().clone(), None);
        // rpc.md §9.3: no leader is "", a never-elected server's peers are [].
        assert_eq!(call::<String>(&addr(1), "Status.Leader").await, "");
        assert_eq!(
            call::<Vec<String>>(&addr(1), "Status.Peers").await,
            Vec::<String>::new()
        );
        assert_eq!(
            s.propose(kv_set("k", b"v".to_vec())).await,
            Err(ProposeError::NotLeader { leader: None })
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-6
#[test]
fn options_refuse_what_they_cannot_use() {
    // `-dev` without a data_dir: M4d's.
    let mut dev = unsu_config::Sources::default();
    dev.flags.dev = true;
    let cfg = Arc::new(unsu_config::load(&dev).unwrap().config);
    let r = ServerOptions::from_config(cfg, &SeqIdGen::default());
    assert!(matches!(r, Err(StartError::NoDataDir)), "{r:?}");

    // A node-id that cannot be read.
    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir(tmp.path().join("node-id")).unwrap();
    let r = ServerOptions::from_config(config(tmp.path(), "", ""), &SeqIdGen::default());
    assert!(matches!(r, Err(StartError::Io(_))), "{r:?}");
    assert!(r.unwrap_err().to_string().starts_with("data_dir: "));
}

// req: WIRE-006, SEC-001
#[test]
fn tls_verify_flags_without_material_refuse_start() {
    // ruling: M4c-Q47: fail closed rather than serve plain Raft.
    let tmp = tempfile::tempdir().unwrap();
    // Half a pair is refused with the config; set in code, it is named.
    for (key, cert_file, key_file, text) in [
        ("incoming", None, None, "cert_file and key_file"),
        ("server_hostname", Some("/nonexistent"), None, "key_file"),
        // ruling: M4c-Q47 (amended).
        ("outgoing", None, Some("/nonexistent"), "cert_file"),
    ] {
        let hcl = format!("tls {{\n  internal_rpc {{\n    verify_{key} = true\n  }}\n}}");
        let mut cfg = (*config(tmp.path(), "", &hcl)).clone();
        cfg.tls.internal_rpc.cert_file = cert_file.map(Into::into);
        cfg.tls.internal_rpc.key_file = key_file.map(Into::into);
        let e = ServerOptions::from_config(Arc::new(cfg), &SeqIdGen::default()).unwrap_err();
        assert!(matches!(e, StartError::TlsMaterial(_)), "{e:?}");
        let text = format!("tls.internal_rpc.verify_{key} is set without {text}");
        assert!(e.to_string().starts_with(&text), "{e}");
    }
}

// req: ARC-6
#[test]
fn unspecified_advertise_address_refuses_start() {
    // ruling: M4c-Q50.
    let tmp = tempfile::tempdir().unwrap();
    for bind in ["0.0.0.0", "::", "::ffff:0.0.0.0"] {
        let hcl = format!("bind_addr = \"{bind}\"");
        let r = ServerOptions::from_config(config(tmp.path(), "", &hcl), &SeqIdGen::default());
        let e = r.unwrap_err();
        assert!(matches!(e, StartError::Advertise(_)), "{e:?}");
        assert!(e.to_string().contains("set advertise_addr"), "{e}");
    }
    // The config refuses an unspecified advertise_addr itself; set in code, it is named.
    let mut cfg = (*config(tmp.path(), "", "")).clone();
    cfg.advertise_addr = Some("0.0.0.0".parse().unwrap());
    let e = ServerOptions::from_config(Arc::new(cfg), &SeqIdGen::default()).unwrap_err();
    assert!(
        e.to_string()
            .starts_with("advertise_addr 0.0.0.0 is unspecified"),
        "{e}"
    );
    // Gossip announces a mapped address as the IPv4 one.
    for ip in ["192.0.2.9", "::ffff:192.0.2.9"] {
        let hcl = format!("bind_addr = \"0.0.0.0\"\nadvertise_addr = \"{ip}\"");
        let opts = ServerOptions::from_config(config(tmp.path(), "", &hcl), &SeqIdGen::default());
        assert_eq!(opts.unwrap().rpc_addr, "192.0.2.9:8300");
    }
}

/// Opens a `0x55` connection to `s1` and sends `bytes` after the type byte and a group ID of
/// zeros.
async fn raft_conn(bytes: &[u8]) -> turmoil::net::TcpStream {
    let mut s = turmoil::net::TcpStream::connect(("s1", PORT))
        .await
        .unwrap();
    s.write_all(&[0x55]).await.unwrap();
    s.write_all(&[0; GROUP_LEN]).await.unwrap();
    // The server may close first: write errors are expected.
    let _ = s.write_all(bytes).await;
    s
}

/// The group of `s`, so it serves a candidate that is no member of its own (ruling M4d-Q96).
fn group_of(s: &Server) -> Group {
    let group = Group::default();
    assert!(group.set(s.group().unwrap()));
    group
}

/// Whether the server closed `s` within `within`.
async fn closed_within(s: &mut turmoil::net::TcpStream, within: Duration) -> bool {
    let mut buf = [0u8; 1];
    matches!(
        tokio::time::timeout(within, s.read(&mut buf)).await,
        Ok(Ok(0) | Err(_))
    )
}

// req: RFT-002
#[test]
fn raft_connection_reads_at_most_one_frame_limit() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        // ruling: M4c-Q48: a frame announced one byte over the cap, all but its last byte
        // sent. Uncapped, the server would wait for that byte until the 60 s deadline.
        let mut frame = (UNSU_RAFT_FRAME + 1).to_be_bytes().to_vec();
        frame.resize(4 + UNSU_RAFT_FRAME as usize, 0);
        let mut s = raft_conn(&frame).await;
        assert!(closed_within(&mut s, Duration::from_secs(1)).await);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002
#[test]
fn raft_prefix_must_arrive_within_the_handshake_timeout() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let mut s = raft_conn(&[0, 0]).await;
        let start = tokio::time::Instant::now();
        assert!(closed_within(&mut s, Duration::from_secs(10)).await);
        // ruling: M4c-Q48 (amended): limits.rpc_handshake_timeout, 5 s (rpc.md §8.1).
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(5), "{took:?}");
        assert!(took <= Duration::from_secs(5) + 10 * TICK, "{took:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002
#[test]
fn raft_connections_per_ip_are_capped() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        // ruling: M4c-Q48 (amended): four at once from one IP.
        let mut open = Vec::new();
        for _ in 0..4 {
            open.push(raft_conn(&[]).await);
        }
        tokio::time::sleep(10 * TICK).await;
        let mut fifth = raft_conn(&[]).await;
        assert!(closed_within(&mut fifth, 10 * TICK).await);
        for s in &mut open {
            assert!(!closed_within(s, 10 * TICK).await);
        }
        // A closed one frees its slot.
        drop(open.pop());
        tokio::time::sleep(10 * TICK).await;
        let mut again = raft_conn(&[]).await;
        assert!(!closed_within(&mut again, 10 * TICK).await);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002
#[test]
fn idle_raft_connections_hold_no_budget() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    let opened = Arc::new(AtomicUsize::new(0));
    // Three other hosts hold four idle 0x55 connections each (the per-IP cap) for 3 s.
    for h in 0..3 {
        let opened = Arc::clone(&opened);
        sim.client(format!("idle{h}"), async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let mut held = Vec::new();
            for _ in 0..4 {
                held.push(raft_conn(&[]).await);
            }
            opened.fetch_add(4, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(3)).await;
            drop(held);
            Ok(())
        });
    }
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        support::wait_until("idle connections", || opened.load(Ordering::SeqCst) == 12).await?;
        tokio::time::sleep(10 * TICK).await;
        let s = c.server(1).unwrap();
        // ruling: M4c-Q48 (amended): no permit before the length prefix.
        assert_eq!(s.raft_budget_free(), RAFT_BUDGET);
        // A real vote is still answered.
        let connector = RaftConnector {
            net: TurmoilNet,
            tls: None,
            timeout: Duration::from_secs(5),
            group: group_of(&s),
        };
        // The frame names s1's own id (kiyome-raft v0.10 refuses a frame for another node).
        let target = s.metrics().borrow().id;
        let mut factory = StreamNetworkFactory::<TypeConfig, _>::new(connector);
        let mut net = factory.new_client(target, &BasicNode::new(addr(1))).await;
        let vote = net
            .vote(
                VoteRequest::new(Vote::new(1, 2), None),
                RPCOption::new(Duration::from_secs(5)),
            )
            .await;
        assert!(vote.is_ok(), "{vote:?}");
        assert_eq!(s.raft_budget_free(), RAFT_BUDGET);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002, WIRE-006
#[test]
fn unauthorized_raft_connection_takes_no_permits() {
    let pki = Pki::new();
    let opts = Opts {
        hcl: pki.hcl("verify_server_hostname = true"),
        ..Opts::default()
    };
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let s = c.server(1).unwrap();
        // A certificate of this CA, but for a client agent (rpc.md §8.3).
        let preamble = Preamble {
            tls: Some(ClientTls {
                byte: Some(0x03),
                config: pki.client("client.dc1.consul"),
                server_name: ServerName::try_from("server.dc1.consul")?.to_owned(),
            }),
            byte: 0x55,
        };
        let mut io =
            kiyome_rpc::dial(&TurmoilNet, &addr(1), &preamble, Duration::from_secs(5)).await?;
        // The prefix of a 1 MiB frame: refused before it is read, so no permit is taken.
        let _ = io.write_all(&[0; GROUP_LEN]).await;
        let _ = io.write_all(&(1_u32 << 20).to_be_bytes()).await;
        let _ = io.flush().await;
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(1), io.read(&mut buf)).await;
        assert!(matches!(read, Ok(Ok(0) | Err(_))), "{read:?}");
        assert_eq!(s.raft_budget_free(), RAFT_BUDGET);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-005
#[test]
fn the_first_go_raft_connection_is_refused_with_a_warning() {
    use unsu_rpc::{
        GO_RAFT_REASON_0X01, GO_RAFT_REASON_0X09, GO_RAFT_REASON_ALPN_FORWARDING,
        GO_RAFT_REASON_ALPN_RAFT,
    };
    // rpc.md §1, §8.4: a type byte, or an ALPN name of native TLS.
    for (byte, alpn, reason) in [
        (0x01, "", GO_RAFT_REASON_0X01),
        (0x09, "", GO_RAFT_REASON_0X09),
        (0, "consul/raft", GO_RAFT_REASON_ALPN_RAFT),
        (0, "consul/raft-forwarding", GO_RAFT_REASON_ALPN_FORWARDING),
    ] {
        let pki = Pki::new();
        let opts = Opts {
            hcl: pki.hcl(""),
            ..Opts::default()
        };
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &opts);
        let logs = support::capture::Logs::default();
        let seen = logs.clone();
        let warned = move |text: &str| seen.count(tracing::Level::WARN, text);
        sim.client("test", async move {
            c.started().await?;
            let refused = async |byte: u8, alpn: &str| -> support::Result {
                let mut config = (*pki.client("server.dc1.consul")).clone();
                config.alpn_protocols = vec![alpn.into()];
                let tls = (!alpn.is_empty()).then(|| ClientTls {
                    byte: None,
                    config: Arc::new(config),
                    server_name: ServerName::try_from("server.dc1.consul").unwrap(),
                });
                let preamble = Preamble { tls, byte };
                let wait = Duration::from_secs(5);
                let mut io = kiyome_rpc::dial(&TurmoilNet, &addr(1), &preamble, wait).await?;
                let read = tokio::time::timeout(wait, io.read(&mut [0; 1])).await?;
                assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
                Ok(())
            };
            // Refused for another reason: 0x07.
            refused(0x07, "").await?;
            assert_eq!(warned("connection"), 0);
            assert_eq!(warned(" peer=192.168.0."), 1);
            refused(byte, alpn).await?;
            assert_eq!(warned(reason), 1, "{reason}");
            assert_eq!(warned(" peer=192.168.0."), 2);
            // Not again, whichever it is.
            refused(byte, alpn).await?;
            refused(0x01, "").await?;
            assert_eq!(warned("(WIRE-005)"), 1);
            Ok(())
        });
        tracing::subscriber::with_default(logs, || sim.run()).unwrap();
    }
}

// req: ARC-7
#[test]
fn dropping_every_server_stops_it() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.take(1).unwrap();
        let leadership = s.leadership();
        drop(s);
        // Raft stops: its metrics end, and with them the leadership signal.
        support::wait_until("Raft to stop", || leadership.borrow().is_none()).await?;
        // The listener stops: the port refuses connections.
        let mut refused = false;
        for _ in 0..1000 {
            if turmoil::net::TcpStream::connect(("s1", PORT))
                .await
                .is_err()
            {
                refused = true;
                break;
            }
            tokio::time::sleep(10 * TICK).await;
        }
        assert!(refused);
        Ok(())
    });
    sim.run().unwrap();
}

/// A `0x55` vote to `s1` (node id `target`) through `connector`.
async fn vote(connector: RaftConnector<TurmoilNet>, target: u128) -> bool {
    let mut factory = StreamNetworkFactory::<TypeConfig, _>::new(connector);
    let mut net = factory.new_client(target, &BasicNode::new(addr(1))).await;
    net.vote(
        VoteRequest::new(Vote::new(1, 2), None),
        RPCOption::new(Duration::from_secs(5)),
    )
    .await
    .is_ok()
}

// req: RFT-002
#[test]
fn a_vote_for_another_node_id_is_refused() {
    // ruling: M4d-Q70: a server rebuilt at an old address casts no vote for the old node ID.
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let own = s.metrics().borrow().id;
        let plain = || RaftConnector {
            net: TurmoilNet,
            tls: None,
            timeout: Duration::from_secs(5),
            group: group_of(&s),
        };
        assert!(!vote(plain(), own + 1).await);
        assert!(vote(plain(), own).await);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002, WIRE-006
#[test]
fn verify_incoming_server_refuses_plain_raft_and_rpc() {
    let pki = Pki::new();
    let opts = Opts {
        hcl: pki.hcl("verify_incoming = true\n    verify_server_hostname = true"),
        ..Opts::default()
    };
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        // The frames name s1's own id (kiyome-raft v0.10 refuses a frame for another node).
        let server = c.server(1).unwrap();
        let target = server.metrics().borrow().id;
        // rpc.md §8.1: with verify_incoming a plain `0x55` is refused at once ...
        let mut s = raft_conn(&[]).await;
        assert!(closed_within(&mut s, Duration::from_secs(1)).await);
        let plain = RaftConnector {
            net: TurmoilNet,
            tls: None,
            timeout: Duration::from_secs(5),
            group: group_of(&server),
        };
        assert!(!vote(plain, target).await);
        // ... and so is a plain `0x04` session.
        let pool = kiyome_rpc::Pool::new(
            TurmoilNet,
            kiyome_rpc::PoolConfig::new(Preamble {
                tls: None,
                byte: 0x04,
            }),
        );
        let r = tokio::time::timeout(
            Duration::from_secs(10),
            pool.call(&addr(1), "Status.Leader", &kiyome_rpc::EMPTY_MAP),
        )
        .await;
        assert!(matches!(r, Ok(Err(_))), "{r:?}");
        // `0x03` + `0x55` with the server certificate is answered (rpc.md §8.3).
        let tls = RaftConnector {
            net: TurmoilNet,
            tls: Some(ClientTls {
                byte: Some(0x03),
                config: pki.client("server.dc1.consul"),
                server_name: ServerName::try_from("server.dc1.consul")?.to_owned(),
            }),
            timeout: Duration::from_secs(5),
            group: group_of(&server),
        };
        assert!(vote(tls, target).await);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002, WIRE-006
#[test]
fn unauthorized_raft_connection_without_prefix_is_closed_at_once() {
    // ruling: M4c-Q48 (amended): (b) authorization comes before (c) the prefix, so a host
    // without a server certificate cannot hold a Raft slot for the 5 s prefix deadline.
    let pki = Pki::new();
    let opts = Opts {
        hcl: pki.hcl("verify_server_hostname = true"),
        ..Opts::default()
    };
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let preamble = Preamble {
            tls: Some(ClientTls {
                byte: Some(0x03),
                config: pki.client("client.dc1.consul"),
                server_name: ServerName::try_from("server.dc1.consul")?.to_owned(),
            }),
            byte: 0x55,
        };
        let mut io =
            kiyome_rpc::dial(&TurmoilNet, &addr(1), &preamble, Duration::from_secs(5)).await?;
        // No prefix at all.
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(1), io.read(&mut buf)).await;
        assert!(matches!(read, Ok(Ok(0) | Err(_))), "{read:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006
#[test]
fn hand_built_options_without_tls_fail_closed() {
    // ruling: M4c-Q47: a verify flag in the config without RPC TLS refuses start, whoever
    // built the options.
    let pki = Pki::new();
    let mut sim = sim(10);
    sim.client("s1", async move {
        for flag in ["verify_incoming", "verify_server_hostname"] {
            let tmp = tempfile::tempdir()?;
            let cfg = config(tmp.path(), "", &pki.hcl(&format!("{flag} = true")));
            let mut opts = ServerOptions::from_config(cfg, &SeqIdGen::default())?;
            opts.tls = None;
            let env = kiyome_core::Env::new(
                Arc::new(FakeClock::default()),
                Arc::new(kiyome_testkit::SeededRng::new(1)),
                Arc::new(SeqIdGen::default()),
            );
            let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
            let r = unsu_server::Server::start(TurmoilNet, listener, opts, env).await;
            let e = r.err().unwrap();
            assert!(matches!(e, StartError::TlsMaterial(_)), "{e:?}");
            assert!(e.to_string().contains(flag), "{e}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// The files in `dir` and the directories below it, by their path from `dir`.
fn files(dir: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
    let mut found = BTreeMap::new();
    for e in std::fs::read_dir(dir).unwrap().map(|e| e.unwrap()) {
        let name = e.file_name().into_string().unwrap();
        if e.file_type().unwrap().is_dir() {
            let below = files(&e.path()).into_iter();
            found.extend(below.map(|(n, bytes)| (format!("{name}/{n}"), bytes)));
        } else {
            found.insert(name, std::fs::read(e.path()).unwrap());
        }
    }
    found
}

/// Starts a server with `bootstrap = true` on `dir`; its log lines go to `logs`.
async fn start_on(
    dir: &std::path::Path,
    logs: &support::capture::Logs,
) -> support::Result<Result<Server, StartError>> {
    let opts =
        ServerOptions::from_config(config(dir, "", "bootstrap = true"), &SeqIdGen::default())?;
    start_with(opts, logs).await
}

/// Starts a server with `opts`; its log lines go to `logs`.
async fn start_with(
    opts: ServerOptions,
    logs: &support::capture::Logs,
) -> support::Result<Result<Server, StartError>> {
    let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
    let started = Server::start(TurmoilNet, listener, opts, support::env(1));
    Ok(started.with_subscriber(logs.clone()).await)
}

// req: RFT-003, FSM-3
#[test]
fn a_log_purged_beyond_the_snapshots_refuses_start() {
    // ruling: M4d-Q84: an older pair loads, but the entries after it are gone.
    let mut sim = sim(120);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        for i in 0..12 {
            c.propose(&[1], kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        let metrics = c.server(1).unwrap().metrics();
        support::wait_until("a pair", || metrics.borrow().snapshot.is_some()).await?;
        let (dir, mut old) = (c.snapshots(1), BTreeMap::new());
        support::wait_until("a complete pair", || {
            old = files(&dir);
            old.len() == 2
        })
        .await?;
        let last = metrics.borrow().last_log_index;
        for i in 12..60 {
            c.propose(&[1], kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        support::wait_until("a purge past the old pair", || {
            metrics.borrow().purged.map(|p| p.index) > last
        })
        .await?;
        c.crash(1);
        support::wait_until("crash", || c.running().is_empty()).await?;
        // The newer pairs do not read, and the old one is back.
        let good = files(&dir);
        for name in good.keys().filter(|n| n.ends_with(".snap")) {
            std::fs::write(dir.join(name), b"corrupt")?;
        }
        for (name, bytes) in &old {
            std::fs::write(dir.join(name), bytes)?;
        }
        let before = files(&dir);
        let logs = support::capture::Logs::default();
        let e = start_on(&c.dir(1), &logs).await?.err().unwrap();
        assert!(matches!(e, StartError::LogPurged(_)), "{e:?}");
        let text = e.to_string();
        // Without a leader the other servers start first: they may hold newer state than any
        // snapshot. A restore is for a cluster given up as a whole.
        for part in [
            "purged beyond the state machine",
            "Keep its data directory. If it is one of several servers, first start the others: \
             once they have a leader, remove this server (operator raft remove-peer), take \
             bootstrap or bootstrap_expect = 1 out of its config, move its data directory away",
            "If it is the only server, or the others can never elect a leader again: stop them \
             all, keep every data directory, start a new cluster on empty ones and restore the \
             newest snapshot",
        ] {
            assert!(text.contains(part), "{text}");
        }
        // Why the newer pairs did not count, and all of them are kept.
        let skipped = |l: &String| l.contains("snapshot pair") && l.contains("not loaded: ");
        let newer = (good.keys())
            .filter(|n| n.ends_with(".snap") && !old.contains_key(*n))
            .count();
        let lines = logs.lines();
        assert_eq!(
            lines.iter().filter(|l| skipped(l)).count(),
            newer,
            "{lines:?}"
        );
        assert_eq!(files(&dir), before);

        // Repaired, the server starts again. A pair that still does not read goes only now.
        for (name, bytes) in &good {
            std::fs::write(dir.join(name), bytes)?;
        }
        let bad = |ext: &str| dir.join(format!("{:020}.{ext}", 999));
        let meta = good.iter().rfind(|(n, _)| n.ends_with(".json")).unwrap().1;
        std::fs::write(bad("json"), meta)?;
        std::fs::write(bad("snap"), b"corrupt")?;
        let s = start_on(&c.dir(1), &logs).await?.unwrap();
        assert!(s.reader().snapshot().kv_get("k30").0.is_some());
        assert!(!bad("json").exists() && !bad("snap").exists());
        s.shutdown().await;
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-003, FSM-2
#[test]
fn a_first_snapshot_that_cannot_be_written_costs_no_write() {
    // ruling: M4d-Q80 (amended)
    let mut sim = sim(120);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        // Moved away, as a mode does not stop root.
        let (dir, away) = (c.snapshots(1), c.snapshots(1).with_extension("away"));
        std::fs::rename(&dir, &away)?;
        for i in 0..40 {
            c.propose(&[1], kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        let metrics = c.server(1).unwrap().metrics();
        assert_eq!(metrics.borrow().snapshot, None);
        std::fs::rename(&away, &dir)?;
        for i in 40..80 {
            c.propose(&[1], kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        support::wait_until("a pair", || metrics.borrow().snapshot.is_some()).await?;
        assert!(files(&c.snapshots(1)).keys().any(|n| n.ends_with(".json")));
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-003, FSM-3
#[test]
fn a_second_server_on_a_data_directory_changes_nothing_in_it() {
    // Without a `node-id` file there, and with one.
    for node_id_file in [false, true] {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            // As the running server has them during a restore and a build.
            let snapshots = c.snapshots(1);
            std::fs::write(snapshots.join("staging"), b"staged")?;
            std::fs::write(snapshots.join(format!("{:020}.snap.tmp", 9)), b"written")?;
            if !node_id_file {
                std::fs::remove_file(c.dir(1).join("node-id"))?;
            }
            let before = files(&c.dir(1));
            let logs = support::capture::Logs::default();
            let e = start_on(&c.dir(1), &logs).await?.err().unwrap();
            assert!(matches!(e, StartError::Log(_)), "{e:?}");
            assert!(files(&c.dir(1)) == before, "a file changed");
            Ok(())
        });
        sim.run().unwrap();
    }
}

// req: RFT-003, ARC-7
#[test]
fn of_two_first_starts_only_the_one_with_the_lock_keeps_its_node_id() {
    let parent = tempfile::tempdir().unwrap();
    let dir = parent.path().join("data");
    let mut sim = sim(60);
    sim.client("test", async move {
        let ids = SeqIdGen::default();
        let first = || ServerOptions::from_config(config(&dir, "", "bootstrap = true"), &ids);
        // All find no file.
        let (a, b, late) = (first()?, first()?, first()?);
        assert!(!dir.exists());
        let own = a.node_id;
        assert_ne!(own, b.node_id);
        let logs = support::capture::Logs::default();
        let running = start_with(a, &logs).await?.unwrap();
        let before = files(&dir);
        let e = Server::start(
            TurmoilNet,
            turmoil::net::TcpListener::bind(("0.0.0.0", PORT + 1)).await?,
            b,
            support::env(1),
        );
        let e = e.await.err().unwrap();
        assert!(matches!(e, StartError::Log(_)), "{e:?}");
        assert!(files(&dir) == before, "a file changed");
        running.shutdown().await;
        // The lock is free again, but the directory has an ID by now.
        let e = start_with(late, &logs).await?.err().unwrap();
        assert!(matches!(e, StartError::NodeId(_)), "{e:?}");
        let kept = first()?;
        assert_eq!(kept.node_id, own);
        start_with(kept, &logs).await?.unwrap().shutdown().await;
        Ok(())
    });
    sim.run().unwrap();
}

/// The node ID the directories of the next tests belong to, and another one.
const OWN: &str = "00000000-0000-4000-8000-000000000007";
const NEW: &str = "00000000-0000-4000-8000-000000000008";

/// The options of a start on `dir` with `node_id`, if any, and `bootstrap = true`.
fn with_node_id(dir: &std::path::Path, node_id: Option<&str>) -> Result<ServerOptions, StartError> {
    let id = node_id.map_or(String::new(), |id| format!("\nnode_id = \"{id}\""));
    let cfg = config(dir, "", &format!("bootstrap = true{id}"));
    ServerOptions::from_config(cfg, &SeqIdGen::default())
}

/// The text of the refusal of `r`, which is about the node ID.
fn node_id_refusal(r: Result<Server, StartError>) -> String {
    match r {
        Err(StartError::NodeId(text)) => text,
        r => panic!("{:?}", r.err()),
    }
}

// req: RFT-001, RFT-003, AGT-004
#[test]
fn configured_node_id_is_kept_for_later_starts() {
    // ruling: M4d-Q104.
    let mut sim = sim(60);
    sim.client("s1", async move {
        let tmp = tempfile::tempdir()?;
        let logs = support::capture::Logs::default();
        let own = uuid::Uuid::parse_str(OWN)?.as_u128();
        let mut last = None;
        for (i, node_id) in [Some(OWN), None, Some(OWN)].into_iter().enumerate() {
            let opts = with_node_id(tmp.path(), node_id)?;
            assert_eq!(opts.node_id, own, "start {i}");
            let s = start_with(opts, &logs).await?.unwrap();
            assert_eq!(std::fs::read_to_string(tmp.path().join("node-id"))?, OWN);
            support::wait_until("a leader", || s.leadership().borrow().is_some()).await?;
            s.propose(kv_set(&format!("k{i}"), b"v".to_vec())).await?;
            let data = s.reader().snapshot();
            assert!((0..=i).all(|n| data.kv_get(&format!("k{n}")).0.is_some()));
            let metrics = s.metrics();
            assert!(metrics.borrow().last_log_index > last, "the same log");
            last = metrics.borrow().last_log_index;
            s.shutdown().await;
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// What a Raft store of [`raft_data`] holds.
#[derive(Debug, Clone, Copy)]
enum Holds {
    Entry,
    /// And a snapshot pair of a version of unsu that this one does not read.
    PurgeMark,
    Vote,
}

/// A data directory whose Raft data is only `what`; with a `node-id` file that names [`OWN`].
async fn raft_data(dir: &std::path::Path, what: Holds) -> support::Result {
    let (snapshots, me) = (dir.join("raft/snapshots"), 7);
    std::fs::create_dir_all(&snapshots)?;
    std::fs::write(dir.join("node-id"), OWN)?;
    let mut store = RedbLogStore::<TypeConfig>::open(dir.join("raft/raft.redb"))?;
    let at = LogId::new(CommittedLeaderId::new(1, me), 9);
    match what {
        Holds::Entry => {
            let members = Membership::new(vec![BTreeSet::from([me])], None);
            store
                .blocking_append([Entry {
                    log_id: LogId::default(),
                    payload: EntryPayload::Membership(members),
                }])
                .await?;
        }
        Holds::PurgeMark => {
            store.purge(at).await?;
            let meta = SnapshotMeta::<u128, BasicNode> {
                last_log_id: Some(at),
                ..SnapshotMeta::default()
            };
            let name = |ext: &str| snapshots.join(format!("{:020}.{ext}", 1));
            std::fs::write(name("json"), serde_json::to_vec(&meta)?)?;
            std::fs::write(name("snap"), b"archive")?;
        }
        Holds::Vote => store.save_vote(&Vote::new(1, me)).await?,
    }
    Ok(())
}

// req: RFT-001, RFT-003
#[test]
fn another_node_id_on_old_raft_data_refuses_start() {
    // ruling: M4d-Q104: the log and the other servers' membership hold the old ID.
    let mut sim = sim(60);
    sim.client("s1", async move {
        let logs = support::capture::Logs::default();
        // Each open of the store rewrites it.
        let kept = |dir: &std::path::Path| {
            let mut files = files(dir);
            files.remove("raft/raft.redb");
            files
        };
        for what in [Holds::Entry, Holds::PurgeMark, Holds::Vote] {
            let tmp = tempfile::tempdir()?;
            let dir = tmp.path();
            raft_data(dir, what).await?;
            let before = kept(dir);
            let r = start_with(with_node_id(dir, Some(NEW))?, &logs).await?;
            // Also before the pair of `PurgeMark` is refused: that text would send the operator
            // to another version of unsu with the wrong node ID.
            let file = dir.join("node-id").display().to_string();
            keeps_the_data(
                &node_id_refusal(r),
                &format!("node_id {NEW} is configured, but the file {file} says {OWN}"),
                &format!(
                    "Set node_id to {OWN}; change the file only if a WARN said that its ID could \
                     not be checked"
                ),
            );
            assert!(kept(dir) == before, "{what:?}: a file changed");

            // A file that names no ID may have named another one. Without `node_id`, the options
            // refuse it.
            let none = format!("the file {file} holds no node ID");
            for bytes in [&b""[..], b"garbage", b"\xff\xfe"] {
                std::fs::write(&file, bytes)?;
                let r = start_with(with_node_id(dir, Some(NEW))?, &logs).await?;
                let e = with_node_id(dir, None).unwrap_err().to_string();
                for text in [node_id_refusal(r), e] {
                    keeps_the_data(
                        text.trim_start_matches("node ID: "),
                        &none,
                        "Write the ID this server had into the file, do not delete it",
                    );
                }
                assert_eq!(std::fs::read(&file)?, bytes);
            }

            // Without the file, a new ID would be drawn for the old data.
            std::fs::remove_file(dir.join("node-id"))?;
            let before = kept(dir);
            let r = start_with(with_node_id(dir, None)?, &logs).await?;
            keeps_the_data(
                &node_id_refusal(r),
                &format!("there is Raft data, but the file {file} is missing"),
                "Set node_id to the ID this server had",
            );
            assert!(kept(dir) == before, "{what:?}: a file changed");

            // The ID it had gets past the check, and is written: as nothing confirms it, with a
            // line that says so.
            let unchecked = |logs: &support::capture::Logs| {
                let named =
                    |l: &String| [OWN, &file, "not be checked"].iter().all(|t| l.contains(t));
                logs.lines().iter().filter(|l| named(l)).count()
            };
            assert_eq!(unchecked(&logs), 0, "{what:?}");
            let r = start_with(with_node_id(dir, Some(OWN))?, &logs).await?;
            assert_eq!(unchecked(&logs), 1, "{what:?}: {:?}", logs.lines());
            match (what, r) {
                (Holds::PurgeMark, Err(StartError::Machine(MachineError::RefusedState(1, _)))) => {}
                (Holds::Entry | Holds::Vote, Ok(s)) => s.shutdown().await,
                (_, r) => panic!("{what:?}: {:?}", r.err()),
            }
            assert_eq!(std::fs::read_to_string(dir.join("node-id"))?, OWN);
            // Said once: the file names it now.
            let r = start_with(with_node_id(dir, Some(OWN))?, &logs).await?;
            if let Ok(s) = r {
                s.shutdown().await;
            }
            assert_eq!(unchecked(&logs), 1, "{what:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Checks a refusal that starts with `start`: it says what to do first, where the ID this server
/// had is found, and never to delete what may be the only copy of the data.
fn keeps_the_data(text: &str, start: &str, first: &str) {
    assert!(text.starts_with(start), "{text}");
    let place = "The ID this server had is in the log lines of the last start after which it had a \
                 leader, not of a refused start and not of one that logged that its node ID could \
                 not be checked";
    let (first, place) = (text.find(first), text.find(place));
    assert!(first.is_some() && first < place, "{text}");
    for part in [
        "catalog of the other servers",
        "Keep the data directory",
        "the only copy",
        "take bootstrap or bootstrap_expect = 1 out of its config",
    ] {
        assert!(text.contains(part), "no {part:?} in {text}");
    }
    assert!(!text.contains("remove the data directory"), "{text}");
}

// req: RFT-001, RFT-003
#[test]
fn a_lost_log_is_refused_before_another_node_id() {
    // ruling: M4d-Q113: its way out holds whatever the ID is.
    let mut sim = sim(60);
    sim.client("s1", async move {
        let logs = support::capture::Logs::default();
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        raft_data(dir, Holds::PurgeMark).await?;
        std::fs::remove_file(dir.join("raft/raft.redb"))?;
        for node_id in [Some(NEW), Some(OWN), None] {
            let e = start_with(with_node_id(dir, node_id)?, &logs).await?.err();
            assert!(matches!(e, Some(StartError::LogLost)), "{node_id:?}: {e:?}");
            assert_eq!(std::fs::read_to_string(dir.join("node-id"))?, OWN);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-001, RFT-003
#[test]
fn another_node_id_without_raft_data_wins() {
    // ruling: M4d-Q104.
    let mut sim = sim(60);
    sim.client("s1", async move {
        let logs = support::capture::Logs::default();
        // The ID of an earlier start, one of a server that never joined, and an unreadable one.
        for (stored, store) in [(OWN, false), (OWN, true), ("garbage", false)] {
            let tmp = tempfile::tempdir()?;
            let (dir, file) = (tmp.path(), tmp.path().join("node-id"));
            std::fs::write(&file, stored)?;
            if store {
                std::fs::create_dir(dir.join("raft"))?;
                drop(RedbLogStore::<TypeConfig>::open(
                    dir.join("raft/raft.redb"),
                )?);
            }
            // A start that fails before the new file is whole leaves the old one.
            let aside = dir.join("node-id.tmp");
            std::fs::create_dir(&aside)?;
            let e = start_with(with_node_id(dir, Some(NEW))?, &logs)
                .await?
                .err();
            assert!(matches!(e, Some(StartError::Io(_))), "{e:?}");
            assert_eq!(std::fs::read_to_string(&file)?, stored);
            std::fs::remove_dir(&aside)?;
            // Left by a crash while it was written.
            std::fs::write(&aside, "0000")?;
            std::fs::set_permissions(&aside, std::fs::Permissions::from_mode(0o600))?;

            let s = start_with(with_node_id(dir, Some(NEW))?, &logs)
                .await?
                .unwrap();
            s.shutdown().await;
            assert_eq!(std::fs::read_to_string(&file)?, NEW);
            assert_eq!(
                std::fs::metadata(&file)?.permissions().mode() & 0o777,
                0o600
            );
            assert!(!aside.exists());
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006
#[test]
fn rpc_open_to_others_warns_on_a_public_bind() {
    let tmp = tempfile::tempdir().unwrap();
    // The address, verify_incoming, verify_server_hostname, server, and who can use the port.
    let (any, ca) = (Some("any host that reaches it"), Some("of the CA"));
    for (bind, incoming, hostname, server, who) in [
        ("0.0.0.0", false, false, true, any),
        ("10.0.0.1", false, false, true, any),
        ("::", false, false, true, any),
        ("0.0.0.0", false, true, true, any),
        ("0.0.0.0", true, false, true, ca),
        ("127.0.0.1", false, false, true, None),
        ("::1", false, false, true, None),
        ("::ffff:127.0.0.1", false, false, true, None),
        ("0.0.0.0", true, true, true, None),
        ("10.0.0.1", true, true, true, None),
        // A client serves no RPC port.
        ("0.0.0.0", false, false, false, None),
    ] {
        let hcl = format!(
            "bind_addr = \"{bind}\"\ntls {{\n  internal_rpc {{\n    verify_incoming = {incoming}\n    \
             verify_server_hostname = {hostname}\n  }}\n}}"
        );
        let mut cfg = (*config(tmp.path(), "", &hcl)).clone();
        cfg.server = server;
        let mut got = start_warnings(&cfg);
        got.retain(|w| w.contains("the RPC port"));
        assert_eq!(got.len(), usize::from(who.is_some()), "{hcl}: {got:?}");
        if let Some(who) = who {
            for text in [bind, "verify_incoming", "verify_server_hostname", who] {
                assert!(got[0].contains(text), "{text}: {got:?}");
            }
        }
    }
}

// req: SEC-005 (ruling M11-Q10)
#[test]
fn scripts_of_everybody_warn() {
    let tmp = tempfile::tempdir().unwrap();
    let on = "enable_script_checks = true";
    for (hcl, warns) in [
        ("", false),
        (on, true),
        ("enable_local_script_checks = true", false),
        (
            "enable_script_checks = true\nhttp_config { allow_write_http_from = [\"127.0.0.0/8\"] }",
            false,
        ),
        ("enable_script_checks = true\nports { http = -1 }", false),
        (
            "enable_script_checks = true\ncert_file = \"/c\"\nkey_file = \"/k\"\n\
             ports { http = -1, https = 8501 }",
            true,
        ),
    ] {
        let mut got = start_warnings(&config(tmp.path(), "", hcl));
        got.retain(|w| w.contains("enable_script_checks is on"));
        assert_eq!(got.len(), usize::from(warns), "{hcl}: {got:?}");
    }
}

// req: SEC-005, EXEC-001 (ruling M14-Q7)
#[test]
fn remote_exec_for_everybody_warns() {
    let tmp = tempfile::tempdir().unwrap();
    let writers = "http_config { allow_write_http_from = [\"127.0.0.0/8\"] }";
    let on = "disable_remote_exec = false";
    let both = format!("{on}\n{writers}");
    for (hcl, warns) in [
        ("", false),
        ("disable_remote_exec = true", false),
        (on, true),
        (&both, false),
    ] {
        let mut got = start_warnings(&config(tmp.path(), "", hcl));
        got.retain(|w| w.contains("disable_remote_exec"));
        assert_eq!(got.len(), usize::from(warns), "{hcl}: {got:?}");
    }
}

// req: AGT-001, SEC-010
#[test]
fn public_client_addr_warns() {
    // ruling: M5-Q29
    let ports = |http: i32, https: i32| {
        format!("ports {{ http = {http}, https = {https} }}\ncert_file = \"/c\"\nkey_file = \"/k\"")
    };
    let (on, tls, off, zero) = (
        ports(8500, 8501),
        ports(-1, 8501),
        ports(-1, -1),
        ports(0, 0),
    );
    let any = "client_addr = \"0.0.0.0\"";
    let verify = "tls { https { verify_incoming = true } }";
    let (http, https) = ("the HTTP API", "the HTTPS API");
    let (host, client) = ("any host that reaches it", "any client with a certificate");
    // The config, and the parts of each warning.
    let rows: &[(&[&str], &[&[&str]])] = &[
        (&[], &[]),
        (&["client_addr = \"127.0.0.1 ::1\"", &on], &[]),
        (&["client_addr = \"::ffff:127.0.0.1\""], &[]),
        (&[any], &[&[http, " 0.0.0.0,", host]]),
        (&["client_addr = \"::\""], &[&[http, " ::,", host]]),
        (&[any, &off], &[]),
        (&[any, &zero], &[]),
        (&[any, &tls], &[&[https, " 0.0.0.0,", host]]),
        (&[any, &on], &[&[http, host], &[https, host]]),
        (&[any, &on, verify], &[&[http, host], &[https, client]]),
        // Of a list only what others reach, and `addresses` counts over `client_addr`.
        (
            &["addresses { http = \"127.0.0.1 192.0.2.1 192.0.2.2\" }"],
            &[&[http, " 192.0.2.1, 192.0.2.2,"]],
        ),
        (&[any, "addresses { http = \"127.0.0.1\" }"], &[]),
    ];
    let tmp = tempfile::tempdir().unwrap();
    for (hcl, want) in rows {
        let mut got = start_warnings(&config(tmp.path(), "", &hcl.join("\n")));
        got.retain(|w| w.contains(" API "));
        assert_eq!(got.len(), want.len(), "{hcl:?}: {got:?}");
        for (line, parts) in got.iter().zip(*want) {
            assert!(parts.iter().all(|p| line.contains(p)), "{parts:?}: {line}");
            assert!(line.contains("can read and write all data"), "{line}");
        }
    }
}

// req: DNS-006, SEC-007
#[test]
fn dns_open_to_others_warns() {
    // ruling: M6-Q22
    let any = "client_addr = \"0.0.0.0\"";
    let rows: &[(&[&str], &[&str])] = &[
        (&[], &[]),
        (&["client_addr = \"127.0.0.1 ::1\""], &[]),
        (&[any], &[" 0.0.0.0:"]),
        (&[any, "ports { dns = -1 }"], &[]),
        (&[any, "addresses { dns = \"127.0.0.1\" }"], &[]),
        (
            &["addresses { dns = \"127.0.0.1 192.0.2.1 ::\" }"],
            &[" 192.0.2.1, :::"],
        ),
    ];
    let tmp = tempfile::tempdir().unwrap();
    for (hcl, want) in rows {
        let mut got = start_warnings(&config(tmp.path(), "", &hcl.join("\n")));
        got.retain(|w| w.contains("DNS listens on"));
        assert_eq!(got.len(), want.len(), "{hcl:?}: {got:?}");
        for (line, on) in got.iter().zip(*want) {
            assert!(line.contains(on) && line.contains("forged"), "{line}");
            assert!(!line.contains("recursors"), "{line}");
        }
    }
    // ruling: REC-Q13
    let recursors = "recursors = [\"192.0.2.53\"]";
    for (hcl, who) in [
        ("", "clients of inner networks"),
        ("compat_mode = true", "compat_mode = true lets every client"),
    ] {
        let mut got = start_warnings(&config(tmp.path(), "", &[any, recursors, hcl].join("\n")));
        got.retain(|w| w.contains("DNS listens on"));
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(
            got[0].contains("recursors") && got[0].contains(who),
            "{got:?}"
        );
        let closed = start_warnings(&config(tmp.path(), "", &[recursors, hcl].join("\n")));
        assert!(
            !closed.iter().any(|w| w.contains("recursors")),
            "{closed:?}"
        );
    }
}

// req: AGT-001, SEC-005
#[test]
fn an_api_open_to_others_warns_that_they_read_what_they_may_not_write() {
    let any = "client_addr = \"0.0.0.0\"\nports { http = 8500, https = 8501 }\ncert_file = \"/c\"\nkey_file = \"/k\"";
    let tmp = tempfile::tempdir().unwrap();
    for (list, writes) in [("\"127.0.0.0/8\"", false), ("", true)] {
        let own = format!("http_config {{ allow_write_http_from = [{list}] }}");
        let hcl = format!("{any}\n{own}\ntls {{ https {{ verify_incoming = true }} }}");
        let mut got = start_warnings(&config(tmp.path(), "", &hcl));
        got.retain(|w| w.contains(" API "));
        assert_eq!(got.len(), 2, "{got:?}");
        for (line, who) in got.iter().zip([
            "any host that reaches it",
            "any client with a certificate of the CA",
        ]) {
            let can = if writes {
                "can read and write all data"
            } else {
                "can read all data, and write it from an address in http_config.allow_write_http_from"
            };
            assert!(line.ends_with(&format!("{who} {can}")), "{line}");
        }
        let blocked = format!(
            "{any}\nhttp_config {{ block_endpoints = [\"/v1/\"], allow_write_http_from = [{list}] }}"
        );
        let plain = got.swap_remove(0);
        let mut got = start_warnings(&config(tmp.path(), "", &blocked));
        got.retain(|w| w.contains(" API "));
        let but = "; http_config.block_endpoints closes paths, not the data behind them";
        assert_eq!(got[0], format!("{plain}{but}"));
    }
}

// req: AGT-001, API-008
#[test]
fn a_block_that_can_match_nothing_warns() {
    let tmp = tempfile::tempdir().unwrap();
    let hcl = r#"http_config {
        block_endpoints = ["/v1/kv/a", "v1/kv", "", "/v1/%74xn", "/v1/txn/", "/", " /v1/txn"]
    }"#;
    let mut got = start_warnings(&config(tmp.path(), "", hcl));
    got.retain(|w| w.contains("block_endpoints"));
    assert_eq!(got.len(), 3, "{got:?}");
    for (line, entry) in got
        .iter()
        .zip(["\"v1/kv\"", "\"/v1/%74xn\"", "\" /v1/txn\""])
    {
        assert!(line.contains(entry), "{entry}: {line}");
    }
}

// req: AGT-001, SEC-010
#[test]
fn an_api_open_to_other_web_pages_warns() {
    // ruling: M5-Q42
    let own = |name: &str| format!("http_config {{ response_headers {{ \"{name}\" = \"*\" }} }}");
    let (open, other) = (own("access-control-ALLOW-origin"), own("X-Own"));
    let tmp = tempfile::tempdir().unwrap();
    for (hcl, warns) in [
        (vec![open.as_str()], true),
        (vec![&other], false),
        (vec![], false),
        (
            vec![
                &open,
                "ports { http = -1, https = 8501 }\ncert_file = \"/c\"\nkey_file = \"/k\"",
            ],
            true,
        ),
        (vec![&open, "ports { http = -1 }"], false),
    ] {
        let mut got = start_warnings(&config(tmp.path(), "", &hcl.join("\n")));
        got.retain(|w| w.contains("Access-Control-Allow-Origin"));
        assert_eq!(got.len(), usize::from(warns), "{hcl:?}: {got:?}");
    }
}

// req: AGT-001, SEC-010
#[test]
fn a_client_agent_warns_of_the_ports_it_has() {
    let tmp = tempfile::tempdir().unwrap();
    let hcl =
        "bind_addr = \"192.0.2.1\"\nadvertise_addr = \"192.0.2.9\"\nclient_addr = \"0.0.0.0\"";
    let mut cfg = (*config(tmp.path(), "", hcl)).clone();
    let warns = |cfg: &unsu_config::Config| {
        let all = start_warnings(cfg);
        [
            "the RPC port",
            "the LAN gossip pool",
            "the LAN gossip port",
            "WAN",
            "the HTTP API",
            "DNS",
        ]
        .map(|what| all.iter().any(|w| w.contains(what)))
    };
    assert_eq!(warns(&cfg), [true; 6]);
    cfg.server = false;
    assert_eq!(warns(&cfg), [false, true, true, false, true, true]);
}

// req: AGT-001
#[test]
fn a_gossip_pool_that_is_not_where_it_is_announced_warns() {
    let own = "bind_addr = \"192.0.2.1\"";
    let any = "bind_addr = \"0.0.0.0\"\nadvertise_addr = \"192.0.2.1\"";
    // The config, and the pool, its address and the announced one of each warning.
    let rows: &[(&[&str], &[[&str; 3]])] = &[
        (&[own], &[]),
        (&[any], &[]),
        (&[own, "serf_lan = \"0.0.0.0\"\nserf_wan = \"::\""], &[]),
        (&[any, "serf_lan = \"192.0.2.1\""], &[]),
        (&[own, "serf_lan = \"::ffff:192.0.2.1\""], &[]),
        (
            &[any, "serf_lan = \"192.0.2.7\""],
            &[["LAN", "192.0.2.7", "192.0.2.1"]],
        ),
        (
            &[own, "advertise_addr = \"192.0.2.9\""],
            &[
                ["LAN", "192.0.2.1", "192.0.2.9"],
                ["WAN", "192.0.2.1", "192.0.2.9"],
            ],
        ),
        (
            &[own, "advertise_addr_wan = \"192.0.2.9\""],
            &[["WAN", "192.0.2.1", "192.0.2.9"]],
        ),
        (
            &[
                own,
                "serf_wan = \"192.0.2.7\"\nadvertise_addr_wan = \"192.0.2.7\"",
            ],
            &[],
        ),
        (
            &[own, "serf_wan = \"192.0.2.7\"\nports {\n  serf_wan = -1\n}"],
            &[],
        ),
    ];
    let tmp = tempfile::tempdir().unwrap();
    for (hcl, want) in rows {
        let mut got = start_warnings(&config(tmp.path(), "", &hcl.join("\n")));
        got.retain(|w| w.contains("announced"));
        assert_eq!(got.len(), want.len(), "{hcl:?}: {got:?}");
        for (line, parts) in got.iter().zip(*want) {
            assert!(parts.iter().all(|p| line.contains(p)), "{parts:?}: {line}");
        }
    }
}

// req: SEC-002
#[test]
fn an_open_gossip_pool_warns_on_a_public_bind() {
    const KEY: &str = "encrypt = \"dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=\"";
    const TLS: &str = "tls {\n  internal_rpc {\n    verify_incoming = true\n    verify_server_hostname = true\n  }\n}";
    let open = "bind_addr = \"0.0.0.0\"";
    let own = "bind_addr = \"127.0.0.1\"";
    let (lan, wan) = ("the LAN gossip port", "the WAN gossip port");
    // The config, the keyring files of an earlier start, and the pools that are open.
    let rows: &[(&[&str], &[&str], &[&str])] = &[
        (&[open], &[], &[lan, wan]),
        (&["bind_addr = \"::\""], &[], &[lan, wan]),
        (&[open, TLS], &[], &[lan, wan]),
        (&[own], &[], &[]),
        (&["bind_addr = \"::ffff:127.0.0.1\""], &[], &[]),
        // Each pool by its own address.
        (&[own, "serf_lan = \"0.0.0.0\""], &[], &[lan]),
        (&[own, "serf_wan = \"192.0.2.7\""], &[], &[wan]),
        (
            &[open, "serf_lan = \"127.0.0.1\"\nserf_wan = \"::1\""],
            &[],
            &[],
        ),
        (&[open, "ports {\n  serf_wan = -1\n}"], &[], &[lan]),
        (&[open, KEY], &[], &[]),
        (
            &[open, KEY, "encrypt_verify_incoming = false"],
            &[],
            &[lan, wan],
        ),
        // A keyring file counts, unless it is not read.
        (&[open], &["local"], &[wan]),
        (&[open], &["local", "remote"], &[]),
        (
            &[open, "encrypt_verify_incoming = false"],
            &["local", "remote"],
            &[lan, wan],
        ),
        (
            &[open, "disable_keyring_file = true"],
            &["local", "remote"],
            &[lan, wan],
        ),
    ];
    for (hcl, files, pools) in rows {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("serf")).unwrap();
        for stem in *files {
            let file = tmp.path().join(format!("serf/{stem}.keyring"));
            std::fs::write(file, "[]").unwrap();
        }
        let mut cfg = (*config(tmp.path(), "", &hcl.join("\n"))).clone();
        let mut got = start_warnings(&cfg);
        got.retain(|w| w.contains("any host that reaches it can join"));
        assert_eq!(got.len(), pools.len(), "{hcl:?} {files:?}: {got:?}");
        for (line, pool) in got.iter().zip(*pools) {
            assert!(line.contains(pool) && !line.contains("dW5z"), "{line}");
        }
        // A client agent has the LAN pool only.
        cfg.server = false;
        let mut got = start_warnings(&cfg);
        got.retain(|w| w.contains("any host that reaches it can join"));
        assert_eq!(got.len(), usize::from(pools.contains(&lan)), "{got:?}");
        assert!(got.iter().all(|w| w.contains(lan)), "{got:?}");
    }
}

// req: AGT-001
#[test]
fn acl_enabled_refuses_start() {
    // ruling: M4c-Q75 (amended): fail closed until ACLs exist; only "allow" or unset starts.
    let mut sim = sim(10);
    sim.client("s1", async move {
        for (enabled, policy, refused) in [
            (true, "allow", Some("acl.enabled")),
            (false, "deny", Some("acl.default_policy")),
            (false, "allow", None),
        ] {
            let tmp = tempfile::tempdir()?;
            // `load` refuses such a file already.
            let mut config = config(tmp.path(), "", "");
            let c = Arc::make_mut(&mut config);
            c.acl_enabled = enabled;
            c.acl_default_policy = policy.to_owned();
            let opts = ServerOptions::from_config(config, &SeqIdGen::default())?;
            let env = kiyome_core::Env::new(
                Arc::new(FakeClock::default()),
                Arc::new(kiyome_testkit::SeededRng::new(1)),
                Arc::new(SeqIdGen::default()),
            );
            let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
            let r = unsu_server::Server::start(TurmoilNet, listener, opts, env).await;
            match (r, refused) {
                (Err(e), Some(key)) => {
                    assert!(matches!(e, StartError::Acl(_)), "{e:?}");
                    assert!(e.to_string().contains(key), "{e}");
                }
                (Ok(s), None) => s.shutdown().await,
                (r, _) => panic!("{enabled} {policy}: {:?}", r.err()),
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn unread_reply_is_cut_after_the_client_timeout() {
    let mut sim = sim(60);
    let opts = Opts {
        hcl: "limits {\n  rpc_client_timeout = \"5s\"\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        // One `KVS.Apply` each: a session takes values of at most 4 MiB (ruling M4-Q4).
        for i in 0..8 {
            let entry = kv_set(&format!("big/{i}"), vec![b'x'; 512 << 10]);
            support::rpc(&addr(1), "KVS.Apply", &entry[1..]).await?;
        }
        let list = support::enc(&unsu_structs::KeyRequest {
            key: "big/".into(),
            ..unsu_structs::KeyRequest::default()
        });
        let mut raw = Raw::open(&addr(1)).await?;
        raw.send("KVS.List", &list).await?;
        // ruling: M4d-Q7: the write deadline is limits.rpc_client_timeout (config.md §5.7).
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(!raw.io().get_ref().is_closed());
        // From the send: one tick for the request to arrive, one for the reset to come back.
        tokio::time::sleep(Duration::from_secs(1) + 3 * TICK).await;
        // F1: cut by a reset, which only `is_closed` tells from a FIN.
        assert!(raw.io().get_ref().is_closed(), "a reset");
        let mut other = raw.stream().await?;
        let (error, body) = other.call("Status.Leader", &kiyome_rpc::EMPTY_MAP).await?;
        assert_eq!(error, "");
        assert_eq!(kiyome_codec::from_slice::<String>(&body)?, "s1:8300");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn gossip_stream_byte_is_closed_without_a_reply() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let mut raw = Raw::open(&addr(1)).await?;
        // rpc.md §1: `0x06` opens a gossip stream in Consul; ruling: M4d-Q3: unsu reads it as a
        // header that is not a map and closes the stream with no reply.
        raw.io().write_all(&[0x06]).await?;
        raw.io().flush().await?;
        let mut got = Vec::new();
        assert_eq!(raw.io().read_to_end(&mut got).await?, 0);
        let mut other = raw.stream().await?;
        let (error, body) = other.call("Status.Leader", &kiyome_rpc::EMPTY_MAP).await?;
        assert_eq!(error, "");
        assert_eq!(kiyome_codec::from_slice::<String>(&body)?, "s1:8300");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006, SEC-001
// ruling: M13-Q13
#[test]
fn the_rpc_port_has_the_new_certificate() {
    let (old, new) = (Pki::new(), Pki::new());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    let mut sim = sim(60);
    sim.client("s1", async move {
        let opts = |pki: &Pki, more: &str| {
            let hcl = format!("bootstrap = true\n{}", pki.hcl(more));
            ServerOptions::from_config(config(&path, "", &hcl), &SeqIdGen::default()).unwrap()
        };
        let first = opts(&old, "");
        let tls = first.tls.clone().unwrap();
        let replace = |more: &str| tls.replace(&opts(&new, more).tls.unwrap());
        let logs = support::capture::Logs::default();
        let server = start_with(first, &logs).await?.unwrap();
        let wait = Duration::from_secs(1);
        // Whether the connection is there and stays. The server may ping it.
        let lives = async |io: &mut kiyome_rpc::BoxIo| {
            let ended = async { while !matches!(io.read(&mut [0; 64]).await, Ok(0) | Err(_)) {} };
            tokio::time::timeout(wait, ended).await.is_err()
        };
        let dial = async |tls: Option<ClientTls>| {
            let preamble = Preamble { tls, byte: 0x04 };
            let io = kiyome_rpc::dial(&TurmoilNet, &addr(1), &preamble, wait).await;
            match io {
                Ok(mut io) => lives(&mut io).await.then_some(io),
                Err(_) => None,
            }
        };
        // Inside of 0x03 and as native TLS (rpc.md §8.4).
        let forms = |config: Arc<ClientConfig>| {
            let mut native = (*config).clone();
            native.alpn_protocols = vec![b"consul/rpc-multi".to_vec()];
            let server_name = ServerName::try_from("server.dc1.consul").unwrap();
            [(Some(0x03), config), (None, Arc::new(native))].map(|(byte, config)| {
                Some(ClientTls {
                    byte,
                    config,
                    server_name: server_name.clone(),
                })
            })
        };
        let mut plain = dial(None).await.expect("plain");
        for form in forms(old.stranger()) {
            assert!(dial(form).await.is_some());
        }
        replace("");
        for form in forms(old.stranger()) {
            assert!(dial(form).await.is_none());
        }
        let strangers = forms(new.stranger());
        for form in &strangers {
            assert!(dial(form.clone()).await.is_some());
        }
        replace("verify_incoming = true");
        assert!(dial(None).await.is_none());
        for form in strangers {
            assert!(dial(form).await.is_none());
        }
        for form in forms(new.client("client.dc1.consul")) {
            assert!(dial(form).await.is_some());
        }
        // What was there keeps its rights.
        assert!(lives(&mut plain).await);
        replace("");
        assert!(dial(None).await.is_some());
        server.shutdown().await;
        Ok(())
    });
    sim.run().unwrap();
}
