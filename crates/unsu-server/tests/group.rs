//! The Raft group ID on disk, on the wire and in the log (rulings M4d-Q88, Q94 to Q98), on
//! turmoil clusters and with raw `0x55` streams.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::{Envelope, Request, Response, read_frame, write_frame};
use kiyome_raft::openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, VoteRequest,
};
use kiyome_raft::openraft::storage::RaftLogStorage as _;
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Entry, EntryPayload, LogId, Membership, SnapshotMeta, Vote,
};
use kiyome_rpc::TurmoilNet;
use kiyome_testkit::SeqIdGen;
use support::capture::Logs;
use support::{
    Cluster, NodeOpts, Opts, PORT, TICK, addr, archive_with, config, install, kv_set, node_id,
    read_all, sim, wait_until,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use turmoil::net::TcpStream;
use unsu_rpc::{GROUP_LEN, group_hex};
use unsu_server::raft::{RAFT_BUDGET, TypeConfig, UNSU_RAFT_FRAME};
use unsu_server::{Server, ServerOptions, StartError};
use unsu_state::KvRead as _;

type Id = [u8; GROUP_LEN];

const G: Id = [0x61; GROUP_LEN];
const H: Id = [0x72; GROUP_LEN];
const ZEROS: Id = [0; GROUP_LEN];
/// A node that is in no membership.
const STRANGER: u128 = 99;
/// A term above every real one.
const HIGH: u64 = 99;
const REFUSED: &str = "Raft connection from another group refused";
const UNNAMED: &str = "Raft connection refused: this voter knows no Raft group ID";

fn group_file(dir: &Path) -> PathBuf {
    dir.join("raft").join("group")
}

fn stored(dir: &Path) -> Option<String> {
    std::fs::read_to_string(group_file(dir)).ok()
}

fn as_file(id: Id) -> String {
    format!("{}\n", group_hex(&id))
}

/// Puts a file with `id` into `dir`, as an earlier start left it.
fn leave_file(dir: &Path, id: Id) {
    std::fs::create_dir_all(dir.join("raft")).unwrap();
    std::fs::write(group_file(dir), as_file(id)).unwrap();
}

/// Sends host `i` one frame behind group ID `id`; its answer, or `None` when it closed the
/// connection without a byte.
async fn ask(
    i: usize,
    target: u128,
    id: Id,
    request: Request<TypeConfig>,
) -> Option<Response<TypeConfig>> {
    let mut s = TcpStream::connect(addr(i)).await.unwrap();
    // The server may close first: write errors are expected.
    let _ = s.write_all(&[0x55]).await;
    let _ = s.write_all(&id).await;
    let _ = write_frame(&mut s, &Envelope { target, request }).await;
    let (bytes, _) = read_all(&mut s).await;
    if bytes.is_empty() {
        return None;
    }
    Some(read_frame(&mut &bytes[..]).await.unwrap())
}

fn append(
    vote: Vote<u128>,
    prev_log_id: Option<LogId<u128>>,
    entries: Vec<Entry<TypeConfig>>,
) -> Request<TypeConfig> {
    Request::Append(AppendEntriesRequest {
        vote,
        prev_log_id,
        entries,
        leader_commit: None,
    })
}

/// An append, a vote and a snapshot chunk of `node` in `term`.
fn every_kind(term: u64, node: u128) -> [Request<TypeConfig>; 3] {
    let leader = Vote::new_committed(term, node);
    [
        append(leader, None, Vec::new()),
        Request::Vote(VoteRequest::new(Vote::new(term, node), None)),
        Request::Snapshot(InstallSnapshotRequest {
            vote: leader,
            meta: SnapshotMeta::default(),
            offset: 0,
            data: Vec::new(),
            done: false,
        }),
    ]
}

fn vote_of(s: &Server) -> Vote<u128> {
    s.metrics().borrow().vote
}

async fn wait_group(c: &Cluster, among: &[usize], id: Id) -> support::Result {
    wait_until("the group ID", || {
        let known = |i: &usize| c.server(*i).and_then(|s| s.group()) == Some(id);
        among
            .iter()
            .all(|i| known(i) && stored(&c.dir(*i)) == Some(as_file(id)))
    })
    .await
}

async fn gone(c: &Cluster, i: usize) -> support::Result {
    c.crash(i);
    wait_until("the crash", || c.server(i).is_none()).await
}

/// Starts a server on `dir`, with `bootstrap = true` or without.
async fn start_on(dir: &Path, bootstrap: bool) -> Result<Server, StartError> {
    let cfg = config(dir, "", &format!("bootstrap = {bootstrap}"));
    let opts = ServerOptions::from_config(cfg, &SeqIdGen::default())?;
    let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
    Server::start(TurmoilNet, listener, opts, support::env(1)).await
}

// req: RFT-004
#[test]
fn bootstrap_founds_a_group_before_it_votes() {
    // ruling: M4d-Q95 (a). Without the file there is no Raft group: nothing was initialised.
    let mut sim = sim(60);
    sim.client("s1", async move {
        let tmp = tempfile::tempdir()?;
        let blocked = group_file(tmp.path()).with_extension("tmp");
        std::fs::create_dir_all(&blocked)?;
        let e = start_on(tmp.path(), true).await.unwrap_err();
        assert!(matches!(e, StartError::Io(_)), "{e:?}");
        // The dropped Raft lets go of its log.
        tokio::time::sleep(Duration::from_secs(1)).await;
        std::fs::remove_dir(&blocked)?;
        let s = start_on(tmp.path(), false).await?;
        assert!(!s.raft_data().await);
        assert_eq!(s.group(), None);
        s.shutdown().await;
        let s = start_on(tmp.path(), true).await?;
        assert!(s.raft_data().await);
        assert_eq!(stored(tmp.path()), Some(as_file(s.group().unwrap())));
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004
#[test]
fn a_founder_replaces_the_id_of_a_deleted_log_and_keeps_its_own() {
    // ruling: M4d-Q95 (a): with the file's ID, the new group would pass for the live cluster's.
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    leave_file(&c.dir(1), H);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let own = c.server(1).unwrap().group().unwrap();
        assert_ne!(own, H);
        assert_eq!(stored(&c.dir(1)), Some(as_file(own)));
        // Another ID than the next start would draw, so the restart shows that it reads the file.
        gone(&c, 1).await?;
        leave_file(&c.dir(1), G);
        c.restart(1);
        c.started().await?;
        c.wait_leader(&[1]).await?;
        assert_eq!(c.server(1).unwrap().group(), Some(G));
        assert_eq!(stored(&c.dir(1)), Some(as_file(G)));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004
#[test]
fn an_id_beside_an_empty_raft_does_not_stop_a_join() {
    // ruling: M4d-Q95: any other start removes it.
    let mut sim = sim(120);
    let opts = NodeOpts {
        n: 1,
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    leave_file(&c.dir(2), H);
    let cc = c.clone();
    let logs = Logs::default();
    let lines = logs.clone();
    sim.client("test", async move {
        wait_until("both servers", || c.running().len() == 2).await?;
        let own = c.server(1).unwrap().group().unwrap();
        wait_group(&c, &[1, 2], own).await?;
        let voters = || c.server(2).unwrap().peers().len();
        wait_until("the promotion", || voters() == 2).await
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
    let lines = lines.lines();
    let removed = |l: &&String| l.contains("Raft group ID removed") && l.contains(&group_hex(&H));
    assert_eq!(lines.iter().filter(removed).count(), 1);
}

// req: RFT-004
#[test]
fn first_applied_group_entry_wins() {
    // ruling: M4d-Q95 (b).
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    let logs = Logs::default();
    let lines = logs.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        for i in c.all() {
            assert_eq!(c.server(i).unwrap().group(), None);
        }
        let leader = c.server(l).unwrap();
        for id in [G, H, G] {
            leader.propose_group(id).await?;
        }
        c.propose(&c.all(), kv_set("k", b"v".to_vec())).await?;
        c.converged(&c.all()).await?;
        wait_group(&c, &c.all(), G).await?;
        assert!(
            c.all()
                .iter()
                .all(|i| c.server(*i).unwrap().halted().is_none())
        );
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
    // The one that differs, on each server.
    let differs = |l: &&String| l.contains("differs") && l.contains(&group_hex(&H));
    assert_eq!(lines.lines().iter().filter(differs).count(), 3);
}

// req: RFT-004
#[test]
fn a_replayed_entry_restores_a_lost_file() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        c.server(l).unwrap().propose_group(G).await?;
        wait_group(&c, &c.all(), G).await?;
        // A later entry, so the first is known as committed on disk.
        c.propose(&c.all(), kv_set("k", b"v".to_vec())).await?;
        c.converged(&c.all()).await?;
        gone(&c, l).await?;
        std::fs::remove_file(group_file(&c.dir(l)))?;
        // Cut off, so no leader can give it back.
        let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
        support::isolate(l, &others);
        c.restart(l);
        c.started().await?;
        assert_eq!(c.server(l).unwrap().group(), Some(G));
        assert_eq!(stored(&c.dir(l)), Some(as_file(G)));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004, WIRE-005
#[test]
fn foreign_group_is_refused_without_an_answer() {
    // ruling: M4d-Q96.
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    let logs = Logs::default();
    let lines = logs.clone();
    let ids = std::sync::Arc::new(std::sync::OnceLock::new());
    let known = std::sync::Arc::clone(&ids);
    let seen = logs.clone();
    // 4 connections per address and 4 MiB per frame: these hold the whole Raft budget.
    for h in 1..=4 {
        sim.client(format!("h{h}"), async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let mut held = Vec::new();
            for _ in 0..4 {
                let mut io = TcpStream::connect(addr(1)).await?;
                io.write_all(&[0x55]).await?;
                io.write_all(&ZEROS).await?;
                io.write_all(&UNSU_RAFT_FRAME.to_be_bytes()).await?;
                held.push(io);
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(())
        });
    }
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        let me = s.metrics().borrow().id;
        let own = s.group().unwrap();
        known.set(own).unwrap();
        let before = vote_of(&s);
        // Before the frame arrives, and before budget is taken for it: there is none.
        wait_until("no budget", || s.raft_budget_free() == 0).await?;
        let mut io = TcpStream::connect(addr(1)).await?;
        io.write_all(&[0x55]).await?;
        io.write_all(&H).await?;
        io.write_all(&1000_u32.to_be_bytes()).await?;
        let read = tokio::time::timeout(10 * TICK, io.read(&mut [0; 1])).await?;
        assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
        let warned = seen.lines().iter().filter(|l| l.contains(REFUSED)).count();
        assert_eq!(warned, 1);
        let free = || s.raft_budget_free() == RAFT_BUDGET;
        wait_until("the budget", free).await?;
        for request in (0..4).flat_map(|_| every_kind(HIGH, STRANGER)).take(10) {
            assert!(ask(1, me, H, request).await.is_none());
        }
        // Also in the name of a member.
        for request in every_kind(HIGH, me) {
            assert!(ask(1, me, H, request).await.is_none());
        }
        assert_eq!(vote_of(&s), before);
        // The same ID is answered, a stranger's too: it may be a new member.
        for request in every_kind(0, STRANGER) {
            assert!(ask(1, me, own, request).await.is_some());
        }
        assert_eq!(vote_of(&s), before);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run()).unwrap();
    // One line for the address, with both IDs and the peer.
    let lines = lines.lines();
    let refused: Vec<_> = lines.iter().filter(|l| l.contains(REFUSED)).collect();
    assert_eq!(refused.len(), 1, "{refused:?}");
    for part in [group_hex(ids.get().unwrap()), group_hex(&H), "peer=".into()] {
        assert!(refused[0].contains(&part), "{refused:?}");
    }
}

// req: RFT-004, WIRE-005
#[test]
fn a_frame_without_an_id_needs_a_member() {
    // ruling: M4d-Q96: with one ID unknown the node in the frame's vote decides.
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let logs = Logs::default();
    let lines = logs.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let s = c.server(1).unwrap();
        let (me, member) = (node_id(1, 3), node_id(2, 3));
        let before = vote_of(&s);
        // A voter that knows none.
        for request in every_kind(HIGH, STRANGER) {
            assert!(ask(1, me, H, request).await.is_none());
        }
        // A member's, of an old term so the cluster is left alone: a refused append.
        for request in every_kind(0, member) {
            assert!(ask(1, me, H, request).await.is_some());
        }
        // Neither known: as before the ID.
        for request in every_kind(0, STRANGER) {
            assert!(ask(1, me, ZEROS, request).await.is_some());
        }
        tokio::time::sleep(10 * TICK).await;
        assert_eq!(s.group(), None);
        c.server(l).unwrap().propose_group(G).await?;
        wait_group(&c, &c.all(), G).await?;
        // One that knows its ID.
        for request in every_kind(HIGH, STRANGER) {
            assert!(ask(1, me, ZEROS, request).await.is_none());
        }
        for request in every_kind(0, member) {
            assert!(ask(1, me, ZEROS, request).await.is_some());
        }
        assert_eq!(vote_of(&s), before);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run()).unwrap();
    // One line of each kind for the address: this server lost its ID, and a foreign frame.
    let lines = lines.lines();
    for text in [UNNAMED, REFUSED] {
        let of_s1 = |l: &&String| l.contains(text);
        assert_eq!(lines.iter().filter(of_s1).count(), 1, "{text}: {lines:?}");
    }
}

// req: RFT-004
#[test]
fn a_server_that_may_be_joining_answers_all() {
    // ruling: M4d-Q96: no voter, and no ID.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let s = c.server(1).unwrap();
        let me = s.metrics().borrow().id;
        for (term, id) in [(1, ZEROS), (2, H)] {
            for request in every_kind(term, STRANGER) {
                assert!(ask(1, me, id, request).await.is_some());
            }
        }
        tokio::time::sleep(10 * TICK).await;
        assert_eq!(s.group(), None);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004
#[test]
fn short_group_header_ends_at_the_prefix_deadline() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let mut s = TcpStream::connect(addr(1)).await?;
        s.write_all(&[0x55]).await?;
        s.write_all(&G[..GROUP_LEN - 1]).await?;
        let start = tokio::time::Instant::now();
        let read = tokio::time::timeout(Duration::from_secs(10), s.read(&mut [0; 1])).await?;
        assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
        // limits.rpc_handshake_timeout, 5 s (rpc.md §8.1), for the ID and the length together.
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(5), "{took:?}");
        assert!(took <= Duration::from_secs(5) + 10 * TICK, "{took:?}");
        Ok(())
    });
    sim.run().unwrap();
}

/// The leader the joiner tests play.
const LEADER: u128 = 7;
/// Another member that can lead.
const OTHER: u128 = 8;
/// The ID of a third group.
const ZEROS_BUT_ONE: Id = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];

fn log_id(term: u64, index: u64) -> LogId<u128> {
    LogId::new(CommittedLeaderId::new(term, LEADER), index)
}

/// The first entry of a group of [`LEADER`] and [`OTHER`] with the learner `me`.
fn first_entry(me: u128) -> Entry<TypeConfig> {
    let nodes = [LEADER, OTHER, me].map(|id| (id, BasicNode::new(format!("s{id}:8300"))));
    Entry {
        log_id: LogId::default(),
        payload: EntryPayload::Membership(Membership::new(
            vec![BTreeSet::from([LEADER, OTHER])],
            BTreeMap::from(nodes),
        )),
    }
}

/// Whether host 1 answers the append `request` with success.
async fn succeeds(me: u128, id: Id, request: Request<TypeConfig>) -> bool {
    matches!(
        ask(1, me, id, request).await,
        Some(Response::Append(Ok(AppendEntriesResponse::Success)))
    )
}

// req: RFT-004
#[test]
fn joiner_takes_the_id_from_its_leader_only() {
    // ruling: M4d-Q96.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let s = c.server(1).unwrap();
        let me = s.metrics().borrow().id;
        let unknown = async |what: &str| {
            tokio::time::sleep(10 * TICK).await;
            assert_eq!(s.group(), None, "{what}");
        };
        let vote = Request::Vote(VoteRequest::new(Vote::new(1, LEADER), None));
        assert!(ask(1, me, H, vote).await.is_some());
        unknown("a vote request").await;

        let lead = |term| Vote::new_committed(term, LEADER);
        let conflict = append(lead(2), Some(log_id(1, 5)), Vec::new());
        assert!(matches!(
            ask(1, me, H, conflict).await,
            Some(Response::Append(Ok(AppendEntriesResponse::Conflict)))
        ));
        unknown("an append that conflicts").await;

        // A leader outside the membership it sends.
        let stranger = Vote::new_committed(3, STRANGER);
        let entries = vec![first_entry(me)];
        assert!(succeeds(me, H, append(stranger, None, entries)).await);
        unknown("a leader that is no member").await;

        let old = append(lead(2), Some(LogId::default()), Vec::new());
        assert!(matches!(
            ask(1, me, H, old).await,
            Some(Response::Append(Ok(AppendEntriesResponse::HigherVote(_))))
        ));
        unknown("an append of an old leader").await;

        // openraft's first heartbeat names no log ID, so its success shows no match.
        assert!(succeeds(me, H, append(lead(4), None, Vec::new())).await);
        unknown("a heartbeat that matched nothing").await;
        let conflict = append(lead(4), Some(log_id(4, 5)), Vec::new());
        assert!(matches!(
            ask(1, me, H, conflict).await,
            Some(Response::Append(Ok(AppendEntriesResponse::Conflict)))
        ));
        unknown("a conflict with a leader that is a member").await;

        let blank = Entry {
            log_id: log_id(4, 1),
            payload: EntryPayload::Blank,
        };
        let matched = append(lead(4), Some(LogId::default()), vec![blank]);
        // The ID of the connection that carried the matched append.
        assert!(succeeds(me, G, matched).await);
        wait_group(&c, &[1], G).await?;
        // From then on another group's is refused.
        let more = append(lead(5), Some(log_id(4, 1)), Vec::new());
        assert!(ask(1, me, H, more).await.is_none());
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004
#[test]
fn an_id_learned_while_a_frame_arrives_refuses_it() {
    // ruling: M4d-Q96: the frame may come long after the ID in front of it.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let s = c.server(1).unwrap();
        let me = s.metrics().borrow().id;
        // Before the ID is known: a connection of a third group whose frame is not here yet.
        let mut late = TcpStream::connect(addr(1)).await?;
        late.write_all(&[0x55]).await?;
        late.write_all(&ZEROS_BUT_ONE).await?;
        tokio::time::sleep(10 * TICK).await;

        let first = append(Vote::new_committed(2, OTHER), None, vec![first_entry(me)]);
        assert!(ask(1, me, H, first).await.is_some());
        wait_group(&c, &[1], H).await?;

        let before = vote_of(&s);
        let request = append(Vote::new_committed(HIGH, OTHER), None, Vec::new());
        let _ = write_frame(
            &mut late,
            &Envelope {
                target: me,
                request,
            },
        )
        .await;
        let (bytes, _) = read_all(&mut late).await;
        assert_eq!(bytes, b"");
        assert_eq!(vote_of(&s), before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004
#[test]
fn the_leader_is_answered_when_the_file_cannot_be_written() {
    // ruling: M4d-Q95: the ID stays known, so the server is in the group until it restarts.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    let logs = Logs::default();
    let lines = logs.clone();
    sim.client("test", async move {
        c.started().await?;
        let s = c.server(1).unwrap();
        let me = s.metrics().borrow().id;
        std::fs::create_dir(group_file(&c.dir(1)).with_extension("tmp"))?;
        let first = append(Vote::new_committed(1, LEADER), None, vec![first_entry(me)]);
        assert!(succeeds(me, G, first).await);
        wait_until("the ID", || s.group() == Some(G)).await?;
        assert_eq!(stored(&c.dir(1)), None);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run()).unwrap();
    let lines = lines.lines();
    assert!(lines.iter().any(|l| l.contains("Raft group ID not stored")));
    let taken = |l: &&String| l.contains("Raft group ID taken") && l.contains(&group_hex(&G));
    assert_eq!(lines.iter().filter(taken).count(), 1);
}

// req: RFT-004, RFT-003
#[test]
fn restore_and_install_leave_the_id() {
    // ruling: M4d-Q98.
    let mut sim = sim(300);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let all = c.all();
        let l = c.wait_leader(&all).await?;
        c.server(l).unwrap().propose_group(G).await?;
        wait_group(&c, &all, G).await?;
        let last = |i: usize| c.server(i).unwrap().metrics().borrow().last_log_index;
        let purged = |i: usize| c.server(i).unwrap().metrics().borrow().purged;
        let past = async |among: &[usize], index: Option<u64>, key: &str| {
            for n in 0.. {
                if among.iter().all(|i| purged(*i).map(|p| p.index) >= index) {
                    break;
                }
                c.propose(among, kv_set(&format!("{key}{n}"), b"v".to_vec()))
                    .await?;
            }
            support::Result::Ok(())
        };
        // The entry is gone from every log: a replay cannot give the ID back.
        past(&all, last(l), "a").await?;
        c.converged(&all).await?;
        // A follower without its file that is caught up by an install takes it from its leader.
        let behind = all.iter().copied().find(|i| *i != l).unwrap();
        let others: Vec<_> = all.iter().copied().filter(|i| *i != behind).collect();
        let its_last = last(behind);
        gone(&c, behind).await?;
        std::fs::remove_file(group_file(&c.dir(behind)))?;
        past(&others, its_last.map(|i| i + 1), "b").await?;
        c.restart(behind);
        c.started().await?;
        c.converged(&all).await?;
        wait_group(&c, &all, G).await?;
        // The archive of another cluster replaces the state, not the ID.
        let l = c.wait_leader(&all).await?;
        let archive = archive_with(500, &[("other".into(), b"v".to_vec())]);
        let mut restored = unsu_fsm::Fsm::new();
        restored.restore(&archive[..])?;
        c.server(l).unwrap().restore(archive).await?;
        let snap = c.converged(&all).await?;
        assert_eq!(**snap, **restored.snapshot());
        wait_group(&c, &all, G).await?;
        Ok(())
    });
    cc.run(&mut sim);
}

/// The files of `dir/raft` but the Raft store, which each open rewrites.
fn raft_files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut dirs = vec![dir.join("raft")];
    while let Some(dir) = dirs.pop() {
        for e in std::fs::read_dir(dir).unwrap() {
            let path = e.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if !path.ends_with("raft.redb") {
                found.insert(path.clone(), std::fs::read(path).unwrap());
            }
        }
    }
    found
}

/// Deletes the Raft store below `dir` and checks that every start is refused and changes nothing.
async fn refused_without_its_log(dir: &Path) -> support::Result {
    std::fs::remove_file(dir.join("raft/raft.redb"))?;
    let _ = std::fs::remove_file(dir.join("node-id"));
    // Left by an interrupted write: a start that goes on removes them.
    for stray in ["staging", "0.snap", "1.json.tmp"] {
        std::fs::write(dir.join("raft/snapshots").join(stray), b"stray")?;
    }
    let before = raft_files(dir);
    // The refused start leaves an empty store, which is refused as a missing one is.
    for bootstrap in [true, false, true] {
        let e = start_on(dir, bootstrap).await.unwrap_err();
        assert!(matches!(e, StartError::LogLost), "{e:?}");
        let text = e.to_string();
        for part in [
            "neither a vote nor a log entry",
            "first start the others: once they have a leader, remove this server",
            "raft/snapshots/*.snap",
        ] {
            assert!(text.contains(part), "{text}");
        }
    }
    assert_eq!(raft_files(dir), before);
    assert!(!dir.join("node-id").exists());
    Ok(())
}

// req: RFT-004, RFT-003
#[test]
fn a_founder_without_its_log_is_refused_and_the_cluster_goes_on() {
    // ruling: M4d-Q113: its snapshot is from when it was the only voter, and `raft/group` holds
    // the live cluster's ID. Started, it led itself and stopped the live leader.
    let mut sim = sim(600);
    let opts = NodeOpts {
        n: 1,
        hcl: "raft_snapshot_threshold = 60\nraft_trailing_logs = 0".into(),
        start_after: vec![
            Duration::ZERO,
            Duration::from_secs(40),
            Duration::from_secs(40),
        ],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.wait_leader(&[1]).await?;
        for i in 0..70 {
            c.propose(&[1], kv_set(&format!("alone{i}"), b"v".to_vec()))
                .await?;
        }
        let voters = |i: usize| c.server(i).map_or(0, |s| s.peers().len());
        wait_until("a snapshot", || {
            let s = c.server(1).unwrap();
            let snapshot = s.metrics().borrow().snapshot;
            snapshot.is_some()
        })
        .await?;
        wait_until("three voters", || (1..=3).all(|i| voters(i) == 3)).await?;
        c.propose(&[1, 2, 3], kv_set("acked", b"v".to_vec()))
            .await?;
        c.converged(&[1, 2, 3]).await?;
        c.shutdown_node(1, false).await?;
        c.crash(1);
        c.wait_leader(&[2, 3]).await?;
        assert!(stored(&c.dir(1)).is_some());
        refused_without_its_log(&c.dir(1)).await?;
        c.propose(&[2, 3], kv_set("later", b"v".to_vec())).await?;
        let state = c.converged(&[2, 3]).await?;
        assert!(state.kv_get("acked").0.is_some() && state.kv_get("later").0.is_some());

        // The way out for a cluster that is gone as a whole.
        let newest = raft_files(&c.dir(1))
            .into_iter()
            .rfind(|(f, _)| f.extension().is_some_and(|e| e == "snap"));
        let empty = tempfile::tempdir()?;
        let s = start_on(empty.path(), true).await?;
        wait_until("the new leader", || s.leadership().borrow().is_some()).await?;
        s.restore(newest.unwrap().1).await?;
        assert!(s.reader().snapshot().kv_get("alone0").0.is_some());
        s.shutdown().await;
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004, RFT-003
#[test]
fn a_follower_without_its_log_is_refused() {
    // ruling: M4d-Q113: it could vote a second time in a term.
    let mut sim = sim(300);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let f = c.all().into_iter().find(|i| *i != l).unwrap();
        for i in 0..15 {
            c.propose(&c.all(), kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        let snapshot = || c.server(f).unwrap().metrics().borrow().snapshot;
        wait_until("a snapshot", || snapshot().is_some()).await?;
        gone(&c, f).await?;
        refused_without_its_log(&c.dir(f)).await
    });
    cc.run(&mut sim);
}

// req: RFT-004, RFT-003
#[test]
fn a_server_with_its_log_starts_after_a_purge_and_a_restore() {
    // ruling: M4d-Q113: a healthy server is never refused.
    let mut sim = sim(300);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let purged = || c.server(1).unwrap().metrics().borrow().purged;
        for i in 0.. {
            if purged().is_some() {
                break;
            }
            c.propose(&[1], kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        gone(&c, 1).await?;
        c.restart(1);
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let archive = archive_with(500, &[("other".into(), b"v".to_vec())]);
        c.server(1).unwrap().restore(archive).await?;
        gone(&c, 1).await?;
        c.restart(1);
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        assert!(s.reader().snapshot().kv_get("other").0.is_some());
        Ok(())
    });
    cc.run(&mut sim);
}

/// The append of the blank entry after a snapshot of `index`, from the same leader.
fn next_entry(term: u64, index: u64) -> Request<TypeConfig> {
    let entry = Entry {
        log_id: log_id(term, index + 1),
        payload: EntryPayload::Blank,
    };
    let vote = Vote::new_committed(term, LEADER);
    append(vote, Some(log_id(term, index)), vec![entry])
}

// req: RFT-004, RFT-003
#[test]
fn a_server_starts_at_each_crash_around_its_first_install() {
    // ruling: M4d-Q113: a healthy server is never refused. The vote is on disk before the first
    // snapshot is, so no crash leaves a snapshot alone.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let me = c.server(1).unwrap().metrics().borrow().id;
        let snapshot = || Request::Snapshot(install(LEADER, HIGH, 9, &[LEADER, OTHER]));
        // The install fails where it writes the pair.
        let (dir, away) = (c.snapshots(1), c.dir(1).join("away"));
        std::fs::rename(&dir, &away)?;
        let _ = ask(1, me, G, snapshot()).await;
        assert!(c.server(1).unwrap().halted().is_some());
        gone(&c, 1).await?;
        std::fs::rename(&away, &dir)?;
        c.restart(1);
        c.started().await?;
        let s = c.server(1).unwrap();
        assert_eq!(vote_of(&s), Vote::new_committed(HIGH, LEADER));
        assert!(s.metrics().borrow().snapshot.is_none());
        drop(s);
        // Right after the install, then with only the vote or only the purge mark in the store.
        assert!(ask(1, me, G, snapshot()).await.is_some());
        for only in ["all", "vote", "purge mark"] {
            gone(&c, 1).await?;
            if only != "all" {
                let store = c.dir(1).join("raft/raft.redb");
                std::fs::remove_file(&store)?;
                let mut store = RedbLogStore::<TypeConfig>::open(store)?;
                if only == "vote" {
                    let vote = Vote::new_committed(HIGH, LEADER);
                    store.save_vote(&vote).await?;
                } else {
                    store.purge(log_id(HIGH, 9)).await?;
                }
            }
            c.restart(1);
            c.started().await?;
            let state = c.server(1).unwrap().reader().snapshot();
            assert!(state.kv_get("installed").0.is_some());
        }
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004
#[test]
fn a_joiner_takes_the_id_with_its_first_install() {
    // ruling: M4d-Q96 (amended): the server had this node ID before, and the leader joined after
    // the snapshot was built. After the install it is a voter that does not know its leader.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let me = c.server(1).unwrap().metrics().borrow().id;
        let voters = [me, OTHER];
        // In two chunks: the first proves nothing.
        let mut rest = install(LEADER, HIGH, 9, &voters);
        let mut first = install(LEADER, HIGH, 9, &voters);
        rest.data = first.data.split_off(20);
        rest.offset = 20;
        first.done = false;
        assert!(ask(1, me, G, Request::Snapshot(first)).await.is_some());
        assert_eq!(c.server(1).unwrap().group(), None);
        assert!(ask(1, me, G, Request::Snapshot(rest)).await.is_some());
        // Known and stored once the answer is there: a crash right after it loses nothing.
        assert_eq!(stored(&c.dir(1)), Some(as_file(G)));
        gone(&c, 1).await?;
        c.restart(1);
        c.started().await?;
        assert_eq!(c.server(1).unwrap().group(), Some(G));
        assert!(succeeds(me, G, next_entry(HIGH, 9)).await);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004
#[test]
fn a_joiner_takes_the_id_with_the_entry_that_makes_it_a_voter() {
    // ruling: M4d-Q96 (amended): as above, but the leader sends its whole log. The first batch
    // ends before the entry that names the leader.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let me = c.server(1).unwrap().metrics().borrow().id;
        let lead = Vote::new_committed(5, LEADER);
        let nodes = [me, OTHER].map(|id| (id, BasicNode::new(format!("s{id}:8300"))));
        let members = Membership::new(vec![BTreeSet::from([me, OTHER])], BTreeMap::from(nodes));
        let mut first = first_entry(me);
        first.payload = EntryPayload::Membership(members);
        // Entries that leave it no voter prove nothing.
        let blank = |index| Entry {
            log_id: log_id(1, index),
            payload: EntryPayload::Blank,
        };
        assert!(succeeds(me, G, append(lead, None, vec![blank(0)])).await);
        assert_eq!(c.server(1).unwrap().group(), None);
        first.log_id = log_id(1, 1);
        assert!(succeeds(me, G, append(lead, Some(log_id(1, 0)), vec![first])).await);
        // The next one names nobody: it is answered.
        let next = append(lead, Some(log_id(1, 1)), vec![blank(2)]);
        assert!(succeeds(me, G, next).await);
        wait_group(&c, &[1], G).await
    });
    sim.run().unwrap();
}

// req: RFT-004
#[test]
fn an_install_that_changes_nothing_gives_no_id() {
    // ruling: M4d-Q96 (amended).
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let me = c.server(1).unwrap().metrics().borrow().id;
        let group = || c.server(1).unwrap().group();
        // A learner that got its snapshot from a leader that knew no ID.
        let snapshot = install(LEADER, 5, 9, &[LEADER, OTHER]);
        assert!(
            ask(1, me, ZEROS, Request::Snapshot(snapshot))
                .await
                .is_some()
        );
        assert_eq!(group(), None);
        // Answered with success, but skipped: older than what is here, the same, of an older term.
        for (term, index) in [(5, 8), (5, 9), (4, 20)] {
            let mut snapshot = install(LEADER, term, index, &[LEADER, OTHER]);
            if term == 5 {
                snapshot.vote = Vote::new_committed(6, LEADER);
            }
            // Another group can have built it at the same log ID.
            snapshot.meta.snapshot_id = format!("0-{term}-{index}-2");
            let answer = ask(1, me, H, Request::Snapshot(snapshot)).await;
            assert!(matches!(answer, Some(Response::Snapshot(Ok(_)))), "{index}");
            assert_eq!(group(), None, "{term} {index}");
        }
        // Refused: the archive does not read. Raft stops, as after every failed install.
        let mut snapshot = install(LEADER, 7, 30, &[LEADER, OTHER]);
        snapshot.data = b"no archive".to_vec();
        let answer = ask(1, me, H, Request::Snapshot(snapshot)).await;
        assert!(!matches!(answer, Some(Response::Snapshot(Ok(_)))));
        assert!(c.server(1).unwrap().halted().is_some());
        assert_eq!((group(), stored(&c.dir(1))), (None, None));
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004
#[test]
fn a_voter_without_an_id_takes_none_from_an_install() {
    // ruling: M4d-Q96: a voter's rule stays. Its members are itself and OTHER.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let me = c.server(1).unwrap().metrics().borrow().id;
        let group = || c.server(1).unwrap().group();
        let first = install(LEADER, 5, 9, &[me, OTHER]);
        assert!(ask(1, me, ZEROS, Request::Snapshot(first)).await.is_some());
        // LEADER is no member: not even answered.
        let foreign = install(LEADER, 6, 20, &[me, LEADER]);
        assert!(ask(1, me, H, Request::Snapshot(foreign)).await.is_none());
        assert_eq!(group(), None);
        // OTHER is one: answered.
        let mut known = install(LEADER, 6, 20, &[me, OTHER]);
        known.vote = Vote::new_committed(6, OTHER);
        assert!(ask(1, me, G, Request::Snapshot(known)).await.is_some());
        assert_eq!(group(), None);
        // Nor do its entries that take it out of the membership: this server was a voter before.
        let nodes = [me, LEADER].map(|id| (id, BasicNode::new(format!("s{id}:8300"))));
        let members = Membership::new(vec![BTreeSet::from([me, LEADER])], BTreeMap::from(nodes));
        let entry = Entry {
            log_id: log_id(6, 21),
            payload: EntryPayload::Membership(members),
        };
        let vote = Vote::new_committed(6, OTHER);
        let entries = append(vote, Some(log_id(6, 20)), vec![entry]);
        assert!(succeeds(me, H, entries).await);
        assert_eq!(group(), None);
        // The append of a leader that is a member gives it, as before.
        let vote = Vote::new_committed(7, LEADER);
        assert!(succeeds(me, G, append(vote, Some(log_id(6, 21)), Vec::new())).await);
        wait_group(&c, &[1], G).await
    });
    sim.run().unwrap();
}
