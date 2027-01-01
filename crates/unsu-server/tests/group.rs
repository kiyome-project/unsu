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

use kiyome_gossip::{MemberStatus, Pool, TurmoilTransport};
use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::{Envelope, Request, Response, read_frame, write_frame};
use kiyome_raft::openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, VoteRequest,
};
use kiyome_raft::openraft::storage::RaftLogStorage as _;
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Entry, EntryPayload, LogId, Membership, SnapshotMeta, Vote,
};
use kiyome_rpc::{CallError, TurmoilNet};
use kiyome_testkit::SeqIdGen;
use support::capture::Logs;
use support::{
    Cluster, NodeOpts, Opts, PORT, Raw, SERF_LAN, TICK, addr, alive, archive_with, call, config,
    enc, install, kv_set, node_id, node_uuid, read_all, register, rpc, session_create, sim,
    snapshot_call, snapshot_header, transfer_leader, wait_until, within,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_util::sync::CancellationToken;
use turmoil::net::TcpStream;
use unsu_rpc::{GROUP_LEN, Target, group_hex};
use unsu_server::raft::{RAFT_BUDGET, TypeConfig, UNSU_RAFT_FRAME};
use unsu_server::{GROUP_TAG, Server, ServerOptions, StartError, gossip_options};
use unsu_state::KvRead as _;
use unsu_structs::go::duration::parse_go;
use unsu_structs::{DirEntry, KVSRequest, KeyRequest, RaftStats};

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

const OUTDATED: &str = "Raft connection closed: this server is joining, and follows another leader \
                        with a higher vote; if this lasts, empty its data directory";

fn group_file(dir: &Path) -> PathBuf {
    dir.join("raft").join("group")
}

fn stored(dir: &Path) -> Option<String> {
    std::fs::read_to_string(group_file(dir)).ok()
}

fn as_file(id: Id) -> String {
    format!("{}\n", group_hex(&id))
}

/// Puts a file with `id` into `dir`, beside the log there or an empty one, as a start that died
/// left it.
fn leave_file(dir: &Path, id: Id) {
    std::fs::create_dir_all(dir.join("raft")).unwrap();
    drop(RedbLogStore::<TypeConfig>::open(dir.join("raft/raft.redb")).unwrap());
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

/// An append, a vote, the question before one and a snapshot chunk of `node` in `term`.
fn every_kind(term: u64, node: u128) -> [Request<TypeConfig>; 4] {
    let leader = Vote::new_committed(term, node);
    let vote = || VoteRequest::new(Vote::new(term, node), None);
    [
        append(leader, None, Vec::new()),
        Request::Vote(vote()),
        Request::PreVote(vote()),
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
fn a_founder_replaces_an_id_beside_an_empty_log_and_keeps_its_own() {
    // ruling: M4d-Q95 (a): the ID of a start that died before it initialised Raft.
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

// One of the two voters left does not know its group ID, and the leader that both followed is no
// member any more. Each needs the other, so the question must name its sender, as a vote does.
// req: RFT-004, WIRE-005
#[test]
fn two_voters_elect_when_one_knows_no_id_and_the_last_leader_was_removed() {
    // ruling: M8-Q27
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cluster = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        gone(&c, rest[0]).await?;
        std::fs::write(group_file(&c.dir(rest[0])), as_file(G))?;
        c.restart(rest[0]);
        c.started().await?;
        c.server(l).unwrap().remove_server(node_id(l, 3)).await?;
        c.converged(&rest).await?;
        gone(&c, l).await?;
        assert_eq!(c.server(rest[0]).unwrap().group(), Some(G));
        assert_eq!(c.server(rest[1]).unwrap().group(), None);
        c.wait_leader(&rest).await?;
        Ok(())
    });
    cluster.run(&mut sim);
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

        // ruling: M4d-Q96 (amended): it may lead another group, so it hears of no higher vote.
        for _ in 0..2 {
            let old = append(lead(2), Some(LogId::default()), Vec::new());
            assert!(ask(1, me, H, old).await.is_none());
        }
        let [.., chunk] = every_kind(2, LEADER);
        assert!(ask(1, me, H, chunk).await.is_none());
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
    let logs = Logs::default();
    tracing::subscriber::with_default(logs.clone(), || sim.run()).unwrap();
    // Once per peer.
    let lines = logs.lines();
    let told = |l: &&String| l.contains(OUTDATED);
    assert_eq!(lines.iter().filter(told).count(), 1, "{lines:?}");
}

// req: API-006, RFT-005
#[test]
fn only_an_accepted_request_of_a_leader_is_a_contact() {
    // ruling: M5-Q9.
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        let me = c.server(1).unwrap().metrics().borrow().id;
        let contact = async || {
            let stats: RaftStats = call(&addr(1), "Status.RaftStats").await;
            stats.last_contact
        };
        let age = async || parse_go(&contact().await).unwrap();
        let lead = |term| Vote::new_committed(term, LEADER);
        let vote = |term| Request::Vote(VoteRequest::new(Vote::new(term, LEADER), None));
        assert!(ask(1, me, G, vote(1)).await.is_some());
        assert_eq!(contact().await, "never");

        // The leader that gives the group ID, so that a refusal is answered from here on.
        assert!(succeeds(me, G, append(lead(4), None, vec![first_entry(me)])).await);
        wait_group(&c, &[1], G).await?;
        let second = Duration::from_secs(1);
        assert!(age().await < second);
        tokio::time::sleep(second).await;
        let deposed = append(lead(2), None, Vec::new());
        assert!(matches!(
            ask(1, me, G, deposed).await,
            Some(Response::Append(Ok(AppendEntriesResponse::HigherVote(_))))
        ));
        assert!(age().await >= second, "an append of a deposed leader");
        let [.., chunk] = every_kind(2, LEADER);
        assert!(matches!(
            ask(1, me, G, chunk).await,
            Some(Response::Snapshot(Ok(r))) if r.vote == lead(4)
        ));
        assert!(age().await >= second, "a snapshot of a deposed leader");

        // Its log does not match, but it leads.
        let conflict = append(lead(4), Some(log_id(4, 5)), Vec::new());
        assert!(matches!(
            ask(1, me, G, conflict).await,
            Some(Response::Append(Ok(AppendEntriesResponse::Conflict)))
        ));
        assert!(age().await < second, "a conflict");
        tokio::time::sleep(second).await;
        let [.., chunk] = every_kind(4, LEADER);
        assert!(matches!(
            ask(1, me, G, chunk).await,
            Some(Response::Snapshot(Ok(_)))
        ));
        assert!(age().await < second, "a snapshot chunk");
        tokio::time::sleep(second).await;
        assert!(ask(1, me, G, vote(9)).await.is_some());
        assert!(age().await >= second, "a vote request");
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
        // Answered with success, but skipped: older than what is here, the same.
        for (term, index) in [(5, 8), (5, 9)] {
            let mut snapshot = install(LEADER, term, index, &[LEADER, OTHER]);
            snapshot.vote = Vote::new_committed(6, LEADER);
            // Another group can have built it at the same log ID.
            snapshot.meta.snapshot_id = format!("0-{term}-{index}-2");
            let answer = ask(1, me, H, Request::Snapshot(snapshot)).await;
            assert!(matches!(answer, Some(Response::Snapshot(Ok(_)))), "{index}");
            assert_eq!(group(), None, "{term} {index}");
        }
        // ruling: M4d-Q96 (amended): an older leader is told of no higher vote.
        let old = install(LEADER, 4, 20, &[LEADER, OTHER]);
        assert!(ask(1, me, H, Request::Snapshot(old)).await.is_none());
        assert_eq!(group(), None);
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

const LOST: &str = "this server lost its Raft group ID, and others in the group have theirs: \
                    transfer leadership, or stop this server until another one leads";
/// Every log is purged soon ([`Cluster::purge`]).
const PURGES: &str = "raft_snapshot_threshold = 10\nraft_trailing_logs = 0";

fn group_of(c: &Cluster, i: usize) -> Option<Id> {
    c.server(i).and_then(|s| s.group())
}

/// Waits until `among` all know and have stored one ID, and returns it.
async fn one_group(c: &Cluster, among: &[usize]) -> support::Result<Id> {
    let mut id = None;
    wait_until("one group ID", || {
        id = group_of(c, among[0]);
        id.is_some_and(|id| {
            let has = |i: &usize| group_of(c, *i) == Some(id);
            among
                .iter()
                .all(|i| has(i) && stored(&c.dir(*i)) == Some(as_file(id)))
        })
    })
    .await?;
    Ok(id.unwrap())
}

/// The node IDs of the membership of host `i`, and which of them vote.
fn membership(c: &Cluster, i: usize) -> (BTreeSet<u128>, BTreeSet<u128>) {
    c.server(i)
        .map(|s| {
            let m = s.metrics();
            let m = m.borrow();
            let m = m.membership_config.membership();
            (
                m.nodes().map(|(id, _)| *id).collect(),
                m.voter_ids().collect(),
            )
        })
        .unwrap_or_default()
}

/// The `unsu_group` tag that host `at` sees of the alive host `of`.
fn tag_of(c: &Cluster, at: usize, of: usize) -> Option<String> {
    let members = c.node(at)?.membership().lan().members();
    let name = support::host(of);
    let m = members
        .into_iter()
        .find(|m| m.name == name && m.status == MemberStatus::Alive)?;
    m.tags.get(GROUP_TAG).cloned()
}

/// Starts the leader of `c` again without its `raft/group`; its log is purged. It goes on
/// leading, as its stored vote is its own, and knows no ID. Returns it, never server 1.
async fn leads_without_its_id(c: &Cluster) -> support::Result<usize> {
    let mut l = c.wait_leader(&c.all()).await?;
    while l == 1 {
        transfer_leader(l).await?;
        l = c.wait_leader(&c.all()).await?;
    }
    gone(c, l).await?;
    std::fs::remove_file(group_file(&c.dir(l)))?;
    c.restart(l);
    c.started().await?;
    assert_eq!((c.wait_leader(&c.all()).await?, group_of(c, l)), (l, None));
    Ok(l)
}

// req: RFT-004
#[test]
fn expect_3_agrees_on_one_group_id() {
    // ruling: M4d-Q95: named by the log, as `bootstrap_expect` founds no group on its own.
    let mut sim = sim(200);
    let opts = NodeOpts {
        n: 3,
        expect: 3,
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let all = c.all();
        c.wait_leader(&all).await?;
        within(Duration::from_secs(5), "one group ID", || {
            let first = group_of(&c, 1);
            first.is_some() && all.iter().all(|i| group_of(&c, *i) == first)
        })
        .await?;
        let id = one_group(&c, &all).await?;
        // ruling: M4d-Q97: each announces it, and keeps its other tags.
        within(Duration::from_secs(5), "the tags", || {
            let sees = |at: usize| (1..=3).all(|of| tag_of(&c, at, of) == Some(group_hex(&id)));
            all.iter().all(|at| sees(*at))
        })
        .await?;
        let members = c.node(1).unwrap().membership().lan().members();
        assert!(members.iter().all(|m| m.tags["role"] == "consul"));
        for i in &all {
            c.restart_node(*i);
        }
        wait_until("the restarts", || all.iter().all(|i| c.starts(*i) == 2)).await?;
        // From the first moment.
        assert!(all.iter().all(|i| group_of(&c, *i) == Some(id)));
        c.wait_leader(&all).await?;
        c.propose(&all, kv_set("k", b"v".to_vec())).await?;
        c.converged(&all).await?;
        assert_eq!(one_group(&c, &all).await?, id);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004
#[test]
fn a_joining_server_takes_the_id() {
    // Through the log, also with a leader change; and through a snapshot of several chunks, each
    // behind a heartbeat (ruling M4d-Q114).
    const CHUNK: u64 = 256;
    for (leader_changes, purged) in [(false, false), (true, false), (false, true)] {
        let mut sim = sim(200);
        let opts = NodeOpts {
            n: 3,
            hcl: if purged { PURGES } else { "" }.into(),
            start_after: [0, 0, 0, 20].map(Duration::from_secs).to_vec(),
            chunk_bytes: Some(CHUNK),
            ..NodeOpts::default()
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        c.add_node(&mut sim, &opts);
        let cc = c.clone();
        sim.client("test", async move {
            let l = c.wait_leader(&[1, 2, 3]).await?;
            let id = one_group(&c, &[1, 2, 3]).await?;
            if purged {
                c.purge(&[1, 2, 3]).await?;
            }
            let s4 = node_uuid(4).as_u128();
            wait_until("the join", || membership(&c, l).0.contains(&s4)).await?;
            if leader_changes {
                transfer_leader(l).await?;
                wait_until("another leader", || {
                    c.leader(&[1, 2, 3]).is_some_and(|now| now != l)
                })
                .await?;
            }
            wait_group(&c, &[1, 2, 3, 4], id).await?;
            wait_until("its tag", || tag_of(&c, 1, 4) == Some(group_hex(&id))).await?;
            wait_until("the promotion", || membership(&c, 4).1.contains(&s4)).await?;
            if purged {
                let sizes = std::fs::read_dir(c.snapshots(4))?.map(|e| {
                    let path = e.unwrap().path();
                    let snap = path.extension().is_some_and(|x| x == "snap");
                    if snap {
                        path.metadata().unwrap().len()
                    } else {
                        0
                    }
                });
                assert!(sizes.max().unwrap() > 3 * CHUNK);
            }
            Ok(())
        });
        cc.run(&mut sim);
    }
}

// req: RFT-004, RFT-005
#[test]
fn rebuilt_server_without_bootstrap_joins_again() {
    let mut sim = sim(300);
    let opts = NodeOpts {
        n: 3,
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let all = c.all();
        c.wait_leader(&all).await?;
        let id = one_group(&c, &all).await?;
        // Host 1 is the one the others join: any other joins by itself.
        let new = uuid::Uuid::from_u128(0xbeef);
        c.replace_node(3, new);
        wait_until("the new start", || c.starts(3) == 2).await?;
        assert_eq!(group_of(&c, 3), None);
        let voter = |i: &usize| membership(&c, *i).1.contains(&new.as_u128());
        within(Duration::from_secs(120), "the promotion", || {
            all.iter().all(voter)
        })
        .await?;
        assert_eq!(one_group(&c, &all).await?, id);
        Ok(())
    });
    cc.run(&mut sim);
}

/// What the cluster is like when its server 1 comes back empty.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Beside {
    /// Every server knows the group's ID.
    Named,
    /// Formed by `bootstrap_expect`, server 1 lost right after the first leader and rebuilt once
    /// the others see each other's tag.
    Formed,
    /// The same, but rebuilt in the same instant: gossip has not told that the others are in a
    /// group.
    Forming,
    /// Its leader lost `raft/group`, and no log names the group.
    Unnamed,
}

/// The `serfHealth` status of `node` in the catalog of server `i`.
fn serf_health(c: &Cluster, i: usize, node: &str) -> Option<String> {
    let snap = c.server(i)?.reader().snapshot();
    let mut checks = snap.node_checks(node);
    let check = checks.find(|k| k.check_id == "serfHealth")?;
    Some(check.status.clone())
}

/// Writes `key0` to `key99` to the servers `among`.
async fn write_keys(c: &Cluster, among: &[usize]) -> support::Result {
    for i in 0..100 {
        let key = format!("key{i}");
        c.propose(among, kv_set(&key, b"v".to_vec())).await?;
    }
    c.converged(among).await?;
    Ok(())
}

/// Whether both groups cleaned up at the end of [`rebuilt_beside`]: the old Raft entry of
/// server 1 is `gone`, and its `serfHealth` is critical.
fn cleaned_up(c: &Cluster, beside: Beside, new_id: bool, gone: bool) {
    // The stray's own cleanup drops what it added.
    assert_eq!(membership(c, 1).0.len(), 1, "{beside:?}");
    // A leader without an ID sees under the old node ID a server that answers.
    let blind = beside == Beside::Unnamed && !new_id;
    assert_eq!(gone, !blind, "{beside:?}, new ID {new_id}");
    let health = serf_health(c, c.leader(&[2, 3]).unwrap(), "s1");
    match beside {
        // ruling: M4d-Q97: it cannot tell, and takes it for a server of its own group.
        Beside::Unnamed => assert_eq!(health.as_deref(), Some("passing")),
        Beside::Named => assert_eq!(health.as_deref(), Some("critical")),
        // It may never have been in the catalog.
        _ => assert_ne!(health.as_deref(), Some("passing")),
    }
}

/// Writes `key` through the one of `others` that does not lead. When their leader is `unnamed` it
/// refuses that, and `key` goes to it directly.
async fn write_later(c: &Cluster, others: [usize; 2], key: &str, unnamed: bool) -> support::Result {
    let write = kv_set(key, b"v".to_vec());
    let l = c.leader(&others).unwrap();
    let follower = others.into_iter().find(|i| *i != l).unwrap();
    // Not the thread's pool: it does not outlive a simulation, and these tests run two.
    let mut raw = Raw::open(&addr(follower)).await?;
    let (error, _) = raw.call("KVS.Apply", &write[1..]).await?;
    if !unnamed {
        assert_eq!(error, "", "{key}");
        return Ok(());
    }
    // ruling: M4d-Q118: it cannot show that it is in the follower's group.
    assert!(error.ends_with("No cluster leader"), "{key}: {error}");
    c.propose(&others, write).await?;
    Ok(())
}

fn rebuilt_beside(beside: Beside, new_id: bool) {
    let mut sim = sim(600);
    let formed = matches!(beside, Beside::Formed | Beside::Forming);
    // Server 1 joins the others again.
    let join = ["s2", "s3"].map(|h| format!("\"{}\"", sim.lookup(h)));
    let opts = NodeOpts {
        n: 3,
        expect: if formed { 3 } else { 0 },
        hcl: if beside == Beside::Unnamed {
            PURGES
        } else {
            ""
        }
        .into(),
        host_hcl: vec![format!("retry_join = [{}]", join.join(", "))],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    let logs = Logs::default();
    let lines = logs.clone();
    sim.client("test", async move {
        let (all, others) = (c.all(), [2, 3]);
        if formed {
            wait_until("the first leader", || {
                let leads = |s: Server| s.leadership().borrow().is_some();
                all.iter().any(|i| c.server(*i).is_some_and(leads))
            })
            .await?;
        } else {
            c.wait_leader(&all).await?;
            one_group(&c, &all).await?;
            write_keys(&c, &all).await?;
        }
        let mut unnamed = None;
        if beside == Beside::Unnamed {
            c.purge(&all).await?;
            c.converged(&all).await?;
            unnamed = Some(leads_without_its_id(&c).await?);
        }
        let id = if new_id {
            uuid::Uuid::from_u128(0xbeef)
        } else {
            node_uuid(1)
        };
        let starts = c.starts(1);
        if beside == Beside::Formed {
            gone(&c, 1).await?;
            let sees = |at, of| tag_of(&c, at, of).is_some();
            wait_until("the marks", || sees(2, 3) && sees(3, 2)).await?;
        }
        c.replace_node_bootstrapping(1, id);
        wait_until("the new start", || c.starts(1) > starts).await?;
        if formed {
            write_keys(&c, &others).await?;
        }
        let alone = BTreeSet::from([id.as_u128()]);
        c.wait_leader(&others).await?;
        c.wait_leader(&[1]).await?;
        let foreign = group_of(&c, 1).unwrap();
        wait_until("one pool", || (1..=3).all(|i| alive(&c, i) == 3)).await?;
        let mut gone = false;
        for second in 0..120 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let what = format!("{beside:?}, new ID {new_id}, {second} s");
            assert!(c.leader(&others).is_some(), "{what}");
            assert_eq!(c.leader(&[1]), Some(1), "{what}");
            let (nodes, voters) = membership(&c, 1);
            assert_eq!(voters, alone, "{what}");
            // The tag of before the group was formed makes a learner of a server, one that
            // refuses every frame. Else server 1 holds none.
            if beside != Beside::Forming {
                assert_eq!(nodes, alone, "{what}");
            }
            for i in others {
                assert_ne!(group_of(&c, i), Some(foreign), "{what}");
                let has = membership(&c, i).0.contains(&id.as_u128());
                // Under its old ID it is in there until cleanup, and is not added again.
                assert!(!has || !new_id && !gone, "{what}");
            }
            gone |= !membership(&c, c.leader(&others).unwrap())
                .0
                .contains(&node_uuid(1).as_u128());
            if second % 10 == 0 {
                let key = format!("later{second}");
                write_later(&c, others, &key, unnamed.is_some()).await?;
            }
        }
        cleaned_up(&c, beside, new_id, gone);
        // The leader that lost its ID took none from server 1, nor drew one.
        for i in others {
            assert_eq!(group_of(&c, i).is_none(), unnamed == Some(i));
        }
        let state = c.converged(&others).await?;
        let mut keys = (0..100).map(|i| format!("key{i}"));
        assert!(keys.all(|k| state.kv_get(&k).0.is_some()));
        assert!(state.kv_get("later10").0.is_some());
        let its = c.server(1).unwrap().reader().snapshot();
        assert!(its.kv_get("key0").0.is_none() && its.kv_get("later10").0.is_none());
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
    if beside == Beside::Unnamed {
        assert!(lines.lines().iter().any(|l| l.contains(LOST)));
    }
}

// req: RFT-004, RFT-005
#[test]
fn rebuilt_bootstrap_server_cannot_take_over_the_cluster() {
    // ruling: M4d-Q88, Q95, Q97.
    rebuilt_beside(Beside::Named, true);
    rebuilt_beside(Beside::Named, false);
}

// req: RFT-004, RFT-005
#[test]
fn rebuilt_bootstrap_server_cannot_take_over_the_cluster_just_formed() {
    // ruling: M4d-Q88, Q95, Q97.
    rebuilt_beside(Beside::Formed, true);
    rebuilt_beside(Beside::Formed, false);
}

// req: RFT-004, RFT-005
#[test]
fn rebuilt_bootstrap_server_cannot_take_over_the_cluster_that_forms() {
    // ruling: M4d-Q88, Q95, Q97.
    rebuilt_beside(Beside::Forming, true);
    rebuilt_beside(Beside::Forming, false);
}

// req: RFT-004, RFT-005
#[test]
fn rebuilt_bootstrap_server_cannot_take_over_the_cluster_without_an_id() {
    // ruling: M4d-Q88, Q95, Q97.
    rebuilt_beside(Beside::Unnamed, true);
    rebuilt_beside(Beside::Unnamed, false);
}

/// A save (`op` 0) or a restore of `archive` that names `to`, to host `i`: the `Error`.
async fn forwarded_snapshot(i: usize, to: Target, op: i64, archive: &[u8]) -> String {
    let mut s = TcpStream::connect(addr(i)).await.unwrap();
    let mut header = snapshot_header(op, false, "");
    if op == 1 {
        // ruling: M5-Q78
        header.extend((archive.len() as u64).to_be_bytes());
    }
    // The server may refuse before it reads the archive.
    let _ = s
        .write_all(&[&[0x56][..], &to.to_bytes(), &header, archive].concat())
        .await;
    let _ = s.shutdown().await;
    let (bytes, _) = read_all(&mut s).await;
    support::snapshot_reply(&bytes).await.unwrap().0.error
}

// req: RFT-004, RFT-005, WIRE-004
#[test]
fn a_server_takes_what_is_forwarded_to_it_in_its_group() {
    // ruling: M4d-Q118.
    const NO_LEADER: &str = "No cluster leader";
    let mut sim = sim(200);
    let opts = NodeOpts {
        n: 1,
        hcl: PURGES.into(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.wait_leader(&[1]).await?;
        let id = one_group(&c, &[1]).await?;
        let me = node_uuid(1).as_u128();
        let archive = archive_with(1, &[("restored".into(), b"v".to_vec())]);
        for knows in [true, false] {
            if !knows {
                c.purge(&[1]).await?;
                lose_files(&c, &[1], Duration::ZERO).await?;
                c.wait_leader(&[1]).await?;
                assert_eq!(group_of(&c, 1), None);
            }
            for (n, (group, node, taken)) in [
                (id, me, knows),
                (ZEROS, me, true),
                (H, me, false),
                (id, STRANGER, false),
                (ZEROS, STRANGER, false),
            ]
            .into_iter()
            .enumerate()
            {
                let what = format!("{knows} {n}");
                let to = Target { group, node };
                let key = format!("{knows}{n}");
                let write = kv_set(&key, b"v".to_vec());
                let reply = rpc(&addr(1), &format!("KVS.Apply@{to}"), &write[1..]).await;
                let refused = matches!(&reply, Err(CallError::Remote(e)) if e == NO_LEADER);
                assert_eq!(
                    (reply.is_ok(), refused),
                    (taken, !taken),
                    "{what}: {reply:?}"
                );
                let has = |key: &str| {
                    let state = c.server(1).unwrap().reader().snapshot();
                    state.kv_get(key).0.is_some()
                };
                assert_eq!(has(&key), taken, "{what}");
                let error = if taken { "" } else { NO_LEADER };
                assert_eq!(forwarded_snapshot(1, to, 0, &[]).await, error, "{what}");
                assert_eq!(
                    forwarded_snapshot(1, to, 1, &archive).await,
                    error,
                    "{what}"
                );
                assert_eq!(has("restored"), taken, "{what}");
                rpc(&addr(1), "KVS.Apply", &kv_delete("restored")).await?;
            }
        }
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004, WIRE-004
#[test]
fn a_follower_without_an_id_forwards() {
    // ruling: M4d-Q118: as a joining server does, before it has the ID.
    purged_cluster(&[], async |c, _| {
        lose_files(&c, &c.all(), Duration::ZERO).await?;
        let l = c.wait_leader(&c.all()).await?;
        for i in c.all().into_iter().filter(|i| *i != l) {
            let write = kv_set(&format!("s{i}"), b"v".to_vec());
            rpc(&addr(i), "KVS.Apply", &write[1..]).await?;
        }
        assert!(c.all().iter().all(|i| group_of(&c, *i).is_none()));
        let state = c.converged(&c.all()).await?;
        let written = (1..=3).filter(|i| state.kv_get(&format!("s{i}")).0.is_some());
        assert_eq!(written.count(), 2);
        Ok(())
    });
}

/// A `KVS.Apply` that deletes `key`.
fn kv_delete(key: &str) -> Vec<u8> {
    enc(&KVSRequest {
        op: "delete".into(),
        dir_ent: DirEntry {
            key: key.into(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    })
}

/// Takes the lock `lock` through the server at `to`, under a new session on a node registered for
/// it; `false` when any of the three calls failed.
async fn lock(to: &str) -> bool {
    let _ = rpc(to, "Catalog.Register", &register("n1")[1..]).await;
    let made = rpc(to, "Session.Apply", &session_create("", "n1")[1..]).await;
    let Ok(session) = made else { return false };
    let body = enc(&KVSRequest {
        op: "lock".into(),
        dir_ent: DirEntry {
            key: "lock".into(),
            session: kiyome_codec::from_slice(&session).unwrap(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    });
    let taken = rpc(to, "KVS.Apply", &body).await;
    taken.is_ok_and(|b| kiyome_codec::from_slice(&b).unwrap())
}

/// What a follower forwards while it still names the rebuilt
/// server as its leader. Server `l`, the leader, comes back empty with `bootstrap = true`, under
/// its old node ID or a `new_id`, and clients go on through a follower.
fn forwarded_to_a_stray(new_id: bool) {
    const HELD: [u8; 9] = [0x7a; 9];
    let mut sim = sim(300);
    // Slow elections: the follower names its old leader for 15 to 20 s.
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 3,
            performance: "raft_multiplier = 5".into(),
            retry_join_to_first: true,
            ..NodeOpts::default()
        },
    );
    let cc = c.clone();
    sim.client("test", async move {
        let mut l = c.wait_leader(&c.all()).await?;
        // Server 1 is the one the others join.
        while l == 1 {
            transfer_leader(l).await?;
            l = c.wait_leader(&c.all()).await?;
        }
        one_group(&c, &c.all()).await?;
        let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
        let to = addr(others[0]);
        let write = async |key: &str, value: &[u8]| {
            rpc(&to, "KVS.Apply", &kv_set(key, value.to_vec())[1..]).await
        };
        let read = enc(&KeyRequest {
            key: "before".into(),
            require_consistent: true,
            ..KeyRequest::default()
        });
        let has = |b: &[u8]| b.windows(HELD.len()).any(|w| w == HELD);
        write("before", &HELD).await?;
        assert!(has(&rpc(&to, "KVS.Get", &read).await?));
        assert!(lock(&to).await);

        let starts = c.starts(l);
        let id = if new_id {
            uuid::Uuid::from_u128(0xbeef)
        } else {
            node_uuid(l)
        };
        c.replace_node_bootstrapping(l, id);
        wait_until("the new start", || c.starts(l) > starts).await?;
        c.wait_leader(&[l]).await?;
        let old = node_uuid(l).as_u128();
        let names = |i: usize| c.server(i).unwrap().metrics().borrow().current_leader;
        assert_eq!(names(others[0]), Some(old));

        let mut failures = Vec::new();
        let archive = archive_with(1, &[("restored".into(), b"v".to_vec())]);
        let header = snapshot_header(1, false, "");
        let (reply, _) = snapshot_call(&to, &header, Some(&archive), true).await?;
        if reply.error != "No cluster leader" {
            failures.push(format!("a restore answered {:?}", reply.error));
        }
        let (mut acked, mut refused) = (Vec::new(), 0);
        for i in 0..150 {
            let key = format!("w{i}");
            match write(&key, b"v").await {
                Ok(_) => acked.push(key),
                Err(CallError::Remote(e)) if e.ends_with("No cluster leader") => refused += 1,
                Err(e) => failures.push(format!("write {i}: {e}")),
            }
            if rpc(&to, "KVS.Get", &read).await.is_ok_and(|b| !has(&b)) {
                failures.push(format!("read {i} misses the key"));
            }
            if i % 10 == 0 {
                if lock(&to).await {
                    failures.push(format!("the lock is granted again at {i}"));
                }
                let header = snapshot_header(0, false, "");
                let (reply, saved) = snapshot_call(&to, &header, None, true).await?;
                if reply.error.is_empty() {
                    let state = kiyome_snapshot::read_archive(&saved[..])?.state_bin;
                    if !has(&state) {
                        failures.push(format!("save {i} misses the key"));
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        c.wait_leader(&others).await?;
        let state = c.converged(&others).await?;
        let lost = acked.iter().filter(|k| state.kv_get(k).0.is_none()).count();
        assert_eq!((lost, failures.len()), (0, 0), "{failures:#?}");
        // The calls did meet the stray, and pass once another server leads.
        assert!(refused > 0 && !acked.is_empty());
        let its = c.server(l).unwrap().reader().snapshot();
        assert!(
            ["restored", "w0", "lock"]
                .iter()
                .all(|k| its.kv_get(k).0.is_none())
        );
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004, RFT-005
#[test]
fn a_follower_forwards_nothing_to_a_stray_under_a_new_id() {
    // ruling: M4d-Q118.
    forwarded_to_a_stray(true);
}

// req: RFT-004, RFT-005
#[test]
fn a_follower_forwards_nothing_to_a_stray_under_the_old_id() {
    // ruling: M4d-Q118.
    forwarded_to_a_stray(false);
}

/// The founder, whose config still says `bootstrap = true`, fails, is cleaned up and comes back
/// beside a stray, which may have died meanwhile.
fn founder_beside_a_stray(dies: bool) {
    let mut sim = sim(600);
    let join = (1..=5).map(|i| format!("\"{}\"", sim.lookup(support::host(i))));
    let hcl = format!("retry_join = [{}]", join.collect::<Vec<_>>().join(", "));
    let opts = NodeOpts {
        n: 5,
        hcl,
        host_hcl: vec!["bootstrap = true".into()],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    let logs = Logs::default();
    let lines = logs.clone();
    sim.client("test", async move {
        let mut l = c.wait_leader(&c.all()).await?;
        one_group(&c, &c.all()).await?;
        while l == 1 {
            transfer_leader(l).await?;
            l = c.wait_leader(&c.all()).await?;
        }
        let stray = if l == 5 { 4 } else { 5 };
        let health = |node: &str| serf_health(&c, l, node);
        let gone = |i: usize| {
            health(&format!("s{i}")).as_deref() != Some("passing")
                && !membership(&c, l).0.contains(&node_uuid(i).as_u128())
        };
        let limit = Duration::from_secs(120);
        c.replace_node_bootstrapping(stray, uuid::Uuid::from_u128(0xbeef));
        within(limit, "the stray to go", || gone(stray)).await?;
        if dies {
            c.crash(stray);
        }
        c.crash(1);
        within(limit, "server 1 to go", || gone(1)).await?;
        c.restart(1);
        within(limit, "server 1 to be a voter again", || {
            membership(&c, l).1.contains(&node_uuid(1).as_u128())
        })
        .await?;
        assert_eq!(health("s1").as_deref(), Some("passing"));
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
    assert!(
        !lines
            .lines()
            .iter()
            .any(|l| l.contains("Two nodes are in bootstrap mode"))
    );
}

// req: RFT-004, RFT-005
#[test]
fn a_founder_comes_back_beside_a_stray() {
    founder_beside_a_stray(false);
}

// req: RFT-004, RFT-005
#[test]
fn a_founder_comes_back_beside_a_dead_stray() {
    founder_beside_a_stray(true);
}

/// What becomes of the stray server 1.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Then {
    /// It stops for good.
    Fails,
    /// It leaves the pool.
    Leaves,
    /// It starts again, empty and without `bootstrap`.
    Joins,
}

// req: RFT-004, RFT-005, CAT-001
#[test]
fn a_stray_server_that_goes_away_leaves_the_others_as_they_are() {
    // ruling: M4d-Q97.
    for then in [Then::Fails, Then::Leaves, Then::Joins] {
        let mut sim = sim(300);
        let join = ["s2", "s3"].map(|h| format!("\"{}\"", sim.lookup(h)));
        let opts = NodeOpts {
            n: 3,
            host_hcl: vec![format!("retry_join = [{}]", join.join(", "))],
            ..NodeOpts::default()
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        let cc = c.clone();
        sim.client("test", async move {
            let others = [2, 3];
            c.wait_leader(&c.all()).await?;
            let id = one_group(&c, &c.all()).await?;
            let status = |i: usize, name: &str| serf_health(&c, i, name);
            wait_until("the catalog", || {
                (1..=3).all(|i| status(2, &support::host(i)).as_deref() == Some("passing"))
            })
            .await?;
            c.replace_node_bootstrapping(1, uuid::Uuid::from_u128(0xbeef));
            let critical = || status(2, "s1").as_deref() == Some("critical");
            wait_until("the new start", || c.starts(1) == 2).await?;
            c.wait_leader(&[1]).await?;
            // Well before the next full reconcile.
            within(Duration::from_secs(20), "critical", critical).await?;
            let both: BTreeSet<u128> = others.map(|i| node_uuid(i).as_u128()).into();
            let only = || others.iter().all(|i| membership(&c, *i).1 == both);
            within(Duration::from_secs(40), "the old entry goes", only).await?;
            match then {
                Then::Fails => c.crash(1),
                Then::Leaves => c.shutdown_node(1, true).await?,
                Then::Joins => c.replace_node(1, uuid::Uuid::from_u128(0xcafe)),
            }
            for second in 0..90 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let what = format!("{then:?}, {second} s");
                let l = c.leader(&others).expect(&what);
                for i in others {
                    let health = status(l, &support::host(i));
                    assert_eq!(health.as_deref(), Some("passing"), "{what}");
                    assert!(membership(&c, l).1.is_superset(&both), "{what}");
                }
            }
            c.propose(&others, kv_set("later", b"v".to_vec())).await?;
            match then {
                Then::Fails => assert!(critical() && only()),
                Then::Leaves => assert!(status(2, "s1").is_none() && only()),
                Then::Joins => {
                    assert_eq!(status(2, "s1").as_deref(), Some("passing"));
                    assert_eq!(membership(&c, 2).1.len(), 3);
                    assert_eq!(one_group(&c, &c.all()).await?, id);
                }
            }
            Ok(())
        });
        cc.run(&mut sim);
    }
}

// req: RFT-005, CAT-001
#[test]
fn a_foreign_tag_for_a_moment_costs_a_voter_nothing() {
    // ruling: M4d-Q97: what a forged member or a stale one shows until it is refuted.
    let mut sim = sim(200);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 3,
            ..NodeOpts::default()
        },
    );
    let cc = c.clone();
    let logs = Logs::default();
    let (lines, polls) = (logs.clone(), logs.clone());
    sim.client("test", async move {
        let l = c.wait_leader(&c.all()).await?;
        let id = one_group(&c, &c.all()).await?;
        let voter = if l == 1 { 2 } else { 1 };
        let name = support::host(voter);
        let passing = || serf_health(&c, l, &name).as_deref() == Some("passing");
        wait_until("the catalog", passing).await?;
        let node = c.node(voter).unwrap();
        // A poll can fail while the servers start; the health loop polls every 2 s.
        let failed = || {
            let lines = polls.lines();
            let failed = |l: &&String| l.contains("error getting server health from server");
            lines.iter().filter(failed).count()
        };
        tokio::time::sleep(Duration::from_secs(5)).await;
        let before = failed();
        for second in 0..60 {
            // Three seconds of every 17: the health loop (2 s) looks in each of them, and cleanup
            // (10 s) in some, as they start at another point of its period each time.
            let mut tags = node.membership().lan().local_member().tags;
            let tag = if second % 17 < 3 { H } else { id };
            tags.insert(GROUP_TAG.into(), group_hex(&tag));
            node.membership().lan().set_tags(tags).await?;
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(passing(), "{second} s");
            assert_eq!(membership(&c, l).1.len(), 3, "{second} s");
        }
        assert_eq!(c.leader(&c.all()), Some(l));
        assert_eq!(failed(), before);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
    // It was seen, and counted in no way.
    let count = |text: &str| lines.lines().iter().filter(|l| l.contains(text)).count();
    assert_eq!(
        count("server belongs to another Raft group, not adding it"),
        1
    );
}

/// Asserts that the leader `live` has host `voter` as a voter and in the catalog, and that nobody
/// made it leave the LAN pool.
fn kept(c: &Cluster, live: usize, voter: usize, what: &str) {
    let name = support::host(voter);
    let pool = c.node(live).unwrap().membership().lan().members();
    let seen = pool.iter().find(|m| m.name == name).map(|m| m.status);
    assert_ne!(seen, Some(MemberStatus::Left), "{what}");
    let voters = membership(c, live).1;
    assert!(
        voters.contains(&node_uuid(voter).as_u128()),
        "{what}: {voters:?}"
    );
    let snap = c.server(live).unwrap().reader().snapshot();
    assert!(snap.node(&name).is_some(), "{what}");
}

// req: RFT-005, RFT-004
#[test]
fn a_stray_leader_forces_no_voter_of_another_group_out() {
    // ruling: M4d-Q97, Q117: both groups share the LAN pool, where a leave takes a voter out of
    // Raft and its node out of the catalog, with none of cleanup's guards.
    let mut sim = sim(300);
    let join = ["s2", "s3"].map(|h| format!("\"{}\"", sim.lookup(h)));
    let opts = NodeOpts {
        n: 3,
        expect: 3,
        host_hcl: vec![format!("retry_join = [{}]", join.join(", "))],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let others = [2, 3];
        wait_until("the first leader", || {
            let leads = |s: Server| s.leadership().borrow().is_some();
            c.all().iter().any(|i| c.server(*i).is_some_and(leads))
        })
        .await?;
        // In the first gossip round it sees no tag yet, and adds one of the others.
        let starts = c.starts(1);
        c.replace_node_bootstrapping(1, uuid::Uuid::from_u128(0xbeef));
        wait_until("the new start", || c.starts(1) > starts).await?;
        let ids = others.map(|i| node_uuid(i).as_u128());
        let held = || {
            others
                .into_iter()
                .find(|i| membership(&c, 1).0.contains(&ids[i - 2]))
        };
        wait_until("a learner of the stray", || {
            c.server(1).is_some() && held().is_some()
        })
        .await?;
        let voter = held().unwrap();
        let live = 5 - voter;
        c.wait_leader(&others).await?;
        if c.leader(&others) == Some(voter) {
            transfer_leader(voter).await?;
        }
        wait_until("the other leads", || c.leader(&others) == Some(live)).await?;
        let name = support::host(voter);
        wait_until("its node", || {
            c.server(live)
                .unwrap()
                .reader()
                .snapshot()
                .node(&name)
                .is_some()
        })
        .await?;
        c.crash(voter);
        for second in 0..30 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            kept(&c, live, voter, &format!("down for {second} s"));
        }
        // Not even a learner of the stray any more.
        assert!(held().is_none());
        c.restart(voter);
        for second in 0..60 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            kept(&c, live, voter, &format!("back for {second} s"));
        }
        // A removal that cannot commit would hold up every write.
        let write = c.propose(&others, kv_set("later", b"v".to_vec()));
        tokio::time::timeout(Duration::from_secs(10), write).await??;
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-005, RFT-004
#[test]
fn a_stray_leader_forces_no_voter_that_started_empty_out() {
    // ruling: M4d-Q97 (amended): without a tag a server is of any group.
    let mut sim = sim(300);
    let join = ["s2", "s3", "s4"].map(|h| format!("\"{}\"", sim.lookup(h)));
    let join = format!("retry_join = [{}]", join.join(", "));
    let opts = NodeOpts {
        n: 4,
        // The live leader's own cleanup keeps its three voters.
        hcl: "autopilot {\n  min_quorum = 3\n}".into(),
        host_hcl: vec![join; 4],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let others = [2, 3, 4];
        c.wait_leader(&c.all()).await?;
        one_group(&c, &c.all()).await?;
        c.replace_node_bootstrapping(1, uuid::Uuid::from_u128(0xbeef));
        wait_until("the new start", || c.starts(1) == 2).await?;
        c.wait_leader(&[1]).await?;
        let live = c.wait_leader(&others).await?;
        let three: BTreeSet<u128> = others.map(|i| node_uuid(i).as_u128()).into();
        wait_until("the old entry goes", || membership(&c, live).1 == three).await?;
        let voter = if live == 2 { 3 } else { 2 };
        let name = support::host(voter);
        let health = || serf_health(&c, live, &name);
        wait_until("its node", || health().is_some()).await?;
        // Neither leader reaches it, so it gets no ID; gossip goes through the fourth server.
        support::isolate(voter, &[1, live]);
        c.replace_node(voter, node_uuid(voter));
        let id = node_uuid(voter).as_u128();
        within(Duration::from_secs(100), "a learner of the stray", || {
            membership(&c, 1).0.contains(&id)
        })
        .await?;
        assert_eq!((alive(&c, live), tag_of(&c, live, voter)), (4, None));
        c.crash(voter);
        for second in 0..40 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            kept(&c, live, voter, &format!("down for {second} s"));
        }
        // Not even a learner of the stray any more.
        assert!(!membership(&c, 1).0.contains(&id));
        assert_eq!(health().as_deref(), Some("critical"));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004, RFT-003
#[test]
fn a_raft_log_deleted_beside_its_group_file_is_refused() {
    // ruling: M4d-Q113: under its old node ID it could vote a second time in a term.
    let mut sim = sim(60);
    sim.client("s1", async move {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        let s = start_on(dir, true).await?;
        s.shutdown().await;
        std::fs::remove_file(dir.join("raft/raft.redb"))?;
        std::fs::remove_file(dir.join("node-id"))?;
        std::fs::write(dir.join("raft/snapshots/staging"), b"stray")?;
        let before = raft_files(dir);
        assert!(before.contains_key(&group_file(dir)));
        for bootstrap in [true, false] {
            let e = start_on(dir, bootstrap).await.unwrap_err();
            assert!(matches!(e, StartError::LogLost), "{e:?}");
            let text = e.to_string();
            assert!(text.contains("raft/group") && text.contains("raft/ as a whole"));
            assert_eq!(raft_files(dir), before);
            for file in ["raft/raft.redb", "node-id"] {
                assert!(!dir.join(file).exists(), "{file}");
            }
        }
        // ruling: M4d-Q95 (amended): as after a repair that emptied it.
        std::fs::write(dir.join("raft/raft.redb"), b"")?;
        let e = start_on(dir, false).await.unwrap_err();
        assert!(matches!(e, StartError::LogLost), "{e:?}");
        assert_eq!(raft_files(dir), before);
        assert!(!dir.join("node-id").exists());
        std::fs::remove_dir_all(dir.join("raft"))?;
        let s = start_on(dir, true).await?;
        assert!(s.raft_data().await);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004, RFT-003
#[test]
fn an_emptied_raft_log_founds_no_second_group() {
    // ruling: M4d-Q113: also for a founder, which begins anew only beside a whole log without data.
    let mut sim = sim(60);
    sim.client("s1", async move {
        for bootstrap in ["bootstrap = true", "bootstrap_expect = 1"] {
            let tmp = tempfile::tempdir()?;
            let dir = tmp.path();
            let start = async || {
                let ids = SeqIdGen::default();
                let opts = ServerOptions::from_config(config(dir, "", bootstrap), &ids)?;
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                Server::start(TurmoilNet, listener, opts, support::env(1)).await
            };
            start().await?.shutdown().await;
            let log = dir.join("raft/raft.redb");
            let refused = async |what: &str| {
                let before = raft_files(dir);
                let e = start().await.err().unwrap();
                assert!(
                    matches!(e, StartError::LogLost),
                    "{bootstrap}, {what}: {e:?}"
                );
                assert_eq!(raft_files(dir), before);
                assert_eq!(std::fs::metadata(&log).unwrap().len(), 0);
            };
            std::fs::write(&log, b"")?;
            refused("a group ID").await;
            std::fs::remove_file(group_file(dir))?;
            for end in ["snap", "json"] {
                std::fs::write(dir.join(format!("raft/snapshots/{:020}.{end}", 1)), b"x")?;
            }
            refused("a snapshot").await;
            std::fs::write(&log, [0; 4096])?;
            let e = start().await.err().unwrap();
            assert!(matches!(e, StartError::Log(_)), "{e:?}");
            let text = e.to_string();
            for part in ["first copy raft/", "neither raft/group nor a snapshot"] {
                assert!(text.contains(part), "{text}");
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004, RFT-005
#[test]
fn a_learner_cut_off_before_it_has_the_id_is_added_again() {
    // ruling: M4d-Q97: a learner is not marked. Its leader has lost its own ID, so neither the
    // snapshot nor the appends give one.
    let mut sim = sim(400);
    let opts = NodeOpts {
        n: 1,
        hcl: PURGES.into(),
        start_after: vec![Duration::ZERO, Duration::from_secs(30)],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.wait_leader(&[1]).await?;
        one_group(&c, &[1]).await?;
        c.purge(&[1]).await?;
        gone(&c, 1).await?;
        std::fs::remove_file(group_file(&c.dir(1)))?;
        support::until(Duration::from_secs(28)).await;
        c.restart(1);
        c.wait_leader(&[1]).await?;
        assert_eq!(group_of(&c, 1), None);
        let s2 = node_uuid(2).as_u128();
        wait_until("the learner", || membership(&c, 2).0.contains(&s2)).await?;
        let snapshot = c.server(2).unwrap().metrics().borrow().snapshot;
        assert!(snapshot.is_some());
        assert_eq!((group_of(&c, 1), group_of(&c, 2)), (None, None));
        assert!(!membership(&c, 2).1.contains(&s2));
        gone(&c, 2).await?;
        wait_until("the prune", || !membership(&c, 1).0.contains(&s2)).await?;
        c.restart(2);
        wait_until("the start", || c.server(2).is_some()).await?;
        // It is no voter in what it knows, so it is a joining server like any other.
        assert_eq!(tag_of(&c, 2, 2), None);
        wait_until("the promotion", || {
            (1..=2).all(|i| membership(&c, i).1.contains(&s2))
        })
        .await?;
        one_group(&c, &[1, 2]).await?;
        Ok(())
    });
    cc.run(&mut sim);
}

/// Waits at most `limit` until host `i` follows `leader`, to the tick.
async fn until_vote(c: &Cluster, i: usize, leader: u128, limit: Duration) {
    let end = tokio::time::Instant::now() + limit;
    let follows = || {
        let vote = c.server(i).map(|s| vote_of(&s));
        vote.is_some_and(|v| v.leader_id.node_id == leader)
    };
    while tokio::time::Instant::now() < end && !follows() {
        tokio::time::sleep(TICK).await;
    }
}

// req: RFT-004, RFT-005
#[test]
fn a_joining_server_is_caught_up_across_a_leader_change_without_an_id() {
    // ruling: M4d-Q96 (amended): its refusals leave out no leader of its own group.
    let mut sim = sim(300);
    let opts = NodeOpts {
        n: 3,
        hcl: PURGES.into(),
        start_after: [0, 0, 0, 60].map(Duration::from_secs).to_vec(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let first = [1, 2, 3];
        c.wait_leader(&first).await?;
        let id = one_group(&c, &first).await?;
        c.purge(&first).await?;
        support::until(Duration::from_secs(55)).await;
        lose_files(&c, &first, Duration::ZERO).await?;
        let l = c.wait_leader(&first).await?;
        until_vote(&c, 4, node_uuid(l).as_u128(), Duration::from_secs(20)).await;
        transfer_leader(l).await?;
        wait_until("another leader", || {
            c.leader(&first).is_some_and(|now| now != l)
        })
        .await?;
        c.propose(&first, kv_set("later", b"v".to_vec())).await?;
        let state = c.converged(&c.all()).await?;
        assert!(state.kv_get("later").0.is_some());
        assert!(c.all().iter().all(|i| group_of(&c, *i).is_none()));
        assert_ne!(one_group(&c, &c.all()).await?, id);
        Ok(())
    });
    cc.run(&mut sim);
}

/// Three servers whose logs are purged, but for those of `keep`; `test` gets the group's ID.
fn purged_cluster(
    keep: &[usize],
    test: impl AsyncFnOnce(Cluster, Id) -> support::Result + 'static,
) -> Vec<String> {
    let mut sim = sim(900);
    let hcl = |i| if keep.contains(&i) { "" } else { PURGES };
    let opts = NodeOpts {
        n: 3,
        host_hcl: (1..=3).map(|i| hcl(i).to_owned()).collect(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    let purging: Vec<_> = (1..=3).filter(|i| !keep.contains(i)).collect();
    sim.client("test", async move {
        c.wait_leader(&c.all()).await?;
        let id = one_group(&c, &c.all()).await?;
        while !purging.iter().all(|i| {
            let m = c.server(*i).unwrap().metrics();
            let m = m.borrow();
            m.purged.is_some_and(|p| p.index > 10)
        }) {
            c.propose(&c.all(), kv_set("purge", b"v".to_vec())).await?;
        }
        c.converged(&c.all()).await?;
        test(c, id).await
    });
    let logs = Logs::default();
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    logs.lines()
}

/// Crashes `hosts` together and starts them again without their `raft/group`, server 3 `late`.
async fn lose_files(c: &Cluster, hosts: &[usize], late: Duration) -> support::Result {
    for i in hosts {
        c.crash(*i);
    }
    wait_until("the crashes", || {
        hosts.iter().all(|i| c.server(*i).is_none())
    })
    .await?;
    for i in hosts {
        std::fs::remove_file(group_file(&c.dir(*i)))?;
        if *i == 3 {
            tokio::time::sleep(late).await;
        }
        c.restart(*i);
    }
    c.started().await
}

// req: RFT-004
#[test]
fn a_lost_group_file_is_filled_in_again() {
    // ruling: M4d-Q95. A follower's, then the leader's.
    purged_cluster(&[], async |c, id| {
        for leads in [false, true] {
            let l = c.wait_leader(&c.all()).await?;
            let i = c.all().into_iter().find(|i| (*i == l) == leads).unwrap();
            gone(&c, i).await?;
            std::fs::remove_file(group_file(&c.dir(i)))?;
            // Another one leads when it comes back.
            let others: Vec<_> = c.all().into_iter().filter(|o| *o != i).collect();
            c.wait_leader(&others).await?;
            c.restart(i);
            c.started().await?;
            assert_eq!(one_group(&c, &c.all()).await?, id);
        }
        Ok(())
    });
    // Every one: a new ID, after 30 s.
    purged_cluster(&[], async |c, id| {
        lose_files(&c, &c.all(), Duration::ZERO).await?;
        c.wait_leader(&c.all()).await?;
        tokio::time::sleep(Duration::from_secs(29)).await;
        assert!(c.all().iter().all(|i| group_of(&c, *i).is_none()));
        // Each is marked meanwhile.
        let zeros = Some("0".repeat(32));
        assert!((1..=3).all(|of| tag_of(&c, 1, of) == zeros));
        let new = one_group(&c, &c.all()).await?;
        assert_ne!(new, id);
        Ok(())
    });
    // Every one, but one log still names the group: that server gives the ID back once it leads.
    let lines = purged_cluster(&[3], async |c, id| {
        // Server 3 comes last, so another one leads first.
        lose_files(&c, &c.all(), Duration::from_secs(5)).await?;
        for _ in 0..20 {
            let l = c.wait_leader(&c.all()).await?;
            if l == 3 {
                break;
            }
            assert_eq!(group_of(&c, l), None);
            // It hears of server 3's ID, and says so.
            tokio::time::sleep(Duration::from_secs(5)).await;
            // openraft draws an election timeout once per start, so a transfer could pass server 3
            // over each time. All start again, the leader last: it would go on leading.
            for i in c.all() {
                gone(&c, i).await?;
            }
            for i in [3, 3 - l] {
                c.restart(i);
            }
            c.wait_leader(&[3, 3 - l]).await?;
            c.restart(l);
            c.started().await?;
        }
        assert_eq!(one_group(&c, &c.all()).await?, id);
        Ok(())
    });
    assert!(lines.iter().any(|l| l.contains(LOST)), "{lines:?}");
    // The leader alone, and it leads again.
    let lines = purged_cluster(&[], async |c, id| {
        let l = leads_without_its_id(&c).await?;
        for n in 0..70 {
            c.propose(&c.all(), kv_set(&format!("k{n}"), b"v".to_vec()))
                .await?;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert_eq!((c.leader(&c.all()), group_of(&c, l)), (Some(l), None));
        // The way out, also through a follower: it is not refused as a forwarded call is.
        transfer_leader(l % 3 + 1).await?;
        assert_eq!(one_group(&c, &c.all()).await?, id);
        Ok(())
    });
    let lost: Vec<_> = lines.iter().filter(|l| l.contains(LOST)).collect();
    // The other two, with their IDs, every 60 s.
    assert_eq!(lost.len(), 2, "{lost:?}");
    let named = |l: &&String| {
        ["s1", "s2", "s3"]
            .iter()
            .filter(|s| l.contains(**s))
            .count()
    };
    assert!(lost.iter().all(|l| named(l) == 2));
}

// req: RFT-004
#[test]
fn an_id_that_was_not_stored_is_stored_later() {
    // ruling: M4d-Q95: a restart without the file would make it a voter without an ID.
    purged_cluster(&[], async |c, id| {
        let l = c.wait_leader(&c.all()).await?;
        let f = c.all().into_iter().find(|i| *i != l).unwrap();
        gone(&c, f).await?;
        let file = group_file(&c.dir(f));
        std::fs::remove_file(&file)?;
        std::fs::create_dir(file.with_extension("tmp"))?;
        c.restart(f);
        // Known and announced, and still not stored.
        let tag = Some(group_hex(&id));
        wait_until("its tag", || tag_of(&c, l, f) == tag).await?;
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!((group_of(&c, f), stored(&c.dir(f))), (Some(id), None));
        std::fs::remove_dir(file.with_extension("tmp"))?;
        within(Duration::from_secs(2), "the file", || {
            stored(&c.dir(f)) == Some(as_file(id))
        })
        .await
    });
}

/// Host `name`: a LAN member with node ID `node_uuid(id)` that is no server, whatever `tags` makes
/// of the tags an unsu server has, asked again every 3 s. It joins host 1.
fn pool_member(
    sim: &mut turmoil::Sim<'_>,
    name: &'static str,
    id: usize,
    tags: impl Fn(BTreeMap<String, String>) -> BTreeMap<String, String> + Clone + 'static,
) {
    sim.host(name, move || {
        let tags = tags.clone();
        async move {
            let ip = turmoil::lookup(name);
            let dir = tempfile::tempdir()?;
            let hcl = format!("node_name = \"{name}\"\nbind_addr = \"{ip}\"\n");
            let cfg = config(dir.path(), "", &hcl);
            let mut lan = gossip_options(&cfg, node_uuid(id), ip)?.lan;
            lan.serf.tags = tags(lan.serf.tags);
            (lan.snapshot_path, lan.keyring_path) = (None, None);
            let (pool, _events) = Pool::start(
                TurmoilTransport,
                turmoil::net::UdpSocket::bind(("0.0.0.0", SERF_LAN)).await?,
                turmoil::net::TcpListener::bind(("0.0.0.0", SERF_LAN)).await?,
                lan,
                support::env(id),
                CancellationToken::new(),
            )
            .await?;
            loop {
                let to = [format!("{}:{SERF_LAN}", turmoil::lookup("s1"))];
                let _ = pool.join(&to).await;
                tokio::time::sleep(Duration::from_secs(3)).await;
                let _ = pool.set_tags(tags(pool.local_member().tags)).await;
            }
        }
    });
}

// req: RFT-004, WIRE-005
#[test]
fn a_go_member_has_no_part_in_naming() {
    // ruling: M4d-Q98: a Consul 2.1.1 server has no tag.
    const TAGS: &str =
        include_str!("../../../fixtures/wire/gossip/consul-2.1.1-lan-server-tags.json");
    let mut sim = sim(200);
    let opts = NodeOpts {
        n: 1,
        hcl: PURGES.into(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let mut tags: BTreeMap<String, String> = {
        let v: serde_json::Value = serde_json::from_str(TAGS).unwrap();
        serde_json::from_value(v["member"]["Tags"].clone()).unwrap()
    };
    tags.insert("id".into(), node_uuid(9).to_string());
    pool_member(&mut sim, "g1", 9, move |_| tags.clone());
    let cc = c.clone();
    let logs = Logs::default();
    let lines = logs.clone();
    sim.client("test", async move {
        let ours = BTreeSet::from([node_uuid(1).as_u128()]);
        c.wait_leader(&[1]).await?;
        let id = one_group(&c, &[1]).await?;
        wait_until("the Go server", || alive(&c, 1) == 2).await?;
        c.purge(&[1]).await?;
        lose_files(&c, &[1], Duration::ZERO).await?;
        c.wait_leader(&[1]).await?;
        assert_eq!(group_of(&c, 1), None);
        wait_until("the Go server", || alive(&c, 1) == 2).await?;
        // Only server 1 is asked.
        within(Duration::from_secs(35), "a new ID", || {
            group_of(&c, 1).is_some()
        })
        .await?;
        assert_ne!(group_of(&c, 1), Some(id));
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(membership(&c, 1).0, ours);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
    let lines = lines.lines();
    assert!(!lines.iter().any(|l| l.contains("waiting for")));
    assert!(
        lines
            .iter()
            .any(|l| l.contains("not adding Consul (Go) server g1"))
    );
}

const HELD: &str = "this server joins no Raft group";

/// The line of a server without a leader, one for each voter that it cannot ask.
const SILENT: &str = "a voter did not say whether it would vote for it";

/// The node ID of a stray in the tests of ruling M4d-Q119: above all others, so that its vote wins
/// over the live leader's of the same term.
const STRAY: uuid::Uuid = uuid::Uuid::from_u128(u128::MAX >> 1);

/// `n` servers and `later` ones that start at `start`; each joins through all before it, server 1
/// first.
fn with_later_ones(
    sim: &mut turmoil::Sim<'static>,
    n: usize,
    later: usize,
    start: u64,
    expect: &str,
) -> Cluster {
    let join = (1..=n).map(|i| format!("\"{}\"", sim.lookup(support::host(i))));
    let join = format!("retry_join = [{}]\n", join.collect::<Vec<_>>().join(", "));
    let mut opts = NodeOpts {
        n,
        host_hcl: vec![join; n],
        ..NodeOpts::default()
    };
    opts.start_after = vec![Duration::ZERO; n];
    for _ in 0..later {
        opts.start_after.push(Duration::from_secs(start));
        opts.host_hcl.push(expect.to_owned());
    }
    let c = Cluster::start_nodes(sim, &opts);
    for _ in 0..later {
        c.add_node(sim, &opts);
    }
    c
}

/// Makes server 1 a stray, once another of the first `n` leads and it has the group's ID, which it
/// returns; waits until it is out of the live group.
async fn stray_at_1(c: &Cluster, n: usize) -> support::Result<Id> {
    let all: Vec<_> = (1..=n).collect();
    let mut l = c.wait_leader(&all).await?;
    while l == 1 {
        transfer_leader(l).await?;
        l = c.wait_leader(&all).await?;
    }
    let id = one_group(c, &all).await?;
    c.replace_node_bootstrapping(1, STRAY);
    wait_until("the new start", || c.starts(1) == 2).await?;
    c.wait_leader(&[1]).await?;
    let old = node_uuid(1).as_u128();
    within(Duration::from_secs(60), "the old entry goes", || {
        c.leader(&all[1..])
            .is_some_and(|l| !membership(c, l).0.contains(&old))
    })
    .await?;
    Ok(id)
}

/// Asserts that `joiners` take nothing from any group for 60 s, nor a write.
async fn held(c: &Cluster, joiners: &[usize]) -> support::Result {
    let end = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut n = 0;
    while tokio::time::Instant::now() < end {
        for i in joiners {
            let write = kv_set(&format!("held{i}-{n}"), b"v".to_vec());
            let reply = rpc(&addr(*i), "KVS.Apply", &write[1..]).await;
            let refused = matches!(&reply, Err(CallError::Remote(e)) if e == "No cluster leader");
            assert!(refused, "s{i}, {n}: {reply:?}");
            let s = c.server(*i).unwrap();
            assert!(s.group().is_none() && !s.raft_data().await, "s{i}, {n}");
            n += 1;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Ok(())
}

/// Waits until `joiners` are voters of the group `id` of `live`, and asserts that a write through
/// each of them is in it.
async fn joined(c: &Cluster, live: &[usize], joiners: &[usize], id: Id) -> support::Result {
    within(Duration::from_secs(120), "the promotion", || {
        let voters = c.leader(live).map(|l| membership(c, l).1);
        voters.is_some_and(|v| {
            let node = |i: &usize| c.server(*i).unwrap().metrics().borrow().id;
            joiners.iter().all(|i| v.contains(&node(i)))
        })
    })
    .await?;
    for i in joiners {
        let write = kv_set(&format!("joined{i}"), b"v".to_vec());
        rpc(&addr(*i), "KVS.Apply", &write[1..]).await?;
    }
    let every = [live, joiners].concat();
    assert_eq!(one_group(c, &every).await?, id);
    let state = c.converged(&every).await?;
    let has = |i: &usize| state.kv_get(&format!("joined{i}")).0.is_some();
    assert!(joiners.iter().all(has));
    Ok(())
}

fn count(logs: &Logs, text: &str) -> usize {
    logs.lines().iter().filter(|l| l.contains(text)).count()
}

// req: RFT-004, RFT-005
#[test]
fn a_new_server_beside_a_stray_takes_no_id() {
    // ruling: M4d-Q119. The new server's first contact is the stray.
    let mut sim = sim(400);
    let c = with_later_ones(&mut sim, 5, 1, 60, "");
    let cc = c.clone();
    let logs = Logs::default();
    sim.client("test", async move {
        let id = stray_at_1(&c, 5).await?;
        let l = c.wait_leader(&[2, 3, 4, 5]).await?;
        let votes = || [l, 1].map(|i| vote_of(&c.server(i).unwrap()));
        let before = votes();
        let rebuilt = if l == 5 { 4 } else { 5 };
        c.replace_node(rebuilt, uuid::Uuid::from_u128(0xcafe));
        wait_until("the start", || c.starts(rebuilt) == 2).await?;
        wait_until("server 6", || c.server(6).is_some()).await?;
        held(&c, &[rebuilt, 6]).await?;
        let live: Vec<_> = (2..=5).filter(|i| *i != rebuilt).collect();
        // Both added them, and neither heard of the other through them.
        assert_eq!(votes(), before);
        c.shutdown_node(1, true).await?;
        joined(&c, &live, &[rebuilt, 6], id).await
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    assert_eq!(count(&logs, HELD), 2);
}

// req: RFT-004, RFT-005
#[test]
fn a_crashed_stray_holds_up_no_joiner() {
    // ruling: M4d-Q119: it stays in the pool as failed for 72 h.
    let mut sim = sim(300);
    let c = with_later_ones(&mut sim, 3, 1, 100, "");
    let cc = c.clone();
    let logs = Logs::default();
    sim.client("test", async move {
        let id = stray_at_1(&c, 3).await?;
        c.crash(1);
        wait_until("the failure", || alive(&c, 2) == 2).await?;
        support::until(Duration::from_secs(99)).await;
        wait_until("server 4", || c.server(4).is_some()).await?;
        wait_until("the ID", || group_of(&c, 4) == Some(id)).await?;
        joined(&c, &[2, 3], &[4], id).await
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    assert_eq!(count(&logs, HELD), 0);
}

// req: RFT-004, RFT-005
#[test]
fn a_forged_second_id_costs_the_cluster_nothing() {
    // ruling: M4d-Q119: what a joiner that refuses every frame costs its cluster, and how it ends.
    let mut sim = sim(300);
    let c = with_later_ones(&mut sim, 3, 1, 40, "");
    pool_member(&mut sim, "g1", 9, |mut tags| {
        tags.insert(GROUP_TAG.into(), group_hex(&H));
        tags
    });
    let cc = c.clone();
    let logs = Logs::default();
    let lines = logs.clone();
    sim.client("test", async move {
        let first = [1, 2, 3];
        let l = c.wait_leader(&first).await?;
        let id = one_group(&c, &first).await?;
        let vote = vote_of(&c.server(l).unwrap());
        wait_until("server 4", || c.server(4).is_some()).await?;
        let s4 = node_uuid(4).as_u128();
        wait_until("the learner", || membership(&c, l).0.contains(&s4)).await?;
        let tries = || count(&lines, "error replication to target");
        let before = tries();
        for i in 0..60 {
            let start = tokio::time::Instant::now();
            for to in first {
                let write = kv_set(&format!("k{i}-{to}"), b"v".to_vec());
                rpc(&addr(to), "KVS.Apply", &write[1..]).await?;
            }
            assert!(start.elapsed() < Duration::from_secs(1), "{i}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(vote_of(&c.server(l).unwrap()), vote);
        assert_eq!(serf_health(&c, l, "s4").as_deref(), Some("passing"));
        assert!(group_of(&c, 4).is_none() && !c.server(4).unwrap().raft_data().await);
        // openraft logs each; its pause after one is 500 ms.
        let tries = tries() - before;
        assert!((30..=130).contains(&tries), "{tries}");
        turmoil::partition("g1", "s1");
        turmoil::partition("g1", "s2");
        turmoil::partition("g1", "s3");
        turmoil::partition("g1", "s4");
        joined(&c, &first, &[4], id).await
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    assert_eq!(count(&logs, HELD), 1);
}

// req: RFT-004
#[test]
fn bootstrap_expect_beside_two_groups_forms_none() {
    // ruling: M4d-Q97, Q119.
    let mut sim = sim(400);
    let c = with_later_ones(&mut sim, 3, 3, 60, "bootstrap_expect = 3");
    let cc = c.clone();
    sim.client("test", async move {
        let id = stray_at_1(&c, 3).await?;
        let new = [4, 5, 6];
        wait_until("the starts", || new.iter().all(|i| c.server(*i).is_some())).await?;
        held(&c, &new).await?;
        c.shutdown_node(1, true).await?;
        joined(&c, &[2, 3], &new, id).await
    });
    cc.run(&mut sim);
}

// req: RFT-004, RFT-005
#[test]
fn a_joiner_that_follows_a_leader_does_not_change_groups() {
    // ruling: M4d-Q119: it holds a vote, and no ID yet, when the stray comes, whose vote is higher.
    let mut sim = sim(300);
    let c = with_later_ones(&mut sim, 3, 1, 30, "");
    let cc = c.clone();
    sim.client("test", async move {
        let first = [1, 2, 3];
        let mut l = c.wait_leader(&first).await?;
        while l == 1 {
            transfer_leader(l).await?;
            l = c.wait_leader(&first).await?;
        }
        let id = one_group(&c, &first).await?;
        write_keys(&c, &first).await?;
        let live = vote_of(&c.server(l).unwrap());
        until_vote(&c, 4, live.leader_id.node_id, Duration::from_secs(60)).await;
        turmoil::partition("s4", support::host(l));
        assert_eq!(vote_of(&c.server(4).unwrap()), live);
        assert_eq!(group_of(&c, 4), None);
        c.replace_node_bootstrapping(1, STRAY);
        wait_until("the new start", || c.starts(1) == 2).await?;
        c.wait_leader(&[1]).await?;
        while vote_of(&c.server(1).unwrap()) < live {
            c.restart(1);
            wait_until("the stop", || c.server(1).is_none()).await?;
            c.wait_leader(&[1]).await?;
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(vote_of(&c.server(4).unwrap()), live);
        assert_eq!(group_of(&c, 4), None);
        turmoil::repair("s4", support::host(l));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(group_of(&c, 4), None);
        c.shutdown_node(1, true).await?;
        // No promotion: turmoil never sends again what the cut lost, so the leader's RPC session to
        // server 4 hangs.
        wait_group(&c, &[2, 3, 4], id).await
    });
    cc.run(&mut sim);
}

/// Host `name` with node ID `node_uuid(id)` and the group tag `tag`, by [`pool_member`].
fn shows(sim: &mut turmoil::Sim<'_>, name: &'static str, id: usize, tag: Id) {
    pool_member(sim, name, id, move |mut tags| {
        tags.insert(GROUP_TAG.into(), group_hex(&tag));
        tags
    });
}

/// One server, which waits for others.
fn alone() -> NodeOpts {
    NodeOpts {
        n: 1,
        host_hcl: vec!["bootstrap_expect = 3".into()],
        ..NodeOpts::default()
    }
}

// req: RFT-004
#[test]
fn a_joiner_serves_the_one_group_that_its_pool_shows() {
    // ruling: M4d-Q119.
    let mut sim = sim(200);
    let c = Cluster::start_nodes(&mut sim, &alone());
    shows(&mut sim, "g1", 8, H);
    shows(&mut sim, "g2", 9, G);
    sim.partition("s1", "g1");
    sim.partition("s1", "g2");
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let me = node_uuid(1).as_u128();
        // A heartbeat without a log ID gives no group ID.
        let served = async || {
            let mut out = Vec::new();
            for id in [H, G, ZEROS] {
                let vote = Vote::new_committed(1, STRANGER);
                out.push(
                    ask(1, me, id, append(vote, None, Vec::new()))
                        .await
                        .is_some(),
                );
            }
            <[bool; 3]>::try_from(out).unwrap()
        };
        // In no pool yet: a leader that still has this node ID in its membership can be of any
        // group. One without an ID can form its group.
        assert_eq!(served().await, [false, false, true]);
        turmoil::repair("s1", "g1");
        wait_until("the first", || alive(&c, 1) == 2).await?;
        // The next server it asks may show another one.
        assert_eq!(served().await, [false, false, true]);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(served().await, [true, false, true]);
        turmoil::repair("s1", "g2");
        wait_until("the second", || alive(&c, 1) == 3).await?;
        assert_eq!(served().await, [false; 3]);
        assert_eq!(group_of(&c, 1), None);
        Ok(())
    });
    cc.run(&mut sim);
}

/// Sends server 1, which joins, a heartbeat of a leader of each of `ids` every 500 ms for `secs`
/// seconds.
async fn heartbeats(ids: &[Id], secs: u64) {
    for _ in 0..2 * secs {
        for id in ids {
            let beat = append(Vote::new_committed(1, STRANGER), None, Vec::new());
            ask(1, node_uuid(1).as_u128(), *id, beat).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// req: RFT-004
#[test]
fn a_held_joiner_says_so_once() {
    // ruling: M4d-Q119: also while it follows a leader without an ID, whose group shows zeros.
    let mut sim = sim(200);
    let c = Cluster::start_nodes(&mut sim, &alone());
    shows(&mut sim, "g1", 8, H);
    shows(&mut sim, "g2", 9, ZEROS);
    let (cc, logs) = (c.clone(), Logs::default());
    let lines = logs.clone();
    sim.client("test", async move {
        c.started().await?;
        wait_until("both", || alive(&c, 1) == 3).await?;
        heartbeats(&[H, ZEROS], 20).await;
        assert_eq!(count(&lines, HELD), 1);
        // Another hold, later.
        heartbeats(&[ZEROS], 10).await;
        heartbeats(&[H, ZEROS], 4).await;
        assert_eq!(count(&lines, HELD), 1);
        heartbeats(&[H, ZEROS], 4).await;
        assert_eq!(count(&lines, HELD), 2);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
}

// req: RFT-004
#[test]
fn a_joiner_whose_pool_lacks_the_leader_is_sent_to_the_lan_join() {
    // ruling: M4d-Q119: no stray is there to stop, first with nobody in its pool, then with a
    // server of another group.
    let mut sim = sim(200);
    let c = Cluster::start_nodes(&mut sim, &alone());
    shows(&mut sim, "g1", 8, H);
    sim.partition("s1", "g1");
    let (cc, logs) = (c.clone(), Logs::default());
    sim.client("test", async move {
        c.started().await?;
        heartbeats(&[G], 10).await;
        turmoil::repair("s1", "g1");
        wait_until("the other", || alive(&c, 1) == 2).await?;
        heartbeats(&[G], 10).await;
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    assert_eq!(count(&logs, HELD), 1);
    let lines = logs.lines();
    let line = lines.iter().find(|l| l.contains(HELD)).unwrap();
    assert!(
        line.contains("`retry_join`, `encrypt`, port 8301"),
        "{line}"
    );
    assert!(!line.contains("stray"), "{line}");
}

// req: RFT-004
#[test]
fn a_joiner_held_by_a_tag_that_changes_says_so() {
    // ruling: M4d-Q119: a forged tag, a new one every 3 s.
    let mut sim = sim(300);
    let c = with_later_ones(&mut sim, 3, 1, 40, "");
    let n = std::cell::Cell::new(0_u8);
    pool_member(&mut sim, "g1", 9, move |mut tags| {
        n.set(n.get() + 1);
        tags.insert(GROUP_TAG.into(), group_hex(&[n.get(); 16]));
        tags
    });
    let (cc, logs) = (c.clone(), Logs::default());
    sim.client("test", async move {
        c.wait_leader(&[1, 2, 3]).await?;
        wait_until("server 4", || c.server(4).is_some()).await?;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(group_of(&c, 4), None);
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    assert_eq!(count(&logs, HELD), 1);
}

// req: RFT-004, RFT-005
#[test]
fn a_new_server_that_meets_a_stray_first_takes_no_id() {
    // ruling: M4d-Q119: a stray that asks nobody to join; the new server asks it first, and brings
    // the two pools together with the next one it asks.
    let mut sim = sim(300);
    let mut opts = NodeOpts {
        n: 3,
        ..NodeOpts::default()
    };
    opts.start_after = [0, 0, 0, 60_100].map(Duration::from_millis).to_vec();
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let first = [1, 2, 3];
        let mut l = c.wait_leader(&first).await?;
        while l == 1 {
            transfer_leader(l).await?;
            l = c.wait_leader(&first).await?;
        }
        let id = one_group(&c, &first).await?;
        support::until(Duration::from_secs(60)).await;
        c.replace_node_bootstrapping(1, STRAY);
        wait_until("the new start", || c.starts(1) == 2).await?;
        c.wait_leader(&[1]).await?;
        assert_eq!(alive(&c, 1), 1);
        wait_until("server 4", || c.server(4).is_some()).await?;
        held(&c, &[4]).await?;
        assert_eq!(alive(&c, 1), 4);
        c.shutdown_node(1, true).await?;
        joined(&c, &[2, 3], &[4], id).await
    });
    cc.run(&mut sim);
}

/// Server 1 of three is a stray, and the group of the leader `l` needs the vote of `voter`, which is
/// in its membership and holds nothing. Asserts that neither group gets it and no write is lost
/// (ruling M4d-Q119), and that all goes on once the stray stops.
async fn waits_for_the_end_of_a_stray(c: &Cluster, l: usize, voter: usize) -> support::Result {
    c.wait_leader(&[1]).await?;
    let live = [l, voter];
    let (stray, starts) = (group_of(c, 1).unwrap(), c.starts(voter));
    let mut acked = Vec::new();
    let end = tokio::time::Instant::now() + Duration::from_secs(60);
    for n in 0.. {
        if tokio::time::Instant::now() > end {
            break;
        }
        for i in live {
            let key = format!("w{i}-{n}");
            let write = kv_set(&key, b"v".to_vec());
            if rpc(&addr(i), "KVS.Apply", &write[1..]).await.is_ok() {
                acked.push(key);
            }
        }
        assert_eq!(group_of(c, voter), None, "{n}");
        assert!(membership(c, voter).1.is_empty(), "{n}");
        assert_eq!(group_of(c, 1), Some(stray), "{n}");
        assert_ne!(group_of(c, l), Some(stray), "{n}");
    }
    let before = group_of(c, l);
    // It had no quorum.
    assert_eq!(acked, Vec::<String>::new());
    c.shutdown_node(1, true).await?;
    c.wait_leader(&live).await?;
    for n in 0..60 {
        let write = kv_set("after", b"v".to_vec());
        if rpc(&addr(voter), "KVS.Apply", &write[1..]).await.is_ok() {
            break;
        }
        assert!(n < 59);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let id = one_group(c, &live).await?;
    assert!(id != stray && before.is_none_or(|b| b == id));
    assert_eq!(c.starts(voter), starts);
    let state = c.converged(&live).await?;
    assert!(state.kv_get("after").0.is_some());
    Ok(())
}

/// The one line of the held server. It lists the stray, server 1, and says how to tell: by the line
/// that the founder of a group logs.
fn held_once(logs: &Logs) {
    let lines = logs.lines();
    let held: Vec<_> = lines.iter().filter(|l| l.contains(HELD)).collect();
    let [line] = &held[..] else {
        panic!("{held:#?}")
    };
    let (_, stray) = line.split_once("\"s1\" (").unwrap();
    let founded = format!("new Raft group group={}", &stray[..32]);
    assert_eq!(count(logs, &founded), 1, "{lines:#?}");
    // One step, one check, and nothing that could empty the wrong server.
    for text in [
        "`new Raft group`",
        "`Found expected number of peers, attempting bootstrap`",
        "Stop every server of the group",
        "check that it is not the one with your data",
    ] {
        assert!(line.contains(text), "{text}: {line}");
    }
    assert!(!line.contains("empty"), "{line}");
}

// req: RFT-004, RFT-005
#[test]
fn a_group_that_forms_beside_a_stray_waits_for_its_end() {
    // ruling: M4d-Q119 (amended): server 1 is lost and rebuilt when it and server 2 have just formed
    // the group, whose log has not reached server 3.
    let mut sim = sim(400);
    // Server 2 comes last and asks 1, so 3 hears of it by gossip only.
    let join = ["s3", "s1"].map(|h| format!("retry_join = [\"{}\"]", sim.lookup(h)));
    let opts = NodeOpts {
        n: 3,
        expect: 3,
        host_hcl: join.to_vec(),
        start_after: vec![Duration::ZERO, Duration::from_secs(5)],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    let logs = Logs::default();
    sim.client("test", async move {
        // From here to the group ID it takes a few ms.
        while [1, 2].iter().all(|i| membership(&c, *i).1.is_empty()) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        support::isolate(3, &[1, 2]);
        wait_until("the group ID", || group_of(&c, 2).is_some()).await?;
        assert!(membership(&c, 3).1.is_empty());
        support::heal(3, &[1, 2]);
        c.replace_node_bootstrapping(1, STRAY);
        wait_until("the new start", || c.starts(1) == 2).await?;
        waits_for_the_end_of_a_stray(&c, 2, 3).await
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    held_once(&logs);
}

// req: RFT-004, RFT-005
#[test]
fn a_voter_rebuilt_empty_beside_a_stray_waits_for_its_end() {
    // ruling: M4d-Q119 (amended): under its old node ID, and the other voter is the stray. The
    // leader runs on.
    let mut sim = sim(400);
    let join = ["s2", "s3"].map(|h| format!("\"{}\"", sim.lookup(h)));
    let opts = NodeOpts {
        n: 3,
        host_hcl: vec![format!("retry_join = [{}]", join.join(", "))],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    let logs = Logs::default();
    sim.client("test", async move {
        let mut l = c.wait_leader(&c.all()).await?;
        while l == 1 {
            transfer_leader(l).await?;
            l = c.wait_leader(&c.all()).await?;
        }
        let id = one_group(&c, &c.all()).await?;
        write_keys(&c, &c.all()).await?;
        let voter = 5 - l;
        c.replace_node_bootstrapping(1, STRAY);
        c.replace_node(voter, node_uuid(voter));
        wait_until("the new starts", || {
            [1, voter].iter().all(|i| c.starts(*i) == 2)
        })
        .await?;
        waits_for_the_end_of_a_stray(&c, l, voter).await?;
        assert_eq!(c.starts(l), 1);
        assert_eq!(group_of(&c, voter), Some(id));
        let state = c.converged(&[l, voter]).await?;
        let mut keys = (0..100).map(|i| format!("key{i}"));
        assert!(keys.all(|k| state.kv_get(&k).0.is_some()));
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    held_once(&logs);
}

// req: RFT-004
#[test]
fn a_voter_held_while_there_is_no_leader_says_so_once() {
    // ruling: M4d-Q119: the leader is dead and a forged tag holds the voter that was rebuilt
    // empty, so only what the third asks before an election reaches it, at the default timings.
    let mut sim = sim(400);
    let join = ["s1", "s2", "s3"].map(|h| format!("\"{}\"", sim.lookup(h)));
    let opts = NodeOpts {
        n: 3,
        performance: "raft_multiplier = 5".into(),
        hcl: format!("retry_join = [{}]", join.join(", ")),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    shows(&mut sim, "g1", 9, H);
    let (cc, logs) = (c.clone(), Logs::default());
    let lines = logs.clone();
    sim.client("test", async move {
        let mut l = c.wait_leader(&c.all()).await?;
        // Host 1 is the one the forged member joins.
        while l == 1 {
            transfer_leader(l).await?;
            l = c.wait_leader(&c.all()).await?;
        }
        one_group(&c, &c.all()).await?;
        let follower = 5 - l;
        c.replace_node(1, node_uuid(1));
        c.shutdown_node(l, false).await?;
        wait_until("the new start", || c.starts(1) == 2).await?;
        wait_until("the pool", || alive(&c, 1) == 3).await?;
        let vote = || vote_of(&c.server(follower).unwrap());
        let last = vote();
        tokio::time::sleep(Duration::from_secs(180)).await;
        // ruling: M8-Q27: nobody answers its question, so it calls no election.
        assert_eq!(vote(), last);
        assert_eq!(count(&lines, SILENT), 2);
        assert_eq!(group_of(&c, 1), None);
        assert_eq!(count(&lines, HELD), 1);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
}

// req: RFT-004, RFT-002
#[test]
fn a_voter_rebuilt_empty_under_its_node_id_is_refilled_by_its_leader() {
    // ruling: M4d-Q120: the leader runs on, and has purged its log, but not past what it knew the
    // voter to hold.
    let mut sim = sim(300);
    let opts = NodeOpts {
        n: 3,
        // The purge stays this many entries behind.
        hcl: "raft_snapshot_threshold = 60\nraft_trailing_logs = 0".into(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    let logs = Logs::default();
    sim.client("test", async move {
        let l = c.wait_leader(&c.all()).await?;
        // Host 1 is the one the others join: any other joins by itself.
        let voter = if l == 3 { 2 } else { 3 };
        let id = one_group(&c, &c.all()).await?;
        let leader = c.server(l).unwrap();
        let purged = || leader.metrics().borrow().purged.map(|p| p.index);
        while purged().is_none() {
            write_keys(&c, &c.all()).await?;
        }
        let vote = vote_of(&leader);
        let node = node_uuid(voter);
        let known = || {
            let m = leader.metrics();
            let known = m.borrow().replication.as_ref().map(|r| r[&node.as_u128()]);
            known.flatten().map(|id| id.index)
        };
        let held = known();
        c.replace_node(voter, node);
        for starts in 2..=3 {
            wait_until("the new start", || c.starts(voter) == starts).await?;
            let key = format!("after{starts}");
            c.propose(&[l], kv_set(&key, b"v".to_vec())).await?;
            let state = c.converged(&c.all()).await?;
            assert!(
                ["key0", "key99", &key]
                    .iter()
                    .all(|k| state.kv_get(k).0.is_some())
            );
            assert_eq!(one_group(&c, &c.all()).await?, id);
            // Its own answer, not the leader's.
            let read = enc(&KeyRequest {
                key: key.clone(),
                allow_stale: true,
                ..KeyRequest::default()
            });
            let found = rpc(&addr(voter), "KVS.Get", &read).await?;
            assert!(found.windows(key.len()).any(|w| w == key.as_bytes()));
            assert!(purged() < held, "{:?} {held:?}", purged());
            if starts == 2 {
                c.restart_node(voter);
            }
        }
        assert_eq!((c.starts(l), vote_of(&leader)), (1, vote));
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    // All that tells of the loss, under a target that the agent's log shows (rulings M4d-Q120,
    // Q125).
    let line = |l: &&String| l.contains("follower log is reverted;");
    let lines = logs.lines();
    let lines: Vec<_> = lines.iter().filter(line).collect();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].starts_with("openraft::progress::entry "));
}
