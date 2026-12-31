//! Internal gRPC on `0x08`: `OperatorService/TransferLeader` and the connection limits
//! (`rpc.md` §5.1, §8.2, §9.14; `http-api.md` §7.3; rulings M4c-Q138, Q139). The client is an
//! `h2` client that dials `0x08` itself.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/grpc.rs"]
mod client;
mod support;

use std::net::IpAddr;
use std::time::Duration;

use client::{Answer, answer, call, connect, send_call, up};
use kiyome_rpc::{ClientTls, EMPTY_MAP, Preamble, TurmoilNet};
use support::{
    Cluster, ELECTION_MAX, NodeOpts, Opts, Result, TICK, addr, enc, host, node_id, rpc, wait_until,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::time::Instant;
use unsu_structs::{Session, SessionRequest};

/// rpc.md §5.1, §9.14: the method's path.
const TRANSFER_LEADER: &str = "/hashicorp.consul.internal.operator.OperatorService/TransferLeader";
/// rpc.md §8.1: `limits.rpc_handshake_timeout` by default.
const HANDSHAKE: Duration = Duration::from_secs(5);

/// Host `i`'s server ID in a cluster of `n` (ruling M4c-Q97).
fn id(i: usize, n: usize) -> String {
    uuid::Uuid::from_u128(node_id(i, n)).to_string()
}

/// A `TransferLeaderRequest` message (rpc.md §5.1): field 1 the ID, absent when `None`.
fn message(id: Option<&str>) -> Vec<u8> {
    let mut proto = Vec::new();
    if let Some(id) = id {
        proto.push(0x0a);
        proto.push(u8::try_from(id.len()).unwrap());
        proto.extend_from_slice(id.as_bytes());
    }
    let mut m = vec![0];
    m.extend_from_slice(&u32::try_from(proto.len()).unwrap().to_be_bytes());
    m.extend(proto);
    m
}

async fn transfer(i: usize, id: Option<&str>) -> Result<Answer> {
    call(i, TRANSFER_LEADER, message(id)).await
}

/// Waits until every running server names one leader other than `old`; returns it.
async fn moved_from(c: &Cluster, old: usize) -> Result<usize> {
    wait_until("a new leader known to all", || {
        c.leader(&c.running())
            .is_some_and(|l| l != old && c.running().len() == c.n)
    })
    .await?;
    let new = c.leader(&c.running()).unwrap();
    for i in c.running() {
        let named: String =
            kiyome_codec::from_slice(&rpc(&addr(i), "Status.Leader", &EMPTY_MAP).await?)?;
        assert_eq!(named, addr(new), "s{i}");
    }
    Ok(new)
}

fn paused(c: &Cluster) -> Vec<bool> {
    let servers = c.running().into_iter().map(|i| c.server(i).unwrap());
    servers.map(|s| s.transferring()).collect()
}

fn turmoil_ip(i: usize) -> IpAddr {
    turmoil::lookup(host(i))
}

// req: RFT-005, WIRE-007
#[test]
fn transfer_leader_success_matches_section_9_14() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        // rpc.md §9.14: an empty request, then HEADERS, one DATA and the trailers.
        let a = transfer(leader, None).await?;
        a.succeeded();
        moved_from(&c, leader).await?;
        // ruling M4c-Q139: heartbeats run again.
        assert_eq!(paused(&c), [false; 3]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, WIRE-004
#[test]
fn follower_forwards_transfer_leader_with_authority_leader() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        let f = c.all().into_iter().find(|i| *i != leader).unwrap();
        let a = transfer(f, None).await?;
        a.succeeded();
        moved_from(&c, leader).await?;
        // rpc.md §9.14: on a server-to-server 0x08 connection, with `:authority` `leader`.
        let from_f = c.accepted(leader);
        assert!(from_f.contains(&(turmoil_ip(f), 0x08)), "{from_f:?}");
        assert_eq!(c.server(leader).unwrap().grpc_authorities(), ["leader"]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005
#[test]
fn relay_waits_for_the_leaders_bound_not_the_client_timeout() {
    // With five servers a transfer waits for their leases (2 s) first, longer than this
    // `rpc_client_timeout`; the relay waits for the leader's hold and bound besides.
    let mut sim = support::sim(120);
    let opts = Opts {
        hcl: "limits {\n  rpc_client_timeout = \"500ms\"\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 5, &opts);
    sim.client("test", async move {
        let leader = up(&c).await?;
        let f = c.all().into_iter().find(|i| *i != leader).unwrap();
        let start = Instant::now();
        transfer(f, None).await?.succeeded();
        assert!(start.elapsed() > Duration::from_millis(500));
        moved_from(&c, leader).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, WIRE-006
#[test]
fn follower_relays_transfer_leader_over_tls() {
    // Under `verify_incoming` a plain `0x08` is refused, so the client and the
    // follower's relay both go through `0x03`, TLS, then the inner `0x08` (rpc.md §1, §8.1).
    let pki = support::Pki::new();
    let hcl = pki.hcl("verify_incoming = true\n    verify_server_hostname = true");
    let client = pki.client("client.dc1.consul");
    let mut sim = support::sim(120);
    let c = Cluster::start(
        &mut sim,
        3,
        &Opts {
            hcl,
            ..Opts::default()
        },
    );
    sim.client("test", async move {
        let leader = up(&c).await?;
        let f = c.all().into_iter().find(|i| *i != leader).unwrap();
        let preamble = Preamble {
            tls: Some(ClientTls {
                byte: Some(0x03),
                config: client,
                server_name: "server.dc1.consul".try_into()?,
            }),
            byte: 0x08,
        };
        let io = kiyome_rpc::dial(&TurmoilNet, &addr(f), &preamble, HANDSHAKE).await?;
        let (mut send, conn) = h2::client::handshake(io).await?;
        tokio::spawn(conn);
        // ruling: M10-Q25: refusals are counted in what TLS takes.
        let mut refused = Vec::new();
        for _ in 0..1000 {
            refused.push(send_call(&mut send, "s", "/x/y", Vec::new()).await?.0);
        }
        for response in refused {
            answer(response).await?.refused("12", "unknown method /x/y");
        }
        let (response, _stream) =
            send_call(&mut send, &host(f), TRANSFER_LEADER, message(None)).await?;
        answer(response).await?.succeeded();
        // Not `moved_from`: its plain `Status.Leader` is refused under `verify_incoming`.
        wait_until("a new leader", || {
            c.leader(&c.all()).is_some_and(|l| l != leader)
        })
        .await?;
        // The relay reached the leader, on connections from the follower that start with `0x03`.
        assert_eq!(c.server(leader).unwrap().grpc_authorities(), ["leader"]);
        let from: Vec<u8> = c
            .accepted(leader)
            .into_iter()
            .filter_map(|(p, b)| (p == turmoil_ip(f)).then_some(b))
            .collect();
        assert_ne!(from.len(), 0);
        assert!(from.iter().all(|b| *b == 0x03), "{from:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, WIRE-007
#[test]
fn transfer_leader_refusals_match_section_5_1() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        let term = c.server(leader).unwrap().metrics().borrow().current_term;
        // rpc.md §5.1, http-api.md §7.3: status 2 and the exact texts.
        transfer(leader, Some(&id(leader, 3)))
            .await?
            .refused("2", "cannot transfer leadership to itself");
        let fresh = "6f1c9a52-4f39-4c2e-9d0a-3b8e1f5d7c21";
        transfer(leader, Some(fresh)).await?.refused(
            "2",
            &format!("Could not find address for server id {fresh}"),
        );
        tokio::time::sleep(2 * ELECTION_MAX).await;
        assert_eq!(c.leader(&c.all()), Some(leader));
        assert_eq!(
            c.server(leader).unwrap().metrics().borrow().current_term,
            term
        );
        Ok(())
    });
    sim.run().unwrap();

    let mut sim = support::sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        transfer(1, None).await?.refused("2", "cannot find peer");
        assert_eq!(c.leader(&[1]), Some(1));
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, ARC-6
#[test]
fn transfer_leader_restores_heartbeats_on_every_path() {
    // A success, then a call reset during the step-down.
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 5, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        transfer(leader, None).await?.succeeded();
        let leader = moved_from(&c, leader).await?;
        assert_eq!(paused(&c), [false; 5]);
        let s = c.server(leader).unwrap();
        let mut send = connect(leader).await?;
        let (_response, mut stream) =
            send_call(&mut send, &host(leader), TRANSFER_LEADER, message(None)).await?;
        wait_until("the step-down", || s.transferring()).await?;
        stream.send_reset(h2::Reason::CANCEL);
        // ruling M4c-Q139: the guard is dropped with the call.
        let start = Instant::now();
        wait_until("heartbeats again", || !s.transferring()).await?;
        assert!(start.elapsed() <= Duration::from_millis(10) + 10 * TICK);
        assert_eq!(paused(&c), [false; 5]);
        Ok(())
    });
    sim.run().unwrap();

    // Two servers, the follower crashed: it does not answer.
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 2, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        let leader = up(&c).await?;
        let f = 3 - leader;
        c.crash(f);
        wait_until("the crash", || c.server(f).is_none()).await?;
        let start = Instant::now();
        let a = transfer(leader, None).await?;
        // http-api.md §7.3; ruling: M8-Q20
        a.refused("2", TIMEOUT);
        assert!(start.elapsed() >= Duration::from_secs(5));
        assert!(!c.server(leader).unwrap().transferring());
        c.restart(f);
        // The old one, unless it has stepped down meanwhile (ruling M8-Q27).
        let leader = c.wait_leader(&c.all()).await?;
        assert_eq!(paused(&c), [false; 2]);
        // A pool of its own: `rpc`'s outlives the first simulation.
        let named: String = support::call(&addr(f), "Status.Leader").await;
        assert_eq!(named, addr(leader));
        Ok(())
    });
    cc.run(&mut sim);
}

/// ruling: M8-Q20: how long a transfer waits with up to three voters, and after a failed one how
/// long the next is refused (ruling M4d-Q87).
const BOUND: Duration = Duration::from_secs(5);
/// With more voters at `raft_multiplier` 1: the lease and a heartbeat come before that.
const LONG_BOUND: Duration = Duration::from_millis(7_100);
/// http-api.md §7.3
const TIMEOUT: &str = "leadership transfer timeout";
/// ruling M4d-Q87, unsu text.
const IN_PROGRESS: &str = "another leadership transfer is in progress";

/// ruling M4d-Q87, unsu text: `left` is the time to wait.
fn cooling(left: &str) -> String {
    format!("the last leadership transfer did not complete; try again in {left}")
}

// req: RFT-005, ARC-6
#[test]
fn one_transfer_runs_at_a_time_and_a_failed_one_starts_a_cooldown() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        let s = c.server(leader).unwrap();
        // A membership change that does not end within the bound.
        let change = s.membership_lock().lock().await;
        let first = tokio::spawn(async move { transfer(leader, None).await.unwrap() });
        wait_until("the step-down", || s.transferring()).await?;
        let start = Instant::now();
        // ruling M4d-Q87: refused at once, and the first one's deadline stays.
        while start.elapsed() + Duration::from_millis(200) < BOUND {
            let at = Instant::now();
            transfer(leader, None).await?.refused("2", IN_PROGRESS);
            assert!(at.elapsed() <= 10 * TICK, "{:?}", at.elapsed());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        first.await?.refused("2", TIMEOUT);
        let failed = Instant::now();
        assert!(failed - start <= BOUND + 10 * TICK, "{:?}", failed - start);
        // Refused for one bound, which a refusal does not extend.
        transfer(leader, None).await?.refused("2", &cooling("5s"));
        assert!(!s.transferring());
        // rpc.md §5.1's refusals come first.
        transfer(leader, Some(&id(leader, 3)))
            .await?
            .refused("2", "cannot transfer leadership to itself");
        drop(change);
        tokio::time::sleep_until(failed + BOUND - Duration::from_millis(500)).await;
        transfer(leader, None).await?.refused("2", &cooling("1s"));
        tokio::time::sleep_until(failed + BOUND).await;
        transfer(leader, None).await?.succeeded();
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, ARC-6
#[test]
fn a_reset_transfer_starts_the_cooldown() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 5, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        let s = c.server(leader).unwrap();
        let mut send = connect(leader).await?;
        let (_response, mut stream) =
            send_call(&mut send, &host(leader), TRANSFER_LEADER, message(None)).await?;
        wait_until("the step-down", || s.transferring()).await?;
        stream.send_reset(h2::Reason::CANCEL);
        wait_until("heartbeats again", || !s.transferring()).await?;
        let reset = Instant::now();
        // ruling M4d-Q87
        transfer(leader, None).await?.refused("2", &cooling("8s"));
        tokio::time::sleep_until(reset + LONG_BOUND).await;
        transfer(leader, None).await?.succeeded();
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, ARC-6
#[test]
fn a_successful_transfer_sets_no_cooldown() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let mut leader = up(&c).await?;
        // Four transfers over three servers: one of them leads, and transfers, twice.
        for _ in 0..4 {
            transfer(leader, None).await?.succeeded();
            leader = moved_from(&c, leader).await?;
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, RFT-004, ARC-6
#[test]
fn looped_transfers_leave_the_leader_time_for_its_own_work() {
    let mut sim = support::sim(120);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 3,
            performance: "raft_multiplier = 1".into(),
            ..NodeOpts::default()
        },
    );
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let s = c.server(leader).unwrap();
        wait_until("the leader's node", || {
            s.reader().snapshot().node(&host(leader)).is_some()
        })
        .await?;
        let create = enc(&SessionRequest {
            op: "create".into(),
            session: Session {
                node: host(leader),
                ttl: "10s".into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        });
        let session: String =
            kiyome_codec::from_slice(&rpc(&addr(leader), "Session.Apply", &create).await?)?;
        // A membership change that does not end, so each transfer runs to its bound: it holds what
        // the leader does as long as one whose target hangs.
        let _change = s.membership_lock().lock().await;
        // Three clients that call again at once, half a bound apart, so calls always overlap.
        let mut loops = tokio::task::JoinSet::new();
        for i in 0..3 {
            loops.spawn(async move {
                tokio::time::sleep(i * BOUND / 2).await;
                loop {
                    let a = transfer(leader, None).await.unwrap();
                    assert_eq!(a.grpc().0, "2", "{a:?}");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            });
        }
        // ruling M4d-Q87: the session's 20 s timer (server.md §6.2), at most one pause, and
        // the paused share of the time.
        let start = Instant::now();
        let (mut paused, mut samples) = (0, 0);
        let mut expired = None;
        while start.elapsed() < 8 * BOUND {
            samples += 1;
            paused += u32::from(s.transferring());
            if expired.is_none() && s.reader().snapshot().session(&session).is_none() {
                expired = Some(start.elapsed());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            expired.is_some_and(|t| t <= Duration::from_secs(21) + BOUND),
            "{expired:?}"
        );
        // Of eight bounds, every second one is paused.
        assert!(
            (40..=55).contains(&(paused * 100 / samples)),
            "{paused} of {samples}"
        );
        assert_eq!(c.leader(&c.all()), Some(leader));
        assert!(loops.try_join_next().is_none());
        loops.abort_all();
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-6, WIRE-007
#[test]
fn grpc_limits_hold() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        let own = id(leader, 3);
        let answered = || async {
            let a = transfer(leader, Some(&own)).await.unwrap();
            a.refused("2", "cannot transfer leadership to itself");
        };
        // ruling M4c-Q138: `0x08` and nothing more is closed after the handshake timeout.
        let mut io = turmoil::net::TcpStream::connect(addr(leader)).await?;
        io.write_all(&[0x08]).await?;
        let start = Instant::now();
        let mut sink = Vec::new();
        let _ = io.read_to_end(&mut sink).await;
        let took = start.elapsed();
        assert!(
            took >= HANDSHAKE && took <= HANDSHAKE + 10 * TICK,
            "{took:?}"
        );
        answered().await;
        // ruling M4c-Q138: a message of 4 097 bytes answers status 8, unsu text.
        let mut big = vec![0];
        big.extend(4097u32.to_be_bytes());
        big.extend(vec![0x41; 4097]);
        let a = call(leader, TRANSFER_LEADER, big).await?;
        a.refused("8", "request message larger than 4096 bytes");
        answered().await;
        // ruling M4c-Q138: any other path answers status 12.
        let a = call(leader, "/x/y", message(None)).await?;
        a.refused("12", "unknown method /x/y");
        answered().await;
        // rulings M4c-Q138, M10-Q11: at most 16 calls; the 17th is refused, unsu text.
        let mut send = connect(leader).await?;
        let mut open = Vec::new();
        for _ in 0..16 {
            let request = http::Request::post(format!("http://s{TRANSFER_LEADER}")).body(())?;
            open.push(send.clone().ready().await?.send_request(request, false)?);
        }
        let (response, _stream) =
            send_call(&mut send, "s", TRANSFER_LEADER, message(Some(&own))).await?;
        let a = answer(response).await?;
        a.refused("8", "more than 16 calls at once on this connection");
        drop(open);
        answered().await;
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-6, WIRE-004
#[test]
fn follower_relays_at_most_four_transfers() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        let f = c.all().into_iter().find(|i| *i != leader).unwrap();
        let s = c.server(f).unwrap();
        // Below election_timeout_min, so no election starts while the link is held.
        turmoil::hold(host(f), host(leader));
        let relays: Vec<_> = (0..4)
            .map(|_| tokio::spawn(async move { transfer(f, None).await.unwrap() }))
            .collect();
        wait_until("four relays", || s.grpc_relays() == 4).await?;
        // ruling M4c-Q147: the fifth is refused at once, unsu text.
        let start = Instant::now();
        transfer(f, None)
            .await?
            .refused("2", "too many leadership transfers in flight");
        assert!(start.elapsed() <= 10 * TICK, "{:?}", start.elapsed());
        turmoil::release(host(f), host(leader));
        // ruling M4d-Q87: the leader runs the first and refuses the others.
        let mut done = 0;
        for r in relays {
            let a = r.await?;
            if a.grpc().0 == "0" {
                a.succeeded();
                done += 1;
            } else {
                a.refused("2", IN_PROGRESS);
            }
        }
        assert_eq!(done, 1);
        assert_eq!(s.grpc_relays(), 0);
        moved_from(&c, leader).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, ARC-6
#[test]
fn reset_during_a_relay_resumes_the_leaders_heartbeats() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 5, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        let f = c.all().into_iter().find(|i| *i != leader).unwrap();
        let on_leader = c.server(leader).unwrap();
        let mut send = connect(f).await?;
        let (_response, mut stream) =
            send_call(&mut send, &host(f), TRANSFER_LEADER, message(None)).await?;
        wait_until("the leader's step-down", || on_leader.transferring()).await?;
        stream.send_reset(h2::Reason::CANCEL);
        // ruling M4c-Q139: the follower drops the relay and its connection, so the leader
        // drops the call and its pause.
        let start = Instant::now();
        wait_until("heartbeats again", || !on_leader.transferring()).await?;
        assert!(start.elapsed() <= Duration::from_millis(20) + 10 * TICK);
        assert_eq!(c.server(f).unwrap().grpc_relays(), 0);
        assert_eq!(paused(&c), [false; 5]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004, RFT-005, WIRE-007
#[test]
fn transfer_in_the_process() {
    let mut sim = support::sim(120);
    // The dial of a crashed leader fails before the followers elect a new one.
    let opts = Opts {
        hcl: "limits {\n  rpc_handshake_timeout = \"200ms\"\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let mut leader = up(&c).await?;
        let follower = |l: usize| c.all().into_iter().find(|i| *i != l).unwrap();
        // These calls run on the clock of the test, which is not that of the server: it could end
        // the wait for the leader's own lease too early.
        let lease = || tokio::time::sleep(ELECTION_MAX + Duration::from_millis(100));
        // On the leader, then through a follower.
        for through in [false, true] {
            let i = if through { follower(leader) } else { leader };
            let s = c.server(i).unwrap();
            // rpc.md §5.1, http-api.md §7.3.
            let own = id(leader, 3);
            assert_eq!(
                s.transfer_leadership(Some(&own)).await,
                Err("cannot transfer leadership to itself".into())
            );
            for id in ["nope", "%41", "é\n"] {
                assert_eq!(
                    s.transfer_leadership(Some(id)).await,
                    Err(format!("Could not find address for server id {id}"))
                );
            }
            lease().await;
            assert_eq!(s.transfer_leadership(None).await, Ok(()));
            leader = moved_from(&c, leader).await?;
            let named = id((1..=3).find(|i| *i != leader).unwrap(), 3);
            let i = if through { follower(leader) } else { leader };
            let s = c.server(i).unwrap();
            lease().await;
            assert_eq!(s.transfer_leadership(Some(&named)).await, Ok(()));
            leader = moved_from(&c, leader).await?;
        }

        // ruling M4c-Q147: as over gRPC. The calls dial from the test's own host.
        let f = follower(leader);
        let s = c.server(f).unwrap();
        turmoil::hold("test", host(leader));
        let relays: Vec<_> = (0..4)
            .map(|_| {
                let s = s.clone();
                tokio::spawn(async move { s.transfer_leadership(None).await })
            })
            .collect();
        wait_until("four relays", || s.grpc_relays() == 4).await?;
        assert_eq!(
            s.transfer_leadership(None).await,
            Err("too many leadership transfers in flight".into())
        );
        turmoil::release("test", host(leader));
        let mut done = 0;
        for r in relays {
            match r.await? {
                Ok(()) => done += 1,
                Err(e) => assert_eq!(e, IN_PROGRESS),
            }
        }
        assert_eq!((done, s.grpc_relays()), (1, 0));
        leader = moved_from(&c, leader).await?;

        // ruling M4c-Q146: a relay that fails has the prefix of rpc.md §9.4.
        let f = follower(leader);
        c.crash(leader);
        wait_until("the crash", || c.server(leader).is_none()).await?;
        let s = c.server(f).unwrap();
        assert_eq!(s.leader_addr(), Some(addr(leader)));
        let e = s.transfer_leadership(None).await.unwrap_err();
        assert!(e.starts_with("rpc error making call: "), "{e}");
        Ok(())
    });
    cc.run(&mut sim);
}
