//! `Server::call`, the in-process way to the RPC endpoints, on three servers (`rpc.md` §9.2 to
//! §9.4; rulings M5-Q2, Q3, Q17). `call` runs on the test's own host, so a forwarded call dials
//! the leader from there.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::net::SocketAddr;
use std::time::Duration;

use serde::de::{DeserializeOwned, IgnoredAny};
use serde_json::json;
use support::{Cluster, Opts, Result, addr, kv_set, sim, wait_until, within};
use tokio::time::Instant;
use tracing::Level;
use unsu_rpc::{BODY_MAX_ELEMENTS, Request};
use unsu_server::raft::MAX_ENTRY;
use unsu_server::{REQUEST_TOO_LARGE, Server};
use unsu_state::KvRead as _;
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, HealthCheck, IndexedDirEntries, KVSRequest, KeyRequest, NodeService, RegisterRequest,
    TxnRequest,
};

/// `performance.rpc_hold_timeout` by default (config.md §5.7).
const HOLD: Duration = Duration::from_secs(7);
const AT_ONCE: Duration = Duration::from_millis(10);

type Got = std::result::Result<IndexedDirEntries, String>;

fn client() -> SocketAddr {
    "192.0.2.9:40000".parse().unwrap()
}

async fn call<T: DeserializeOwned>(s: &Server, request: Request) -> std::result::Result<T, String> {
    s.call(request, client())
        .await?
        .decode(&unsu_server::Permit::default())
}

/// `KVS.Get` of `k` on `s`, with the options `f` sets.
async fn get(s: &Server, f: impl FnOnce(&mut KeyRequest)) -> Got {
    let mut r = KeyRequest {
        key: "k".into(),
        ..KeyRequest::default()
    };
    f(&mut r);
    call(s, Request::KvsGet(Box::new(r))).await
}

/// Starts the cluster, sets `k` to `v` and waits until every server has it and knows the
/// leader. Returns the leader and a follower.
async fn up(c: &Cluster) -> Result<(usize, usize)> {
    c.started().await?;
    let leader = c.wait_leader(&c.all()).await?;
    c.propose(&c.all(), kv_set("k", b"v".to_vec())).await?;
    wait_until("every server to know the leader", || {
        c.all()
            .iter()
            .all(|i| c.server(*i).and_then(|s| s.leader_addr()) == Some(addr(leader)))
    })
    .await?;
    c.converged(&c.all()).await?;
    let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
    Ok((leader, follower))
}

// req: WIRE-004
#[test]
fn call_reads_on_the_leader_and_on_a_follower() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        for i in c.all() {
            let got = get(&c.server(i).unwrap(), |_| {}).await?;
            assert!(got.known_leader, "s{i}");
            let value = got.entries.unwrap()[0].value.clone();
            assert_eq!(value, Some(Bytes(b"v".to_vec())), "s{i}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn call_on_a_follower_keeps_one_prefix() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        // rpc.md §9.4, §9.16 l.
        for (i, want) in [
            (f, "rpc error making call: unknown KV operation: frob"),
            (leader, "unknown KV operation: frob"),
        ] {
            let frob = Request::KvsApply(Box::new(KVSRequest {
                op: "frob".into(),
                dir_ent: DirEntry {
                    key: "k".into(),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            }));
            let got = call::<bool>(&c.server(i).unwrap(), frob).await;
            assert_eq!(got.unwrap_err(), want);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn call_without_a_leader_holds_then_refuses() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        c.crash(leader);
        c.crash(f);
        let last = c.all().into_iter().find(|i| ![leader, f].contains(i));
        let s = c.server(last.unwrap()).unwrap();
        wait_until("the last server to know no leader", || {
            s.metrics().borrow().current_leader.is_none()
        })
        .await?;
        // rpc.md §9.3; ruling: M4c-Q61.
        let start = Instant::now();
        assert_eq!(get(&s, |_| {}).await.unwrap_err(), "No cluster leader");
        let took = start.elapsed();
        assert!(
            took >= HOLD && took <= HOLD + Duration::from_millis(100),
            "{took:?}"
        );
        let start = Instant::now();
        let stale = get(&s, |r| r.allow_stale = true).await?;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        assert!(!stale.known_leader);
        assert_eq!(stale.entries.unwrap()[0].key, "k");
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-004, ARC-6
#[test]
fn dropping_a_call_ends_its_read() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let (l, f) = (c.server(leader).unwrap(), c.server(f).unwrap());
        let index = f.reader().snapshot().kv_get("k").1;
        let read = {
            let f = f.clone();
            tokio::spawn(async move { get(&f, |r| r.min_query_index = index).await })
        };
        wait_until("the read to block on the leader", || {
            l.blocking_reads() == 1
        })
        .await?;
        assert_eq!(f.detached_reads(), 1);
        read.abort();
        // ruling: M4c-Q89: on the follower and on the leader.
        within(Duration::from_secs(1), "the read to end", || {
            f.detached_reads() == 0 && l.blocking_reads() == 0
        })
        .await
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn an_answered_call_holds_nothing() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let (l, f) = (c.server(leader).unwrap(), c.server(f).unwrap());
        let budget = f.blocking_reply_budget_free();
        for (s, value) in [(&f, b"w"), (&l, b"x")] {
            let index = f.reader().snapshot().kv_get("k").1;
            let blocked = {
                let f = f.clone();
                tokio::spawn(async move { get(&f, |r| r.min_query_index = index).await })
            };
            wait_until("the read to block on the leader", || {
                l.blocking_reads() == 1
            })
            .await?;
            let set = Request::KvsApply(Box::new(KVSRequest {
                op: "set".into(),
                dir_ent: DirEntry {
                    key: "k".into(),
                    value: Some(Bytes(value.to_vec())),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            }));
            call::<bool>(s, set).await?;
            let entry = blocked.await??.entries.unwrap().remove(0);
            assert_eq!(entry.value, Some(Bytes(value.to_vec())));
            c.converged(&c.all()).await?;
        }
        // rulings: M4d-Q7, Q40: what a reply holds until written, and the permits of the calls.
        within(Duration::from_secs(1), "the slots to be free", || {
            [&l, &f].iter().all(|s| {
                (s.client_writes(), s.detached_writes(), s.detached_reads()) == (0, 0, 0)
                    && s.blocking_reads() == 0
            })
        })
        .await?;
        assert_eq!(f.blocking_reply_budget_free(), budget);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn call_refuses_another_datacenter() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (_, f) = up(&c).await?;
        // rpc.md §9.2.
        let got = get(&c.server(f).unwrap(), |r| r.datacenter = "other".into()).await;
        assert_eq!(got.unwrap_err(), "No path to datacenter");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn call_has_the_element_budget_of_an_rpc_body() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let over = usize::try_from(BODY_MAX_ELEMENTS)?;
        for i in [leader, f] {
            let many = Request::CatalogRegister(Box::new(RegisterRequest {
                node: "n1".into(),
                service: Some(Box::new(NodeService {
                    service: "s".into(),
                    tags: Some(vec![String::new(); over]),
                    ..NodeService::default()
                })),
                ..RegisterRequest::default()
            }));
            let got = call::<()>(&c.server(i).unwrap(), many).await;
            // ruling: M4c-Q21: refused by the server asked, so without a prefix.
            assert_eq!(
                got.unwrap_err(),
                "codec.decoder: input exceeds the decode budget of 65536 units"
            );
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn call_refuses_what_servers_would_not_pass_on() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let set = |len: usize| {
            Request::KvsApply(Box::new(KVSRequest {
                op: "set".into(),
                dir_ent: DirEntry {
                    key: "big".into(),
                    value: Some(Bytes(vec![b'x'; len])),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            }))
        };
        let txn = |notes: usize| {
            let check = json!({ "Node": "n", "Name": "c", "Notes": "x".repeat(notes) });
            let op = json!({ "Check": { "Verb": "set", "Check": check } });
            let r: TxnRequest = serde_json::from_value(json!({ "Ops": [op] })).unwrap();
            Request::TxnApply(Box::new(r))
        };
        let fits = {
            let notes = 3 << 20;
            MAX_ENTRY - 1 - (txn(notes).encode().map_err(|e| e.text)?.len() - notes)
        };
        for i in [leader, f] {
            let s = c.server(i).unwrap();
            // ruling: M5-Q50
            let got = call::<bool>(&s, set((4 << 20) - (64 << 10))).await;
            assert_eq!(got.unwrap_err(), REQUEST_TOO_LARGE, "s{i}");
            // 0.4 MB that becomes 4.9 MB: each check gets the name of the node.
            let named = HealthCheck {
                name: "c".into(),
                ..HealthCheck::default()
            };
            let grows = RegisterRequest {
                node: "n".repeat(4096),
                address: "192.0.2.1".into(),
                checks: Some(vec![named; 1100]),
                ..RegisterRequest::default()
            };
            let got = call::<IgnoredAny>(&s, Request::CatalogRegister(Box::new(grows))).await;
            assert_eq!(got.map(drop), Err(REQUEST_TOO_LARGE.to_owned()), "s{i}");
            // Fits as it is, but not with its `CheckID` and `Status` filled in.
            let got = call::<IgnoredAny>(&s, txn(fits)).await;
            assert_eq!(got.map(drop), Err(REQUEST_TOO_LARGE.to_owned()), "s{i}");
        }
        for i in c.all() {
            assert_eq!(c.server(i).unwrap().client_writes(), 0, "s{i}");
        }
        for i in [leader, f] {
            // rpc.md §5.1: `false` for a `set` that is written.
            assert!(
                !call::<bool>(&c.server(i).unwrap(), set(3 << 20)).await?,
                "s{i}"
            );
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-6, SEC-004
#[test]
fn a_reply_that_does_not_decode_shows_nothing_of_it() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let logs = support::capture::Logs::default();
    let seen = logs.clone();
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        let read = Request::KvsGet(Box::new(KeyRequest {
            key: "k".into(),
            ..KeyRequest::default()
        }));
        let got = call::<u64>(&c.server(leader).unwrap(), read).await;
        let text = "unsu: cannot decode the KVS.Get reply";
        assert_eq!(got.unwrap_err(), text);
        // The method only: a decode error can quote the reply.
        assert_eq!(seen.count(Level::WARN, text), 1);
        assert!(seen.lines().iter().any(|l| l.ends_with(text)));
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run()).unwrap();
}
