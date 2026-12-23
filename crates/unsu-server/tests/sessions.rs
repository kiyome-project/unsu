//! The leader's session TTL timers (Task 13): a session expires 2 × TTL after its create,
//! renew, leader establishment or restore, and only the leader holds timers (`server.md` §6.2;
//! rulings M4d-Q49, Q59).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use serde::de::DeserializeOwned;
use support::{
    Cluster, NodeOpts, Result, addr, enc, random, rpc, sim, snapshot_call, snapshot_header,
    transfer_leader, wait_until, within,
};
use tokio::time::{Instant, sleep_until};
use unsu_structs::{
    HealthCheck, IndexedSessions, RegisterRequest, Session, SessionRequest, SessionSpecificRequest,
};

const MS: Duration = Duration::from_millis(1);
const S: Duration = Duration::from_secs(1);
/// `rpc.md` §6: `Op` 0 saves, 1 restores.
const SAVE: i64 = 0;
const RESTORE: i64 = 1;
/// The config's datacenter (config.md §4: `datacenter` defaults to `dc1`).
const DC: &str = "dc1";

fn three() -> NodeOpts {
    NodeOpts {
        n: 3,
        ..NodeOpts::default()
    }
}

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

/// Waits for a leader whose state holds node `s2` with `serfHealth`, registered by its
/// reconciler (`server.md` §5.1), and returns it.
async fn leader(c: &Cluster) -> Result<usize> {
    c.started().await?;
    let l = c.wait_leader(&c.all()).await?;
    wait_until("the reconciler registers s2", || {
        let snap = c.server(l).unwrap().reader().snapshot();
        snap.node_checks("s2").any(|k| k.check_id == "serfHealth")
    })
    .await?;
    Ok(l)
}

/// Creates a session on node `s2` with `ttl` and `checks` through leader `l`'s `Session.Apply`:
/// its ID, and when the reply came.
async fn create(l: usize, ttl: &str, checks: &[&str]) -> Result<(String, Instant)> {
    let body = enc(&SessionRequest {
        op: "create".into(),
        session: Session {
            node: "s2".into(),
            ttl: ttl.into(),
            checks: (!checks.is_empty()).then(|| checks.iter().map(|c| (*c).into()).collect()),
            ..Session::default()
        },
        ..SessionRequest::default()
    });
    let id: String = de(&rpc(&addr(l), "Session.Apply", &body).await?);
    Ok((id, Instant::now()))
}

/// Whether `Session.Get` on host `i` lists session `id`.
async fn listed(i: usize, id: &str) -> Result<bool> {
    let body = enc(&SessionSpecificRequest {
        session_id: id.into(),
        ..SessionSpecificRequest::default()
    });
    let reply: IndexedSessions = de(&rpc(&addr(i), "Session.Get", &body).await?);
    Ok(reply.sessions.is_some_and(|s| s.iter().any(|x| x.id == id)))
}

/// Asserts that host `i` lists `id` at `t + 19.9 s` and not at `t + 20.5 s`: a TTL of 10 s
/// (`server.md` §6.2, S1: gone 20.012 to 20.065 s after).
async fn expires_20s_after(i: usize, id: &str, t: Instant) -> Result {
    sleep_until(t + 19_900 * MS).await;
    assert!(listed(i, id).await?, "{id} gone before 19.9 s");
    sleep_until(t + 20_500 * MS).await;
    assert!(!listed(i, id).await?, "{id} still there at 20.5 s");
    Ok(())
}

/// A check-only register of `chk1` on node `s2` with `status` (`Catalog.Register`).
fn chk1(status: &str) -> Vec<u8> {
    enc(&RegisterRequest {
        node: "s2".into(),
        skip_node_update: true,
        check: Some(Box::new(HealthCheck {
            node: "s2".into(),
            check_id: "chk1".into(),
            name: "chk1".into(),
            status: status.into(),
            ..HealthCheck::default()
        })),
        ..RegisterRequest::default()
    })
}

// req: KV-001, RFT-004
#[test]
fn session_expires_by_the_documented_rule() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = leader(&c).await?;
        let (ten, t10) = create(l, "10s", &[]).await?;
        let (twenty, t20) = create(l, "20s", &[]).await?;
        expires_20s_after(l, &ten, t10).await?;
        // server.md §6.2, S1: TTL 20 s gone 40.041 s after.
        sleep_until(t20 + 39_900 * MS).await;
        assert!(listed(l, &twenty).await?);
        sleep_until(t20 + 40_500 * MS).await;
        assert!(!listed(l, &twenty).await?);
        assert_eq!(c.server(l).unwrap().session_expiries(), 2);
        Ok(())
    });
    sim.run()
}

// req: KV-001, RFT-004
#[test]
fn ttl_timers_rebuild_after_leader_change() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = leader(&c).await?;
        let (id, t0) = create(l, "10s", &[]).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        assert_eq!(c.server(l).unwrap().session_timers(), 1);
        for f in &others {
            assert_eq!(c.server(*f).unwrap().session_timers(), 0, "s{f}");
        }
        // server.md §6.2, S5: transferred 12 s after the create.
        sleep_until(t0 + 12 * S).await;
        transfer_leader(l).await?; // ruling: M4c-Q139
        let new = c.wait_leader(&others).await?;
        wait_until("the new leader establishes", || {
            c.node(new).unwrap().establishments() == 1
        })
        .await?;
        let t = Instant::now();
        within(S, "the old leader drops its timers", || {
            c.server(l).unwrap().session_timers() == 0
        })
        .await?;
        expires_20s_after(new, &id, t).await?;
        assert_eq!(c.server(l).unwrap().session_expiries(), 0);
        Ok(())
    });
    sim.run()
}

// req: KV-001, RFT-004
#[test]
fn ttl_timers_rebuild_after_restore() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = leader(&c).await?;
        let (id, t0) = create(l, "10s", &[]).await?;
        sleep_until(t0 + 2 * S).await;
        let (reply, archive) =
            snapshot_call(&addr(l), &snapshot_header(SAVE, false, DC), None, false).await?;
        assert_eq!(reply.error, "");
        // server.md §6.2, S6: restored 8.15 s after the create, gone 19.96 s after the restore.
        sleep_until(t0 + 8 * S).await;
        let header = snapshot_header(RESTORE, false, DC);
        let (reply, _) = snapshot_call(&addr(l), &header, Some(&archive), true).await?;
        assert_eq!(reply.error, "");
        let r = Instant::now();
        expires_20s_after(l, &id, r).await
    });
    sim.run()
}

// req: KV-001, RFT-004
#[test]
fn warning_check_invalidation_follows_task_3() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = leader(&c).await?;
        rpc(&addr(l), "Catalog.Register", &chk1("passing")).await?;
        let (id, t0) = create(l, "10s", &["chk1"]).await?;
        sleep_until(t0 + S).await;
        rpc(&addr(l), "Catalog.Register", &chk1("warning")).await?;
        // server.md §6.4, S3b: a warning keeps the session.
        sleep_until(t0 + 10 * S).await;
        assert!(listed(l, &id).await?);
        sleep_until(t0 + 11 * S).await;
        rpc(&addr(l), "Catalog.Register", &chk1("critical")).await?;
        within(S, "critical invalidates the session", || {
            c.server(l)
                .unwrap()
                .reader()
                .snapshot()
                .session(&id)
                .is_none()
        })
        .await?;
        // ruling: M4d-Q49: its timer finds it gone at 20 s and proposes nothing.
        sleep_until(t0 + 25 * S).await;
        let s = c.server(l).unwrap();
        assert_eq!((s.session_expiries(), s.session_timers()), (0, 0));
        Ok(())
    });
    sim.run()
}

// req: KV-001, RFT-004
#[test]
fn renew_of_an_unknown_session_arms_nothing() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = leader(&c).await?;
        for seed in 0..1000 {
            let id = uuid::Uuid::from_slice(&random(seed, 16))?.to_string();
            let body = enc(&SessionSpecificRequest {
                session_id: id,
                ..SessionSpecificRequest::default()
            });
            // rpc.md §3.1: no error, `Sessions` nil.
            let reply: IndexedSessions = de(&rpc(&addr(l), "Session.Renew", &body).await?);
            assert!(reply.sessions.is_none());
        }
        assert_eq!(c.server(l).unwrap().session_timers(), 0);
        Ok(())
    });
    sim.run()
}

// req: KV-001, RFT-004
#[test]
fn renew_restarts_and_destroy_drops_the_timer() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = leader(&c).await?;
        let (id, t0) = create(l, "10s", &[]).await?;
        let (other, _) = create(l, "10s", &[]).await?;
        assert_eq!(c.server(l).unwrap().session_timers(), 2);
        let destroy = enc(&SessionRequest {
            op: "destroy".into(),
            session: Session {
                id: other,
                ..Session::default()
            },
            ..SessionRequest::default()
        });
        rpc(&addr(l), "Session.Apply", &destroy).await?;
        assert_eq!(c.server(l).unwrap().session_timers(), 1);
        // server.md §6.2, S2: renewed at 12 s, gone 20.04 s after the renew.
        sleep_until(t0 + 12 * S).await;
        let body = enc(&SessionSpecificRequest {
            session_id: id.clone(),
            ..SessionSpecificRequest::default()
        });
        rpc(&addr(l), "Session.Renew", &body).await?;
        let renewed = Instant::now();
        expires_20s_after(l, &id, renewed).await
    });
    sim.run()
}
