//! `retry_join` (Task 11): a server joins the LAN pool through its `retry_join` entries every
//! `retry_interval` until one answers, at most `retry_max + 1` times, and refuses cloud auto-join
//! entries without echoing them (`config.md` §5.1, §9.2; ruling M4d-Q26).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use kiyome_gossip::MemberStatus;
use kiyome_testkit::SeqIdGen;
use support::{Cluster, NodeOpts, Result, config, sim, wait_until};
use unsu_server::NodeOptions;

/// The text a server that ran out of join attempts exits with (`config.md` §9.2
/// `fail-retry-max`).
const EXHAUSTED: &str = "agent: max join LAN retry exhausted, exiting";
const S: Duration = Duration::from_secs(1);

/// Polls `cond` every 10 ms for at most `limit` of simulated time.
async fn within(limit: Duration, what: &str, mut cond: impl FnMut() -> bool) -> Result {
    let end = tokio::time::Instant::now() + limit;
    while tokio::time::Instant::now() < end {
        if cond() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(format!("not within {limit:?}: {what}").into())
}

/// The alive members host `i`'s LAN pool lists.
fn alive(c: &Cluster, i: usize) -> usize {
    c.node(i).map_or(0, |n| {
        let m = n.membership().lan().members();
        m.iter().filter(|m| m.status == MemberStatus::Alive).count()
    })
}

/// One server whose only `retry_join` entry is the test client's host, where nothing listens.
fn nobody(extra: &str) -> NodeOpts {
    NodeOpts {
        n: 1,
        host_hcl: vec![format!("retry_join = [\"test\"]\n{extra}")],
        ..NodeOpts::default()
    }
}

// req: RFT-004
#[test]
fn retry_join_retries_until_a_peer_answers() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 2,
            retry_join_to_first: true,
            hcl: "retry_interval = \"5s\"".into(),
            start_after: vec![12 * S],
            ..NodeOpts::default()
        },
    );
    sim.client("test", async move {
        wait_until("s2 starts", || c.node(2).is_some()).await?;
        let s2 = c.node(2).unwrap();
        let before = Duration::from_millis(11_900).saturating_sub(sim_now());
        tokio::time::sleep(before).await;
        assert_eq!(alive(&c, 2), 1, "s2 is no member before s1 starts");
        assert!(c.node(1).is_none());
        // One interval plus one TCP stream timeout (gossip.md §9.1).
        within(
            5 * S + 10 * S + Duration::from_millis(100),
            "s2 joins",
            || alive(&c, 2) == 2,
        )
        .await?;
        assert!(s2.join_attempts() >= 2, "{}", s2.join_attempts());
        Ok(())
    });
    sim.run()
}

/// The simulated time since the start.
fn sim_now() -> Duration {
    turmoil::sim_elapsed().unwrap()
}

// req: RFT-004
#[test]
fn retry_max_exhausted_reports_the_documented_text() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &nobody("retry_max = 2\nretry_interval = \"1s\""));
    sim.client("test", async move {
        wait_until("s1 starts", || c.node(1).is_some()).await?;
        let s1 = c.node(1).unwrap();
        let mut fatal = s1.fatal();
        tokio::time::timeout(30 * S, fatal.wait_for(Option::is_some)).await??;
        // config.md §9.2: `-retry-max=2` made three attempts.
        assert_eq!(s1.join_attempts(), 3);
        assert_eq!(fatal.borrow().as_deref(), Some(EXHAUSTED));
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn retry_join_stops_after_the_first_success() -> Result {
    let mut sim = sim(150);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 2,
            retry_join_to_first: true,
            hcl: "retry_interval = \"5s\"".into(),
            start_after: vec![Duration::ZERO, 5 * S],
            ..NodeOpts::default()
        },
    );
    sim.client("test", async move {
        wait_until("s2 joins", || alive(&c, 2) == 2).await?;
        let s2 = c.node(2).unwrap();
        assert_eq!(s2.join_attempts(), 1);
        tokio::time::sleep(120 * S).await;
        assert_eq!(s2.join_attempts(), 1);
        assert!(s2.fatal().borrow().is_none());
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn shutdown_during_a_pending_retry_join_waits_for_the_pools() -> Result {
    let mut sim = sim(60);
    // `bootstrap_expect` 3 alone keeps the bootstrap task waiting for servers too.
    let c = Cluster::start_nodes(&mut sim, &nobody("bootstrap_expect = 3"));
    sim.client("test", async move {
        wait_until("a failed attempt", || {
            c.node(1).is_some_and(|n| n.join_attempts() >= 1)
        })
        .await?;
        tokio::time::sleep(S).await;
        let log = c.node(1).unwrap().shutdown_log();
        c.shutdown_node(1, false).await?;
        assert_eq!(
            *log.lock().unwrap(),
            [
                "leader: drained",
                "bootstrap: drained",
                "join: drained",
                "server",
                "pools",
                "root: drained"
            ]
        );
        Ok(())
    });
    sim.run()
}

// req: SEC-004
#[test]
fn cloud_auto_join_is_refused_without_echo() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(
        dir.path(),
        "",
        "retry_join = [\"10.0.0.1\", \"provider=aws tag_key=x secret_access_key=SECRET\"]",
    );
    let e = NodeOptions::from_config(cfg, &SeqIdGen::default()).unwrap_err();
    let (display, debug) = (e.to_string(), format!("{e:?}"));
    // ruling: M4d-Q26 (unsu text)
    assert_eq!(
        display,
        "retry_join: cloud auto-join (provider=...) is not supported"
    );
    assert!(
        !display.contains("SECRET") && !debug.contains("SECRET"),
        "{debug}"
    );
    assert!(!debug.contains("tag_key"), "{debug}");
}
