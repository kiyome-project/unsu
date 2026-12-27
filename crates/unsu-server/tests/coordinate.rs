//! `Coordinate.Update`, `ListDatacenters`, `ListNodes` and `Node` on three servers (`rpc.md`
//! §5.1, §9.16 g, §9.17 o; `http-api.md` §7.1; `server.md` §8.1; rulings M4c-Q95, Q96 and
//! M4d-Q51). The updates' batching runs on `ServerNode`s; plain `Server`s run no batch loop, so
//! the tests of the reads write the batch entry themselves.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use kiyome_rpc::{CallError, EMPTY_MAP};
use serde::de::DeserializeOwned;
use support::{
    Cluster, NodeOpts, Opts, Result, addr, coordinate_batch, enc, isolate, register, rpc, sim,
    transfer_leader, wait_until, within,
};
use tokio::time::Instant;
use unsu_state::{Table, TableIndexFor as _};
use unsu_structs::{
    Coordinate, CoordinateCoordinate, CoordinateUpdateRequest, DCSpecificRequest, DatacenterMap,
    IndexedCoordinates, KeyRequest, NodeSpecificRequest,
};

/// rpc.md §9.4: the follower's one prefix.
const PREFIX: &str = "rpc error making call: ";
/// "At once", on a pool that may still dial.
const AT_ONCE: Duration = Duration::from_millis(50);

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

/// rpc.md §9.17 o: the probe's coordinate, `Error` 1.5, `Adjustment` 0.0.
fn coord(vec: Vec<f64>, height: f64) -> CoordinateCoordinate {
    CoordinateCoordinate {
        vec: Some(vec),
        error: 1.5,
        adjustment: 0.0,
        height,
    }
}

/// rpc.md §9.17 o, http-api.md §7.1: 8 numbers.
fn good() -> CoordinateCoordinate {
    coord(vec![0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8], 0.0001)
}

fn update(node: &str, c: Option<CoordinateCoordinate>) -> Vec<u8> {
    enc(&CoordinateUpdateRequest {
        node: node.into(),
        coord: c.map(Box::new),
        ..CoordinateUpdateRequest::default()
    })
}

fn list_nodes() -> Vec<u8> {
    enc(&DCSpecificRequest::default())
}

fn node(name: &str) -> Vec<u8> {
    enc(&NodeSpecificRequest {
        node: name.into(),
        ..NodeSpecificRequest::default()
    })
}

/// The stored form of `c` for `node` (`http-api.md` §7.1: `Segment` `""`).
fn stored(node: &str, c: CoordinateCoordinate) -> Coordinate {
    Coordinate {
        coord: Some(Box::new(c)),
        node: node.into(),
        ..Coordinate::default()
    }
}

/// The `Error` of a refused call.
async fn refused(i: usize, method: &str, body: &[u8]) -> String {
    match rpc(&addr(i), method, body).await {
        Err(CallError::Remote(e)) => e,
        other => panic!("{method} on s{i}: {other:?}"),
    }
}

async fn coordinates(i: usize, method: &str, body: &[u8]) -> IndexedCoordinates {
    de(&rpc(&addr(i), method, body).await.unwrap())
}

/// Starts three servers, waits for a leader, registers `nodes`, and returns the leader and a
/// follower.
async fn up(c: &Cluster, nodes: &[&str]) -> Result<(usize, usize)> {
    c.started().await?;
    let leader = c.wait_leader(&c.all()).await?;
    for n in nodes {
        c.propose(&c.all(), register(n)).await?;
    }
    c.converged(&c.all()).await?;
    let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
    Ok((leader, follower))
}

/// The leader's store index and Raft log index.
fn indexes(c: &Cluster, i: usize) -> (u64, Option<u64>) {
    let s = c.server(i).unwrap();
    let last = s.metrics().borrow().last_log_index;
    (s.reader().snapshot().index(), last)
}

// req: WIRE-004
#[test]
fn incompatible_coordinate_is_refused() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, follower) = up(&c, &["n1"]).await?;
        let mut eight_nan = good().vec.unwrap();
        eight_nan[3] = f64::NAN;
        let cases = [
            // http-api.md §7.1, rpc.md §9.17 o: a Vec of 7.
            (coord(vec![0.1; 7], 0.0001), "incompatible coordinate"),
            // server.md §8.1, rpc.md §9.17 o: a NaN, and Height +Inf.
            (coord(eight_nan, 0.0001), "invalid coordinate"),
            (coord(vec![0.1; 8], f64::INFINITY), "invalid coordinate"),
        ];
        let before = indexes(&c, leader);
        for (bad, text) in cases {
            let body = update("n1", Some(bad));
            assert_eq!(refused(leader, "Coordinate.Update", &body).await, text);
            assert_eq!(
                refused(follower, "Coordinate.Update", &body).await,
                format!("{PREFIX}{text}")
            );
        }
        // ruling M4c-Q95: refused before the proposal, which a plain `Server` would make at once
        // (ruling M4d-Q67).
        assert_eq!(indexes(&c, leader), before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn update_with_a_segment_is_refused() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, follower) = up(&c, &["n1"]).await?;
        // ruling: M4c-Q122; http-api.md §7.1 shows `seg1`, which unsu refuses.
        let body = enc(&CoordinateUpdateRequest {
            node: "n1".into(),
            segment: "seg1".into(),
            coord: Some(Box::new(good())),
            ..CoordinateUpdateRequest::default()
        });
        let text = "network segment \"seg1\" is not supported: Segment must be empty";
        let before = indexes(&c, leader);
        assert_eq!(refused(leader, "Coordinate.Update", &body).await, text);
        assert_eq!(
            refused(follower, "Coordinate.Update", &body).await,
            format!("{PREFIX}{text}")
        );
        assert_eq!(indexes(&c, leader), before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn update_without_coord_answers_an_error_and_stays_up() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c, &["n1"]).await?;
        // http-api.md §7.1: an error, and the server stays up; ruling: M5-Q24, Q54: the text.
        let body = update("n1", None);
        assert_eq!(
            refused(leader, "Coordinate.Update", &body).await,
            "invalid coordinate"
        );
        let l: String = de(&rpc(&addr(leader), "Status.Leader", &EMPTY_MAP).await?);
        assert_eq!(l, addr(leader));
        let get = enc(&KeyRequest {
            key: "a".into(),
            ..KeyRequest::default()
        });
        rpc(&addr(leader), "KVS.Get", &get).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn coordinate_reads_match_the_state() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, follower) = up(&c, &["b", "a"]).await?;
        // rpc.md §9.16 g, §9.17 o: nil and `Index` 1 before any coordinate (ruling M4c-Q95).
        for i in [leader, follower] {
            let fresh = coordinates(i, "Coordinate.ListNodes", &list_nodes()).await;
            assert_eq!((fresh.coordinates, fresh.index), (None, 1));
            assert!(fresh.known_leader);
            let unknown = coordinates(i, "Coordinate.Node", &node("nope")).await;
            assert_eq!((unknown.coordinates, unknown.index), (None, 1));
        }
        let (cb, ca) = (good(), coord(vec![0.5; 8], 0.0002));
        c.propose(
            &[leader],
            coordinate_batch(&[("b", cb.clone()), ("a", ca.clone())]),
        )
        .await?;
        let snap = c.converged(&c.all()).await?;
        let index = snap.table_index_for(&[Table::Coordinates]);
        // http-api.md §7.1: by node name, `Segment` `""`.
        for i in [leader, follower] {
            let listed = coordinates(i, "Coordinate.ListNodes", &list_nodes()).await;
            assert_eq!(
                listed.coordinates,
                Some(vec![stored("a", ca.clone()), stored("b", cb.clone())])
            );
            assert_eq!(listed.index, index);
            let one = coordinates(i, "Coordinate.Node", &node("b")).await;
            assert_eq!(one.coordinates, Some(vec![stored("b", cb.clone())]));
            // server.md §5.6: `B` is the same node.
            let one = coordinates(i, "Coordinate.Node", &node("B")).await;
            assert_eq!(one.coordinates, Some(vec![stored("b", cb.clone())]));
            let unknown = coordinates(i, "Coordinate.Node", &node("nope")).await;
            assert_eq!((unknown.coordinates, unknown.index), (None, index));
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn coordinate_list_datacenters_answers_the_local_datacenter() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        // ruling M4c-Q96: one map, the local datacenter, `AreaID` `wan`, `Coordinates` nil.
        let want = enc(&vec![DatacenterMap {
            area_id: "wan".into(),
            coordinates: None,
            datacenter: "dc1".into(),
        }]);
        // rpc.md §9.17 o: `{}`, `Datacenter` only, and with `Token`.
        let bodies = [
            EMPTY_MAP.to_vec(),
            enc(&std::collections::BTreeMap::from([("Datacenter", "dc1")])),
            enc(&std::collections::BTreeMap::from([
                ("Datacenter", "dc1"),
                ("Token", ""),
            ])),
        ];
        let leader = c.wait_leader(&c.all()).await?;
        for i in c.all() {
            for body in &bodies {
                let start = Instant::now();
                let reply = rpc(&addr(i), "Coordinate.ListDatacenters", body).await?;
                assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
                assert_eq!(reply, want);
            }
        }
        // Without a leader: every server cut off from the others, until the followers lose it.
        let followers: Vec<usize> = c.all().into_iter().filter(|i| *i != leader).collect();
        isolate(leader, &followers);
        isolate(followers[0], &followers[1..]);
        wait_until("no leader", || {
            followers
                .iter()
                .all(|i| c.server(*i).unwrap().leader_addr().is_none())
        })
        .await?;
        assert_eq!(c.leader(&c.all()), None);
        // rpc.md §9.3: no hold for this class; answered at once all the same.
        for i in c.all() {
            let start = Instant::now();
            let reply = rpc(&addr(i), "Coordinate.ListDatacenters", &EMPTY_MAP).await?;
            assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
            assert_eq!(reply, want);
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// A static cluster of three `ServerNode`s.
fn three() -> NodeOpts {
    NodeOpts {
        n: 3,
        ..NodeOpts::default()
    }
}

/// What server `i` answers to `Coordinate.ListDatacenters`: its one map.
async fn datacenter(i: usize) -> DatacenterMap {
    let reply = rpc(&addr(i), "Coordinate.ListDatacenters", &EMPTY_MAP).await;
    let mut maps: Vec<DatacenterMap> = de(&reply.unwrap());
    assert_eq!(maps.len(), 1);
    maps.remove(0)
}

/// Waits until server `i` lists the coordinates of `want`.
async fn lists(i: usize, want: &[&str]) -> DatacenterMap {
    for _ in 0..60 {
        let map = datacenter(i).await;
        let list = map.coordinates.iter().flatten();
        if list.map(|c| c.node.as_str()).eq(want.iter().copied()) {
            return map;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("s{i} does not list {want:?}: {:?}", datacenter(i).await);
}

// req: WIRE-004, CAT-003
#[test]
fn datacenters_lists_the_wan_coordinates_of_the_servers() {
    let mut sim = sim(300);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        nodes_up(&c).await?;
        // unsu joins no WAN pool on its own (ruling M4d-Q14), so each server is alone in its own.
        for i in c.all() {
            lists(i, &[&*support::host(i)]).await;
        }
        let first = format!(
            "{}:{}",
            turmoil::lookup(support::host(1)),
            support::SERF_WAN
        );
        for i in [2, 3] {
            let node = c.node(i).unwrap();
            let wan = node.membership().wan().unwrap();
            wan.join(std::slice::from_ref(&first)).await?;
        }
        for i in c.all() {
            // http-api.md §7.1, rpc.md §9.17 o; by name is unsu's choice.
            let map = lists(i, &["s1", "s2", "s3"]).await;
            assert_eq!((&*map.area_id, &*map.datacenter), ("wan", "dc1"));
            for c in map.coordinates.unwrap() {
                assert_eq!((&*c.segment, &*c.partition), ("", ""));
                assert_eq!(c.coord.unwrap().vec.unwrap().len(), 8);
            }
        }
        c.shutdown_node(3, true).await?;
        for i in [1, 2] {
            lists(i, &["s1", "s2"]).await;
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// `server.md` §8.1, C1: readable 0 to 5 s after the reply, plus the apply.
const BATCH_WAIT: Duration = Duration::from_secs(6);

/// Waits for an established leader whose coordinate buffer is active and whose catalog lists
/// `s1` to `s3` (the reconciler registers them, `server.md` §5.1), and returns it.
async fn nodes_up(c: &Cluster) -> Result<usize> {
    c.started().await?;
    let l = c.wait_leader(&c.all()).await?;
    wait_until("the coordinate buffer and the servers' nodes", || {
        let s = c.server(l).unwrap();
        let snap = s.reader().snapshot();
        s.pending_coordinates().is_some()
            && ["s1", "s2", "s3"].iter().all(|n| snap.node(n).is_some())
    })
    .await?;
    Ok(l)
}

// req: CAT-003, WIRE-004
#[test]
fn each_server_sends_its_own_coordinate() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = nodes_up(&c).await?;
        assert_eq!(listed_nodes(l).await, Vec::<String>::new());
        // http-api.md §7.1: every server has one; server.md §8.1, §8.2: within 30 s and a flush.
        within(Duration::from_secs(36), "three coordinates", || {
            c.data(l).unwrap().coordinates().count() == 3
        })
        .await?;
        assert_eq!(listed_nodes(l).await, ["s1", "s2", "s3"]);
        // And again, not once.
        let first = coordinates_index(&c, l);
        within(Duration::from_secs(36), "newer coordinates", || {
            coordinates_index(&c, l) > first
        })
        .await
    });
    sim.run()
}

// req: WIRE-001
#[test]
fn a_server_without_a_leader_does_not_warn_of_its_coordinate() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    let logs = support::capture::Logs::default();
    sim.client("test", async move {
        let l = nodes_up(&c).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        isolate(l, &others);
        // Two tries of at most 30 s, each held for 7 s.
        tokio::time::sleep(Duration::from_secs(80)).await;
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    let count = |level| logs.count(level, "own coordinate not sent");
    // The loss of the leader is logged already.
    assert_eq!(count(tracing::Level::WARN), 0, "{:?}", logs.lines());
    assert!(count(tracing::Level::DEBUG) >= 2);
    Ok(())
}

/// Server `i`'s `Coordinates` table index.
fn coordinates_index(c: &Cluster, i: usize) -> u64 {
    let s = c.server(i).unwrap().reader().snapshot();
    s.table_index(Table::Coordinates)
}

/// Updates `node` through leader `l` and waits for a flush to move the `Coordinates` index:
/// the next flush is a whole period away (pre-flight C8).
async fn prime(c: &Cluster, l: usize, node: &str) -> Result {
    let before = coordinates_index(c, l);
    let reply = rpc(&addr(l), "Coordinate.Update", &update(node, Some(good()))).await?;
    assert_eq!(reply, EMPTY_MAP);
    wait_until("a flush", || coordinates_index(c, l) > before).await
}

/// The nodes `Coordinate.ListNodes` on `i` lists.
async fn listed_nodes(i: usize) -> Vec<String> {
    let listed = coordinates(i, "Coordinate.ListNodes", &list_nodes()).await;
    let nodes = listed.coordinates.unwrap_or_default().into_iter();
    nodes.map(|c| c.node).collect()
}

/// Polls `ListNodes` on `i` every 20 ms until it lists `node`, for at most [`BATCH_WAIT`].
async fn listed_within(i: usize, node: &str) -> Result {
    let end = Instant::now() + BATCH_WAIT;
    while Instant::now() < end {
        if listed_nodes(i).await.iter().any(|n| n == node) {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Err(format!("{node} not listed within {BATCH_WAIT:?}").into())
}

// req: CAT-003, WIRE-004
#[test]
fn coordinate_batch_applies_on_the_documented_period() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = nodes_up(&c).await?;
        prime(&c, l, "s1").await?;
        let (index, start) = (coordinates_index(&c, l), Instant::now());
        // server.md §8.1: answered at once, applied by the next flush.
        for n in ["s2", "s3"] {
            let reply = rpc(&addr(l), "Coordinate.Update", &update(n, Some(good()))).await?;
            assert_eq!(reply, EMPTY_MAP);
            assert_eq!(coordinates_index(&c, l), index);
        }
        assert_eq!(c.server(l).unwrap().pending_coordinates(), Some(2));
        // Polled every 20 ms, both appear in the same read: one entry.
        loop {
            let late: Vec<String> = listed_nodes(l)
                .await
                .into_iter()
                .filter(|n| n != "s1")
                .collect();
            if !late.is_empty() {
                assert_eq!(late, ["s2", "s3"]);
                break;
            }
            assert!(start.elapsed() <= BATCH_WAIT, "{:?}", start.elapsed());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // server.md §8.1: the flush a period after the primed one, not before.
        assert!(
            start.elapsed() >= Duration::from_millis(4500),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(c.server(l).unwrap().pending_coordinates(), Some(0));
        Ok(())
    });
    sim.run()
}

// req: CAT-003, WIRE-004
#[test]
fn coordinate_update_is_readable_within_the_batch_period() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = nodes_up(&c).await?;
        // rpc.md §5.1: the reply is `struct{}`.
        let reply = rpc(&addr(l), "Coordinate.Update", &update("s1", Some(good()))).await?;
        assert_eq!(reply, EMPTY_MAP);
        listed_within(l, "s1").await?;
        let want = Some(vec![stored("s1", good())]);
        assert_eq!(
            coordinates(l, "Coordinate.Node", &node("s1"))
                .await
                .coordinates,
            want
        );
        assert_eq!(
            coordinates(l, "Coordinate.ListNodes", &list_nodes())
                .await
                .coordinates,
            want
        );
        // rpc.md §9.12, §9.17 o: an unregistered node answers `{}` and is never listed.
        let ghost = rpc(
            &addr(l),
            "Coordinate.Update",
            &update("ghost", Some(good())),
        )
        .await?;
        assert_eq!(ghost, EMPTY_MAP);
        tokio::time::sleep(BATCH_WAIT).await;
        let listed = coordinates(l, "Coordinate.ListNodes", &list_nodes()).await;
        assert_eq!(listed.coordinates, want);
        Ok(())
    });
    sim.run()
}

// req: CAT-003, WIRE-004
#[test]
fn update_for_an_unknown_node_is_not_buffered() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = nodes_up(&c).await?;
        let s = c.server(l).unwrap();
        // rpc.md §9.12: each answers `{}`; ruling M4d-Q51: none takes a place in the buffer.
        for n in 0..1000 {
            let body = update(&format!("ghost-{n}"), Some(good()));
            assert_eq!(rpc(&addr(l), "Coordinate.Update", &body).await?, EMPTY_MAP);
            assert_eq!(s.pending_coordinates(), Some(0));
        }
        tokio::time::sleep(BATCH_WAIT).await;
        let ghosts = listed_nodes(l).await;
        assert!(
            !ghosts.iter().any(|n| n.starts_with("ghost-")),
            "{ghosts:?}"
        );
        Ok(())
    });
    sim.run()
}

// req: CAT-003, WIRE-004
#[test]
fn pending_updates_are_dropped_at_revoke() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let old = nodes_up(&c).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != old).collect();
        // Of no server: each sends its own coordinate too.
        for n in ["dropped", "sent"] {
            c.propose(&[old], register(n)).await?;
        }
        prime(&c, old, "s1").await?;
        let s = c.server(old).unwrap();
        let reply = rpc(
            &addr(old),
            "Coordinate.Update",
            &update("dropped", Some(good())),
        )
        .await?;
        assert_eq!(reply, EMPTY_MAP);
        assert_eq!(s.pending_coordinates(), Some(1));
        // Right after a flush, so the step-down comes long before the next one; the cluster stays
        // connected, so a flush that took it first would commit it and show it below.
        transfer_leader(old).await?; // ruling: M4c-Q139
        let new = c.wait_leader(&others).await?;
        within(
            Duration::from_secs(5),
            "the old leader's subsystems stop",
            || c.node(old).unwrap().leader_tasks().is_empty(),
        )
        .await?;
        assert_eq!(s.pending_coordinates(), None);
        // Forwarded to the new leader, which buffers and applies it.
        let reply = rpc(
            &addr(old),
            "Coordinate.Update",
            &update("sent", Some(good())),
        )
        .await?;
        assert_eq!(reply, EMPTY_MAP);
        assert_eq!(s.pending_coordinates(), None);
        listed_within(new, "sent").await?;
        tokio::time::sleep(BATCH_WAIT).await;
        for i in c.all() {
            assert!(
                !listed_nodes(i).await.contains(&"dropped".to_owned()),
                "on s{i}"
            );
        }
        Ok(())
    });
    sim.run()
}

/// A node name of `len` bytes, unique by `i`.
fn long_name(i: usize, len: usize) -> String {
    let n = format!("{i:03}");
    format!("{n}{}", "x".repeat(len - n.len()))
}

// req: CAT-003, WIRE-004
#[test]
fn oversized_update_is_refused() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let big = long_name(0, 4096);
        let (leader, follower) = up(&c, &[&big]).await?;
        // ruling: M4d-Q65: an update's encoding is capped at 4 KiB.
        let text = "coordinate update is larger than 4096 bytes";
        let body = update(&big, Some(good()));
        let before = indexes(&c, leader);
        assert_eq!(refused(leader, "Coordinate.Update", &body).await, text);
        assert_eq!(
            refused(follower, "Coordinate.Update", &body).await,
            format!("{PREFIX}{text}")
        );
        assert_eq!(indexes(&c, leader), before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: CAT-003, WIRE-004
#[test]
fn smoke_updates_near_the_cap_are_applied() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        let l = nodes_up(&c).await?;
        // ruling: M4d-Q65: 128 names a little under the cap, each update accepted. They fit one
        // entry, so the byte limit of the slices is shown by the unit tests, not here.
        let names: Vec<String> = (0..128).map(|i| long_name(i, 3900)).collect();
        for n in &names {
            c.propose(&[l], register(n)).await?;
        }
        for n in &names {
            let reply = rpc(&addr(l), "Coordinate.Update", &update(n, Some(good()))).await?;
            assert_eq!(reply, EMPTY_MAP);
        }
        within(BATCH_WAIT, "every update applied", || {
            let snap = c.server(l).unwrap().reader().snapshot();
            names.iter().all(|n| snap.coordinate(n, "").is_some())
        })
        .await
    });
    sim.run()
}

// req: CAT-003, WIRE-004
#[test]
fn update_without_the_batch_loop_is_proposed_at_once() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        // Plain `Server`s run no batch loop: their buffer is never active, as on a leader
        // before the loop's first poll (ruling M4d-Q67).
        let (leader, follower) = up(&c, &["n1"]).await?;
        assert_eq!(c.server(leader).unwrap().pending_coordinates(), None);
        for (i, x) in [(leader, 0.1), (follower, 0.2)] {
            let mut cc = good();
            cc.vec.as_mut().unwrap()[0] = x;
            let reply = rpc(
                &addr(i),
                "Coordinate.Update",
                &update("n1", Some(cc.clone())),
            )
            .await?;
            assert_eq!(reply, EMPTY_MAP);
            // Answered after the commit: readable on the leader at once.
            let one = coordinates(leader, "Coordinate.Node", &node("n1")).await;
            assert_eq!(one.coordinates, Some(vec![stored("n1", cc)]));
        }
        // An unregistered node's update makes no Raft entry on this path either (rpc.md §9.12).
        let before = indexes(&c, leader);
        for i in [leader, follower] {
            let reply = rpc(&addr(i), "Coordinate.Update", &update("nope", Some(good()))).await?;
            assert_eq!(reply, EMPTY_MAP);
        }
        assert_eq!(indexes(&c, leader), before);
        Ok(())
    });
    sim.run().unwrap();
}
