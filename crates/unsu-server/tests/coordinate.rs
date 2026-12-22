//! `Coordinate.Update`, `ListDatacenters`, `ListNodes` and `Node` on three servers (`rpc.md`
//! §5.1, §9.16 g, §9.17 o; `http-api.md` §7.1; `server.md` §8.1; rulings M4c-Q94 to Q96).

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
use support::{Cluster, Opts, Result, addr, enc, isolate, register, rpc, sim, wait_until};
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
        // ruling M4c-Q95: refused before the proposal.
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
        // http-api.md §7.1: an error, and the server stays up; ruling M4c-Q95: the text.
        let body = update("n1", None);
        assert_eq!(
            refused(leader, "Coordinate.Update", &body).await,
            "missing coordinate"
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
fn coordinate_update_is_readable_after_its_reply() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c, &["n1"]).await?;
        // rpc.md §5.1: the reply is `struct{}`; ruling M4c-Q94: after the commit.
        let reply = rpc(
            &addr(leader),
            "Coordinate.Update",
            &update("n1", Some(good())),
        )
        .await?;
        assert_eq!(reply, EMPTY_MAP);
        let want = Some(vec![stored("n1", good())]);
        assert_eq!(
            coordinates(leader, "Coordinate.Node", &node("n1"))
                .await
                .coordinates,
            want
        );
        assert_eq!(
            coordinates(leader, "Coordinate.ListNodes", &list_nodes())
                .await
                .coordinates,
            want
        );
        // rpc.md §9.12, §9.17 o: an unregistered node answers `{}` and is never listed.
        let ghost = rpc(
            &addr(leader),
            "Coordinate.Update",
            &update("ghost", Some(good())),
        )
        .await?;
        assert_eq!(ghost, EMPTY_MAP);
        let listed = coordinates(leader, "Coordinate.ListNodes", &list_nodes()).await;
        assert_eq!(listed.coordinates, want);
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
        for (n, cc) in [("b", &cb), ("a", &ca)] {
            rpc(
                &addr(leader),
                "Coordinate.Update",
                &update(n, Some(cc.clone())),
            )
            .await?;
        }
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
