//! The leader's tombstone GC (Task 14): a tombstone is reaped when the leader's wall clock
//! passes its delete, or the leader's establishment, plus 15 min rounded up to the next 30 s
//! (`server.md` §7; rulings M4d-Q50, Q60).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use serde::de::DeserializeOwned;
use support::{Cluster, NodeOpts, Result, addr, enc, rpc, sim, transfer_leader, until, wait_until};
use unsu_state::{KvRead as _, Table};
use unsu_structs::{DirEntry, IndexedDirEntries, KVSRequest, KeyRequest};

const S: Duration = Duration::from_secs(1);
const MS: Duration = Duration::from_millis(1);
/// The config's datacenter (config.md §4: `datacenter` defaults to `dc1`).
const DC: &str = "dc1";

fn servers(n: usize) -> NodeOpts {
    NodeOpts {
        n,
        ..NodeOpts::default()
    }
}

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

fn now() -> Duration {
    turmoil::sim_elapsed().unwrap()
}

/// `E(t)`: the expiry of a hint at simulated time `t`. The harness's wall time is `EPOCH`, a
/// multiple of 30 s, plus `t`, so this is `t` + 15 min rounded up to the next multiple of 30 s,
/// strictly after (`server.md` §7, §10).
fn e(t: Duration) -> Duration {
    let (ttl, g) = (900 * S, 30 * S);
    let n = (t + ttl).as_nanos() / g.as_nanos() + 1;
    g * u32::try_from(n).unwrap()
}

async fn leader(c: &Cluster) -> Result<usize> {
    c.started().await?;
    let l = c.wait_leader(&c.all()).await?;
    wait_until("the leader establishes", || {
        c.node(l).unwrap().establishments() > 0
    })
    .await?;
    Ok(l)
}

/// `KVS.Apply` `op` of `key` on host `l`; its `bool` reply is not checked (`rpc.md` §9.16 h: a
/// `set` answers `false`).
async fn apply(l: usize, op: &str, key: &str) -> Result {
    let body = enc(&KVSRequest {
        datacenter: DC.into(),
        op: op.into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: Some(unsu_structs::go::Bytes(b"v".to_vec())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    });
    rpc(&addr(l), "KVS.Apply", &body).await?;
    Ok(())
}

/// The index of `key`'s tombstone in host `i`'s state.
fn tombstone(c: &Cluster, i: usize, key: &str) -> Option<u64> {
    let snap = c.server(i).unwrap().reader().snapshot();
    snap.tombstones()
        .find(|t| t.key == key)
        .map(|t| t.modify_index)
}

/// The index `KVS.List` of `prefix` answers on host `i`.
async fn list_index(i: usize, prefix: &str) -> Result<u64> {
    let body = enc(&KeyRequest {
        datacenter: DC.into(),
        key: prefix.into(),
        ..KeyRequest::default()
    });
    Ok(de::<IndexedDirEntries>(&rpc(&addr(i), "KVS.List", &body).await?).index)
}

// req: KV-001
#[test]
fn tombstone_gc_proposes_a_reap_index() -> Result {
    let mut sim = sim(1000);
    let c = Cluster::start_nodes(&mut sim, &servers(1));
    sim.client("test", async move {
        let l = leader(&c).await?;
        apply(l, "set", "k").await?;
        until(40 * S).await;
        apply(l, "delete", "k").await?;
        let t0 = now();
        let i = tombstone(&c, l, "k").unwrap();
        until(e(t0).saturating_sub(S)).await;
        assert_eq!(tombstone(&c, l, "k"), Some(i), "reaped before E(t0)");
        until(e(t0) + S).await;
        let snap = c.server(l).unwrap().reader().snapshot();
        assert_eq!(snap.tombstones().count(), 0);
        // The reap entry's index.
        assert!(snap.table_index(Table::Tombstones) > i);
        Ok(())
    });
    sim.run()
}

// req: KV-001
#[test]
fn reap_after_tombstone_gc_keeps_the_prefix_index_rule() -> Result {
    let mut sim = sim(1000);
    let c = Cluster::start_nodes(&mut sim, &servers(1));
    sim.client("test", async move {
        let l = leader(&c).await?;
        for k in ["tb1/a", "tb1/b", "tb1/c"] {
            apply(l, "set", k).await?;
        }
        let b = c.server(l).unwrap().reader().snapshot().kv_get("tb1/b");
        let b = b.0.unwrap().modify_index;
        until(40 * S).await;
        apply(l, "delete", "tb1/c").await?;
        let t0 = now();
        // http-api.md §3.4.2: the prefix's tombstone counts until the reap.
        let deleted = tombstone(&c, l, "tb1/c").unwrap();
        assert_eq!(list_index(l, "tb1/").await?, deleted);
        // server.md §7, T1: the prefix index goes down to the highest remaining entry.
        until(e(t0) + S).await;
        assert_eq!(list_index(l, "tb1/").await?, b);
        Ok(())
    });
    sim.run()
}

// req: KV-001
#[test]
fn delete_beside_a_reap_is_hinted() -> Result {
    // Six bins 30 s apart; `b<k>` is deleted `k` ms before the reap of bin `k` starts. With
    // three servers a reap is in flight for a few ms, so for some `k` (2 and 3 at this seed)
    // `b<k>` applies just before the reap entry, in the same wake, and only that wake hints it
    // (ruling M4d-Q60). A later delete would cover it one bin late, so each is checked at its
    // own bound.
    const N: u32 = 6;
    let mut sim = sim(2100);
    let c = Cluster::start_nodes(&mut sim, &servers(3));
    sim.client("test", async move {
        let l = leader(&c).await?;
        for k in 0..N {
            apply(l, "set", &format!("a{k}")).await?;
            apply(l, "set", &format!("b{k}")).await?;
        }
        let mut reaps = Vec::new();
        for k in 0..N {
            until(40 * S + k * 30 * S).await;
            apply(l, "delete", &format!("a{k}")).await?;
            reaps.push(e(now()));
        }
        let deletes: Vec<_> = (0..N)
            .zip(reaps.clone())
            .map(|(k, reap)| {
                tokio::spawn(async move {
                    until(reap.saturating_sub(k * MS)).await;
                    let r = apply(l, "delete", &format!("b{k}")).await;
                    r.map_err(|e| e.to_string())
                })
            })
            .collect();
        for (k, (reap, delete)) in reaps.into_iter().zip(deletes).enumerate() {
            delete.await.unwrap()?;
            until(e(reap) + S).await;
            assert_eq!(tombstone(&c, l, &format!("a{k}")), None);
            assert_eq!(tombstone(&c, l, &format!("b{k}")), None, "b{k} not hinted");
        }
        Ok(())
    });
    sim.run()
}

// req: KV-001
#[test]
fn leader_change_restarts_the_tombstone_clock() -> Result {
    let mut sim = sim(1300);
    let c = Cluster::start_nodes(&mut sim, &servers(3));
    sim.client("test", async move {
        let l = leader(&c).await?;
        apply(l, "set", "k").await?;
        until(40 * S).await;
        apply(l, "delete", "k").await?;
        let t0 = now();
        let i = tombstone(&c, l, "k").unwrap();
        // server.md §7, T2: transferred 300 s after the delete.
        until(t0 + 300 * S).await;
        transfer_leader(l).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        let new = c.wait_leader(&others).await?;
        wait_until("the new leader establishes", || {
            c.node(new).unwrap().establishments() == 1
        })
        .await?;
        let t1 = now();
        until(e(t0) + S).await;
        assert_eq!(
            tombstone(&c, new, "k"),
            Some(i),
            "the old leader's clock reaped"
        );
        until(e(t1).saturating_sub(S)).await;
        assert_eq!(tombstone(&c, new, "k"), Some(i), "reaped before E(t1)");
        until(e(t1) + S).await;
        assert_eq!(tombstone(&c, new, "k"), None);
        Ok(())
    });
    sim.run()
}
