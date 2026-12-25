//! The read path over RPC on one `bootstrap = true` server: blocking (`rpc.md` §9.5,
//! `http-api.md` §3.4), the KVS and Session reads (§5.1), their query meta (§9.16 g) and the
//! datacenter check (§9.2, §9.16 h).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test-only crate

mod support;

use std::collections::BTreeMap;
use std::time::Duration;

use kiyome_rpc::EMPTY_MAP;
use serde::Serialize;
use serde::de::DeserializeOwned;
use support::{
    Cluster, Opts, Raw, Result, TICK, addr, enc, kv_set, register, rpc, session_create, sim,
};
use tokio::time::Instant;
use unsu_rpc::LISTENER_BUDGET;
use unsu_state::{KvRead as _, Table};
use unsu_structs::{
    DCSpecificRequest, DirEntry, IndexedDirEntries, IndexedKeyList, IndexedSessions, KVSRequest,
    KeyListRequest, KeyRequest, NodeSpecificRequest, QueryMeta, SessionSpecificRequest,
    TombstoneRequest,
};

/// "At once": within this of the send, on a pool already used.
const AT_ONCE: Duration = Duration::from_millis(10);

fn nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap()
}

fn get(key: &str, min: u64, wait: Duration) -> Vec<u8> {
    enc(&KeyRequest {
        key: key.into(),
        min_query_index: min,
        max_query_time: nanos(wait),
        ..KeyRequest::default()
    })
}

fn sessions(min: u64, wait: Duration) -> Vec<u8> {
    enc(&SessionSpecificRequest {
        min_query_index: min,
        max_query_time: nanos(wait),
        ..SessionSpecificRequest::default()
    })
}

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

/// Calls `method` on host 1 and returns the reply body and how long it took.
async fn timed(method: &str, body: &[u8]) -> (Vec<u8>, Duration) {
    let start = Instant::now();
    let reply = rpc(&addr(1), method, body).await.unwrap();
    (reply, start.elapsed())
}

/// Starts one server, waits for it to lead, applies `entries` and opens the test pool.
async fn up(c: &Cluster, entries: Vec<Vec<u8>>) -> Result {
    c.started().await?;
    c.wait_leader(&[1]).await?;
    for e in entries {
        c.propose(&[1], e).await?;
    }
    rpc(&addr(1), "Status.Leader", &EMPTY_MAP).await?;
    Ok(())
}

// req: WIRE-004
#[test]
fn min_query_index_zero_returns_at_once() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c, vec![kv_set("a", b"1".to_vec())]).await?;
        let index = c.server(1).unwrap().reader().snapshot().kv_get("a").1;
        // rpc.md §9.5 B2: at once with the current index, whatever MaxQueryTime says.
        let (reply, took) = timed("KVS.Get", &get("a", 0, Duration::from_secs(60))).await;
        assert!(took <= AT_ONCE, "{took:?}");
        assert_eq!(de::<QueryMeta>(&reply).index, index);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn index_behind_returns_at_once_and_ahead_blocks_for_the_wait() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c, vec![kv_set("a", b"1".to_vec())]).await?;
        let index = c.server(1).unwrap().reader().snapshot().kv_get("a").1;
        assert!(index > 1);
        // rpc.md §9.5: behind returns at once.
        let (reply, took) = timed("KVS.Get", &get("a", 1, Duration::from_secs(60))).await;
        assert!(took <= AT_ONCE, "{took:?}");
        assert_eq!(de::<QueryMeta>(&reply).index, index);
        // rpc.md §9.5 `mix`: 2^40 with 4 s blocks for 4 s plus up to 1/16, current index.
        let (reply, took) = timed("KVS.Get", &get("a", 1 << 40, Duration::from_secs(4))).await;
        assert!(took >= Duration::from_secs(4), "{took:?}");
        assert!(took <= Duration::from_millis(4250) + 10 * TICK, "{took:?}");
        assert_eq!(de::<QueryMeta>(&reply).index, index);
        Ok(())
    });
    sim.run().unwrap();
}

/// Blocks `method` on its current index with `MaxQueryTime` 30 s (`body(min, wait)`), makes
/// `write` 1 s later, and returns the reply's index, its time from the send, and the time the
/// write was committed.
async fn block_then_write(
    c: &Cluster,
    method: &'static str,
    body: fn(u64, Duration) -> Vec<u8>,
    write: Vec<u8>,
) -> Result<(u64, u64, Duration, Duration)> {
    let wait = Duration::from_secs(30);
    let (first, _) = timed(method, &body(0, wait)).await;
    let before = de::<QueryMeta>(&first).index;
    let start = Instant::now();
    let blocked = tokio::spawn(async move { timed(method, &body(before, wait)).await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    c.propose(&[1], write).await?;
    let written = start.elapsed();
    let (reply, took) = blocked.await?;
    Ok((before, de::<QueryMeta>(&reply).index, took, written))
}

// req: WIRE-004
#[test]
fn blocking_call_wakes_on_its_table_only() {
    let mut sim = sim(180);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        // No session yet: the session cases block on index 1 (ruling M4c-Q57, amended).
        up(&c, vec![register("n1"), kv_set("a", b"1".to_vec())]).await?;
        let s = c.server(1).unwrap();
        let get_a = |min, wait| get("a", min, wait);
        // The full wait: 30 s plus up to 1/16 (rpc.md §9.5).
        let full = |took: Duration| {
            took >= Duration::from_secs(30) && took <= Duration::from_millis(31_875) + 10 * TICK
        };
        // http-api.md §3.4.2: a key with entries is not woken by another key ...
        let (before, index, took, _) =
            block_then_write(&c, "KVS.Get", get_a, kv_set("b", b"1".to_vec())).await?;
        assert!(full(took), "{took:?}");
        assert_eq!(index, before);
        // ... and is woken by its own key, with the write's index.
        let (_, index, took, written) =
            block_then_write(&c, "KVS.Get", get_a, kv_set("a", b"2".to_vec())).await?;
        assert!(
            took >= Duration::from_secs(1) && took <= written + 10 * TICK,
            "{took:?}"
        );
        assert_eq!(index, s.reader().snapshot().index());
        // http-api.md §3.4.2: a table never written reports 1 (ruling M4c-Q57, amended).
        let (fresh, _) = timed("Session.List", &sessions(0, Duration::ZERO)).await;
        assert_eq!(de::<QueryMeta>(&fresh).index, 1);
        let (renew, _) = timed("Session.Renew", &sessions(0, Duration::ZERO)).await;
        assert_eq!(de::<QueryMeta>(&renew).index, 1);
        // Blocked on 1: a KV write does not wake it, the first session create does.
        let (before, index, took, _) =
            block_then_write(&c, "Session.List", sessions, kv_set("c", b"1".to_vec())).await?;
        assert!(full(took), "{took:?}");
        assert_eq!((before, index), (1, 1));
        let (before, index, took, written) =
            block_then_write(&c, "Session.List", sessions, session_create("s1", "n1")).await?;
        assert!(
            took >= Duration::from_secs(1) && took <= written + 10 * TICK,
            "{took:?}"
        );
        assert_eq!(before, 1);
        assert_eq!(index, s.reader().snapshot().index());
        Ok(())
    });
    sim.run().unwrap();
}

/// A blocking `KVS.List` of `p/` on host `i`, waiting 30 s on index `min`: its index and how long
/// it took.
fn blocked_list(i: usize, min: u64, allow_stale: bool) -> tokio::task::JoinHandle<(u64, Duration)> {
    let body = enc(&KeyRequest {
        key: "p/".into(),
        min_query_index: min,
        max_query_time: nanos(Duration::from_secs(30)),
        allow_stale,
        ..KeyRequest::default()
    });
    tokio::spawn(async move {
        let start = Instant::now();
        let reply = rpc(&addr(i), "KVS.List", &body).await.unwrap();
        (de::<QueryMeta>(&reply).index, start.elapsed())
    })
}

// req: WIRE-004
#[test]
fn a_rerun_that_reports_the_first_index_keeps_waiting() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let mine = c.propose(&c.all(), kv_set("p/a", b"1".to_vec())).await?;
        c.converged(&c.all()).await?;
        let f = c.all().into_iter().find(|i| *i != leader).unwrap();
        // The client saw an index that this follower has not reached.
        let read = blocked_list(f, mine.index + 2, true);
        let s = c.server(f).unwrap();
        support::wait_until("the read to block", || s.blocking_reads() == 1).await?;
        // ruling: M4c-Q148 (tightened): another key wakes it, but its own index stays.
        c.propose(&c.all(), kv_set("x", b"1".to_vec())).await?;
        c.converged(&c.all()).await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!read.is_finished(), "{:?}", read.await?);
        let mut last = mine.index;
        while last <= mine.index + 2 {
            let set = kv_set("p/a", last.to_be_bytes().to_vec());
            last = c.propose(&c.all(), set).await?.index;
        }
        let (index, took) = read.await?;
        assert_eq!(index, last);
        assert!(took < Duration::from_secs(3), "{took:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, KV-001
#[test]
fn a_prefix_read_started_after_a_reap_keeps_waiting() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c, vec![kv_set("p/b", b"1".to_vec())]).await?;
        let live = c.propose(&[1], kv_set("p/a", b"1".to_vec())).await?.index;
        let delete = enc(&KVSRequest {
            op: "delete".into(),
            dir_ent: DirEntry {
                key: "p/b".into(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        });
        let deleted = c.propose(&[1], support::raw(2, &delete)).await?.index;
        let s = c.server(1).unwrap();
        // http-api.md §3.4.2: the tombstone counts, until the reap.
        let before = blocked_list(1, deleted, false);
        support::wait_until("the first read to block", || s.blocking_reads() == 1).await?;
        let reap = enc(&TombstoneRequest {
            op: "reap".into(),
            reap_index: deleted,
            ..TombstoneRequest::default()
        });
        c.propose(&[1], support::raw(5, &reap)).await?;
        let after = blocked_list(1, deleted, false);
        support::wait_until("both reads to block", || s.blocking_reads() == 2).await?;
        // ruling: M4c-Q148 (tightened): the next write wakes both. The index fell for the first
        // read only; the second one began with the lower one.
        c.propose(&[1], kv_set("x", b"1".to_vec())).await?;
        let (index, took) = before.await?;
        assert_eq!(index, live);
        assert!(took < Duration::from_secs(1), "{took:?}");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!after.is_finished(), "{:?}", after.await?);
        after.abort();
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, CAT-003
#[test]
fn a_failing_filter_answers_at_once_at_the_highest_index() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c, vec![register("n1")]).await?;
        // ruling: M4c-Q126: `matches` on a number fails on the first node.
        let body = enc(&DCSpecificRequest {
            filter: "CreateIndex matches \"1\"".into(),
            min_query_index: u64::MAX,
            max_query_time: nanos(Duration::from_secs(4)),
            ..DCSpecificRequest::default()
        });
        let start = Instant::now();
        let failed = rpc(&addr(1), "Catalog.ListNodes", &body).await;
        assert!(failed.is_err(), "{failed:?}");
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        Ok(())
    });
    sim.run().unwrap();
}

/// `rpc.md` §9.16 g: a default read on the leader has `KnownLeader` true, and `LastContact` 0,
/// `ConsistencyLevel` `""` and `Backend` 0 (the defaults).
fn dir_entries(entries: Option<Vec<DirEntry>>, index: u64) -> Vec<u8> {
    enc(&IndexedDirEntries {
        entries,
        index,
        known_leader: true,
        ..IndexedDirEntries::default()
    })
}

// req: WIRE-004
#[test]
fn kvs_reads_match_the_state() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        let keys = ["p/a", "p/c/e", "p/b", "p/c/d", "x"];
        up(
            &c,
            keys.iter()
                .map(|k| kv_set(k, k.as_bytes().to_vec()))
                .collect(),
        )
        .await?;
        let snap = c.server(1).unwrap().reader().snapshot();
        let wait = Duration::ZERO;

        // A missing key: `Entries` nil, the `kvs` table's index (rpc.md §5.1, http-api.md §3.4).
        let (reply, _) = timed("KVS.Get", &get("nope", 0, wait)).await;
        assert_eq!(reply, dir_entries(None, snap.table_index(Table::Kvs)));
        let (entry, index) = snap.kv_get("p/a");
        let (reply, _) = timed("KVS.Get", &get("p/a", 0, wait)).await;
        assert_eq!(
            reply,
            dir_entries(Some(vec![(*entry.unwrap()).clone()]), index)
        );

        // The prefix in key order.
        let (entries, index) = snap.kv_list("p/");
        let listed: Vec<DirEntry> = entries.iter().map(|e| (**e).clone()).collect();
        let order: Vec<&str> = listed.iter().map(|e| e.key.as_str()).collect();
        assert_eq!(order, ["p/a", "p/b", "p/c/d", "p/c/e"]);
        let (reply, _) = timed("KVS.List", &get("p/", 0, wait)).await;
        assert_eq!(reply, dir_entries(Some(listed), index));
        // ruling: M4c-Q67: no match is nil.
        let (reply, _) = timed("KVS.List", &get("q/", 0, wait)).await;
        assert_eq!(reply, dir_entries(None, snap.table_index(Table::Kvs)));

        // One entry per directory.
        let list_keys = |prefix: &str| {
            enc(&KeyListRequest {
                prefix: prefix.into(),
                seperator: "/".into(),
                ..KeyListRequest::default()
            })
        };
        let expected = |keys: Option<Vec<String>>, index| {
            enc(&IndexedKeyList {
                keys,
                index,
                known_leader: true,
                ..IndexedKeyList::default()
            })
        };
        let (reply, _) = timed("KVS.ListKeys", &list_keys("p/")).await;
        let dirs = ["p/a", "p/b", "p/c/"].map(String::from).to_vec();
        assert_eq!(reply, expected(Some(dirs), snap.kv_keys("p/", "/").1));
        let (reply, _) = timed("KVS.ListKeys", &list_keys("q/")).await;
        assert_eq!(reply, expected(None, snap.table_index(Table::Kvs)));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn session_reads_match_the_state() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        let entries = vec![
            register("n1"),
            register("n2"),
            session_create("s2", "n1"),
            session_create("s3", "n2"),
            session_create("s1", "n1"),
        ];
        up(&c, entries).await?;
        let snap = c.server(1).unwrap().reader().snapshot();
        let index = snap.table_index(Table::Sessions);
        let of = |ids: &[&str]| -> Vec<u8> {
            let found = ids.iter().map(|id| (**snap.session(id).unwrap()).clone());
            enc(&IndexedSessions {
                sessions: (!ids.is_empty()).then(|| found.collect()),
                index,
                known_leader: true,
                ..IndexedSessions::default()
            })
        };
        let by = |session: &str, session_id: &str| {
            enc(&SessionSpecificRequest {
                session: session.into(),
                session_id: session_id.into(),
                ..SessionSpecificRequest::default()
            })
        };
        // rpc.md §3.1: an unknown ID is `Sessions` nil and no error.
        let (reply, _) = timed("Session.Get", &by("nope", "")).await;
        assert_eq!(reply, of(&[]));
        let (reply, _) = timed("Session.Get", &by("s3", "")).await;
        assert_eq!(reply, of(&["s3"]));
        let (reply, _) = timed("Session.Get", &by("", "s2")).await;
        assert_eq!(reply, of(&["s2"]));
        let (reply, _) = timed("Session.List", &by("", "")).await;
        assert_eq!(reply, of(&["s1", "s2", "s3"]));
        let node = enc(&NodeSpecificRequest {
            node: "n1".into(),
            ..NodeSpecificRequest::default()
        });
        let (reply, _) = timed("Session.NodeSessions", &node).await;
        assert_eq!(reply, of(&["s1", "s2"]));
        Ok(())
    });
    sim.run().unwrap();
}

/// `KVS.Apply` `set` without the `Datacenter` key.
#[derive(Serialize)]
struct ApplyNoDc {
    #[serde(rename = "Op")]
    op: &'static str,
    #[serde(rename = "DirEnt")]
    dir_ent: DirEntry,
}

// req: WIRE-004
#[test]
fn another_datacenter_answers_no_path() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c, vec![kv_set("a", b"1".to_vec())]).await?;
        let dc = |dc: &str| {
            enc(&DCSpecificRequest {
                datacenter: dc.into(),
                ..DCSpecificRequest::default()
            })
        };
        let get_in = |dc: &str| {
            enc(&KeyRequest {
                key: "a".into(),
                datacenter: dc.into(),
                ..KeyRequest::default()
            })
        };
        // rpc.md §9.2: an endpoint error with the body `80`; the stream carries the next call.
        let mut raw = Raw::open(&addr(1)).await?;
        for (method, body) in [
            ("Status.Leader", dc("dc2")),
            ("Status.Peers", dc("dc2")),
            ("KVS.Get", get_in("dc2")),
        ] {
            let (error, body) = raw.call(method, &body).await?;
            assert_eq!(
                (error.as_str(), body.as_slice()),
                ("No path to datacenter", &[0x80][..])
            );
            let (error, body) = raw.call("Status.Leader", &EMPTY_MAP).await?;
            assert_eq!(
                (error.as_str(), de::<String>(&body).as_str()),
                ("", "s1:8300")
            );
        }
        raw.driver.abort();

        // rpc.md §9.16 h: an empty or missing `Datacenter` is the server's own.
        let no_dc = enc(&BTreeMap::from([("Key", "a")]));
        for (leader, peers, get) in [
            (dc(""), dc(""), get_in("")),
            (EMPTY_MAP.to_vec(), EMPTY_MAP.to_vec(), no_dc),
        ] {
            assert_eq!(
                de::<String>(&rpc(&addr(1), "Status.Leader", &leader).await?),
                "s1:8300"
            );
            assert_eq!(
                de::<Vec<String>>(&rpc(&addr(1), "Status.Peers", &peers).await?),
                ["s1:8300"]
            );
            let got: IndexedDirEntries = de(&rpc(&addr(1), "KVS.Get", &get).await?);
            assert!(got.known_leader);
            assert_eq!(got.entries.unwrap()[0].key, "a");
        }
        let set = |key: &str| DirEntry {
            key: key.into(),
            value: Some(unsu_structs::go::Bytes(b"v".to_vec())),
            ..DirEntry::default()
        };
        let with_empty = enc(&KVSRequest {
            op: "set".into(),
            dir_ent: set("dc/empty"),
            ..KVSRequest::default()
        });
        let without = enc(&ApplyNoDc {
            op: "set",
            dir_ent: set("dc/missing"),
        });
        for (body, key) in [(with_empty, "dc/empty"), (without, "dc/missing")] {
            // rpc.md §9.16 h: answered `false`, and written.
            assert!(!de::<bool>(&rpc(&addr(1), "KVS.Apply", &body).await?));
            let stored = c.server(1).unwrap().reader().snapshot().kv_get(key).0;
            assert_eq!(
                stored.unwrap().value,
                Some(unsu_structs::go::Bytes(b"v".to_vec()))
            );
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// A blocking `KVS.Get` of `a` with a `Token` of `token` bytes, waiting `wait` on index 2^40.
fn padded_get(token: usize, wait: Duration) -> Vec<u8> {
    enc(&KeyRequest {
        key: "a".into(),
        token: "t".repeat(token),
        min_query_index: 1 << 40,
        max_query_time: nanos(wait),
        ..KeyRequest::default()
    })
}

// req: WIRE-004, ARC-6
#[test]
fn small_request_bodies_release_the_listener_budget() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c, vec![kv_set("a", b"1".to_vec())]).await?;
        let s = c.server(1).unwrap();
        let free = || s.listener_budget_free();
        // ruling: M4c-Q88, Q111: a body of at most 4 KiB is released once decoded.
        let small = padded_get(1 << 10, Duration::from_secs(30));
        assert!(small.len() >= 1 << 10);
        let waiting: Vec<_> = (0..10)
            .map(|_| {
                let body = small.clone();
                tokio::spawn(async move { rpc(&addr(1), "KVS.Get", &body).await })
            })
            .collect();
        support::wait_until("10 blocking reads", || s.blocking_reads() == 10).await?;
        assert_eq!(free(), LISTENER_BUDGET);
        // A larger body keeps its charge until its call ends.
        let big = padded_get(1 << 20, Duration::from_secs(2));
        let held = tokio::spawn(async move { rpc(&addr(1), "KVS.Get", &big).await });
        support::wait_until("11 blocking reads", || s.blocking_reads() == 11).await?;
        assert!(free() <= LISTENER_BUDGET - (1 << 20), "{}", free());
        held.await??;
        assert_eq!(free(), LISTENER_BUDGET);
        for w in waiting {
            w.abort();
        }
        Ok(())
    });
    sim.run().unwrap();
}
