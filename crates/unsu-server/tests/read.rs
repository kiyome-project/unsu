//! The read path over RPC on one `bootstrap = true` server: blocking (`rpc.md` §9.5,
//! `http-api.md` §3.4), the KVS and Session reads (§5.1), their query meta (§9.16 g) and the
//! datacenter check (§9.2, §9.16 h).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test-only crate

mod support;

use std::collections::BTreeMap;
use std::future::poll_fn;
use std::task::Poll;
use std::time::Duration;

use kiyome_rpc::{EMPTY_MAP, RequestHeader, ResponseHeader, TurmoilNet, ValueReader};
use serde::Serialize;
use serde::de::DeserializeOwned;
use support::{Cluster, Opts, Result, TICK, addr, enc, kv_set, register, rpc, session_create, sim};
use tokio::io::AsyncWriteExt as _;
use tokio::time::Instant;
use tokio_util::compat::{FuturesAsyncReadCompatExt as _, TokioAsyncReadCompatExt as _};
use unsu_state::{KvRead as _, Table};
use unsu_structs::{
    DCSpecificRequest, DirEntry, IndexedDirEntries, IndexedKeyList, IndexedSessions, KVSRequest,
    KeyListRequest, KeyRequest, NodeSpecificRequest, QueryMeta, SessionSpecificRequest,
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

/// One raw `0x04` stream to host 1, to see an error reply's body and reuse the stream.
struct Raw {
    stream: ValueReader<tokio_util::compat::Compat<yamux::Stream>>,
    driver: tokio::task::JoinHandle<()>,
    seq: u64,
}

impl Raw {
    async fn open() -> Result<Self> {
        let preamble = kiyome_rpc::Preamble {
            tls: None,
            byte: 0x04,
        };
        let io = kiyome_rpc::dial(&TurmoilNet, &addr(1), &preamble, Duration::from_secs(5)).await?;
        let mut conn =
            yamux::Connection::new(io.compat(), yamux::Config::default(), yamux::Mode::Client);
        let stream = poll_fn(|cx| conn.poll_new_outbound(cx)).await?;
        let driver = tokio::spawn(poll_fn(move |cx| {
            loop {
                match conn.poll_next_inbound(cx) {
                    Poll::Ready(Some(Ok(_))) => {}
                    Poll::Ready(_) => return Poll::Ready(()),
                    Poll::Pending => return Poll::Pending,
                }
            }
        }));
        Ok(Self {
            stream: ValueReader::new(stream.compat(), 1 << 20),
            driver,
            seq: 0,
        })
    }

    /// The reply's `Error` and its body.
    async fn call(&mut self, method: &str, body: &[u8]) -> Result<(String, Vec<u8>)> {
        self.seq += 1;
        let head = RequestHeader {
            seq: self.seq,
            service_method: method.into(),
        };
        let mut bytes = kiyome_codec::to_vec_with(&head, kiyome_codec::Options::consul())?;
        bytes.extend_from_slice(body);
        self.stream.get_mut().write_all(&bytes).await?;
        self.stream.get_mut().flush().await?;
        let reply: ResponseHeader = de(&self.stream.next().await?.unwrap());
        assert_eq!(reply.seq, self.seq);
        Ok((reply.error, self.stream.next().await?.unwrap()))
    }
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
        let mut raw = Raw::open().await?;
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
