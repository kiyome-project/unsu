//! The write lane over RPC on one `bootstrap = true` server: `KVS.Apply`, `Session.Apply`,
//! `Session.Renew`, `Txn.Apply`, `Catalog.Register` and `Catalog.Deregister` (`rpc.md` §5.1,
//! §9.12, §9.16 i, k, l, §9.17 v; `server.md` §6).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use kiyome_core::IdGen;
use kiyome_rpc::{CallError, EMPTY_MAP};
use kiyome_testkit::SeqIdGen;
use serde::de::DeserializeOwned;
use support::{Cluster, Opts, Raw, Result, addr, enc, kv_set, register, rpc, sim};
use unsu_server::ProposeError;
use unsu_server::raft::MAX_ENTRY;
use unsu_state::KvRead as _;
use unsu_structs::go::Bytes;
use unsu_structs::{
    DeregisterRequest, DirEntry, HealthCheck, IndexedSessions, KVSRequest, Node, NodeService,
    PreparedQuery, PreparedQueryRequest, RegisterRequest, ServiceQuery, Session, SessionRequest,
    SessionSpecificRequest, TxnError, TxnKVOp, TxnNodeOp, TxnOp, TxnRequest, TxnResponse,
    TxnServiceOp,
};

const SECOND: i64 = 1_000_000_000;

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

/// The store index of host 1.
fn index(c: &Cluster) -> u64 {
    c.server(1).unwrap().reader().snapshot().index()
}

/// openraft's last log index on host 1.
fn last_log(c: &Cluster) -> Option<u64> {
    c.server(1).unwrap().metrics().borrow().last_log_index
}

/// Starts one server, waits for it to lead, registers node `n1` and opens the test pool.
async fn up(c: &Cluster) -> Result {
    c.started().await?;
    c.wait_leader(&[1]).await?;
    c.propose(&[1], register("n1")).await?;
    rpc(&addr(1), "Status.Leader", &EMPTY_MAP).await?;
    Ok(())
}

fn kvs(op: &str, key: &str, session: &str, modify_index: u64) -> Vec<u8> {
    enc(&KVSRequest {
        op: op.into(),
        dir_ent: DirEntry {
            key: key.into(),
            session: session.into(),
            modify_index,
            value: Some(Bytes(b"v".to_vec())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    })
}

async fn kv_apply(body: &[u8]) -> bool {
    de(&rpc(&addr(1), "KVS.Apply", body).await.unwrap())
}

fn session(op: &str, s: Session) -> Vec<u8> {
    enc(&SessionRequest {
        op: op.into(),
        session: s,
        ..SessionRequest::default()
    })
}

/// A session on `node` with `LockDelay` of `secs` seconds.
fn on(node: &str, secs: i64) -> Session {
    Session {
        node: node.into(),
        lock_delay: secs * SECOND,
        ..Session::default()
    }
}

fn with_ttl(ttl: &str) -> Session {
    Session {
        ttl: ttl.into(),
        ..on("n1", 0)
    }
}

async fn create(s: Session) -> String {
    de(&rpc(&addr(1), "Session.Apply", &session("create", s))
        .await
        .unwrap())
}

async fn destroy(id: &str) -> String {
    let s = Session {
        id: id.into(),
        ..Session::default()
    };
    de(&rpc(&addr(1), "Session.Apply", &session("destroy", s))
        .await
        .unwrap())
}

/// The `Error` of a refused call.
async fn refused(method: &str, body: &[u8]) -> String {
    match rpc(&addr(1), method, body).await {
        Err(CallError::Remote(e)) => e,
        other => panic!("{method}: {other:?}"),
    }
}

fn kv_op(verb: &str, key: &str, session: &str, modify_index: u64) -> TxnOp {
    TxnOp {
        kv: Some(Box::new(TxnKVOp {
            verb: verb.into(),
            dir_ent: DirEntry {
                key: key.into(),
                session: session.into(),
                modify_index,
                value: Some(Bytes(b"v".to_vec())),
                ..DirEntry::default()
            },
        })),
        ..TxnOp::default()
    }
}

fn txn(ops: Vec<TxnOp>) -> Vec<u8> {
    enc(&TxnRequest {
        ops: Some(ops),
        ..TxnRequest::default()
    })
}

async fn txn_apply(body: &[u8]) -> TxnResponse {
    de(&rpc(&addr(1), "Txn.Apply", body).await.unwrap())
}

/// The body `f(n)` whose length is `len`, for the `n` that gives it.
fn sized(len: usize, f: impl Fn(usize) -> Vec<u8>) -> Vec<u8> {
    let mut n = len;
    for _ in 0..8 {
        let body = f(n);
        if body.len() == len {
            return body;
        }
        n = (n + len).checked_sub(body.len()).unwrap();
    }
    panic!("no body of {len} bytes");
}

fn set_of(key: &str, n: usize) -> Vec<u8> {
    enc(&KVSRequest {
        op: "set".into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: Some(Bytes(vec![b'x'; n])),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    })
}

fn txn_set_of(key: &str, n: usize) -> Vec<u8> {
    let mut op = kv_op("set", key, "", 0);
    op.kv.as_mut().unwrap().dir_ent.value = Some(Bytes(vec![b'x'; n]));
    txn(vec![op])
}

fn stored_len(c: &Cluster, key: &str) -> usize {
    let entry = c.server(1).unwrap().reader().snapshot().kv_get(key).0;
    entry.unwrap().value.clone().unwrap().0.len()
}

// req: FSM-2, WIRE-004
#[test]
fn propose_answers_the_store_index() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let s = c.server(1).unwrap();
        let committed = s.propose(kv_set("a", b"1".to_vec())).await?;
        // ruling: M4c-Q64.
        assert_eq!(committed.index, s.reader().snapshot().index());
        assert_eq!(committed.index, s.reader().snapshot().kv_get("a").1);
        Ok(())
    });
    sim.run().unwrap();
}

// req: KV-001, WIRE-004
#[test]
fn kvs_apply_reply_bool_per_op() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        // rpc.md §5.1: `false` for `set` and `delete`.
        assert!(!kv_apply(&kvs("set", "b/k", "", 0)).await);
        let modify = c.server(1).unwrap().reader().snapshot().kv_get("b/k").1;
        // unsu-state `kvs_apply`: `cas` and `delete-cas` answer whether the index matched.
        assert!(!kv_apply(&kvs("cas", "b/k", "", modify - 1)).await);
        assert!(kv_apply(&kvs("cas", "b/k", "", modify)).await);
        let modify = c.server(1).unwrap().reader().snapshot().kv_get("b/k").1;
        assert!(!kv_apply(&kvs("delete-cas", "b/k", "", modify - 1)).await);
        assert!(kv_apply(&kvs("delete-cas", "b/k", "", modify)).await);
        // http-api.md §4.5, `w20`: true for a missing key.
        assert!(kv_apply(&kvs("delete-cas", "b/k", "", modify)).await);
        assert!(!kv_apply(&kvs("set", "b/k", "", 0)).await);
        assert!(!kv_apply(&kvs("delete", "b/k", "", 0)).await);
        assert!(!kv_apply(&kvs("set", "b/t/1", "", 0)).await);
        assert!(!kv_apply(&kvs("delete-tree", "b/t/", "", 0)).await);
        assert_eq!(c.server(1).unwrap().reader().snapshot().kv_list("b/").0, []);

        // rpc.md §5.1: `true` for a `lock` that acquires; the holder's `unlock` too.
        let (a, b) = (create(on("n1", 0)).await, create(on("n1", 0)).await);
        assert!(kv_apply(&kvs("lock", "b/l", &a, 0)).await);
        assert!(!kv_apply(&kvs("lock", "b/l", &b, 0)).await);
        assert!(!kv_apply(&kvs("unlock", "b/l", &b, 0)).await);
        assert!(kv_apply(&kvs("unlock", "b/l", &a, 0)).await);
        Ok(())
    });
    sim.run().unwrap();
}

// req: KV-001, ARC-7
#[test]
fn kvs_lock_in_delay_answers_false_without_proposing() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let (a, b) = (create(on("n1", 10)).await, create(on("n1", 0)).await);
        assert!(kv_apply(&kvs("lock", "d/k", &a, 0)).await);
        assert_eq!(destroy(&a).await, "");
        let (before, log) = (index(&c), last_log(&c));
        // server.md §6.3: refused by the leader's endpoint before the proposal.
        assert!(!kv_apply(&kvs("lock", "d/k", &b, 0)).await);
        assert_eq!((index(&c), last_log(&c)), (before, log));
        Ok(())
    });
    sim.run().unwrap();
}

// req: KV-001, ARC-7
#[test]
fn reacquire_after_release_follows_the_documented_delay() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let clock = c.clock(1);
        // server.md §6.3 run S2: `?release` sets no delay.
        let (a, b) = (create(on("n1", 10)).await, create(on("n1", 10)).await);
        assert!(kv_apply(&kvs("lock", "k", &a, 0)).await);
        assert!(kv_apply(&kvs("unlock", "k", &a, 0)).await);
        assert!(kv_apply(&kvs("lock", "k", &b, 0)).await);

        // §6.3: a destroy delays the key for `LockDelay` from the apply.
        let c3 = create(on("n1", 0)).await;
        assert_eq!(destroy(&b).await, "");
        clock.advance(Duration::from_millis(9900));
        assert!(!kv_apply(&kvs("lock", "k", &c3, 0)).await);
        clock.advance(Duration::from_millis(100));
        assert!(kv_apply(&kvs("lock", "k", &c3, 0)).await);

        // §6.3: `LockDelay` 120 s is clamped to 60 s.
        let d = create(on("n1", 120)).await;
        assert!(kv_apply(&kvs("lock", "k2", &d, 0)).await);
        assert_eq!(destroy(&d).await, "");
        clock.advance(Duration::from_millis(59_900));
        assert!(!kv_apply(&kvs("lock", "k2", &c3, 0)).await);
        clock.advance(Duration::from_millis(100));
        assert!(kv_apply(&kvs("lock", "k2", &c3, 0)).await);
        Ok(())
    });
    sim.run().unwrap();
}

/// Draws from `SeqIdGen`, but answers its first ID twice.
#[derive(Debug, Default)]
struct RepeatFirst(AtomicU64);

impl IdGen for RepeatFirst {
    fn generate(&self) -> uuid::Uuid {
        let n = self.0.fetch_add(1, Ordering::Relaxed);
        uuid::Uuid::from_u128(u128::from(n.max(1)))
    }
}

// req: ARC-7, WIRE-004
#[test]
fn session_ids_are_assigned_before_propose() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        // ruling: M4c-Q66: the ID comes from `env.ids()` (SeqIdGen on each host).
        let expected = SeqIdGen::default();
        let id = create(on("n1", 0)).await;
        assert_eq!(id, expected.generate().to_string());
        let snap = c.server(1).unwrap().reader().snapshot();
        assert_eq!(snap.session(&id).unwrap().node, "n1");
        // rpc.md §9.16 k: a given `Session.ID` is replaced by a new one.
        let given = "6f2a9c1e-0000-4000-8000-000000000001";
        let id = create(Session {
            id: given.into(),
            ..on("n1", 0)
        })
        .await;
        assert_eq!(id, expected.generate().to_string());
        let snap = c.server(1).unwrap().reader().snapshot();
        assert!(snap.session(given).is_none());
        assert!(snap.session(&id).is_some());
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-7
#[test]
fn taken_session_ids_are_drawn_again() {
    // ruling: M4c-Q66: a taken ID is drawn again.
    let mut sim = sim(60);
    let opts = Opts {
        ids: Some(|| Arc::new(RepeatFirst::default())),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        up(&c).await?;
        let first = create(on("n1", 0)).await;
        assert_eq!(first, uuid::Uuid::from_u128(1).to_string());
        let second = create(on("n1", 0)).await;
        assert_eq!(second, uuid::Uuid::from_u128(2).to_string());
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn session_apply_validates_in_the_documented_order() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let before = (index(&c), last_log(&c));
        // server.md §6.1, in its order; each refused before the apply.
        let rows: Vec<(&str, Session, &str)> = vec![
            ("destroy", Session::default(), "Must provide ID"),
            (
                "create",
                Session {
                    behavior: "x".into(),
                    ..on("", 0)
                },
                "Must provide Node",
            ),
            (
                "renew",
                Session::default(),
                "Invalid session operation \"renew\"",
            ),
            // The Op check comes before the Behavior and TTL checks.
            (
                "renew",
                Session {
                    behavior: "x".into(),
                    ttl: "abc".into(),
                    ..on("n1", 0)
                },
                "Invalid session operation \"renew\"",
            ),
            ("", on("n1", 0), "Invalid session operation \"\""),
            (
                "create",
                Session {
                    behavior: "x".into(),
                    ttl: "abc".into(),
                    ..on("n1", 0)
                },
                "Invalid Behavior setting 'x'",
            ),
            (
                "create",
                Session {
                    ttl: "abc".into(),
                    ..on("unregistered", 0)
                },
                "Session TTL 'abc' invalid: time: invalid duration \"abc\"",
            ),
            (
                "create",
                with_ttl("5s"),
                "Invalid Session TTL '5000000000', must be between [10s=24h0m0s]",
            ),
            (
                "create",
                with_ttl("86401s"),
                "Invalid Session TTL '86401000000000', must be between [10s=24h0m0s]",
            ),
        ];
        for (op, s, text) in rows {
            assert_eq!(refused("Session.Apply", &session(op, s)).await, text);
        }
        assert_eq!((index(&c), last_log(&c)), before);
        for ttl in ["10s", "24h", "0s", ""] {
            let id = create(with_ttl(ttl)).await;
            let snap = c.server(1).unwrap().reader().snapshot();
            assert_eq!(snap.session(&id).unwrap().ttl, ttl);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn session_ttl_min_moves_the_lower_bound() {
    // server.md §6.1 obs SM: `session_ttl_min` moves the lower bound.
    let mut sim = sim(60);
    let opts = Opts {
        hcl: "session_ttl_min = \"30s\"".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        up(&c).await?;
        let before = (index(&c), last_log(&c));
        assert_eq!(
            refused("Session.Apply", &session("create", with_ttl("10s"))).await,
            "Invalid Session TTL '10000000000', must be between [30s=24h0m0s]"
        );
        assert_eq!((index(&c), last_log(&c)), before);
        create(with_ttl("30s")).await;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn rpc_error_texts_match_http_api() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let unknown = "4f6d2b1a-0000-4000-8000-00000000abcd";
        let missing_check = Session {
            checks: Some(vec!["no-such-check".into()]),
            ..on("n1", 0)
        };
        let rows: Vec<(&str, Vec<u8>, String)> = vec![
            // rpc.md §9.12.
            (
                "KVS.Apply",
                kvs("lock", "e/k", unknown, 0),
                format!("raft apply failed: invalid session \"{unknown}\""),
            ),
            (
                "Session.Apply",
                session("create", on("unregistered", 0)),
                "apply failed: Missing node registration".into(),
            ),
            (
                "Session.Apply",
                session("create", missing_check),
                "apply failed: Missing check 'no-such-check' registration".into(),
            ),
            // rpc.md §9.16 l.
            (
                "KVS.Apply",
                kvs("frob", "e/k", "", 0),
                "unknown KV operation: frob".into(),
            ),
            (
                "KVS.Apply",
                kvs("lock", "e/k", "", 0),
                "raft apply failed: missing session".into(),
            ),
            // rpc.md §9.16 k.
            (
                "Session.Apply",
                session("renew", on("n1", 0)),
                "Invalid session operation \"renew\"".into(),
            ),
        ];
        let mut raw = Raw::open(&addr(1)).await?;
        for (method, body, text) in rows {
            let (before, log) = (index(&c), last_log(&c));
            let (error, reply) = raw.call(method, &body).await?;
            assert_eq!(
                (error.as_str(), reply.as_slice()),
                (text.as_str(), &[0x80][..])
            );
            if text.starts_with("unknown KV") {
                // ruling: M4c-Q74: refused before the proposal.
                assert_eq!((index(&c), last_log(&c)), (before, log));
            }
            let (error, reply) = raw.call("Status.Leader", &EMPTY_MAP).await?;
            assert_eq!(
                (error.as_str(), de::<String>(&reply).as_str()),
                ("", "s1:8300")
            );
        }
        assert_eq!(
            c.server(1).unwrap().reader().snapshot().kv_get("e/k").0,
            None
        );
        catalog_rows(&c, &mut raw).await?;
        query_rows(&c, &mut raw).await?;
        raw.driver.abort();
        Ok(())
    });
    sim.run().unwrap();
}

/// The Catalog rows of [`rpc_error_texts_match_http_api`]: the five of rpc.md §9.17 v, then
/// the two of §9.12, bare, each with the body `{}`; only the last takes a Raft entry.
async fn catalog_rows(c: &Cluster, raw: &mut Raw) -> Result {
    let (old_id, new_id) = (
        "4f6d2b1a-0000-4000-8000-000000000001",
        "4f6d2b1a-0000-4000-8000-000000000002",
    );
    let id_node = |id: &str| RegisterRequest {
        node: "idn".into(),
        id: id.into(),
        address: "192.0.2.9".into(),
        ..RegisterRequest::default()
    };
    let serf_health = |status: &str| {
        Some(Box::new(HealthCheck {
            check_id: "serfHealth".into(),
            status: status.into(),
            ..HealthCheck::default()
        }))
    };
    let old = RegisterRequest {
        check: serf_health("passing"),
        ..id_node(old_id)
    };
    assert_eq!(
        rpc(&addr(1), "Catalog.Register", &enc(&old)).await?,
        EMPTY_MAP
    );
    let unknown_service = RegisterRequest {
        check: Some(Box::new(HealthCheck {
            check_id: "c1".into(),
            service_id: "no-such-service".into(),
            ..HealthCheck::default()
        })),
        ..id_node("")
    };
    // rpc.md §9.17 v: refused before the proposal.
    let mut rows: Vec<(&str, Vec<u8>, String, u64)> = catalog_refusals()
        .into_iter()
        .map(|(method, body, text)| (method, body, text.to_owned(), 0))
        .collect();
    rows.extend([
        // ruling: M4c-Q131: nothing proposed.
        (
            "Catalog.Register",
            enc(&unknown_service),
            "Unknown service ID 'no-such-service' for check ID 'c1'".into(),
            0,
        ),
        // server.md §5.6: refused by the apply while `serfHealth` passes, one Raft entry.
        (
            "Catalog.Register",
            enc(&id_node(new_id)),
            format!(
                "failed inserting node: Error while renaming Node ID: \"{new_id}\": Node \
                     name idn is reserved by node {old_id} with name idn (192.0.2.9)"
            ),
            1,
        ),
    ]);
    for (method, body, text, entries) in rows {
        let (before, log) = (index(c), last_log(c));
        let (error, reply) = raw.call(method, &body).await?;
        assert_eq!(
            (error.as_str(), reply.as_slice()),
            (text.as_str(), &[0x80][..])
        );
        assert_eq!(
            (index(c), last_log(c)),
            (before, log.map(|l| l + entries)),
            "{text}"
        );
        let (error, _) = raw.call("Status.Leader", &EMPTY_MAP).await?;
        assert_eq!(error, "");
    }
    // server.md §5.6: the same request once `serfHealth` is critical.
    let failed = RegisterRequest {
        check: serf_health("critical"),
        ..old
    };
    for request in [failed, id_node(new_id)] {
        let (error, reply) = raw.call("Catalog.Register", &enc(&request)).await?;
        assert_eq!((error.as_str(), &reply[..]), ("", &EMPTY_MAP[..]));
    }
    let snap = c.server(1).unwrap().reader().snapshot();
    assert_eq!(snap.node("idn").unwrap().id, new_id);
    Ok(())
}

/// The `PreparedQuery` rows of [`rpc_error_texts_match_http_api`] (ruling M4c-Q133): refused
/// before the proposal, except an unknown session, which takes a Raft entry; each with the body
/// `{}`.
async fn query_rows(c: &Cluster, raw: &mut Raw) -> Result {
    let unknown = "4f6d2b1a-0000-4000-8000-00000000abcd";
    let q = |name: &str, service: &str| PreparedQuery {
        name: name.into(),
        service: ServiceQuery {
            service: service.into(),
            ..ServiceQuery::default()
        },
        ..PreparedQuery::default()
    };
    let body = |op: &str, q: PreparedQuery| {
        enc(&PreparedQueryRequest {
            op: op.into(),
            query: Some(Box::new(q)),
            ..PreparedQueryRequest::default()
        })
    };
    let mut nearest = q("n", "web");
    nearest.service.failover.nearest_n = -1;
    let mut bad_type = q("bad", "web");
    bad_type.template.r#type = "x".into();
    let rows = [
        // rpc.md §9.12.
        (
            body(
                "create",
                PreparedQuery {
                    session: unknown.into(),
                    ..q("s", "web")
                },
            ),
            format!("raft apply failed: invalid session \"{unknown}\""),
            1,
        ),
        // http-api.md §7.2.
        (
            body("create", q("", "web")),
            "Invalid prepared query: Must be bound to a session".into(),
            0,
        ),
        (
            body("create", q("x", "")),
            "Invalid prepared query: Must provide a Service name to query".into(),
            0,
        ),
        (
            body("create", nearest),
            "Invalid prepared query: Bad NearestN '-1', must be >= 0".into(),
            0,
        ),
        (
            body(
                "update",
                PreparedQuery {
                    id: unknown.into(),
                    ..q("u", "web")
                },
            ),
            format!("Cannot modify non-existent prepared query: '{unknown}'"),
            0,
        ),
        (
            body(
                "update",
                PreparedQuery {
                    id: "q1".into(),
                    ..q("u", "web")
                },
            ),
            "Prepared Query lookup failed: failed prepared query lookup: index error: UUID must \
             be 36 characters"
                .into(),
            0,
        ),
        // `fixtures/api/recorded-server/query.json`
        (
            body("create", bad_type),
            "raft apply failed: failed compiling template: Bad Template.Type 'x'".into(),
            0,
        ),
    ];
    for (body, text, entries) in rows {
        let (before, log) = (index(c), last_log(c));
        let (error, reply) = raw.call("PreparedQuery.Apply", &body).await?;
        assert_eq!(
            (error.as_str(), reply.as_slice()),
            (text.as_str(), &[0x80][..])
        );
        // A refused apply moves no store index.
        assert_eq!(
            (index(c), last_log(c)),
            (before, log.map(|l| l + entries)),
            "{text}"
        );
        let (error, _) = raw.call("Status.Leader", &EMPTY_MAP).await?;
        assert_eq!(error, "");
    }
    Ok(())
}

/// A `Catalog.Register` of `n1` with a `Service` of `id` and `name`.
fn with_service(id: &str, name: &str) -> RegisterRequest {
    RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.1".into(),
        service: Some(Box::new(NodeService {
            id: id.into(),
            service: name.into(),
            ..NodeService::default()
        })),
        ..RegisterRequest::default()
    }
}

/// The five refusals of `rpc.md` §9.17 v and their texts.
fn catalog_refusals() -> Vec<(&'static str, Vec<u8>, &'static str)> {
    vec![
        (
            "Catalog.Register",
            enc(&RegisterRequest::default()),
            "Must provide node",
        ),
        (
            "Catalog.Register",
            enc(&RegisterRequest {
                node: "n1".into(),
                ..RegisterRequest::default()
            }),
            "Must provide address if SkipNodeUpdate is not set",
        ),
        (
            "Catalog.Register",
            enc(&with_service("web-1", "")),
            "Must provide service name (Service.Service) when service ID is provided",
        ),
        (
            "Catalog.Register",
            enc(&with_service("", "")),
            "service name (Service.Service) is required; both Service ID (Service.ID) and Service \
             Name cannot be empty",
        ),
        (
            "Catalog.Deregister",
            enc(&DeregisterRequest::default()),
            "Must provide node",
        ),
    ]
}

// req: CAT-001, WIRE-004
#[test]
fn catalog_refusals_carry_one_prefix_through_a_follower() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        // rpc.md §9.17 v, §9.4: the follower's one prefix; ruling M4c-Q126: a `Filter`
        // refusal too.
        let filter = (
            "Catalog.ListNodes",
            enc(&unsu_structs::DCSpecificRequest {
                filter: "Nope == 1".into(),
                ..unsu_structs::DCSpecificRequest::default()
            }),
            "Failed to create boolean expression evaluator: Selector \"Nope\" is not valid",
        );
        for (method, body, text) in catalog_refusals().into_iter().chain([filter]) {
            match rpc(&addr(follower), method, &body).await {
                Err(CallError::Remote(e)) => {
                    assert_eq!(e, format!("rpc error making call: {text}"));
                }
                other => panic!("{method}: {other:?}"),
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// The rest of the line of `log` in `fixtures/server/m4d2-meta/logs` that begins with `start`.
fn recorded(log: &str, start: &str) -> String {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/server/m4d2-meta/logs"
    );
    let log = std::fs::read_to_string(format!("{dir}/{log}")).unwrap();
    let line = log.lines().find_map(|l| l.strip_prefix(start));
    line.unwrap().to_owned()
}

/// Sets node `name` at `address` in a transaction.
fn node_op(name: &str, address: &str) -> TxnOp {
    TxnOp {
        node: Some(Box::new(TxnNodeOp {
            verb: "set".into(),
            node: Node {
                node: name.into(),
                address: address.into(),
                ..Node::default()
            },
        })),
        ..TxnOp::default()
    }
}

// req: CAT-001, TXN-001, WIRE-004
#[test]
fn a_bad_service_meta_is_refused_and_stored_on_no_server() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        let mut bad = with_service("s1", "s1");
        let service = bad.service.as_mut().unwrap();
        service.meta = Some([("a.b".into(), "v".into())].into());
        let set = TxnOp {
            service: Some(Box::new(TxnServiceOp {
                node: "n1".into(),
                service: (**service).clone(),
                verb: "set".into(),
            })),
            ..TxnOp::default()
        };
        // http-api.md §4.3.1; rpc.md §9.4: the follower's prefix.
        let text = recorded("limits-1.txt", "   '.': HTTP 500: ");
        for (i, prefix) in [(leader, ""), (follower, "rpc error making call: ")] {
            match rpc(&addr(i), "Catalog.Register", &enc(&bad)).await {
                Err(CallError::Remote(e)) => assert_eq!(e, format!("{prefix}{text}")),
                other => panic!("{other:?}"),
            }
        }
        let body = txn(vec![node_op("n1", "192.0.2.1"), set]);
        let reply: TxnResponse = de(&rpc(&addr(leader), "Txn.Apply", &body).await?);
        let what = text.strip_prefix("failed inserting service: ").unwrap();
        let error = TxnError {
            op_index: 1,
            what: what.to_owned(),
        };
        assert_eq!((reply.results, reply.errors), (None, Some(vec![error])));
        // The next write follows on every server, so all of them applied the refusals.
        c.propose(&c.all(), register("n2")).await?;
        let snap = c.converged(&c.all()).await?;
        assert!(snap.node("n2").is_some() && snap.node("n1").is_none());
        Ok(())
    });
    sim.run().unwrap();
}

// req: TXN-001, CAT-001
#[test]
fn a_txn_node_needs_a_name_and_no_address() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        // http-api.md §4.3.1; `catalog_refusals` has the two of `Catalog.Register`.
        let reply = txn_apply(&txn(vec![node_op("", "192.0.2.1")])).await;
        let what = "Must provide node".to_owned();
        let error = TxnError { op_index: 0, what };
        assert_eq!(reply.errors, Some(vec![error]));
        let reply = txn_apply(&txn(vec![node_op("bare", "")])).await;
        assert_eq!(reply.errors, None);
        let snap = c.server(1).unwrap().reader().snapshot();
        assert_eq!(snap.node("bare").unwrap().address, "");
        Ok(())
    });
    sim.run().unwrap();
}

// req: CAT-001, WIRE-004
#[test]
fn catalog_writes_apply_and_answer_empty_maps() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let snapshot = || c.server(1).unwrap().reader().snapshot();
        // rpc.md §5.1, §9.17 v: `{}` after the commit.
        let mut r = with_service("web-1", "web");
        r.checks = Some(vec![
            HealthCheck {
                check_id: "c-web".into(),
                service_id: "web-1".into(),
                status: "passing".into(),
                ..HealthCheck::default()
            },
            HealthCheck {
                check_id: "c-node".into(),
                status: "passing".into(),
                ..HealthCheck::default()
            },
        ]);
        assert_eq!(
            rpc(&addr(1), "Catalog.Register", &enc(&r)).await?,
            EMPTY_MAP
        );
        let ids = |s: &unsu_state::Snapshot| -> (Vec<String>, Vec<String>) {
            (
                s.node_services("n1").map(|x| x.id.clone()).collect(),
                s.node_checks("n1").map(|x| x.check_id.clone()).collect(),
            )
        };
        let s = snapshot();
        assert_eq!(
            ids(&s),
            (vec!["web-1".into()], vec!["c-node".into(), "c-web".into()])
        );
        drop(s);
        let dereg = |service_id: &str, check_id: &str, node: &str| {
            enc(&DeregisterRequest {
                node: node.into(),
                service_id: service_id.into(),
                check_id: check_id.into(),
                ..DeregisterRequest::default()
            })
        };
        // http-api.md §4.3: by `CheckID`, by `ServiceID` (with its checks), then the node.
        let deregister = |b: Vec<u8>| async move {
            assert_eq!(
                rpc(&addr(1), "Catalog.Deregister", &b).await.unwrap(),
                EMPTY_MAP
            );
        };
        deregister(dereg("", "c-node", "n1")).await;
        assert_eq!(
            ids(&snapshot()),
            (vec!["web-1".into()], vec!["c-web".into()])
        );
        deregister(dereg("web-1", "", "n1")).await;
        assert_eq!(ids(&snapshot()), (vec![], vec![]));
        assert!(snapshot().node("n1").is_some());
        deregister(dereg("", "", "n1")).await;
        assert!(snapshot().node("n1").is_none());
        // rpc.md §9.12: what does not exist answers `{}` too.
        let before = c.data(1).unwrap();
        for b in [
            dereg("", "", "nope"),
            dereg("nope", "", "n1"),
            dereg("", "nope", "n1"),
        ] {
            deregister(b).await;
        }
        assert_eq!(c.data(1).unwrap(), before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: TXN-001, WIRE-004
#[test]
fn txn_refusals_are_in_errors_not_the_rpc_error() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        assert!(!kv_apply(&kvs("set", "c/txn", "", 0)).await);
        let unknown = "4f6d2b1a-0000-4000-8000-00000000abcd";
        // rpc.md §9.12.
        for (op, what) in [
            (
                kv_op("cas", "c/txn", "", 1),
                "failed to set key \"c/txn\", index is stale".to_owned(),
            ),
            (
                kv_op("lock", "c/lock", unknown, 0),
                format!("invalid session \"{unknown}\""),
            ),
        ] {
            let reply = txn_apply(&txn(vec![op])).await;
            assert_eq!(reply.results, None);
            assert_eq!(reply.errors, Some(vec![TxnError { op_index: 0, what }]));
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: TXN-001, ARC-7
#[test]
fn txn_lock_in_delay_fails_the_transaction() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let (a, b) = (create(on("n1", 8)).await, create(on("n1", 0)).await);
        assert!(kv_apply(&kvs("lock", "txd/k", &a, 0)).await);
        assert_eq!(destroy(&a).await, "");
        let (before, log) = (index(&c), last_log(&c));
        // server.md §6.3 run TX; ruling: M4c-Q68.
        let what = "failed to lock key \"txd/k\" due to lock delay".to_owned();
        let reply = txn_apply(&txn(vec![kv_op("lock", "txd/k", &b, 0)])).await;
        assert_eq!(reply.results, None);
        let error = TxnError {
            op_index: 0,
            what: what.clone(),
        };
        assert_eq!(reply.errors, Some(vec![error]));
        let reply = txn_apply(&txn(vec![
            kv_op("set", "txd/other", "", 0),
            kv_op("lock", "txd/k", &b, 0),
        ]))
        .await;
        assert_eq!(reply.errors, Some(vec![TxnError { op_index: 1, what }]));
        assert_eq!((index(&c), last_log(&c)), (before, log));
        Ok(())
    });
    sim.run().unwrap();
}

// req: TXN-001, FSM-2
#[test]
fn txn_apply_round_trips_through_the_fsm() {
    // Task 16 review: a request that decodes at the RPC layer must decode in the FSM too.
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let node = TxnOp {
            node: Some(Box::new(TxnNodeOp {
                verb: "set".into(),
                node: Node {
                    node: "tn".into(),
                    address: "192.0.2.7".into(),
                    ..Node::default()
                },
            })),
            ..TxnOp::default()
        };
        let reply = txn_apply(&txn(vec![
            node,
            kv_op("set", "t/a", "", 0),
            kv_op("get", "t/a", "", 0),
        ]))
        .await;
        assert_eq!(reply.errors, None);
        let results = reply.results.unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].node.as_ref().unwrap().node, "tn");
        let got = results[2].kv.as_ref().unwrap();
        assert_eq!(got.value, Some(Bytes(b"v".to_vec())));
        assert!(c.server(1).unwrap().halted().is_none());
        let snap = c.server(1).unwrap().reader().snapshot();
        assert_eq!(snap.node("tn").unwrap().address, "192.0.2.7");
        assert_eq!(snap.kv_get("t/a").1, got.modify_index);
        Ok(())
    });
    sim.run().unwrap();
}

// req: TXN-001
#[test]
fn txn_over_128_ops_is_refused_before_propose() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let node = |i: usize| node_op(&format!("t{i}"), "192.0.2.1");
        let kv = |i: usize| kv_op("set", &format!("x/{i}"), "", 0);
        let both = |i: usize| if i.is_multiple_of(2) { node(i) } else { kv(i) };
        let kinds: [(&str, &dyn Fn(usize) -> TxnOp); 3] =
            [("Node", &node), ("KV", &kv), ("Node and KV", &both)];
        for (kind, op) in kinds {
            let ops = |n: usize| (0..n).map(op).collect::<Vec<_>>();
            let (before, log) = (index(&c), last_log(&c));
            // http-api.md §4.7; ruling: M4d-Q78.
            let start = format!("txn of 129 {kind} operations: HTTP 413, stored 0: ");
            let text = recorded("pernode-1.txt", &start);
            assert_eq!(refused("Txn.Apply", &txn(ops(129))).await, text);
            assert_eq!((index(&c), last_log(&c)), (before, log));
            let reply = txn_apply(&txn(ops(128))).await;
            assert_eq!(reply.errors, None);
            assert_eq!(reply.results.unwrap().len(), 128);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn session_renew_answers_the_session() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let id = create(on("n1", 0)).await;
        let unknown = "4f6d2b1a-0000-4000-8000-00000000abcd";
        for stale in [false, true] {
            for (asked, found) in [(id.as_str(), true), (unknown, false)] {
                let body = enc(&SessionSpecificRequest {
                    session: asked.into(),
                    session_id: asked.into(),
                    allow_stale: stale,
                    ..SessionSpecificRequest::default()
                });
                // ruling: M4c-Q67; rpc.md §9.16 g.
                let reply: IndexedSessions = de(&rpc(&addr(1), "Session.Renew", &body).await?);
                assert!(!reply.known_leader);
                assert_eq!(reply.last_contact, 0);
                match reply.sessions {
                    Some(list) => assert!(found && list.len() == 1 && list[0].id == id),
                    None => assert!(!found),
                }
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn destroy_of_unknown_session_moves_no_index() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let (before, log) = (index(&c), last_log(&c));
        // rpc.md §9.16 k; ruling: M4c-Q66.
        assert_eq!(destroy("4f6d2b1a-0000-4000-8000-00000000abcd").await, "");
        assert_eq!((index(&c), last_log(&c)), (before, log));
        Ok(())
    });
    sim.run().unwrap();
}

// req: KV-001, TXN-001
#[test]
fn write_size_limits_follow_section_9_16() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        // ruling: M4c-Q69, Q65: above `MAX_ENTRY` (the type byte, then this body).
        let before = (index(&c), last_log(&c));
        let big = sized(MAX_ENTRY, |n| set_of("big", n));
        assert_eq!(
            refused("KVS.Apply", &big).await,
            format!("raft apply failed: {}", ProposeError::TooLarge)
        );
        assert_eq!((index(&c), last_log(&c)), before);
        // rpc.md §9.16 i: the defaults are not applied over RPC.
        assert!(!kv_apply(&set_of("v", 524_289)).await);
        assert_eq!(stored_len(&c, "v"), 524_289);
        let body = sized(524_289, |n| txn_set_of("t", n));
        let reply = txn_apply(&body).await;
        assert_eq!(
            (reply.errors, reply.results.map(|r| r.len())),
            (None, Some(1))
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: KV-001, TXN-001
#[test]
fn write_size_limits_are_not_applied_over_rpc() {
    let mut sim = sim(60);
    let opts = Opts {
        hcl: "limits {\n  kv_max_value_size = 1024\n  txn_max_req_len = 1024\n}".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        up(&c).await?;
        assert!(!kv_apply(&set_of("v", 1025)).await);
        assert_eq!(stored_len(&c, "v"), 1025);
        let body = sized(1025, |n| txn_set_of("t", n));
        let reply = txn_apply(&body).await;
        assert_eq!(
            (reply.errors, reply.results.map(|r| r.len())),
            (None, Some(1))
        );
        Ok(())
    });
    sim.run().unwrap();
}

/// A write on host `on` whose client stops reading: the reply keeps that client's write slot
/// on `on` until it is written, and nothing else, whether `on` served the write or forwarded
/// it to `leader`.
async fn stalled_write_reply(c: &Cluster, on: usize, leader: usize) -> Result {
    let s = c.server(on).unwrap();
    let get = enc(&unsu_structs::KeyRequest {
        key: "fill".into(),
        ..unsu_structs::KeyRequest::default()
    });
    // A first reply of exactly the stream's yamux window: written whole, it fills the
    // window, so the reply after it waits for the client to read.
    let window = yamux::DEFAULT_CREDIT as usize;
    let probe = 128 << 10;
    // rpc.md §5.1: `false` for `set`.
    assert!(!kv_apply(&kv_set("fill", vec![b'x'; probe])[1..]).await);
    let mut raw = Raw::open(&addr(on)).await?;
    let (_, body) = raw.call("KVS.Get", &get).await?;
    let head = kiyome_rpc::ResponseHeader {
        error: String::new(),
        seq: 1,
        service_method: "KVS.Get".into(),
    };
    let head = kiyome_codec::to_vec_with(&head, kiyome_codec::Options::consul())?;
    let value = probe + window - head.len() - body.len();
    assert!(!kv_apply(&kv_set("fill", vec![b'x'; value])[1..]).await);
    // Index fields keep their msgpack width only while they stay below 128.
    let (_, body) = raw.call("KVS.Get", &get).await?;
    assert_eq!(
        head.len() + body.len(),
        window,
        "the KVS.Get reply no longer fills one yamux window"
    );
    let mut stalled = raw.stream().await?;
    stalled.send("KVS.Get", &get).await?;
    stalled
        .send("KVS.Apply", &kv_set("w", b"v".to_vec())[1..])
        .await?;
    support::wait_until("the write to apply", || {
        s.reader().snapshot().kv_get("w").0.is_some()
    })
    .await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // ruling: M4d-Q40 (a): the server permit goes once the write is served; the client
    // slot stays with the reply until it is written.
    assert_eq!((s.detached_writes(), s.client_writes()), (0, 1));
    if let Some(l) = c.server(leader) {
        assert_eq!(l.client_writes(), usize::from(leader == on));
    }
    let (seq, error, _) = stalled.reply().await?;
    assert_eq!((seq, error.as_str()), (1, ""));
    let (seq, error, reply) = stalled.reply().await?;
    assert_eq!((seq, error.as_str(), de::<bool>(&reply)), (2, "", false));
    support::wait_until("the slot to go", || s.client_writes() == 0).await?;
    Ok(())
}

// req: WIRE-004, ARC-6
#[test]
fn stalled_write_reply_keeps_only_its_client_slot() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        stalled_write_reply(&c, 1, 1).await
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn stalled_forwarded_write_reply_keeps_the_followers_client_slot() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        c.converged(&c.all()).await?;
        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        stalled_write_reply(&c, follower, leader).await
    });
    sim.run().unwrap();
}
