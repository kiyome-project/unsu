//! `PUT /v1/txn` (http-api.md §4.7, §9.3, §9.6, §9.14, §9.15, §9.18, §9.21).

use axum::extract::State;
use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use axum::routing::put;
use axum::{Extension, Router};
use serde::Deserialize;
use serde::de::{Deserializer, Visitor};
use tokio::sync::Semaphore;
use tokio::time::timeout;
use unsu_rpc::Request;
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, TxnCheckOp, TxnKVOp, TxnNodeOp, TxnReadResponse, TxnRequest, TxnResponse,
    TxnServiceOp,
};

use super::kv::{ABSOLUTE, BLANK, TRAVERSAL, has_blank_end};
use super::{PUT, WriteArgs};
use crate::body::{Cap, bytes};
use crate::budget::{Charge, no_room};
use crate::conventions::{Applied, applied, json, route, text, too_large};
use crate::decode::{Package, Shape, decode};
use crate::params::{ReadParams, dc, token};
use crate::{Api, refused};

const TXN: Shape = Shape {
    prefix: "Failed to parse body: ",
    package: Package::Api,
    ignored: &[
        ("Node", "Partition"),
        ("NodeService", "ContentHash"),
        ("NodeService", "Datacenter"),
        ("NodeService", "Namespace"),
        ("NodeService", "Partition"),
        ("HealthCheck", "Namespace"),
        ("HealthCheck", "Partition"),
        ("KVTxnOp", "Namespace"),
        ("KVTxnOp", "Partition"),
    ],
    ..Shape::new("api.TxnOps")
};
/// http-api.md §4.7. Looked at before the leader does, for the status and the order.
const MAX_OPS: usize = 128;
/// The transactions that read which run at once in the process (unsu value). Each holds its results,
/// up to 32 MiB, and copies of them until its answer is made: 200 of them killed a server of 8 GiB.
// ruling: M5-Q71
static READING: Semaphore = Semaphore::const_new(8);

pub(super) fn router() -> Router<Api> {
    route("/v1/txn", PUT, put(txn))
}

/// One entry of the body. The names are Go's: errors show them (http-api.md §9.19).
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct TxnOp {
    #[serde(rename = "KV")]
    kv: Option<Box<KVTxnOp>>,
    node: Option<Box<TxnNodeOp>>,
    service: Option<Box<TxnServiceOp>>,
    check: Option<Box<TxnCheckOp>>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct KVTxnOp {
    verb: String,
    key: String,
    value: Value64,
    flags: u64,
    index: u64,
    session: String,
}

/// Bytes that were sent as base64.
#[derive(Default)]
struct Value64(Vec<u8>);

impl<'de> Deserialize<'de> for Value64 {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Decoded;

        impl Visitor<'_> for Decoded {
            type Value = Value64;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }

            fn visit_byte_buf<E>(self, bytes: Vec<u8>) -> Result<Value64, E> {
                Ok(Value64(bytes))
            }
        }

        d.deserialize_byte_buf(Decoded)
    }
}

impl From<TxnOp> for unsu_structs::TxnOp {
    fn from(op: TxnOp) -> Self {
        let kv = op.kv.map(|kv| {
            Box::new(TxnKVOp {
                verb: kv.verb,
                dir_ent: DirEntry {
                    key: kv.key,
                    // An empty value is stored as none (http-api.md §9.21).
                    value: Some(Bytes(kv.value.0)).filter(|v| !v.0.is_empty()),
                    flags: kv.flags,
                    modify_index: kv.index,
                    session: kv.session,
                    ..DirEntry::default()
                },
            })
        });
        Self {
            kv,
            node: op.node,
            service: op.service,
            check: op.check,
            ..Self::default()
        }
    }
}

/// Reads `body` as the operations of a transaction, for the fuzzer.
#[cfg(any(fuzzing, test))]
pub(crate) fn fuzz(body: &[u8]) {
    drop(decode::<Vec<TxnOp>>(body, &TXN));
}

/// What a transaction says about its reply (http-api.md §9.15).
#[derive(Clone, Copy, PartialEq)]
enum Meta {
    /// Every operation reads.
    Read,
    /// None writes, and one or more have an unknown KV verb. Beside operations of other kinds that
    /// is not recorded.
    ReadUnknown,
    /// One or more write, or have an unknown verb of another kind.
    None,
}

fn meta(ops: &[TxnOp]) -> Meta {
    let mut meta = Meta::Read;
    for op in ops {
        // Only the first object of an operation counts (§9.14).
        let reads = if let Some(kv) = &op.kv {
            match &*kv.verb {
                "get" | "get-tree" | "get-or-empty" | "check-index" | "check-session"
                | "check-not-exists" => true,
                "set" | "cas" | "lock" | "unlock" | "delete" | "delete-cas" | "delete-tree" => {
                    false
                }
                _ => {
                    meta = Meta::ReadUnknown;
                    true
                }
            }
        } else if let Some(node) = &op.node {
            node.verb == "get"
        } else if let Some(service) = &op.service {
            service.verb == "get"
        } else if let Some(check) = &op.check {
            check.verb == "get"
        } else {
            true
        };
        if !reads {
            return Meta::None;
        }
    }
    meta
}

/// Whether the result of `op` can carry what is stored and was not sent, so that a small request
/// has a large answer. The other verbs answer an entry without its value, what they were sent, or
/// nothing.
fn reads(op: &TxnOp) -> bool {
    if let Some(kv) = &op.kv {
        matches!(&*kv.verb, "get" | "get-tree" | "get-or-empty")
    } else if let Some(node) = &op.node {
        node.verb == "get"
    } else if let Some(service) = &op.service {
        service.verb == "get"
    } else if let Some(op) = &op.check {
        // A check that is written gets a copy of the tags of its service.
        let copies = matches!(&*op.verb, "set" | "cas") && !op.check.service_id.is_empty();
        copies || op.verb == "get"
    } else {
        false
    }
}

/// Whether a transaction takes `key`, which it does not clean (http-api.md §9.3).
fn check_key(key: &str) -> Result<(), Response> {
    let problem = if key.is_empty() {
        "empty key name is not allowed"
    } else if key.starts_with('/') {
        ABSOLUTE
    } else if key.split('/').any(|segment| segment == "..") {
        TRAVERSAL
    } else if has_blank_end(key) {
        BLANK
    } else {
        return Ok(());
    };
    let problem = format!("Invalid key in transaction: {problem}");
    Err(text(StatusCode::BAD_REQUEST, problem))
}

/// The order of the checks is that of http-api.md §9.21. One that only reads goes the same way as
/// a write.
async fn txn(
    (State(api), Extension(conn), Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    // Kept to the end, see [`WriteArgs`].
    let body = bytes(&api.config.limits, body, Cap::Txn).await?;
    let ops: Vec<TxnOp> = decode(&body, &TXN)?;
    if ops.len() > MAX_OPS {
        let count = ops.len();
        return Err(too_large(format!(
            "Transaction contains too many operations ({count} > {MAX_OPS})"
        )));
    }
    for kv in ops.iter().filter_map(|op| op.kv.as_ref()) {
        check_key(&kv.key)?;
    }
    let meta = meta(&ops);
    if meta != Meta::None {
        // Good ones change nothing (§9.15).
        ReadParams::parse(&query, &headers, &api.config.node_name)?;
    }
    // ruling: M5-Q71: waited for with nothing but the request in hand, as long as a call waits for a
    // leader. Nothing is proposed then. The semaphore is never closed.
    let place = if ops.iter().any(reads) {
        let hold = api.config.performance.rpc_hold_timeout;
        let place = timeout(hold, READING.acquire()).await;
        place.map_err(|_| no_room())?.ok()
    } else {
        None
    };
    let request = Request::TxnApply(Box::new(TxnRequest {
        datacenter: dc(&query),
        ops: Some(ops.into_iter().map(Into::into).collect()),
        token: token(&query, &headers),
    }));
    // As `Api::ask`, but for the answer without room.
    let (reply, place) = if place.is_some() {
        // A transaction goes on when its client goes, so its place does too: else clients that come
        // and go would have any number of them at once.
        let server = api.server.clone();
        let call = async move { (server.call(request, conn.client()).await, place) };
        // unsu text; the task does not panic, but it is cancelled with the runtime.
        let stopped = |_| refused("unsu: the server stopped during the transaction".to_owned());
        tokio::spawn(call).await.map_err(stopped)?
    } else {
        (api.server.call(request, conn.client()).await, place)
    };
    let reply = reply.map_err(refused)?;
    let mut charge = match Charge::new(reply.len()) {
        Ok(charge) => charge,
        // ruling: M5-Q68; without a wait, which would hold the reply outside the budget.
        Err(_) if meta == Meta::None && !reply.is_failed_txn() => return Err(applied()),
        Err(refusal) => return Err(refusal),
    };
    charge.place = place;
    charge.permit = reply.permit().await;
    let reply: TxnResponse = reply.decode(&charge.permit).map_err(refused)?;
    let is_failed = reply.errors.as_ref().is_some_and(|e| !e.is_empty());
    let mut res = if meta == Meta::None {
        json(reply, charge)
    } else {
        let known_leader = meta == Meta::Read;
        let reply = TxnReadResponse {
            results: reply.results,
            errors: reply.errors,
            // Never another one (§9.15).
            index: known_leader.into(),
            known_leader,
            ..TxnReadResponse::default()
        };
        let mut res = json(reply, charge);
        let known = if known_leader { "true" } else { "false" };
        for (name, value) in [
            ("x-consul-knownleader", known),
            ("x-consul-lastcontact", "0"),
        ] {
            let name = HeaderName::from_static(name);
            res.headers_mut()
                .insert(name, HeaderValue::from_static(value));
        }
        res
    };
    if is_failed {
        *res.status_mut() = StatusCode::CONFLICT;
        let kind = HeaderValue::from_static("application/json; charset=utf-8");
        res.headers_mut().insert(header::CONTENT_TYPE, kind);
    } else if meta == Meta::None {
        res.extensions_mut().insert(Applied);
    }
    Ok(res)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::body::Body;
    use axum::extract::Request;
    use serde_json::{Value, json};
    use tower::ServiceExt as _;
    use unsu_server::Permit;

    use super::*;
    use crate::support::{Cluster, Opts, config, sim, wait_until};
    use crate::{ConnInfo, router};

    const SECOND: Duration = Duration::from_secs(1);

    /// Runs `test` with a request to a server that has the key `big` of 100 KiB, and the node `n` with
    /// the service `s`.
    fn on_server<T: Future<Output = ()>>(
        test: impl FnOnce(Box<dyn Fn(&str, &str, &Value) -> Request>, Router) -> T + 'static,
    ) {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let app = router(Api::new(
                c.server(1).unwrap(),
                config(&c.dir(1), "", ""),
                unsu_server::Gossip::default(),
            ));
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            let request = move |method: &str, path: &str, body: &Value| {
                let request = Request::builder().method(method).uri(path).extension(conn);
                let body = Body::from(body.to_string());
                request.header("host", "localhost").body(body).unwrap()
            };
            let node =
                json!({ "Node": "n", "Address": "192.0.2.1", "Service": { "Service": "s" } });
            for (path, body) in [
                ("/v1/kv/big", json!("x".repeat(100 << 10))),
                ("/v1/catalog/register", node),
            ] {
                let res = app.clone().oneshot(request("PUT", path, &body)).await;
                assert_eq!(res.unwrap().status(), StatusCode::OK, "{path}");
            }
            test(Box::new(request), app).await;
            Ok(())
        });
        sim.run().unwrap();
    }

    fn kv(verb: &str, key: &str) -> Value {
        json!({ "KV": { "Verb": verb, "Key": key } })
    }

    // req: ARC-6, SEC-003, TXN-001
    #[test]
    fn a_transaction_that_reads_waits_for_a_place() {
        on_server(async |request, app| {
            let txn = async |ops: Value| {
                let res = app.clone().oneshot(request("PUT", "/v1/txn", &ops));
                res.await.unwrap().status()
            };
            let check = |verb: &str, service: &str| {
                json!({ "Check": { "Verb": verb,
                    "Check": { "Node": "n", "CheckID": "c", "ServiceID": service } } })
            };
            let node = |verb: &str| json!({ "Node": { "Verb": verb, "Node": { "Node": "n" } } });
            let service = |verb: &str| {
                json!({ "Service": { "Verb": verb, "Node": "n",
                    "Service": { "ID": "s", "Service": "s" } } })
            };
            assert_eq!(txn(json!([check("set", "")])).await, StatusCode::OK);
            let held = READING.acquire_many(8).await.unwrap();
            for op in [
                kv("get", "big"),
                kv("get-tree", "b"),
                kv("get-or-empty", "none"),
                node("get"),
                service("get"),
                check("get", ""),
                // Its answer has the tags of the service.
                check("set", "s"),
            ] {
                let ops = json!([kv("set", "a"), op]);
                assert!(timeout(SECOND, txn(ops)).await.is_err(), "{op}");
            }
            // Not even begun.
            let a = app.clone().oneshot(request("GET", "/v1/kv/a", &json!(0)));
            assert_eq!(a.await.unwrap().status(), StatusCode::NOT_FOUND);
            for op in [
                kv("set", "b"),
                kv("lock", "b"),
                kv("check-not-exists", "a"),
                node("cas"),
                service("set"),
                check("set", ""),
                check("delete", "s"),
            ] {
                let status = timeout(SECOND, txn(json!([op]))).await;
                assert!(status.is_ok(), "{op}");
            }
            let read = app.clone().oneshot(request("GET", "/v1/kv/big", &json!(0)));
            assert_eq!(read.await.unwrap().status(), StatusCode::OK);

            let waits = txn(json!([kv("get", "big")]));
            tokio::pin!(waits);
            assert!(timeout(SECOND, &mut waits).await.is_err());
            drop(held);
            assert_eq!(timeout(SECOND, waits).await, Ok(StatusCode::OK));
            // Those whose clients went while they waited hold none.
            assert_eq!(READING.available_permits(), 8);
        });
    }

    // req: ARC-6, SEC-003, TXN-001
    #[test]
    fn the_wait_for_a_place_ends() {
        on_server(async |request, app| {
            // ruling: M5-Q71
            let held = READING.acquire_many(8).await.unwrap();
            let start = tokio::time::Instant::now();
            let ops = json!([kv("set", "a"), kv("get", "big")]);
            let res = app.clone().oneshot(request("PUT", "/v1/txn", &ops));
            let res = timeout(8 * SECOND, res).await.unwrap().unwrap();
            assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(start.elapsed() >= 7 * SECOND, "{:?}", start.elapsed());
            drop(held);
            assert_eq!(READING.available_permits(), 8);
            // Not proposed.
            tokio::time::sleep(SECOND).await;
            let a = app.oneshot(request("GET", "/v1/kv/a", &json!(0)));
            assert_eq!(a.await.unwrap().status(), StatusCode::NOT_FOUND);
        });
    }

    // req: ARC-6, SEC-003, TXN-001
    #[test]
    fn a_place_is_kept_until_the_answer_is_made() {
        on_server(async |request, app| {
            let get = json!([kv("set", "a"), kv("get", "big")]);
            let txn = |query: &str| {
                let request = request("PUT", &format!("/v1/txn{query}"), &get);
                app.clone().oneshot(request)
            };
            let free = || READING.available_permits();
            let mut permits = Vec::new();
            for _ in 0..4 {
                permits.push(Permit::acquire(true).await);
            }
            // It has run, and its reply waits to be encoded.
            let made = txn("?pretty");
            tokio::pin!(made);
            assert!(timeout(SECOND, &mut made).await.is_err());
            assert_eq!(free(), 7);
            // Encoded; now it waits to be made JSON.
            let next = tokio::spawn(Permit::acquire(true));
            tokio::time::sleep(SECOND).await;
            permits.pop();
            permits.push(next.await.unwrap());
            assert!(timeout(SECOND, &mut made).await.is_err());
            assert_eq!(free(), 7);
            permits.pop();
            // Made, and nobody has read it yet.
            let made = made.await.unwrap();
            assert_eq!((made.status(), free()), (StatusCode::OK, 8));

            // The client goes, the transaction does not.
            permits.push(Permit::acquire(true).await);
            assert!(timeout(SECOND, txn("")).await.is_err());
            assert_eq!(free(), 7);
            drop(permits);
            wait_until("the place to be free", || free() == 8)
                .await
                .unwrap();
        });
    }
}
