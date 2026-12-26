//! `PUT /v1/txn` (http-api.md §4.7, §9.3, §9.6, §9.14, §9.15, §9.18, §9.21).

use axum::extract::State;
use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use axum::routing::put;
use axum::{Extension, Router};
use serde::Deserialize;
use serde::de::{Deserializer, IgnoredAny, Visitor};
use unsu_rpc::Request;
use unsu_server::RawReply;
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, TxnCheckOp, TxnKVOp, TxnNodeOp, TxnReadResponse, TxnRequest, TxnResponse,
    TxnServiceOp,
};

use super::kv::{ABSOLUTE, TRAVERSAL};
use super::{PUT, WriteArgs};
use crate::body::{Cap, bytes};
use crate::budget::Charge;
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

/// Whether a transaction takes `key`, which it does not clean (http-api.md §9.3).
fn check_key(key: &str) -> Result<(), Response> {
    let problem = if key.is_empty() {
        "empty key name is not allowed"
    } else if key.starts_with('/') {
        ABSOLUTE
    } else if key.split('/').any(|segment| segment == "..") {
        TRAVERSAL
    } else {
        return Ok(());
    };
    let problem = format!("Invalid key in transaction: {problem}");
    Err(text(StatusCode::BAD_REQUEST, problem))
}

/// Whether the transaction that `reply` answers was applied. Its results are passed over, not
/// decoded.
async fn is_applied(reply: RawReply) -> Result<bool, Response> {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Outcome {
        errors: Option<IgnoredAny>,
    }

    let permit = reply.permit().await;
    let outcome: Outcome = reply.decode(&permit).map_err(refused)?;
    Ok(outcome.errors.is_none())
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
    let request = Request::TxnApply(Box::new(TxnRequest {
        datacenter: dc(&query),
        ops: Some(ops.into_iter().map(Into::into).collect()),
        token: token(&query, &headers),
    }));
    // As `Api::ask`, but for the answer without room.
    let reply = api.server.call(request, conn.client()).await;
    let reply = reply.map_err(refused)?;
    let mut charge = match Charge::new(reply.len()) {
        Ok(charge) => charge,
        // ruling: M5-Q68
        Err(_) if meta == Meta::None && is_applied(reply).await? => return Err(applied()),
        Err(no_room) => return Err(no_room),
    };
    charge.permit = reply.permit().await;
    let reply: TxnResponse = reply.decode(&charge.permit).map_err(refused)?;
    let is_failed = reply.errors.is_some();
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
