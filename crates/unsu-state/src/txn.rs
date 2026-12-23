//! Transactions (TXN-001; `http-api.md` §4.7, `rpc.md` §5.1): a list of KV,
//! node, service, check and session ops applied in order through the writes
//! of the other modules.

use std::sync::Arc;

use unsu_structs::{
    DirEntry, HealthCheck, KVSRequest, Node, NodeService, SessionRequest, TxnError, TxnErrors,
    TxnKVOp, TxnOp, TxnRequest, TxnResult, TxnResults,
};

use crate::catalog::key;
use crate::data::{Data, Write};
use crate::error::StateError;
use crate::kv::under;

type OpResult = Result<Vec<TxnResult>, String>;

fn kv_result(e: &DirEntry, with_value: bool) -> TxnResult {
    let mut e = e.clone();
    if !with_value {
        e.value = None;
    }
    TxnResult {
        kv: Some(Box::new(e)),
        ..TxnResult::default()
    }
}

fn kv_read(data: &Data, op: &TxnKVOp) -> Option<OpResult> {
    let e = &op.dir_ent;
    let k = &e.key;
    let found = data.kvs.get(k);
    let missing = || Err(format!("key {} doesn't exist", unsu_structs::go::quote(k)));
    Some(match op.verb.as_str() {
        "get" => found.map_or_else(missing, |f| Ok(vec![kv_result(f, true)])),
        // ruling: a tree without entries is an empty answer, not an error — only `get` of a missing
        // key is recorded to fail (`key "t/none" doesn't exist`).
        "get-tree" => Ok(under(&data.kvs, k)
            .map(|(_, f)| kv_result(f, true))
            .collect()),
        // ruling: check-index on a missing key fails with the missing-key text — no text is recorded.
        "check-index" => found.map_or_else(missing, |f| {
            if f.modify_index == e.modify_index {
                Ok(vec![kv_result(f, false)])
            } else {
                Err(format!(
                    "failed index check for key {}, current modify index {} != {}",
                    unsu_structs::go::quote(k),
                    f.modify_index,
                    e.modify_index
                ))
            }
        }),
        "check-not-exists" => match found {
            Some(_) => Err(format!("key {} exists", unsu_structs::go::quote(k))),
            None => Ok(vec![]),
        },
        _ => return None,
    })
}

impl Write<'_> {
    /// Applies a `Txn.Apply` (`rpc.md` §5.1, `http-api.md` §4.7): each op in
    /// order, all at this write's index. The results are in op order:
    ///
    /// - KV `set`, `cas`, `lock` and `unlock` answer the entry with `Value`
    ///   nil, `get` and `get-tree` with their values, `check-index` the entry
    ///   without its value; deletes and `check-not-exists` answer nothing.
    /// - Node, service and check `set` answer the stored object, `get` the
    ///   object; `delete` nothing. Session `set` creates and `delete`
    ///   destroys, with no result.
    ///
    /// Every op runs and every failure is collected with its `OpIndex`
    /// (the `rollback` recording lists two). On any error the caller must
    /// drop the `Write`: nothing is applied and no index or watch moves.
    ///
    /// The limit of 128 ops (`http-api.md` §4.7), the request size limit and a
    /// `lock` verb's lock-delay check ([`Data::kv_lock_delayed`], before the
    /// proposal) belong to the HTTP layer and the leader (M4).
    ///
    /// # Errors
    /// The `TxnError`s, in op order.
    // ruling: a check's `ServiceID` must name a service that existed before the transaction
    // (`check-needs-committed-service` recording; the service must also still exist when the check
    // is written, and the check takes its name and tags then). Every other validation (a service's
    // node, a lock's session) and every read sees the transaction's earlier writes — the recording
    // shows a node set followed by its service and a `get` after a `set`.
    // ruling: no text is recorded for a `get` of a missing node, service or check; unsu's is
    // `node "x" doesn't exist` and likewise.
    // ruling: a lock verb that finds the key held by another session, or an unlock by a session
    // that does not hold it, fails with unsu's own text (`lock of key ... failed`); none is recorded. An unlock answers the entry
    // as it was before it, still holding the session, as the `lock-unlock` recording shows.
    // ruling: the "unknown Session/Node/Service/Check operation" texts are unsu's own, modelled on
    // the recorded "unknown KV operation: <verb>" (`txn.json`); none of the others is recorded.
    // ruling: intention ops are not Phase 1 and fail; session ops are not reachable over HTTP
    // (`rpc.md` lists them for `Txn.Apply`): `set` is a create and `delete` a destroy, `get` fails.
    // ruling: M4d-Q111: the service and check verbs fold IDs as `register` and `deregister` do.
    pub fn txn(&mut self, req: &TxnRequest) -> Result<TxnResults, TxnErrors> {
        let before = self.data().clone();
        let mut results = Vec::new();
        let mut errors = Vec::new();
        for (i, op) in req.ops.iter().flatten().enumerate() {
            match self.txn_op(&before, op) {
                Ok(mut r) => results.append(&mut r),
                Err(what) => errors.push(TxnError {
                    op_index: i64::try_from(i).unwrap_or(i64::MAX),
                    what,
                }),
            }
        }
        if errors.is_empty() {
            Ok(Some(results))
        } else {
            Err(Some(errors))
        }
    }

    fn txn_op(&mut self, before: &Data, op: &TxnOp) -> OpResult {
        if let Some(op) = &op.kv {
            if let Some(r) = kv_read(self.data(), op) {
                return r;
            }
            return self.txn_kv(op);
        }
        if let Some(op) = &op.node {
            return self.txn_node(&op.node, &op.verb);
        }
        if let Some(op) = &op.service {
            return self.txn_service(&op.node, &op.service, &op.verb);
        }
        if let Some(op) = &op.check {
            return self.txn_check(before, &op.check, &op.verb);
        }
        if let Some(op) = &op.session {
            let name = match op.verb.as_str() {
                "set" => "create",
                "delete" => "destroy",
                v => return Err(format!("unknown Session operation: {v}")),
            };
            let req = SessionRequest {
                op: name.to_owned(),
                session: op.session.clone(),
                ..SessionRequest::default()
            };
            return self
                .session_apply(&req)
                .map(|_| vec![])
                .map_err(|e| e.to_string());
        }
        Err("intention operations are not supported".to_owned())
    }

    fn txn_kv(&mut self, op: &TxnKVOp) -> OpResult {
        let k = &op.dir_ent.key;
        let pre = self.data().kvs.get(k).cloned();
        let req = KVSRequest {
            op: op.verb.clone(),
            dir_ent: op.dir_ent.clone(),
            ..KVSRequest::default()
        };
        let quoted = unsu_structs::go::quote(k);
        let applied = self.kvs_apply(&req).map_err(|e| e.to_string())?;
        if !applied {
            return Err(match op.verb.as_str() {
                "cas" => format!("failed to set key {quoted}, index is stale"),
                "delete-cas" => format!("failed to delete key {quoted}, index is stale"),
                "lock" => format!(
                    "lock of key {quoted} failed: session {} cannot acquire it",
                    unsu_structs::go::quote(&op.dir_ent.session)
                ),
                _ => format!(
                    "unlock of key {quoted} failed: not held by session {}",
                    unsu_structs::go::quote(&op.dir_ent.session)
                ),
            });
        }
        let after = self.data().kvs.get(k).cloned();
        let shown = if op.verb == "unlock" { pre } else { after };
        Ok(match (op.verb.as_str(), shown) {
            ("set" | "cas" | "lock" | "unlock", Some(e)) => vec![kv_result(&e, false)],
            _ => vec![],
        })
    }

    fn txn_node(&mut self, node: &Node, verb: &str) -> OpResult {
        let found = |w: &Self| w.data().node(&node.node).cloned();
        let result = |n: Option<Arc<Node>>| {
            n.map(|n| TxnResult {
                node: Some(Box::new((*n).clone())),
                ..TxnResult::default()
            })
        };
        match verb {
            "set" => {
                self.ensure_node(node.clone()).map_err(|e| e.to_string())?;
                Ok(result(found(self)).into_iter().collect())
            }
            "get" => result(found(self)).map(|r| vec![r]).ok_or_else(|| {
                format!("node {} doesn't exist", unsu_structs::go::quote(&node.node))
            }),
            "delete" => {
                if node.node.is_empty() {
                    return Err(StateError::MissingNode.to_string());
                }
                self.delete_node(&node.node);
                Ok(vec![])
            }
            v => Err(format!("unknown Node operation: {v}")),
        }
    }

    fn txn_service(&mut self, node: &str, service: &NodeService, verb: &str) -> OpResult {
        let id = if service.id.is_empty() {
            &service.service
        } else {
            &service.id
        };
        let found = |w: &Self| w.data().services.get(&key(node, id)).cloned();
        let result = |s: Option<Arc<NodeService>>| {
            s.map(|s| TxnResult {
                service: Some(Box::new((*s).clone())),
                ..TxnResult::default()
            })
        };
        match verb {
            "set" => {
                self.ensure_service(node, service.clone())
                    .map_err(|e| e.to_string())?;
                Ok(result(found(self)).into_iter().collect())
            }
            "get" => result(found(self)).map(|r| vec![r]).ok_or_else(|| {
                format!(
                    "service {} on node {} doesn't exist",
                    unsu_structs::go::quote(id),
                    unsu_structs::go::quote(node)
                )
            }),
            "delete" => {
                if service.service.is_empty() {
                    return Err(StateError::MissingServiceName.to_string());
                }
                self.delete_service(node, id);
                Ok(vec![])
            }
            v => Err(format!("unknown Service operation: {v}")),
        }
    }

    fn txn_check(&mut self, before: &Data, check: &HealthCheck, verb: &str) -> OpResult {
        let k = key(&check.node, &check.check_id);
        let found = |w: &Self| w.data().checks.get(&k).cloned();
        let result = |c: Option<Arc<HealthCheck>>| {
            c.map(|c| TxnResult {
                check: Some(Box::new((*c).clone())),
                ..TxnResult::default()
            })
        };
        match verb {
            "set" => {
                if !check.service_id.is_empty()
                    && before
                        .service_of_check(&check.node, &check.service_id)
                        .is_none()
                {
                    return Err(StateError::UnknownServiceForCheck {
                        service: check.service_id.clone(),
                        check: check.check_id.clone(),
                    }
                    .to_string());
                }
                self.ensure_check(check.clone())
                    .map_err(|e| e.to_string())?;
                Ok(result(found(self)).into_iter().collect())
            }
            "get" => result(found(self)).map(|r| vec![r]).ok_or_else(|| {
                format!(
                    "check {} on node {} doesn't exist",
                    unsu_structs::go::quote(&check.check_id),
                    unsu_structs::go::quote(&check.node)
                )
            }),
            "delete" => {
                self.delete_check(&check.node, &check.check_id);
                Ok(vec![])
            }
            v => Err(format!("unknown Check operation: {v}")),
        }
    }
}
