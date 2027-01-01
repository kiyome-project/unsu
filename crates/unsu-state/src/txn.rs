//! Transactions (TXN-001; `http-api.md` §4.7, §9.21, `rpc.md` §5.1): a list of KV,
//! node, service, check and session ops applied in order through the writes
//! of the other modules.

use kiyome_codec::Budget;
use serde::Serialize;
use serde::de::IgnoredAny;
use unsu_structs::go::quote;
use unsu_structs::{
    DirEntry, KVSRequest, SessionRequest, TxnCheckOp, TxnError, TxnErrors, TxnKVOp, TxnNodeOp,
    TxnOp, TxnRequest, TxnResult, TxnResults, TxnServiceOp,
};

use crate::catalog::{Indexed, check_node_id, service_id, service_is_named};
use crate::data::{Data, Store, Write};
use crate::error::StateError;
use crate::kv::under;

/// The most bytes that the results of one transaction take, and the most that its errors take, as
/// [`Answer`] counts them. Replicated semantics: servers that count differently answer
/// the same entry differently. A new field in a struct that is counted, or a change of its encoding,
/// moves the limit and needs a migration plan, as a log-format change does (M4c-Q11).
// ruling: M5-Q64
pub(crate) const TXN_ANSWER_MAX: usize = 32 << 20;

/// What an entry of an answer counts besides what it holds.
const ENTRY: usize = 256;

/// `Err` is the text of a refusal.
type Done = Result<(), String>;

/// The bytes that are left of [`TXN_ANSWER_MAX`].
struct Room(usize);

impl Room {
    /// Takes `size`, which is not 0. Once something did not fit, nothing does.
    fn take(&mut self, size: usize) -> Done {
        let left = self.0.checked_sub(size);
        self.0 = left.unwrap_or(0);
        left.map(drop)
            .ok_or_else(|| StateError::TxnAnswerTooLarge.to_string())
    }
}

/// The results of a transaction so far. An entry of a key counts its texts and its value, every
/// other object its [`size`].
struct Answer {
    room: Room,
    /// `None` when nobody reads them.
    results: Option<Vec<TxnResult>>,
}

impl Answer {
    /// Adds a copy of `object`, which `result` makes a result of, if it fits.
    fn push<T: Clone + Serialize>(
        &mut self,
        object: &T,
        result: impl FnOnce(Box<T>) -> TxnResult,
    ) -> Done {
        // One that comes after the refusal is not counted, which would encode it for nothing.
        let size = if self.room.0 == 0 { 1 } else { size(object) };
        self.room.take(size)?;
        if let Some(results) = &mut self.results {
            results.push(result(Box::new(object.clone())));
        }
        Ok(())
    }

    /// Adds a copy of the entry `e`, if it fits.
    fn push_kv(&mut self, e: &DirEntry, with_value: bool) -> Done {
        let value = e.value.as_ref().filter(|_| with_value);
        let size = [e.key.len(), e.session.len(), value.map_or(0, |v| v.0.len())]
            .into_iter()
            .fold(ENTRY, usize::saturating_add);
        self.room.take(size)?;
        if let Some(results) = &mut self.results {
            let entry = DirEntry {
                key: e.key.clone(),
                session: e.session.clone(),
                value: value.cloned(),
                ..*e
            };
            results.push(TxnResult {
                kv: Some(Box::new(entry)),
                ..TxnResult::default()
            });
        }
        Ok(())
    }
}

/// What a copy of `object` counts: the bytes it has between servers, and 64 for each of its fields
/// and elements, which can have one byte there and a whole `String` in memory.
fn size(object: &impl Serialize) -> usize {
    let counted = || {
        let bytes = kiyome_codec::to_vec(object).ok()?;
        let mut units = Budget::new(u64::MAX);
        kiyome_codec::from_slice_partial_budget::<IgnoredAny>(&bytes, &mut units).ok()?;
        let units = usize::try_from(u64::MAX - units.remaining()).ok()?;
        units.checked_mul(64)?.checked_add(bytes.len())
    };
    // What does not encode could not be answered.
    counted().unwrap_or(usize::MAX).saturating_add(ENTRY)
}

/// Whether `verb` can run on the node, service or check `name` (`http-api.md` §9.21, "Verbs"), of
/// which `sent` was sent and `stored` is there.
// ruling: a `PeerName` is refused for every verb; only `set` is recorded. unsu has no objects of
// peers, so a `get` would show another one.
fn admit<T: Indexed>(
    kind: &str,
    verb: &str,
    name: &str,
    peer: &str,
    sent: &T,
    stored: Option<&T>,
) -> Done {
    let index = sent.indexes().1;
    let stored = stored.map(|o| o.indexes().1);
    if !peer.is_empty() {
        return Err("modifying peer-imported catalog objects is not supported".to_owned());
    }
    match verb {
        "get" if stored.is_none() => Err(format!("{name} doesn't exist")),
        "cas" if stored.unwrap_or(0) != index => {
            Err(format!("failed to set {name}, index is stale"))
        }
        "delete-cas" if stored != Some(index) => {
            Err(format!("failed to delete {name}, index is stale"))
        }
        "get" | "set" | "cas" | "delete" | "delete-cas" => Ok(()),
        _ => Err(format!("unknown {kind} operation: {verb}")),
    }
}

/// Runs a transaction that only reads (`rpc.md` §9.22), without a Raft entry, on a copy of `data`,
/// which goes with whatever was written to it.
///
/// # Errors
/// As [`Write::txn`].
pub fn read_txn(data: &Data, req: &TxnRequest) -> Result<TxnResults, TxnErrors> {
    let mut store = Store::new();
    let mut write = Write::of(store.next_txn());
    write.data_mut().clone_from(data);
    write.txn(req)
}

impl Write<'_> {
    /// Applies a `Txn.Apply` (`rpc.md` §5.1, `http-api.md` §4.7, §9.21): each op in
    /// order, all at this write's index. The results are in op order:
    ///
    /// - KV `set`, `cas`, `lock` and `unlock` answer the entry as it is after them with `Value`
    ///   nil, `get`, `get-or-empty` and `get-tree` with their values, `check-index` and
    ///   `check-session` the entry without its value; deletes and `check-not-exists` answer
    ///   nothing.
    /// - Node, service and check `set` and `cas` answer the stored object, `get` the
    ///   object; `delete` and `delete-cas` nothing. Session `set` creates and `delete`
    ///   destroys, with no result.
    ///
    /// Every op runs and every failure is collected with its `OpIndex`
    /// (the `rollback` recording lists two). On any error the caller must
    /// drop the `Write`: nothing is applied and no index or watch moves.
    ///
    /// The results take at most 32 MiB, and so do the errors. An operation whose result does not
    /// fit any more fails, before the result is copied; an error that does not fit has the text of
    /// that failure (ruling M5-Q64). A write that is [`unanswered`](Self::set_unanswered) decides
    /// alike.
    ///
    /// The limit of 128 ops (`http-api.md` §4.7), the request size limit, the defaults of
    /// absent fields (ruling M5-Q53) and a
    /// `lock` verb's lock-delay check ([`Data::kv_lock_delayed`], before the
    /// proposal) belong to the HTTP layer and the leader.
    ///
    /// # Errors
    /// The `TxnError`s, in op order.
    // ruling: without a `ServiceName`, a check's `ServiceID` must name a service that existed before
    // the transaction (`check-needs-committed-service` recording); with one, be it a wrong one, a
    // service set earlier in the transaction counts (`http-api.md` §9.21). Either way the service must
    // exist when the check is written, and the check takes its name and tags then. Every other validation (a service's
    // node, a lock's session) and every read sees the transaction's earlier writes — the recording
    // shows a node set followed by its service and a `get` after a `set`.
    // ruling: intention ops are not Phase 1 and fail; session ops are not reachable over HTTP
    // (`rpc.md` lists them for `Txn.Apply`): `set` is a create and `delete` a destroy, `get` fails
    // with unsu's own text.
    // ruling: M4d-Q111: the service and check verbs fold IDs as `register` and `deregister` do.
    pub fn txn(&mut self, req: &TxnRequest) -> Result<TxnResults, TxnErrors> {
        let before = self.data().clone();
        let mut answer = Answer {
            room: Room(TXN_ANSWER_MAX),
            results: (!self.unanswered).then(Vec::new),
        };
        let mut errors = Vec::new();
        let mut room = Room(TXN_ANSWER_MAX);
        for (i, op) in req.ops.iter().flatten().enumerate() {
            if let Err(mut what) = self.txn_op(&before, op, &mut answer) {
                // `format!` can leave as much again.
                what.shrink_to_fit();
                let fits = room.take(what.len().saturating_add(ENTRY));
                let what = fits.err().unwrap_or(what);
                errors.push(TxnError {
                    op_index: i64::try_from(i).unwrap_or(i64::MAX),
                    what: if self.unanswered { String::new() } else { what },
                });
            }
        }
        if errors.is_empty() {
            Ok(answer.results)
        } else {
            Err(Some(errors))
        }
    }

    /// Runs the first operation that `op` has; without one it does nothing (`http-api.md` §9.15,
    /// §9.21).
    fn txn_op(&mut self, before: &Data, op: &TxnOp, answer: &mut Answer) -> Done {
        if let Some(op) = &op.kv {
            return self.txn_kv(op, answer);
        }
        if let Some(op) = &op.node {
            return self.txn_node(op, answer);
        }
        if let Some(op) = &op.service {
            return self.txn_service(op, answer);
        }
        if let Some(op) = &op.check {
            return self.txn_check(before, op, answer);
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
                .map(drop)
                .map_err(|e| e.to_string());
        }
        if op.intention.is_some() {
            return Err("intention operations are not supported".to_owned());
        }
        Ok(())
    }

    fn txn_kv(&mut self, op: &TxnKVOp, answer: &mut Answer) -> Done {
        let e = &op.dir_ent;
        let key = || quote(&e.key);
        let found = self.data().kvs.get(&e.key).cloned();
        match (op.verb.as_str(), found) {
            ("get" | "get-or-empty", Some(f)) => {
                answer.push_kv(&f, true)?;
            }
            ("get", None) => return Err(format!("key {} doesn't exist", key())),
            ("get-or-empty", None) => {
                let empty = DirEntry {
                    key: e.key.clone(),
                    flags: e.flags,
                    session: e.session.clone(),
                    ..DirEntry::default()
                };
                answer.push_kv(&empty, false)?;
            }
            ("get-tree", _) => {
                let tree = under(&self.data().kvs, &e.key);
                for (_, f) in tree {
                    answer.push_kv(f, true)?;
                }
            }
            ("check-session", Some(f)) if f.session == e.session => {
                answer.push_kv(&f, false)?;
            }
            ("check-session", Some(f)) => {
                return Err(format!(
                    "failed session check for key {}, current session {} != {}",
                    key(),
                    quote(&f.session),
                    quote(&e.session)
                ));
            }
            ("check-index", Some(f)) if f.modify_index == e.modify_index => {
                answer.push_kv(&f, false)?;
            }
            ("check-index", Some(f)) => {
                return Err(format!(
                    "failed index check for key {}, current modify index {} != {}",
                    key(),
                    f.modify_index,
                    e.modify_index
                ));
            }
            (verb @ ("check-session" | "check-index"), None) => {
                let what = verb.trim_start_matches("check-");
                return Err(format!(
                    "failed to check {what}, key {} doesn't exist",
                    key()
                ));
            }
            ("check-not-exists", Some(_)) => return Err(format!("key {} exists", key())),
            ("check-not-exists", None) => {}
            (verb, _) => {
                let req = KVSRequest {
                    op: op.verb.clone(),
                    dir_ent: e.clone(),
                    ..KVSRequest::default()
                };
                if !self.kvs_apply(&req).map_err(|e| e.to_string())? {
                    let (what, why) = match verb {
                        "cas" => ("set", "index is stale"),
                        "delete-cas" => ("delete", "index is stale"),
                        "lock" => ("lock", "lock is already held"),
                        _ => ("unlock", "lock isn't held, or is held by another session"),
                    };
                    return Err(format!("failed to {what} key {}, {why}", key()));
                }
                // Gone after a delete.
                if let Some(after) = self.data().kvs.get(&e.key) {
                    answer.push_kv(after, false)?;
                }
            }
        }
        Ok(())
    }

    fn txn_node(&mut self, op: &TxnNodeOp, answer: &mut Answer) -> Done {
        let (node, verb) = (&op.node, op.verb.as_str());
        let name = format!("node {}", quote(&node.node));
        let stored = self.data().node(&node.node).cloned();
        admit(
            "node",
            verb,
            &name,
            &node.peer_name,
            node,
            stored.as_deref(),
        )?;
        match verb {
            "set" | "cas" => check_node_id(&node.id)
                .and_then(|()| self.ensure_node(node.clone()))
                .map_err(|e| e.to_string())?,
            "delete" if node.node.is_empty() => return Err(StateError::MissingNode.to_string()),
            "delete" | "delete-cas" => self.delete_node(&node.node),
            _ => {}
        }
        let Some(node) = self.data().node(&node.node) else {
            return Ok(());
        };
        answer.push(&**node, |node| TxnResult {
            node: Some(node),
            ..TxnResult::default()
        })
    }

    fn txn_service(&mut self, op: &TxnServiceOp, answer: &mut Answer) -> Done {
        let (node, service, verb) = (&op.node, &op.service, op.verb.as_str());
        // http-api.md §9.21: only a `get` needs the `ID`.
        let id = if verb == "get" {
            service.id.as_str()
        } else {
            service_id(service)
        };
        let name = format!("service {} on node {}", quote(id), quote(node));
        let stored = self.data().node_service(node, id).cloned();
        let peer = &service.peer_name;
        admit("service", verb, &name, peer, service, stored.as_deref())?;
        match verb {
            "set" | "cas" => self
                .ensure_service(node, service.clone())
                .map_err(|e| e.to_string())?,
            "delete" | "delete-cas" => {
                service_is_named(service).map_err(|e| e.to_string())?;
                self.delete_service(node, id);
            }
            _ => {}
        }
        let Some(service) = self.data().node_service(node, id) else {
            return Ok(());
        };
        answer.push(&**service, |service| TxnResult {
            service: Some(service),
            ..TxnResult::default()
        })
    }

    fn txn_check(&mut self, before: &Data, op: &TxnCheckOp, answer: &mut Answer) -> Done {
        let (check, verb) = (&op.check, op.verb.as_str());
        let (node, id) = (&check.node, &check.check_id);
        let lacks = node.is_empty() || id.is_empty();
        if lacks && verb == "get" {
            return Err(StateError::UnnamedCheck.to_string());
        }
        let name = format!("check {} on node {}", quote(id), quote(node));
        let stored = self.data().node_check(node, id).cloned();
        admit(
            "check",
            verb,
            &name,
            &check.peer_name,
            check,
            stored.as_deref(),
        )?;
        match verb {
            "set" | "cas" if lacks => {
                return Err(format!("check lookup failed: {}", StateError::UnnamedCheck));
            }
            "set" | "cas" => {
                let sid = &check.service_id;
                let named = !check.service_name.is_empty();
                if !sid.is_empty() && !named && before.service_of_check(node, sid).is_none() {
                    return Err(StateError::UnknownServiceForCheck {
                        service: sid.clone(),
                        check: id.clone(),
                    }
                    .to_string());
                }
                self.ensure_check(check.clone()).map_err(|e| match e {
                    StateError::UnknownServiceForCheck { .. } if named => {
                        StateError::MissingServiceRegistration.to_string()
                    }
                    e => e.to_string(),
                })?;
            }
            "delete" | "delete-cas" => self.delete_check(node, id),
            _ => {}
        }
        let Some(check) = self.data().node_check(node, id) else {
            return Ok(());
        };
        answer.push(&**check, |check| TxnResult {
            check: Some(check),
            ..TxnResult::default()
        })
    }
}
