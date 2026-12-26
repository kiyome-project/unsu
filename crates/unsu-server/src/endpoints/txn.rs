//! `Txn.Apply` (`rpc.md` §5.1, §9.12).

use std::iter;

use kiyome_rpc::ErrorReply;
use unsu_fsm::{Applied, MessageType};
use unsu_state::node_record;
use unsu_structs::go::quote;
use unsu_structs::{TxnError, TxnErrors, TxnOp, TxnRequest, TxnResponse};

use super::catalog::{check_names, check_node_fields, check_service, fill_check, fill_service};
use super::{Refusal, entry, refused, unexpected};
use crate::raft::MAX_ENTRY;
use crate::{REQUEST_TOO_LARGE, Server};

/// The most operations one transaction holds.
// ruling: M4c-Q76, amended by M4d-Q78: 2.1.1's limit over HTTP (http-api.md §4.7). Whether it
// holds over RPC is not recorded; here it is unsu's own bound, with the HTTP text.
const MAX_OPS: usize = 128;

/// The error of operation `i`.
fn error(i: usize, what: String) -> TxnError {
    TxnError {
        op_index: i64::try_from(i).unwrap_or(i64::MAX),
        what,
    }
}

/// The reply of a transaction that fails with `errors`.
fn failed(errors: TxnErrors) -> TxnResponse {
    TxnResponse {
        errors,
        results: None,
    }
}

impl Server {
    /// Fills in what a `set` or `cas` leaves out as a registration does (`http-api.md` §9.14,
    /// §9.21), or the text that refuses its names, its service or the fields of its node. A node
    /// keeps the `Datacenter` it is sent with.
    // ruling: M5-Q53, Q55
    fn fill_op(&self, op: &mut TxnOp) -> Result<(), String> {
        let writes = |verb: &str| matches!(verb, "set" | "cas");
        // Only the first object of an operation counts.
        if op.kv.is_some() {
            return Ok(());
        }
        if let Some(op) = &mut op.node {
            if writes(&op.verb) {
                check_names(&op.node.node, None, iter::empty())?;
                check_node_fields(&node_record(&op.node))?;
                if op.node.datacenter.is_empty() {
                    op.node.datacenter.clone_from(&self.0.config.datacenter);
                }
            }
        } else if let Some(op) = &mut op.service {
            if writes(&op.verb) {
                check_names(&op.node, Some(&op.service), iter::empty())?;
                fill_service(&mut op.service);
                check_service(&mut op.service)?;
            }
        } else if let Some(op) = &mut op.check
            && writes(&op.verb)
        {
            check_names(&op.check.node, None, iter::once(&op.check))?;
            fill_check(&mut op.check);
        }
        Ok(())
    }

    /// The Raft entry of `r` with its absent fields filled in, or the errors of the operations that
    /// the leader refuses. The others are not looked at then.
    ///
    /// # Errors
    /// Too many operations, or [`REQUEST_TOO_LARGE`].
    pub(crate) fn filled_txn(
        &self,
        r: &TxnRequest,
    ) -> Result<Result<Vec<u8>, TxnErrors>, ErrorReply> {
        let ops = r.ops.as_ref().map_or(0, Vec::len);
        // Before the clone.
        if ops > MAX_OPS {
            let text = format!("Transaction contains too many operations ({ops} > {MAX_OPS})");
            return Err(ErrorReply::from(text));
        }
        let mut r = r.clone();
        let mut errors = Vec::new();
        for (i, op) in r.ops.iter_mut().flatten().enumerate() {
            if let Err(what) = self.fill_op(op) {
                errors.push(error(i, what));
            }
        }
        if !errors.is_empty() {
            return Ok(Err(Some(errors)));
        }
        let entry = entry(MessageType::Txn, &r)?;
        if entry.len() > MAX_ENTRY {
            return Err(REQUEST_TOO_LARGE.to_owned().into());
        }
        Ok(Ok(entry))
    }

    /// Applies a transaction and answers its `TxnResponse`: state refusals are in `Errors`,
    /// not the RPC error (`rpc.md` §9.12; ruling M4c-Q65). So are the operations that
    /// [`filled_txn`](Self::filled_txn) refuses, before the proposal. `lock` verbs on keys in
    /// their lock delay fail it before the proposal too (`server.md` §6.3; ruling M4c-Q68).
    pub(super) async fn txn_apply(&self, r: &TxnRequest) -> Result<TxnResponse, Refusal> {
        let entry = match self.filled_txn(r)? {
            Ok(entry) => entry,
            Err(errors) => return Ok(failed(errors)),
        };
        let locks: Vec<(usize, &str)> = r
            .ops
            .iter()
            .flatten()
            .enumerate()
            .filter_map(|(i, op)| op.kv.as_ref().map(|kv| (i, kv)))
            .filter(|(_, kv)| kv.verb == "lock")
            .map(|(i, kv)| (i, kv.dir_ent.key.as_str()))
            .collect();
        let committed = if locks.is_empty() {
            self.propose(entry).await
        } else {
            let checked = self.propose_checked(entry, |s, now| {
                let delayed: Vec<TxnError> = locks
                    .iter()
                    .filter(|(_, key)| s.kv_lock_delayed(key, now))
                    .map(|(i, key)| {
                        // server.md §6.3 run TX.
                        let what = format!("failed to lock key {} due to lock delay", quote(key));
                        error(*i, what)
                    })
                    .collect();
                if delayed.is_empty() {
                    Ok(())
                } else {
                    Err(delayed)
                }
            });
            match checked.await {
                Ok(Ok(committed)) => Ok(committed),
                Ok(Err(errors)) => return Ok(failed(Some(errors))),
                Err(e) => Err(e),
            }
        };
        // ruling: M4c-Q65: a `ProposeError` is answered bare.
        match committed.map_err(|e| refused("", e))?.applied {
            Applied::Txn(txn) => Ok(txn),
            // ruling: M4d-Q100: refused whole by the size of the state.
            Applied::Error(text) => Err(ErrorReply::from(text).into()),
            other => Err(unexpected(&other).into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use unsu_rpc::Request;
    use unsu_state::KvRead as _;

    use super::*;
    use crate::offload::{LARGE, all_permits};
    use crate::support::{Cluster, Opts, sim, wait_until};

    // req: TXN-001, ARC-3
    #[test]
    fn an_applied_txn_answers_once_a_permit_is_free() {
        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let value = "dmFs".repeat(LARGE / 4);
            let kv = |verb: &str| {
                json!({ "KV": { "Verb": verb, "DirEnt": { "Key": "a", "Value": value } } })
            };
            let r: TxnRequest = serde_json::from_value(json!({ "Ops": [kv("set"), kv("get")] }))?;
            // ruling: M5-Q40
            let held = all_permits().await;
            let server = s.clone();
            let call = tokio::spawn(async move {
                let request = Request::TxnApply(Box::new(r));
                let client = "192.0.2.9:40000".parse().unwrap();
                server.call(request, client).await
            });
            let stored = || !s.reader().snapshot().kv_keys("", "").0.is_empty();
            wait_until("the transaction to apply", stored).await?;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            assert!(!call.is_finished());
            // Past the end of the write's time.
            tokio::time::sleep(s.0.config.performance.rpc_hold_timeout).await;
            drop(held);
            let reply = call.await?.map_err(|e| format!("applied, but: {e}"))?;
            let permit = reply.permit().await;
            let answer: TxnResponse = reply.decode(&permit)?;
            assert_eq!(answer.errors, None);
            let read = answer.results.unwrap().pop().unwrap().kv.unwrap();
            assert_eq!(read.value.unwrap().0.len(), LARGE / 4 * 3);
            Ok(())
        });
        sim.run().unwrap();
    }
}
