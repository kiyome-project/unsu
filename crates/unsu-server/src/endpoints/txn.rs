//! `Txn.Apply` (`rpc.md` §5.1, §9.12).

use kiyome_rpc::ErrorReply;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_structs::go::quote;
use unsu_structs::{TxnError, TxnRequest, TxnResponse};

use super::{Served, entry, refused, unexpected};
use crate::Server;

/// The most operations one transaction holds.
// ruling: M4c-Q76 (http-api.md §4.7: the public limit of 64 for HTTP; RPC unprobed).
const MAX_OPS: usize = 64;

impl Server {
    /// Applies a transaction and answers its `TxnResponse`: state refusals are in `Errors`,
    /// not the RPC error (`rpc.md` §9.12; ruling M4c-Q65). `lock` verbs on keys in their lock
    /// delay fail it before the proposal (`server.md` §6.3; ruling M4c-Q68).
    pub(super) async fn txn_apply(&self, r: &TxnRequest) -> Served {
        let ops = r.ops.as_deref().unwrap_or_default();
        if ops.len() > MAX_OPS {
            // ruling: M4c-Q76. unsu text
            return Err(ErrorReply::from(format!(
                "transaction has {} operations, the limit is {MAX_OPS}",
                ops.len()
            ))
            .into());
        }
        let entry = entry(MessageType::Txn, r)?;
        let locks: Vec<(usize, &str)> = ops
            .iter()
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
                    .map(|(i, key)| TxnError {
                        op_index: i64::try_from(*i).unwrap_or(i64::MAX),
                        // server.md §6.3 run TX.
                        what: format!("failed to lock key {} due to lock delay", quote(key)),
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
                Ok(Err(errors)) => {
                    let refused = TxnResponse {
                        errors: Some(errors),
                        results: None,
                    };
                    return Ok(encode_reply(Method::TxnApply, &refused)?);
                }
                Err(e) => Err(e),
            }
        };
        // ruling: M4c-Q65: a `ProposeError` is answered bare.
        let reply = match committed.map_err(|e| refused("", e))?.applied {
            Applied::Txn(txn) => encode_reply(Method::TxnApply, &txn),
            other => Err(unexpected(&other)),
        };
        Ok(reply?)
    }
}
