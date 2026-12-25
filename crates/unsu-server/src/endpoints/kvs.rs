//! `KVS.Get`, `KVS.List`, `KVS.ListKeys` and `KVS.Apply` (`rpc.md` §5.1).

use std::sync::Arc;

use kiyome_rpc::{ErrorReply, Reply};
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{KvRead as _, Table, WatchKey};
use unsu_structs::{
    DirEntry, IndexedDirEntries, IndexedKeyList, KVSRequest, KeyListRequest, KeyRequest,
};

use super::{RAFT_APPLY_FAILED, Served, WithMeta as _, entry, failed, refused, unexpected};
use crate::Server;
use crate::offload::{LARGE, offload};

/// `None` for an empty list (ruling M4c-Q67).
fn non_empty<T>(list: Vec<T>) -> Option<Vec<T>> {
    (!list.is_empty()).then_some(list)
}

/// The entries of a reply: a blocked read holds the store's `Arc`s, not copies, until it
/// answers (final review I3).
fn owned(entries: Option<Vec<Arc<DirEntry>>>) -> Option<Vec<DirEntry>> {
    entries.map(|list| list.iter().map(|e| (**e).clone()).collect())
}

/// About what an entry takes in a reply beside its key and value: the names of its fields.
const ENTRY: usize = 80;

/// Whether these sizes make a [`LARGE`] reply; looks at no more than it needs.
fn are_large(mut sizes: impl Iterator<Item = usize>) -> bool {
    let room = sizes.try_fold(LARGE, usize::checked_sub);
    room.is_none()
}

impl Server {
    /// The entry at `Key`: `Entries` nil when missing.
    pub(super) async fn kvs_get(&self, r: &KeyRequest) -> Reply {
        let (entries, meta) = self
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
                let (entry, index) = s.kv_get(&r.key);
                // unsu-state watch.rs: the key when present, else the table.
                match entry {
                    Some(_) => set.key(&WatchKey::KvKey(r.key.clone())),
                    None => set.table(Table::Kvs),
                };
                (entry.map(|e| vec![e]), index)
            })
            .await;
        let reply = IndexedDirEntries {
            entries: owned(entries),
            ..IndexedDirEntries::default()
        };
        encode_reply(Method::KvsGet, &reply.with_meta(&meta))
    }

    /// The entries under `Key`, in key order.
    pub(super) async fn kvs_list(&self, r: &KeyRequest) -> Reply {
        let (entries, meta) = self
            .read(r.min_query_index, r.max_query_time, true, |s, set| {
                set.table(Table::Kvs);
                let (entries, index) = s.kv_list(&r.key);
                (non_empty(entries), index)
            })
            .await;
        let sizes = entries.iter().flatten().map(|e| {
            let value = e.value.as_ref().map_or(0, |v| v.0.len());
            e.key.len() + value + ENTRY
        });
        // The copies are as long work as their encoding.
        offload(are_large(sizes), move || {
            let reply = IndexedDirEntries {
                entries: owned(entries),
                ..IndexedDirEntries::default()
            };
            encode_reply(Method::KvsList, &reply.with_meta(&meta))
        })
        .await
    }

    /// The keys under `Prefix`, cut after `Seperator`.
    pub(super) async fn kvs_list_keys(&self, r: &KeyListRequest) -> Reply {
        let (keys, meta) = self
            .read(r.min_query_index, r.max_query_time, true, |s, set| {
                set.table(Table::Kvs);
                let (keys, index) = s.kv_keys(&r.prefix, &r.seperator);
                (non_empty(keys), index)
            })
            .await;
        let sizes = keys.iter().flatten().map(String::len);
        offload(are_large(sizes), move || {
            let reply = IndexedKeyList {
                keys,
                ..IndexedKeyList::default()
            };
            encode_reply(Method::KvsListKeys, &reply.with_meta(&meta))
        })
        .await
    }

    /// The state's bool for `cas`, `delete-cas`, `lock` and `unlock`, `false` for the rest
    /// (`rpc.md` §5.1; `unsu-state` `kvs_apply`). A `lock` of a key in its lock delay answers
    /// `false` without a proposal (`server.md` §6.3; ruling M4c-Q68).
    pub(super) async fn kvs_apply(&self, r: &KVSRequest) -> Served {
        let op = r.op.as_str();
        // ruling: M4c-Q74: refused bare, before the proposal (rpc.md §9.16 l).
        if !matches!(
            op,
            "set" | "cas" | "delete" | "delete-cas" | "delete-tree" | "lock" | "unlock"
        ) {
            return Err(ErrorReply::from(format!("unknown KV operation: {op}")).into());
        }
        let entry = entry(MessageType::Kvs, r)?;
        let committed = if op == "lock" {
            // ruling: M4c-Q63: checked on the latest state, at the entry's time.
            let key = r.dir_ent.key.as_str();
            let checked = self.propose_checked(entry, |s, now| {
                if s.kv_lock_delayed(key, now) {
                    Err(())
                } else {
                    Ok(())
                }
            });
            match checked.await.map_err(|e| refused(RAFT_APPLY_FAILED, e))? {
                Ok(committed) => committed,
                Err(()) => return Ok(encode_reply(Method::KvsApply, &false)?),
            }
        } else {
            let proposed = self.propose(entry).await;
            proposed.map_err(|e| refused(RAFT_APPLY_FAILED, e))?
        };
        let reply = match committed.applied {
            Applied::Bool(b) => {
                let passed = matches!(op, "cas" | "delete-cas" | "lock" | "unlock");
                encode_reply(Method::KvsApply, &(passed && b))
            }
            // rpc.md §9.12; ruling: M4c-Q65.
            Applied::Error(text) => Err(failed(RAFT_APPLY_FAILED, text)),
            other => Err(unexpected(&other)),
        };
        Ok(reply?)
    }
}
