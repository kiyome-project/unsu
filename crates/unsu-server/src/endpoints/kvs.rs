//! `KVS.Get`, `KVS.List`, `KVS.ListKeys` and `KVS.Apply` (`rpc.md` §5.1).

use std::sync::Arc;

use kiyome_rpc::{ErrorReply, Reply};
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{KvRead as _, Table, WatchKey};
use unsu_structs::{
    DirEntry, IndexedDirEntries, IndexedKeyList, KVSRequest, KeyListRequest, KeyRequest,
};

use super::{
    Asked, ENTRY, RAFT_APPLY_FAILED, Room, Served, WithMeta as _, entry, failed, refused,
    sizes_are_large, unexpected,
};
use crate::Server;
use crate::offload::{Kind, LARGE, offload};

/// `None` for an empty list (ruling M4c-Q67).
fn non_empty<T>(list: Vec<T>) -> Option<Vec<T>> {
    (!list.is_empty()).then_some(list)
}

/// The entries of a reply: a blocked read holds the store's `Arc`s, not copies, until it
/// answers.
fn owned(entries: Option<Vec<Arc<DirEntry>>>) -> Option<Vec<DirEntry>> {
    entries.map(|list| list.iter().map(|e| (**e).clone()).collect())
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
        offload(sizes_are_large(sizes), move || {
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
        let prefix = &r.prefix;
        self.read_list(
            Asked {
                min_index: r.min_query_index,
                max_query_time: r.max_query_time,
                kind: Kind::Long,
            },
            |s, set| {
                set.table(Table::Kvs);
                // The answer has copies of the keys.
                let sizes = s.kv_under(prefix).map(|e| e.key.len() + ENTRY);
                (s.kv_index(prefix), sizes_are_large(sizes))
            },
            |s| Ok(non_empty(s.kv_keys(prefix, &r.seperator).0)),
            |keys| !Room::json(LARGE).takes(keys),
            |keys, meta| {
                let reply = IndexedKeyList {
                    keys,
                    ..IndexedKeyList::default()
                };
                encode_reply(Method::KvsListKeys, &reply.with_meta(meta))
            },
        )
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
