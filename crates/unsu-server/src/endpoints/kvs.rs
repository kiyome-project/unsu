//! `KVS.Get`, `KVS.List`, `KVS.ListKeys` and `KVS.Apply` (`rpc.md` §5.1).

use kiyome_rpc::Reply;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{KvRead as _, Table, WatchKey};
use unsu_structs::{IndexedDirEntries, IndexedKeyList, KVSRequest, KeyListRequest, KeyRequest};

use super::WithMeta as _;
use crate::Server;

/// `None` for an empty list (ruling M4c-Q67).
fn non_empty<T>(list: Vec<T>) -> Option<Vec<T>> {
    (!list.is_empty()).then_some(list)
}

impl Server {
    /// The entry at `Key`: `Entries` nil when missing.
    pub(super) async fn kvs_get(&self, r: &KeyRequest) -> Reply {
        let (entries, meta) = self
            .read(r.min_query_index, r.max_query_time, |s, set| {
                let (entry, index) = s.kv_get(&r.key);
                // unsu-state watch.rs: the key when present, else the table.
                match entry {
                    Some(_) => set.key(&WatchKey::KvKey(r.key.clone())),
                    None => set.table(Table::Kvs),
                };
                (entry.map(|e| vec![(*e).clone()]), index)
            })
            .await;
        let reply = IndexedDirEntries {
            entries,
            ..IndexedDirEntries::default()
        };
        encode_reply(Method::KvsGet, &reply.with_meta(&meta))
    }

    /// The entries under `Key`, in key order.
    pub(super) async fn kvs_list(&self, r: &KeyRequest) -> Reply {
        let (entries, meta) = self
            .read(r.min_query_index, r.max_query_time, |s, set| {
                set.table(Table::Kvs);
                let (entries, index) = s.kv_list(&r.key);
                (
                    non_empty(entries.iter().map(|e| (**e).clone()).collect()),
                    index,
                )
            })
            .await;
        let reply = IndexedDirEntries {
            entries,
            ..IndexedDirEntries::default()
        };
        encode_reply(Method::KvsList, &reply.with_meta(&meta))
    }

    /// The keys under `Prefix`, cut after `Seperator`.
    pub(super) async fn kvs_list_keys(&self, r: &KeyListRequest) -> Reply {
        let (keys, meta) = self
            .read(r.min_query_index, r.max_query_time, |s, set| {
                set.table(Table::Kvs);
                let (keys, index) = s.kv_keys(&r.prefix, &r.seperator);
                (non_empty(keys), index)
            })
            .await;
        let reply = IndexedKeyList {
            keys,
            ..IndexedKeyList::default()
        };
        encode_reply(Method::KvsListKeys, &reply.with_meta(&meta))
    }

    /// The state's bool for `cas`, `delete-cas`, `lock` and `unlock`, `false` for the rest
    /// (`rpc.md` §5.1; `unsu-state` `kvs_apply`).
    pub(super) async fn kvs_apply(&self, r: &KVSRequest) -> Reply {
        let applied = self.apply(MessageType::Kvs, r).await?;
        let passed = matches!(r.op.as_str(), "cas" | "delete-cas" | "lock" | "unlock");
        encode_reply(
            Method::KvsApply,
            &(passed && applied == Applied::Bool(true)),
        )
    }
}
