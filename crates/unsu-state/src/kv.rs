//! KV entries, tombstones and locks (KV-001, STS-4; `http-api.md` §3.4.2,
//! §4.5).

use std::sync::Arc;

use imbl::OrdMap;
use unsu_structs::{DirEntry, KVSRequest, TombstoneRequest};

use crate::catalog::stamp;
use crate::data::{Data, Write};
use crate::error::StateError;
use crate::table::Table;
use crate::watch::WatchKey;

/// The longest lock delay, in nanoseconds (`server.md` §6.3).
const MAX_LOCK_DELAY: u64 = 60_000_000_000;

/// The entries of `map` whose key starts with `prefix`, in key order.
pub(crate) fn under<'a, V: Clone>(
    map: &'a OrdMap<String, V>,
    prefix: &'a str,
) -> impl Iterator<Item = (&'a String, &'a V)> + 'a {
    map.range(prefix.to_owned()..)
        .take_while(move |(k, _)| k.starts_with(prefix))
}

/// KV reads with the index each reports (`http-api.md` §3.4.2). Implemented
/// for the state a [`Snapshot`](crate::Snapshot) derefs to; import the trait
/// to call it on one.
///
/// - A key reports its `ModifyIndex`; a missing key the `kvs` table's index
///   (a delete moves it, so a delete is observable).
/// - A prefix with entries reports the highest `ModifyIndex` of its entries
///   and its tombstones; a prefix without entries the `kvs` table's index.
// ruling: deleting any key of a prefix, not only its highest, moves the prefix's index to the
// delete's — its tombstone counts (§3.4.2: "the maximum over the prefix including tombstones");
// only the highest key's delete was observed, and a blocked prefix read must see the key go.
pub trait KvRead {
    /// The entry at `key` and the index its read reports.
    fn kv_get(&self, key: &str) -> (Option<Arc<DirEntry>>, u64);

    /// The entries under `prefix`, in key order, and the prefix's index.
    fn kv_list(&self, prefix: &str) -> (Vec<Arc<DirEntry>>, u64);

    /// The keys under `prefix`, in order, and the prefix's index. With a
    /// non-empty `separator` a key is cut after the first separator past the
    /// prefix, and each such directory is listed once (`app/sub/`).
    fn kv_keys(&self, prefix: &str, separator: &str) -> (Vec<String>, u64);

    /// The entries under `prefix`, in key order.
    fn kv_under<'a>(&'a self, prefix: &'a str) -> impl Iterator<Item = &'a Arc<DirEntry>>;

    /// The index of `prefix`.
    fn kv_index(&self, prefix: &str) -> u64;
}

impl KvRead for kiyome_state::State<Data, Table> {
    fn kv_get(&self, key: &str) -> (Option<Arc<DirEntry>>, u64) {
        match self.kvs.get(key) {
            Some(e) => (Some(Arc::clone(e)), e.modify_index),
            None => (None, self.table_index(Table::Kvs)),
        }
    }

    fn kv_list(&self, prefix: &str) -> (Vec<Arc<DirEntry>>, u64) {
        let entries = self.kv_under(prefix).cloned().collect();
        (entries, self.kv_index(prefix))
    }

    fn kv_keys(&self, prefix: &str, separator: &str) -> (Vec<String>, u64) {
        let mut keys: Vec<String> = Vec::new();
        for (k, _) in under(&self.kvs, prefix) {
            let dir = if separator.is_empty() {
                None
            } else {
                k.get(prefix.len()..)
                    // ruling: M5-Q40: `find` looks at the whole separator first.
                    .filter(|rest| rest.len() >= separator.len())
                    .and_then(|rest| rest.find(separator))
                    .and_then(|i| k.get(..prefix.len() + i + separator.len()))
            };
            let name = dir.unwrap_or(k);
            // A directory's keys are adjacent in key order.
            if keys.last().map(String::as_str) != Some(name) {
                keys.push(name.to_owned());
            }
        }
        (keys, self.kv_index(prefix))
    }

    fn kv_under<'a>(&'a self, prefix: &'a str) -> impl Iterator<Item = &'a Arc<DirEntry>> {
        under(&self.kvs, prefix).map(|(_, e)| e)
    }

    fn kv_index(&self, prefix: &str) -> u64 {
        match self.kv_under(prefix).map(|e| e.modify_index).max() {
            None => self.table_index(Table::Kvs),
            Some(live) => under(&self.tombstones, prefix)
                .map(|(_, t)| t.modify_index)
                .fold(live, u64::max),
        }
    }
}

impl Data {
    /// All KV entries, by key.
    pub fn kv_entries(&self) -> impl Iterator<Item = &Arc<DirEntry>> {
        self.kvs.values()
    }

    /// The KV tombstones, by key.
    pub fn tombstones(&self) -> impl Iterator<Item = &Arc<DirEntry>> {
        self.tombstones.values()
    }

    /// Stores `entry` under its key with its lock index, replacing the one
    /// there.
    pub(crate) fn put_kv(&mut self, entry: Arc<DirEntry>) {
        let key = entry.key.clone();
        if let Some(old) = self.kvs.get(&key) {
            self.kvs_by_session
                .remove(&(old.session.clone(), key.clone()));
        }
        if !entry.session.is_empty() {
            self.kvs_by_session
                .insert((entry.session.clone(), key.clone()));
        }
        self.kvs.insert(key, entry);
    }

    /// Whether an acquire of `key` at `now` (Unix nanoseconds) falls within
    /// a lock delay: the leader refuses it before proposing it (the HTTP
    /// answer is `false`).
    #[must_use]
    pub fn kv_lock_delayed(&self, key: &str, now: u64) -> bool {
        self.lock_delays.get(key).is_some_and(|until| now < *until)
    }
}

/// `req`'s value and flags with the given lock fields, for a write over `key`.
fn entry(req: &DirEntry, session: String, lock_index: u64) -> DirEntry {
    DirEntry {
        key: req.key.clone(),
        flags: req.flags,
        value: req.value.clone(),
        session,
        lock_index,
        ..DirEntry::default()
    }
}

impl Write<'_> {
    /// Applies a `KVS.Apply` (`http-api.md` §4.5, `rpc.md` §5.1) by `Op`:
    ///
    /// - `set` writes the value, the flags and the `LockIndex` it carries, 0
    ///   over HTTP, and keeps the key's lock (`http-api.md` §9.24);
    /// - `cas` does so only if `ModifyIndex` is the key's (0: the key is
    ///   absent);
    /// - `delete` removes the key and leaves a tombstone; `delete-cas` only
    ///   if `ModifyIndex` is the key's, and it is true for a missing key;
    ///   `delete-tree` removes every key under the prefix and leaves one
    ///   tombstone, keyed by the prefix (`snapshot.md` §8);
    /// - `lock` acquires the key for `Session` (`LockIndex` counts each new
    ///   holder); `unlock` releases it if `Session` holds it. Both write the
    ///   value and flags.
    ///
    /// False if a CAS fails, the key is locked by another session, or an
    /// unlock's session does not hold it; nothing is written then. A write
    /// that changes nothing moves no index.
    ///
    /// The bool is the state's answer. The RPC `KVS.Apply` reply is false for
    /// `set`, `delete` and `delete-tree` (`rpc.md` §5.1): the RPC layer passes
    /// this bool through only for `cas`, `delete-cas`, `lock` and `unlock`.
    ///
    /// # Errors
    /// [`StateError::MissingSession`] for a lock or unlock without a session,
    /// [`StateError::InvalidSession`] for a lock by a session that does not
    /// exist, [`StateError::UnknownOperation`] for another `Op`.
    // http-api.md §4.5, `w20`: deleting a missing key answers true and moves no index, so it writes
    // nothing, not even a tombstone.
    // ruling: a delete removes a locked key as well, and its lock with it — no recording deletes a
    // held key; the lock lives on the entry.
    pub fn kvs_apply(&mut self, req: &KVSRequest) -> Result<bool, StateError> {
        let e = &req.dir_ent;
        let old = self.data().kvs.get(&e.key).cloned();
        let current = old.as_ref().map_or(0, |o| o.modify_index);
        let (session, lock_index) = old
            .as_ref()
            .map_or((String::new(), 0), |o| (o.session.clone(), o.lock_index));
        match req.op.as_str() {
            "cas" if e.modify_index != current => return Ok(false),
            "delete-cas" if old.is_some() && e.modify_index != current => return Ok(false),
            "set" | "cas" => self.put_kv(entry(e, session, e.lock_index), old.as_deref()),
            "delete" | "delete-cas" => {
                if self.remove_kv(&e.key) {
                    self.tombstone(&e.key);
                }
            }
            "delete-tree" => {
                let keys: Vec<String> = under(&self.data().kvs, &e.key)
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in &keys {
                    self.remove_kv(k);
                }
                if !keys.is_empty() {
                    self.tombstone(&e.key);
                }
            }
            // rpc.md §9.16 l; http-api.md §9.10, §9.21: before the lookup.
            "lock" | "unlock" if e.session.is_empty() => return Err(StateError::MissingSession),
            "lock" => {
                if !self.data().sessions.contains_key(&e.session) {
                    return Err(StateError::InvalidSession(e.session.clone()));
                }
                if session == e.session {
                    self.put_kv(entry(e, session, lock_index), old.as_deref());
                } else if session.is_empty() {
                    // The leader checked the lock delay before proposing this.
                    self.data_mut().lock_delays.remove(&e.key);
                    let new = entry(e, e.session.clone(), lock_index.saturating_add(1));
                    self.put_kv(new, old.as_deref());
                } else {
                    return Ok(false);
                }
            }
            "unlock" => {
                if session != e.session {
                    return Ok(false);
                }
                self.put_kv(entry(e, String::new(), lock_index), old.as_deref());
            }
            op => {
                return Err(StateError::UnknownOperation {
                    kind: "KV",
                    op: op.to_owned(),
                });
            }
        }
        Ok(true)
    }

    /// Applies a tombstone reap: removes the tombstones whose `ModifyIndex`
    /// is at most `ReapIndex`. It moves the `tombstones` table only.
    // ruling: `Op` is not checked — reaping is the one tombstone operation the docs name.
    // ruling: after a reap a prefix with entries may report a lower index (its highest remaining
    // entry); the reap index is the leader's tombstone GC (M4), long after blocked readers saw the
    // delete, and §3.4.2 leaves the index after a reap open.
    pub fn tombstone_reap(&mut self, req: &TombstoneRequest) {
        let reaped: Vec<String> = self
            .data()
            .tombstones
            .iter()
            .filter(|(_, t)| t.modify_index <= req.reap_index)
            .map(|(k, _)| k.clone())
            .collect();
        if reaped.is_empty() {
            return;
        }
        for k in reaped {
            self.data_mut().tombstones.remove(&k);
        }
        self.touch(Table::Tombstones, &[]);
    }

    /// Drops the lock delays that are over at this write's time, once in this `Write`: those that
    /// it starts end later.
    // ruling: pruning by `now` is replica-local: `lock_delays` is outside `Data` equality and
    // snapshots, and reads compare `now < until` regardless.
    pub(crate) fn prune_lock_delays(&mut self) {
        if std::mem::replace(&mut self.pruned, true) {
            return;
        }
        let now = self.now();
        let delays = &mut self.data_mut().lock_delays;
        let over = delays.iter().filter(|(_, until)| **until <= now);
        let over: Vec<String> = over.map(|(k, _)| k.clone()).collect();
        for k in over {
            delays.remove(&k);
        }
    }

    /// Frees `held` from its invalidated session: deletes it (with a
    /// tombstone) if `delete`, else clears its `Session`. A non-zero `delay`
    /// (nanoseconds) starts its lock delay at this write's time.
    pub(crate) fn drop_lock(&mut self, held: &DirEntry, delete: bool, delay: u64) {
        if delete {
            self.remove_kv(&held.key);
            self.tombstone(&held.key);
        } else {
            let freed = DirEntry {
                session: String::new(),
                ..held.clone()
            };
            self.put_kv(freed, Some(held));
        }
        // `server.md` §6.3: the delay is min(LockDelay, 60 s).
        let delay = delay.min(MAX_LOCK_DELAY);
        if delay > 0 {
            let until = self.now().saturating_add(delay);
            self.data_mut().lock_delays.insert(held.key.clone(), until);
        }
    }

    /// Writes `new` over `old`, unless it changes nothing.
    fn put_kv(&mut self, mut new: DirEntry, old: Option<&DirEntry>) {
        if !stamp(&mut new, old, self.index()) {
            return;
        }
        let key = new.key.clone();
        self.data_mut().put_kv(Arc::new(new));
        self.touch(Table::Kvs, &[WatchKey::KvKey(key)]);
    }

    /// Removes the entry at `key`; false if there was none.
    fn remove_kv(&mut self, key: &str) -> bool {
        let data = self.data_mut();
        let Some(old) = data.kvs.remove(key) else {
            return false;
        };
        data.kvs_by_session
            .remove(&(old.session.clone(), key.to_owned()));
        self.touch(Table::Kvs, &[WatchKey::KvKey(key.to_owned())]);
        true
    }

    /// Leaves a tombstone at `key` with this write's index.
    fn tombstone(&mut self, key: &str) {
        let tomb = DirEntry {
            key: key.to_owned(),
            modify_index: self.index(),
            ..DirEntry::default()
        };
        self.data_mut()
            .tombstones
            .insert(key.to_owned(), Arc::new(tomb));
        self.touch(Table::Tombstones, &[]);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use unsu_structs::{DirEntry, Session};

    use crate::data::{Store, Write, write};

    // req: KV-001
    #[test]
    fn prune_lock_delays_keeps_only_running_delays() {
        let mut store = Store::new();
        let mut w = write(&mut store, 1).unwrap();
        w.set_now(100);
        for (k, d) in [("a", 50), ("b", 50), ("c", 100)] {
            let held = DirEntry {
                key: k.into(),
                ..DirEntry::default()
            };
            w.drop_lock(&held, false, d);
        }
        assert_eq!(w.data().lock_delays.len(), 3);
        // At 150 `a` and `b` are over (`until <= now`); `c` still runs.
        w.set_now(150);
        w.prune_lock_delays();
        let keys: Vec<_> = w.data().lock_delays.keys().cloned().collect();
        assert_eq!(keys, ["c"]);
        // Nothing more is over: the map stays as it is, however many it holds.
        let before = w.data().lock_delays.clone();
        w.pruned = false;
        w.prune_lock_delays();
        assert!(w.data().lock_delays.ptr_eq(&before));
    }

    // req: ARC-6, KV-001
    #[test]
    fn an_entry_prunes_lock_delays_once() {
        let mut store = Store::new();
        let mut w = write(&mut store, 1).unwrap();
        for id in ["s1", "s2", "s3"] {
            w.data_mut().put_session(Arc::new(Session {
                id: id.into(),
                lock_delay: 50,
                ..Session::default()
            }));
            w.data_mut().put_kv(Arc::new(DirEntry {
                key: format!("of-{id}"),
                session: id.into(),
                ..DirEntry::default()
            }));
        }
        w.data_mut().lock_delays.insert("over".into(), 100);
        w.set_now(100);
        w.invalidate_session("s1");
        let delays = |w: &Write<'_>| -> Vec<(String, u64)> {
            let delays = w.data().lock_delays.iter();
            delays.map(|(k, until)| (k.clone(), *until)).collect()
        };
        let is = |all: &[(&str, u64)]| -> Vec<(String, u64)> {
            all.iter().map(|(k, until)| ((*k).into(), *until)).collect()
        };
        assert_eq!(delays(&w), is(&[("of-s1", 150)]));
        // Looked at again, it would go.
        w.data_mut().lock_delays.insert("later".into(), 100);
        w.invalidate_session("s2");
        let all = is(&[("later", 100), ("of-s1", 150), ("of-s2", 150)]);
        assert_eq!(delays(&w), all);
        w.commit();

        let mut w = write(&mut store, 2).unwrap();
        w.set_now(150);
        w.invalidate_session("s3");
        assert_eq!(delays(&w), is(&[("of-s3", 200)]));
    }
}
