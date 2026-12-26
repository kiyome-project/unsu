//! KV and tombstones: set, CAS, deletes, locks and the reported index per key
//! and prefix (KV-001, STS-4; `http-api.md` §3.4.2, §4.5).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use kiyome_state::WatchSet;
use unsu_state::{
    KvRead, Snapshot, StateError, Store, Table, TableIndexFor, WatchKey, Write, write,
};
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, HealthCheck, KVSRequest, RegisterRequest, Session, SessionRequest, TombstoneRequest,
    TxnKVOp, TxnOp, TxnRequest,
};

/// Applies `f` in one write at `index` and commits it.
fn apply<T>(
    store: &mut Store,
    index: u64,
    f: impl FnOnce(&mut Write<'_>) -> Result<T, StateError>,
) -> Result<(T, Snapshot), StateError> {
    let mut w = write(store, index).unwrap();
    let out = f(&mut w)?;
    Ok((out, w.commit()))
}

fn req(op: &str, key: &str, value: Option<&str>) -> KVSRequest {
    KVSRequest {
        op: op.into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: value.map(|v| Bytes(v.as_bytes().to_vec())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    }
}

/// Applies a KV request at `index`; the result and the new state.
fn kv(store: &mut Store, index: u64, r: &KVSRequest) -> (bool, Snapshot) {
    apply(store, index, |w| w.kvs_apply(r)).unwrap()
}

fn set(store: &mut Store, index: u64, key: &str, value: &str) -> Snapshot {
    let (ok, snap) = kv(store, index, &req("set", key, Some(value)));
    assert!(ok);
    snap
}

fn cas(key: &str, value: &str, modify_index: u64) -> KVSRequest {
    let mut r = req("cas", key, Some(value));
    r.dir_ent.modify_index = modify_index;
    r
}

fn lock(op: &str, key: &str, value: &str, session: &str) -> KVSRequest {
    let mut r = req(op, key, Some(value));
    r.dir_ent.session = session.into();
    r
}

fn value(snap: &Snapshot, key: &str) -> Option<String> {
    let entry = snap.kv_get(key).0?;
    Some(String::from_utf8(entry.value.clone().unwrap_or_default().0).unwrap())
}

/// A node `n1` with a passing `serfHealth` check, at `index`.
fn node(store: &mut Store, index: u64) {
    let r = RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.51".into(),
        check: Some(Box::new(HealthCheck {
            check_id: "serfHealth".into(),
            name: "serfHealth".into(),
            status: "passing".into(),
            ..HealthCheck::default()
        })),
        ..RegisterRequest::default()
    };
    apply(store, index, |w| w.ensure_registration(&r)).unwrap();
}

/// Creates the session `id` on `n1` without checks, at `index`.
fn session(store: &mut Store, index: u64, id: &str, lock_delay: i64) {
    let r = SessionRequest {
        op: "create".into(),
        session: Session {
            id: id.into(),
            node: "n1".into(),
            lock_delay,
            ..Session::default()
        },
        ..SessionRequest::default()
    };
    let (got, _) = apply(store, index, |w| w.session_apply(&r)).unwrap();
    assert_eq!(got, id);
}

fn destroy(id: &str) -> SessionRequest {
    SessionRequest {
        op: "destroy".into(),
        session: Session {
            id: id.into(),
            ..Session::default()
        },
        ..SessionRequest::default()
    }
}

fn watch_key(key: &str) -> WatchSet<Table> {
    let mut set = WatchSet::new();
    set.key(&WatchKey::KvKey(key.into()));
    set
}

// req: KV-001, BQ-2
#[test]
fn set_get_flags_and_indexes() {
    let mut store = Store::new();
    let mut r = req("set", "app/a", Some("alpha"));
    r.dir_ent.flags = 42;
    assert!(kv(&mut store, 3, &r).0);
    set(&mut store, 4, "app/b", "beta");
    set(&mut store, 5, "app/sub/c", "gamma");
    let (ok, snap) = kv(&mut store, 6, &req("set", "app/empty", None));
    assert!(ok);

    let (a, index) = snap.kv_get("app/a");
    let a = a.unwrap();
    assert_eq!(index, 3, "a key reports its ModifyIndex");
    assert_eq!(
        (a.flags, a.create_index, a.modify_index, a.lock_index),
        (42, 3, 3, 0)
    );
    assert_eq!(a.session, "");
    assert_eq!(value(&snap, "app/a").unwrap(), "alpha");
    assert_eq!(snap.kv_get("app/empty").0.unwrap().value, None);

    // A prefix reports its highest entry; a missing key or prefix the table.
    let (list, index) = snap.kv_list("app/");
    let keys: Vec<&str> = list.iter().map(|e| e.key.as_str()).collect();
    assert_eq!(keys, ["app/a", "app/b", "app/empty", "app/sub/c"]);
    assert_eq!(index, 6);
    assert_eq!(snap.kv_list("app/s").1, 5);
    assert_eq!(snap.kv_get("app/x"), (None, 6));
    assert_eq!(snap.kv_list("nothing/"), (vec![], 6));
    assert_eq!(snap.table_index_for(&[Table::Kvs]), 6);

    // Key listing, with the separator folding child directories.
    assert_eq!(
        snap.kv_keys("app/", "").0,
        ["app/a", "app/b", "app/empty", "app/sub/c"]
    );
    assert_eq!(
        snap.kv_keys("app/", "/"),
        (
            vec![
                "app/a".to_owned(),
                "app/b".to_owned(),
                "app/empty".to_owned(),
                "app/sub/".to_owned()
            ],
            6
        )
    );
    assert_eq!(snap.kv_keys("nothing/", "/"), (vec![], 6));
    // A separator as long as the rest of the key, and one longer.
    assert_eq!(snap.kv_keys("app/s", "ub/c").0, ["app/sub/c"]);
    assert_eq!(snap.kv_keys("app/s", "ub/c/").0, ["app/sub/c"]);

    // The same value and flags again write nothing and wake nobody.
    let (ok, snap) = kv(&mut store, 7, &r);
    assert!(ok);
    assert_eq!(snap.kv_get("app/a").1, 3);
    assert_eq!(snap.table_index_for(&[Table::Kvs]), 6);
    assert!(!watch_key("app/a").changed_after(&snap, 6));

    // A new value moves the key, keeps CreateIndex and replaces the flags.
    let snap = set(&mut store, 8, "app/a", "alpha2");
    let a = snap.kv_get("app/a").0.unwrap();
    assert_eq!((a.flags, a.create_index, a.modify_index), (0, 3, 8));
    assert!(watch_key("app/a").changed_after(&snap, 7));
    assert_eq!(snap.kv_get("app/b").1, 4);
}

// req: KV-001
#[test]
fn cas_zero_means_absent() {
    let mut store = Store::new();
    let (ok, snap) = kv(&mut store, 1, &cas("app/new", "fresh", 0));
    assert!(ok);
    assert_eq!(value(&snap, "app/new").unwrap(), "fresh");
    let (ok, snap) = kv(&mut store, 2, &cas("app/new", "again", 0));
    assert!(!ok);
    assert_eq!(value(&snap, "app/new").unwrap(), "fresh");
    assert_eq!(snap.table_index_for(&[Table::Kvs]), 1);
}

// req: KV-001
#[test]
fn failed_cas_returns_false() {
    let mut store = Store::new();
    set(&mut store, 3, "app/a", "alpha");
    let (ok, snap) = kv(&mut store, 4, &cas("app/a", "stale", 1));
    assert!(!ok);
    assert_eq!(value(&snap, "app/a").unwrap(), "alpha");
    assert_eq!(snap.table_index_for(&[Table::Kvs]), 3);
    assert!(!watch_key("app/a").changed_after(&snap, 3));
    // A CAS on a missing key with a non-zero index fails too.
    assert!(!kv(&mut store, 5, &cas("app/none", "x", 3)).0);

    let (ok, snap) = kv(&mut store, 6, &cas("app/a", "alpha2", 3));
    assert!(ok);
    let a = snap.kv_get("app/a").0.unwrap();
    assert_eq!((a.create_index, a.modify_index), (3, 6));

    // delete-cas: a wrong index answers false and keeps the key.
    let mut del = req("delete-cas", "app/a", None);
    del.dir_ent.modify_index = 3;
    assert!(!kv(&mut store, 7, &del).0);
    del.dir_ent.modify_index = 6;
    let (ok, snap) = kv(&mut store, 8, &del);
    assert!(ok);
    assert_eq!(snap.kv_get("app/a"), (None, 8));
}

// req: KV-001, STS-4
#[test]
fn delete_cas_of_a_missing_key_is_true() {
    // http-api.md §4.5, `w20`: with any index, and no index of the reads moves.
    let mut store = Store::new();
    set(&mut store, 1, "keep", "v");
    set(&mut store, 2, "gone", "v");
    kv(&mut store, 3, &req("delete", "gone", None));
    let cases = ["none", "gone", "keep"].map(|key| [(key, 5), (key, 0)]);
    for (at, (key, index)) in (4..).zip(cases.concat()) {
        let mut del = req("delete-cas", key, None);
        del.dir_ent.modify_index = index;
        let (ok, snap) = kv(&mut store, at, &del);
        assert_eq!(ok, key != "keep", "{key} {index}");
        assert_eq!(snap.table_index_for(&[Table::Kvs, Table::Tombstones]), 3);
    }
}

// req: STS-4, KV-001, BQ-2
#[test]
fn delete_leaves_a_tombstone_and_moves_the_prefix_index() {
    let mut store = Store::new();
    set(&mut store, 50, "kx/ka", "a");
    set(&mut store, 51, "kx/kb", "b");
    set(&mut store, 52, "kx/kc", "c");
    let mut prefix = WatchSet::new();
    prefix.table(Table::Kvs);

    // Deleting the highest key: the prefix and the key move to the delete.
    let (ok, snap) = kv(&mut store, 53, &req("delete", "kx/kc", None));
    assert!(ok);
    assert_eq!(snap.kv_list("kx/").1, 53);
    assert_eq!(snap.kv_get("kx/kc"), (None, 53));
    assert_eq!(snap.kv_get("kx/ka").1, 50);
    assert!(watch_key("kx/kc").changed_after(&snap, 52));
    assert!(prefix.changed_after(&snap, 52));
    let tomb: Vec<DirEntry> = snap.tombstones().map(|t| (**t).clone()).collect();
    assert_eq!(
        tomb,
        [DirEntry {
            key: "kx/kc".into(),
            modify_index: 53,
            ..DirEntry::default()
        }]
    );
    assert_eq!(snap.table_index_for(&[Table::Tombstones]), 53);

    // Deleting a lower key moves the prefix too, through its tombstone.
    let (_, snap) = kv(&mut store, 54, &req("delete", "kx/ka", None));
    assert_eq!(snap.kv_list("kx/").1, 54);
    assert_eq!(snap.kv_get("kx/kb").1, 51);

    // Deleting a missing key answers true and writes nothing.
    let (ok, snap) = kv(&mut store, 55, &req("delete", "kx/never", None));
    assert!(ok);
    assert_eq!(snap.table_index_for(&[Table::Kvs, Table::Tombstones]), 54);

    // A put after the delete reports its own index.
    let snap = set(&mut store, 56, "kx/kc", "c2");
    assert_eq!(snap.kv_list("kx/").1, 56);
    assert_eq!(snap.kv_get("kx/kc").0.unwrap().create_index, 56);

    // Reaping removes tombstones up to ReapIndex and moves only their table.
    let reap = TombstoneRequest {
        op: "reap".into(),
        reap_index: 53,
        ..TombstoneRequest::default()
    };
    let ((), snap) = apply(&mut store, 57, |w| {
        w.tombstone_reap(&reap);
        Ok(())
    })
    .unwrap();
    let left: Vec<&str> = snap.tombstones().map(|t| t.key.as_str()).collect();
    assert_eq!(left, ["kx/ka"]);
    assert_eq!(snap.table_index_for(&[Table::Tombstones]), 57);
    assert_eq!(snap.table_index_for(&[Table::Kvs]), 56);
    // Nothing left to reap moves nothing.
    let ((), snap) = apply(&mut store, 58, |w| {
        w.tombstone_reap(&reap);
        Ok(())
    })
    .unwrap();
    assert_eq!(snap.table_index_for(&[Table::Tombstones]), 57);
}

// req: KV-001, ARC-6
#[test]
fn a_separator_longer_than_the_keys_costs_nothing() {
    let mut store = Store::new();
    for i in 1..=2_000 {
        set(&mut store, i, &format!("k{i:04}"), "v");
    }
    let snap = store.snapshot();
    // ruling: M5-Q40: searched for, it costs its length once for every key.
    let separator = "a".repeat(8 << 20);
    let start = std::time::Instant::now();
    assert_eq!(snap.kv_keys("", &separator).0.len(), 2_000);
    assert!(start.elapsed().as_secs() < 1, "{:?}", start.elapsed());
}

// req: STS-4, KV-001
#[test]
fn delete_tree() {
    let mut store = Store::new();
    for (i, k) in ["app/a", "app/b", "app/sub/c", "apple", "other"]
        .iter()
        .enumerate()
    {
        set(&mut store, i as u64 + 1, k, "v");
    }
    let (ok, snap) = kv(&mut store, 6, &req("delete-tree", "app/", None));
    assert!(ok);
    assert_eq!(snap.kv_keys("", "").0, ["apple", "other"]);
    // One tombstone, keyed by the prefix (`snapshot.md` §8).
    let tomb: Vec<(&str, u64)> = snap
        .tombstones()
        .map(|t| (t.key.as_str(), t.modify_index))
        .collect();
    assert_eq!(tomb, [("app/", 6)]);
    assert_eq!(snap.kv_list("app/"), (vec![], 6));
    assert!(watch_key("app/sub/c").changed_after(&snap, 5));

    // An empty prefix deletes nothing and leaves no tombstone.
    let (ok, snap) = kv(&mut store, 7, &req("delete-tree", "none/", None));
    assert!(ok);
    assert_eq!(snap.tombstones().count(), 1);
    assert_eq!(snap.table_index_for(&[Table::Kvs]), 6);
}

// req: KV-001
#[test]
fn acquire_needs_a_live_session() {
    let mut store = Store::new();
    node(&mut store, 1);
    let err = apply(&mut store, 2, |w| {
        w.kvs_apply(&lock("lock", "lock/y", "x", "nope"))
    })
    .unwrap_err();
    assert_eq!(err.to_string(), "invalid session \"nope\"");
    // rpc.md §9.16 l: an empty `Session` is `missing session`, before the lookup.
    let err = apply(&mut store, 2, |w| {
        w.kvs_apply(&lock("lock", "lock/y", "x", ""))
    })
    .unwrap_err();
    assert_eq!(err, StateError::MissingSession);
    assert_eq!(err.to_string(), "missing session");
    assert_eq!(store.snapshot().kv_get("lock/y").0, None);

    // A destroyed session is no longer live.
    session(&mut store, 2, "s1", 0);
    apply(&mut store, 3, |w| w.session_apply(&destroy("s1"))).unwrap();
    assert_eq!(
        apply(&mut store, 4, |w| w
            .kvs_apply(&lock("lock", "lock/y", "x", "s1")))
        .unwrap_err(),
        StateError::InvalidSession("s1".into())
    );
}

// req: KV-001, BQ-2
#[test]
fn acquire_sets_session_and_lock_index() {
    let mut store = Store::new();
    node(&mut store, 1);
    session(&mut store, 2, "s1", 0);
    session(&mut store, 3, "s2", 0);

    let (ok, snap) = kv(&mut store, 9, &lock("lock", "lock/x", "held", "s1"));
    assert!(ok);
    let e = snap.kv_get("lock/x").0.unwrap();
    assert_eq!(
        (
            e.session.as_str(),
            e.lock_index,
            e.create_index,
            e.modify_index
        ),
        ("s1", 1, 9, 9)
    );
    // An acquire moves only KV.
    assert_eq!(snap.table_index_for(&[Table::Sessions]), 3);

    // The holder again: true, value updated, LockIndex stays.
    let (ok, snap) = kv(&mut store, 10, &lock("lock", "lock/x", "held2", "s1"));
    assert!(ok);
    let e = snap.kv_get("lock/x").0.unwrap();
    assert_eq!((e.lock_index, e.modify_index), (1, 10));
    assert_eq!(value(&snap, "lock/x").unwrap(), "held2");

    // Another session: false, nothing changes.
    let (ok, snap) = kv(&mut store, 11, &lock("lock", "lock/x", "steal", "s2"));
    assert!(!ok);
    assert_eq!(snap.kv_get("lock/x").0.unwrap().session, "s1");
    assert_eq!(value(&snap, "lock/x").unwrap(), "held2");

    // http-api.md §9.24: a plain set keeps the lock and resets its count; so does a CAS.
    let snap = set(&mut store, 12, "lock/x", "plain");
    let e = snap.kv_get("lock/x").0.unwrap();
    assert_eq!((e.session.as_str(), e.lock_index), ("s1", 0));
    let (_, snap) = kv(&mut store, 13, &lock("unlock", "lock/x", "", "s1"));
    assert_eq!(snap.kv_get("lock/x").0.unwrap().lock_index, 0);
    let (_, snap) = kv(&mut store, 14, &lock("lock", "lock/x", "held", "s2"));
    assert_eq!(snap.kv_get("lock/x").0.unwrap().lock_index, 1);
    let (ok, snap) = kv(&mut store, 15, &cas("lock/x", "swapped", 14));
    assert!(ok);
    let e = snap.kv_get("lock/x").0.unwrap();
    assert_eq!((e.session.as_str(), e.lock_index), ("s2", 0));
}

// req: KV-001, BQ-2
#[test]
fn release_clears_session_keeps_lock_index() {
    let mut store = Store::new();
    node(&mut store, 1);
    session(&mut store, 2, "s1", 0);
    session(&mut store, 3, "s2", 0);
    kv(&mut store, 9, &lock("lock", "lock/x", "held", "s1"));

    // Not the holder, or no such key: false.
    assert!(!kv(&mut store, 10, &lock("unlock", "lock/x", "", "s2")).0);
    assert!(!kv(&mut store, 11, &lock("unlock", "lock/none", "", "s1")).0);
    // http-api.md §9.10: without a session it is an error, on a missing key too.
    for key in ["lock/x", "lock/none"] {
        let r = lock("unlock", key, "", "");
        let refused = apply(&mut store, 12, |w| w.kvs_apply(&r)).map(|(ok, _)| ok);
        assert_eq!(refused, Err(StateError::MissingSession), "{key}");
    }

    let (ok, snap) = kv(&mut store, 12, &lock("unlock", "lock/x", "free", "s1"));
    assert!(ok);
    let e = snap.kv_get("lock/x").0.unwrap();
    assert_eq!(
        (e.session.as_str(), e.lock_index, e.modify_index),
        ("", 1, 12)
    );
    assert_eq!(value(&snap, "lock/x").unwrap(), "free");

    // Acquiring after a release counts a new lock.
    let (_, snap) = kv(&mut store, 13, &lock("lock", "lock/x", "again", "s1"));
    assert_eq!(snap.kv_get("lock/x").0.unwrap().lock_index, 2);

    // Destroying the holder (release) keeps the key and frees it; the session
    // and KV indexes move together (`index-tables`, session destroy).
    let (id, snap) = apply(&mut store, 14, |w| w.session_apply(&destroy("s1"))).unwrap();
    assert_eq!(id, "");
    let e = snap.kv_get("lock/x").0.unwrap();
    assert_eq!(
        (e.session.as_str(), e.lock_index, e.modify_index),
        ("", 2, 14)
    );
    assert_eq!(value(&snap, "lock/x").unwrap(), "again");
    assert_eq!(snap.table_index_for(&[Table::Sessions]), 14);
    assert_eq!(snap.kv_list("lock/").1, 14);
    assert!(watch_key("lock/x").changed_after(&snap, 13));
    assert!(snap.session("s1").is_none());
}

/// The key `k` in a new store, locked `n` times by `s1` and then held, or released if not `held`.
fn locked(n: u64, held: bool, behavior: &str) -> Store {
    let mut store = Store::new();
    node(&mut store, 1);
    for (index, id) in [(2, "s1"), (3, "s2")] {
        let create = SessionRequest {
            op: "create".into(),
            session: Session {
                id: id.into(),
                node: "n1".into(),
                behavior: behavior.into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        };
        apply(&mut store, index, |w| w.session_apply(&create)).unwrap();
    }
    for i in 0..n {
        assert!(kv(&mut store, 4 + 2 * i, &lock("lock", "k", "v", "s1")).0);
        if i + 1 < n || !held {
            assert!(kv(&mut store, 5 + 2 * i, &lock("unlock", "k", "v", "s1")).0);
        }
    }
    store
}

/// Applies `r` at `index` by itself, or in a transaction; whether it was carried out.
fn send(store: &mut Store, index: u64, r: &KVSRequest, in_txn: bool) -> bool {
    if !in_txn {
        return kv(store, index, r).0;
    }
    let op = TxnOp {
        kv: Some(Box::new(TxnKVOp {
            verb: r.op.clone(),
            dir_ent: r.dir_ent.clone(),
        })),
        ..TxnOp::default()
    };
    let request = TxnRequest {
        ops: Some(vec![op]),
        ..TxnRequest::default()
    };
    let mut w = write(store, index).unwrap();
    let done = w.txn(&request).is_ok();
    if done {
        w.commit();
    }
    done
}

/// `LockIndex` and `Session` of the key `k`.
fn lock_of(store: &Store) -> (u64, String) {
    let e = store.snapshot().kv_get("k").0.unwrap();
    (e.lock_index, e.session.clone())
}

// req: KV-001, TXN-001
#[test]
fn a_write_stores_the_lock_index_it_carries() {
    // http-api.md §9.24, `w18`: what is written, whether it is, `LockIndex` then and after the next
    // acquire by the holder, or by `s2` of a free key.
    for in_txn in [false, true] {
        for (n, held, sent) in [1, 2]
            .into_iter()
            .flat_map(|n| [(n, true), (n, false)])
            .flat_map(|(n, held)| [(n, held, 0), (n, held, 7)])
        {
            let taken = |i| if held { i } else { i + 1 };
            for (op, session, want) in [
                ("set", "", Some((sent, taken(sent)))),
                // Neither locks nor unlocks, nor has to be the holder.
                ("set", "s1", Some((sent, taken(sent)))),
                ("cas", "s2", Some((sent, taken(sent)))),
                ("stale cas", "", None),
                ("lock", "s1", Some((taken(n), taken(n)))),
                ("unlock", "s1", held.then_some((n, n + 1))),
                ("unlock", "s2", None),
            ] {
                let what = format!("{op} {session:?}, {n}, {held}, {sent}, {in_txn}");
                let mut store = locked(n, held, "release");
                let before = store.snapshot().kv_get("k").0.unwrap();
                let mut r = lock(op.trim_start_matches("stale "), "k", "w", session);
                r.dir_ent.lock_index = sent;
                r.dir_ent.create_index = 7;
                r.dir_ent.modify_index = match op {
                    "stale cas" => 1,
                    _ => before.modify_index,
                };
                assert_eq!(send(&mut store, 20, &r, in_txn), want.is_some(), "{what}");
                let after = store.snapshot().kv_get("k").0.unwrap();
                if want.is_none() {
                    assert_eq!(after, before, "{what}");
                }
                let (now, next) = want.unwrap_or((n, taken(n)));
                assert_eq!(after.lock_index, now, "{what}");
                assert_eq!(after.create_index, before.create_index, "{what}");
                let still_held = match op {
                    "lock" => true,
                    "unlock" if want.is_some() => false,
                    _ => held,
                };
                assert_eq!(after.session == "s1", still_held, "{what}");
                let holder = if still_held { "s1" } else { "s2" };
                assert!(send(
                    &mut store,
                    21,
                    &lock("lock", "k", "x", holder),
                    in_txn
                ));
                assert_eq!(lock_of(&store), (next, holder.into()), "{what}");
            }
        }
    }
}

// req: KV-001, TXN-001
#[test]
fn a_destroyed_session_leaves_the_lock_index() {
    // http-api.md §9.24, `w18`: `LockIndex` before the destroy, after it, and after the next
    // acquire by `s2`; `None` is no key.
    for in_txn in [false, true] {
        for n in [1, 2] {
            for (behavior, held, plain, then, next) in [
                ("release", true, false, Some(n), n + 1),
                ("release", true, true, Some(0), 1),
                ("release", false, false, Some(n), n + 1),
                ("delete", true, false, None, 1),
                ("delete", true, true, None, 1),
                ("delete", false, false, Some(n), n + 1),
            ] {
                let what = format!("{behavior}, {n}, {held}, {plain}, {in_txn}");
                let mut store = locked(n, held, behavior);
                if plain {
                    assert!(send(&mut store, 20, &req("set", "k", Some("w")), in_txn));
                }
                let before = store.snapshot().kv_get("k").0.unwrap();
                apply(&mut store, 21, |w| w.session_apply(&destroy("s1"))).unwrap();
                let after = store.snapshot().kv_get("k").0;
                assert_eq!(after.as_ref().map(|e| e.lock_index), then, "{what}");
                if let Some(after) = after {
                    assert_eq!(after.session, "", "{what}");
                    assert_eq!(after.value, before.value, "{what}");
                    let moved = if held { 21 } else { before.modify_index };
                    assert_eq!(after.modify_index, moved, "{what}");
                }
                // A plain write in between resets the count.
                let mut reset = locked(n, held, behavior);
                apply(&mut reset, 21, |w| w.session_apply(&destroy("s1"))).unwrap();
                assert!(send(&mut reset, 22, &req("set", "k", Some("w")), in_txn));
                assert_eq!(lock_of(&reset), (0, String::new()), "{what}");
                for (mut store, next) in [(store, next), (reset, 1)] {
                    assert!(send(&mut store, 23, &lock("lock", "k", "x", "s2"), in_txn));
                    assert_eq!(lock_of(&store), (next, "s2".into()), "{what}");
                }
            }
        }
    }
}

// req: KV-001
#[test]
fn lock_delay_is_clamped_to_60_seconds() {
    const SEC: u64 = 1_000_000_000;
    let t = 1_000 * SEC;
    let mut store = Store::new();
    node(&mut store, 1);
    session(&mut store, 2, "s1", 120_000_000_000);
    kv(&mut store, 3, &lock("lock", "lock/x", "held", "s1"));
    let (_, snap) = apply(&mut store, 4, |w| {
        w.set_now(t);
        w.session_apply(&destroy("s1"))
    })
    .unwrap();
    assert!(snap.kv_lock_delayed("lock/x", t + 60 * SEC - 1));
    assert!(!snap.kv_lock_delayed("lock/x", t + 60 * SEC));
}

// req: KV-001
#[test]
fn lock_delay_blocks_reacquire() {
    const SEC: u64 = 1_000_000_000;
    let t = 1_000 * SEC;
    let mut store = Store::new();
    node(&mut store, 1);
    session(&mut store, 2, "s1", 5_000_000_000);
    session(&mut store, 3, "s2", 0);
    kv(&mut store, 4, &lock("lock", "lock/x", "held", "s1"));
    kv(&mut store, 5, &lock("lock", "lock/y", "held", "s1"));
    kv(&mut store, 6, &lock("lock", "lock/z", "held", "s2"));

    // An explicit release sets no delay.
    let (_, snap) = kv(&mut store, 7, &lock("unlock", "lock/y", "", "s1"));
    assert!(!snap.kv_lock_delayed("lock/y", t));

    // Invalidating the holder delays the keys it held by its LockDelay.
    let (_, snap) = apply(&mut store, 8, |w| {
        w.set_now(t);
        w.session_apply(&destroy("s1"))
    })
    .unwrap();
    assert!(snap.kv_lock_delayed("lock/x", t));
    assert!(snap.kv_lock_delayed("lock/x", t + 5 * SEC - 1));
    assert!(!snap.kv_lock_delayed("lock/x", t + 5 * SEC));
    assert!(!snap.kv_lock_delayed("lock/other", t));
    // A session with LockDelay 0 delays nothing.
    let (_, snap) = apply(&mut store, 9, |w| {
        w.set_now(t);
        w.session_apply(&destroy("s2"))
    })
    .unwrap();
    assert!(!snap.kv_lock_delayed("lock/z", t));

    // apply does not check the delay (the leader does); an acquire clears it.
    session(&mut store, 10, "s3", 0);
    let (ok, snap) = kv(&mut store, 11, &lock("lock", "lock/x", "next", "s3"));
    assert!(ok);
    assert!(!snap.kv_lock_delayed("lock/x", t));
}

// req: KV-001
#[test]
fn unknown_operations_are_rejected() {
    let mut store = Store::new();
    let err = apply(&mut store, 1, |w| {
        w.kvs_apply(&req("frobnicate", "k", None))
    })
    .unwrap_err();
    assert_eq!(err.to_string(), "unknown KV operation: frobnicate");
    let r = SessionRequest {
        op: "explode".into(),
        ..SessionRequest::default()
    };
    let err = apply(&mut store, 1, |w| w.session_apply(&r)).unwrap_err();
    assert_eq!(err.to_string(), "unknown session operation: explode");
}
