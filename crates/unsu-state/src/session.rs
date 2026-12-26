//! Sessions and their invalidation (KV-001; `http-api.md` §4.5, §4.6).

use std::collections::{BTreeSet, HashSet};
use std::hash::{DefaultHasher, Hasher as _};
use std::sync::Arc;

use unsu_structs::go::duration::parse_go_signed;
use unsu_structs::{DirEntry, Session, SessionRequest};

use crate::catalog::{CRITICAL, exact_key, fold, folds_equal, key, lower, node_key};
use crate::data::{Data, Write};
use crate::error::StateError;
use crate::table::Table;
use crate::watch::WatchKey;

const RELEASE: &str = "release";
const DELETE: &str = "delete";
// The TTL bounds are Consul's defaults (`[10s=24h0m0s]` in the recorded text). `session_ttl_min`
// counts at the leader's endpoint only: a config must not decide here, as servers would differ.
const MIN_TTL: i64 = 10_000_000_000;
const MAX_TTL: i64 = 24 * 3_600_000_000_000;

/// Every check ID `session` uses: those of `NodeChecks`, `Checks` and `ServiceChecks`, all checks
/// of its node. No list says what a check belongs to, and `Namespace` counts for nothing
/// (`http-api.md` §9.14).
fn checks_of(session: &Session) -> impl Iterator<Item = &str> {
    session
        .node_checks
        .iter()
        .chain(session.checks.iter())
        .flatten()
        .map(String::as_str)
        .chain(
            session
                .service_checks
                .iter()
                .flatten()
                .map(|c| c.id.as_str()),
        )
}

/// `hasher` after `name`, alike for every spelling of it, as [`fold`](crate::fold).
fn hash_name(mut hasher: DefaultHasher, name: &str) -> DefaultHasher {
    lower(name).for_each(|c| hasher.write_u32(c.into()));
    // No character: the end of the name.
    hasher.write_u32(u32::MAX);
    hasher
}

/// The hash that files the check `check` of `node` in `sessions_by_check`. It only finds
/// candidates, so servers may differ in it and two checks may share one.
pub(crate) fn check_hash(node: &str, check: &str) -> u64 {
    hash_name(hash_name(DefaultHasher::new(), node), check).finish()
}

/// The entries of `session` in `sessions_by_check`: [`check_hash`] for each check, with the node's
/// name read once. In their order, in which many are stored and removed in half the time.
fn check_entries(session: &Session) -> impl Iterator<Item = (u64, Arc<str>)> {
    let node = hash_name(DefaultHasher::new(), &session.node);
    let hashes: BTreeSet<u64> = checks_of(session)
        .map(|c| hash_name(node.clone(), c).finish())
        .collect();
    let id: Arc<str> = session.id.as_str().into();
    hashes.into_iter().map(move |hash| (hash, Arc::clone(&id)))
}

impl Data {
    /// The session with this ID.
    #[must_use]
    pub fn session(&self, id: &str) -> Option<&Arc<Session>> {
        self.sessions.get(id)
    }

    /// All sessions, by ID.
    pub fn sessions(&self) -> impl Iterator<Item = &Arc<Session>> {
        self.sessions.values()
    }

    /// Stores `session` under its ID with its node and check indexes, replacing the one
    /// there.
    pub(crate) fn put_session(&mut self, session: Arc<Session>) {
        let id = session.id.clone();
        self.remove_session(&id);
        self.sessions_by_node.insert(exact_key(&session.node, &id));
        self.sessions_by_check.extend(check_entries(&session));
        self.sessions.insert(id, session);
    }

    /// Removes the session `id` and its entries in the node and check indexes.
    fn remove_session(&mut self, id: &str) -> Option<Arc<Session>> {
        let old = self.sessions.remove(id)?;
        self.sessions_by_node.remove(&exact_key(&old.node, id));
        for entry in check_entries(&old) {
            self.sessions_by_check.remove(&entry);
        }
        Some(old)
    }

    /// The sessions of `node`, by ID.
    pub fn node_sessions<'a>(&'a self, node: &'a str) -> impl Iterator<Item = &'a Arc<Session>> {
        let node = node_key(node);
        self.sessions_by_node
            .range((node.clone(), String::new())..)
            .take_while(move |(n, _)| *n == node)
            .filter_map(|(_, id)| self.sessions.get(id))
    }

    /// The sessions filed under the [`check_hash`] of `node` and `check`, by ID: those that name
    /// the check, and any whose check has the same hash.
    fn check_sessions(&self, node: &str, check: &str) -> impl Iterator<Item = &Arc<Session>> {
        let hash = check_hash(node, check);
        self.sessions_by_check
            .range((hash, Arc::from(""))..)
            .take_while(move |(h, _)| *h == hash)
            .filter_map(|(_, id)| self.sessions.get(&**id))
    }
}

impl Write<'_> {
    /// Applies a `Session.Apply` (`rpc.md` §5.1): `create` stores
    /// `Session` under its `ID` and answers the ID; `destroy` invalidates
    /// the session `ID` (no error if it does not exist) and answers `""`.
    ///
    /// A create needs a new ID, a `Behavior` of `release` or `delete`
    /// (empty is `release`), a TTL of 10 s to 24 h or none (empty or 0), an
    /// existing node, and each check it names on that node and not critical.
    ///
    /// # Errors
    /// [`StateError::InvalidSessionId`], [`StateError::InvalidBehavior`],
    /// [`StateError::InvalidDuration`], [`StateError::InvalidSessionTtl`],
    /// [`StateError::MissingNodeRegistration`],
    /// [`StateError::MissingCheckRegistration`], [`StateError::UnnamedCheck`],
    /// [`StateError::CriticalCheck`], or [`StateError::UnknownOperation`]
    /// for another `Op`.
    // ruling: the TTL is validated and kept as given; when a session expires (§4.6 leaves "after
    // 2x TTL" open) is the leader's timer's decision (M4), which applies the expiry as
    // `invalidate_session`. A renew writes nothing (§3.4.2: a renew moved no index).
    pub fn session_apply(&mut self, req: &SessionRequest) -> Result<String, StateError> {
        match req.op.as_str() {
            "create" => self.create_session(req.session.clone()),
            "destroy" => {
                self.invalidate_session(&req.session.id);
                Ok(String::new())
            }
            op => Err(StateError::UnknownOperation {
                kind: "session",
                op: op.to_owned(),
            }),
        }
    }

    fn create_session(&mut self, mut s: Session) -> Result<String, StateError> {
        if s.id.is_empty() || self.data().sessions.contains_key(&s.id) {
            return Err(StateError::InvalidSessionId(s.id));
        }
        // ruling: an empty Behavior is stored as `release` — the default the `session` recording
        // shows for an empty body; the RPC request is not recorded to carry it.
        if s.behavior.is_empty() {
            RELEASE.clone_into(&mut s.behavior);
        }
        if s.behavior != RELEASE && s.behavior != DELETE {
            return Err(StateError::InvalidBehavior(s.behavior));
        }
        if !s.ttl.is_empty() {
            let ttl = parse_go_signed(&s.ttl).map_err(StateError::InvalidDuration)?;
            if ttl != 0 && !(MIN_TTL..=MAX_TTL).contains(&ttl) {
                return Err(StateError::InvalidSessionTtl(ttl));
            }
        }
        if self.data().node(&s.node).is_none() {
            return Err(StateError::MissingNodeRegistration);
        }
        // The node's name can be long: folded once for all checks, and compared in the lookup of
        // each different one alone.
        let (mut k, mut seen) = (key(&s.node, ""), HashSet::new());
        for id in checks_of(&s) {
            // In any spelling (server.md §5.6).
            k.1 = fold(id);
            if !seen.insert(k.1.clone()) {
                continue;
            }
            #[cfg(test)]
            tests::LOOKED_UP.with(|n| n.set(n.get() + 1));
            match self.data().checks.get(&k) {
                None if id.is_empty() => return Err(StateError::UnnamedCheck),
                None => return Err(StateError::MissingCheckRegistration(id.to_owned())),
                Some(c) if c.status == CRITICAL => {
                    return Err(StateError::CriticalCheck(id.to_owned()));
                }
                Some(_) => {}
            }
        }
        let index = self.index();
        (s.create_index, s.modify_index) = (index, index);
        let id = s.id.clone();
        self.data_mut().put_session(Arc::new(s));
        self.touch(Table::Sessions, &[WatchKey::Session(id.clone())]);
        Ok(id)
    }

    /// Invalidates the session `id` (a destroy, its node's or a check's
    /// delete, a critical check, or a TTL expiry): removes it and frees the
    /// keys it holds by its `Behavior` (`release` clears their `Session`,
    /// `delete` deletes them), starting their lock delay. One write: the
    /// session and KV indexes move together (§3.4.2). Nothing happens for an
    /// unknown ID.
    // ruling: every invalidation starts the lock delay of the keys the session held; an explicit
    // unlock does not — `LockDelay` guards against a holder that lost its session, while an
    // unlock is the holder's own act (§4.5 leaves the delay unrecorded).
    pub fn invalidate_session(&mut self, id: &str) {
        let Some(s) = self.data_mut().remove_session(id) else {
            return;
        };
        self.prune_lock_delays();
        let data = self.data();
        let held: Vec<DirEntry> = data
            .kvs_by_session
            .range((id.to_owned(), String::new())..)
            .take_while(|(holder, _)| holder == id)
            .filter_map(|(_, key)| data.kvs.get(key).map(|e| (**e).clone()))
            .collect();
        let delay = u64::try_from(s.lock_delay).unwrap_or(0);
        for e in &held {
            self.drop_lock(e, s.behavior == DELETE, delay);
        }
        // ruling: a query bound to the session goes with it, on every invalidation
        // (`http-api.md` §7.2: deleted "when the session is destroyed"; `query` recording).
        self.delete_session_queries(id);
        self.touch(Table::Sessions, &[WatchKey::Session(id.to_owned())]);
    }

    /// Invalidates the sessions of `node` that use the check `check`.
    // ruling: only `critical` invalidates (and a delete); `warning` does not — §4.6 leaves a
    // failing check's effect open, and critical is the status that fails a check (CAT-002).
    pub(crate) fn invalidate_check_sessions(&mut self, node: &str, check: &str) {
        let ids: Vec<String> = self
            .data()
            .check_sessions(node, check)
            .filter(|s| folds_equal(&s.node, node) && checks_of(s).any(|c| folds_equal(c, check)))
            .map(|s| s.id.clone())
            .collect();
        for id in ids {
            self.invalidate_session(&id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use unsu_structs::{HealthCheck, RegisterRequest, ServiceCheck};

    use super::*;
    use crate::data::{Snapshot, Store, write};
    use crate::restore::Restore;

    thread_local! {
        /// The checks that creates looked up on this thread.
        pub(super) static LOOKED_UP: Cell<usize> = const { Cell::new(0) };
    }

    /// `node` with the checks `ids` in `status`.
    fn checks(node: &str, ids: &[&str], status: &str) -> RegisterRequest {
        let check = |id: &&str| HealthCheck {
            check_id: (*id).into(),
            status: status.into(),
            ..HealthCheck::default()
        };
        RegisterRequest {
            node: node.into(),
            address: "192.0.2.51".into(),
            checks: Some(ids.iter().map(check).collect()),
            ..RegisterRequest::default()
        }
    }

    fn commit(store: &mut Store, f: impl FnOnce(&mut Write<'_>)) -> Snapshot {
        let mut w = write(store, store.snapshot().index() + 1).unwrap();
        f(&mut w);
        w.commit()
    }

    /// How many sessions a change of the check compares its name with.
    fn compared(snap: &Snapshot, node: &str, check: &str) -> usize {
        snap.check_sessions(node, check).count()
    }

    fn ids(snap: &Snapshot) -> Vec<&str> {
        snap.sessions().map(|s| s.id.as_str()).collect()
    }

    // req: ARC-6, KV-001
    #[test]
    fn a_create_looks_a_check_up_once() {
        // Each lookup compares the name of the node, which can be long.
        let mut store = Store::new();
        commit(&mut store, |w| {
            w.ensure_registration(&checks("n", &["a", "b"], "passing"))
                .unwrap();
            w.create_session(Session {
                id: "s".into(),
                node: "n".into(),
                checks: Some(["a", "A", "b", "a"].map(Into::into).to_vec()),
                node_checks: Some(vec!["B".into()]),
                ..Session::default()
            })
            .unwrap();
        });
        assert_eq!(LOOKED_UP.with(Cell::get), 2);
    }

    // M5-Q66.
    // req: ARC-6, CAT-001
    #[test]
    fn a_critical_check_finds_its_sessions() {
        // `own` and 40 000 more, which only a restore takes without their checks.
        let session = |id: &str, node: &str, own: &str| Session {
            id: id.into(),
            node: node.into(),
            node_checks: Some((0..40_000).map(|i| format!("x{i}")).collect()),
            checks: Some(vec![own.into()]),
            ..Session::default()
        };
        let mut restore = Restore::new();
        for node in ["n1", "n2"] {
            let all = checks(node, &["a", "b", "c", "K"], "passing");
            restore.register(all).unwrap();
        }
        // Replaced by the record after it.
        restore.session(session("s1", "n2", "b"));
        for (id, node, own) in [
            ("s1", "n1", "a"),
            ("s2", "N1", "A"),
            ("s3", "n1", "b"),
            ("s4", "n2", "a"),
            ("s5", "n1", "\u{212a}"),
        ] {
            restore.session(session(id, node, own));
        }
        let mut store = Store::new();
        restore.install(&mut store, 1).unwrap();
        let snap = commit(&mut store, |w| {
            let session = Session {
                id: "s6".into(),
                node: "n1".into(),
                service_checks: Some(vec![ServiceCheck {
                    id: "C".into(),
                    ..ServiceCheck::default()
                }]),
                ..Session::default()
            };
            let request = SessionRequest {
                op: "create".into(),
                session,
                ..SessionRequest::default()
            };
            w.session_apply(&request).unwrap();
        });
        for (node, check, want) in [
            ("n1", "other", 0),
            // Without an end, a node and a check could be cut elsewhere.
            ("n", "1a", 0),
            ("n2", "b", 0),
            ("n1", "x39999", 4),
            ("n1", "a", 2),
            ("N2", "A", 1),
            ("n1", "k", 1),
            ("n1", "c", 1),
        ] {
            assert_eq!(compared(&snap, node, check), want, "{node} {check}");
        }

        let critical = |node, id| checks(node, &[id], "critical");
        let snap = commit(&mut store, |w| {
            w.ensure_registration(&critical("n1", "other")).unwrap();
            w.ensure_registration(&critical("n2", "b")).unwrap();
        });
        assert_eq!(ids(&snap), ["s1", "s2", "s3", "s4", "s5", "s6"]);
        let snap = commit(&mut store, |w| {
            w.ensure_registration(&critical("n1", "a")).unwrap();
        });
        assert_eq!(ids(&snap), ["s3", "s4", "s5", "s6"]);
        let snap = commit(&mut store, |w| w.delete_check("N1", "k"));
        assert_eq!(ids(&snap), ["s3", "s4", "s6"]);
        let snap = commit(&mut store, |w| w.delete_node("n1"));
        assert_eq!(ids(&snap), ["s4"]);
        assert_eq!(compared(&snap, "n1", "x1"), 0);
        assert_eq!(compared(&snap, "n2", "x1"), 1);
        let snap = commit(&mut store, |w| w.invalidate_session("s4"));
        assert!(snap.sessions_by_check.is_empty());
    }

    // M5-Q66.
    // req: CAT-001
    #[test]
    fn a_shared_hash_ends_no_session() {
        let mut store = Store::new();
        let snap = commit(&mut store, |w| {
            for node in ["n1", "n2"] {
                w.ensure_registration(&checks(node, &["a"], "passing"))
                    .unwrap();
                w.data_mut().put_session(Arc::new(Session {
                    id: format!("on-{node}"),
                    node: node.into(),
                    checks: Some(vec!["a".into()]),
                    ..Session::default()
                }));
            }
            // As if the check `b` of `n1` had the hash of both.
            for id in ["on-n1", "on-n2"] {
                let entry = (check_hash("n1", "b"), id.into());
                w.data_mut().sessions_by_check.insert(entry);
            }
            let entry = (check_hash("n1", "a"), "on-n2".into());
            w.data_mut().sessions_by_check.insert(entry);
        });
        assert_eq!(compared(&snap, "n1", "b"), 2);
        let snap = commit(&mut store, |w| {
            w.ensure_registration(&checks("n1", &["b"], "critical"))
                .unwrap();
        });
        assert_eq!(ids(&snap), ["on-n1", "on-n2"]);
        let snap = commit(&mut store, |w| w.delete_check("n1", "a"));
        assert_eq!(ids(&snap), ["on-n2"]);
    }
}
