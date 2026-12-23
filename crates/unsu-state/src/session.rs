//! Sessions and their invalidation (KV-001; `http-api.md` §4.5, §4.6).

use std::sync::Arc;

use unsu_structs::go::duration::parse_go_signed;
use unsu_structs::{DirEntry, Session, SessionRequest};

use crate::catalog::{CRITICAL, exact_key, folds_equal, key, node_key};
use crate::data::{Data, Write};
use crate::error::StateError;
use crate::table::Table;
use crate::watch::WatchKey;

const RELEASE: &str = "release";
const DELETE: &str = "delete";
// shortcut: the TTL bounds are Consul's defaults (`[10s=24h0m0s]` in the recorded text), not
// read from `session_ttl_min`; take them from the config when the server wires it (M4).
const MIN_TTL: i64 = 10_000_000_000;
const MAX_TTL: i64 = 24 * 3_600_000_000_000;

/// Every check ID `session` uses: its `NodeChecks`, the IDs of its
/// `ServiceChecks` and the legacy `Checks`, all checks of its node.
// ruling: the legacy `Checks` list counts as node checks — a create body's `Checks` came back as
// `NodeChecks` (`session` recording, create-full); a snapshot from an older writer may carry it.
// ruling: a `ServiceChecks` ID is a check ID on the session's node; `Namespace` is ignored (no
// namespaces in Phase 1).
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

    /// Stores `session` under its ID with its node index, replacing the one
    /// there.
    pub(crate) fn put_session(&mut self, session: Arc<Session>) {
        let id = session.id.clone();
        if let Some(old) = self.sessions.get(&id) {
            self.sessions_by_node.remove(&exact_key(&old.node, &id));
        }
        self.sessions_by_node.insert(exact_key(&session.node, &id));
        self.sessions.insert(id, session);
    }

    /// The sessions of `node`, by ID.
    pub fn node_sessions<'a>(&'a self, node: &'a str) -> impl Iterator<Item = &'a Arc<Session>> {
        let node = node_key(node);
        self.sessions_by_node
            .range((node.clone(), String::new())..)
            .take_while(move |(n, _)| *n == node)
            .filter_map(|(_, id)| self.sessions.get(id))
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
    /// [`StateError::MissingCheckRegistration`],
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
        for id in checks_of(&s) {
            // In any spelling (server.md §5.6).
            match self.data().checks.get(&key(&s.node, id)) {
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
        let data = self.data_mut();
        let Some(s) = data.sessions.remove(id) else {
            return;
        };
        self.prune_lock_delays();
        let data = self.data_mut();
        data.sessions_by_node.remove(&exact_key(&s.node, id));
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
            .node_sessions(node)
            .filter(|s| checks_of(s).any(|c| folds_equal(c, check)))
            .map(|s| s.id.clone())
            .collect();
        for id in ids {
            self.invalidate_session(&id);
        }
    }
}
