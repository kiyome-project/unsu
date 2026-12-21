//! Prepared queries (PQ-001; `http-api.md` §7.2).

use std::sync::Arc;

use unsu_structs::{PreparedQuery, PreparedQueryRequest};

use crate::catalog::stamp;
use crate::data::{Data, Write};
use crate::error::StateError;
use crate::table::Table;
use crate::watch::WatchKey;

/// A UUID's length: the ID lookup of an update or delete rejects anything else.
const ID_LEN: usize = 36;
const MAX_REGEXP_LEN: usize = 4096;
const REGEXP_SIZE_LIMIT: usize = 1 << 20;
const REGEXP_NEST_LIMIT: u32 = 250;
const NAME_PREFIX_MATCH: &str = "name_prefix_match";

fn is_template(q: &PreparedQuery) -> bool {
    !q.template.r#type.is_empty()
}

impl Data {
    /// The query with this ID, or else the one with exactly this name.
    #[must_use]
    pub fn prepared_query(&self, id_or_name: &str) -> Option<&Arc<PreparedQuery>> {
        self.queries.get(id_or_name).or_else(|| {
            let id = self.queries_by_name.get(id_or_name)?;
            self.queries.get(id)
        })
    }

    /// Drops `old`'s name entry, unless it maps to another query (a snapshot can hold two
    /// queries of one name).
    fn unindex_name(&mut self, old: &PreparedQuery) {
        if self.queries_by_name.get(&old.name) == Some(&old.id) {
            self.queries_by_name.remove(&old.name);
        }
    }

    /// Stores `query` under its ID with its name and session indexes,
    /// replacing the one there.
    pub(crate) fn put_query(&mut self, query: Arc<PreparedQuery>) {
        let id = query.id.clone();
        if let Some(old) = self.queries.get(&id).cloned() {
            self.unindex_name(&old);
            self.queries_by_session
                .remove(&(old.session.clone(), id.clone()));
        }
        if !query.name.is_empty() {
            self.queries_by_name.insert(query.name.clone(), id.clone());
        }
        if !query.session.is_empty() {
            self.queries_by_session
                .insert((query.session.clone(), id.clone()));
        }
        self.queries.insert(id, query);
    }

    /// All queries, by ID.
    pub fn prepared_queries(&self) -> impl Iterator<Item = &Arc<PreparedQuery>> {
        self.queries.values()
    }

    /// The template that answers a lookup of `name`: the one whose `Name`
    /// is the longest prefix of it; the template with the empty name matches
    /// every name and so comes last. Static queries are not templates.
    // ruling: precedence (§7.2 marks it *open*): the longest `Name` prefix wins, the empty-name
    // catch-all last. Names are unique, so there is no tie. The `Regexp` plays no part in the
    // choice: a name that matches the prefix but not the regexp still selects the template and
    // expands with empty captures (§7.2, recorded). The caller tries an exact static name first.
    // shortcut: a scan of all queries, not an index; index the templates by name when a cluster
    // with thousands of queries shows it.
    #[must_use]
    pub fn query_template_for(&self, name: &str) -> Option<&Arc<PreparedQuery>> {
        self.queries
            .values()
            .filter(|q| is_template(q) && name.starts_with(q.name.as_str()))
            .max_by_key(|q| q.name.len())
    }
}

/// Go's text for the regexp errors a template can hit.
// ruling: only "missing closing )" carries Go's text (recorded in `query.json`); any other syntax
// error says "error parsing regexp: " and the Rust parser's own description, not Go's.
fn go_regexp_error(re: &str, err: &regex::Error) -> String {
    let text = err.to_string();
    let why = if text.contains("unclosed group") {
        format!("missing closing ): `{re}`")
    } else {
        let last = text.lines().last().unwrap_or_default();
        format!("{}: `{re}`", last.trim_start_matches("error: "))
    };
    format!("Bad Regexp: error parsing regexp: {why}")
}

impl Write<'_> {
    /// Applies a `PreparedQuery.Apply` (`rpc.md` §5.1) by `Op`: `create`
    /// stores `Query` under its `ID` and answers it; `update` replaces the
    /// query of that `ID`; `delete` removes it (only the `ID` is read). The
    /// last two answer `""`.
    ///
    /// A create or update needs a `Name`, a template or a `Session`, a
    /// `Service.Service`, a `NearestN` of 0 or more, a session that exists,
    /// a `Template.Type` of `name_prefix_match` (or none) with a `Regexp`
    /// that compiles, a name no other query has (nor an ID), and at most one
    /// template without a name. An update that changes nothing moves no
    /// index; a bound query goes with its session
    /// ([`invalidate_session`](Self::invalidate_session)).
    ///
    /// # Errors
    /// [`StateError::InvalidQuery`], [`StateError::InvalidSession`],
    /// [`StateError::BadTemplate`], [`StateError::QueryNameAliases`],
    /// [`StateError::QueryTemplateEmptyName`],
    /// [`StateError::InvalidQueryId`] (create),
    /// [`StateError::QueryLookup`] and [`StateError::QueryNotFound`]
    /// (update, delete), or [`StateError::UnknownOperation`] for another
    /// `Op`.
    // ruling: the checks the endpoint makes before the Raft apply in the recordings ("Invalid
    // prepared query: ...", the non-existent update) are made here too, so one place holds them;
    // the RPC layer adds the "raft apply failed: " prefix §7.2 shows for the rest.
    // ruling: a delete of a name or any ID that is not 36 characters is the same lookup failure
    // as an update (§7.2 records it for update only); an empty-named query with a session and no
    // template is allowed more than once.
    // ruling: the Query's own `CreateIndex` and `ModifyIndex` in the request are ignored.
    pub fn prepared_query_apply(
        &mut self,
        req: &PreparedQueryRequest,
    ) -> Result<String, StateError> {
        let q = req.query.as_deref().cloned().unwrap_or_default();
        match req.op.as_str() {
            "create" => {
                self.validate_query(&q)?;
                if q.id.is_empty() || self.data().queries.contains_key(&q.id) {
                    return Err(StateError::InvalidQueryId(q.id));
                }
                let id = q.id.clone();
                self.put_query(q, None);
                Ok(id)
            }
            "update" => {
                let old = self.existing_query(&q.id)?;
                self.validate_query(&q)?;
                self.put_query(q, Some(&old));
                Ok(String::new())
            }
            "delete" => {
                let old = self.existing_query(&q.id)?;
                self.remove_query(&old);
                Ok(String::new())
            }
            op => Err(StateError::UnknownOperation {
                kind: "prepared query",
                op: op.to_owned(),
            }),
        }
    }

    fn existing_query(&self, id: &str) -> Result<Arc<PreparedQuery>, StateError> {
        if id.len() != ID_LEN {
            return Err(StateError::QueryLookup);
        }
        self.data()
            .queries
            .get(id)
            .cloned()
            .ok_or_else(|| StateError::QueryNotFound(id.to_owned()))
    }

    fn validate_query(&self, q: &PreparedQuery) -> Result<(), StateError> {
        if q.name.is_empty() && !is_template(q) && q.session.is_empty() {
            return Err(StateError::InvalidQuery(
                "Must be bound to a session".to_owned(),
            ));
        }
        if q.service.service.is_empty() {
            return Err(StateError::InvalidQuery(
                "Must provide a Service name to query".to_owned(),
            ));
        }
        let n = q.service.failover.nearest_n;
        if n < 0 {
            return Err(StateError::InvalidQuery(format!(
                "Bad NearestN '{n}', must be >= 0"
            )));
        }
        let data = self.data();
        if !q.session.is_empty() && !data.sessions.contains_key(&q.session) {
            return Err(StateError::InvalidSession(q.session.clone()));
        }
        if is_template(q) {
            let t = &q.template;
            if t.r#type != NAME_PREFIX_MATCH {
                return Err(StateError::BadTemplate(format!(
                    "Bad Template.Type '{}'",
                    t.r#type
                )));
            }
            // ruling: the apply runs on every replica, so compiling must be bounded and must
            // decide alike everywhere: a length cap, a compiled-size limit and a nesting limit,
            // all pure functions of the pattern. The cap and the text are unsu's; Go has no such
            // limit recorded.
            if t.regexp.len() > MAX_REGEXP_LEN {
                return Err(StateError::BadTemplate(format!(
                    "Bad Regexp: pattern longer than {MAX_REGEXP_LEN} bytes"
                )));
            }
            if !t.regexp.is_empty() {
                regex::RegexBuilder::new(&t.regexp)
                    .size_limit(REGEXP_SIZE_LIMIT)
                    .nest_limit(REGEXP_NEST_LIMIT)
                    .build()
                    .map_err(|e| StateError::BadTemplate(go_regexp_error(&t.regexp, &e)))?;
            }
        }
        if !q.name.is_empty() {
            let by_name = data
                .queries_by_name
                .get(&q.name)
                .is_some_and(|id| *id != q.id);
            if by_name || (q.name != q.id && data.queries.contains_key(&q.name)) {
                return Err(StateError::QueryNameAliases(q.name.clone()));
            }
        } else if is_template(q)
            && data
                .queries
                .values()
                .any(|o| o.id != q.id && o.name.is_empty() && is_template(o))
        {
            return Err(StateError::QueryTemplateEmptyName);
        }
        Ok(())
    }

    /// Stores `new` over `old`, unless it changes nothing.
    fn put_query(&mut self, mut new: PreparedQuery, old: Option<&PreparedQuery>) {
        if !stamp(&mut new, old, self.index()) {
            return;
        }
        let id = new.id.clone();
        self.data_mut().put_query(Arc::new(new));
        self.touch(Table::PreparedQueries, &[WatchKey::Query(id)]);
    }

    /// Removes `old` from the table and its indexes.
    pub(crate) fn remove_query(&mut self, old: &PreparedQuery) {
        let data = self.data_mut();
        data.queries.remove(&old.id);
        data.unindex_name(old);
        data.queries_by_session
            .remove(&(old.session.clone(), old.id.clone()));
        self.touch(Table::PreparedQueries, &[WatchKey::Query(old.id.clone())]);
    }

    /// Deletes the queries bound to the session `id`.
    pub(crate) fn delete_session_queries(&mut self, id: &str) {
        let bound: Vec<Arc<PreparedQuery>> = {
            let data = self.data();
            data.queries_by_session
                .range((id.to_owned(), String::new())..)
                .take_while(|(s, _)| s == id)
                .filter_map(|(_, q)| data.queries.get(q).cloned())
                .collect()
        };
        for q in &bound {
            self.remove_query(q);
        }
    }
}
