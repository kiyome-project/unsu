//! Prepared queries (PQ-001; `http-api.md` §7.2).

use std::sync::Arc;

use regex::Regex;
use regex_syntax::ast::{self, Ast, ClassSetBinaryOp, ClassSetItem};
use unsu_structs::{PreparedQuery, PreparedQueryRequest};

use crate::catalog::stamp;
use crate::data::{Data, Write};
use crate::error::StateError;
use crate::table::Table;
use crate::watch::WatchKey;

/// A UUID's length: the ID lookup of an update or delete rejects anything else.
const ID_LEN: usize = 36;
pub(crate) const MAX_REGEXP_LEN: usize = 4096;
/// The compiled size of a `Regexp`, in bytes: as much as one of a filter has, but not the constant
/// of `kiyome-bexpr`, whose next version could change it.
const REGEXP_SIZE_LIMIT: usize = 68 << 10;
pub(crate) const REGEXP_NEST_LIMIT: u32 = 250;
const REGEXP_GROUPS_MAX: usize = 32;
/// What a set that can be anything counts as, such as `\p{Any}`: the crate looks at each of its
/// code points to find the other case, but skips those above the last letter quickly.
const REGEXP_WIDE: u32 = 1 << 18;
/// Less than five wide sets: one takes 2 ms with `(?i)`, and the slowest `Regexp` found within this
/// limit took 12 ms to compile.
const REGEXP_FOLDS_MAX: u32 = 5 * REGEXP_WIDE - 1;
/// The longest name matched against a `Regexp`, in bytes: a DNS name has no more. A name of 1 KiB
/// took up to 34 ms within the other limits, one of this length up to 4 ms.
// ruling: M5-Q69
const REGEXP_NAME_MAX: usize = 253;
const NAME_PREFIX_MATCH: &str = "name_prefix_match";

fn is_template(q: &PreparedQuery) -> bool {
    !q.template.r#type.is_empty()
}

/// What follows `prefix` in `name`, without regard to ASCII case (`dns.md` §27).
fn after_prefix<'a>(name: &'a str, prefix: &str) -> Option<&'a str> {
    let (start, rest) = name.split_at_checked(prefix.len())?;
    start.eq_ignore_ascii_case(prefix).then_some(rest)
}

/// Compiles a template's `Regexp` within the limits, for the apply and the expansion alike. The
/// error is what follows `Bad Regexp: `.
///
/// Replicated semantics: every server decides by these limits, all pure functions of the pattern,
/// whether an entry applies. A change needs a migration plan for mixed-version clusters, as a
/// change of [`fold`](crate::fold) does.
// ruling: M4c-Q144, M5-Q69: the limits and their texts are unsu's. The search for the groups of a
// match takes time by their number and by the size, so both have a limit; the build takes it by
// the sets.
pub(crate) fn compile_regexp(re: &str) -> Result<Regex, String> {
    if re.len() > MAX_REGEXP_LEN {
        return Err(format!("pattern longer than {MAX_REGEXP_LEN} bytes"));
    }
    let pattern = with_ascii_classes(re);
    // The build finds the other case of each set before it knows any size: 2 s in 4096 bytes.
    let ast = ast::parse::ParserBuilder::new()
        .nest_limit(REGEXP_NEST_LIMIT)
        .build()
        .parse(&pattern);
    // One that does not parse does not build either: that gives the text.
    if ast.is_ok_and(|ast| ast::visit(&ast, Folds::default()).is_err()) {
        return Err("pattern has too many wide character classes".into());
    }
    let regexp = regex::RegexBuilder::new(&pattern)
        .size_limit(REGEXP_SIZE_LIMIT)
        .nest_limit(REGEXP_NEST_LIMIT)
        .build()
        .map_err(|e| match e {
            regex::Error::CompiledTooBig(max) => {
                format!("pattern compiles to more than {max} bytes")
            }
            e => go_regexp_error(re, &e),
        })?;
    // The first is the whole match.
    if regexp.captures_len() > REGEXP_GROUPS_MAX + 1 {
        return Err(format!("pattern has more than {REGEXP_GROUPS_MAX} groups"));
    }
    Ok(regexp)
}

/// Counts the code points whose other case the crate looks up when it compiles a pattern with
/// `(?i)`, rather too many than too few, and fails above [`REGEXP_FOLDS_MAX`]. It looks them up for
/// each `\p`, each pair of brackets, inner ones too, and each set operation. Single characters are
/// not counted. Without `(?i)` the count is the same.
#[derive(Default)]
pub(crate) struct Folds {
    /// The size of each set that is open, the innermost last.
    sets: Vec<u32>,
    count: u32,
}

impl Folds {
    fn add(&mut self, size: u32) {
        if let Some(set) = self.sets.last_mut() {
            *set += size;
        }
    }

    fn fold(&mut self, size: u32) -> Result<(), ()> {
        self.count += size;
        if self.count > REGEXP_FOLDS_MAX {
            return Err(());
        }
        Ok(())
    }
}

impl ast::Visitor for Folds {
    type Output = ();
    type Err = ();

    fn finish(self) -> Result<(), ()> {
        Ok(())
    }

    fn visit_pre(&mut self, ast: &Ast) -> Result<(), ()> {
        if let Ast::ClassBracketed(_) = ast {
            self.sets.push(0);
        }
        Ok(())
    }

    fn visit_post(&mut self, ast: &Ast) -> Result<(), ()> {
        match ast {
            Ast::ClassUnicode(_) => self.fold(REGEXP_WIDE),
            Ast::ClassBracketed(_) => {
                let size = self.sets.pop().unwrap_or_default();
                self.fold(size)
            }
            _ => Ok(()),
        }
    }

    fn visit_class_set_item_pre(&mut self, item: &ClassSetItem) -> Result<(), ()> {
        if let ClassSetItem::Bracketed(_) = item {
            self.sets.push(0);
        }
        Ok(())
    }

    fn visit_class_set_item_post(&mut self, item: &ClassSetItem) -> Result<(), ()> {
        match item {
            ClassSetItem::Range(r) => {
                let size = u32::from(r.end.c).saturating_sub(r.start.c.into());
                self.add(size.min(REGEXP_WIDE));
            }
            ClassSetItem::Ascii(class) if class.negated => self.add(REGEXP_WIDE),
            ClassSetItem::Unicode(_) => {
                self.fold(REGEXP_WIDE)?;
                self.add(REGEXP_WIDE);
            }
            ClassSetItem::Bracketed(set) => {
                let size = self.sets.pop().unwrap_or_default();
                self.fold(size)?;
                self.add(if set.negated { REGEXP_WIDE } else { size });
            }
            _ => {}
        }
        Ok(())
    }

    fn visit_class_set_binary_op_post(&mut self, _: &ClassSetBinaryOp) -> Result<(), ()> {
        // Both sides, which are part of the open set.
        self.fold(self.sets.last().copied().unwrap_or_default())
    }
}

/// `re` with the classes of Go, `\w`, `\d`, `\s` and `\b`, that know ASCII only (http-api.md
/// §9.25). Those of the crate know Unicode, and one `\w` of it has 50 KiB.
fn with_ascii_classes(re: &str) -> String {
    let mut out = String::with_capacity(re.len());
    let mut chars = re.chars();
    while let Some(c) = chars.next() {
        let escaped = if c == '\\' { chars.next() } else { None };
        match escaped {
            Some('d') => out.push_str("[0-9]"),
            Some('D') => out.push_str("[^0-9]"),
            Some('w') => out.push_str("[0-9A-Za-z_]"),
            Some('W') => out.push_str("[^0-9A-Za-z_]"),
            Some('s') => out.push_str(r"[\t\n\f\r ]"),
            Some('S') => out.push_str(r"[^\t\n\f\r ]"),
            Some('b') => out.push_str(r"(?-u:\b)"),
            Some('B') => out.push_str(r"(?-u:\B)"),
            escaped => {
                out.push(c);
                out.extend(escaped);
            }
        }
    }
    out
}

/// The most bytes an expansion may add over the template's own string bytes.
// ruling: M4c-Q144
pub const EXPANSION_GROWTH_MAX: usize = 64 << 10;

/// `query` with its template's variables filled from `name` (`http-api.md` §7.2, ruling
/// M4c-Q135): `${name.full}` is `name`, `${name.prefix}` the template's `Name`,
/// `${name.suffix}` the rest of `name`, `${match(N)}` capture group N of `Regexp` against
/// `name`, `""` for a group that did not match or a `name` the regexp does not match. Every
/// string of `Service` is expanded: `Service`, `Near`, `Peer`, `SamenessGroup`, each of `Tags`,
/// `IgnoreCheckIDs` and `Failover.Datacenters`, and the values of `NodeMeta` and `ServiceMeta`;
/// any other `${...}` stays as written. `RemoveEmptyTags` drops the tags that expand to `""`.
/// A query that is not a template is returned as it is.
///
/// # Errors
/// [`StateError::QueryExpansionTooLarge`] when the expansion would add more than
/// [`EXPANSION_GROWTH_MAX`] bytes over the template's own (ruling M4c-Q144); nothing past that
/// is allocated. [`StateError::QueryNameTooLong`] for a `name` over 253 bytes with a `Regexp`
/// (ruling M5-Q69).
// ruling: the text is scanned once, so a value put in is never expanded again; a group number
// the regexp does not have gives "" like a group that did not match.
// shortcut: the regexp is compiled on every expansion, in up to 16 ms; keep it with the query if
// executions show it.
pub fn expand_query(query: &PreparedQuery, name: &str) -> Result<PreparedQuery, StateError> {
    let mut q = query.clone();
    if !is_template(query) {
        return Ok(q);
    }
    let t = &query.template;
    if !t.regexp.is_empty() && name.len() > REGEXP_NAME_MAX {
        return Err(StateError::QueryNameTooLong(REGEXP_NAME_MAX));
    }
    // One that does not compile matches nothing: only a restored snapshot can hold it (ruling
    // M4c-Q144).
    let regexp = (!t.regexp.is_empty())
        .then(|| compile_regexp(&t.regexp).ok())
        .flatten();
    let captures = regexp.as_ref().and_then(|re| re.captures(name));
    let suffix = after_prefix(name, &query.name).unwrap_or_default();
    let var = |v: &str| -> Option<&str> {
        Some(match v {
            "name.full" => name,
            "name.prefix" => &query.name,
            "name.suffix" => suffix,
            _ => {
                let n = v.strip_prefix("match(")?.strip_suffix(')')?;
                // ruling: M4c-Q145: ASCII digits only, so `${match(+1)}` stays as written.
                let n: usize = n
                    .bytes()
                    .all(|b| b.is_ascii_digit())
                    .then(|| n.parse().ok())??;
                let group = captures.as_ref().and_then(|c| c.get(n));
                group.map_or("", |m| m.as_str())
            }
        })
    };
    // The bytes still allowed over the template's own; a value shorter than its token gives
    // the difference back.
    let mut budget = EXPANSION_GROWTH_MAX;
    let mut fill = |s: &mut String| -> Result<(), StateError> {
        *s = expand(s, &var, &mut budget)?;
        Ok(())
    };
    let s = &mut q.service;
    for field in [
        &mut s.service,
        &mut s.near,
        &mut s.peer,
        &mut s.sameness_group,
    ] {
        fill(field)?;
    }
    let lists = [
        &mut s.tags,
        &mut s.ignore_check_i_ds,
        &mut s.failover.datacenters,
    ];
    for item in lists.into_iter().flatten().flatten() {
        fill(item)?;
    }
    for value in [&mut s.node_meta, &mut s.service_meta]
        .into_iter()
        .flatten()
        .flat_map(|m| m.values_mut())
    {
        fill(value)?;
    }
    if t.remove_empty_tags
        && let Some(tags) = &mut s.tags
    {
        tags.retain(|tag| !tag.is_empty());
    }
    Ok(q)
}

/// `text` with each `${v}` for which `var` gives a value replaced by it, in one pass, each
/// replacement charged to `budget` before it is written.
// The `}` after a `${` is searched once and kept until the scan passes it,
// so a text of many `${` without a `}` costs linear time, not a search per `${`.
fn expand<'a>(
    text: &str,
    var: &impl Fn(&str) -> Option<&'a str>,
    budget: &mut usize,
) -> Result<String, StateError> {
    let mut out = String::with_capacity(text.len());
    let mut done = 0;
    // The first `}` at or after the last search, `text.len()` for none; 0 before any search.
    let mut close = 0;
    while let Some(start) = text
        .get(done..)
        .and_then(|t| t.find("${"))
        .map(|i| done + i)
    {
        out.push_str(text.get(done..start).unwrap_or_default());
        let from = start + 2;
        if close < from {
            close = close_from(text, from);
        }
        let end = close;
        let filled = text
            .get(from..end)
            .filter(|_| end < text.len())
            .and_then(var);
        if let Some(value) = filled {
            // `${`, the variable and `}`.
            let token = end - start + 1;
            *budget = (*budget + token)
                .checked_sub(value.len())
                .ok_or(StateError::QueryExpansionTooLarge(EXPANSION_GROWTH_MAX))?;
            out.push_str(value);
            done = end + 1;
        } else {
            out.push_str("${");
            done = from;
        }
    }
    out.push_str(text.get(done..).unwrap_or_default());
    Ok(out)
}

/// The position of the first `}` in `text` at or after `from`, or `text.len()`.
fn close_from(text: &str, from: usize) -> usize {
    let end = text
        .get(from..)
        .and_then(|t| t.find('}'))
        .map_or(text.len(), |i| from + i);
    #[cfg(test)]
    tests::SCANNED.with(|s| s.set(s.get() + (end + 1).min(text.len()) - from));
    end
}

impl Data {
    /// The query with this ID, or else the one with this name in any case.
    #[must_use]
    pub fn prepared_query(&self, id_or_name: &str) -> Option<&Arc<PreparedQuery>> {
        let named = || self.queries_with_name(id_or_name).next();
        // The empty name is that of a template for all names, and finds nothing by itself.
        (self.queries.get(id_or_name)).or_else(|| named().filter(|q| !q.name.is_empty()))
    }

    /// The queries whose name differs from `name` in ASCII case at most (`http-api.md` §7.2), by ID.
    /// Only a snapshot from before M6-Q37 can bring more than one, and every server finds the same
    /// one first, however the snapshot was ordered.
    ///
    /// Replicated semantics: servers that compare otherwise refuse different entries of the log, so
    /// a change here needs a migration plan, as a log-format change does (M4c-Q11).
    fn queries_with_name(&self, name: &str) -> impl Iterator<Item = &Arc<PreparedQuery>> + use<'_> {
        let name = name.to_ascii_lowercase();
        self.queries_by_name
            .range((name.clone(), String::new())..)
            .take_while(move |(n, _)| *n == name)
            .filter_map(|(_, id)| self.queries.get(id))
    }

    fn unindex_name(&mut self, old: &PreparedQuery) {
        self.queries_by_name
            .remove(&(old.name.to_ascii_lowercase(), old.id.clone()));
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
        if !query.name.is_empty() || is_template(&query) {
            self.queries_by_name
                .insert((query.name.to_ascii_lowercase(), id.clone()));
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
    // Without regard to ASCII case, and the `Regexp` plays no part (`dns.md` §27): a name that does
    // not match it expands with empty captures (§7.2). The caller tries a static name first.
    // ruling: M6-Q37: of two names of one length, which only a snapshot can bring, the first by ID.
    #[must_use]
    pub fn query_template_for(&self, name: &str) -> Option<&Arc<PreparedQuery>> {
        let prefixes = (0..=name.len()).rev().filter_map(|len| name.get(..len));
        prefixes
            .flat_map(|prefix| self.queries_with_name(prefix))
            .find(|q| is_template(q))
    }

    /// The query `id_or_name` names, as `PreparedQuery.Execute` and `Explain` run it (ruling
    /// M4c-Q134): the query with that ID as stored, else the static query with that name, else
    /// the [template](Self::query_template_for) for it, expanded with [`expand_query`];
    /// `None` when nothing matches.
    ///
    /// # Errors
    /// [`StateError::QueryTemplateById`], or the expansion's refusal (ruling M4c-Q144).
    pub fn resolve_query(&self, id_or_name: &str) -> Result<Option<PreparedQuery>, StateError> {
        if let Some(q) = self.queries.get(id_or_name) {
            // ruling: M8-Q29
            if is_template(q) {
                return Err(StateError::QueryTemplateById);
            }
            return Ok(Some((**q).clone()));
        }
        let found = self.query_named(id_or_name);
        found.map(|q| expand_query(q, id_or_name)).transpose()
    }

    /// The query that [`resolve_query`](Self::resolve_query) copies for `id_or_name`, as stored, and
    /// whether it compiles a `Regexp` for that, which can take some 16 ms.
    #[must_use]
    pub fn query_for(&self, id_or_name: &str) -> Option<(&Arc<PreparedQuery>, bool)> {
        if let Some(q) = self.queries.get(id_or_name) {
            return Some((q, false));
        }
        let q = self.query_named(id_or_name)?;
        Some((q, is_template(q) && !q.template.regexp.is_empty()))
    }

    /// The static query `name`, else the template for it.
    fn query_named(&self, name: &str) -> Option<&Arc<PreparedQuery>> {
        self.queries_with_name(name)
            .find(|q| !is_template(q))
            .or_else(|| self.query_template_for(name))
    }

    /// What [`Write::prepared_query_apply`] refuses `req` with on this state, without writing;
    /// the apply calls it first.
    ///
    /// # Errors
    /// The apply's refusal.
    pub fn check_prepared_query(&self, req: &PreparedQueryRequest) -> Result<(), StateError> {
        self.checked_query(req).map(drop)
    }

    /// [`check_prepared_query`](Self::check_prepared_query), giving the query an update or
    /// delete replaces.
    fn checked_query(
        &self,
        req: &PreparedQueryRequest,
    ) -> Result<Option<Arc<PreparedQuery>>, StateError> {
        let default = PreparedQuery::default();
        let q = req.query.as_deref().unwrap_or(&default);
        match req.op.as_str() {
            "create" => {
                self.validate_query(q)?;
                if q.id.is_empty() || self.queries.contains_key(&q.id) {
                    return Err(StateError::InvalidQueryId(q.id.clone()));
                }
                Ok(None)
            }
            "update" => {
                let old = self.existing_query(&q.id)?;
                self.validate_query(q)?;
                Ok(Some(old))
            }
            "delete" => self.existing_query(&q.id).map(Some),
            op => Err(StateError::UnknownOperation {
                kind: "prepared query",
                op: op.to_owned(),
            }),
        }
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
    format!("error parsing regexp: {why}")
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
    // ruling: M4c-Q133: the checks are [`Data::check_prepared_query`], which the endpoint runs
    // before proposing; what reaches the apply and fails gets the RPC layer's "raft apply failed: "
    // prefix.
    // ruling: a delete of a name or any ID that is not 36 characters is the same lookup failure
    // as an update (§7.2 records it for update only); an empty-named query with a session and no
    // template is allowed more than once.
    // ruling: the Query's own `CreateIndex` and `ModifyIndex` in the request are ignored.
    pub fn prepared_query_apply(
        &mut self,
        req: &PreparedQueryRequest,
    ) -> Result<String, StateError> {
        let old = self.data().checked_query(req)?;
        let q = req.query.as_deref().cloned().unwrap_or_default();
        match (req.op.as_str(), old) {
            ("create", None) => {
                let id = q.id.clone();
                self.put_query(q, None);
                Ok(id)
            }
            ("update", Some(old)) => {
                self.put_query(q, Some(&old));
                Ok(String::new())
            }
            ("delete", Some(old)) => {
                self.remove_query(&old);
                Ok(String::new())
            }
            // `checked_query` gives no other pair; refused, so nothing is written.
            (op, _) => Err(StateError::UnknownOperation {
                kind: "prepared query",
                op: op.to_owned(),
            }),
        }
    }
}

impl Data {
    fn existing_query(&self, id: &str) -> Result<Arc<PreparedQuery>, StateError> {
        if id.len() != ID_LEN {
            return Err(StateError::QueryLookup);
        }
        self.queries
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
        let data = self;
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
            if !t.regexp.is_empty() {
                compile_regexp(&t.regexp)
                    .map_err(|e| StateError::BadTemplate(format!("Bad Regexp: {e}")))?;
            }
        }
        if !q.name.is_empty() {
            let by_name = data.queries_with_name(&q.name).any(|o| o.id != q.id);
            if by_name || (q.name != q.id && data.queries.contains_key(&q.name)) {
                return Err(StateError::QueryNameAliases(q.name.clone()));
            }
        } else if is_template(q) && data.queries_with_name("").any(|o| o.id != q.id) {
            return Err(StateError::QueryTemplateEmptyName);
        }
        Ok(())
    }
}

impl Write<'_> {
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

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    thread_local! {
        /// The bytes the `}` searches of [`expand`] read on this thread.
        pub(super) static SCANNED: Cell<usize> = const { Cell::new(0) };
    }

    // req: PQ-001, ARC-6
    #[test]
    fn expansion_scans_each_byte_once() {
        // About 3.9 MiB of `${`, then `${x}`: each `${` but the last runs to
        // the same `}`, which a search per `${` would read about 2 million times.
        let opens = "${".repeat(2_044_723);
        let var = |v: &str| (v == "x").then_some("y");
        for (text, want) in [
            (opens.clone(), opens.clone()),
            (format!("{opens}${{x}}"), format!("{opens}y")),
        ] {
            SCANNED.with(|s| s.set(0));
            let mut budget = EXPANSION_GROWTH_MAX;
            assert_eq!(expand(&text, &var, &mut budget).unwrap(), want);
            let scanned = SCANNED.with(Cell::get);
            assert!(scanned <= text.len(), "{scanned} of {}", text.len());
        }
    }
}
