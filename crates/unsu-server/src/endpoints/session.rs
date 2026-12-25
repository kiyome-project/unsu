//! `Session.Get`, `Session.List`, `Session.NodeSessions`, `Session.Renew` and `Session.Apply`
//! (`rpc.md` §5.1). The reads watch table `Sessions` and report its index (`http-api.md`
//! §3.4.2).

use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::{ErrorReply, Reply};
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{Snapshot, Table, TableIndexFor as _};
use unsu_structs::go::duration::{format_go, parse_go_signed};
use unsu_structs::go::quote;
use unsu_structs::{
    IndexedSessions, NodeSpecificRequest, QueryMeta, Session, SessionRequest,
    SessionSpecificRequest,
};

use super::read::query_meta;
use super::{
    APPLY_FAILED, Served, WithMeta as _, copied, encode_list, entry, failed, refused, unexpected,
};
use crate::Server;

/// The session TTL bounds without `session_ttl_min` (`server.md` §6.1).
const TTL_MIN: Duration = Duration::from_secs(10);
const TTL_MAX: Duration = Duration::from_hours(24);

/// How often a taken session or query ID is drawn again before the apply is left to refuse it.
// ruling: M4c-Q78 (sessions), Q133 (prepared queries)
pub(super) const DRAWS: usize = 16;

/// The sessions `found` in `s`, `None` when there are none, and the `Sessions` index.
// ruling: M4c-Q77: an empty list is nil, like Q67's KV rule.
fn listed<'a>(
    s: &Snapshot,
    found: impl Iterator<Item = &'a Arc<Session>>,
) -> (Option<Vec<Arc<Session>>>, u64) {
    let list: Vec<_> = found.cloned().collect();
    (
        (!list.is_empty()).then_some(list),
        s.table_index_for(&[Table::Sessions]),
    )
}

/// The session `Session` names, or `SessionID` when `Session` is empty.
fn session_id(r: &SessionSpecificRequest) -> &str {
    if r.session.is_empty() {
        &r.session_id
    } else {
        &r.session
    }
}

impl Server {
    /// One session; `Sessions` nil when unknown (`rpc.md` §3.1).
    pub(super) async fn session_get(&self, r: &SessionSpecificRequest) -> Reply {
        let (sessions, meta) = self
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
                set.table(Table::Sessions);
                listed(s, s.session(session_id(r)).into_iter())
            })
            .await;
        reply(Method::SessionGet, sessions, &meta).await
    }

    /// Every session, by ID.
    pub(super) async fn session_list(&self, r: &SessionSpecificRequest) -> Reply {
        let (sessions, meta) = self
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
                set.table(Table::Sessions);
                listed(s, s.sessions())
            })
            .await;
        reply(Method::SessionList, sessions, &meta).await
    }

    /// The sessions of `Node`, by ID.
    pub(super) async fn node_sessions(&self, r: &NodeSpecificRequest) -> Reply {
        let (sessions, meta) = self
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
                set.table(Table::Sessions);
                listed(s, s.node_sessions(&r.node))
            })
            .await;
        reply(Method::SessionNodeSessions, sessions, &meta).await
    }

    /// The session from the leader's state (followers forward the call like a write), with
    /// `KnownLeader` false and `LastContact` 0 in every mode (ruling M4c-Q67, `rpc.md` §9.16 g).
    /// A renew writes nothing; on the leader it restarts the session's timer, and only for a
    /// session the state holds (ruling M4d-Q49).
    pub(super) async fn session_renew(&self, r: &SessionSpecificRequest) -> Reply {
        let s = self.reader().snapshot();
        let found = s.session(session_id(r));
        if let Some(x) = found {
            let now = self.0.clock.monotonic();
            self.0.session_timers.arm(&x.id, &x.ttl, now);
        }
        let (sessions, index) = listed(&s, found.into_iter());
        reply(
            Method::SessionRenew,
            sessions,
            // ruling: M4c-Q57 (amended): at least 1.
            &query_meta(index.max(1), false, 0, ""),
        )
        .await
    }

    /// Creates a session under a new ID and answers the ID, or destroys one and answers `""`.
    /// The checks of `server.md` §6.1 refuse a request before its proposal (ruling M4c-Q66).
    pub(super) async fn session_apply(&self, mut r: SessionRequest) -> Served {
        let s = &r.session;
        // server.md §6.1, in its order.
        if r.op == "destroy" {
            if s.id.is_empty() {
                return Err(ErrorReply::from("Must provide ID".to_owned()).into());
            }
            // rpc.md §9.16 k: an unknown ID answers "" and moves no index.
            let id = s.id.as_str();
            let checked = self.propose_checked(entry(MessageType::Session, &r)?, |snap, _| {
                snap.session(id).map(drop).ok_or(())
            });
            let reply = match checked.await.map_err(|e| refused(APPLY_FAILED, e))? {
                Ok(committed) => {
                    self.0.session_timers.disarm(id);
                    answer(committed.applied)
                }
                Err(()) => encode_reply(Method::SessionApply, &""),
            };
            return Ok(reply?);
        }
        if r.op == "create" && s.node.is_empty() {
            return Err(ErrorReply::from("Must provide Node".to_owned()).into());
        }
        if r.op != "create" {
            let op = quote(&r.op);
            return Err(ErrorReply::from(format!("Invalid session operation {op}")).into());
        }
        // ruling: M4c-Q80: the Behavior and TTL checks are a create's; a destroy carries neither.
        if !matches!(s.behavior.as_str(), "" | "release" | "delete") {
            let b = &s.behavior;
            return Err(ErrorReply::from(format!("Invalid Behavior setting '{b}'")).into());
        }
        if !s.ttl.is_empty() {
            let ttl = parse_go_signed(&s.ttl)
                .map_err(|e| ErrorReply::from(format!("Session TTL '{}' invalid: {e}", s.ttl)))?;
            let min = self.0.config.session_ttl_min.unwrap_or(TTL_MIN);
            let nanos = |d: Duration| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
            if ttl != 0 && !(nanos(min)..=nanos(TTL_MAX)).contains(&ttl) {
                let (min, max) = (format_go(min), format_go(TTL_MAX));
                return Err(ErrorReply::from(format!(
                    "Invalid Session TTL '{ttl}', must be between [{min}={max}]"
                ))
                .into());
            }
        }
        // ruling: M4c-Q66: a new ID, drawn again while taken; a given one is ignored.
        let snap = self.reader().snapshot();
        r.session.id = std::iter::repeat_with(|| self.0.ids.generate().to_string())
            .take(DRAWS)
            .find(|id| snap.session(id).is_none())
            .unwrap_or_default();
        let committed = self.propose(entry(MessageType::Session, &r)?).await;
        let applied = committed.map_err(|e| refused(APPLY_FAILED, e))?.applied;
        if let Applied::Id(id) = &applied {
            // ruling: M4d-Q49, Q59: armed after the commit; idempotent with `activate`'s arming.
            let now = self.0.clock.monotonic();
            self.0.session_timers.arm(id, &r.session.ttl, now);
        }
        Ok(answer(applied)?)
    }
}

/// The reply of an applied `Session.Apply`: the ID, or the state's refusal.
fn answer(applied: Applied) -> Reply {
    match applied {
        Applied::Id(id) => encode_reply(Method::SessionApply, &id),
        // rpc.md §9.12; ruling: M4c-Q65.
        Applied::Error(text) => Err(failed(APPLY_FAILED, text)),
        other => Err(unexpected(&other)),
    }
}

async fn reply(method: Method, sessions: Option<Vec<Arc<Session>>>, meta: &QueryMeta) -> Reply {
    encode_list(method, sessions, copied, |sessions| {
        let reply = IndexedSessions {
            sessions,
            ..IndexedSessions::default()
        };
        reply.with_meta(meta)
    })
    .await
}
