//! `Session.Get`, `Session.List`, `Session.NodeSessions` and `Session.Renew` (`rpc.md` §5.1).
//! Each watches table `Sessions` and reports its index (`http-api.md` §3.4.2).

use std::sync::Arc;

use kiyome_rpc::Reply;
use unsu_rpc::{Method, encode_reply};
use unsu_state::{Snapshot, Table, TableIndexFor as _};
use unsu_structs::{
    IndexedSessions, NodeSpecificRequest, QueryMeta, Session, SessionSpecificRequest,
};

use super::WithMeta as _;
use super::read::query_meta;
use crate::Server;

/// The sessions `found` in `s`, `None` when there are none, and the `Sessions` index.
// ruling: M4c-Q77: an empty list is nil, like Q67's KV rule.
fn listed<'a>(
    s: &Snapshot,
    found: impl Iterator<Item = &'a Arc<Session>>,
) -> (Option<Vec<Session>>, u64) {
    let list: Vec<Session> = found.map(|x| (**x).clone()).collect();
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
            .read(r.min_query_index, r.max_query_time, |s, set| {
                set.table(Table::Sessions);
                listed(s, s.session(session_id(r)).into_iter())
            })
            .await;
        reply(Method::SessionGet, sessions, &meta)
    }

    /// Every session, by ID.
    pub(super) async fn session_list(&self, r: &SessionSpecificRequest) -> Reply {
        let (sessions, meta) = self
            .read(r.min_query_index, r.max_query_time, |s, set| {
                set.table(Table::Sessions);
                listed(s, s.sessions())
            })
            .await;
        reply(Method::SessionList, sessions, &meta)
    }

    /// The sessions of `Node`, by ID.
    pub(super) async fn node_sessions(&self, r: &NodeSpecificRequest) -> Reply {
        let (sessions, meta) = self
            .read(r.min_query_index, r.max_query_time, |s, set| {
                set.table(Table::Sessions);
                listed(s, s.node_sessions(&r.node))
            })
            .await;
        reply(Method::SessionNodeSessions, sessions, &meta)
    }

    /// The session from this server's state, with `KnownLeader` false and `LastContact` 0 in
    /// every mode (ruling M4c-Q67, `rpc.md` §9.16 g).
    // shortcut: answered locally and without blocking; Task 17 sends it through the write lane.
    pub(super) fn session_renew(&self, r: &SessionSpecificRequest) -> Reply {
        let s = self.reader().snapshot();
        let (sessions, index) = listed(&s, s.session(session_id(r)).into_iter());
        reply(
            Method::SessionRenew,
            sessions,
            // ruling: M4c-Q57 (amended): at least 1.
            &query_meta(index.max(1), false, 0, ""),
        )
    }
}

fn reply(method: Method, sessions: Option<Vec<Session>>, meta: &QueryMeta) -> Reply {
    let reply = IndexedSessions {
        sessions,
        ..IndexedSessions::default()
    };
    encode_reply(method, &reply.with_meta(meta))
}
