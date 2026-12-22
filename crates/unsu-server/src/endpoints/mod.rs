//! The RPC endpoints (`rpc.md` §5.1): the datacenter check, the route to the leader
//! (`rpc.md` §9.3, §9.4), then the method.

mod kvs;
mod read;
mod session;
mod txn;

use kiyome_codec::Options;
use kiyome_rpc::{CallError, ErrorReply, Reply};
use kiyome_state::WatchSet;
use serde::Serialize;
use tokio::time::Instant;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{
    Class, FORWARDED, Method, NO_LEADER, NO_PATH, Request, status_leader_reply, status_peers_reply,
};
use unsu_state::{Snapshot, Table};
use unsu_structs::QueryMeta;

use crate::forward::Leader;
use crate::{ProposeError, Server};
use read::{WithMeta, block, query_meta, wait_time};

/// Why an endpoint did not answer: the leadership moved under it, so the call is routed
/// again, or its error reply.
pub(crate) enum Refusal {
    NotLeader,
    Reply(ErrorReply),
}

impl From<ErrorReply> for Refusal {
    fn from(e: ErrorReply) -> Self {
        Self::Reply(e)
    }
}

/// An endpoint's answer.
type Served = Result<Vec<u8>, Refusal>;

/// `rpc.md` §9.3: after the hold, with the empty-map body; the stream stays open.
fn no_leader() -> Reply {
    Err(ErrorReply::from(NO_LEADER))
}

impl Server {
    /// Answers `request`. `body` is the request as it came, kept for forwarding.
    pub(crate) async fn handle(&self, request: Request, body: Vec<u8>) -> Reply {
        // ruling: M4c-Q56: before anything else; empty or missing is local (rpc.md §9.16 h).
        let dc = request.datacenter();
        if !dc.is_empty() && dc != self.0.config.datacenter {
            return Err(ErrorReply::from(NO_PATH.to_owned()));
        }
        // ruling: M4c-Q61, Q72: the hold runs from the call's arrival.
        let deadline = Instant::now() + self.0.config.performance.rpc_hold_timeout;
        let method = request.method();
        let options = request.read_options();
        match method.class() {
            // rpc.md §9.3: answered at once, with or without a leader.
            Class::Status => return local(self.serve(&request).await),
            // ruling: M4c-Q59, Q73: here, once this server has state.
            Class::Read if options.is_some_and(|o| o.allow_stale) => {
                if self.0.machine.applied().is_none() && !self.await_synced(deadline).await {
                    return no_leader();
                }
                return local(self.serve(&request).await);
            }
            Class::Read | Class::Write => {}
        }
        let consistent = options.is_some_and(|o| o.require_consistent);
        loop {
            let seen = self.0.raft.metrics().borrow().clone();
            let hold = deadline.saturating_duration_since(Instant::now());
            match self.await_leader(hold).await {
                None => return no_leader(),
                Some(Leader::Other(addr)) => {
                    let blocking = options.is_some_and(|o| o.min_query_index > 0);
                    return self.forward(&addr, method, &body, blocking).await;
                }
                // ruling: M4c-Q59: a consistent read after a confirmed leadership.
                Some(Leader::Me) if !consistent || self.linearizable(deadline).await => {
                    match self.serve(&request).await {
                        Ok(reply) => return Ok(reply),
                        Err(Refusal::Reply(e)) => return Err(e),
                        Err(Refusal::NotLeader) => {}
                    }
                }
                Some(Leader::Me) => {}
            }
            // ruling: M4c-Q72: tried again on the next change of the metrics.
            if !self.moved(&seen, deadline).await {
                return no_leader();
            }
        }
    }

    /// Whether `ensure_linearizable` confirmed this server's leadership before `deadline`.
    async fn linearizable(&self, deadline: Instant) -> bool {
        let confirmed = tokio::time::timeout_at(deadline, self.0.raft.ensure_linearizable());
        matches!(confirmed.await, Ok(Ok(_)))
    }

    /// The leader's reply to the client's `body`, or the call's failure with one prefix
    /// (`rpc.md` §9.4, ruling M4c-Q60).
    async fn forward(&self, addr: &str, method: Method, body: &[u8], blocking: bool) -> Reply {
        let called = self
            .0
            .forward
            .call(addr, method.name(), body, blocking)
            .await;
        called.map_err(|e| {
            let text = match e {
                CallError::Remote(text) => text,
                other => other.to_string(),
            };
            ErrorReply::from(format!("{FORWARDED}{text}"))
        })
    }

    /// Runs `request`'s method on this server.
    async fn serve(&self, request: &Request) -> Served {
        match request {
            Request::StatusLeader(_) => Ok(status_leader_reply(self.leader_addr().as_deref())),
            Request::StatusPeers(_) => Ok(status_peers_reply(&self.peers())),
            Request::KvsGet(r) => Ok(self.kvs_get(r).await?),
            Request::KvsList(r) => Ok(self.kvs_list(r).await?),
            Request::KvsListKeys(r) => Ok(self.kvs_list_keys(r).await?),
            Request::KvsApply(r) => self.kvs_apply(r).await,
            Request::SessionGet(r) => Ok(self.session_get(r).await?),
            Request::SessionList(r) => Ok(self.session_list(r).await?),
            Request::SessionNodeSessions(r) => Ok(self.node_sessions(r).await?),
            Request::SessionRenew(r) => Ok(self.session_renew(r)?),
            Request::SessionApply(r) => self.session_apply((**r).clone()).await,
            Request::TxnApply(r) => self.txn_apply(r).await,
        }
    }

    /// Runs a read with the blocking of `min_index` and `max_query_time` (ruling M4c-Q58),
    /// and gives its answer with the query meta.
    async fn read<T>(
        &self,
        min_index: u64,
        max_query_time: i64,
        mut run: impl FnMut(&Snapshot, &mut WatchSet<Table>) -> (T, u64),
    ) -> (T, QueryMeta) {
        let wait = wait_time(max_query_time, &*self.0.rng);
        // ruling: M4c-Q57 (amended): at least 1, as a fresh cluster shows (http-api.md
        // §3.4.2), so a read blocked on a table never written waits instead of spinning.
        let at_least_1 = |s: &Snapshot, set: &mut WatchSet<Table>| {
            let (answer, index) = run(s, set);
            (answer, index.max(1))
        };
        let (answer, index) = block(&self.reader(), min_index, wait, at_least_1).await;
        let (known_leader, last_contact) = self.contact_meta();
        // rpc.md §9.16 g: `ConsistencyLevel` "" in every mode; ruling: M4c-Q62.
        (answer, query_meta(index, known_leader, last_contact, ""))
    }
}

/// The prefix of a state refusal of `KVS.Apply` (`rpc.md` §9.12; ruling M4c-Q65).
pub(crate) const RAFT_APPLY_FAILED: &str = "raft apply failed: ";
/// The prefix of a state refusal of `Session.Apply` (`rpc.md` §9.12; ruling M4c-Q65).
pub(crate) const APPLY_FAILED: &str = "apply failed: ";

/// The Raft entry of `request`: the type byte, then its msgpack body.
fn entry<T: Serialize>(kind: MessageType, request: &T) -> Result<Vec<u8>, ErrorReply> {
    let mut entry = vec![kind.id()];
    let body = kiyome_codec::to_vec_with(request, Options::consul())
        .map_err(|e| ErrorReply::from(e.to_string()))?;
    entry.extend(body);
    Ok(entry)
}

/// The answer of a call served without the leader route: `Status.*` and stale reads, which
/// never propose.
fn local(served: Served) -> Reply {
    served.or_else(|r| match r {
        Refusal::Reply(e) => Err(e),
        Refusal::NotLeader => no_leader(),
    })
}

/// A failed proposal: [`Refusal::NotLeader`] is routed again, the rest is answered with
/// `prefix` (ruling M4c-Q65).
fn refused(prefix: &str, e: ProposeError) -> Refusal {
    match e {
        ProposeError::NotLeader { .. } => Refusal::NotLeader,
        e => Refusal::Reply(failed(prefix, e)),
    }
}

/// `prefix` and `e`, as an endpoint error.
fn failed(prefix: &str, e: impl std::fmt::Display) -> ErrorReply {
    ErrorReply::from(format!("{prefix}{e}"))
}

/// An answer the apply of the method's entry never gives.
fn unexpected(applied: &Applied) -> ErrorReply {
    // unsu text
    ErrorReply::from(format!("unexpected apply answer: {applied:?}"))
}
