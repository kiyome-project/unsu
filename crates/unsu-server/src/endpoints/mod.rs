//! The RPC endpoints (`rpc.md` §5.1): the datacenter check, then the method.
//!
//! Every server answers reads from its own state until forwarding (M4c-2a Task 18).

mod kvs;
mod read;
mod session;

use kiyome_codec::Options;
use kiyome_rpc::{ErrorReply, Reply};
use kiyome_state::WatchSet;
use serde::Serialize;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{Method, NO_PATH, Request, encode_reply, status_leader_reply, status_peers_reply};
use unsu_state::{Snapshot, Table};
use unsu_structs::{QueryMeta, TxnResponse};

use crate::Server;
use read::{WithMeta, block, query_meta, wait_time};

impl Server {
    /// Answers `request`. `body` is the request as it came, kept for forwarding.
    pub(crate) async fn handle(&self, request: Request, _body: Vec<u8>) -> Reply {
        // ruling: M4c-Q56: before anything else; empty or missing is local (rpc.md §9.16 h).
        let dc = request.datacenter();
        if !dc.is_empty() && dc != self.0.config.datacenter {
            return Err(ErrorReply::from(NO_PATH.to_owned()));
        }
        match request {
            // rpc.md §9.3: both are answered at once, with or without a leader.
            Request::StatusLeader(_) => Ok(status_leader_reply(self.leader_addr().as_deref())),
            Request::StatusPeers(_) => Ok(status_peers_reply(&self.peers())),
            Request::KvsGet(r) => self.kvs_get(&r).await,
            Request::KvsList(r) => self.kvs_list(&r).await,
            Request::KvsListKeys(r) => self.kvs_list_keys(&r).await,
            Request::KvsApply(r) => self.kvs_apply(&r).await,
            Request::SessionGet(r) => self.session_get(&r).await,
            Request::SessionList(r) => self.session_list(&r).await,
            Request::SessionNodeSessions(r) => self.node_sessions(&r).await,
            Request::SessionRenew(r) => self.session_renew(&r),
            Request::SessionApply(r) => {
                let id = match self.apply(MessageType::Session, &r).await? {
                    Applied::Id(id) => id,
                    _ => String::new(),
                };
                encode_reply(Method::SessionApply, &id)
            }
            Request::TxnApply(r) => {
                let txn = match self.apply(MessageType::Txn, &r).await? {
                    Applied::Txn(txn) => txn,
                    _ => TxnResponse::default(),
                };
                encode_reply(Method::TxnApply, &txn)
            }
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
        let known_leader = self.0.raft.metrics().borrow().current_leader.is_some();
        // rpc.md §9.16 g: `LastContact` 0 and `ConsistencyLevel` "" on the leader in every
        // mode. ruling: M4c-Q57: `LastContact` stays 0 until stale reads (Task 18).
        (answer, query_meta(index, known_leader, 0, ""))
    }

    /// Proposes `request` as an entry of `kind` and gives what applying it answered.
    // shortcut: no write lane, endpoint checks, session IDs or error prefixes; Task 17 adds them.
    async fn apply<T: Serialize>(
        &self,
        kind: MessageType,
        request: &T,
    ) -> Result<Applied, ErrorReply> {
        let mut entry = vec![kind.id()];
        let body = kiyome_codec::to_vec_with(request, Options::consul())
            .map_err(|e| ErrorReply::from(e.to_string()))?;
        entry.extend(body);
        match self.propose(entry).await {
            Ok(Applied::Error(e)) => Err(ErrorReply::from(e)),
            Ok(applied) => Ok(applied),
            Err(e) => Err(ErrorReply::from(e.to_string())),
        }
    }
}
