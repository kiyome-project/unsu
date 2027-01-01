//! The RPC endpoints (`rpc.md` §5.1): the datacenter check, the route to the leader
//! (`rpc.md` §9.3, §9.4), then the method.

mod autopilot;
mod catalog;
mod coordinate;
mod filter;
mod health;
mod internal;
mod kvs;
mod near;
mod operator;
mod query;
mod read;
mod session;
mod txn;

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, MutexGuard, PoisonError};

use kiyome_codec::Options;
use kiyome_rpc::{
    Body, CallError, ChargedReply, EMPTY_MAP, ErrorReply, HeldReply, ReadError, Reply,
};
use kiyome_state::WatchSet;
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio::time::Instant;
use tokio_util::task::AbortOnDropHandle;
use unsu_fsm::{Applied, MessageType};
use unsu_rpc::{
    Class, FORWARDED, FULL, FULL_FOR_ADDRESS, FULL_OF_BYTES, LEADER_LOST, LEAVING, Method,
    NO_COMMIT, NO_LEADER, NO_PATH, NO_ROOM, ReadOptions, Request, TIMED_OUT, encode_reply,
    status_leader_reply, status_peers_reply,
};
use unsu_state::{Snapshot, Table};
use unsu_structs::QueryMeta;

use crate::forward::{Leader, Peer, RPC_MULTIPLEX_V2};
use crate::listen::{IpSlot, NoSlot, WriteSlot, is_member};
use crate::offload::{Kind, LARGE, offload};
use crate::propose::{is_proposed, watched};
use crate::raft::logged;
use crate::{ProposeError, Server};
pub use catalog::{NAME_MAX, TEXT_MAX, check_service, fill_service, short};
pub(crate) use coordinate::{batch_entry, batch_slices};
pub use filter::EVALUATOR;
pub(crate) use filter::{compile, evaluation_ends, keep};
pub use health::chosen;
pub(crate) use health::{Instance, many_checked, with_checks};
pub use internal::USER_EVENT;
pub(crate) use operator::Transfers;
pub use operator::autopilot_defaults;
pub(crate) use read::{LONG_RUN, pause};
use read::{WithMeta, block, query_meta};
pub use read::{least_wait, longest_wait, wait_time};

/// How often a follower sends a call again that the leader puts off (unsu value).
// ruling: M8-Q20
const ASK_AGAIN: std::time::Duration = std::time::Duration::from_millis(250);

/// Why an endpoint did not answer:
/// - `NotLeader`: unsu's own check found no leadership before proposing, so the call is
///   routed again;
/// - `Changed`: the leadership was lost after the proposal, so it is never sent again (ruling
///   M4c-Q83);
/// - `Timeout`: the proposal timed out before the hold did;
/// - `Reply`: the endpoint's error reply.
pub(crate) enum Refusal {
    NotLeader,
    Changed,
    Timeout(ErrorReply),
    Reply(ErrorReply),
}

impl From<ErrorReply> for Refusal {
    fn from(e: ErrorReply) -> Self {
        Self::Reply(e)
    }
}

/// An endpoint's answer.
type Served = Result<Vec<u8>, Refusal>;

/// The leader's answer to a forwarded call; a reply stays charged to the blocking reply budget
/// until written (rulings M4c-Q90, M4d-Q7).
type Forwarded = ChargedReply;

/// `body` keeping the client IP's `slot`, if any, until written (rulings M4d-Q7, Q40). A
/// `Body` holds only permits, so it holds one of a semaphore of its own, and a task drops the
/// slot once that permit is back: one scheduler turn after the body is dropped.
fn holding<S: Send + 'static>(mut body: Body, slot: Option<S>) -> Body {
    let Some(slot) = slot else {
        return body;
    };
    let once = Arc::new(Semaphore::new(1));
    // A new semaphore of one permit; were it refused, the slot would go now.
    if let Ok(permit) = Arc::clone(&once).try_acquire_owned() {
        body.hold(permit);
        tokio::spawn(async move {
            // Given back when the body is dropped; the semaphore is never closed.
            let _ = once.acquire().await;
            drop(slot);
        });
    }
    body
}

/// `rpc.md` §9.3: after the hold, with the empty-map body; the stream stays open.
fn no_leader() -> ChargedReply {
    Err(ErrorReply::from(NO_LEADER))
}

/// The most forwarded blocking reads one client IP has in flight on a follower: above the 150
/// to 201 one agent keeps open (`rpc.md` §9.6).
// ruling: M4c-Q85 (supersedes Q81's count)
const BLOCKING_PER_IP: usize = 512;

/// The most detached forwarded blocking reads on a follower, all clients together: the 16
/// blocking sessions of 256 streams each (`forward::BLOCKING_SESSIONS`).
// ruling: M4c-Q85 (supersedes Q84's count)
pub(crate) const DETACHED_MAX: usize = 4096;

/// The most bytes of bodies the detached forwarded blocking reads of a follower keep, all
/// together. Their replies have a budget of their own (ruling M4c-Q90).
// ruling: M4c-Q85
pub(crate) const DETACHED_BYTES: usize = 64 << 20;

/// The most writes one client IP has in flight on this server, served or forwarded; more wait
/// for a slot.
// ruling: M4c-Q110 (amended)
const WRITES_PER_IP: usize = 64;

/// The most writes a member of the Raft configuration has in flight on this server: a follower
/// forwards all its clients' writes from its own IP.
// ruling: M4c-Q113
const WRITES_PER_MEMBER: usize = 256;

/// The most writes that wait for a slot of one IP; more are refused.
// ruling: M4c-Q113
const WRITES_WAITING_PER_IP: usize = 256;

/// The most writes served on this server at once, all clients together; more wait.
// ruling: M4c-Q110 (amended)
pub(crate) const WRITES_MAX: usize = 1024;

/// The most bytes of forwarded blocking replies not yet written that one client IP may hold: an
/// eighth of the reply budget, so a few stalled clients cannot take it all.
// ruling: M4d-Q40 (b)
const BLOCKING_REPLY_PER_IP: usize = crate::forward::BLOCKING_REPLY_BUDGET / 8;

/// The largest body of a forwarded blocking read, which its detached task keeps a copy of.
// ruling: M4c-Q84
const DETACHED_BODY_MAX: usize = 64 << 10;

/// A write that may have reached a leader that lost its leadership (rulings M4c-Q82, Q83);
/// after Consul's prefix (rpc.md §9.4).
// unsu text
const LEADER_CHANGED: &str = "the leader changed during the call";

/// When the wait of a read with `options` ends at the earliest, if it begins now.
fn wait_from_now(options: ReadOptions) -> Instant {
    Instant::now() + least_wait(options.max_query_time)
}

/// Leaves `request`, a read with `options` that is routed again, only the rest of its wait until
/// `ends`; gives its new body.
// ruling: M5-Q41
fn rest_of(
    request: &mut Arc<Request>,
    options: &mut ReadOptions,
    ends: Instant,
) -> Result<Body, ErrorReply> {
    let rest = ends.saturating_duration_since(Instant::now()).as_nanos();
    // rpc.md §9.5: 0 would be the default wait.
    options.max_query_time = i64::try_from(rest).unwrap_or(i64::MAX).max(1);
    let request = Arc::make_mut(request);
    request.set_max_query_time(options.max_query_time);
    request.encode().map(Body::new)
}

fn leader_changed() -> ChargedReply {
    Err(ErrorReply::from(format!("{FORWARDED}{LEADER_CHANGED}")))
}

impl Server {
    /// Answers `request` from `peer`. `body` is the request as it came, kept for forwarding;
    /// a call answered here drops it (ruling M4c-Q111). Until written, the reply keeps (rulings
    /// M4d-Q7, Q40): a forwarded blocking read its reply-budget charge and its client IP's slot,
    /// charged with its bytes; a write, served here or forwarded, its client IP's write slot;
    /// any other reply nothing beyond its bytes. The server-wide permits go once it is served.
    ///
    /// Dropped when the client resets the stream (ruling M4c-Q89): a write served here runs in
    /// a task of its own (ruling M4c-Q109), so it keeps its lane guard until its entry applied
    /// or the hold or `propose_timeout` ends, whichever comes first; a detached read is aborted.
    #[allow(clippy::too_many_lines, reason = "one step after the other")]
    pub(crate) async fn handle(
        &self,
        request: Request,
        mut body: Body,
        peer: SocketAddr,
        forwarded: bool,
    ) -> ChargedReply {
        // http-api.md §9.14: before the datacenter is looked at.
        if matches!(&request, Request::CatalogDeregister(r) if !r.peer_name.is_empty()) {
            let text = "deregistering peer-imported catalog objects is not supported";
            return Err(ErrorReply::from(text.to_owned()));
        }
        // ruling: M4c-Q56: before anything else; empty or missing is local (rpc.md §9.16 h).
        let dc = request.datacenter();
        if !dc.is_empty() && dc != self.0.config.datacenter {
            return Err(ErrorReply::from(NO_PATH.to_owned()));
        }
        let mut request = Arc::new(request);
        // ruling: M4c-Q61, Q72: the hold runs from the call's arrival.
        let hold = self.0.config.performance.rpc_hold_timeout;
        let mut deadline = Instant::now() + hold;
        let method = request.method();
        let class = method.class();
        let options = request.read_options();
        let stale = class == Class::Read && options.is_some_and(|o| o.allow_stale);
        // rpc.md §9.3: `Status.*` at once; ruling: M4c-Q59: stale reads here.
        let local = class == Class::Status || stale;
        // ruling: M4c-Q73: a stale read waits for state of the leader's term. It is
        // read from the metrics, not the machine, whose mutex an apply batch or a snapshot
        // install holds for as long as it runs.
        let unsynced = self.0.raft.metrics().borrow().last_applied.is_none();
        if stale && unsynced && !self.await_synced(deadline).await {
            return no_leader();
        }
        let consistent = options.is_some_and(|o| o.require_consistent);
        let mut blocking = options.filter(|o| o.min_query_index > 0);
        // When the wait of a blocking read ends, once it has been served or forwarded, and its
        // first body while that is charged.
        let mut wait_ends = None;
        let mut _charged = None;
        // Until when a call is held that the leader puts off.
        let mut held_until = None;
        // The server that a removal names, if it is a member as the call comes.
        let target = operator::removal_target(&self.0.raft.metrics().borrow(), &request);
        // Each renews the followers' leases (ruling M4d-Q107).
        let renews = consistent || class == Class::Write;
        loop {
            if let (Some(ends), Some(options)) = (wait_ends, &mut blocking) {
                let first = std::mem::replace(&mut body, rest_of(&mut request, options, ends)?);
                if first.charged() > 0 {
                    _charged = Some(first);
                }
            }
            // ruling: M4d-Q107: the follower holds it. Were it held here, the follower would drop
            // it once the leadership moves, and could not know that nothing applied.
            if forwarded && self.defers(renews) {
                return Err(ErrorReply::from(LEAVING));
            }
            let seen = self.0.raft.metrics().borrow().clone();
            let here = local
                || match self
                    .await_leader(deadline.saturating_duration_since(Instant::now()))
                    .await
                {
                    None => return no_leader(),
                    Some(Leader::Other(leader)) => {
                        let slot = blocking.map(|_| self.blocking_slot(body.len(), peer.ip()));
                        let slot = slot.transpose()?;
                        wait_ends = wait_ends.or(blocking.map(wait_from_now));
                        // ruling: M4c-Q82: the call's own deadline.
                        let extra = blocking
                            .map_or(self.0.propose_timeout, |o| longest_wait(o.max_query_time));
                        let until = deadline + extra;
                        // ruling: M4c-Q110 (amended), Q113: a write waits for its client's slot,
                        // within the hold, and holds it until the forward ends.
                        let write_slot = match class {
                            Class::Write => {
                                match self.client_write_slot(peer.ip(), deadline).await {
                                    Ok(slot) => Some(slot),
                                    Err(Some(refused)) => return Err(refused),
                                    Err(None) => return no_leader(),
                                }
                            }
                            _ => None,
                        };
                        // ruling: M4c-Q113: the leader may have changed during the wait.
                        let now = self.leader_of(&self.0.raft.metrics().borrow());
                        if write_slot.is_some() && now != Some(Leader::Other(leader.clone())) {
                            continue;
                        }
                        let ends = (deadline, until);
                        let answer = match slot {
                            // ruling: M4c-Q81 (amended), Q89: a blocking read runs detached,
                            // holding its slot and its stream to the leader until the leader
                            // answers, `until` passes or the client's call is dropped.
                            Some(slot) => self.detached(slot, &leader, method, &body, until)?.await,
                            None => self.forward(&leader, method, &body, false, ends).await,
                        };
                        match answer {
                            // ruling: M4d-Q107, M8-Q28: not taken, so held here, without its slot,
                            // as a call without a leader.
                            Some(Err(e)) if e.text.strip_prefix(FORWARDED) == Some(LEAVING) => {
                                drop(write_slot);
                                if blocking.is_some() && held_until.is_none() {
                                    // The leader can say so after the wait (ruling M5-Q41).
                                    deadline = Instant::now() + hold;
                                }
                                let until = *held_until.get_or_insert(deadline);
                                // ruling: M8-Q20: a transfer that failed leaves the same leader.
                                let again = until.min(Instant::now() + ASK_AGAIN);
                                if self.led_by_other(&leader, again).await {
                                    held_until = None;
                                } else if again == until {
                                    self.log_refusal(&leader);
                                    return no_leader();
                                }
                                continue;
                            }
                            // ruling: M4d-Q7, Q40: with its write slot until written.
                            Some(reply) => return reply.map(|r| holding(r, write_slot)),
                            // ruling: M4c-Q83: a write may have applied on the old leader, so
                            // it is never sent twice.
                            None if class == Class::Write => {
                                // ruling: M4c-Q120 (amended): a removal can be seen here.
                                if let Some(id) = target
                                    && self.removal_committed(id).await
                                {
                                    return Ok(Body::new(EMPTY_MAP.to_vec()));
                                }
                                return leader_changed();
                            }
                            // ruling: M4c-Q82: a read is routed again, under a new hold.
                            None => {
                                deadline = Instant::now() + hold;
                                continue;
                            }
                        }
                    }
                    // Tried again as below, until another server leads or the hold ends.
                    Some(Leader::Me) if self.defers(renews) => false,
                    // ruling: M4c-Q59: a consistent read after a confirmed leadership.
                    Some(Leader::Me) => !consistent || self.linearizable(deadline).await,
                };
            if here && class != Class::Write {
                // ruling: M4c-Q111 (partial): answered here, so the raw bytes of a released
                // body go. A body still charged keeps its bytes too: `Body` cannot keep a
                // charge without them, and M4c-Q88 keeps the charge until the call ends.
                if body.charged() == 0 {
                    body = Body::new(Vec::new());
                }
                if !local {
                    wait_ends = wait_ends.or(blocking.map(wait_from_now));
                }
                // Only a write proposes, so no other call is routed again.
                let served = self.serve(&request).await;
                // ruling: M5-Q41: the leadership may have gone while it waited, and with it the
                // right to answer: as on a server without a leader, under a new hold.
                let leader = || self.leader_of(&self.0.raft.metrics().borrow());
                if served.is_ok() && wait_ends.is_some() && leader() != Some(Leader::Me) {
                    deadline = Instant::now() + hold;
                    continue;
                }
                return served.map(Body::new).map_err(|r| match r {
                    Refusal::Timeout(e) | Refusal::Reply(e) => e,
                    Refusal::NotLeader | Refusal::Changed => ErrorReply::from(NO_LEADER),
                });
            }
            if here {
                // A write ends with the hold: one hold per call.
                let (served, back) = self.detached_write(&request, body, peer, deadline).await;
                body = back;
                let ended = Instant::now() >= deadline;
                match served {
                    Ok(reply) => return Ok(reply),
                    Err(Refusal::Changed) if ended => return no_leader(),
                    // ruling: M4c-Q83: proposed, so not routed again.
                    Err(Refusal::Changed) => return leader_changed(),
                    Err(Refusal::Timeout(e) | Refusal::Reply(e)) => return Err(e),
                    // The leave began while it waited for its slots.
                    Err(Refusal::NotLeader) if forwarded && self.defers(renews) => continue,
                    Err(Refusal::NotLeader) => {}
                }
            }
            // ruling: M4c-Q72: tried again on the next change of the metrics.
            if !self.moved(&seen, deadline).await {
                return no_leader();
            }
        }
    }

    /// Serves the write `request` in a task of its own, so a reset that drops the call does not
    /// drop the write (ruling M4c-Q109).
    ///
    /// First it waits, until `deadline`, for its client IP's slot and a permit of the server's
    /// (ruling M4c-Q110 (amended)). Until it holds both it is an ordinary call: a reset drops
    /// it, and its body keeps its charge. Then the task holds the slots and `body`, whose charge
    /// lives until the write ends. It ends with the hold, and at shutdown as
    /// [`Refusal::Changed`]. Gives the write's answer, which holds the client slot until written
    /// (rulings M4d-Q7, Q40), and `body` back. The server permit goes once the write is served.
    ///
    /// A removal from the Raft configuration has no task here: its wait ends with the call (ruling
    /// M4d-Q61, amended), and its change is in a task of its own.
    async fn detached_write(
        &self,
        request: &Arc<Request>,
        body: Body,
        peer: SocketAddr,
        deadline: Instant,
    ) -> (Result<Body, Refusal>, Body) {
        // Not proposed: the hold's end, as for a write that timed out.
        let timed_out = || Err(ErrorReply::from(NO_LEADER).into());
        let slot = match self.client_write_slot(peer.ip(), deadline).await {
            Ok(slot) => slot,
            Err(Some(refused)) => return (Err(Refusal::Reply(refused)), body),
            Err(None) => return (timed_out(), body),
        };
        let permit = Arc::clone(&self.0.writes).acquire_owned();
        let permit = self
            .0
            .stop
            .run_until_cancelled(tokio::time::timeout_at(deadline, permit))
            .await;
        // The permits are never closed.
        let Some(Ok(Ok(permit))) = permit else {
            return (timed_out(), body);
        };
        // The leave may have begun during the wait; nothing is proposed yet.
        if self.defers(true) {
            return (Err(Refusal::NotLeader), body);
        }
        let removes = matches!(
            **request,
            Request::OperatorRaftRemovePeerById(_) | Request::OperatorRaftRemovePeerByAddress(_)
        );
        let (this, request) = (self.clone(), Arc::clone(request));
        let write = async move {
            // ruling: M4d-Q40 (a): the server-wide permit bounds running writes only.
            let _permit = permit;
            let serve = this.serve_write(&request, deadline);
            let served = this.0.stop.run_until_cancelled(serve).await;
            // ruling: M4c-Q110: stopped by `shutdown`; it may have proposed.
            let served = served.unwrap_or(Err(Refusal::Changed));
            // ruling: M4d-Q7, Q40 (a): the reply keeps the client slot until written.
            (
                served.map(|reply| holding(Body::new(reply), Some(slot))),
                body,
            )
        };
        if removes {
            return write.await;
        }
        // The task does not panic; a cancelled one (the runtime stopped) may have proposed, so
        // it is not routed again; its body is gone with it.
        // ruling: M4c-Q109: not dropped with the call, so the lane stays in order.
        tokio::spawn(write)
            .await
            .unwrap_or_else(|_| (Err(Refusal::Changed), Body::new(Vec::new())))
    }

    /// Runs the write `request`, which ends at `deadline`. A transaction that has applied by then
    /// is answered, however long its large reply waits for a permit (ruling M5-Q40).
    async fn serve_write(&self, request: &Request, deadline: Instant) -> Served {
        watched(Box::pin(async {
            let timed_out = || Refusal::from(self.out_of_time());
            // The propose timeout can end in the same moment.
            let why = |e| match e {
                Refusal::Timeout(_) if Instant::now() >= deadline => timed_out(),
                e => e,
            };
            if let Request::TxnApply(r) = request {
                let txn = tokio::time::timeout_at(deadline, self.txn_apply(r));
                let txn = txn.await.map_err(|_| timed_out())?.map_err(why)?;
                return Ok(encode(Method::TxnApply, txn).await?);
            }
            let serve = tokio::time::timeout_at(deadline, self.serve(request));
            serve.await.map_err(|_| timed_out())?.map_err(why)
        }))
        .await
    }

    /// What the write under [`watched`] is answered at the end of its hold. One that still waited, as
    /// for those before it on a leader with too much to do, was not done.
    // ruling: M16-Q17
    fn out_of_time(&self) -> ErrorReply {
        let leads = || self.leader_of(&self.0.raft.metrics().borrow()) == Some(Leader::Me);
        ErrorReply::from(if is_proposed() && leads() {
            NO_COMMIT
        } else {
            NO_LEADER
        })
    }

    /// A slot of client IP `ip` to forward a blocking read with a body of `len` bytes.
    fn blocking_slot(&self, len: usize, ip: IpAddr) -> Result<IpSlot, ErrorReply> {
        // ruling: M4c-Q84: the detached task keeps a copy of the body.
        if len > DETACHED_BODY_MAX {
            // unsu text
            return Err(ErrorReply::from(format!(
                "a forwarded blocking query body is limited to {DETACHED_BODY_MAX} bytes"
            )));
        }
        // ruling: M4c-Q81, Q85: refused, not queued.
        IpSlot::take(&self.0.blocking_ips, ip, BLOCKING_PER_IP)
            .ok_or_else(|| ErrorReply::from(FULL_FOR_ADDRESS))
    }

    /// Waits until `until` for a write slot of client IP `ip` (rulings M4c-Q110 (amended),
    /// Q113): one of [`WRITES_PER_IP`], or of [`WRITES_PER_MEMBER`] for a member of the Raft
    /// configuration, which forwards its clients' writes from its own IP. `Err(None)` at `until`
    /// or at shutdown; `Err(Some(_))` when [`WRITES_WAITING_PER_IP`] already wait.
    async fn client_write_slot(
        &self,
        ip: IpAddr,
        until: Instant,
    ) -> Result<WriteSlot, Option<ErrorReply>> {
        let cap = if is_member(&self.metrics(), ip) {
            WRITES_PER_MEMBER
        } else {
            WRITES_PER_IP
        };
        let slot = self.0.write_slots.take(ip, cap, WRITES_WAITING_PER_IP);
        match self
            .0
            .stop
            .run_until_cancelled(tokio::time::timeout_at(until, slot))
            .await
        {
            Some(Ok(Ok(slot))) => Ok(slot),
            // unsu text
            Some(Ok(Err(NoSlot::Full))) => Err(Some(ErrorReply::from(format!(
                "more than {WRITES_WAITING_PER_IP} writes waiting for this address"
            )))),
            Some(Ok(Err(NoSlot::Closed)) | Err(_)) | None => Err(None),
        }
    }

    /// Runs a forwarded blocking read detached, with its client IP's `slot` and permits for
    /// its count and its body's bytes, or refuses it at once when either bound is full (rulings
    /// M4c-Q84, Q85). The future gives what [`forward`](Self::forward) gives. The permits go once
    /// the read is served; the reply keeps the slot until written, charged with the reply's
    /// bytes, or is refused when the IP's slots would hold more than [`BLOCKING_REPLY_PER_IP`]
    /// (rulings M4d-Q7, Q40). Dropping the future aborts the read, which resets its stream to
    /// the leader (ruling M4c-Q89).
    fn detached(
        &self,
        mut slot: IpSlot,
        leader: &Peer,
        method: Method,
        body: &[u8],
        until: Instant,
    ) -> Result<impl Future<Output = Option<Forwarded>> + use<>, ErrorReply> {
        let Ok(permit) = Arc::clone(&self.0.detached).try_acquire_owned() else {
            return Err(ErrorReply::from(FULL));
        };
        // The body is at most DETACHED_BODY_MAX, so it fits a u32.
        let bytes = u32::try_from(body.len()).ok().and_then(|n| {
            Arc::clone(&self.0.detached_bytes)
                .try_acquire_many_owned(n)
                .ok()
        });
        let Some(bytes) = bytes else {
            return Err(ErrorReply::from(FULL_OF_BYTES));
        };
        let (server, leader, body) = (self.clone(), leader.clone(), body.to_vec());
        let detached = AbortOnDropHandle::new(tokio::spawn(async move {
            // ruling: M4d-Q40 (c): the server-wide permits bound running reads only.
            let _permits = (permit, bytes);
            // Stopped by `shutdown`, answered as no leader.
            let forwarded = server.forward(&leader, method, &body, true, (until, until));
            let run = server.0.stop.run_until_cancelled(forwarded).await;
            let forwarded = run.unwrap_or_else(|| Some(Err(ErrorReply::from(NO_LEADER))));
            // ruling: M4d-Q40 (b): one IP's unwritten replies hold at most their share.
            forwarded.map(|r| {
                r.and_then(|body| {
                    if slot.charge(body.len(), BLOCKING_REPLY_PER_IP) {
                        Ok(holding(body, Some(slot)))
                    } else {
                        Err(prefixed(CallError::Read(ReadError::OverBudget)))
                    }
                })
            })
        }));
        // The task does not panic; a cancelled one answers as no leader.
        Ok(async move {
            let done = detached.await;
            done.unwrap_or_else(|_| Some(Err(ErrorReply::from(NO_LEADER))))
        })
    }

    /// Whether `ensure_linearizable` confirmed this server's leadership before `deadline`.
    async fn linearizable(&self, deadline: Instant) -> bool {
        let confirmed = tokio::time::timeout_at(deadline, self.0.raft.ensure_linearizable());
        matches!(confirmed.await, Ok(Ok(_)))
    }

    /// The leader's reply to the client's `body`, or the call's failure with one prefix
    /// (`rpc.md` §9.4, ruling M4c-Q60). It ends at `deadline` if nothing of it was sent
    /// by then, else at `until` (ruling M4c-Q82). `None` when this
    /// server sees another leader first: the sessions to `leader` are dropped, and so is the
    /// call. The answer is [`LEAVING`] whenever nothing was sent, but for a read that another leader
    /// can take. The leader may refuse more than this call ([`Server::refuses`]). A client that goes away or resets its
    /// stream drops this future too, and with it the stream to the leader, which drops its call
    /// in turn (ruling M4c-Q89).
    async fn forward(
        &self,
        leader: &Peer,
        method: Method,
        body: &[u8],
        blocking: bool,
        (deadline, until): (Instant, Instant),
    ) -> Option<Forwarded> {
        if self.refuses(leader).await {
            return Some(Err(prefixed(CallError::Remote(LEAVING.to_owned()))));
        }
        let addr = &leader.addr;
        // ruling: M4d-Q118: named by each call, as the server at `addr` may be a new one.
        let named = format!("{}@{}", method.name(), self.target(leader));
        let sent = AtomicBool::new(false);
        let call = self.0.forward.call(addr, &named, body, blocking, &sent);
        let unsent = || !sent.load(Ordering::Acquire);
        let held = || Err(prefixed(CallError::Remote(LEAVING.to_owned())));
        // ruling: M8-Q28: it still dials, or waits for one of the streams to a leader that is slow.
        let never_sent = async {
            tokio::time::sleep_until(deadline).await;
            if !unsent() {
                std::future::pending::<()>().await;
            }
        };
        let called: Result<HeldReply, CallError> = tokio::select! {
            called = tokio::time::timeout_at(until, call) => {
                // ruling: M4c-Q82: the session may have gone silent, which the pool, without a
                // call timeout of its own, does not notice; calls in flight keep the old pools.
                if called.is_err() {
                    self.0.forward.forget(addr);
                }
                called.unwrap_or(Err(CallError::Timeout))
            }
            true = self.led_by_other(leader, until) => {
                self.0.forward.forget(addr);
                // ruling: M8-Q28: a write that never went out is no lost one.
                return (method.class() == Class::Write && unsent()).then(held);
            }
            () = never_sent => {
                // unsu text
                self.unreached(leader, "no connection or no free stream within the hold".to_owned());
                return Some(held());
            }
        };
        let refused = |e| {
            // ruling: M8-Q28: held as a call that the leader puts off, whatever is in the way.
            let e = match e {
                CallError::Io(e) if unsent() => {
                    self.unreached(leader, e.to_string());
                    CallError::Remote(LEAVING.to_owned())
                }
                e => e,
            };
            prefixed(e)
        };
        Some(called.map(HeldReply::into_charged).map_err(refused))
    }

    fn unreached(&self, leader: &Peer, why: String) {
        *self.refusal() = Some((leader.clone(), Instant::now(), why));
    }

    fn refusal(&self) -> MutexGuard<'_, Option<(Peer, Instant, String)>> {
        let refused = self.0.refused.lock();
        refused.unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a call to `leader` is to be held without a dial of its own, as the last one did
    /// not reach it: every [`ASK_AGAIN`] one call dials for all. Many calls would wait for each
    /// other's dials else (ruling M8-Q28).
    async fn refuses(&self, leader: &Peer) -> bool {
        match &mut *self.refusal() {
            Some((by, asked, _)) if by == leader => {
                if asked.elapsed() < ASK_AGAIN {
                    return true;
                }
                *asked = Instant::now();
            }
            _ => return false,
        }
        let dial = self.0.forward.dial(&leader.addr, RPC_MULTIPLEX_V2);
        let dialled = tokio::time::timeout(ASK_AGAIN, dial).await;
        if matches!(dialled, Ok(Err(_))) {
            return true;
        }
        self.refusal().take_if(|(by, ..)| by == leader);
        // Nothing is sent yet: a call that another leader takes now is routed again.
        self.led_by_other(leader, Instant::now()).await
    }

    /// Says so if the call was held because only the way to `leader` is closed, which the client
    /// cannot know from its answer (ruling M8-Q28): a follower hears from one that leads several
    /// times a second.
    fn log_refusal(&self, leader: &Peer) {
        let refusal = self.refusal().clone().filter(|(by, ..)| by == leader);
        let age = self.last_contact_age();
        if let Some((_, _, error)) = refusal
            && age.is_some_and(|age| age < std::time::Duration::from_secs(1))
            && let Some(left_out) = self.0.refused_line.due()
        {
            // unsu text
            tracing::warn!(leader = ?logged(&leader.addr), ?error, left_out, "the leader is heard from, but cannot be reached by this server: a firewall may be in the way to its RPC port");
        }
    }

    /// Runs `request`'s method on this server.
    async fn serve(&self, request: &Request) -> Served {
        match request {
            Request::StatusLeader(_) => Ok(status_leader_reply(self.leader_addr().as_deref())),
            Request::StatusPeers(_) => Ok(status_peers_reply(&self.peers())),
            Request::StatusRaftStats => {
                Ok(encode_reply(Method::StatusRaftStats, &self.raft_stats())?)
            }
            Request::UnsuElect(r) => self.elect_me(r).await,
            Request::CatalogRegister(r) => self.catalog_register(r).await,
            Request::CatalogDeregister(r) => self.catalog_deregister(r).await,
            Request::CatalogListDatacenters(_) => Ok(self.catalog_datacenters()?),
            Request::CatalogListNodes(r) => Ok(self.catalog_list_nodes(r).await?),
            Request::CatalogListServices(r) => Ok(self.catalog_list_services(r).await?),
            Request::CatalogServiceNodes(r) => Ok(self.catalog_service_nodes(r).await?),
            Request::CatalogNodeServices(r) => Ok(self.catalog_node_services(r).await?),
            Request::CatalogNodeServiceList(r) => Ok(self.catalog_node_service_list(r).await?),
            Request::HealthNodeChecks(r) => Ok(self.health_node_checks(r).await?),
            Request::HealthServiceChecks(r) => Ok(self.health_service_checks(r).await?),
            Request::HealthServiceNodes(r) => Ok(self.health_service_nodes(r).await?),
            Request::HealthChecksInState(r) => Ok(self.health_checks_in_state(r).await?),
            Request::KvsGet(r) => Ok(self.kvs_get(r).await?),
            Request::KvsList(r) => Ok(self.kvs_list(r).await?),
            Request::KvsListKeys(r) => Ok(self.kvs_list_keys(r).await?),
            Request::KvsApply(r) => self.kvs_apply(r).await,
            Request::SessionGet(r) => Ok(self.session_get(r).await?),
            Request::SessionList(r) => Ok(self.session_list(r).await?),
            Request::SessionNodeSessions(r) => Ok(self.node_sessions(r).await?),
            Request::SessionRenew(r) => Ok(self.session_renew(r).await?),
            Request::SessionApply(r) => self.session_apply((**r).clone()).await,
            // Not reached: a write goes through `serve_write`. Called for one under a deadline, this
            // would drop the answer to a transaction that has applied and waits for its permit.
            Request::TxnApply(r) => Ok(encode(Method::TxnApply, self.txn_apply(r).await?).await?),
            Request::TxnRead(r) => Ok(self.txn_read(r).await?),
            Request::CoordinateUpdate(r) => self.coordinate_update(r).await,
            Request::CoordinateListDatacenters(_) => Ok(self.coordinate_datacenters()?),
            Request::CoordinateListNodes(r) => Ok(self.coordinate_list_nodes(r).await?),
            Request::CoordinateNode(r) => Ok(self.coordinate_node(r).await?),
            Request::PreparedQueryApply(r) => self.query_apply(r).await,
            Request::PreparedQueryList(r) => Ok(self.query_list(r).await?),
            Request::PreparedQueryGet(r) => Ok(self.query_get(r).await?),
            Request::PreparedQueryExecute(r) => Ok(self.query_execute(r).await?),
            Request::PreparedQueryExplain(r) => Ok(self.query_explain(r).await?),
            Request::OperatorRaftGetConfiguration(_) => Ok(self.raft_configuration()?),
            Request::OperatorRaftRemovePeerById(r) => self.remove_peer(r, true).await,
            Request::OperatorRaftRemovePeerByAddress(r) => self.remove_peer(r, false).await,
            Request::OperatorAutopilotGetConfiguration(_) => Ok(self.autopilot_get()?),
            Request::OperatorAutopilotSetConfiguration(r) => self.autopilot_set(r).await,
            Request::OperatorServerHealth(_) => {
                Ok(encode_reply(Method::OperatorServerHealth, &self.health())?)
            }
            Request::OperatorAutopilotState(_) => Ok(encode_reply(
                Method::OperatorAutopilotState,
                &self.autopilot_state(),
            )?),
            Request::OperatorFeatureGateGet(r) => Ok(self.feature_gate_get(r).await?),
            Request::OperatorFeatureGateSet(r) => self.feature_gate_set(r).await,
            Request::OperatorUsage(r) => Ok(self.usage(r).await?),
            Request::InternalKeyringOperation(r) => Ok(self.keyring_operation(&r.0).await?),
            Request::InternalEventFire(r) => Ok(self.event_fire(r)?),
        }
    }

    /// Runs a read with the blocking of `min_index` and `max_query_time` (ruling M4c-Q58),
    /// and gives its answer with the query meta. Each run of a `long` one goes off the runtime's
    /// threads ([`block`]).
    async fn read<T>(
        &self,
        min_index: u64,
        max_query_time: i64,
        long: bool,
        mut run: impl FnMut(&Snapshot, &mut WatchSet<Table>) -> (T, u64),
    ) -> (T, QueryMeta) {
        self.read_until(min_index, max_query_time, long, |s, set| {
            let (answer, index) = run(s, set);
            (answer, index, false)
        })
        .await
    }

    /// [`read`](Self::read) of a `run` that also says whether to answer at once.
    async fn read_until<T>(
        &self,
        min_index: u64,
        max_query_time: i64,
        kind: impl Into<Kind>,
        mut run: impl FnMut(&Snapshot, &mut WatchSet<Table>) -> (T, u64, bool),
    ) -> (T, QueryMeta) {
        let wait = wait_time(max_query_time, &*self.0.rng);
        // ruling: M4c-Q57 (amended): at least 1, as a fresh cluster shows (http-api.md
        // §3.4.2), so a read blocked on a table never written waits instead of spinning.
        let at_least_1 = |s: &Snapshot, set: &mut WatchSet<Table>| {
            let (answer, index, now) = run(s, set);
            (answer, index.max(1), now)
        };
        let (answer, index) = {
            let _blocking = Counted::new(&self.0.blocking_reads);
            block(&self.reader(), min_index, wait, kind, at_least_1).await
        };
        (answer, self.meta(index))
    }

    /// The query meta of an answer with `index`.
    fn meta(&self, index: u64) -> QueryMeta {
        let (known_leader, last_contact) = self.contact_meta();
        // rpc.md §9.16 g: `ConsistencyLevel` "" in every mode; ruling: M4c-Q62.
        query_meta(index, known_leader, last_contact, "")
    }
}

impl Server {
    /// [`read`](Self::read) of an answer that can fail, such as a `Filter` that fails while
    /// matching: a failure answers at once, without the blocking wait.
    async fn read_or_fail<T>(
        &self,
        min_index: u64,
        max_query_time: i64,
        kind: Kind,
        mut run: impl FnMut(&Snapshot, &mut WatchSet<Table>) -> (Result<T, ErrorReply>, u64),
    ) -> Result<(T, QueryMeta), ErrorReply> {
        let (answer, meta) = self
            .read_until(min_index, max_query_time, kind, |s, set| {
                let (answer, index) = run(s, set);
                let failed = answer.is_err();
                (answer, index, failed)
            })
            .await;
        Ok((answer?, meta))
    }

    /// The reply of a read of a list: its `rows`, `encoded`, which is long work if they are `large`.
    /// `watch` gives the index that the read reports, and whether there are [`many`] rows.
    ///
    /// The wait keeps no list of many: each blocked client would hold one. They are read after it,
    /// and encoded in the same piece of long work, so none wait for a permit either. A restore thus
    /// answers such a read from the state it brought, not with the answer from before (`http-api.md`
    /// §3.4.3 run R).
    // ruling: M5-Q40, M5-Q43
    async fn read_list<T>(
        &self,
        asked: Asked,
        watch: impl Fn(&Snapshot, &mut WatchSet<Table>) -> (u64, bool),
        rows: impl Fn(&Snapshot) -> Result<T, ErrorReply>,
        large: impl Fn(&T) -> bool,
        encoded: impl FnOnce(T, &QueryMeta) -> Reply,
    ) -> Reply {
        let Asked {
            min_index,
            max_query_time,
            kind,
        } = asked;
        let (few, meta) = self
            .read_or_fail(min_index, max_query_time, kind, |s, set| {
                let (index, many) = watch(s, set);
                let few = if !many {
                    rows(s).map(Some)
                } else if kind == Kind::Filter && index <= min_index {
                    // A filter that fails does so at once.
                    rows(s).map(|_| None)
                } else {
                    Ok(None)
                };
                (few, index)
            })
            .await?;
        if let Some(few) = few {
            return offload(large(&few), || encoded(few, &meta)).await;
        }
        let kind = if kind == Kind::Short {
            Kind::Long
        } else {
            kind
        };
        offload(kind, || {
            let snapshot = self.reader().snapshot();
            let (index, _) = watch(&snapshot, &mut WatchSet::new());
            let found = rows(&snapshot)?;
            drop(snapshot);
            encoded(found, &self.meta(index.max(1)))
        })
        .await
    }
}

/// What a read of a list is asked: to wait for an index above `min_index` for so many nanoseconds,
/// and what kind of work a list of few rows is.
struct Asked {
    min_index: u64,
    max_query_time: i64,
    kind: Kind,
}

/// From so many rows on, a list is made and encoded in one piece of long work (unsu value).
// ruling: M5-Q40
const MANY: usize = 1000;

/// Whether there are [`MANY`] of these; walks no further.
pub(crate) fn many<T>(rows: impl IntoIterator<Item = T>) -> bool {
    rows.into_iter().nth(MANY - 1).is_some()
}

/// One in a count, until dropped.
struct Counted<'a>(&'a AtomicUsize);

impl<'a> Counted<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::Relaxed);
        Self(count)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The prefix of a state refusal of `KVS.Apply` and `PreparedQuery.Apply` (`rpc.md` §9.12;
/// rulings M4c-Q65, Q133).
pub(crate) const RAFT_APPLY_FAILED: &str = "raft apply failed: ";
/// The prefix of a state refusal of `Session.Apply` (`rpc.md` §9.12; ruling M4c-Q65).
pub(crate) const APPLY_FAILED: &str = "apply failed: ";

/// The Raft entry of `request`: the type byte, then its msgpack body.
pub(crate) fn entry<T: Serialize>(kind: MessageType, request: &T) -> Result<Vec<u8>, ErrorReply> {
    let mut entry = vec![kind.id()];
    let body = kiyome_codec::to_vec_with(request, Options::consul())
        .map_err(|e| ErrorReply::from(e.to_string()))?;
    entry.extend(body);
    Ok(entry)
}

/// `method`'s reply body; a large one is encoded off the runtime's threads (ruling M5-Q40).
async fn encode<T: Serialize>(method: Method, reply: T) -> Reply {
    let large = !Room::json(LARGE).takes(&reply);
    offload(large, move || encode_reply(method, &reply)).await
}

/// The most bytes of a reply with the instances of a service, or with what one node has, between
/// servers and as JSON. Each instance repeats the data of its node, so a small store can make a list
/// that no server has the memory for; and a service can have millions of short tags, which take a byte
/// each between servers and many times that in memory (unsu value: the longest reply that a server
/// takes from the leader, so both answer alike).
// ruling: M5-Q73
pub(crate) const INSTANCES_MAX: usize = 64 << 20;

/// [`encode`] of a list of what the store holds: `reply` of a copy of each of `rows`. The copies are
/// made with the permit, so what waits for one is small (ruling M5-Q43).
async fn encode_list<T: Serialize + Clone, U: Serialize>(
    method: Method,
    rows: Option<Vec<Arc<T>>>,
    reply: impl FnOnce(Option<Vec<T>>) -> U,
) -> Reply {
    offload(are_large(rows.as_deref()), || {
        encode_rows(method, rows, copied, reply)
    })
    .await
}

/// Whether the reply with `rows` is a [`LARGE`] one.
fn are_large<T: Serialize>(rows: Option<&[Arc<T>]>) -> bool {
    !Room::json(LARGE).takes_all(rows, whole)
}

/// About what an entry of a list takes beside its texts: the names of its fields.
const ENTRY: usize = 80;

/// Whether these sizes make a [`LARGE`] reply; looks at no more than it needs.
fn sizes_are_large(mut sizes: impl Iterator<Item = usize>) -> bool {
    let room = sizes.try_fold(LARGE, usize::checked_sub);
    room.is_none()
}

/// `method`'s reply body: `reply` of the `item` of each of `rows`.
fn encode_rows<R, T, U: Serialize>(
    method: Method,
    rows: Option<Vec<R>>,
    item: impl Fn(&R) -> T,
    reply: impl FnOnce(Option<Vec<T>>) -> U,
) -> Reply {
    encode_reply(method, &reply(rows.map(|r| r.iter().map(item).collect())))
}

/// What helps, beside a filter, with an answer of too many instances (unsu text).
const WAY_OUT: &str = ", and so does the limit of a prepared query";

/// [`encode_rows`] of the instances of a service, refused above [`INSTANCES_MAX`]. Their `parts` are
/// counted one by one before the list is made, without a copy of them (rulings M5-Q73, M8-Q21).
fn encode_instances<R, T, U: Serialize>(
    method: Method,
    rows: Option<Vec<R>>,
    parts: impl Fn(&R, &mut Room) -> bool,
    item: impl Fn(&R) -> T,
    reply: impl FnOnce(Option<Vec<T>>) -> U,
) -> Reply {
    let fits = |mut room: Room| room.takes_all(rows.as_deref(), &parts);
    if !within_limit(fits) {
        return Err(too_large(rows.as_deref(), parts, WAY_OUT));
    }
    limited(encode_rows(method, rows, item, reply)?, WAY_OUT)
}

/// [`encode_rows`] of the services or checks of one `node`, refused above [`INSTANCES_MAX`] as
/// [`encode_instances`] is.
// ruling: M8-Q10
fn encode_of_node<T: Serialize + Clone, U: Serialize>(
    method: Method,
    node: Option<&impl Serialize>,
    rows: Option<Vec<Arc<T>>>,
    parts: impl Fn(&Arc<T>, &mut Room) -> bool,
    reply: impl FnOnce(Option<Vec<T>>) -> U,
) -> Reply {
    let fits = |mut room: Room| room.takes(&node) && room.takes_all(rows.as_deref(), &parts);
    if !within_limit(fits) {
        return Err(too_large(rows.as_deref(), parts, ""));
    }
    limited(encode_rows(method, rows, copied, reply)?, "")
}

/// Whether what `fits` counts is within [`INSTANCES_MAX`], for lookups of DNS as well (ruling M8-Q24).
fn within_limit(fits: impl Fn(Room) -> bool) -> bool {
    // To count exactly is as much work as to encode. An answer far below as JSON needs it not.
    fits(Room::json(INSTANCES_MAX / 16))
        || (fits(Room::json(INSTANCES_MAX)) && fits(Room::instances()))
}

/// `reply` unless it is too large: what is around the parts was not counted with them.
fn limited(reply: Vec<u8>, way_out: &str) -> Reply {
    if reply.len() <= INSTANCES_MAX {
        return Ok(reply);
    }
    Err(too_large::<()>(None, |(), _| true, way_out))
}

/// The refusal of an answer with `rows`; `way_out` is what helps beside a filter. Only the row that
/// goes beyond the limit is looked at alone: to do so for all could take very long.
fn too_large<R>(
    rows: Option<&[R]>,
    parts: impl Fn(&R, &mut Room) -> bool,
    way_out: &str,
) -> ErrorReply {
    let mut room = Room::json(INSTANCES_MAX);
    let mut rows = rows.into_iter().flatten();
    let over = rows.find(|row| !parts(row, &mut room));
    if let Some(Err(alone)) = over.map(|row| fits_alone(row, parts)) {
        return alone;
    }
    ErrorReply::from(above_limit(way_out))
}

/// The text for an answer above [`INSTANCES_MAX`]; `way_out` is what helps beside a filter.
pub(crate) fn above_limit(way_out: &str) -> String {
    // unsu text
    format!(
        "the answer is larger than {} MiB; a filter makes it smaller{way_out}",
        INSTANCES_MAX >> 20
    )
}

/// Refuses a `row` that is above [`INSTANCES_MAX`] as JSON by itself, without a copy of it.
// ruling: M8-Q23
fn fits_alone<R>(row: &R, parts: impl Fn(&R, &mut Room) -> bool) -> Result<(), ErrorReply> {
    if parts(row, &mut Room::json(INSTANCES_MAX)) {
        return Ok(());
    }
    // unsu text
    Err(ErrorReply::from(format!(
        "one entry of the list is larger than {} MiB by itself, so it cannot be read, with or \
         without a filter",
        INSTANCES_MAX >> 20
    )))
}

/// The part of a list of what the store holds.
fn whole<T: Serialize>(row: &Arc<T>, room: &mut Room) -> bool {
    room.takes(&**row)
}

/// A copy of what the store holds: the `item` of a list of it.
fn copied<T: Clone>(row: &Arc<T>) -> T {
    (**row).clone()
}

/// The bytes that are left for an answer.
struct Room {
    left: usize,
    /// Counts them as in the reply, for which each part is encoded; else as JSON, of which no more
    /// is made than fits.
    exact: bool,
}

impl Room {
    fn json(left: usize) -> Self {
        let exact = false;
        Self { left, exact }
    }

    /// Up to [`INSTANCES_MAX`].
    fn instances() -> Self {
        Self {
            left: INSTANCES_MAX,
            exact: true,
        }
    }

    /// Whether `part` fits.
    fn takes(&mut self, part: &impl Serialize) -> bool {
        if !self.exact {
            let mut json = serde_json::Serializer::new(self);
            return part.serialize(&mut json).is_ok();
        }
        let bytes = kiyome_codec::to_vec_with(part, Options::consul());
        let left = bytes.ok().and_then(|b| self.left.checked_sub(b.len()));
        self.left = left.unwrap_or(0);
        left.is_some()
    }

    /// Whether the `parts` of all `rows` fit.
    fn takes_all<R>(&mut self, rows: Option<&[R]>, parts: impl Fn(&R, &mut Self) -> bool) -> bool {
        rows.into_iter().flatten().all(|row| parts(row, self))
    }
}

impl io::Write for Room {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let left = self.left.checked_sub(bytes.len());
        self.left = left.ok_or(io::ErrorKind::WriteZero)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A failed proposal, answered with `prefix` (ruling M4c-Q65) unless [`handle`] routes it
/// again or ends its hold.
///
/// [`handle`]: Server::handle
fn refused(prefix: &str, e: ProposeError) -> Refusal {
    match e {
        ProposeError::NotLeader { .. } => Refusal::NotLeader,
        ProposeError::LeaderChanged { .. } => Refusal::Changed,
        ProposeError::Timeout => Refusal::Timeout(failed(prefix, e)),
        // A halt reason or a Raft error can carry paths and I/O errors, so the
        // client gets a fixed text and the log the detail.
        ProposeError::Halted(_) | ProposeError::Raft(_) => {
            tracing::warn!("write refused: {:?}", crate::raft::logged(&e.to_string()));
            // unsu text
            let text = if matches!(e, ProposeError::Halted(_)) {
                "internal error: the server cannot apply writes"
            } else {
                "internal error: raft"
            };
            Refusal::Reply(failed(prefix, text))
        }
        e => Refusal::Reply(failed(prefix, e)),
    }
}

/// A forwarding failure with Consul's prefix once (`rpc.md` §9.4, ruling M4c-Q60): the
/// leader's text, which carries it already when the leader answered [`leader_changed`], or
/// the error's own. One that only says that the leader did not answer has a text that a client agent
/// knows (ruling M12-Q20).
fn prefixed(e: CallError) -> ErrorReply {
    let text = match e {
        CallError::Remote(text) => text,
        CallError::Timeout => TIMED_OUT.to_owned(),
        CallError::Read(ReadError::OverBudget) => NO_ROOM.to_owned(),
        CallError::Io(_) | CallError::Read(ReadError::Truncated | ReadError::Io(_)) => {
            format!("{LEADER_LOST}{e}")
        }
        other => other.to_string(),
    };
    if text.starts_with(FORWARDED) {
        ErrorReply::from(text)
    } else {
        ErrorReply::from(format!("{FORWARDED}{text}"))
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

#[cfg(test)]
mod tests {
    use super::*;

    // req: WIRE-004
    #[test]
    fn forwarding_failures_carry_one_prefix() {
        // rpc.md §9.4: a forwarded error gets the prefix once.
        let text = |e| prefixed(e).text;
        assert_eq!(
            text(CallError::Remote("Must provide ID".into())),
            "rpc error making call: Must provide ID"
        );
        // A leader that lost its leadership answers with the prefix already.
        let changed = leader_changed().unwrap_err().text;
        assert_eq!(text(CallError::Remote(changed.clone())), changed);
        assert_eq!(
            text(CallError::Timeout),
            "rpc error making call: RPC call timed out"
        );
        let io = || std::io::Error::other("stream closed before the reply");
        assert_eq!(
            text(CallError::Io(io())),
            "rpc error making call: the way to the leader broke: stream closed before the reply"
        );
        for (e, broke) in [
            (ReadError::Io(io()), true),
            (ReadError::Truncated, true),
            (ReadError::OverBudget, false),
            (ReadError::TooLarge { limit: 1 }, false),
        ] {
            assert_eq!(text(CallError::Read(e)).contains(LEADER_LOST), broke);
        }
    }

    // req: WIRE-004 (ruling M12-Q20)
    #[test]
    fn the_known_texts_say_what_is() {
        assert_eq!(TIMED_OUT, CallError::Timeout.to_string());
        let no_room = CallError::Read(ReadError::OverBudget);
        assert_eq!(NO_ROOM, no_room.to_string());
        for (text, n) in [
            (FULL_FOR_ADDRESS, BLOCKING_PER_IP),
            (FULL, DETACHED_MAX),
            (FULL_OF_BYTES, DETACHED_BYTES),
        ] {
            assert!(text.starts_with(&format!("more than {n} ")), "{text}");
        }
    }

    // req: ARC-6
    #[tokio::test]
    async fn slot_is_freed_with_the_reply() {
        let slot = Arc::new(());
        let reply = holding(Body::new(vec![1]), Some(Arc::clone(&slot)));
        tokio::task::yield_now().await;
        assert_eq!((Arc::strong_count(&slot), reply.charged()), (2, 1));
        // ruling: M4d-Q7: the slot goes once the reply holding it is dropped.
        drop(reply);
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        assert_eq!(Arc::strong_count(&slot), 1);
        // No slot, no charge.
        assert_eq!(holding::<()>(Body::new(vec![1]), None).charged(), 0);
    }

    // req: ARC-3
    #[tokio::test(start_paused = true)]
    async fn a_large_reply_waits_for_a_permit() {
        use std::time::Duration;

        use crate::offload::all_permits;

        // ruling: M5-Q40
        let _held = all_permits().await;
        for (len, waits) in [(LARGE - 2, false), (LARGE - 1, true)] {
            // Two bytes are the quotes.
            let reply = encode(Method::CatalogListNodes, "x".repeat(len));
            let done = tokio::time::timeout(Duration::from_secs(1), reply).await;
            assert_eq!(done.is_err(), waits, "{len}");
        }
    }

    // req: ARC-3, WIRE-004
    #[test]
    fn filtered_reads_and_kv_lists_wait_for_a_permit() {
        use std::time::Duration;

        use unsu_structs::{
            ChecksInStateRequest, DCSpecificRequest, KeyListRequest, KeyRequest,
            NodeSpecificRequest, ServiceSpecificRequest,
        };

        use crate::offload::all_permits;
        use crate::support::{Cluster, Opts, addr, enc, rpc, sim};

        const FILTERED: [Method; 9] = [
            Method::CatalogListNodes,
            Method::CatalogListServices,
            Method::CatalogServiceNodes,
            Method::CatalogNodeServices,
            Method::CatalogNodeServiceList,
            Method::HealthNodeChecks,
            Method::HealthServiceChecks,
            Method::HealthServiceNodes,
            Method::HealthChecksInState,
        ];

        fn body(method: Method, filter: &str) -> Vec<u8> {
            // `NodeService` names no node.
            let services = [Method::CatalogNodeServices, Method::CatalogNodeServiceList];
            let filter = if services.contains(&method) {
                filter.replace("Node", "ID")
            } else {
                filter.to_owned()
            };
            match method {
                Method::CatalogListNodes | Method::CatalogListServices => enc(&DCSpecificRequest {
                    filter,
                    ..DCSpecificRequest::default()
                }),
                Method::CatalogServiceNodes
                | Method::HealthServiceChecks
                | Method::HealthServiceNodes => enc(&ServiceSpecificRequest {
                    service_name: "web".into(),
                    filter,
                    ..ServiceSpecificRequest::default()
                }),
                Method::HealthChecksInState => enc(&ChecksInStateRequest {
                    state: "any".into(),
                    filter,
                    ..ChecksInStateRequest::default()
                }),
                Method::KvsGet | Method::KvsList => enc(&KeyRequest {
                    key: "a".into(),
                    ..KeyRequest::default()
                }),
                Method::KvsListKeys => enc(&KeyListRequest::default()),
                _ => enc(&NodeSpecificRequest {
                    node: "n1".into(),
                    filter,
                    ..NodeSpecificRequest::default()
                }),
            }
        }

        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            // ruling: M5-Q40
            let held = all_permits().await;
            let filtered = FILTERED.map(|m| (m, "Node != x", true));
            let plain = FILTERED.map(|m| (m, "", false));
            let kv = [
                (Method::KvsGet, "", false),
                (Method::KvsList, "", true),
                (Method::KvsListKeys, "", true),
            ];
            for (method, filter, waits) in filtered.into_iter().chain(plain).chain(kv) {
                let request = body(method, filter);
                let at = addr(1);
                let call = rpc(&at, method.name(), &request);
                let done = tokio::time::timeout(Duration::from_secs(2), call).await;
                assert_eq!(done.is_err(), waits, "{} {filter}", method.name());
            }
            drop(held);
            for method in [FILTERED[0], Method::KvsList, Method::KvsListKeys] {
                rpc(&addr(1), method.name(), &body(method, "Node != x")).await?;
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-3, ARC-6
    #[test]
    fn waiting_filters_hold_up_no_list() {
        use std::time::Duration;

        use unsu_structs::{DCSpecificRequest, KeyListRequest, KeyRequest};

        use crate::offload::all_filters;
        use crate::support::{Cluster, Opts, addr, enc, register, rpc, sim};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let filtered = |min_query_index| {
                let request = enc(&DCSpecificRequest {
                    filter: "Node != x".into(),
                    min_query_index,
                    ..DCSpecificRequest::default()
                });
                let method = Method::CatalogListNodes.name();
                tokio::spawn(async move { rpc(&addr(1), method, &request).await })
            };
            // This one waits for a change, its filter compiled already; the others for a place.
            let mut waiting = vec![filtered(1)];
            tokio::time::sleep(Duration::from_secs(1)).await;
            let held = all_filters().await;
            waiting.extend((0..6).map(|_| filtered(0)));
            c.propose(&[1], register("n1")).await?;
            tokio::time::sleep(Duration::from_secs(2)).await;
            // ruling: M5-Q40
            for (method, request) in [
                (Method::KvsListKeys, enc(&KeyListRequest::default())),
                (Method::KvsList, enc(&KeyRequest::default())),
                (Method::CatalogListNodes, enc(&DCSpecificRequest::default())),
            ] {
                let at = addr(1);
                let call = rpc(&at, method.name(), &request);
                tokio::time::timeout(Duration::from_secs(1), call).await??;
            }
            assert!(waiting.iter().all(|w| !w.is_finished()));
            drop(held);
            for w in waiting {
                w.await??;
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-3
    #[test]
    fn a_list_that_waits_for_a_permit_holds_no_copies() {
        use std::time::Duration;

        use unsu_structs::{
            ChecksInStateRequest, DCSpecificRequest, HealthCheck, NodeService, NodeSpecificRequest,
            RegisterRequest, ServiceSpecificRequest,
        };

        use crate::offload::all_permits;
        use crate::support::{Cluster, Opts, addr, enc, rpc, sim};

        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            // Six bytes each as JSON.
            let long = "\u{1}".repeat(LARGE / 5);
            let meta = (0..32).map(|i| (i.to_string(), "\u{1}".repeat(512)));
            let register = RegisterRequest {
                node: "n1".into(),
                address: "192.0.2.1".into(),
                node_meta: Some(meta.collect()),
                service: Some(Box::new(NodeService {
                    service: "web".into(),
                    address: long.clone(),
                    ..NodeService::default()
                })),
                check: Some(Box::new(HealthCheck {
                    check_id: "c".into(),
                    service_id: "web".into(),
                    output: long.clone(),
                    ..HealthCheck::default()
                })),
                ..RegisterRequest::default()
            };
            let method = Method::CatalogRegister.name();
            rpc(&addr(1), method, &enc(&register)).await?;
            let state = c.server(1).unwrap().reader().snapshot();
            let node = state.node("n1").unwrap();
            let service = state.node_services("n1").next().unwrap();
            let check = state.node_checks("n1").next().unwrap();
            let kept = || {
                let service = Arc::strong_count(service);
                [Arc::strong_count(node), service, Arc::strong_count(check)]
            };

            let of_node = enc(&NodeSpecificRequest {
                node: "n1".into(),
                ..NodeSpecificRequest::default()
            });
            let of_service = enc(&ServiceSpecificRequest {
                service_name: "web".into(),
                ..ServiceSpecificRequest::default()
            });
            let of_state = enc(&ChecksInStateRequest {
                state: "any".into(),
                ..ChecksInStateRequest::default()
            });
            let of_all = enc(&DCSpecificRequest::default());
            // ruling: M5-Q43: what waits has the store's own node, service and check.
            let before = kept();
            let _held = all_permits().await;
            for (method, request, more) in [
                (Method::CatalogListNodes, &of_all, [1, 0, 0]),
                (Method::CatalogServiceNodes, &of_service, [1, 1, 0]),
                (Method::CatalogNodeServices, &of_node, [1, 1, 0]),
                (Method::CatalogNodeServiceList, &of_node, [1, 1, 0]),
                (Method::HealthNodeChecks, &of_node, [0, 0, 1]),
                (Method::HealthServiceChecks, &of_service, [0, 0, 1]),
                (Method::HealthServiceNodes, &of_service, [1, 1, 1]),
                (Method::HealthChecksInState, &of_state, [0, 0, 1]),
            ] {
                let at = addr(1);
                let call = rpc(&at, method.name(), request);
                let mut call = std::pin::pin!(call);
                let waits = tokio::time::timeout(Duration::from_secs(1), &mut call).await;
                assert!(waits.is_err(), "{}", method.name());
                let want: Vec<_> = before.iter().zip(more).map(|(b, m)| b + m).collect();
                assert_eq!(kept().to_vec(), want, "{}", method.name());
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: CLI-002 (ruling M7-Q12): the command line reads these texts.
    #[test]
    fn a_write_left_open_is_seen_by_the_command_line() {
        let io = |text: &str| CallError::Io(std::io::Error::other(text));
        for (text, want) in [
            (leader_changed().unwrap_err().text, true),
            (failed(RAFT_APPLY_FAILED, NO_LEADER).text, true),
            (failed(RAFT_APPLY_FAILED, ProposeError::Timeout).text, true),
            (NO_COMMIT.to_owned(), true),
            (prefixed(CallError::Remote(NO_COMMIT.into())).text, true),
            (unexpected(&Applied::None).text, true),
            // as `/v1/snapshot` gives them for a restore on the leader itself
            (ProposeError::Halted(String::new()).to_string(), true),
            (ProposeError::Raft(String::new()).to_string(), true),
            (prefixed(CallError::Timeout).text, true),
            (prefixed(CallError::Seq { sent: 1, got: 2 }).text, true),
            (prefixed(io("stream closed before the reply")).text, true),
            (prefixed(io("RPC session closed")).text, false),
            (
                failed(RAFT_APPLY_FAILED, ProposeError::TooLarge).text,
                false,
            ),
            (prefixed(CallError::Remote(NO_PATH.into())).text, false),
        ] {
            assert_eq!(crate::may_have_been_done(&text), want, "{text}");
        }
        for e in [
            ProposeError::Halted(String::new()),
            ProposeError::Raft(String::new()),
        ] {
            let Refusal::Reply(e) = refused(RAFT_APPLY_FAILED, e) else {
                panic!("no answer");
            };
            assert!(crate::may_have_been_done(&e.text), "{}", e.text);
        }
    }

    // req: FSM-2
    #[test]
    fn internal_failures_answer_a_fixed_text() {
        // The detail (a path, an I/O error) goes to the log only.
        let text = |e| match refused(RAFT_APPLY_FAILED, e) {
            Refusal::Reply(r) => r.text,
            _ => String::new(),
        };
        let halted = ProposeError::Halted("write /var/lib/unsu/raft/snapshots/9.snap: EIO".into());
        assert_eq!(
            text(halted),
            "raft apply failed: internal error: the server cannot apply writes"
        );
        assert_eq!(
            text(ProposeError::Raft(
                "storage: /var/lib/unsu/raft/raft.redb".into()
            )),
            "raft apply failed: internal error: raft"
        );
    }

    // req: WIRE-004, ARC-7
    #[test]
    fn one_dial_asks_for_all_calls_whether_the_leader_still_refuses() {
        // ruling: M8-Q28: only the way from the follower to the leader is closed.
        use std::time::Duration;

        use unsu_structs::{DirEntry, KVSRequest, KeyRequest};

        use crate::support::{Cluster, Opts, addr, capture, enc, rpc, sim, wait_until};

        const HOLD: Duration = Duration::from_secs(7); // config.md §5.7
        let logs = capture::Logs::default();
        let seen = logs.clone();
        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let leader = c.wait_leader(&c.all()).await?;
            let f = c.all().into_iter().find(|i| *i != leader).unwrap();
            let s = c.server(f).unwrap();
            wait_until("the leader", || s.leader_addr() == Some(addr(leader))).await?;
            c.dials(f).lock().unwrap().fails = Some((addr(leader), Duration::ZERO));
            s.0.forward.forget(&addr(leader));
            let call = |n: u32| {
                let key = format!("k{n}");
                let (method, body) = if n.is_multiple_of(4) {
                    let set = KVSRequest {
                        op: "set".into(),
                        dir_ent: DirEntry {
                            key,
                            ..DirEntry::default()
                        },
                        ..KVSRequest::default()
                    };
                    ("KVS.Apply", enc(&set))
                } else {
                    let get = KeyRequest {
                        key,
                        ..KeyRequest::default()
                    };
                    ("KVS.Get", enc(&get))
                };
                tokio::spawn(async move {
                    let start = Instant::now();
                    (rpc(&addr(f), method, &body).await, start.elapsed())
                })
            };
            let warned = || seen.count(tracing::Level::WARN, UNREACHABLE);
            let mut calls = vec![call(1)];
            tokio::time::sleep(Duration::from_millis(100)).await;
            calls.extend((0..200).map(call));
            for call in calls {
                let (answer, took) = call.await?;
                assert!(
                    matches!(&answer, Err(CallError::Remote(e)) if e == NO_LEADER),
                    "{answer:?}"
                );
                assert!(took >= HOLD && took < HOLD + ASK_AGAIN, "{took:?}");
            }
            // Every 250 ms for 7.1 s.
            let dials = c.dials(f).lock().unwrap().failed;
            assert!((20..=30).contains(&dials), "{dials}");
            assert_eq!(warned(), 1);
            // Those that wait as the way opens are answered soon.
            let calls: Vec<_> = (0..200).map(call).collect();
            tokio::time::sleep(Duration::from_secs(1)).await;
            c.dials(f).lock().unwrap().fails = None;
            for call in calls {
                let (answer, took) = call.await?;
                answer?;
                assert!(took < Duration::from_secs(2), "{took:?}");
            }
            assert_eq!(warned(), 1);
            Ok(())
        });
        tracing::subscriber::with_default(logs, || sim.run()).unwrap();
    }

    // unsu text
    const UNREACHABLE: &str = "the leader is heard from, but cannot be reached by this server";

    /// Writes at a follower that hears its leader, and whose dials to it fail after `secs`.
    fn unreachable_leader(secs: u64) {
        use std::time::Duration;

        use crate::support::{Cluster, Opts, addr, capture, sim, wait_until};

        const HOLD: Duration = Duration::from_secs(7); // config.md §5.7
        let after = Duration::from_secs(secs);
        let logs = capture::Logs::default();
        let seen = logs.clone();
        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let leader = c.wait_leader(&c.all()).await?;
            let f = c.all().into_iter().find(|i| *i != leader).unwrap();
            let s = c.server(f).unwrap();
            wait_until("the leader", || s.leader_addr() == Some(addr(leader))).await?;
            c.dials(f).lock().unwrap().fails = Some((addr(leader), after));
            s.0.forward.forget(&addr(leader));
            let start = Instant::now();
            let writes: Vec<_> = (0..20)
                .map(|n| tokio::spawn(write(f, format!("k{n}"))))
                .collect();
            for write in writes {
                let e = write.await?.unwrap_err();
                assert_eq!(e.to_string(), NO_LEADER);
            }
            let took = start.elapsed();
            assert!(took >= HOLD && took < HOLD + ASK_AGAIN, "{took:?}");
            let warned = seen.count(tracing::Level::WARN, UNREACHABLE);
            assert_eq!(warned, 1, "dials fail after {secs} s");
            Ok(())
        });
        tracing::subscriber::with_default(logs, || sim.run()).unwrap();
    }

    // req: WIRE-004, ARC-6
    #[test]
    fn the_log_says_that_the_leader_refuses() {
        unreachable_leader(0);
    }

    // req: WIRE-004, ARC-6
    #[test]
    fn the_log_says_that_dials_to_the_leader_fail_late() {
        // As with `No route to host`.
        unreachable_leader(3);
    }

    // req: WIRE-004, ARC-6
    #[test]
    fn the_log_says_that_dials_to_the_leader_get_no_answer() {
        // As when a firewall drops the packets.
        unreachable_leader(1000);
    }

    // req: WIRE-004, ARC-6
    #[test]
    fn a_write_that_went_out_is_not_sent_again_as_its_connection_breaks() {
        // ruling: M8-Q28: the leader has done it, and leads on.
        use unsu_state::KvRead as _;

        use crate::support::{Cluster, Opts, addr, sim, wait_until};

        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let leader = c.wait_leader(&c.all()).await?;
            let f = c.all().into_iter().find(|i| *i != leader).unwrap();
            let s = c.server(f).unwrap();
            wait_until("the leader", || s.leader_addr() == Some(addr(leader))).await?;
            write(f, "first".into()).await?;
            c.dials(f).lock().unwrap().breaks = true;
            let answer = write(f, "done".into()).await;
            assert!(!c.dials(f).lock().unwrap().breaks);
            let state = c.server(leader).unwrap().reader().snapshot();
            assert!(state.kv_get("done").0.is_some());
            // The second time it would be answered.
            let e = answer.unwrap_err().to_string();
            assert!(e != NO_LEADER && !e.ends_with(LEADER_CHANGED), "{e}");
            assert_eq!(s.leader_addr(), Some(addr(leader)));
            Ok(())
        });
        sim.run().unwrap();
    }

    /// Writes `key` at server `at`.
    async fn write(at: usize, key: String) -> Result<Vec<u8>, CallError> {
        use unsu_structs::{DirEntry, KVSRequest};

        use crate::support::{addr, enc, rpc};

        let set = KVSRequest {
            op: "set".into(),
            dir_ent: DirEntry {
                key,
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        };
        rpc(&addr(at), "KVS.Apply", &enc(&set)).await
    }

    // req: WIRE-004, ARC-6
    #[test]
    fn a_write_that_still_dials_goes_to_the_next_leader() {
        // ruling: M8-Q28: the leader's host is gone, so its followers get no answer to a dial.
        use std::time::Duration;

        use unsu_state::KvRead as _;

        use crate::support::{Cluster, Opts, addr, host, sim, wait_until};

        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let leader = c.wait_leader(&c.all()).await?;
            let rest: Vec<_> = c.all().into_iter().filter(|i| *i != leader).collect();
            let f = rest[0];
            let s = c.server(f).unwrap();
            wait_until("the leader", || s.leader_addr() == Some(addr(leader))).await?;
            write(f, "first".into()).await?;
            // One that the leader has done, and whose answer is lost with it.
            turmoil::partition_oneway(host(leader), host(f));
            let done = tokio::spawn(write(f, "done".into()));
            let version = |i: usize, key: &str| {
                let entry = c.server(i)?.reader().snapshot().kv_get(key).0?;
                Some((entry.create_index, entry.modify_index))
            };
            wait_until("the write", || version(rest[1], "done").is_some()).await?;
            for i in &rest {
                turmoil::hold(host(*i), host(leader));
            }
            s.0.forward.forget(&addr(leader));
            let start = Instant::now();
            let writes: Vec<_> = (0..5)
                .map(|n| tokio::spawn(write(f, format!("k{n}"))))
                .collect();
            for write in writes {
                write.await??;
            }
            // config.md §5.7: the hold
            assert!(
                start.elapsed() < Duration::from_secs(7),
                "{:?}",
                start.elapsed()
            );
            let new = c.wait_leader(&rest).await?;
            assert!((0..5).all(|n| version(new, &format!("k{n}")).is_some()));
            // What did go out is not sent again.
            let done = done.await?.unwrap_err().to_string();
            assert!(done.ends_with(LEADER_CHANGED), "{done}");
            let (created, modified) = version(new, "done").unwrap();
            assert_eq!(created, modified);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: WIRE-004, ARC-6
    #[test]
    fn a_write_that_never_went_out_ends_with_the_hold() {
        // ruling: M8-Q28: as above, but with the default `raft_multiplier` a dial ends before the next
        // leader is there.
        use std::time::Duration;

        use crate::support::{Cluster, Opts, addr, host, sim, wait_until};

        const HOLD: Duration = Duration::from_secs(7); // config.md §5.7
        let mut sim = sim(120);
        let opts = Opts {
            performance: "raft_multiplier = 5".into(),
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 3, &opts);
        sim.client("test", async move {
            c.started().await?;
            let leader = c.wait_leader(&c.all()).await?;
            let rest: Vec<_> = c.all().into_iter().filter(|i| *i != leader).collect();
            let f = rest[0];
            let s = c.server(f).unwrap();
            wait_until("the leader", || s.leader_addr() == Some(addr(leader))).await?;
            for i in &rest {
                turmoil::hold(host(*i), host(leader));
            }
            s.0.forward.forget(&addr(leader));
            let mut writes = Vec::new();
            for n in 0..20 {
                writes.push(tokio::spawn(async move {
                    let start = Instant::now();
                    (write(f, format!("k{n}")).await, start.elapsed())
                }));
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let (mut held, mut written) = (0, 0);
            for write in writes {
                let (answer, took) = write.await?;
                match answer {
                    Ok(_) => written += 1,
                    Err(e) => {
                        assert_eq!(e.to_string(), NO_LEADER, "{took:?}");
                        held += 1;
                    }
                }
                assert!(took < HOLD + ASK_AGAIN, "{took:?}");
            }
            assert!(held > 0 && written > 0, "{held} {written}");
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004 (ruling M16-Q17)
    #[test]
    fn a_write_that_still_waits_at_the_end_of_its_hold_was_not_done() {
        use std::time::Duration;

        use unsu_state::KvRead as _;
        use unsu_structs::{DirEntry, TxnKVOp, TxnOp, TxnRequest};

        use crate::support::{Cluster, Opts, addr, enc, kv_set, rpc, sim};

        let op = TxnKVOp {
            verb: "set".into(),
            dir_ent: DirEntry {
                key: "k".into(),
                ..DirEntry::default()
            },
        };
        let set = TxnRequest {
            ops: Some(vec![TxnOp {
                kv: Some(Box::new(op)),
                ..TxnOp::default()
            }]),
            ..TxnRequest::default()
        };
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            // For those before it, and then for a slot; a transaction too.
            for (waits_for_slot, txn) in [(false, false), (true, false), (false, true)] {
                let all = u32::try_from(WRITES_MAX)?;
                let permits = Arc::clone(&s.0.writes);
                let lane = s.0.lane.write().await;
                let permits = if waits_for_slot {
                    Some(permits.acquire_many_owned(all).await?)
                } else {
                    None
                };
                let answer = if txn {
                    rpc(&addr(1), "Txn.Apply", &enc(&set)).await
                } else {
                    write(1, "k".to_owned()).await
                };
                let Err(CallError::Remote(e)) = answer else {
                    panic!("the write was served");
                };
                assert_eq!(e, NO_LEADER);
                drop((lane, permits));
                s.propose(kv_set("after", b"v".to_vec())).await?;
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert!(s.reader().snapshot().kv_get("k").0.is_none());
            }
            write(1, "k".to_owned()).await?;
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004
    #[test]
    fn a_write_that_waits_as_the_leave_begins_is_not_proposed() {
        use std::time::Duration;

        use unsu_state::KvRead as _;
        use unsu_structs::{DirEntry, KVSRequest};

        use crate::support::{Cluster, Opts, addr, enc, rpc, sim, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let all = u32::try_from(WRITES_MAX)?;
            let permits = Arc::clone(&s.0.writes).acquire_many_owned(all).await?;
            let set = |method: String| {
                let body = enc(&KVSRequest {
                    op: "set".into(),
                    dir_ent: DirEntry {
                        key: "k".into(),
                        ..DirEntry::default()
                    },
                    ..KVSRequest::default()
                });
                tokio::spawn(async move { rpc(&addr(1), &method, &body).await })
            };
            let write = set("KVS.Apply".into());
            let me = Peer {
                id: s.metrics().borrow().id,
                addr: addr(1),
            };
            let forwarded = set(format!("KVS.Apply@{}", s.target(&me)));
            wait_until("the writes to wait", || s.client_writes() == 2).await?;
            // The only voter: `Ok` at once, and it goes on leading.
            s.hand_over().await?;
            drop(permits);
            tokio::time::sleep(Duration::from_secs(1)).await;
            // The follower holds its own.
            assert!(forwarded.is_finished());
            let Err(CallError::Remote(e)) = forwarded.await? else {
                panic!("the forwarded write was served");
            };
            assert_eq!(e, LEAVING);
            assert!(!write.is_finished());
            let Err(CallError::Remote(e)) = write.await? else {
                panic!("the write was served");
            };
            assert_eq!(e, NO_LEADER);
            assert!(s.reader().snapshot().kv_get("k").0.is_none());
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004, WIRE-004
    #[test]
    fn a_leader_cut_off_while_it_hands_over_is_none_after_it() {
        use std::time::Duration;

        use crate::support::{Cluster, Opts, isolate, sim, wait_until};

        let mut sim = sim(60);
        // No leader subsystem runs here, whose calls would make openraft publish its metrics.
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
            let s = c.server(l).unwrap();
            isolate(l, &others);
            s.hand_over().await.unwrap_err();
            // ruling: M5-Q38
            wait_until("no leader", || s.leader_addr().is_none()).await?;
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert_eq!(s.leader_addr(), None);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004, WIRE-004
    #[test]
    fn a_leave_fails_no_blocked_consistent_read() {
        use std::time::Duration;

        use unsu_structs::KeyRequest;

        use crate::support::{Cluster, Opts, addr, enc, rpc, sim, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            wait_until("all to know it", || {
                let known = |i: usize| c.server(i).and_then(|s| s.leader_addr());
                c.all().into_iter().all(|i| known(i) == Some(addr(l)))
            })
            .await?;
            let mut reads = Vec::new();
            for i in c.all() {
                for wait_ms in (2_500..4_500).step_by(40) {
                    let read = enc(&KeyRequest {
                        key: "a".into(),
                        min_query_index: 1_000,
                        max_query_time: wait_ms * 1_000_000,
                        require_consistent: true,
                        ..KeyRequest::default()
                    });
                    let read = async move { rpc(&addr(i), "KVS.Get", &read).await };
                    reads.push((i, wait_ms, tokio::spawn(read)));
                    // turmoil's hosts take few connections at once.
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            s.hand_over().await?;
            for (i, wait_ms, read) in reads {
                // ruling: M5-Q41
                read.await?.unwrap_or_else(|e| panic!("{i} {wait_ms}: {e}"));
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: WIRE-004, ARC-7
    #[test]
    fn a_leader_stops_when_its_lease_ends_not_at_the_next_metrics() {
        use std::time::Duration;

        use tokio::time::Instant;

        use crate::support::{Cluster, ELECTION_MAX, Opts, isolate, sim, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
            let s = c.server(l).unwrap();
            wait_until("it to lead", || s.leader_addr().is_some()).await?;
            isolate(l, &others);
            let cut = Instant::now();
            wait_until("the end of the lease", || s.leader_addr().is_none()).await?;
            // ruling: M5-Q38. The last answer is up to a tick of 150 ms older than the cut, and
            // counts as up to another one older.
            let took = cut.elapsed();
            assert!(
                took + Duration::from_millis(350) >= ELECTION_MAX
                    && took <= ELECTION_MAX + Duration::from_millis(20),
                "{took:?}"
            );
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: WIRE-004, ARC-7
    #[test]
    fn a_single_server_leads_without_new_metrics() {
        use std::time::Duration;

        use crate::support::{Cluster, ELECTION_MAX, Opts, sim, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let s = c.server(1).unwrap();
            wait_until("it to lead", || s.leader_addr().is_some()).await?;
            s.0.raft.runtime_config().tick(false);
            tokio::time::sleep(2 * ELECTION_MAX + Duration::from_secs(1)).await;
            // ruling: M5-Q38
            assert!(s.leader_addr().is_some());
            assert_eq!(s.contact_meta(), (true, 0));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004, WIRE-004
    #[test]
    fn a_leave_does_not_prolong_what_a_transfer_allows() {
        use std::time::Duration;

        use tokio::time::Instant;

        use crate::support::{Cluster, Opts, isolate, sim, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 5, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
            let s = c.server(l).unwrap();
            wait_until("it to lead", || s.leader_addr().is_some()).await?;
            let (moving, leaving) = (s.clone(), s.clone());
            let transfer = tokio::spawn(async move { moving.transfer_leader(None).await });
            wait_until("the pause", || s.transferring()).await?;
            let start = Instant::now();
            isolate(l, &others);
            tokio::time::sleep(Duration::from_secs(2)).await;
            let leave = tokio::spawn(async move { leaving.hand_over().await });
            // Past the lease. Its client goes away, and the leave's own transfer begins.
            tokio::time::sleep(Duration::from_secs(2)).await;
            transfer.abort();
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(s.leader_addr().is_some());
            wait_until("no leader", || s.leader_addr().is_none()).await?;
            // ruling: M5-Q38: one bound from the start of the first.
            let took = start.elapsed();
            let bound = s.lease_after_pause() + super::operator::TARGET_WAIT;
            assert!(
                took + Duration::from_millis(20) >= bound
                    && took <= bound + Duration::from_millis(50),
                "{took:?}"
            );
            assert!(!leave.is_finished());
            leave.await?.unwrap_err();
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004, WIRE-004
    #[test]
    fn a_leave_does_not_revive_what_an_ended_transfer_allowed() {
        use std::time::Duration;

        use tokio::time::Instant;

        use crate::support::{Cluster, Opts, isolate, sim, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
            let s = c.server(l).unwrap();
            wait_until("it to lead", || s.leader_addr().is_some()).await?;
            let start = Instant::now();
            let (moving, leaving) = (s.clone(), s.clone());
            let transfer = tokio::spawn(async move { moving.transfer_leader(None).await });
            tokio::time::sleep(Duration::from_millis(200)).await;
            transfer.abort();
            wait_until("the end of the pause", || !s.transferring()).await?;
            isolate(l, &others);
            wait_until("no leader", || s.leader_addr().is_none()).await?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            let leave = tokio::spawn(async move { leaving.hand_over().await });
            // ruling: M5-Q38. Within one bound of the start of that transfer.
            while start.elapsed() < s.transfer_bound() {
                assert_eq!(s.leader_addr(), None, "{:?}", start.elapsed());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            leave.await?.unwrap_err();
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004
    #[test]
    fn a_hand_over_that_raft_ends_says_so() {
        use crate::support::{Cluster, Opts, sim, wait_until};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let s = c.server(c.wait_leader(&c.all()).await?).unwrap();
            let leaving = s.clone();
            let over = tokio::spawn(async move { leaving.hand_over().await });
            wait_until("the hand-over", || s.transferring()).await?;
            s.0.raft.shutdown().await?;
            assert_eq!(
                over.await?.unwrap_err(),
                "leadership transfer did not complete: Raft stopped"
            );
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-6, CAT-003
    #[test]
    fn a_read_of_a_service_watches_one_key() {
        use std::time::Duration;

        use unsu_structs::{NodeService, RegisterRequest, ServiceSpecificRequest};

        use crate::support::{Cluster, Opts, addr, enc, rpc, sim};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            for i in 0..50 {
                let register = RegisterRequest {
                    node: format!("n{i}"),
                    address: "192.0.2.1".into(),
                    service: Some(Box::new(NodeService {
                        service: "web".into(),
                        ..NodeService::default()
                    })),
                    ..RegisterRequest::default()
                };
                s.propose(entry(MessageType::Register, &register).unwrap())
                    .await?;
            }
            for method in [Method::CatalogServiceNodes, Method::HealthServiceNodes] {
                let request = enc(&ServiceSpecificRequest {
                    service_name: "web".into(),
                    min_query_index: 1 << 20,
                    ..ServiceSpecificRequest::default()
                });
                let watched = || s.reader().watch_registrations();
                let before = watched();
                let at = addr(1);
                let call = rpc(&at, method.name(), &request);
                let mut call = std::pin::pin!(call);
                let waits = tokio::time::timeout(Duration::from_secs(1), &mut call).await;
                assert!(waits.is_err(), "{}", method.name());
                // The other one hears of a restore.
                assert!(watched() <= before + 2, "{}: {}", method.name(), watched());
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-3
    #[test]
    fn the_first_read_of_many_instances_waits_for_a_permit() {
        use std::time::Duration;

        use unsu_structs::{
            HealthCheck, NodeService, PreparedQuery, PreparedQueryExecuteRequest,
            PreparedQueryRequest, RegisterRequest, ServiceQuery, ServiceSpecificRequest,
        };

        use crate::offload::all_permits;
        use crate::support::{Cluster, Opts, addr, enc, rpc, sim};

        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let register = |i: usize| RegisterRequest {
                node: "n1".into(),
                address: "192.0.2.1".into(),
                service: Some(Box::new(NodeService {
                    id: format!("web{i}"),
                    service: "web".into(),
                    ..NodeService::default()
                })),
                check: Some(Box::new(HealthCheck {
                    check_id: "c".into(),
                    status: "critical".into(),
                    ..HealthCheck::default()
                })),
                ..RegisterRequest::default()
            };
            let query = PreparedQueryRequest {
                op: "create".into(),
                query: Some(Box::new(PreparedQuery {
                    name: "q".into(),
                    service: ServiceQuery {
                        service: "web".into(),
                        ..ServiceQuery::default()
                    },
                    ..PreparedQuery::default()
                })),
                ..PreparedQueryRequest::default()
            };
            rpc(&addr(1), Method::PreparedQueryApply.name(), &enc(&query)).await?;
            // Neither has a large answer.
            let passing = enc(&ServiceSpecificRequest {
                service_name: "web".into(),
                health_filter_type: 2,
                ..ServiceSpecificRequest::default()
            });
            let execute = enc(&PreparedQueryExecuteRequest {
                query_id_or_name: "q".into(),
                ..PreparedQueryExecuteRequest::default()
            });
            // ruling: M5-Q40. The check of the node counts with each instance.
            for (more, waits) in [(0..499, false), (499..500, true)] {
                for i in more {
                    s.propose(entry(MessageType::Register, &register(i)).unwrap())
                        .await?;
                }
                let _held = all_permits().await;
                for (method, request) in [
                    (Method::HealthServiceNodes, &passing),
                    (Method::PreparedQueryExecute, &execute),
                ] {
                    let at = addr(1);
                    let call = rpc(&at, method.name(), request);
                    let done = tokio::time::timeout(Duration::from_secs(2), call).await;
                    assert_eq!(done.is_err(), waits, "{}", method.name());
                }
            }
            Ok(())
        });
        sim.run().unwrap();
    }
}
