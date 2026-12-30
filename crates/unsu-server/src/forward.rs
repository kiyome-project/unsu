//! Leader forwarding and the no-leader hold (`rpc.md` §9.3, §9.4; rulings M4c-Q59 to Q62,
//! Q72, Q73).

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_raft::openraft::{BasicNode, RaftMetrics, ServerState};
use kiyome_rpc::{BoxIo, CallError, ClientTls, HeldReply, Net, Pool, PoolConfig, Preamble};
use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;
use unsu_config::{Config, RpcTls};
use unsu_rpc::{GROUP_LEN, Target};

use crate::Server;
use crate::server::leading;

// rpc.md §1: the TLS upgrade byte and the msgpack-RPC yamux session byte.
const RPC_TLS: u8 = 0x03;
pub(crate) const RPC_MULTIPLEX_V2: u8 = 0x04;

/// The streams of one forwarding session (ruling M4c-Q60).
const STREAMS: usize = 256;

/// The most sessions to one leader for blocking reads (ruling M4c-Q85).
pub(crate) const BLOCKING_SESSIONS: usize = 16;

/// The largest reply value a blocking-read session takes: each detached read holds its reply,
/// and one KV change can wake all of them at once.
// ruling: M4c-Q86
const BLOCKING_MAX_VALUE: usize = 16 << 20;

/// The bytes that replies to forwarded blocking reads may hold together, the size of the
/// listener budget.
// ruling: M4c-Q90
pub const BLOCKING_REPLY_BUDGET: usize = 256 << 20;

/// A call to the leader, or of a client agent to a server, behind a trait object so that neither is
/// generic over the network.
pub trait Forward: Send + Sync {
    /// Calls `method` with the client's `body` on the leader at `addr`; `blocking` for reads
    /// with `MinQueryIndex` above 0. `sent` is set just before the request goes out.
    fn call<'a>(
        &'a self,
        addr: &'a str,
        method: &'a str,
        body: &'a [u8],
        blocking: bool,
        sent: &'a AtomicBool,
    ) -> Pin<Box<dyn Future<Output = Result<HeldReply, CallError>> + Send + 'a>>;

    /// Drops the sessions to `addr`, if it is the leader last called (ruling M4c-Q82).
    fn forget(&self, addr: &str);

    /// Calls `method` with `body` on the server at `addr`, any server, within `timeout`, on a
    /// pool of its own, so the leader's sessions stay (ruling M4d-Q34).
    fn call_to<'a>(
        &'a self,
        addr: &'a str,
        method: &'a str,
        body: &'a [u8],
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>;

    /// Opens a connection of type `byte` to `addr` with the pools' preamble (TLS when it is
    /// on), within `limits.rpc_handshake_timeout` (ruling M4c-Q38).
    fn dial<'a>(
        &'a self,
        addr: &'a str,
        byte: u8,
    ) -> Pin<Box<dyn Future<Output = io::Result<BoxIo>> + Send + 'a>>;
}

/// The forwarding sessions to the leader, for the leader last called: one for calls (ruling
/// M4c-Q60) and up to [`BLOCKING_SESSIONS`] for blocking reads (ruling M4c-Q85). A call to
/// another address drops them (ruling M4c-Q82).
pub struct Forwarder<N: Net> {
    net: N,
    cfg: PoolConfig,
    /// `cfg` with [`BLOCKING_MAX_VALUE`] and the reply budget, for the blocking-read sessions.
    blocking_cfg: PoolConfig,
    pools: Mutex<Option<Pools<N>>>,
    /// The sessions of [`Forward::call_to`]: one stream each, closed after [`OTHERS_IDLE`].
    others: Pool<N>,
}

/// How long an idle [`Forward::call_to`] session stays open (unsu value).
// ruling: M4d-Q34
const OTHERS_IDLE: Duration = Duration::from_secs(10);

/// The largest reply a [`Forward::call_to`] session takes (unsu value): its callers read
/// `Status.Peers` (bootstrap) from any member that claims to be a server, and
/// `Status.RaftStats` (the health loop, ruling M4d-Q53) and `Unsu.Elect` (ruling M8-Q7) from any
/// Raft member; all at most a few hundred bytes.
// ruling: M4d-Q47
const OTHERS_MAX_VALUE: usize = 64 << 10;

/// The pools of one leader; each pool holds one session to it.
struct Pools<N: Net> {
    addr: String,
    calls: Arc<Pool<N>>,
    blocking: Vec<Arc<Lane<N>>>,
}

/// A blocking-read session and its calls in flight.
struct Lane<N: Net> {
    pool: Pool<N>,
    calls: AtomicUsize,
}

/// One call in flight on a lane, counted until dropped.
struct InFlight<N: Net>(Arc<Lane<N>>);

impl<N: Net> InFlight<N> {
    fn new(lane: &Arc<Lane<N>>) -> Self {
        lane.calls.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(lane))
    }
}

impl<N: Net> Drop for InFlight<N> {
    fn drop(&mut self) {
        self.0.calls.fetch_sub(1, Ordering::Relaxed);
    }
}

impl<N: Net> Forwarder<N> {
    /// The lane with the fewest calls in flight; a new one only when every lane is at its
    /// stream limit and fewer than [`BLOCKING_SESSIONS`] are open (ruling M4c-Q85).
    fn lane(&self, lanes: &mut Vec<Arc<Lane<N>>>) -> InFlight<N> {
        let calls = |l: &Arc<Lane<N>>| l.calls.load(Ordering::Relaxed);
        match lanes.iter().min_by_key(|l| calls(l)) {
            Some(l) if calls(l) < STREAMS || lanes.len() >= BLOCKING_SESSIONS => InFlight::new(l),
            _ => {
                let lane = Arc::new(Lane {
                    pool: Pool::new(self.net.clone(), self.blocking_cfg.clone()),
                    calls: AtomicUsize::new(0),
                });
                lanes.push(Arc::clone(&lane));
                InFlight::new(&lane)
            }
        }
    }
}

impl<N: Net> Forward for Forwarder<N> {
    fn call<'a>(
        &'a self,
        addr: &'a str,
        method: &'a str,
        body: &'a [u8],
        blocking: bool,
        sent: &'a AtomicBool,
    ) -> Pin<Box<dyn Future<Output = Result<HeldReply, CallError>> + Send + 'a>> {
        let mut pools = self.pools.lock().unwrap_or_else(PoisonError::into_inner);
        let mut current = match pools.take() {
            Some(p) if p.addr == addr => p,
            _ => Pools {
                addr: addr.to_owned(),
                calls: Arc::new(Pool::new(self.net.clone(), self.cfg.clone())),
                blocking: Vec::new(),
            },
        };
        let call: Pin<Box<dyn Future<Output = _> + Send + 'a>> = if blocking {
            // Counted from here: a call dropped before it runs is uncounted with it.
            let lane = self.lane(&mut current.blocking);
            Box::pin(async move { lane.0.pool.call_noting_sent(addr, method, body, sent).await })
        } else {
            let pool = Arc::clone(&current.calls);
            Box::pin(async move { pool.call_noting_sent(addr, method, body, sent).await })
        };
        *pools = Some(current);
        call
    }

    fn forget(&self, addr: &str) {
        let mut pools = self.pools.lock().unwrap_or_else(PoisonError::into_inner);
        if pools.as_ref().is_some_and(|p| p.addr == addr) {
            *pools = None;
        }
    }

    fn call_to<'a>(
        &'a self,
        addr: &'a str,
        method: &'a str,
        body: &'a [u8],
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        Box::pin(async move {
            tokio::time::timeout(timeout, self.others.call(addr, method, body))
                .await
                .unwrap_or(Err(CallError::Timeout))
        })
    }

    fn dial<'a>(
        &'a self,
        addr: &'a str,
        byte: u8,
    ) -> Pin<Box<dyn Future<Output = io::Result<BoxIo>> + Send + 'a>> {
        let p = Preamble {
            tls: self.cfg.preamble.tls.clone(),
            byte,
        };
        Box::pin(
            async move { kiyome_rpc::dial(&self.net, addr, &p, self.cfg.connect_timeout).await },
        )
    }
}

/// The forwarding pools of ruling M4c-Q60; the blocking-read sessions share `reply_budget`
/// (ruling M4c-Q90).
pub fn forwarder<N: Net>(
    net: N,
    cfg: &Config,
    tls: Option<&RpcTls>,
    reply_budget: Arc<Semaphore>,
) -> Forwarder<N> {
    let mut p = PoolConfig::new(Preamble {
        tls: tls.map(|t| ClientTls {
            byte: Some(RPC_TLS),
            config: Arc::clone(&t.client),
            server_name: t.server_name.clone(),
        }),
        byte: RPC_MULTIPLEX_V2,
    });
    // ruling: M4c-Q60 (M4-Q4).
    p.max_value = 64 << 20;
    p.max_streams = STREAMS;
    p.connect_timeout = cfg.limits.rpc_handshake_timeout;
    p.header_options = Options::consul();
    // ruling: M4c-Q82: each call carries its own deadline, so the pool sets none.
    p.call_timeout = Duration::MAX;
    let blocking_cfg = PoolConfig {
        max_value: BLOCKING_MAX_VALUE,
        reply_budget: Some(reply_budget),
        ..p.clone()
    };
    let others = PoolConfig {
        max_value: OTHERS_MAX_VALUE,
        max_streams: 1,
        idle_timeout: OTHERS_IDLE,
        ..p.clone()
    };
    Forwarder {
        others: Pool::new(net.clone(), others),
        net,
        cfg: p,
        blocking_cfg,
        pools: Mutex::new(None),
    }
}

/// Another server that leads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Peer {
    /// Its node ID.
    pub(crate) id: u128,
    /// Its RPC address.
    pub(crate) addr: String,
}

/// Who takes a call that needs the leader.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Leader {
    /// This server: it leads and has applied its term's first entry.
    Me,
    /// Another server.
    Other(Peer),
}

impl Server {
    /// The leader, waiting up to `hold` for one (ruling M4c-Q61); `None` when none appeared.
    pub(crate) async fn await_leader(&self, hold: Duration) -> Option<Leader> {
        self.wait_for(Instant::now() + hold, |m| self.leader_of(m))
            .await
    }

    /// Whether `m`, the metrics as they are now, shows this server as a leader that a quorum has
    /// answered within openraft's lease, before whose end no other server can lead (ruling
    /// M5-Q38). One that none answers steps down only after three leases (ruling M8-Q27).
    ///
    /// No answer at all (`None`) is no quorum either. After an election the first one comes before
    /// the entry that [`leading`] waits for can commit. A leader that restarts goes on as the
    /// leader, with that entry applied, and does not know what happened meanwhile. A single voter
    /// is its own quorum, whatever its core does.
    ///
    /// During a leadership transfer the lease is not asked ([`Transfers::exempt_until`]).
    ///
    /// [`Transfers::exempt_until`]: crate::endpoints::Transfers::exempt_until
    pub(crate) fn leads(&self, m: &RaftMetrics<u128, BasicNode>) -> bool {
        let exempt_until = self.0.transfers.borrow().exempt_until;
        let exempt = exempt_until.is_some_and(|until| Instant::now() < until);
        self.has_quorum(m) || exempt && m.state == ServerState::Leader
    }

    /// [`Server::leads`] without what a transfer allows.
    pub(crate) fn has_quorum(&self, m: &RaftMetrics<u128, BasicNode>) -> bool {
        let lease = unsu_config::raft_timings(&self.0.config).0.election_max_ms;
        let age = self.0.quorum_ack.age(m);
        let alone = || {
            let members = m.membership_config.membership();
            members.voter_ids().eq([m.id])
        };
        m.state == ServerState::Leader
            && (age.is_some_and(|age| age <= Duration::from_millis(lease)) || alone())
    }

    /// Whether this server leads ([`Server::leads`]), and the time since it last heard what makes
    /// it answer: as the leader a quorum, else a leader's accepted request, or the quorum that it
    /// had until it stepped down. `None` before any.
    pub(crate) fn heard(&self, m: &RaftMetrics<u128, BasicNode>) -> (bool, Option<Duration>) {
        if m.state == ServerState::Leader {
            (self.leads(m), self.0.quorum_ack.age(m))
        } else {
            let ages = [self.last_contact_age(), self.0.quorum_ack.age(m)];
            (false, ages.into_iter().flatten().min())
        }
    }

    /// The leader that `m` names, unless this server has waited for it in vain: openraft names it
    /// until another vote comes, and a server without a majority gives none (ruling M8-Q27).
    pub(crate) fn known_leader(&self, m: &RaftMetrics<u128, BasicNode>) -> Option<u128> {
        m.current_leader
            .filter(|_| *self.0.lost.borrow() != Some(m.vote))
    }

    /// The leader that `m` shows, if one takes calls now.
    pub(crate) fn leader_of(&self, m: &RaftMetrics<u128, BasicNode>) -> Option<Leader> {
        let id = self.known_leader(m)?;
        if id == m.id {
            return leading(m).filter(|_| self.leads(m)).map(|_| Leader::Me);
        }
        let addr = &m.membership_config.membership().get_node(&id)?.addr;
        // A node entry naming this server would forward to itself.
        (*addr != self.0.rpc_addr).then(|| {
            let addr = addr.clone();
            Leader::Other(Peer { id, addr })
        })
    }

    /// Waits until `deadline` for this server to see another leader than `leader`, or none;
    /// `false` when it did not.
    pub(crate) async fn led_by_other(&self, leader: &Peer, deadline: Instant) -> bool {
        let same = Some(Leader::Other(leader.clone()));
        self.wait_for(deadline, |m| (self.leader_of(m) != same).then_some(()))
            .await
            .is_some()
    }

    /// Whether this server, as the leader, answers a write or a consistent read (`renews`) as a
    /// server without a leader does, because it leaves or hands over: each renews the followers'
    /// leases, and a write makes the next leader's log too short, so under a steady load no other
    /// server could win (rulings M4d-Q107, M8-Q20). What it took before is finished.
    pub(crate) fn defers(&self, renews: bool) -> bool {
        renews && (self.0.leaving.load(Ordering::SeqCst) || self.0.transfers.borrow().running)
    }

    /// What this server puts on a call it forwards to `leader`: at that address may be another
    /// server by now, one that leads a group of its own (ruling M4d-Q118).
    pub(crate) fn target(&self, leader: &Peer) -> Target {
        Target {
            group: self.0.group.group().wire(),
            node: leader.id,
        }
    }

    /// Whether this server takes a call forwarded to `to` (ruling M4d-Q118). A sender without a
    /// group ID may be joining; one with an ID shows a server without one nothing it could check.
    pub(crate) fn takes(&self, to: &Target) -> bool {
        let me = self.0.raft.metrics().borrow().id;
        to.node == me && (to.group == [0; GROUP_LEN] || Some(to.group) == self.group())
    }

    /// Waits until `deadline` for a leader and an applied entry of its term here, as a stale
    /// read without Raft state needs (ruling M4c-Q73); `false` when none came.
    pub(crate) async fn await_synced(&self, deadline: Instant) -> bool {
        self.wait_for(deadline, |m| {
            let term = m.last_applied.map(|id| id.leader_id.term);
            (self.known_leader(m).is_some() && term == Some(m.current_term)).then_some(())
        })
        .await
        .is_some()
    }

    /// Waits until `deadline` for openraft's metrics to differ from `seen`, or for a new quorum
    /// ack, or for its leader to be lost or back; `false` when none came. openraft publishes its metrics after every event,
    /// changed or not, and the lease timer grows on each, so neither counts. An ack shrinks the
    /// timer, measured against the last value looked at: `seen` was taken before the attempt,
    /// and the timer may have grown and shrunk back to it since.
    pub(crate) async fn moved(
        &self,
        seen: &RaftMetrics<u128, BasicNode>,
        deadline: Instant,
    ) -> bool {
        let rest = |m: &RaftMetrics<u128, BasicNode>| RaftMetrics {
            millis_since_quorum_ack: None,
            ..m.clone()
        };
        let seen_rest = rest(seen);
        let mut lease = self.0.raft.metrics().borrow().millis_since_quorum_ack;
        let lost = *self.0.lost.borrow();
        self.wait_for(deadline, |m| {
            let acked = m.millis_since_quorum_ack < lease;
            lease = m.millis_since_quorum_ack;
            (acked || *self.0.lost.borrow() != lost || rest(m) != seen_rest).then_some(())
        })
        .await
        .is_some()
    }

    /// The first `Some` of `f` on openraft's metrics, looking again on each change until
    /// `deadline`; `None` at the deadline or when Raft stopped.
    ///
    /// `f` runs under the channel's read guard, so it must not borrow the metrics again (no
    /// `leader_addr`, `peers` or `contact_meta`): a second read behind openraft's waiting write
    /// blocks both for good.
    pub(crate) async fn wait_for<T>(
        &self,
        deadline: Instant,
        mut f: impl FnMut(&RaftMetrics<u128, BasicNode>) -> Option<T>,
    ) -> Option<T> {
        let mut metrics = self.0.raft.metrics();
        loop {
            if let Some(found) = f(&metrics.borrow_and_update()) {
                return Some(found);
            }
            match tokio::time::timeout_at(deadline, metrics.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) | Err(_) => return None,
            }
        }
    }

    /// Records an accepted request of a leader (rulings M4c-Q62, M5-Q9).
    pub(crate) fn contact(&self) {
        *self
            .0
            .last_contact
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
    }

    /// `KnownLeader` and `LastContact` in nanoseconds for a read answered here (rulings M4c-Q62,
    /// M5-Q9): 0 on the leader, else the time since the last accepted request of a leader, 0
    /// before any. Before any it knows no leader either: openraft names the one it stored before
    /// the restart. A leader without its quorum ([`Server::leads`]) knows none, and counts from
    /// the last answer of a quorum.
    pub(crate) fn contact_meta(&self) -> (bool, i64) {
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let (leads, age) = self.heard(&m);
        if leads {
            return (true, 0);
        }
        let follows = m.state != ServerState::Leader && self.known_leader(&m).is_some();
        let nanos = |d: Duration| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
        (follows && age.is_some(), age.map_or(0, nanos))
    }
}

/// When a quorum last answered this server as the leader. openraft gives the age of that answer
/// only as it is when it publishes its metrics, up to a tick ago, or longer when its core stalls
/// (ruling M5-Q38).
pub(crate) struct QuorumAck(Mutex<Looks>);

struct Looks {
    metrics: watch::Receiver<RaftMetrics<u128, BasicNode>>,
    /// The last look at the metrics.
    last: Instant,
    /// When the quorum answered, at the latest.
    answered: Option<Instant>,
}

impl QuorumAck {
    pub(crate) fn new(metrics: watch::Receiver<RaftMetrics<u128, BasicNode>>) -> Self {
        Self(Mutex::new(Looks {
            metrics,
            last: Instant::now(),
            answered: None,
        }))
    }

    /// The age of the last answer now, `None` when `m` knows none. `m` is borrowed from the
    /// metrics, so nothing newer is published meanwhile. Called for each publication.
    ///
    /// Nobody knows when a publication came that is new here: when the core stalls, the task that
    /// watches the metrics can be stuck behind it. It came after the last look, so that counts.
    /// The age is then never too low, and on a healthy leader a tick too high; after a long gap it
    /// is right again with the next publication.
    pub(crate) fn age(&self, m: &RaftMetrics<u128, BasicNode>) -> Option<Duration> {
        let mut looks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        // An error means that Raft stopped: nothing new comes.
        if looks.metrics.has_changed().unwrap_or(false) {
            looks.metrics.mark_unchanged();
            // openraft rounds down.
            let ago = m
                .millis_since_quorum_ack
                .map(|ms| Duration::from_millis(ms + 1));
            // One that has stepped down still tells how old its data can be.
            if ago.is_some() || m.state == ServerState::Leader {
                looks.answered = ago.and_then(|ago| looks.last.checked_sub(ago));
            }
        }
        looks.last = Instant::now();
        looks.answered.map(|at| at.elapsed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: WIRE-004, ARC-7
    #[tokio::test(start_paused = true)]
    async fn a_late_look_at_the_metrics_makes_no_answer_younger() {
        const TICK: Duration = Duration::from_millis(150);
        let (metrics, rx) = watch::channel(RaftMetrics::new_initial(1));
        let ack = QuorumAck::new(rx);
        let publish = |ms| metrics.send_modify(|m| m.millis_since_quorum_ack = ms);
        let age = || ack.age(&metrics.borrow());
        // A server that has just started, then elected.
        publish(None);
        assert_eq!(age(), None);
        // A healthy leader is at most a tick ahead of its time, however long it is idle.
        for _ in 0..100 {
            tokio::time::sleep(TICK).await;
            publish(Some(3));
            let age = age().unwrap();
            assert!(age >= Duration::from_millis(3) && age < 2 * TICK, "{age:?}");
        }
        // ruling: M5-Q38: one more publication, then the core stalls, and nobody looks meanwhile.
        for stall in [Duration::from_secs(1), Duration::from_secs(5)] {
            publish(Some(3));
            tokio::time::sleep(stall).await;
            assert!(age().unwrap() >= stall, "{:?}", age());
            // The next one is seen in time again.
            tokio::time::sleep(TICK).await;
            publish(Some(3));
            assert!(age().unwrap() < 2 * TICK, "{:?}", age());
        }
        // It steps down, then leads again: only an answer in the new term counts for that.
        let was = age().unwrap();
        metrics.send_modify(|m| {
            (m.state, m.millis_since_quorum_ack) = (ServerState::Follower, None);
        });
        tokio::time::sleep(TICK).await;
        assert_eq!(age(), Some(was + TICK));
        metrics.send_modify(|m| m.state = ServerState::Leader);
        assert_eq!(age(), None);
    }
}
