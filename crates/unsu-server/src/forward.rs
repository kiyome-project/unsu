//! Leader forwarding and the no-leader hold (`rpc.md` §9.3, §9.4; rulings M4c-Q59 to Q62,
//! Q72, Q73).

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_raft::openraft::{BasicNode, RaftMetrics, ServerState};
use kiyome_rpc::{CallError, ClientTls, Net, Pool, PoolConfig, Preamble};
use tokio::time::Instant;
use unsu_config::{Config, RpcTls};

use crate::Server;
use crate::server::leading;

// rpc.md §1: the TLS upgrade byte and the msgpack-RPC yamux session byte.
const RPC_TLS: u8 = 0x03;
const RPC_MULTIPLEX_V2: u8 = 0x04;

/// A call to the leader, behind a trait object so `Server` is not generic over the network.
pub(crate) trait Forward: Send + Sync {
    /// Calls `method` with the client's `body` on the leader at `addr`; `blocking` for reads
    /// with `MinQueryIndex` above 0.
    fn call<'a>(
        &'a self,
        addr: &'a str,
        method: &'a str,
        body: &'a [u8],
        blocking: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>;

    /// Drops the sessions to `addr`, if it is the leader last called (ruling M4c-Q82).
    fn forget(&self, addr: &str);
}

/// The two forwarding sessions to the leader (ruling M4c-Q60), for the leader last called: a
/// call to another address drops them (ruling M4c-Q82).
pub(crate) struct Forwarder<N: Net> {
    net: N,
    cfg: PoolConfig,
    pools: Mutex<Option<Pools<N>>>,
}

/// The pools of one leader.
struct Pools<N: Net> {
    addr: String,
    calls: Arc<Pool<N>>,
    blocking: Arc<Pool<N>>,
}

impl<N: Net> Forward for Forwarder<N> {
    fn call<'a>(
        &'a self,
        addr: &'a str,
        method: &'a str,
        body: &'a [u8],
        blocking: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        let mut pools = self.pools.lock().unwrap_or_else(PoisonError::into_inner);
        let current = match pools.take() {
            Some(p) if p.addr == addr => p,
            _ => Pools {
                addr: addr.to_owned(),
                calls: Arc::new(Pool::new(self.net.clone(), self.cfg.clone())),
                blocking: Arc::new(Pool::new(self.net.clone(), self.cfg.clone())),
            },
        };
        let pool = Arc::clone(if blocking {
            &current.blocking
        } else {
            &current.calls
        });
        *pools = Some(current);
        Box::pin(async move { pool.call(addr, method, body).await })
    }

    fn forget(&self, addr: &str) {
        let mut pools = self.pools.lock().unwrap_or_else(PoisonError::into_inner);
        if pools.as_ref().is_some_and(|p| p.addr == addr) {
            *pools = None;
        }
    }
}

/// The forwarding pools of ruling M4c-Q60.
pub(crate) fn forwarder<N: Net>(net: N, cfg: &Config, tls: Option<&RpcTls>) -> Forwarder<N> {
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
    p.max_streams = 256;
    p.connect_timeout = cfg.limits.rpc_handshake_timeout;
    p.header_options = Options::consul();
    // ruling: M4c-Q82: each call carries its own deadline, so the pool sets none.
    p.call_timeout = Duration::MAX;
    Forwarder {
        net,
        cfg: p,
        pools: Mutex::new(None),
    }
}

/// Who takes a call that needs the leader.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Leader {
    /// This server: it leads and has applied its term's first entry.
    Me,
    /// The leader at this RPC address.
    Other(String),
}

impl Server {
    /// The leader, waiting up to `hold` for one (ruling M4c-Q61); `None` when none appeared.
    pub(crate) async fn await_leader(&self, hold: Duration) -> Option<Leader> {
        self.wait_for(Instant::now() + hold, |m| self.leader_of(m))
            .await
    }

    /// The leader that `m` shows, if one takes calls now.
    pub(crate) fn leader_of(&self, m: &RaftMetrics<u128, BasicNode>) -> Option<Leader> {
        let id = m.current_leader?;
        if id == m.id {
            return leading(m).map(|_| Leader::Me);
        }
        let addr = &m.membership_config.membership().get_node(&id)?.addr;
        // Review M1: a node entry naming this server would forward to itself.
        (*addr != self.0.rpc_addr).then(|| Leader::Other(addr.clone()))
    }

    /// Waits until `deadline` for a leader and an applied entry of its term here, as a stale
    /// read without Raft state needs (ruling M4c-Q73); `false` when none came.
    pub(crate) async fn await_synced(&self, deadline: Instant) -> bool {
        self.wait_for(deadline, |m| {
            let term = m.last_applied.map(|id| id.leader_id.term);
            (m.current_leader.is_some() && term == Some(m.current_term)).then_some(())
        })
        .await
        .is_some()
    }

    /// Waits until `deadline` for openraft's metrics to differ from `seen`, or for a new quorum
    /// ack; `false` when neither came. openraft publishes its metrics after every event,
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
        self.wait_for(deadline, |m| {
            let acked = m.millis_since_quorum_ack < lease;
            lease = m.millis_since_quorum_ack;
            (acked || rest(m) != seen_rest).then_some(())
        })
        .await
        .is_some()
    }

    /// The first `Some` of `f` on openraft's metrics, looking again on each change until
    /// `deadline`; `None` at the deadline or when Raft stopped.
    ///
    /// `f` runs under the channel's read guard, so it must not borrow the metrics again (no
    /// `leader_addr`, `peers` or `contact_meta`): a second read behind openraft's waiting write
    /// blocks both for good (final review I1).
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

    /// Records a served `0x55` request (ruling M4c-Q62).
    pub(crate) fn contact(&self) {
        *self
            .0
            .last_contact
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
    }

    /// `KnownLeader` and `LastContact` in nanoseconds for a read answered here (ruling
    /// M4c-Q62): 0 on the leader, else the time since the last served `0x55` request, 0 before
    /// any.
    pub(crate) fn contact_meta(&self) -> (bool, i64) {
        let (known, leads) = {
            let m = self.0.raft.metrics();
            let m = m.borrow();
            (m.current_leader.is_some(), m.state == ServerState::Leader)
        };
        let last = *self
            .0
            .last_contact
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let since = match last {
            Some(t) if !leads => i64::try_from(t.elapsed().as_nanos()).unwrap_or(i64::MAX),
            _ => 0,
        };
        (known, since)
    }
}
