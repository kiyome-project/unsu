//! Leader forwarding and the no-leader hold (`rpc.md` §9.3, §9.4; rulings M4c-Q59 to Q62,
//! Q72, Q73).

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, PoisonError};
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
/// The longest blocking wait: 600 s plus its jitter of up to 1/16 (`rpc.md` §9.5).
const LONGEST_WAIT: Duration = Duration::from_millis(637_500);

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
}

/// The two forwarding sessions to the leader (ruling M4c-Q60).
pub(crate) struct Forwarder<N: Net> {
    calls: Pool<N>,
    blocking: Pool<N>,
}

impl<N: Net> Forward for Forwarder<N> {
    fn call<'a>(
        &'a self,
        addr: &'a str,
        method: &'a str,
        body: &'a [u8],
        blocking: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        let pool = if blocking {
            &self.blocking
        } else {
            &self.calls
        };
        Box::pin(pool.call(addr, method, body))
    }
}

/// The forwarding pools of ruling M4c-Q60.
pub(crate) fn forwarder<N: Net>(net: N, cfg: &Config, tls: Option<&RpcTls>) -> Forwarder<N> {
    let pool = |net, call_timeout| {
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
        p.call_timeout = call_timeout;
        p.header_options = Options::consul();
        Pool::new(net, p)
    };
    Forwarder {
        blocking: pool(net.clone(), LONGEST_WAIT + cfg.limits.rpc_client_timeout),
        calls: pool(net, cfg.limits.rpc_client_timeout),
    }
}

/// Who takes a call that needs the leader.
#[derive(Debug)]
pub(crate) enum Leader {
    /// This server: it leads and has applied its term's first entry.
    Me,
    /// The leader at this RPC address.
    Other(String),
}

impl Server {
    /// The leader, waiting up to `hold` for one (ruling M4c-Q61); `None` when none appeared.
    pub(crate) async fn await_leader(&self, hold: Duration) -> Option<Leader> {
        self.wait_for(Instant::now() + hold, |m| {
            let id = m.current_leader?;
            if id == m.id {
                return leading(m).map(|_| Leader::Me);
            }
            let node = m.membership_config.membership().get_node(&id)?;
            Some(Leader::Other(node.addr.clone()))
        })
        .await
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

    /// Waits until `deadline` for openraft's metrics to differ from `seen`; `false` when they
    /// did not. openraft publishes its metrics after every event, changed or not, and the lease
    /// timer grows on each, so neither counts; a new quorum ack, which shrinks it, does.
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
        self.wait_for(deadline, |m| {
            let acked = m.millis_since_quorum_ack < seen.millis_since_quorum_ack;
            (acked || rest(m) != seen_rest).then_some(())
        })
        .await
        .is_some()
    }

    /// The first `Some` of `f` on openraft's metrics, looking again on each change until
    /// `deadline`; `None` at the deadline or when Raft stopped.
    async fn wait_for<T>(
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
