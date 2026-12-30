//! The requests of a client agent to its servers (rulings M9-Q4, Q5).

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::{BoxIo, CallError, HeldReply, Net};
use tokio::io::AsyncRead;
use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use unsu_config::{Config, RpcTls};
use unsu_rpc::{Class, FORWARDED, NO_SERVERS, Request};
use unsu_server::{
    Archive, BLOCKING_REPLY_BUDGET, Forward, RPC_GRPC, RawReply, SNAPSHOT_BYTE, Snapshots,
    forwarder, least_wait, longest_wait, request_body, transfer_over,
};
use unsu_structs::{SnapshotRequest, SnapshotResponse};

use crate::dial::{Dialler, is_unsent};
use crate::servers::Servers;

/// `agent.md` §7.1: what a client agent that knows no server answers to a leadership transfer.
pub const NO_ADDRESSES: &str = "resolver error: resolver produced no addresses";

/// Why a request to a server that is gone from the pool was given up.
// unsu text
const GONE: &str = "the server is gone from the pool";

/// How long the search waits once it has tried every server (unsu value).
const ROUND: Duration = Duration::from_millis(250);

/// The way of a client agent to its servers. Clones share it.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

struct Inner {
    cfg: Arc<Config>,
    servers: Arc<Servers>,
    forward: Arc<dyn Forward>,
    snapshots: Snapshots,
}

/// What became of a request to one server.
enum Lost {
    /// It was never sent.
    Unsent(String),
    /// It may have arrived.
    Sent(String),
}

impl Client {
    pub(crate) fn new<N: Net>(
        net: N,
        cfg: Arc<Config>,
        tls: Option<RpcTls>,
        servers: Arc<Servers>,
    ) -> Self {
        // Below the bound of the pools, so that an error is always the dialler's.
        let within = cfg.limits.rpc_handshake_timeout.mul_f64(0.9);
        let dialler = Dialler::new(net, tls, within);
        let replies = Arc::new(Semaphore::new(BLOCKING_REPLY_BUDGET));
        // The dialler does the TLS.
        let forward = forwarder(dialler, &cfg, None, replies);
        Self(Arc::new(Inner {
            cfg,
            servers,
            forward: Arc::new(forward),
            snapshots: Snapshots::default(),
        }))
    }

    /// Test hook: a client of the servers at `addrs`, in this order, without a pool.
    #[doc(hidden)]
    #[must_use]
    pub fn of<N: Net>(net: N, cfg: Arc<Config>, addrs: Vec<String>) -> Self {
        Self::new(net, cfg, None, Arc::new(Servers::fixed(addrs)))
    }

    /// Test hook: the server that is asked now.
    #[doc(hidden)]
    #[must_use]
    pub fn server(&self) -> Option<String> {
        self.0.servers.current()
    }

    fn hold(&self) -> Duration {
        self.0.cfg.performance.rpc_hold_timeout
    }

    /// Has a server answer `request`. A server that cannot be reached is followed by the next one,
    /// for at most `performance.rpc_hold_timeout`. One that is lost after it got the request too, but
    /// only for a read: a write may have been done (ruling M9-Q5).
    ///
    /// # Errors
    /// The error text of the server after the prefix of `rpc.md` §9.4, or why none answered;
    /// [`NO_SERVERS`] at once if there is none; [`unsu_server::REQUEST_TOO_LARGE`] and
    /// [`unsu_server::TOO_MANY_VALUES`].
    pub async fn call(&self, request: Request) -> Result<RawReply, String> {
        let method = request.method();
        let (mut request, mut body) = request_body(request)?;
        let write = method.class() == Class::Write;
        let mut blocking = request.read_options().filter(|o| o.min_query_index > 0);
        // When the wait of a blocking read ends.
        let ends = blocking.map(|o| Instant::now() + least_wait(o.max_query_time));
        let mut search = self.search();
        loop {
            let addr = search.next().await?;
            // The hold of the server, that of a leader it asks (ruling M4c-Q82), and the wait.
            let wait = blocking.map_or(self.hold(), |o| longest_wait(o.max_query_time));
            let until = Instant::now() + self.hold() * 2 + wait;
            let (forward, name) = (&self.0.forward, method.name());
            let call = forward.call(&addr, name, &body, blocking.is_some());
            let answer = async {
                timeout_at(until, call)
                    .await
                    .unwrap_or(Err(CallError::Timeout))
            };
            let answer = tokio::select! {
                answer = answer => sorted(answer)?,
                // A server that leaves in good order still answers a write.
                () = self.0.servers.gone(&addr), if !write => Err(Lost::Sent(GONE.to_owned())),
            };
            let lost = match answer {
                Ok(reply) => return Ok(RawReply::new(method, reply.into_charged())),
                Err(lost) => lost,
            };
            forward.forget(&addr);
            search.lost(&addr, lost, write)?;
            if let (Some(ends), Some(options)) = (ends, &mut blocking) {
                // As a follower that finds another leader (ruling M5-Q41): only the rest of the wait,
                // at least 1, as 0 would be the default (rpc.md §9.5).
                let rest = ends.saturating_duration_since(Instant::now()).as_nanos();
                options.max_query_time = i64::try_from(rest).unwrap_or(i64::MAX).max(1);
                request.set_max_query_time(options.max_query_time);
                body = request.encode().map_err(|e| e.text)?;
            }
        }
    }

    fn search(&self) -> Search<'_> {
        Search {
            client: self,
            until: Instant::now() + self.hold(),
            unsent: 0,
            sent: 0,
            last: None,
        }
    }

    /// A new connection of the type `byte` to a server, and the server.
    async fn dial(&self, search: &mut Search<'_>, byte: u8) -> Result<(BoxIo, String), String> {
        loop {
            let addr = search.next().await?;
            match self.0.forward.dial(&addr, byte).await {
                Ok(io) => return Ok((io, addr)),
                Err(e) => search.lost(&addr, Lost::Unsent(e.to_string()), false)?,
            }
        }
    }

    /// Moves the leadership to the server with the node ID `id`, or to any (`rpc.md` §9.14). Sent
    /// once.
    ///
    /// # Errors
    /// The error text of the server, or why none answered; [`NO_ADDRESSES`] if there is none.
    pub async fn transfer_leadership(&self, id: Option<&str>) -> Result<(), String> {
        let mut search = self.search();
        let dialled = self.dial(&mut search, RPC_GRPC).await;
        let (io, addr) = dialled.map_err(|e| {
            if e == NO_SERVERS {
                NO_ADDRESSES.to_owned()
            } else {
                e
            }
        })?;
        // A follower waits for its leader, then for the transfer, and `rpc_client_timeout` on top.
        let within = self.hold() * 2 + self.0.cfg.limits.rpc_client_timeout * 2;
        let answer = timeout(within, transfer_over(io, id)).await;
        // unsu text
        let answer = answer.unwrap_or_else(|_| Err("no reply within the timeout".to_owned()));
        answer.unwrap_or_else(|e| {
            self.0.servers.failed(&addr);
            Err(format!("{FORWARDED}{e}"))
        })
    }

    /// Saves the state of the leader, or with `allow_stale` that of the server asked (`rpc.md`
    /// §9.11). The archive ends in an error if it is cut.
    ///
    /// # Errors
    /// The error text of the server, or why none answered.
    pub async fn save_snapshot(
        &self,
        request: SnapshotRequest,
    ) -> Result<(SnapshotResponse, Archive), String> {
        let mut search = self.search();
        loop {
            // Taken again for each server: its answer keeps it until the archive is through.
            let slot = self.0.snapshots.slot(false)?;
            let (io, addr) = self.dial(&mut search, SNAPSHOT_BYTE).await?;
            let saved = tokio::select! {
                saved = slot.save(io, request.clone(), &self.0.cfg) => saved,
                () = self.0.servers.gone(&addr) => Err(GONE.to_owned()),
            };
            match saved {
                Ok(answer) => return answer,
                Err(e) => search.lost(&addr, Lost::Sent(e), false)?,
            }
        }
    }

    /// Replaces the state of all servers with `archive`, which is read to its end first. Sent once.
    ///
    /// # Errors
    /// The error of the reader or of the server, or why none answered.
    pub async fn restore_snapshot(
        &self,
        request: SnapshotRequest,
        archive: impl AsyncRead + Send + Unpin + 'static,
    ) -> Result<(), String> {
        if self.0.servers.len() == 0 {
            return Err(NO_SERVERS.to_owned());
        }
        let slot = self.0.snapshots.slot(true)?;
        let archive = slot.read(archive, &self.0.cfg).await?;
        let mut search = self.search();
        let (io, _) = self.dial(&mut search, SNAPSHOT_BYTE).await?;
        slot.restore(io, request, archive, &self.0.cfg).await
    }

    /// The group `consul` of `Stats` in `/v1/agent/self` (`http-api.md` §7.6).
    #[must_use]
    pub fn stats(&self) -> BTreeMap<&'static str, BTreeMap<&'static str, String>> {
        let consul = BTreeMap::from([
            ("acl", "disabled".to_owned()),
            ("known_servers", self.0.servers.len().to_string()),
            ("server", "false".to_owned()),
        ]);
        BTreeMap::from([("consul", consul)])
    }
}

/// The reply, or whether the next server may be asked.
///
/// # Errors
/// The server's answer, or a reply that another server would give as well.
fn sorted(answer: Result<HeldReply, CallError>) -> Result<Result<HeldReply, Lost>, String> {
    match answer {
        Ok(reply) => Ok(Ok(reply)),
        Err(e) if is_unsent(&e) => Ok(Err(Lost::Unsent(e.to_string()))),
        Err(e @ (CallError::Io(_) | CallError::Timeout)) => Ok(Err(Lost::Sent(e.to_string()))),
        // rpc.md §9.4: once more than the server.
        Err(e) => Err(format!("{FORWARDED}{e}")),
    }
}

/// The search for a server that answers one request (ruling M9-Q5).
struct Search<'a> {
    client: &'a Client,
    /// No server is asked after this.
    until: Instant,
    /// How many could not be reached in a row, and how many were lost with the request.
    unsent: usize,
    sent: usize,
    last: Option<String>,
}

impl Search<'_> {
    /// The server to ask; the error of the last one, or [`NO_SERVERS`], if there is none.
    async fn next(&mut self) -> Result<String, String> {
        let servers = &self.client.0.servers;
        if self.unsent > 0 && self.unsent.is_multiple_of(servers.len().max(1)) {
            sleep(ROUND).await;
        }
        let none = || self.last.clone().unwrap_or_else(|| NO_SERVERS.to_owned());
        servers.current().ok_or_else(none)
    }

    /// Notes that `addr` did not answer; the error if that ends the search: its time is over, or the
    /// request, which was sent, is a `write` or was sent as often as there are servers.
    fn lost(&mut self, addr: &str, lost: Lost, write: bool) -> Result<(), String> {
        let servers = &self.client.0.servers;
        servers.failed(addr);
        let (text, over) = match lost {
            Lost::Unsent(e) => {
                self.unsent += 1;
                (e, Instant::now() >= self.until)
            }
            Lost::Sent(e) => {
                self.sent += 1;
                self.unsent = 0;
                self.until = Instant::now() + self.client.hold();
                (e, write || self.sent > servers.len())
            }
        };
        let text = format!("{FORWARDED}{text}");
        if over {
            return Err(text);
        }
        tracing::debug!(server = addr, "the next server is asked: {text}"); // unsu text
        self.last = Some(text);
        Ok(())
    }
}

/// Calls `client` for a task that owns nothing of it.
pub(crate) fn caller(
    client: Client,
) -> impl Fn(Request) -> std::pin::Pin<Box<dyn Future<Output = Result<RawReply, String>> + Send>> {
    move |request| {
        let client = client.clone();
        Box::pin(async move { client.call(request).await })
    }
}
