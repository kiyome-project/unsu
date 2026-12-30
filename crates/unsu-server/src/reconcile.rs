//! The member reconciler (`server.md` §5; rulings M4d-Q10, Q19 to Q21, Q34): the leader keeps
//! the catalog and the Raft membership in step with the LAN pool, one member at a time.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::Clock;
use kiyome_gossip::MemberStatus;
use serde::Serialize;
use tokio::sync::broadcast::{self, error::RecvError};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use unsu_fsm::{Applied, MessageType, STATE_FULL};
use unsu_rpc::group_hex;
use unsu_state::{Data, folds_equal, node_key};
use unsu_structs::{DeregisterRequest, HealthCheck, Node, NodeService, RegisterRequest, Weights};

use crate::endpoints::entry;
use crate::gossip::{GROUP_TAG, GossipEvent, MemberView, UNSU_TAG, WAN_TAG};
use crate::group::{GroupTag, Groups, LOOK_AGAIN};
use crate::health::{SerfState, serf_state};
use crate::leader::{LeaderState, Members};
use crate::raft::logged;
use crate::server::{ADDRESS_TAKEN, Server};

/// How often every member is reconciled; the timer is armed again after each reconcile.
pub(crate) const RECONCILE_INTERVAL: Duration = Duration::from_secs(60); // server.md §10

/// How long a lone server without another living member keeps the nodes that are no members.
const ALONE: Duration = Duration::from_secs(600); // ruling: M8-Q26

/// The node check of every member (`server.md` §10).
const SERF_CHECK: &str = "serfHealth"; // server.md §10
const SERF_CHECK_NAME: &str = "Serf Health Status"; // server.md §10
const ALIVE_OUTPUT: &str = "Agent alive and reachable"; // server.md §10
const FAILED_OUTPUT: &str = "Agent not live or unreachable"; // server.md §10
const PASSING: &str = "passing"; // server.md §5.1
const CRITICAL: &str = "critical"; // server.md §5.2
/// The service of every server (`server.md` §5.1).
const CONSUL_SERVICE: &str = "consul"; // server.md §5.1
/// The membership actions a warning is logged once for, per member and reason.
const ADD: &str = "add";
const REMOVE: &str = "remove";
const MOVE: &str = "move";

/// A `role=consul` member of this datacenter (ruling M4d-Q19).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ServerMember {
    /// A valid unsu server.
    Unsu {
        /// The node ID, the `u128` of the `id` tag (M4-Q8).
        id: u128,
        /// `<member IP>:<port tag>`, the Raft address (F3).
        addr: String,
        /// The `bootstrap` tag is set (`server.md` §3).
        bootstrap: bool,
        /// The `expect` tag.
        expect: Option<u32>,
        /// The version of the `build` tag.
        version: String,
        /// The `unsu_group` tag.
        group: GroupTag,
    },
    /// No `unsu` tag: a Consul (Go) server (ruling M4d-Q10).
    Go,
    /// An unsu server whose tags do not parse, and why.
    Malformed(String),
}

/// The server `m` is, if it is a server of datacenter `dc`: `role` `consul`, `dc` the local
/// datacenter and `segment` empty (`gossip.md` §4, `server.md` §5; ruling M4d-Q19).
pub(crate) fn server_member(m: &MemberView, dc: &str) -> Option<ServerMember> {
    let tag = |k: &str| m.tags.get(k).map(String::as_str);
    if tag("role") != Some("consul")
        || tag("dc") != Some(dc)
        || !tag("segment").unwrap_or("").is_empty()
    {
        return None;
    }
    if tag(UNSU_TAG).is_none() {
        return Some(ServerMember::Go);
    }
    let id = tag("id").and_then(|t| uuid::Uuid::parse_str(t).ok());
    let port = tag("port")
        .and_then(|t| t.parse::<u16>().ok())
        .filter(|p| *p > 0);
    let expect = tag("expect").map(str::parse::<u32>);
    // unsu text
    let bad = |what: &str| Some(ServerMember::Malformed(format!("{what} {:?}", tag(what))));
    let Some(id) = id else { return bad("id") };
    let Some(port) = port else { return bad("port") };
    let Ok(expect) = expect.transpose() else {
        return bad("expect");
    };
    let Some(group) = GroupTag::of(m) else {
        return bad(GROUP_TAG);
    };
    Some(ServerMember::Unsu {
        id: id.as_u128(),
        addr: SocketAddr::new(m.addr.ip(), port).to_string(),
        bootstrap: tag("bootstrap").is_some(),
        expect,
        version: build_version(m),
        group,
    })
}

/// The version part of the `build` tag (`gossip.md` §4).
fn build_version(m: &MemberView) -> String {
    let build = m.tags.get("build").map_or("", String::as_str);
    build.split(':').next().unwrap_or("").to_owned()
}

/// Pairs of a catalog node.
type Pairs = Option<IndexMap<String, String>>;

/// The LAN members at the start of a full reconcile, and the groups they showed then.
type Seen<'a> = (&'a [MemberView], &'a Groups);

/// The leader's member reconciler for one leadership term.
pub(crate) struct Reconciler {
    server: Server,
    lan: Arc<dyn Members>,
    /// The (member, action, reason) warnings logged this term (rulings M4d-Q10, Q19, Q44).
    warned: Mutex<BTreeSet<(String, &'static str, &'static str)>>,
    /// This term's evidence that a member is a learner: member name → its node ID and Raft
    /// address, recorded when the learner is added or the member is first seen at its address
    /// (ruling M4d-Q44 (c)).
    bindings: Mutex<BTreeMap<String, (u128, String)>>,
    /// Whether a member named another group for too short a time to count (ruling M4d-Q97), so
    /// that the next full reconcile comes after [`LOOK_AGAIN`].
    unsettled: AtomicBool,
    /// The last restore when this began: the nodes of a later one are not reaped.
    restore: u64,
    /// Every entry proposed, for the unit tests.
    #[cfg(test)]
    proposed: Mutex<Vec<Vec<u8>>>,
}

impl Reconciler {
    pub(crate) fn new(server: Server, lan: Arc<dyn Members>) -> Self {
        Self {
            restore: *server.restores().borrow(),
            server,
            lan,
            warned: Mutex::default(),
            bindings: Mutex::default(),
            unsettled: AtomicBool::new(false),
            #[cfg(test)]
            proposed: Mutex::default(),
        }
    }

    /// Reconciles every member now, once the group is named (ruling M4d-Q95), when
    /// [`Server::finish_joint`] asks for it and every [`RECONCILE_INTERVAL`] after, sooner to look
    /// at a member of another group again, and each LAN event as it comes (`server.md` §4 step 5),
    /// until `stop`. Each handler is awaited before the next, so membership changes are made one
    /// at a time (ruling M4d-Q34). Lost events are logged; the next reconcile repairs them.
    ///
    /// For the first interval no reconcile reaps: the pool of a leader that has just started may not
    /// have the members yet (ruling M8-Q26), and after a restore the agents of the restored nodes may
    /// still be about to join (ruling M8-Q15). The members are reconciled at once all the same.
    /// Later none reaps while the pool cannot tell who is gone ([`Self::can_tell`]).
    pub(crate) async fn run(
        self,
        stop: CancellationToken,
        mut events: broadcast::Receiver<GossipEvent>,
        clock: Arc<dyn Clock>,
        state: Arc<LeaderState>,
    ) {
        let reaps_from = clock.monotonic().saturating_add(RECONCILE_INTERVAL);
        stop.run_until_cancelled(async move {
            let (mut alone_from, mut told) = (None, false);
            loop {
                // Read before the pass, which adds no server while it holds.
                let open = self.server.group_open();
                let now = clock.monotonic();
                let can_tell = self.can_tell(now, &mut alone_from);
                if can_tell {
                    told = false;
                } else if now >= reaps_from && !told {
                    let nodes = self.gone(&self.lan.members()).len();
                    if nodes > 0 {
                        told = true;
                        // unsu text
                        warn!(
                            nodes,
                            "this leader sees no other living member, so it keeps the nodes that are no members: check the encrypt key, port 8301 and retry_join"
                        );
                    }
                }
                self.reconcile_all(now >= reaps_from && can_tell).await;
                state.reconciles.fetch_add(1, Ordering::SeqCst);
                let left = reaps_from.saturating_sub(clock.monotonic());
                let mut tick = clock.sleep(if left.is_zero() {
                    RECONCILE_INTERVAL
                } else {
                    left
                });
                let mut named = pin!(self.named());
                let mut sooner = false;
                loop {
                    // Once per pass, or tags that change all the time would put it off for ever.
                    if !sooner && self.unsettled.swap(false, Ordering::SeqCst) {
                        sooner = true;
                        tick = clock.sleep(LOOK_AGAIN);
                    }
                    let e = tokio::select! {
                        biased;
                        () = &mut tick => break,
                        () = &mut named, if open => break,
                        () = self.server.0.reconcile_kick.notified() => break,
                        e = events.recv() => e,
                    };
                    match e {
                        Ok(
                            GossipEvent::Join(m)
                            | GossipEvent::Update(m)
                            | GossipEvent::Leave(m)
                            | GossipEvent::Failed(m),
                        ) => self.handle(&m, false).await,
                        Ok(GossipEvent::Reap(m)) => self.handle(&m, true).await,
                        Ok(GossipEvent::User { .. }) => {}
                        Err(RecvError::Lagged(lagged)) => {
                            // unsu text
                            warn!(
                                lagged,
                                "member events lost: the next reconcile repairs them"
                            );
                        }
                        // Only at shutdown, which cancels `stop`.
                        Err(RecvError::Closed) => std::future::pending().await,
                    }
                }
            }
        })
        .await;
    }

    /// Whether a node that is no member is taken for gone at `now` (ruling M8-Q26): not while the
    /// pool has no other living member. With other servers in the Raft configuration the pool is
    /// wrong then, not the agents; those of a lone server may be gone, so it waits for [`ALONE`].
    /// `alone_from` is when a pass first saw the pool so.
    fn can_tell(&self, now: Duration, alone_from: &mut Option<Duration>) -> bool {
        let own = self.lan.local_name();
        let other = |m: &MemberView| m.status == MemberStatus::Alive && m.name != own;
        if self.lan.members().iter().any(other) {
            *alone_from = None;
            return true;
        }
        let since = *alone_from.get_or_insert(now);
        let (_, servers) = self.server.nodes();
        servers.len() <= 1 && now.saturating_sub(since) >= ALONE
    }

    /// The catalog's nodes with a `serfHealth` check that are none of `members`.
    fn gone(&self, members: &[MemberView]) -> BTreeSet<String> {
        // server.md §5.6: a catalog node is one with a member of its name in another spelling; the
        // pool's own members are told apart by their exact names.
        let nodes: BTreeSet<String> = members.iter().map(|m| node_key(&m.name)).collect();
        let snap = self.server.reader().snapshot();
        snap.checks_in_state("any")
            .filter(|c| folds_equal(&c.check_id, SERF_CHECK) && !nodes.contains(&node_key(&c.node)))
            .map(|c| c.node.clone())
            .collect()
    }

    /// Waits until the group has an ID in the log ([`Server::group_open`]).
    async fn named(&self) {
        let mut metrics = self.server.metrics();
        while self.server.group_open() {
            if metrics.changed().await.is_err() {
                // Raft stopped, and `stop` follows.
                std::future::pending::<()>().await;
            }
        }
    }

    /// `server.md` §5.5: every LAN member by its status, then, if it `reaps`, every node with a
    /// `serfHealth` check that is no member is deregistered as reaped.
    pub(crate) async fn reconcile_all(&self, reaps: bool) {
        let members = self.lan.members();
        let groups = self.server.groups(&members);
        let mut full = false;
        for m in &members {
            if let Err(e) = self.reconcile(m, false, Some((&members, &groups))).await {
                // ruling: M4d-Q100: a full state refuses every member's write alike.
                if e != STATE_FULL || !std::mem::replace(&mut full, true) {
                    failed_to_reconcile(m, &e);
                }
            }
        }
        let names: BTreeSet<&str> = members.iter().map(|m| m.name.as_str()).collect();
        // A term can last for weeks, and members churn names.
        self.bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|name, _| names.contains(name.as_str()));
        self.warned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(name, ..)| names.contains(name.as_str()));
        if !reaps {
            return;
        }
        // ruling: a synthesised member is reaped as a plain node, never removed from
        // Raft; a catalog write is unauthenticated, and Raft members unknown to Serf are
        // autopilot's (server.md §9.6 (2)).
        for node in self.gone(&members) {
            // The members were read before the writes above, and before a transfer that began since.
            // Behind a restore that this term's subsystems have yet to end for, no node is gone.
            let back = |_: &Data| {
                *self.server.restores().borrow() != self.restore
                    || self
                        .lan
                        .members()
                        .iter()
                        .any(|m| folds_equal(&m.name, &node) && m.status != MemberStatus::Left)
            };
            if let Err(e) = self.deregister(&node, "reaped", back).await {
                error!(member = ?logged(&node), error = ?logged(&e), "failed to reconcile member");
            }
        }
    }

    /// Whether a late leave, reap or failure of `m` leaves the catalog node of its name alone: a
    /// member of that name, in any spelling (`server.md` §5.6), is alive now with `m`'s node ID, at
    /// any address, or with another one while the node's ID is not `m`'s either. The writes ask it
    /// behind every earlier entry, so a member that came back while they waited keeps its node.
    fn keeps_node(&self, m: &MemberView, snap: &Data) -> bool {
        let node = snap.node(&m.name);
        let another = node.is_some_and(|n| !folds_equal(&n.id, id_tag(m)));
        // Two members whose names differ only in case can both be alive.
        self.lan
            .members()
            .iter()
            .filter(|now| folds_equal(&now.name, &m.name) && now.status == MemberStatus::Alive)
            .any(|now| another || folds_equal(id_tag(now), id_tag(m)))
    }

    /// Reconciles `m` by its status (`server.md` §5), or as reaped. Errors are logged.
    pub(crate) async fn handle(&self, m: &MemberView, reaped: bool) {
        if let Err(e) = self.reconcile(m, reaped, None).await {
            failed_to_reconcile(m, &e);
        }
    }

    /// As [`handle`](Self::handle), but the caller logs the error. `seen` is what a full reconcile
    /// saw of the pool: copying the pool for each member would cost the square of their number.
    /// Without it the pool is read now, as [`Server::groups`] wants it.
    async fn reconcile(
        &self,
        m: &MemberView,
        reaped: bool,
        seen: Option<Seen<'_>>,
    ) -> Result<(), String> {
        // ruling: M4d-Q82: before its checks, which read the pool and the membership.
        self.server.unpaused().await;
        let server = server_member(m, self.dc());
        // server.md §5: only clients and the servers of this datacenter.
        if server.is_none() && m.tags.get("role").map(String::as_str) != Some("node") {
            return Ok(());
        }
        match m.status {
            _ if reaped => self.left(m, server, "reaped").await,
            MemberStatus::Alive => self.alive(m, server, seen).await,
            MemberStatus::Failed => self.failed(m).await,
            MemberStatus::Left => self.left(m, server, "left").await,
            MemberStatus::Leaving | MemberStatus::None => Ok(()),
        }
    }

    /// `server.md` §5.1.
    async fn alive(
        &self,
        m: &MemberView,
        server: Option<ServerMember>,
        seen: Option<Seen<'_>>,
    ) -> Result<(), String> {
        let version = match server {
            Some(ServerMember::Go) => {
                // ruling: M4d-Q10, Q36
                self.warn_once(m, ADD, "go", || {
                    warn!(
                        "not adding Consul (Go) server {}: unsu servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)",
                        m.name.escape_debug()
                    );
                });
                return Ok(());
            }
            Some(ServerMember::Malformed(why)) => {
                // ruling: M4d-Q19. unsu text
                self.warn_once(m, ADD, "malformed", || {
                    warn!(member = ?m.name, tag = %why, "server member tags do not parse: registered as a plain node");
                });
                None
            }
            Some(ServerMember::Unsu {
                id,
                addr,
                bootstrap,
                version,
                group,
                ..
            }) => {
                let own = self.server.group();
                if let (Some(own), GroupTag::Id(theirs)) = (own, group)
                    && own != theirs
                {
                    // ruling: M4d-Q97, also for a member of this group's membership: a server
                    // rebuilt under its old node ID. Before the check below, which returns too.
                    self.warn_once(m, ADD, "group", || {
                        // unsu text
                        warn!(member = ?m.name, own = %group_hex(&own), other = %group_hex(&theirs), "server belongs to another Raft group, not adding it");
                    });
                    return self.stranger(m).await;
                }
                // One that shows this group's ID founded this one, or joined it.
                let ours = own.is_some_and(|own| group == GroupTag::Id(own));
                if bootstrap && !ours && self.another_bootstrap(m) {
                    self.warn_once(m, ADD, "bootstrap", || {
                        // server.md §3
                        warn!(
                            "Two nodes are in bootstrap mode. Only one node should be in bootstrap mode, not adding Raft peer."
                        );
                    });
                    return Ok(());
                }
                let raft = self.raft(id);
                match &raft.addr {
                    // ruling: M4d-Q97: this leader cannot tell whether that is its own group. The
                    // next full reconcile after it has the ID can.
                    _ if own.is_none() && matches!(group, GroupTag::Id(_)) => {}
                    // ruling: M4d-Q97: nor registered, as a server of another group.
                    None if group == GroupTag::Unset => {
                        self.warn_once(m, ADD, "unset", || {
                            // unsu text
                            warn!(member = ?m.name, "server is in a Raft group without an ID, not adding it: remove its data directory to let it join");
                        });
                        return Ok(());
                    }
                    // ruling: M4d-Q95: `run` looks at it again once the group is named.
                    None if self.server.group_open() => {}
                    None => self.add(m, id, &addr).await?,
                    Some(old) if *old != addr => self.readdress(m, id, &addr, &raft).await?,
                    // ruling: M4d-Q44 (c): first seen at the learner's address.
                    Some(_) if !raft.voter => self.bind(m, id, &addr, false),
                    Some(_) => {}
                }
                Some(version)
            }
            None => None,
        };
        self.register(m, version, seen).await
    }

    /// Turns the `serfHealth` of the catalog node of `m`'s name critical, if there is one: `m` is
    /// alive but of another group, so it does not hold what clients look for there (ruling
    /// M4d-Q97). Not before its tag has lasted: a stale or forged one ends no session.
    async fn stranger(&self, m: &MemberView) -> Result<(), String> {
        let id = {
            let snap = self.server.reader().snapshot();
            let node = snap.node(&m.name).filter(|_| markable(&snap, &m.name));
            let Some(node) = node else { return Ok(()) };
            node.id.clone()
        };
        let members = self.lan.members();
        if !self.server.groups(&members).stranger(m) {
            self.unsettled.store(true, Ordering::SeqCst);
            return Ok(());
        }
        self.mark_critical(m, &id).await
    }

    /// Registers alive member `m`, with the `consul` service of a server of version `version`,
    /// unless the catalog shows it already (`server.md` §5.1).
    async fn register(
        &self,
        m: &MemberView,
        version: Option<String>,
        seen: Option<Seen<'_>>,
    ) -> Result<(), String> {
        let ip = m.addr.ip().to_string();
        let service = version.map(|v| consul_service(m, v));
        let current = |snap: &Data| {
            other_id(m, snap).is_none()
                && snap.node(&m.name).is_some_and(|n| {
                    n.address == ip && node_fields(m, Some(n)) == (n.meta.clone(), n.tagged_addresses.clone())
                })
                && service.as_ref().is_none_or(|s| {
                    snap.node_service(&m.name, CONSUL_SERVICE)
                        .is_some_and(|c| c.meta == s.meta)
                })
                // ruling: M4d-Q111: exact readers such as filters miss another spelling.
                && serf_check(snap, &m.name)
                    .is_some_and(|c| c.status == PASSING && c.check_id == SERF_CHECK)
        };
        // ruling: M4d-Q82: the Raft change took time, and a transfer may have begun since.
        self.server.unpaused().await;
        let replaced = {
            let snap = self.server.reader().snapshot();
            if current(&snap) {
                return Ok(());
            }
            let now;
            let (members, groups) = if let Some(seen) = seen {
                seen
            } else {
                let members = self.lan.members();
                let groups = self.server.groups(&members);
                now = (members, groups);
                (&*now.0, &now.1)
            };
            if self.withheld(m, &snap, members, groups) {
                return Ok(());
            }
            other_id(m, &snap)
                .filter(|old| !held(m, old, members, groups))
                .map(str::to_owned)
        };
        // ruling: M4d-Q92: the state takes another ID once `serfHealth` is critical (server.md
        // §5.6). If this leader stops in between, the next one's first reconcile goes on here.
        if let Some(old) = replaced {
            self.mark_critical(m, &old).await?;
        }
        let mut given_up = None;
        let written = self.write(MessageType::Register, |snap| {
            if current(snap) {
                return None;
            }
            let node = snap.node(&m.name);
            let old = other_id(m, snap);
            // The write can take a node from another member only by one of the first two, and the
            // third shows a member that failed since; the pool is not copied for the others.
            // shortcut: a node that is not there yet is registered as the list shows its member,
            // so one that failed since passes until its queued event, or else the next full
            // reconcile after 60 s; ask the pool for these too if that is seen to matter.
            let renames = snap.node_by_id(id_tag(m)).is_some_and(|n| n.node != m.name);
            let revives = serf_check(snap, &m.name).is_some_and(|c| c.status != PASSING);
            if renames || old.is_some() || revives {
                let members = self.lan.members();
                let groups = self.server.groups(&members);
                if self.withheld(m, snap, &members, &groups) {
                    return None;
                }
                given_up = old
                    .filter(|old| !held(m, old, &members, &groups))
                    .map(str::to_owned);
            }
            // The node's own fields as they are now: its agent may have written them since.
            let (node_meta, tagged_addresses) = node_fields(m, node.map(|n| &**n));
            Some(RegisterRequest {
                node: m.name.clone(),
                id: id_tag(m).to_owned(),
                address: ip.clone(),
                datacenter: self.dc().to_owned(),
                node_meta,
                tagged_addresses,
                check: Some(Box::new(serf_health(m, PASSING, ALIVE_OUTPUT))),
                service: service.clone().map(Box::new),
                ..RegisterRequest::default()
            })
        });
        if written.await? {
            if let Some(old) = given_up {
                // unsu text
                info!(member = ?m.name, old = ?logged(&old), new = ?id_tag(m), "node has a new ID, replacing its catalog entry");
            }
            info!(member = ?m.name, "member joined, marking health alive"); // server.md §5.1
        }
        Ok(())
    }

    /// Whether the registration of alive member `m` is left out: `members` show it otherwise by
    /// now, so its next event or the next reconcile writes; or another live member has its node
    /// ID and the catalog entry of that ID. The write would be a rename (`server.md` §5.6), and
    /// the two would remove each other's node at every reconcile (logged once per term). One of
    /// another group does not count: it is not registered.
    fn withheld(
        &self,
        m: &MemberView,
        snap: &Data,
        members: &[MemberView],
        groups: &Groups,
    ) -> bool {
        let id = id_tag(m);
        let has_id = |o: &MemberView| o.status == MemberStatus::Alive && same_id(id_tag(o), id);
        if members.iter().any(|o| o.name == m.name && !has_id(o)) {
            return true;
        }
        // The pool's names are exact: `n1` and `N1` are two members and one node.
        let Some(holder) = snap.node_by_id(id).filter(|n| n.node != m.name) else {
            return false;
        };
        let twin = members.iter().find(|o| {
            o.name != m.name
                && has_id(o)
                && folds_equal(&o.name, &holder.node)
                && !groups.stranger(o)
        });
        if let Some(twin) = twin {
            self.warn_once(m, ADD, "id", || {
                // unsu text
                warn!(member = ?m.name, other = ?twin.name, "two live members have the node ID {}", id.escape_debug());
            });
        }
        twin.is_some()
    }

    /// `server.md` §5.2.
    async fn failed(&self, m: &MemberView) -> Result<(), String> {
        {
            let snap = self.server.reader().snapshot();
            if snap.node(&m.name).is_none() {
                info!(member = ?m.name, "ignoring failed event"); // server.md §5.2
                return Ok(());
            }
            if !markable(&snap, &m.name) {
                return Ok(());
            }
        }
        self.mark_critical(m, id_tag(m)).await
    }

    /// Turns the `serfHealth` of the node of `m`'s name critical, as the failure of the member
    /// with node ID `id` does (`server.md` §5.2); a check that is critical already is not written.
    /// Nor is a node that is gone: a rename may commit first, and under the old name this write
    /// would be the rename back, which removes the new node (`server.md` §5.6, NI-M). Nor is one
    /// whose member is alive by then: after a failure as [`keeps_node`](Self::keeps_node) says,
    /// else another member of that name with the node's ID, or `m` when the node took its ID. Nor
    /// for an `m` of another group that shows no such ID any more.
    async fn mark_critical(&self, m: &MemberView, id: &str) -> Result<(), String> {
        let written = self.write(MessageType::Register, |snap| {
            let node = snap.node(&m.name).filter(|_| markable(snap, &m.name))?;
            if m.status == MemberStatus::Failed {
                if self.keeps_node(m, snap) {
                    return None;
                }
            } else {
                // Its agent may have registered it with `m`'s own ID by now.
                let own = same_id(&node.id, id_tag(m)) && !same_id(&node.id, id);
                let members = self.lan.members();
                let groups = self.server.groups(&members);
                let foreign = GroupTag::of(m).is_some_and(|tag| groups.other(tag));
                if own || held(m, &node.id, &members, &groups) || foreign && !groups.stranger(m) {
                    return None;
                }
            }
            Some(RegisterRequest {
                node: m.name.clone(),
                id: id.to_owned(),
                address: m.addr.ip().to_string(),
                datacenter: self.dc().to_owned(),
                check: Some(Box::new(serf_health(m, CRITICAL, FAILED_OUTPUT))),
                skip_node_update: true,
                ..RegisterRequest::default()
            })
        });
        // unsu text
        match (written.await?, m.status) {
            (false, _) => {}
            (true, MemberStatus::Failed) => {
                info!(member = ?m.name, "member failed, marking health critical");
            }
            (true, _) => {
                info!(member = ?m.name, id = ?logged(id), "node is another member's, marking health critical");
            }
        }
        Ok(())
    }

    /// `server.md` §5.3: a server leaves the Raft membership first (ruling M4d-Q21), then the
    /// node is deregistered.
    async fn left(
        &self,
        m: &MemberView,
        server: Option<ServerMember>,
        reason: &str,
    ) -> Result<(), String> {
        let own = self.lan.local_name();
        if m.name == own {
            info!("deregistering self should be done by follower"); // server.md §5.3
            return Ok(());
        }
        // ruling: M4d-Q97: a leave asks for no quorum, so what stands in the Raft configuration
        // for a server of another group is cleanup's.
        if let Some(ServerMember::Unsu {
            id, addr, group, ..
        }) = server
            && !self.server.groups(&self.lan.members()).other(group)
        {
            let raft = self.raft(id);
            // ruling: M4d-Q43: only the Raft entry of this very member, at its address.
            let why = match raft.addr {
                None => None,
                Some(_) if id == raft.local => Some("its node ID is this server's"),
                // ruling: M4d-Q112: a failed holder counts here. The entry is then dead-server
                // cleanup's, which asks `CleanupDeadServers` and `MinQuorum`; a leave asks neither,
                // and would remove a renamed server that is down for a moment.
                Some(_) if !self.sole_holder(m, id, true) => {
                    Some("another member holds its node ID")
                }
                Some(old) if old != addr => Some("its Raft address is another"),
                Some(_) => {
                    // `m` can be from before a transfer, and the lock takes time: a server
                    // alive at this address again, also under another name, stays. At another
                    // address its old entry goes, and its join adds it there.
                    let mut gone = false;
                    let still = || {
                        let members = self.lan.members();
                        let groups = self.server.groups(&members);
                        let now = serf_state(&members, self.dc(), &groups, id, &addr);
                        // Another removal may have won: then this one changes nothing.
                        gone = now.0 != SerfState::Alive && self.raft(id).addr.is_some();
                        gone
                    };
                    let removed = self.server.remove_server_if(id, still).await;
                    removed.map_err(|e| e.to_string())?;
                    if gone {
                        // unsu text
                        info!(member = ?m.name, "removed server from the Raft configuration");
                    }
                    None
                }
            };
            if let Some(why) = why {
                self.warn_once(m, REMOVE, why, || {
                    // unsu text
                    warn!(member = ?m.name, why, "not removing the server from the Raft configuration");
                });
            }
        }
        // server.md §5.6: under another spelling it is still the leader's own node.
        if node_key(&m.name) == node_key(&own) {
            return Ok(());
        }
        self.deregister(&m.name, reason, |snap| self.keeps_node(m, snap))
            .await
    }

    /// Adds server `m` as a non-voter at `addr` (ruling M4d-Q20), unless another Raft member
    /// has that address: the leader would replicate to that member, or to itself, under a second
    /// node ID.
    async fn add(&self, m: &MemberView, id: u128, addr: &str) -> Result<(), String> {
        if self.server.address_taken(id, addr) {
            self.warn_once(m, ADD, ADDRESS_TAKEN, || {
                // unsu text
                warn!(member = ?m.name, ?addr, "not adding the server: {ADDRESS_TAKEN}");
            });
            return Ok(());
        }
        self.server
            .add_nonvoter(id, addr.to_owned())
            .await
            .map_err(|e| e.to_string())?;
        self.bind(m, id, addr, true);
        // unsu text
        info!(member = ?m.name, ?addr, "added server to the Raft configuration as a non-voter");
        // server.md §9.1: cleanup runs at once when a server joins.
        self.server.kick_autopilot();
        Ok(())
    }

    /// Records that member `m` is learner `id` at `addr`: always with `replace`, else only when
    /// `m` has no binding yet or one to `id`, which a move that committed after its timeout left
    /// at the old address (ruling M4d-Q44 (c)).
    fn bind(&self, m: &MemberView, id: u128, addr: &str, replace: bool) {
        let mut bindings = self.bindings.lock().unwrap_or_else(PoisonError::into_inner);
        if replace || bindings.get(&m.name).is_none_or(|(bound, _)| *bound == id) {
            bindings.insert(m.name.clone(), (id, addr.to_owned()));
        }
    }

    /// Moves learner `m` to its gossip address `addr` in place, with `SetNodes`, when this
    /// term's binding shows `m` was that learner at its Raft address (ruling M4d-Q44). Every
    /// refusal is checked first, and logged once per member and reason; a voter is never moved,
    /// nor removed for its new address, except this leader itself, which needs no word of the pool
    /// (`autopilot`): the operator or autopilot removes it, and it is added
    /// again as a learner. Only a leave or a reap removes a voter ([`Reconciler::left`]).
    async fn readdress(
        &self,
        m: &MemberView,
        id: u128,
        addr: &str,
        raft: &RaftView,
    ) -> Result<(), String> {
        let bound = {
            let bindings = self.bindings.lock().unwrap_or_else(PoisonError::into_inner);
            bindings.get(&m.name).cloned()
        };
        if id == raft.local && addr == self.server.0.rpc_addr {
            return Ok(()); // The `autopilot` subsystem corrects it (ruling M4d-Q124).
        }
        // unsu text
        let why = if id == raft.local {
            Some("its node ID is this server's")
        } else if !self.sole_holder(m, id, false) {
            // ruling: M4d-Q112: a failed holder does not count: it can be `m`'s old name, and a
            // move takes no member out.
            Some("another member holds its node ID")
        } else if self.server.address_taken(id, addr) {
            Some(ADDRESS_TAKEN)
        } else if raft.voter {
            Some("it is a voter: remove it with operator raft remove-peer, or autopilot does")
        } else if bound != Some((id, raft.addr.clone().unwrap_or_default())) {
            Some("no binding of this member to the learner's Raft address this term")
        } else {
            None
        };
        if let Some(why) = why {
            self.warn_once(m, MOVE, why, || {
                // unsu text
                warn!(member = ?m.name, ?addr, why, "server address changed; the Raft configuration keeps the old one");
            });
            return Ok(());
        }
        self.server
            .readdress(id, addr.to_owned())
            .await
            .map_err(|e| e.to_string())?;
        self.bind(m, id, addr, true);
        // unsu text
        info!(member = ?m.name, ?addr, "re-addressed the learner in the Raft configuration");
        Ok(())
    }

    /// Whether no other alive or leaving member, nor with `failed` a failed one, carries node ID
    /// `id` (rulings M4d-Q43, Q112).
    fn sole_holder(&self, m: &MemberView, id: u128, failed: bool) -> bool {
        !self.lan.members().iter().any(|o| {
            o.name != m.name
                && (matches!(o.status, MemberStatus::Alive | MemberStatus::Leaving)
                    || failed && o.status == MemberStatus::Failed)
                && o.tags
                    .get("id")
                    .and_then(|t| uuid::Uuid::parse_str(t).ok())
                    .is_some_and(|u| u.as_u128() == id)
        })
    }

    /// Deregisters `node` with everything on it, if it exists (`server.md` §5.3) and `keep` does
    /// not hold behind every earlier entry.
    async fn deregister(
        &self,
        node: &str,
        reason: &str,
        keep: impl FnOnce(&Data) -> bool + Send,
    ) -> Result<(), String> {
        if self.server.reader().snapshot().node(node).is_none() {
            return Ok(());
        }
        self.write(MessageType::Deregister, |snap| {
            if snap.node(node).is_none() || keep(snap) {
                return None;
            }
            info!(member = ?logged(node), reason, "deregistering member"); // server.md §5.3
            Some(DeregisterRequest {
                node: node.to_owned(),
                datacenter: self.dc().to_owned(),
                ..DeregisterRequest::default()
            })
        })
        .await
        .map(drop)
    }

    /// Proposes the request that `build` makes of the state behind every earlier entry, if any,
    /// and returns whether there was one; a refusal by the state is an error too.
    async fn write<T: Serialize>(
        &self,
        kind: MessageType,
        build: impl FnOnce(&Data) -> Option<T> + Send,
    ) -> Result<bool, String> {
        // ruling: M4d-Q82
        self.server.unpaused().await;
        let written = Box::pin(self.server.propose_built(|snap, _| {
            let request = build(snap).ok_or(Ok(false))?;
            let entry = entry(kind, &request).map_err(|e| Err(e.text))?;
            #[cfg(test)]
            self.proposed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(entry.clone());
            Ok(entry)
        }));
        match written.await.map_err(|e| e.to_string())? {
            Ok(c) => match c.applied {
                Applied::Error(text) => Err(text),
                _ => Ok(true),
            },
            Err(nothing_or_error) => nothing_or_error,
        }
    }

    /// Whether another server of this datacenter that has not left has the `bootstrap` tag
    /// (`server.md` §3).
    fn another_bootstrap(&self, m: &MemberView) -> bool {
        self.lan.members().iter().any(|o| {
            o.name != m.name
                && o.status != MemberStatus::Left
                && o.tags.contains_key("bootstrap")
                && server_member(o, self.dc()).is_some()
        })
    }

    /// Node `id` in the Raft configuration, as this leader sees it now.
    fn raft(&self, id: u128) -> RaftView {
        let metrics = self.server.metrics();
        let m = metrics.borrow();
        let membership = m.membership_config.membership();
        RaftView {
            addr: membership.get_node(&id).map(|n| n.addr.clone()),
            voter: membership.voter_ids().any(|v| v == id),
            local: m.id,
        }
    }

    fn dc(&self) -> &str {
        &self.server.0.config.datacenter
    }

    /// Runs `log` the first time this term for `m`, `action` ([`ADD`], [`REMOVE`] or [`MOVE`])
    /// and `reason`.
    fn warn_once(
        &self,
        m: &MemberView,
        action: &'static str,
        reason: &'static str,
        log: impl FnOnce(),
    ) {
        let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
        if warned.insert((m.name.clone(), action, reason)) {
            log();
        }
    }
}

fn failed_to_reconcile(m: &MemberView, e: &str) {
    error!(member = ?m.name, error = ?logged(e), "failed to reconcile member"); // server.md §5
}

/// One node of the Raft configuration, and this server's own ID.
struct RaftView {
    addr: Option<String>,
    voter: bool,
    local: u128,
}

/// The `serfHealth` check of `m` (`server.md` §5.1, §5.2): nothing else is set.
fn serf_health(m: &MemberView, status: &str, output: &str) -> HealthCheck {
    HealthCheck {
        node: m.name.clone(),
        check_id: SERF_CHECK.to_owned(),
        name: SERF_CHECK_NAME.to_owned(),
        status: status.to_owned(),
        output: output.to_owned(),
        ..HealthCheck::default()
    }
}

/// The `serfHealth` check of `node`, in any spelling (`server.md` §5.6).
// ruling: M4d-Q111
fn serf_check<'a>(snap: &'a Data, node: &'a str) -> Option<&'a Arc<HealthCheck>> {
    snap.node_checks(node)
        .find(|c| folds_equal(&c.check_id, SERF_CHECK))
}

/// Whether node `name` exists and its `serfHealth` is not critical yet.
fn markable(snap: &Data, name: &str) -> bool {
    snap.node(name).is_some() && serf_check(snap, name).is_none_or(|c| c.status != CRITICAL)
}

/// The ID of the catalog node of `m`'s name when it is another than `m`'s (ruling M4d-Q92). A
/// member whose tag is no UUID, or a node without an ID, has no other.
fn other_id<'a>(m: &MemberView, snap: &'a Data) -> Option<&'a str> {
    let old = snap.node(&m.name)?.id.as_str();
    let other = !old.is_empty() && uuid::Uuid::parse_str(id_tag(m)).is_ok();
    (other && !same_id(old, id_tag(m))).then_some(old)
}

/// Whether node ID `id`, of the catalog node of `m`'s name, belongs to a live member of that name
/// other than `m` itself. Two live members of one name (`server.md` §5.6) must not replace each
/// other in turn: the state refuses the second. An ID that lives under another name left a stale
/// entry. A member of another group holds nothing in this catalog (ruling M4d-Q97).
fn held(m: &MemberView, id: &str, members: &[MemberView], groups: &Groups) -> bool {
    members.iter().any(|o| {
        o.status == MemberStatus::Alive
            && !groups.stranger(o)
            && same_id(id_tag(o), id)
            && folds_equal(&o.name, &m.name)
            && !(o.name == m.name && same_id(id, id_tag(m)))
    })
}

/// The `id` tag of `m`, empty when it has none.
fn id_tag(m: &MemberView) -> &str {
    m.tags.get("id").map_or("", String::as_str)
}

/// Whether two node IDs are one: as UUIDs, else as text without case (`server.md` §5.6).
// shortcut: the state compares text alone, so a member whose UUID a snapshot brought in another form
// (without hyphens) is not repaired, and a new address is refused while `serfHealth` passes; upgrade
// if such snapshots are seen. A client's registration refuses these IDs.
fn same_id(a: &str, b: &str) -> bool {
    match (uuid::Uuid::parse_str(a), uuid::Uuid::parse_str(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => folds_equal(a, b),
    }
}

/// The `Meta` and the `TaggedAddresses` of the node of alive member `m`: those that `node` has, of a
/// new one the version (`server.md` §5.1). An unsu member gets what its agent writes here already, as
/// an older one has none that does (ruling M8-Q29).
fn node_fields(m: &MemberView, node: Option<&Node>) -> (Pairs, Pairs) {
    let (mut meta, mut tagged) = match node {
        Some(n) => (n.meta.clone(), n.tagged_addresses.clone()),
        None => (
            Some(IndexMap::from([(
                "consul-version".to_owned(),
                build_version(m),
            )])),
            None,
        ),
    };
    if m.tags.contains_key(UNSU_TAG) {
        let segment = "consul-network-segment".to_owned();
        meta.get_or_insert_default().entry(segment).or_default();
        let lan = m.addr.ip();
        let wan = m.tags.get(WAN_TAG).and_then(|ip| ip.parse().ok());
        let tagged = tagged.get_or_insert_default();
        for name in ["lan_ipv4", "wan_ipv4"] {
            tagged.shift_remove(name);
        }
        tagged.extend(tagged_addresses(lan, wan.unwrap_or(lan)));
    }
    (meta, tagged)
}

/// The `TaggedAddresses` of a node (`agent.md` §3, `cli.md` §8): `lan`, `wan`, and `lan_ipv4`,
/// `wan_ipv4` for one of IPv4.
#[must_use]
pub fn tagged_addresses(lan: IpAddr, wan: IpAddr) -> IndexMap<String, String> {
    let mut all = IndexMap::new();
    for (name, ip) in [("lan", lan), ("wan", wan)] {
        all.insert(name.to_owned(), ip.to_string());
        if ip.is_ipv4() {
            all.insert(format!("{name}_ipv4"), ip.to_string());
        }
    }
    all
}

/// The `consul` service of server `m` (`server.md` §5.1).
fn consul_service(m: &MemberView, version: String) -> NodeService {
    let tag = |k: &str| m.tags.get(k).map(String::as_str);
    let flag = |k: &str| (tag(k) == Some("1")).to_string();
    let [p_min, p_max, p_cur, ..] = m.vsn.0;
    let mut meta = std::collections::BTreeMap::from([
        ("non_voter", flag("nonvoter")),
        ("read_replica", flag("read_replica")),
        ("raft_version", tag("raft_vsn").unwrap_or("").to_owned()),
        ("serf_protocol_current", p_cur.to_string()),
        ("serf_protocol_min", p_min.to_string()),
        ("serf_protocol_max", p_max.to_string()),
        ("version", version),
    ]);
    for k in ["grpc_port", "grpc_tls_port"] {
        if let Some(p) = tag(k)
            .and_then(|p| p.parse::<i64>().ok())
            .filter(|p| *p > 0)
        {
            meta.insert(k, p.to_string());
        }
    }
    NodeService {
        id: CONSUL_SERVICE.to_owned(),
        service: CONSUL_SERVICE.to_owned(),
        port: tag("port").and_then(|p| p.parse().ok()).unwrap_or(0),
        weights: Some(Box::new(Weights {
            passing: 1,
            warning: 1,
        })),
        meta: Some(meta.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()),
        ..NodeService::default()
    }
}

#[cfg(test)]
mod tests {
    use crate::raft::MAX_ENTRY;
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicUsize;

    use kiyome_codec::Options;
    use kiyome_gossip::{PoolError, Vsn};
    use kiyome_raft::openraft::ChangeMembers;
    use kiyome_testkit::FakeClock;
    use unsu_state::KvRead as _;
    use unsu_structs::{DirEntry, KVSRequest, Session, SessionRequest};

    use super::*;
    use crate::server::MembershipError;
    use crate::support::{Cluster, Opts, SimClock, capture, sim, wait_until, within};

    /// `GET /v1/agent/members` of a 2.1.1 client, LAN pool (`gossip.md` §4).
    const CLIENT_TAGS: &str =
        include_str!("../../../fixtures/wire/gossip/consul-2.1.1-lan-client-tags.json");

    /// The group ID of a cluster that has none of its own, and one of another group.
    const OURS: [u8; 16] = [0x61; 16];
    const THEIRS: [u8; 16] = [0x72; 16];

    /// A LAN pool of `members`, the local node `s1`, and how often they were copied.
    struct Fake(Mutex<Vec<MemberView>>, AtomicUsize);

    impl From<Vec<MemberView>> for Fake {
        fn from(members: Vec<MemberView>) -> Self {
            Self(members.into(), AtomicUsize::new(0))
        }
    }

    impl Members for Fake {
        fn members(&self) -> Vec<MemberView> {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.lock().unwrap().clone()
        }

        fn local_name(&self) -> String {
            "s1".into()
        }

        fn user_event(&self, _: &str, _: &[u8]) -> Result<(), PoolError> {
            Ok(())
        }

        fn force_leave<'a>(
            &'a self,
            _: &'a str,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), PoolError>> + Send + 'a>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// Member `name` in `status` with the client fixture's tags and `tags` over them.
    fn member(name: &str, status: MemberStatus, tags: &[(&str, &str)]) -> MemberView {
        let v: serde_json::Value = serde_json::from_str(CLIENT_TAGS).unwrap();
        let mut t: BTreeMap<String, String> =
            serde_json::from_value(v["member"]["Tags"].clone()).unwrap();
        t.insert("id".into(), uuid::Uuid::from_u128(7).to_string());
        t.extend(tags.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())));
        MemberView {
            name: name.into(),
            addr: SocketAddr::from(([192, 0, 2, 7], 8301)),
            tags: t,
            status,
            vsn: Vsn::default(),
        }
    }

    /// Runs `test` with a reconciler over a single leading server and `members`.
    fn with_reconciler(
        members: Vec<MemberView>,
        test: impl AsyncFnOnce(Reconciler, Server) + 'static,
    ) -> capture::Logs {
        with_servers(1, members, test)
    }

    /// As [`with_reconciler`], over the leader of `n` servers.
    fn with_servers(
        n: usize,
        members: Vec<MemberView>,
        test: impl AsyncFnOnce(Reconciler, Server) + 'static,
    ) -> capture::Logs {
        with_clock(n, members, async move |r, s, _| test(r, s).await)
    }

    /// As [`with_servers`], with the leader's clock too.
    fn with_clock(
        n: usize,
        members: Vec<MemberView>,
        test: impl AsyncFnOnce(Reconciler, Server, FakeClock) + 'static,
    ) -> capture::Logs {
        with_opts(n, &Opts::default(), members, test)
    }

    /// As [`with_clock`], with `opts`.
    fn with_opts(
        n: usize,
        opts: &Opts,
        members: Vec<MemberView>,
        test: impl AsyncFnOnce(Reconciler, Server, FakeClock) + 'static,
    ) -> capture::Logs {
        let mut sim = sim(30);
        let ip_addrs = Opts {
            ip_addrs: true,
            ..opts.clone()
        };
        let c = Cluster::start(&mut sim, n, &ip_addrs);
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            c.converged(&c.all()).await?;
            let s = c.server(l).unwrap();
            // No server is added before (ruling M4d-Q95).
            s.propose_group(s.group().unwrap_or(OURS)).await?;
            let (_, reconciler) = over(&s, members);
            test(reconciler, s, c.clock(l).clone()).await;
            Ok(())
        });
        let logs = capture::Logs::default();
        tracing::subscriber::with_default(logs.clone(), || sim.run()).unwrap();
        logs
    }

    /// The `RegisterRequest`s proposed, and `None` for any other entry.
    fn registers(r: &Reconciler) -> Vec<Option<RegisterRequest>> {
        let proposed = r.proposed.lock().unwrap();
        let register = MessageType::Register.id();
        proposed
            .iter()
            .map(|e| {
                (e[0] == register)
                    .then(|| kiyome_codec::from_slice_with(&e[1..], Options::consul()).unwrap())
            })
            .collect()
    }

    // req: RFT-004, ARC-7
    #[test]
    fn events_are_handled_in_order() {
        let alive = member("c1", MemberStatus::Alive, &[]);
        let failed = member("c1", MemberStatus::Failed, &[]);
        with_reconciler(vec![], async move |r, s| {
            for m in [&alive, &failed, &alive] {
                r.handle(m, false).await;
            }
            let skips: Vec<Option<bool>> = registers(&r)
                .into_iter()
                .map(|e| e.map(|e| e.skip_node_update))
                .collect();
            assert_eq!(skips, [Some(false), Some(true), Some(false)]);
            let snap = s.reader().snapshot();
            assert_eq!(serf_check(&snap, "c1").unwrap().status, PASSING);
        });
    }

    // req: RFT-004
    #[test]
    fn leaving_status_writes_nothing() {
        let alive = member("c1", MemberStatus::Alive, &[]);
        let leaving = member("c1", MemberStatus::Leaving, &[]);
        with_reconciler(vec![], async move |r, _| {
            r.handle(&alive, false).await;
            r.handle(&leaving, false).await;
            assert_eq!(r.proposed.lock().unwrap().len(), 1);
        });
    }

    // req: RFT-004
    #[test]
    fn leader_does_not_deregister_itself() {
        let alive = member("s1", MemberStatus::Alive, &[]);
        let left = member("s1", MemberStatus::Left, &[]);
        let logs = with_reconciler(vec![], async move |r, s| {
            r.handle(&alive, false).await;
            r.handle(&left, false).await;
            r.handle(&left, true).await;
            assert_eq!(r.proposed.lock().unwrap().len(), 1);
            assert!(s.reader().snapshot().node("s1").is_some());
        });
        let text = "deregistering self should be done by follower"; // server.md §5.3
        let n = logs.lines().iter().filter(|l| l.contains(text)).count();
        assert_eq!(n, 2);
    }

    // req: RFT-004
    #[test]
    fn malformed_server_tags_are_not_servers() {
        let server = |name: &str, tag: (&str, &str)| {
            // An ID of its own: the catalog has one node for each (server.md §5.6).
            let base = [("role", "consul"), ("port", "8300"), (UNSU_TAG, "0.0.0")];
            let mut m = member(name, MemberStatus::Alive, &base);
            let id = uuid::Uuid::from_u128(name.bytes().map(u128::from).sum());
            m.tags.insert("id".into(), id.to_string());
            m.tags.insert(tag.0.into(), tag.1.into());
            m
        };
        let bad = [
            server("m1", ("id", "nope")),
            server("m2", ("port", "99999")),
            server("m3", ("expect", "x")),
        ];
        let dc = |m: &MemberView| m.tags["dc"].clone();
        for m in &bad {
            assert!(
                matches!(server_member(m, &dc(m)), Some(ServerMember::Malformed(_))),
                "{}",
                m.name
            );
        }
        let good = server("ok", ("expect", "3"));
        assert!(matches!(
            server_member(&good, &dc(&good)),
            Some(ServerMember::Unsu {
                expect: Some(3),
                ..
            })
        ));
        let logs = with_reconciler(bad.to_vec(), async move |r, s| {
            r.reconcile_all(true).await;
            r.reconcile_all(true).await;
            let snap = s.reader().snapshot();
            for m in &bad {
                assert!(snap.node(&m.name).is_some(), "{}", m.name);
                assert_eq!(snap.node_services(&m.name).count(), 0, "{}", m.name);
            }
            let voters = s
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .nodes()
                .count();
            assert_eq!(voters, 1);
        });
        let warned = logs.lines();
        let warned = warned.iter().filter(|l| l.contains("do not parse"));
        assert_eq!(warned.count(), 3);
    }

    /// Unsu server `name` with node ID 7 (as [`member`]) at `192.0.2.<ip>`, port tag 8300.
    fn unsu(name: &str, status: MemberStatus, ip: u8) -> MemberView {
        let tags = [("role", "consul"), ("port", "8300"), (UNSU_TAG, "0.0.0")];
        let mut m = member(name, status, &tags);
        m.addr = SocketAddr::from(([192, 0, 2, ip], 8301));
        m
    }

    /// Node 7's Raft address, if it is a member.
    fn addr_of(s: &Server, id: u128) -> Option<String> {
        let m = s.metrics();
        let m = m.borrow();
        m.membership_config
            .membership()
            .get_node(&id)
            .map(|n| n.addr.clone())
    }

    // req: RFT-004
    #[test]
    fn leave_removes_only_the_live_members_raft_entry() {
        let logs = with_reconciler(vec![], async move |r, s| {
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            // ruling: M4d-Q43 (b): `y`, alive, holds node ID 7 too.
            let holder = member("y", MemberStatus::Alive, &[]);
            let shared = Reconciler::new(s.clone(), Arc::new(Fake::from(vec![holder])));
            shared
                .handle(&unsu("x", MemberStatus::Left, 7), false)
                .await;
            assert!(addr_of(&s, 7).is_some());
            // (c): the leaving member is at another address than the Raft entry; a left member
            // stays listed, so every reconcile sees it again.
            for _ in 0..2 {
                r.handle(&unsu("x", MemberStatus::Left, 9), false).await;
            }
            assert!(addr_of(&s, 7).is_some());
            // (a): a leave that carries this server's own node ID.
            let local = s.metrics().borrow().id;
            let mut me = unsu("z", MemberStatus::Left, 1);
            me.tags
                .insert("id".into(), uuid::Uuid::from_u128(local).to_string());
            let raft = addr_of(&s, local).unwrap();
            me.addr = raft.parse::<SocketAddr>().unwrap();
            r.handle(&me, false).await;
            assert_eq!(addr_of(&s, local), Some(raft));
            // The live member itself, at its Raft address.
            r.handle(&unsu("x", MemberStatus::Left, 7), true).await;
            assert_eq!(addr_of(&s, 7), None);
        });
        let refused = logs.lines();
        let refused = refused
            .iter()
            .filter(|l| l.contains("not removing the server"));
        assert_eq!(refused.count(), 3);
        assert!(
            !logs
                .lines()
                .iter()
                .any(|l| l.contains("failed to reconcile"))
        );
    }

    /// Whether `id` is a voter of `s`'s configuration.
    fn is_voter(s: &Server, id: u128) -> bool {
        let m = s.metrics();
        let m = m.borrow();
        m.membership_config
            .membership()
            .voter_ids()
            .any(|v| v == id)
    }

    /// The lines of `logs` that contain `text`.
    fn count(logs: &capture::Logs, text: &str) -> usize {
        logs.lines().iter().filter(|l| l.contains(text)).count()
    }

    // req: RFT-004
    #[test]
    fn a_bound_learner_is_re_addressed_in_place() {
        let logs = with_reconciler(vec![], async move |r, s| {
            // Added by the reconciler, so bound to `x` this term.
            r.handle(&unsu("x", MemberStatus::Alive, 7), false).await;
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.7:8300"));
            // server.md §9.1: the add kicks autopilot's cleanup.
            let kicked = s.0.autopilot_kick.notified();
            let kicked = tokio::time::timeout(Duration::ZERO, kicked).await;
            assert!(kicked.is_ok());
            let last = s.metrics().borrow().last_log_index.unwrap();
            r.handle(&unsu("x", MemberStatus::Alive, 8), false).await;
            // ruling: M4d-Q44 (c): `SetNodes`, still a learner, never removed: one membership
            // entry, the next after `last`, where a removal and an add would take two.
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.8:8300"));
            let m = s.metrics().borrow().membership_config.clone();
            assert_eq!(m.log_id().map(|l| l.index), Some(last + 1));
            assert!(!is_voter(&s, 7));
            // This server's own entry is never moved.
            let local = s.metrics().borrow().id;
            let raft = addr_of(&s, local);
            let mut me = unsu("z", MemberStatus::Alive, 1);
            me.tags
                .insert("id".into(), uuid::Uuid::from_u128(local).to_string());
            r.handle(&me, false).await;
            assert_eq!(addr_of(&s, local), raft);
            // A new ID at this server's address is not added: it would replicate to itself.
            me.tags
                .insert("id".into(), uuid::Uuid::from_u128(9).to_string());
            me.name = "w".into();
            me.addr = raft.unwrap().parse::<SocketAddr>().unwrap();
            r.handle(&me, false).await;
            assert_eq!(addr_of(&s, 9), None);
        });
        assert_eq!(count(&logs, "re-addressed the learner"), 1);
    }

    // req: RFT-004
    #[test]
    fn a_learner_without_a_binding_or_at_a_taken_address_stays() {
        let logs = with_reconciler(vec![], async move |r, s| {
            // Added outside the reconciler: no binding this term.
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            r.handle(&unsu("x", MemberStatus::Alive, 8), false).await;
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.7:8300"));
            // Seen at its Raft address, it is bound; then 8's address is taken.
            r.handle(&unsu("x", MemberStatus::Alive, 7), false).await;
            s.add_nonvoter(8, "192.0.2.8:8300".into()).await.unwrap();
            r.handle(&unsu("x", MemberStatus::Alive, 8), false).await;
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.7:8300"));
            assert_eq!(addr_of(&s, 8).as_deref(), Some("192.0.2.8:8300"));
            // Bound and free: moved.
            r.handle(&unsu("x", MemberStatus::Alive, 9), false).await;
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.9:8300"));
        });
        // Two reasons for one member: both logged.
        assert_eq!(count(&logs, "why=no binding"), 1);
        assert_eq!(count(&logs, "why=another Raft member has its address"), 1);
    }

    // req: RFT-004
    #[test]
    fn a_late_move_refreshes_the_binding() {
        let logs = with_reconciler(vec![], async move |r, s| {
            r.handle(&unsu("x", MemberStatus::Alive, 7), false).await;
            // A move that committed after the reconciler gave up on it.
            s.readdress(7, "192.0.2.8:8300".into()).await.unwrap();
            // First seen at the learner's new address: the binding follows it.
            r.handle(&unsu("x", MemberStatus::Alive, 8), false).await;
            r.handle(&unsu("x", MemberStatus::Alive, 9), false).await;
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.9:8300"));
        });
        assert_eq!(count(&logs, "why=no binding"), 0);
    }

    // req: RFT-004
    #[test]
    fn a_removed_learner_is_not_re_addressed() {
        with_reconciler(vec![], async move |_, s| {
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            s.remove_server(7).await.unwrap();
            let moved = s.readdress(7, "192.0.2.8:8300".into()).await;
            assert!(
                matches!(moved, Err(MembershipError::Refused(_))),
                "{moved:?}"
            );
            assert_eq!(addr_of(&s, 7), None);
        });
    }

    // req: RFT-004
    #[test]
    fn a_reconcile_forgets_members_that_are_gone() {
        let x = unsu("x", MemberStatus::Alive, 7);
        let mut z = unsu("z", MemberStatus::Alive, 8);
        z.tags
            .insert("id".into(), uuid::Uuid::from_u128(8).to_string());
        with_reconciler(vec![x.clone()], async move |r, _| {
            for m in [&x, &z] {
                r.handle(m, false).await;
                r.warn_once(m, MOVE, "a", || {});
            }
            assert_eq!(r.bindings.lock().unwrap().len(), 2);
            r.reconcile_all(true).await;
            // `z` is no member any more; `x`, still listed, keeps both.
            let bound: Vec<String> = r.bindings.lock().unwrap().keys().cloned().collect();
            assert_eq!(bound, ["x"]);
            let warned = r.warned.lock().unwrap().clone();
            assert_eq!(warned, BTreeSet::from([("x".to_owned(), MOVE, "a")]));
        });
    }

    // req: RFT-004
    #[test]
    fn leave_and_move_refusals_warn_separately() {
        // `y` holds node ID 7 too (ruling M4d-Q43 (b)).
        let holder = member("y", MemberStatus::Alive, &[]);
        let logs = with_reconciler(vec![holder], async move |r, s| {
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            for _ in 0..2 {
                r.handle(&unsu("x", MemberStatus::Alive, 8), false).await;
                r.handle(&unsu("x", MemberStatus::Left, 7), false).await;
            }
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.7:8300"));
        });
        let why = "why=another member holds its node ID";
        let lines = logs.lines();
        let logged = |text: &str| {
            let hits = lines.iter().filter(|l| l.contains(text) && l.contains(why));
            hits.count()
        };
        assert_eq!(logged("server address changed"), 1);
        assert_eq!(logged("not removing the server"), 1);
    }

    // req: RFT-004
    #[test]
    fn a_failed_holder_keeps_its_raft_entry() {
        use MemberStatus::{Alive, Failed, Leaving, Left};

        // ruling: M4d-Q112: a server renamed from `n1` to `n2`, with one ID and address. It left,
        // or its old name did while it is down for a moment.
        with_reconciler(vec![], async move |_, s| {
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            let kept = async |gone: &MemberView, holder: MemberView, reaped: bool| {
                *lan.0.lock().unwrap() = vec![gone.clone(), holder];
                r.handle(gone, reaped).await;
                addr_of(&s, 7).is_some()
            };
            for (gone, holder) in [("n1", "n2"), ("n2", "n1")] {
                for status in [Alive, Leaving, Failed] {
                    for reaped in [false, true] {
                        let gone = unsu(gone, Left, 7);
                        let holder = unsu(holder, status, 7);
                        assert!(kept(&gone, holder, reaped).await, "{status:?}, {reaped}");
                    }
                }
            }
            // Nobody holds the ID any more: only the member at the entry's address takes it out.
            assert!(kept(&unsu("n2", Left, 9), unsu("n1", Left, 9), false).await);
            assert!(!kept(&unsu("n2", Left, 7), unsu("n1", Left, 7), false).await);
        });
    }

    // req: RFT-004
    #[test]
    fn a_renamed_learner_is_re_addressed_while_its_old_name_is_failed() {
        // ruling: M4d-Q43 as amended by M4d-Q112
        with_reconciler(vec![], async move |_, s| {
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            let see = async |ip: u8, others: &[MemberView]| {
                let old = unsu("n1", MemberStatus::Failed, 7);
                let n2 = unsu("n2", MemberStatus::Alive, ip);
                *lan.0.lock().unwrap() = [&[old, n2.clone()], others].concat();
                r.handle(&n2, false).await;
                addr_of(&s, 7).unwrap()
            };
            // First seen at the learner's address, which binds it (ruling M4d-Q44 (c)).
            assert_eq!(see(7, &[]).await, "192.0.2.7:8300");
            let holder = member("y", MemberStatus::Alive, &[]);
            assert_eq!(see(8, &[holder]).await, "192.0.2.7:8300");
            assert_eq!(see(8, &[]).await, "192.0.2.8:8300");
        });
    }

    // req: RFT-004
    #[test]
    fn a_voter_seen_at_a_new_address_keeps_its_entry() {
        let logs = with_servers(3, vec![], async move |r, s| {
            let local = s.metrics().borrow().id;
            let voter = {
                let m = s.metrics();
                let m = m.borrow();
                m.membership_config
                    .membership()
                    .voter_ids()
                    .find(|v| *v != local)
                    .unwrap()
            };
            let raft = addr_of(&s, voter);
            let mut v = unsu("v", MemberStatus::Alive, 99);
            v.tags
                .insert("id".into(), uuid::Uuid::from_u128(voter).to_string());
            r.handle(&v, false).await;
            r.handle(&v, false).await;
            // ruling: M4d-Q44 (b): a new address never moves or removes a voter.
            assert_eq!(addr_of(&s, voter), raft);
            assert!(is_voter(&s, voter));
        });
        assert_eq!(count(&logs, "why=it is a voter"), 1);
    }

    /// Ends a transfer's pause 1 s from now; node `m` is back in `lan` by then.
    async fn comes_back(lan: &Fake, m: &MemberView, s: &Server) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        *lan.0.lock().unwrap() = vec![m.clone()];
        s.0.transfers.send_modify(|t| t.running = false);
    }

    // req: RFT-004, RFT-005
    #[test]
    fn a_member_back_before_its_event_is_handled_is_kept() {
        with_servers(3, vec![], async move |_, s| {
            let local = s.metrics().borrow().id;
            let nodes = s.view().nodes;
            let voter = nodes.into_iter().find(|n| n.id != local).unwrap();
            let seen = |status| {
                let mut m = unsu("v", status, 0);
                m.tags
                    .insert("id".into(), uuid::Uuid::from_u128(voter.id).to_string());
                m.addr = voter.addr.parse().unwrap();
                m
            };
            let alive = seen(MemberStatus::Alive);
            let left = seen(MemberStatus::Left);
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            r.handle(&alive, false).await;
            let kept = |what: &str| {
                assert!(is_voter(&s, voter.id), "{what}");
                let snap = s.reader().snapshot();
                let check = serf_check(&snap, "v").map(|c| c.status.clone());
                assert_eq!(check.as_deref(), Some(PASSING), "{what}");
            };
            kept("before");
            // The event is from before the pause.
            let failed = seen(MemberStatus::Failed);
            for (what, m, reaped) in [
                ("left", &left, false),
                ("failed", &failed, false),
                ("reaped", &left, true),
            ] {
                *lan.0.lock().unwrap() = vec![m.clone()];
                s.0.transfers.send_modify(|t| t.running = true);
                tokio::join!(r.handle(m, reaped), comes_back(&lan, &alive, &s));
                kept(what);
            }
            // Or the removal waits for the membership lock meanwhile.
            *lan.0.lock().unwrap() = vec![left.clone()];
            let held = s.membership_lock().lock().await;
            tokio::join!(r.handle(&left, false), async {
                comes_back(&lan, &alive, &s).await;
                drop(held);
            });
            kept("locked");
        });
    }

    /// Server `x` with node ID `id` at `192.0.2.<ip>`.
    fn x(status: MemberStatus, id: u128, ip: u8) -> MemberView {
        let mut m = unsu("x", status, ip);
        m.tags
            .insert("id".into(), uuid::Uuid::from_u128(id).to_string());
        m
    }

    /// The node ID of `x` in the catalog.
    fn registered(s: &Server) -> Option<u128> {
        let snap = s.reader().snapshot();
        let id = snap.node("x").map(|n| n.id.clone());
        id.map(|id| uuid::Uuid::parse_str(&id).unwrap().as_u128())
    }

    // req: RFT-004
    #[test]
    fn a_rebuilt_server_does_not_keep_the_old_one_in_raft() {
        with_reconciler(vec![], async move |_, s| {
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            let (alive, left) = (MemberStatus::Alive, MemberStatus::Left);
            r.handle(&x(alive, 7, 7), false).await;
            // Rebuilt at its address, twice: the old ID left, then was reaped.
            for (old, new, reaped) in [(7, 8, false), (8, 7, true)] {
                *lan.0.lock().unwrap() = vec![x(alive, new, 7)];
                r.handle(&x(left, old, 7), reaped).await;
                assert_eq!((addr_of(&s, old), registered(&s)), (None, None));
                // Its own join follows.
                r.handle(&x(alive, new, 7), false).await;
                assert_eq!(addr_of(&s, new).as_deref(), Some("192.0.2.7:8300"));
                assert_eq!(registered(&s), Some(new));
            }
            // The same node ID under another name, seen while the removal waits.
            *lan.0.lock().unwrap() = vec![x(left, 7, 7)];
            let held = s.membership_lock().lock().await;
            let leave = x(left, 7, 7);
            tokio::join!(r.handle(&leave, false), async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                *lan.0.lock().unwrap() = vec![unsu("y", alive, 7)];
                drop(held);
            });
            assert!(addr_of(&s, 7).is_some());
        });
    }

    // req: RFT-004, RFT-005
    #[test]
    fn a_removal_by_another_is_not_logged_as_ones_own() {
        let logs = with_reconciler(vec![], async move |_, s| {
            let leave = x(MemberStatus::Left, 7, 7);
            let lan = Arc::new(Fake::from(vec![leave.clone()]));
            let r = Reconciler::new(s.clone(), lan);
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            // An operator removes the server while the leave waits for the lock.
            let held = s.membership_lock().lock().await;
            tokio::join!(r.handle(&leave, false), async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let gone = ChangeMembers::RemoveNodes([7].into());
                s.0.raft.change_membership(gone, false).await.unwrap();
                drop(held);
            });
            assert_eq!(addr_of(&s, 7), None);
        });
        let removed = "removed server from the Raft configuration";
        assert_eq!(count(&logs, removed), 0);
    }

    // req: RFT-004
    #[test]
    fn a_voter_back_at_a_new_address_leaves_its_old_entry() {
        with_servers(3, vec![], async move |_, s| {
            let local = s.metrics().borrow().id;
            let nodes = s.view().nodes;
            let voters: Vec<_> = nodes.into_iter().filter(|n| n.id != local).collect();
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            let at_old = |status| {
                let mut m = x(status, voters[0].id, 0);
                m.addr = voters[0].addr.parse().unwrap();
                m
            };
            let moved = x(MemberStatus::Alive, voters[0].id, 9);
            let id = voters[0].id;
            r.handle(&at_old(MemberStatus::Alive), false).await;
            // A full reconcile registers it at its new address; a voter is not moved.
            *lan.0.lock().unwrap() = vec![moved.clone()];
            r.reconcile_all(true).await;
            assert_eq!(addr_of(&s, id).as_ref(), Some(&voters[0].addr));
            let node = || s.reader().snapshot().node("x").cloned();
            let before = node().unwrap();
            assert_eq!(before.address, "192.0.2.9");
            // A late failure does not mark it critical.
            r.handle(&at_old(MemberStatus::Failed), false).await;
            let passing = || {
                let snap = s.reader().snapshot();
                serf_check(&snap, "x").is_some_and(|c| c.status == PASSING)
            };
            assert!(passing());
            // The leave takes the old entry out of Raft, and nothing out of the catalog.
            r.handle(&at_old(MemberStatus::Left), false).await;
            assert_eq!(addr_of(&s, id), None);
            assert_eq!(node(), Some(before));
            assert!(passing());
            r.handle(&moved, false).await;
            assert_eq!(addr_of(&s, id).as_deref(), Some("192.0.2.9:8300"));
            assert!(!is_voter(&s, id));
        });
    }

    // req: RFT-004, ARC-6
    #[test]
    fn a_full_state_is_logged_once_per_full_reconcile() {
        // ruling: M4d-Q100. Above the ceiling of 8 KiB no member can be written.
        let opts = Opts {
            snapshot_limits: Some(unsu_fsm::RestoreLimits {
                archive: kiyome_snapshot::Limits {
                    state_bin: 8 << 10,
                    small_member: 1 << 20,
                },
                max_elements: 1 << 20,
                decoded_bytes: u64::MAX,
                max_structs: usize::MAX,
                max_depth: usize::MAX,
            }),
            ..Opts::default()
        };
        let members = (1..=3).map(|i| {
            let mut m = member(&format!("n{i}"), MemberStatus::Alive, &[]);
            let id = uuid::Uuid::from_u128(i).to_string();
            m.tags.insert("id".into(), id);
            m
        });
        let logs = with_opts(1, &opts, members.collect(), async move |r, s, _| {
            let big = crate::support::archive_with(5, &[("k".into(), vec![b'x'; 9000])]);
            s.restore(big).await.unwrap();
            let nodes = || s.reader().snapshot().nodes().count();
            r.reconcile_all(true).await;
            r.reconcile_all(true).await;
            r.handle(&r.lan.members()[0], false).await;
            assert_eq!(nodes(), 0);
            let delete = KVSRequest {
                op: "delete".into(),
                dir_ent: DirEntry {
                    key: "k".into(),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            };
            s.propose(entry(MessageType::Kvs, &delete).unwrap())
                .await
                .unwrap();
            // It did not give up.
            r.reconcile_all(true).await;
            assert_eq!(nodes(), 3);
        });
        let failed = |l: &&String| l.contains("failed to reconcile member");
        // One for each full reconcile, and one for the event.
        assert_eq!(logs.lines().iter().filter(failed).count(), 3);
        // Only what was written.
        assert_eq!(count(&logs, "member joined, marking health alive"), 3);
    }

    // req: RFT-004
    #[test]
    fn a_late_event_of_an_old_node_id_leaves_the_new_node() {
        with_reconciler(vec![], async move |_, s| {
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            let (alive, left) = (MemberStatus::Alive, MemberStatus::Left);
            // A service of `x`, as its agent registers it.
            let serve = async |id: u128| {
                let request = RegisterRequest {
                    node: "x".into(),
                    id: uuid::Uuid::from_u128(id).to_string(),
                    address: "192.0.2.7".into(),
                    datacenter: "dc1".into(),
                    service: Some(Box::new(NodeService {
                        id: "web".into(),
                        service: "web".into(),
                        ..NodeService::default()
                    })),
                    ..RegisterRequest::default()
                };
                let entry = entry(MessageType::Register, &request).unwrap();
                let done = s.propose(entry).await.unwrap().applied;
                assert!(!matches!(done, Applied::Error(_)), "{done:?}");
            };
            let intact = |new: u128, what: &str| {
                assert_eq!(registered(&s), Some(new), "{what}");
                let snap = s.reader().snapshot();
                assert!(snap.node_service("x", "web").is_some(), "{what}");
                assert_eq!(serf_check(&snap, "x").unwrap().status, PASSING, "{what}");
            };
            let mut old = 10;
            for (what, status, reaped) in [
                ("left", left, false),
                ("reaped", left, true),
                ("failed", MemberStatus::Failed, false),
                ("joined", alive, false),
            ] {
                // Each round has a node ID of its own, at an address of its own or its
                // predecessor's.
                for ip in [7, 9] {
                    let new = old + 1;
                    *lan.0.lock().unwrap() = vec![x(alive, old, 7)];
                    r.reconcile_all(true).await;
                    assert_eq!(registered(&s), Some(old), "{what}");
                    // The state gives the name to no other node ID while `serfHealth` passes
                    // (server.md §5.6), so the old node goes first: reaped as no member, which keeps
                    // its Raft entry.
                    lan.0.lock().unwrap().clear();
                    r.reconcile_all(true).await;
                    assert_eq!((registered(&s), addr_of(&s, old).is_some()), (None, true));
                    *lan.0.lock().unwrap() = vec![x(alive, new, ip)];
                    r.reconcile_all(true).await;
                    serve(new).await;
                    let added = addr_of(&s, new);
                    intact(new, "before");
                    r.handle(&x(status, old, 7), reaped).await;
                    intact(new, what);
                    assert_eq!(addr_of(&s, new), added, "{what}");
                    if status == left {
                        assert_eq!(addr_of(&s, old), None, "{what}");
                    }
                    // Both leave before the next round. With no other member of the name alive,
                    // the old event deregisters the node, whatever its ID.
                    lan.0.lock().unwrap().clear();
                    r.handle(&x(left, old, 7), false).await;
                    assert_eq!(registered(&s), None, "{what}");
                    for id in [old, new] {
                        for ip in [7, 9] {
                            r.handle(&x(left, id, ip), false).await;
                        }
                        assert_eq!(addr_of(&s, id), None, "{what}");
                    }
                    old = new + 1;
                }
            }
            // The new ID registers while the removal of the old one commits and a transfer
            // then holds back the deregistration.
            *lan.0.lock().unwrap() = vec![x(alive, old, 7)];
            r.reconcile_all(true).await;
            *lan.0.lock().unwrap() = vec![x(left, old, 7)];
            let leave = x(left, old, 7);
            tokio::join!(r.handle(&leave, false), async {
                s.0.transfers.send_modify(|t| t.running = true);
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert_eq!(addr_of(&s, old), None);
                let gone = DeregisterRequest {
                    node: "x".into(),
                    ..DeregisterRequest::default()
                };
                let gone = entry(MessageType::Deregister, &gone).unwrap();
                s.propose(gone).await.unwrap();
                serve(old + 1).await;
                *lan.0.lock().unwrap() = vec![x(alive, old + 1, 7)];
                s.0.transfers.send_modify(|t| t.running = false);
            });
            assert_eq!(registered(&s), Some(old + 1));
        });
    }

    // req: RFT-004, RFT-005
    #[test]
    fn a_node_back_during_a_reconcile_is_not_reaped() {
        with_reconciler(vec![], async move |_, s| {
            let c1 = member("c1", MemberStatus::Alive, &[]);
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            r.handle(&c1, false).await;
            s.0.transfers.send_modify(|t| t.running = true);
            tokio::join!(r.reconcile_all(true), comes_back(&lan, &c1, &s));
            assert!(s.reader().snapshot().node("c1").is_some());
            // Nor one that is seen for the first time as failed: it turns critical.
            lan.0.lock().unwrap().clear();
            s.0.transfers.send_modify(|t| t.running = true);
            let failed = member("c1", MemberStatus::Failed, &[]);
            tokio::join!(r.reconcile_all(true), comes_back(&lan, &failed, &s));
            assert!(s.reader().snapshot().node("c1").is_some());
            r.reconcile_all(true).await;
            assert_eq!(
                serf_check(&s.reader().snapshot(), "c1").unwrap().status,
                CRITICAL
            );
            // Without it, the next reconcile reaps it.
            lan.0.lock().unwrap().clear();
            r.reconcile_all(true).await;
            assert!(s.reader().snapshot().node("c1").is_none());
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_member_spelled_otherwise_is_not_reaped() {
        // server.md §5.6: `c1` and `C1` are one node.
        with_reconciler(vec![], async move |_, s| {
            let c1 = member("c1", MemberStatus::Alive, &[]);
            let respelled = member("C1", MemberStatus::Alive, &[]);
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            r.handle(&c1, false).await;
            let before = s.reader().snapshot().node("c1").cloned();
            let kept = |what: &str| {
                let snap = s.reader().snapshot();
                assert_eq!(snap.node("c1").cloned(), before, "{what}");
                let status = &serf_check(&snap, "c1").unwrap().status;
                assert_eq!(status, PASSING, "{what}");
            };
            assert!(before.is_some());
            // The first look, at the names of all members.
            *lan.0.lock().unwrap() = vec![respelled.clone()];
            r.reconcile_all(true).await;
            kept("reconcile");
            // The second look, at a node that was gone at the first.
            lan.0.lock().unwrap().clear();
            s.0.transfers.send_modify(|t| t.running = true);
            tokio::join!(r.reconcile_all(true), comes_back(&lan, &respelled, &s));
            kept("second look");
            // Late events of the old spelling, also while another member has it.
            let mut other = member("c1", MemberStatus::Alive, &[]);
            let id = uuid::Uuid::from_u128(8).to_string();
            other.tags.insert("id".into(), id);
            for members in [vec![respelled.clone()], vec![other, respelled.clone()]] {
                *lan.0.lock().unwrap() = members;
                for (status, reaped) in [
                    (MemberStatus::Failed, false),
                    (MemberStatus::Left, false),
                    (MemberStatus::Left, true),
                ] {
                    r.handle(&member("c1", status, &[]), reaped).await;
                    kept("late event");
                }
            }
            // A failed member is not gone: only its check turns.
            *lan.0.lock().unwrap() = vec![member("C1", MemberStatus::Failed, &[])];
            r.reconcile_all(true).await;
            assert!(s.reader().snapshot().node("c1").is_some());
            // Without a member of the name in any spelling it goes.
            lan.0.lock().unwrap().clear();
            r.reconcile_all(true).await;
            assert!(s.reader().snapshot().node("C1").is_none());
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_member_id_in_another_case_is_the_same() {
        // server.md §5.6, `index-{1,2}.txt`.
        with_reconciler(vec![], async move |_, s| {
            let with_id = |status, id: &str| {
                let mut m = member("c1", status, &[]);
                m.tags.insert("id".into(), id.into());
                m
            };
            let id = "00000000-0000-4000-8000-00000000abcd";
            let now = with_id(MemberStatus::Alive, &id.to_uppercase());
            let r = Reconciler::new(s.clone(), Arc::new(Fake::from(vec![now])));
            r.handle(&with_id(MemberStatus::Alive, id), false).await;
            r.handle(&with_id(MemberStatus::Left, id), false).await;
            assert!(s.reader().snapshot().node("c1").is_some());
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn serf_health_in_another_case_is_the_same_check() {
        // server.md §5.6: check IDs compare without case; §5.3 (S3): a node with that check and
        // no member is reaped.
        with_reconciler(vec![], async move |r, s| {
            let ghost = RegisterRequest {
                node: "ghost".into(),
                address: "192.0.2.9".into(),
                check: Some(Box::new(HealthCheck {
                    check_id: "SERFhealth".into(),
                    status: PASSING.into(),
                    ..HealthCheck::default()
                })),
                ..RegisterRequest::default()
            };
            s.propose_own(entry(MessageType::Register, &ghost).unwrap())
                .await
                .unwrap();
            assert!(serf_check(&s.reader().snapshot(), "ghost").is_some());
            r.reconcile_all(true).await;
            assert!(s.reader().snapshot().node("ghost").is_none());
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn the_spelling_of_serf_health_is_written_back_once() {
        // ruling: M4d-Q111
        let c1 = member("c1", MemberStatus::Alive, &[]);
        with_reconciler(vec![c1], async move |r, s| {
            r.reconcile_all(true).await;
            let respelled = RegisterRequest {
                node: "c1".into(),
                skip_node_update: true,
                check: Some(Box::new(HealthCheck {
                    check_id: "SERFHEALTH".into(),
                    status: PASSING.into(),
                    ..HealthCheck::default()
                })),
                ..RegisterRequest::default()
            };
            s.propose_own(entry(MessageType::Register, &respelled).unwrap())
                .await
                .unwrap();
            let spelled = || serf_check(&s.reader().snapshot(), "c1").map(|c| c.check_id.clone());
            assert_eq!(spelled().as_deref(), Some("SERFHEALTH"));
            for _ in 0..3 {
                r.reconcile_all(true).await;
                assert_eq!(spelled().as_deref(), Some(SERF_CHECK));
            }
            assert_eq!(registers(&r).len(), 2);
        });
    }

    // req: RFT-004, ARC-6
    #[test]
    fn a_refused_member_is_logged_cut_and_escaped() {
        // Another live member holds the name, so the entry is not repaired (ruling M4d-Q92).
        let holder = client("C1", MemberStatus::Alive, 8);
        let logs = with_reconciler(vec![holder], async move |r, s| {
            let stored = RegisterRequest {
                node: "c1".into(),
                id: uuid_text(8),
                address: format!("a\nforged{}", "x".repeat(100_000)),
                check: Some(Box::new(HealthCheck {
                    check_id: SERF_CHECK.into(),
                    status: PASSING.into(),
                    ..HealthCheck::default()
                })),
                ..RegisterRequest::default()
            };
            s.propose_own(entry(MessageType::Register, &stored).unwrap())
                .await
                .unwrap();
            r.handle(&member("c1", MemberStatus::Alive, &[]), false)
                .await;
        });
        let lines = logs.lines();
        let refused: Vec<_> = lines
            .iter()
            .filter(|l| l.contains("failed to reconcile member"))
            .collect();
        assert_eq!(refused.len(), 1);
        assert!(refused[0].contains(r"(a\nforgedxxx") && refused[0].len() < 1000);
    }

    fn uuid_text(id: u128) -> String {
        uuid::Uuid::from_u128(id).to_string()
    }

    /// Client `name` with node ID `id` at `192.0.2.7`.
    fn client(name: &str, status: MemberStatus, id: u128) -> MemberView {
        member(name, status, &[("id", &uuid_text(id))])
    }

    /// Applies `request` as a client's write; it must be accepted.
    async fn put(s: &Server, request: &RegisterRequest) {
        let entry = entry(MessageType::Register, request).unwrap();
        let done = s.propose(entry).await.unwrap().applied;
        assert!(!matches!(done, Applied::Error(_)), "{done:?}");
    }

    /// The registration of node `name` with ID `id` and a service `web` by its own agent.
    fn sync(name: &str, id: &str) -> RegisterRequest {
        RegisterRequest {
            node: name.into(),
            id: id.into(),
            address: "192.0.2.7".into(),
            service: Some(Box::new(NodeService {
                id: "web".into(),
                service: "web".into(),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        }
    }

    /// Node `name` with ID `id` as the leader registered it, its service `web`, and a session
    /// bound to its `serfHealth` that holds the key `<name>`.
    async fn node_with_session(s: &Server, name: &str, id: &str) {
        let m = member(name, MemberStatus::Alive, &[]);
        let check = Some(Box::new(serf_health(&m, PASSING, ALIVE_OUTPUT)));
        put(
            s,
            &RegisterRequest {
                check,
                ..sync(name, id)
            },
        )
        .await;
        let session = format!("{name}-session");
        let create = SessionRequest {
            op: "create".into(),
            session: Session {
                id: session.clone(),
                node: name.into(),
                node_checks: Some(vec![SERF_CHECK.into()]),
                ..Session::default()
            },
            ..SessionRequest::default()
        };
        let lock = KVSRequest {
            op: "lock".into(),
            dir_ent: DirEntry {
                key: name.into(),
                session,
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        };
        for e in [
            entry(MessageType::Session, &create),
            entry(MessageType::Kvs, &lock),
        ] {
            let done = s.propose(e.unwrap()).await.unwrap().applied;
            assert!(!matches!(done, Applied::Error(_)), "{done:?}");
        }
        assert_eq!(holder(s, name), format!("{name}-session"));
    }

    /// The session that holds the key `key`.
    fn holder(s: &Server, key: &str) -> String {
        s.reader().snapshot().kv_get(key).0.unwrap().session.clone()
    }

    /// Node `name` in the catalog: its spelling, ID and `serfHealth` status.
    fn entry_of(s: &Server, name: &str) -> Option<(String, u128, String)> {
        let snap = s.reader().snapshot();
        let node = snap.node(name)?;
        let status = serf_check(&snap, name).map_or(String::new(), |c| c.status.clone());
        let id = uuid::Uuid::parse_str(&node.id).map_or(0, |u| u.as_u128());
        Some((node.node.clone(), id, status))
    }

    fn passing(name: &str, id: u128) -> (String, u128, String) {
        (name.into(), id, PASSING.into())
    }

    const REPLACED: &str = "node has a new ID, replacing its catalog entry";
    const REFUSED: &str = "failed to reconcile member";
    const SHARED: &str = "two live members have the node ID";

    // req: RFT-004, CAT-001
    #[test]
    fn another_id_is_marked_critical_then_registered() {
        // ruling: M4d-Q92
        let logs = with_reconciler(
            vec![client("c1", MemberStatus::Alive, 8)],
            async move |r, s| {
                node_with_session(&s, "c1", &uuid_text(7)).await;
                for _ in 0..5 {
                    r.reconcile_all(true).await;
                    assert_eq!(entry_of(&s, "c1"), Some(passing("c1", 8)));
                }
                let written = registers(&r);
                assert_eq!(written.len(), 2);
                let [first, second] = [0, 1].map(|i| written[i].clone().unwrap());
                let status = |r: &RegisterRequest| {
                    let c = r.check.clone().unwrap();
                    (c.check_id, c.status)
                };
                assert!(first.skip_node_update && !second.skip_node_update);
                assert_eq!(status(&first), (SERF_CHECK.into(), CRITICAL.into()));
                assert_eq!(status(&second), (SERF_CHECK.into(), PASSING.into()));
                assert_eq!(second.id, uuid_text(8));
            },
        );
        assert_eq!(count(&logs, REPLACED), 1);
        let line = logs.lines().into_iter().find(|l| l.contains(REPLACED));
        let line = line.unwrap();
        assert!(line.contains(&uuid_text(7)) && line.contains(&uuid_text(8)));
        assert_eq!(count(&logs, REFUSED), 0);
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_refused_replacement_is_not_logged_as_done() {
        // ruling: M4d-Q100
        let logs = with_reconciler(
            vec![client("c1", MemberStatus::Alive, 8)],
            async move |r, s| {
                let mut node = sync("c1", &uuid_text(7));
                node.service = None;
                let mut meta = |len: usize| {
                    let value = "x".repeat(len);
                    node.node_meta = Some(IndexMap::from([("m".to_owned(), value)]));
                    entry(MessageType::Register, &node).unwrap().len()
                };
                // As large as an entry can be: the leader's, with `serfHealth`, is too large.
                let head = meta(1 << 20) - (1 << 20);
                assert_eq!(meta(MAX_ENTRY - head), MAX_ENTRY);
                put(&s, &node).await;
                r.reconcile_all(true).await;
                assert_eq!(entry_of(&s, "c1").unwrap().1, 7);
            },
        );
        assert_eq!((count(&logs, REFUSED), count(&logs, REPLACED)), (1, 0));
    }

    // req: RFT-004, KV-001
    #[test]
    fn repair_ends_sessions_of_the_old_node() {
        // server.md §5.2, §6.4
        with_reconciler(
            vec![client("c1", MemberStatus::Alive, 8)],
            async move |r, s| {
                node_with_session(&s, "c1", &uuid_text(7)).await;
                r.reconcile_all(true).await;
                assert_eq!(entry_of(&s, "c1"), Some(passing("c1", 8)));
                let snap = s.reader().snapshot();
                assert_eq!(snap.node_sessions("c1").count(), 0);
                assert_eq!(holder(&s, "c1"), "");
                // server.md §5.6: an accepted ID change keeps the services, until the agent syncs.
                assert!(snap.node_service("c1", "web").is_some());
            },
        );
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_repair_cut_short_is_finished_by_the_next_reconcile() {
        for synced in [false, true] {
            with_reconciler(vec![], async move |first, s| {
                let c1 = client("c1", MemberStatus::Alive, 8);
                node_with_session(&s, "c1", &uuid_text(7)).await;
                first.mark_critical(&c1, &uuid_text(7)).await.unwrap();
                let critical = Some(("c1".into(), 7, CRITICAL.into()));
                assert_eq!(entry_of(&s, "c1"), critical);
                if synced {
                    // The new agent's own registration comes between the two terms.
                    put(&s, &sync("c1", &uuid_text(8))).await;
                }
                // The next leader.
                let r = Reconciler::new(s.clone(), Arc::new(Fake::from(vec![c1])));
                for _ in 0..5 {
                    r.reconcile_all(true).await;
                    assert_eq!(entry_of(&s, "c1"), Some(passing("c1", 8)));
                }
                let skips: Vec<_> = registers(&r).into_iter().map(|e| e.unwrap()).collect();
                assert!(skips.len() == 1 && !skips[0].skip_node_update);
            });
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn two_live_members_never_fight_over_a_name() {
        let members = vec![
            client("N1", MemberStatus::Alive, 8),
            client("n1", MemberStatus::Alive, 7),
        ];
        let logs = with_reconciler(members, async move |r, s| {
            node_with_session(&s, "n1", &uuid_text(7)).await;
            for _ in 0..5 {
                r.reconcile_all(true).await;
                assert_eq!(entry_of(&s, "n1"), Some(passing("n1", 7)));
            }
            assert_eq!(holder(&s, "n1"), "n1-session");
        });
        assert_eq!(count(&logs, REFUSED), 5);
        assert_eq!(count(&logs, REPLACED), 0);
    }

    /// Five reconciles of `m` over the node `c1` with ID `id` write nothing.
    fn writes_nothing(m: MemberView, id: String) {
        with_reconciler(vec![m], async move |r, s| {
            node_with_session(&s, "c1", &id).await;
            let before = s.reader().snapshot().node("c1").cloned();
            for _ in 0..5 {
                r.reconcile_all(true).await;
            }
            assert_eq!(registers(&r), []);
            assert_eq!(s.reader().snapshot().node("c1").cloned(), before);
            assert_eq!(holder(&s, "c1"), "c1-session");
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn an_unchanged_member_still_writes_nothing() {
        let id = "00000000-0000-4000-8000-00000000abcd";
        let c1 = member("c1", MemberStatus::Alive, &[("id", id)]);
        // The same UUID in the spellings a client may register, and in one of a snapshot.
        for stored in [id.to_owned(), id.to_uppercase(), id.replace('-', "")] {
            writes_nothing(c1.clone(), stored);
        }
    }

    // req: RFT-004, CAT-001, KV-001
    #[test]
    fn a_member_whose_id_is_no_uuid_fails_as_any_other() {
        // http-api.md §9.20 refuses such an ID from a client; a tag or a snapshot can have it.
        for id in ["nope", "00000000000040008000000000000007"] {
            let seen = |status| member("c1", status, &[("id", id)]);
            let failed = seen(MemberStatus::Failed);
            let c2 = client("c2", MemberStatus::Alive, 8);
            let members = vec![seen(MemberStatus::Alive), c2.clone()];
            with_reconciler(members, async move |first, s| {
                let status = |name| entry_of(&s, name).map(|(_, _, status)| status);
                // A new member, which does not keep the others out.
                first.reconcile_all(true).await;
                assert_eq!(status("c1").as_deref(), Some(PASSING));
                assert_eq!(status("c2").as_deref(), Some(PASSING));
                let failed = vec![failed, c2];
                let r = Reconciler::new(s.clone(), Arc::new(Fake::from(failed)));
                r.reconcile_all(true).await;
                assert_eq!(status("c1").as_deref(), Some(CRITICAL));

                node_with_session(&s, "c1", id).await;
                r.reconcile_all(true).await;
                assert_eq!(status("c1").as_deref(), Some(CRITICAL));
                assert_eq!(s.reader().snapshot().node_sessions("c1").count(), 0);
                assert_eq!(holder(&s, "c1"), "");
            });
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_catalog_node_without_an_id_is_left_alone() {
        writes_nothing(client("c1", MemberStatus::Alive, 8), String::new());
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_member_without_an_id_is_never_repaired() {
        let mut none = client("c1", MemberStatus::Alive, 8);
        none.tags.remove("id");
        let empty = member("c1", MemberStatus::Alive, &[("id", "")]);
        let no_uuid = member("c1", MemberStatus::Alive, &[("id", "nope")]);
        for m in [none, empty, no_uuid] {
            writes_nothing(m, uuid_text(7));
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_live_member_survives_a_failed_one_spelled_otherwise() {
        // Both orders of the names in the pool.
        for (old, new) in [("n1", "N1"), ("N1", "n1")] {
            with_reconciler(vec![], async move |_, s| {
                node_with_session(&s, old, &uuid_text(7)).await;
                let (alive, failed) = (MemberStatus::Alive, MemberStatus::Failed);
                let mut members = vec![client(old, failed, 7), client(new, alive, 8)];
                members.sort_by(|a, b| a.name.cmp(&b.name));
                let r = Reconciler::new(s.clone(), Arc::new(Fake::from(members)));
                for _ in 0..5 {
                    r.reconcile_all(true).await;
                    assert_eq!(entry_of(&s, "n1"), Some(passing(new, 8)));
                }
                // The critical check and the registration, once.
                assert_eq!(registers(&r).len(), 2);
                r.handle(&client(old, failed, 7), true).await;
                assert_eq!(entry_of(&s, "n1"), Some(passing(new, 8)));
            });
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_rename_ahead_of_the_critical_write_is_kept() {
        // server.md §5.6 (NI-M): `SkipNodeUpdate` under a name that is gone, with a held ID, is a
        // rename back. The member failed, or was rebuilt.
        let (alive, failed) = (MemberStatus::Alive, MemberStatus::Failed);
        for m in [client("n1", failed, 7), client("n1", alive, 8)] {
            let logs = with_reconciler(vec![m.clone()], async move |r, s| {
                node_with_session(&s, "n1", &uuid_text(7)).await;
                let renamed = sync("n2", &uuid_text(7));
                // The rename is proposed first and commits after the reconciler's checks.
                tokio::join!(put(&s, &renamed), r.handle(&m, false));
                let snap = s.reader().snapshot();
                assert_eq!(entry_of(&s, "n2"), Some(("n2".into(), 7, String::new())));
                assert!(snap.node_service("n2", "web").is_some());
                let rebuilt = if m.status == alive {
                    Some(passing("n1", 8))
                } else {
                    None
                };
                assert_eq!(entry_of(&s, "n1"), rebuilt);
            });
            assert_eq!(count(&logs, "marking health critical"), 0);
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn two_live_members_with_one_id_never_remove_each_other() {
        // server.md §5.6: the ID under another name is a rename. `N1` is the same name.
        for other in ["n2", "N1"] {
            let logs = with_reconciler(vec![], async move |_, s| {
                node_with_session(&s, "n1", &uuid_text(7)).await;
                let (alive, failed) = (MemberStatus::Alive, MemberStatus::Failed);
                let mut twin = client(other, alive, 7);
                twin.addr = SocketAddr::from(([192, 0, 2, 9], 8301));
                let lan = Arc::new(Fake::from(vec![client("n1", alive, 7), twin.clone()]));
                let r = Reconciler::new(s.clone(), lan.clone());
                for _ in 0..5 {
                    r.reconcile_all(true).await;
                    assert_eq!(entry_of(&s, "n1"), Some(passing("n1", 7)));
                    assert_eq!(holder(&s, "n1"), "n1-session");
                }
                let snap = s.reader().snapshot();
                assert!(snap.node_service("n1", "web").is_some());
                assert_eq!(snap.nodes().count(), 1);
                assert_eq!(registers(&r), []);
                // The first one fails: the other takes over, and keeps the ID once it is back.
                for status in [failed, alive] {
                    *lan.0.lock().unwrap() = vec![client("n1", status, 7), twin.clone()];
                    for _ in 0..5 {
                        r.reconcile_all(true).await;
                        assert_eq!(entry_of(&s, other), Some(passing(other, 7)));
                    }
                }
                assert!(registers(&r).len() <= 2);
                assert_eq!(s.reader().snapshot().nodes().count(), 1);
            });
            // Once per term for each of the two.
            assert_eq!(count(&logs, &format!("{SHARED} {}", uuid_text(7))), 2);
            assert_eq!(count(&logs, REFUSED), 0);
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_registration_behind_a_rename_is_left_out() {
        // Two live members have ID 7. `n1` moved, and its registration is on its way when `n2`'s
        // agent takes the node over.
        let alive = MemberStatus::Alive;
        let mut n1 = client("n1", alive, 7);
        n1.addr = SocketAddr::from(([192, 0, 2, 9], 8301));
        let logs = with_reconciler(
            vec![n1.clone(), client("n2", alive, 7)],
            async move |r, s| {
                node_with_session(&s, "n1", &uuid_text(7)).await;
                let renamed = sync("n2", &uuid_text(7));
                tokio::join!(put(&s, &renamed), r.handle(&n1, false));
                let snap = s.reader().snapshot();
                assert!(snap.node_service("n2", "web").is_some());
                assert_eq!(entry_of(&s, "n1"), None);
                assert_eq!(registers(&r), []);
            },
        );
        assert_eq!(count(&logs, "member joined"), 0);
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_rebuilt_member_with_the_id_of_a_live_one_is_not_repaired() {
        let alive = MemberStatus::Alive;
        let members = vec![client("n1", alive, 8), client("n3", alive, 8)];
        let logs = with_reconciler(members, async move |r, s| {
            node_with_session(&s, "n1", &uuid_text(7)).await;
            node_with_session(&s, "n3", &uuid_text(8)).await;
            for _ in 0..5 {
                r.reconcile_all(true).await;
                assert_eq!(entry_of(&s, "n1"), Some(passing("n1", 7)));
                assert_eq!(entry_of(&s, "n3"), Some(passing("n3", 8)));
            }
            assert_eq!(registers(&r), []);
        });
        assert_eq!(count(&logs, SHARED), 1);
        assert_eq!(count(&logs, REPLACED), 0);
    }

    // req: CAT-001
    #[test]
    fn a_server_gets_the_fields_that_its_agent_would_write() {
        // ruling: M8-Q29
        let pairs = |p: &[(&str, &str)]| {
            let p = p.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
            Some(p.collect::<IndexMap<_, _>>())
        };
        let client = member("c", MemberStatus::Alive, &[]);
        let version = ("consul-version", "2.1.1");
        assert_eq!(node_fields(&client, None), (pairs(&[version]), None));
        let mut server = member(
            "s",
            MemberStatus::Alive,
            &[(UNSU_TAG, "1"), (WAN_TAG, "::1")],
        );
        let segment = ("consul-network-segment", "");
        let v4 = [("lan", "192.0.2.7"), ("lan_ipv4", "192.0.2.7")];
        let (meta, tagged) = node_fields(&server, None);
        assert_eq!(meta, pairs(&[version, segment]));
        assert_eq!(tagged, pairs(&[v4[0], v4[1], ("wan", "::1")]));
        // What somebody else entered stays.
        let node = Node {
            meta: pairs(&[("rack", "r1"), segment]),
            tagged_addresses: pairs(&[("own", "x"), ("wan_ipv4", "192.0.2.9"), v4[0]]),
            ..Node::default()
        };
        let (meta, tagged) = node_fields(&server, Some(&node));
        assert_eq!(meta, node.meta);
        assert_eq!(tagged, pairs(&[("own", "x"), v4[0], v4[1], ("wan", "::1")]));
        // No address: that of the LAN.
        server.tags.insert(WAN_TAG.into(), "x".into());
        let (_, tagged) = node_fields(&server, None);
        let wan = [("wan", "192.0.2.7"), ("wan_ipv4", "192.0.2.7")];
        assert_eq!(tagged, pairs(&[v4[0], v4[1], wan[0], wan[1]]));
    }

    // req: RFT-004, CAT-001
    #[test]
    fn the_agents_own_registration_survives_the_repair() {
        // The agent's sync goes in between the two writes of the repair; or, when the first one is
        // already in, before or behind the second.
        for (marked, agent_first) in [(false, false), (true, true), (true, false)] {
            let c1 = client("c1", MemberStatus::Alive, 8);
            with_reconciler(vec![c1.clone()], async move |r, s| {
                let own = |who: &str| Some(IndexMap::from([("agent".to_owned(), who.to_owned())]));
                node_with_session(&s, "c1", &uuid_text(7)).await;
                let old = RegisterRequest {
                    node_meta: own("old"),
                    tagged_addresses: own("old"),
                    ..sync("c1", &uuid_text(7))
                };
                put(&s, &old).await;
                if marked {
                    r.mark_critical(&c1, &uuid_text(7)).await.unwrap();
                }
                let new = RegisterRequest {
                    node_meta: own("new"),
                    tagged_addresses: own("new"),
                    ..sync("c1", &uuid_text(8))
                };
                if agent_first {
                    tokio::join!(put(&s, &new), r.handle(&c1, false));
                } else {
                    tokio::join!(r.handle(&c1, false), put(&s, &new));
                }
                r.reconcile_all(true).await;
                assert_eq!(entry_of(&s, "c1"), Some(passing("c1", 8)));
                let node = s.reader().snapshot().node("c1").cloned().unwrap();
                let got = (node.meta.clone(), node.tagged_addresses.clone());
                assert_eq!(got, (own("new"), own("new")), "{marked}, {agent_first}");
            });
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_node_its_agent_took_over_is_not_marked_critical() {
        // Without `serfHealth` the state takes the agent's new ID at once, so there is nothing to
        // repair by the time the critical write has its turn.
        let c1 = client("c1", MemberStatus::Alive, 8);
        let logs = with_reconciler(vec![c1.clone()], async move |r, s| {
            put(&s, &sync("c1", &uuid_text(7))).await;
            let new = sync("c1", &uuid_text(8));
            tokio::join!(put(&s, &new), r.handle(&c1, false));
            assert_eq!(entry_of(&s, "c1"), Some(passing("c1", 8)));
            assert_eq!(registers(&r).len(), 1);
        });
        assert_eq!(count(&logs, "marking health critical"), 0);
    }

    // req: RFT-004
    #[test]
    fn a_member_that_fails_while_its_write_waits_stays_critical() {
        // A full reconcile judges by the list it read at first.
        let (alive, failed) = (MemberStatus::Alive, MemberStatus::Failed);
        with_reconciler(vec![], async move |_, s| {
            let c1 = client("c1", alive, 7);
            let check = Some(Box::new(serf_health(&c1, CRITICAL, FAILED_OUTPUT)));
            let node = sync("c1", &uuid_text(7));
            put(&s, &RegisterRequest { check, ..node }).await;
            let lan = Arc::new(Fake::from(vec![c1]));
            let r = Reconciler::new(s.clone(), lan.clone());
            let lane = s.0.lane.write().await;
            tokio::join!(r.reconcile_all(true), async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                *lan.0.lock().unwrap() = vec![client("c1", failed, 7)];
                drop(lane);
            });
            let critical = Some(("c1".into(), 7, CRITICAL.into()));
            assert_eq!(entry_of(&s, "c1"), critical);
            assert_eq!(registers(&r), []);
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_member_back_while_its_write_waits_keeps_its_node() {
        let (alive, failed, left) = (
            MemberStatus::Alive,
            MemberStatus::Failed,
            MemberStatus::Left,
        );
        let back = || vec![client("n1", alive, 7)];
        // The event and the pool, then the pool once the write has its turn.
        for (what, event, before, after) in [
            (
                "failed",
                Some((client("n1", failed, 7), false)),
                vec![client("n1", failed, 7)],
                back(),
            ),
            (
                "left",
                Some((client("n1", left, 7), false)),
                vec![client("n1", left, 7)],
                back(),
            ),
            (
                "reaped",
                Some((client("n1", failed, 7), true)),
                vec![],
                back(),
            ),
            // A full reconcile that finds no member of the name.
            ("gone", None, vec![], back()),
            // The new member has the name in another spelling, and the old one is back.
            (
                "repaired",
                Some((client("N1", alive, 8), false)),
                vec![client("N1", alive, 8), client("n1", failed, 7)],
                vec![client("N1", alive, 8), client("n1", alive, 7)],
            ),
        ] {
            let logs = with_reconciler(vec![], async move |_, s| {
                node_with_session(&s, "n1", &uuid_text(7)).await;
                let lan = Arc::new(Fake::from(before));
                let r = Reconciler::new(s.clone(), lan.clone());
                let lane = s.0.lane.write().await;
                tokio::join!(
                    async {
                        match event {
                            Some((m, reaped)) => r.handle(&m, reaped).await,
                            None => r.reconcile_all(true).await,
                        }
                    },
                    async {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        *lan.0.lock().unwrap() = after;
                        drop(lane);
                    }
                );
                assert_eq!(entry_of(&s, "n1"), Some(passing("n1", 7)), "{what}");
                assert_eq!(holder(&s, "n1"), "n1-session", "{what}");
            });
            let written = count(&logs, "marking health critical")
                + count(&logs, "deregistering member")
                + count(&logs, REPLACED);
            assert_eq!(written, 0, "{what}");
        }
    }

    // req: RFT-004
    #[test]
    fn a_live_member_with_the_catalogs_id_can_be_marked_critical() {
        // As for a server of another Raft group.
        let c1 = client("c1", MemberStatus::Alive, 7);
        with_reconciler(vec![c1.clone()], async move |r, s| {
            node_with_session(&s, "c1", &uuid_text(7)).await;
            r.mark_critical(&c1, &uuid_text(7)).await.unwrap();
            let critical = Some(("c1".into(), 7, CRITICAL.into()));
            assert_eq!(entry_of(&s, "c1"), critical);
        });
    }

    // req: RFT-004
    #[test]
    fn a_full_reconcile_copies_the_members_once() {
        with_reconciler(vec![], async move |_, s| {
            let new = |n: u128| client(&format!("c{n}"), MemberStatus::Alive, n);
            let lan = Arc::new(Fake::from((10..60).map(new).collect::<Vec<_>>()));
            let r = Reconciler::new(s.clone(), lan.clone());
            for written in [50, 50] {
                lan.1.store(0, Ordering::SeqCst);
                r.reconcile_all(true).await;
                assert_eq!(registers(&r).len(), written);
                assert_eq!(lan.1.load(Ordering::SeqCst), 1);
            }
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_late_join_changes_nothing() {
        // Events queue while a full reconcile has read the pool and written what it shows.
        let (alive, failed) = (MemberStatus::Alive, MemberStatus::Failed);
        for (members, late) in [
            // Renamed since: the write would take the live node's entry away.
            (
                vec![client("n1", failed, 7), client("n2", alive, 7)],
                client("n1", alive, 7),
            ),
            // The same when that one failed too.
            (
                vec![client("n1", MemberStatus::Left, 7), client("n2", failed, 7)],
                client("n1", alive, 7),
            ),
            // Rebuilt since.
            (vec![client("n2", alive, 7)], client("n2", alive, 8)),
        ] {
            let logs = with_reconciler(members, async move |r, s| {
                node_with_session(&s, "n2", &uuid_text(7)).await;
                r.handle(&late, false).await;
                assert_eq!(entry_of(&s, "n2"), Some(passing("n2", 7)));
                assert_eq!(s.reader().snapshot().nodes().count(), 1);
                assert_eq!(registers(&r), []);
            });
            assert_eq!((count(&logs, SHARED), count(&logs, REFUSED)), (0, 0));
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn an_id_that_moved_to_another_live_member_settles() {
        // ruling: M4d-Q92: the ID's member lives under another name, so the entry is stale.
        for (catalog, members) in [
            // `n1`'s data directory runs under `n2`, and a new agent under `n1`; then the same
            // with the reconciler meeting them the other way round.
            (vec![("n1", 7)], [("n1", 8), ("n2", 7)]),
            (vec![("n2", 7)], [("n1", 7), ("n2", 8)]),
            // Two agents swapped their names.
            (vec![("n1", 7), ("n2", 8)], [("n1", 8), ("n2", 7)]),
        ] {
            let pool = members.map(|(name, id)| client(name, MemberStatus::Alive, id));
            let logs = with_reconciler(pool.to_vec(), async move |r, s| {
                for (name, id) in catalog {
                    node_with_session(&s, name, &uuid_text(id)).await;
                }
                r.reconcile_all(true).await;
                let written = registers(&r).len();
                for _ in 0..5 {
                    for (name, id) in members {
                        assert_eq!(entry_of(&s, name), Some(passing(name, id)));
                    }
                    r.reconcile_all(true).await;
                }
                assert_eq!(registers(&r).len(), written);
            });
            assert_eq!((count(&logs, REFUSED), count(&logs, SHARED)), (0, 0));
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_member_renamed_onto_a_dead_nodes_name_is_registered() {
        let (alive, failed) = (MemberStatus::Alive, MemberStatus::Failed);
        let members = vec![client("n1", alive, 8), client("n3", failed, 8)];
        with_reconciler(members, async move |r, s| {
            node_with_session(&s, "n1", &uuid_text(7)).await;
            node_with_session(&s, "n3", &uuid_text(8)).await;
            for _ in 0..5 {
                r.reconcile_all(true).await;
                assert_eq!(entry_of(&s, "n1"), Some(passing("n1", 8)));
                assert_eq!(entry_of(&s, "n3"), None);
            }
            assert_eq!(registers(&r).len(), 2);
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_rebuilt_member_that_flaps_writes_once_per_change() {
        with_reconciler(vec![], async move |_, s| {
            node_with_session(&s, "c1", &uuid_text(7)).await;
            let lan = Arc::new(Fake::from(vec![]));
            let r = Reconciler::new(s.clone(), lan.clone());
            let (alive, failed) = (MemberStatus::Alive, MemberStatus::Failed);
            // Two writes for the repair, then one per change.
            for (status, writes) in [(alive, 2), (failed, 3), (alive, 4), (failed, 5)] {
                *lan.0.lock().unwrap() = vec![client("c1", status, 8)];
                for _ in 0..3 {
                    r.reconcile_all(true).await;
                    // The old member's failure comes late.
                    if status == alive {
                        r.handle(&client("c1", failed, 7), false).await;
                    }
                }
                let health = if status == alive { PASSING } else { CRITICAL };
                assert_eq!(entry_of(&s, "c1"), Some(("c1".into(), 8, health.into())));
                assert_eq!(registers(&r).len(), writes);
            }
            // At another address too, a critical check is not written again.
            let mut moved = client("c1", failed, 8);
            moved.addr = SocketAddr::from(([192, 0, 2, 9], 8301));
            r.handle(&moved, false).await;
            assert_eq!(registers(&r).len(), 5);
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_leave_under_the_leaders_name_in_another_case_keeps_the_leaders_node() {
        with_reconciler(vec![], async move |r, s| {
            // `S1`, a server of its own, held the node before the leader `s1` registered.
            let gone = |status| {
                let mut m = unsu("S1", status, 7);
                m.tags.insert("id".into(), uuid_text(7));
                m
            };
            r.handle(&gone(MemberStatus::Alive), false).await;
            assert!(addr_of(&s, 7).is_some());
            r.handle(&gone(MemberStatus::Left), false).await;
            assert_eq!(entry_of(&s, "s1"), Some(passing("S1", 7)));
            // Its Raft entry goes all the same.
            assert_eq!(addr_of(&s, 7), None);
        });
    }

    // req: RFT-004, ARC-6
    #[test]
    fn names_from_catalog_writes_are_logged_escaped() {
        let logs = with_reconciler(vec![], async move |r, s| {
            node_with_session(&s, "a\nforged", &uuid_text(7)).await;
            r.reconcile_all(true).await;
            assert_eq!(s.reader().snapshot().nodes().count(), 0);
            let go = member("g\nforged", MemberStatus::Alive, &[("role", "consul")]);
            r.handle(&go, false).await;
        });
        assert_eq!(count(&logs, r"a\nforged"), 1);
        assert_eq!(count(&logs, r"g\nforged"), 1);
        let raw = |l: &&String| l.contains("forged") && l.contains('\n');
        assert_eq!(logs.lines().iter().filter(raw).count(), 0);
    }

    // req: RFT-004
    #[test]
    fn a_second_bootstrap_server_is_logged_once() {
        let mut b1 = unsu("b1", MemberStatus::Alive, 8);
        b1.tags.insert("bootstrap".into(), "1".into());
        let mut b2 = unsu("b2", MemberStatus::Alive, 9);
        b2.tags.insert("bootstrap".into(), "1".into());
        let logs = with_reconciler(vec![b1], async move |r, _| {
            for _ in 0..2 {
                r.handle(&b2, false).await;
            }
        });
        assert_eq!(count(&logs, "Two nodes are in bootstrap mode"), 1);
    }

    // req: RFT-004
    #[test]
    fn warnings_are_once_per_member_and_reason() {
        with_reconciler(vec![], async move |r, _| {
            let m = member("c1", MemberStatus::Alive, &[]);
            let mut n = 0;
            for reason in ["a", "a", "b", "b"] {
                r.warn_once(&m, ADD, reason, || n += 1);
            }
            assert_eq!(n, 2);
        });
    }

    /// Unsu server `name` with node ID `id` at `192.0.2.<ip>`, whose `unsu_group` tag is `tag`.
    fn grouped(name: &str, id: u128, ip: u8, tag: Option<&str>) -> MemberView {
        let mut m = unsu(name, MemberStatus::Alive, ip);
        m.tags
            .insert("id".into(), uuid::Uuid::from_u128(id).to_string());
        m.tags
            .extend(tag.map(|t| (GROUP_TAG.to_owned(), t.to_owned())));
        m
    }

    // req: RFT-004
    #[test]
    fn malformed_group_tag_is_not_a_server() {
        // ruling: M4d-Q97.
        let bad = [
            "",
            "nope",
            &"0".repeat(31),
            &"0".repeat(33),
            &"A1".repeat(16),
        ]
        .map(|t| {
            grouped(
                &format!("m{}", t.len()),
                0x100 + t.len() as u128,
                9,
                Some(t),
            )
        });
        let group = |tag: Option<&str>| match server_member(&grouped("x", 7, 7, tag), "dc1") {
            Some(ServerMember::Unsu { group, .. }) => group,
            other => panic!("{other:?}"),
        };
        assert_eq!(group(None), GroupTag::Absent);
        assert_eq!(group(Some(&"0".repeat(32))), GroupTag::Unset);
        assert_eq!(group(Some(&"72".repeat(16))), GroupTag::Id(THEIRS));
        let logs = with_reconciler(bad.to_vec(), async move |r, s| {
            r.reconcile_all(true).await;
            r.reconcile_all(true).await;
            let snap = s.reader().snapshot();
            for m in &bad {
                assert!(
                    matches!(server_member(m, "dc1"), Some(ServerMember::Malformed(_))),
                    "{m:?}"
                );
                assert!(snap.node(&m.name).is_some(), "{}", m.name);
                assert_eq!(snap.node_services(&m.name).count(), 0, "{}", m.name);
                let id = uuid::Uuid::parse_str(&m.tags["id"]).unwrap().as_u128();
                assert_eq!(addr_of(&s, id), None);
            }
        });
        let lines = logs.lines();
        let warned = |l: &&String| l.contains("do not parse") && l.contains(GROUP_TAG);
        assert_eq!(lines.iter().filter(warned).count(), 5, "{lines:?}");
    }

    // req: RFT-004
    #[test]
    fn a_server_of_another_group_is_not_added() {
        // ruling: M4d-Q97.
        let theirs = "72".repeat(16);
        let mut x = grouped("x", 0x101, 11, Some(&theirs));
        // A founder that still has the setting, beside another: the group is asked first.
        x.tags.insert("bootstrap".into(), "1".into());
        let mut b = grouped("b", 0x102, 12, None);
        b.tags.insert("bootstrap".into(), "1".into());
        // Rebuilt with its old node ID, at another address: a learner of this very group.
        let moved = grouped("moved", 7, 8, Some(&theirs));
        let logs = with_reconciler(vec![x, b, moved], async move |r, s| {
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            // This term saw it at its Raft address before.
            r.handle(&grouped("moved", 7, 7, None), false).await;
            let written = r.proposed.lock().unwrap().len();
            for _ in 0..2 {
                r.reconcile_all(true).await;
            }
            assert_eq!(addr_of(&s, 0x101), None);
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.7:8300"));
            // Nor is it registered.
            assert!(s.reader().snapshot().node("x").is_none());
            assert_eq!(r.proposed.lock().unwrap().len(), written);
            // One of this group is added.
            let own = group_hex(&s.group().unwrap());
            r.handle(&grouped("y", 0x103, 13, Some(&own)), false).await;
            assert!(addr_of(&s, 0x103).is_some());
        });
        let lines = logs.lines();
        let warned = |l: &&String| {
            l.contains("server belongs to another Raft group, not adding it") && l.contains(&theirs)
        };
        // Once each.
        assert_eq!(lines.iter().filter(warned).count(), 2, "{lines:?}");
        let twice = |l: &&String| l.contains("Two nodes are in bootstrap mode");
        assert_eq!(lines.iter().filter(twice).count(), 1, "{lines:?}");
    }

    /// Longer than a tag has to last to count.
    const LASTS: Duration = LOOK_AGAIN;

    /// The [`Fake`] pool `members`, and a reconciler over it.
    fn over(s: &Server, members: Vec<MemberView>) -> (Arc<Fake>, Reconciler) {
        let lan = Arc::new(Fake::from(members));
        (lan.clone(), Reconciler::new(s.clone(), lan))
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_server_of_another_group_turns_critical_once() {
        // ruling: M4d-Q97. Rebuilt under a new node ID, and under its old one.
        for id in [8, 7] {
            let logs = with_clock(1, vec![], async move |_, s, clock| {
                node_with_session(&s, "s2", &uuid_text(7)).await;
                let theirs = "72".repeat(16);
                let (_, r) = over(&s, vec![grouped("s2", id, 7, Some(&theirs))]);
                r.reconcile_all(true).await;
                // Its tag has to last.
                assert_eq!(entry_of(&s, "s2"), Some(passing("s2", 7)));
                assert_eq!(holder(&s, "s2"), "s2-session");
                clock.advance(LASTS);
                for _ in 0..5 {
                    r.reconcile_all(true).await;
                    clock.advance(RECONCILE_INTERVAL);
                }
                // The node stays that of the server that is gone.
                let critical = Some(("s2".into(), 7, CRITICAL.into()));
                assert_eq!(entry_of(&s, "s2"), critical);
                assert_eq!(holder(&s, "s2"), "");
                assert_eq!(registers(&r).len(), 1, "node ID {id}");
            });
            assert_eq!(count(&logs, REFUSED), 0);
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_tag_that_does_not_last_marks_nothing_critical() {
        // ruling: M4d-Q97: a forged tag is refuted, a stale one is replaced.
        with_clock(1, vec![], async move |_, s, clock| {
            node_with_session(&s, "s2", &uuid_text(7)).await;
            let own = group_hex(&s.group().unwrap());
            let (theirs, second) = ("72".repeat(16), Duration::from_secs(1));
            let shows = |tag: &str| vec![grouped("s2", 7, 7, Some(tag))];
            let (lan, r) = over(&s, vec![]);
            for _ in 0..3 {
                *lan.0.lock().unwrap() = shows(&theirs);
                for _ in 0..4 {
                    r.reconcile_all(true).await;
                    clock.advance(second);
                }
                *lan.0.lock().unwrap() = shows(&own);
                // The health loop looks too.
                s.groups(&lan.members());
                clock.advance(LASTS);
            }
            assert_eq!(holder(&s, "s2"), "s2-session");
            // Nor does an event from before that waits for its turn behind another write.
            let old = grouped("s2", 7, 7, Some(&theirs));
            *lan.0.lock().unwrap() = vec![old.clone()];
            s.groups(&lan.members());
            clock.advance(LASTS);
            let lane = s.0.lane.write().await;
            tokio::join!(r.handle(&old, false), async {
                tokio::time::sleep(second).await;
                *lan.0.lock().unwrap() = shows(&own);
                drop(lane);
            });
            assert_eq!(entry_of(&s, "s2"), Some(passing("s2", 7)));
            assert_eq!(holder(&s, "s2"), "s2-session");
            assert!(!registers(&r).iter().flatten().any(|e| e.skip_node_update));
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_long_reconcile_starts_no_time_again() {
        // ruling: M4d-Q97: `s2` is rebuilt as a stray after the pass has read the members.
        with_clock(1, vec![], async move |_, s, clock| {
            let (own, theirs) = (group_hex(&s.group().unwrap()), "72".repeat(16));
            let shows = |tag: &str| {
                let client = |i| client(&format!("c{i}"), MemberStatus::Alive, i);
                vec![grouped("s2", 7, 7, Some(tag)), client(21), client(22)]
            };
            let (lan, r) = over(&s, shows(&own));
            let lane = s.0.lane.write().await;
            tokio::join!(r.reconcile_all(true), async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                *lan.0.lock().unwrap() = shows(&theirs);
                // The health loop looks.
                s.groups(&lan.members());
                clock.advance(LASTS);
                drop(lane);
            });
            assert!(s.reader().snapshot().node("c22").is_some());
            let now = lan.members();
            assert!(s.groups(&now).stranger(&now[0]));
        });
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_server_of_another_group_takes_no_node_from_one_of_this() {
        // ruling: M4d-Q92, Q97: `S2` and `s2` are two members and one node.
        for reversed in [false, true] {
            let logs = with_clock(1, vec![], async move |_, s, clock| {
                node_with_session(&s, "s2", &uuid_text(7)).await;
                let own = group_hex(&s.group().unwrap());
                let stranger = grouped("s2", 7, 7, Some(&"72".repeat(16)));
                let mut members = vec![stranger, grouped("S2", 8, 9, Some(&own))];
                if reversed {
                    members.reverse();
                }
                let (_, r) = over(&s, members);
                r.reconcile_all(true).await;
                // For a moment the stranger still holds the node, as another live member would.
                assert_eq!(entry_of(&s, "s2"), Some(passing("s2", 7)));
                clock.advance(LASTS);
                r.reconcile_all(true).await;
                r.reconcile_all(true).await;
                assert_eq!(entry_of(&s, "s2"), Some(passing("S2", 8)));
                let written = registers(&r).len();
                for _ in 0..5 {
                    clock.advance(RECONCILE_INTERVAL);
                    r.reconcile_all(true).await;
                }
                assert_eq!(entry_of(&s, "s2"), Some(passing("S2", 8)));
                assert_eq!(registers(&r).len(), written, "they take turns");
            });
            // In that moment, as in `two_live_members_never_fight_over_a_name`.
            assert_eq!(count(&logs, REFUSED), 1);
        }
    }

    // req: RFT-004, CAT-001
    #[test]
    fn a_server_of_another_group_keeps_no_node_id_from_one_of_this() {
        // ruling: M4d-Q97: server 7 was renamed, and a stray was rebuilt under its old name and ID.
        for reversed in [false, true] {
            with_clock(1, vec![], async move |_, s, clock| {
                node_with_session(&s, "old", &uuid_text(7)).await;
                let own = group_hex(&s.group().unwrap());
                let stray = grouped("old", 7, 7, Some(&"72".repeat(16)));
                let mut members = vec![stray, grouped("s2", 7, 9, Some(&own))];
                if reversed {
                    members.reverse();
                }
                let (_, r) = over(&s, members);
                r.reconcile_all(true).await;
                clock.advance(LASTS);
                r.reconcile_all(true).await;
                let written = registers(&r).len();
                for _ in 0..5 {
                    clock.advance(RECONCILE_INTERVAL);
                    r.reconcile_all(true).await;
                }
                assert_eq!(entry_of(&s, "s2"), Some(passing("s2", 7)));
                assert_eq!(entry_of(&s, "old"), None);
                assert_eq!(registers(&r).len(), written, "they take turns");
            });
        }
    }

    // req: RFT-004, RFT-005
    #[test]
    fn a_server_of_another_group_that_leaves_takes_no_voter_along() {
        // ruling: M4d-Q97: rebuilt under a voter's node ID, at its address. The entry is cleanup's,
        // which asks for a quorum.
        for reaped in [false, true] {
            with_servers(3, vec![], async move |_, s| {
                let local = s.metrics().borrow().id;
                let nodes = s.view().nodes;
                let voter = nodes.into_iter().find(|n| n.id != local).unwrap();
                let mut m = grouped("v", voter.id, 0, None);
                m.addr = voter.addr.parse().unwrap();
                let (lan, r) = over(&s, vec![m.clone()]);
                r.handle(&m, false).await;
                m.tags.insert(GROUP_TAG.into(), "72".repeat(16));
                m.status = MemberStatus::Left;
                *lan.0.lock().unwrap() = vec![m.clone()];
                r.handle(&m, reaped).await;
                assert!(is_voter(&s, voter.id));
                // Its node goes, as that of any member that leaves.
                assert!(s.reader().snapshot().node("v").is_none());
            });
        }
    }

    const UNSET_TEXT: &str = "server is in a Raft group without an ID, not adding it: remove its \
                              data directory to let it join";

    /// Runs `test` over the leader of three servers that know no group ID, and whose logs do not
    /// prove that they never had one.
    fn unnamed(
        members: Vec<MemberView>,
        test: impl AsyncFnOnce(Reconciler, Server) + 'static,
    ) -> capture::Logs {
        let mut sim = sim(60);
        let opts = Opts {
            ip_addrs: true,
            hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 3, &opts);
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            c.purge(&c.all()).await?;
            let s = c.server(l).unwrap();
            assert_eq!((s.group(), s.group_open()), (None, false));
            test(Reconciler::new(s.clone(), Arc::new(Fake::from(members))), s).await;
            Ok(())
        });
        let logs = capture::Logs::default();
        tracing::subscriber::with_default(logs.clone(), || sim.run()).unwrap();
        logs
    }

    // req: RFT-004
    #[test]
    fn an_unset_group_is_never_added_from_outside() {
        // ruling: M4d-Q97: whatever the leader knows.
        let zeros = "0".repeat(32);
        let outside = grouped("x", 0x101, 11, Some(&zeros));
        let test = async |r: Reconciler, s: Server| {
            r.reconcile_all(true).await;
            r.reconcile_all(true).await;
            assert_eq!(addr_of(&s, 0x101), None);
            assert!(s.reader().snapshot().node("x").is_none());
            // A member of this group is one like any other.
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            let zeros = "0".repeat(32);
            r.handle(&grouped("y", 7, 7, Some(&zeros)), false).await;
            r.handle(&grouped("y", 7, 8, Some(&zeros)), false).await;
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.8:8300"));
        };
        for logs in [
            with_reconciler(vec![outside.clone()], test),
            unnamed(vec![outside.clone()], test),
        ] {
            let lines = logs.lines();
            let warned = |l: &&String| l.contains(UNSET_TEXT);
            assert_eq!(lines.iter().filter(warned).count(), 1, "{lines:?}");
        }
    }

    // req: RFT-004
    #[test]
    fn grouped_servers_are_withheld_while_the_leader_has_no_id() {
        // ruling: M4d-Q97.
        let theirs = "72".repeat(16);
        let members = vec![
            grouped("x", 0x101, 11, Some(&theirs)),
            grouped("joins", 0x102, 12, None),
        ];
        let logs = unnamed(members, async move |r, s| {
            r.reconcile_all(true).await;
            assert_eq!(addr_of(&s, 0x101), None);
            // One without a tag is joining.
            assert!(addr_of(&s, 0x102).is_some());
            // A member keeps its place in the catalog; its address waits for the ID.
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await.unwrap();
            let y = |ip, tag| grouped("y", 7, ip, tag);
            r.handle(&y(7, None), false).await;
            r.handle(&y(8, Some(&theirs)), false).await;
            assert_eq!(addr_of(&s, 7).as_deref(), Some("192.0.2.7:8300"));
            let snap = s.reader().snapshot();
            assert_eq!(snap.node("y").unwrap().address, "192.0.2.8");
            // Once the leader has the ID, one of its own group is added.
            s.propose_group(THEIRS).await.unwrap();
            r.reconcile_all(true).await;
            assert!(addr_of(&s, 0x101).is_some());
        });
        let lines = logs.lines();
        assert!(!lines.iter().any(|l| l.contains("not adding")), "{lines:?}");
    }

    // req: RFT-004
    #[test]
    fn no_server_is_added_until_the_entry_is_applied() {
        // ruling: M4d-Q95: a founder knows its ID, but a server that took it from a connection
        // would hold one that the log never names.
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            assert!(s.group().is_some());
            let joiner = grouped("joins", 0x102, 12, None);
            let lan = Arc::new(Fake::from(vec![joiner]));
            let clock: Arc<dyn Clock> = Arc::new(SimClock::new(0));
            let (stop, state) = (CancellationToken::new(), Arc::new(LeaderState::default()));
            let (_events, rx) = broadcast::channel(8);
            // The first proposal ends at `propose_timeout`, 7 s, for want of the lane.
            let lane = s.0.lane.write().await;
            let naming = crate::group::run_naming(
                s.clone(),
                Arc::clone(&lan) as _,
                Arc::clone(&clock),
                stop.clone(),
            );
            let r = Reconciler::new(s.clone(), lan);
            let running = [
                tokio::spawn(naming),
                tokio::spawn(r.run(stop.clone(), rx, clock, Arc::clone(&state))),
            ];
            tokio::time::sleep(Duration::from_millis(7500)).await;
            assert!(s.group_open());
            assert_eq!(addr_of(&s, 0x102), None);
            // The write of the catalog has failed too, so the first full reconcile is over.
            wait_until("the first pass", || {
                state.reconciles.load(Ordering::SeqCst) == 1
            })
            .await?;
            assert_eq!(addr_of(&s, 0x102), None);
            drop(lane);
            // At once, and not at the next full reconcile.
            within(Duration::from_secs(2), "the server is added", || {
                addr_of(&s, 0x102).is_some()
            })
            .await?;
            assert!(!s.group_open());
            stop.cancel();
            for r in running {
                r.await?;
            }
            assert_eq!(state.reconciles.load(Ordering::SeqCst), 2);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004, SNAP-001
    #[test]
    fn a_new_leader_reaps_nothing_for_an_interval() {
        // ruling: M8-Q15, M8-Q26
        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            s.propose_group(s.group().unwrap_or(OURS)).await?;
            // Without another member nothing would be reaped.
            let id = uuid::Uuid::from_u128(8).to_string();
            let other = member("other", MemberStatus::Alive, &[("id", &id)]);
            let r = Reconciler::new(s.clone(), Arc::new(Fake::from(vec![other])));
            let there = {
                let s = s.clone();
                move || s.reader().snapshot().node("old").is_some()
            };
            r.handle(&member("old", MemberStatus::Alive, &[]), false)
                .await;
            assert!(there());
            let clock: Arc<dyn Clock> = Arc::new(SimClock::new(0));
            let (stop, state) = (CancellationToken::new(), Arc::new(LeaderState::default()));
            let passes = || state.reconciles.load(Ordering::SeqCst);
            let (_events, rx) = broadcast::channel(8);
            let running = tokio::spawn(r.run(stop.clone(), rx, clock, Arc::clone(&state)));
            tokio::time::sleep(Duration::from_secs(40)).await;
            // The living members are looked at at once.
            assert_eq!((passes(), there()), (1, true));
            s.0.reconcile_kick.notify_one();
            // It does not put off the one that reaps, 60 s after the start.
            tokio::time::sleep(Duration::from_secs(19)).await;
            assert_eq!((passes(), there()), (2, true));
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!((passes(), there()), (3, false));
            stop.cancel();
            running.await?;
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004, SNAP-001
    #[test]
    fn a_reconcile_that_a_restore_overtakes_reaps_nothing() {
        // ruling: M8-Q15
        with_reconciler(vec![], async move |r, s| {
            let archive = crate::support::archive_with(5, &[("k".into(), vec![b'x'])]);
            s.restore(archive).await.unwrap();
            r.handle(&member("old", MemberStatus::Alive, &[]), false)
                .await;
            r.reconcile_all(true).await;
            assert!(s.reader().snapshot().node("old").is_some());
            // The one of the establishment after the restore does.
            let (_, next) = over(&s, vec![]);
            next.reconcile_all(true).await;
            assert!(s.reader().snapshot().node("old").is_none());
        });
    }
}
