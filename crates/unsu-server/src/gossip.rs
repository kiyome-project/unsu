//! A server's LAN and WAN gossip pools (`gossip.md` §2 to §9; `config.md` §9.5, §9.6): the Serf
//! tags, the timings, the keyring files and the merge checks, and [`Membership`], which runs both
//! pools and fans the LAN events out to subscribers (ruling M4d-Q15).

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::io::{self, Write as _};
use std::net::{IpAddr, SocketAddr};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_core::Env;
use kiyome_gossip::{
    EventStream, Framing, KeyError, Keyring, KeyringFileError, KeyringHandle, MemberStatus,
    MemberlistConfig, MergeCheck, Pool, PoolConfig, SecretKey, SerfConfig, SerfEvent, SerfMember,
    SerfTimings, Timings, Transport, Vsn, read_keyring_file,
};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;
use unsu_config::{Config, Secret};
use zeroize::Zeroizing;

use crate::server::{StartError, private_dir};

/// The Serf tag that carries the unsu version on every unsu server (ruling M4d-Q10).
pub const UNSU_TAG: &str = "unsu"; // ruling: M4d-Q10
/// The capacity of the event fan-out (ruling M4d-Q15).
pub const EVENT_BUFFER: usize = 256; // ruling: M4d-Q15

/// `Vsn` of every Consul 2.1.1 member: memberlist 1, 5, 2 and Serf 2, 5, 4.
const VSN: Vsn = Vsn([1, 5, 2, 2, 5, 4]); // gossip.md §3, §8.1 (obs)
/// The version part of the `build` tag.
const BUILD_VERSION: &str = "2.1.1"; // gossip.md §4 `build`; ruling: M4d-Q11
/// The revision part of the `build` tag without `UNSU_REVISION`.
const NO_REVISION: &str = "00000000"; // ruling: M4d-Q11
/// The `role` of a server.
const SERVER_ROLE: &str = "consul"; // gossip.md §4 `role`
/// Failed members are kept this long unless `reconnect_timeout` says otherwise.
const RECONNECT_TIMEOUT: Duration = Duration::from_hours(72); // gossip.md §9.2 (c1.16)

const S: Duration = Duration::from_secs(1);
const MS: Duration = Duration::from_millis(1);

/// The tags of a server's LAN pool, or with `wan` its WAN pool (`gossip.md` §4, server
/// columns), with [`UNSU_TAG`] (ruling M4d-Q10).
#[must_use]
pub fn server_tags(cfg: &Config, node_id: uuid::Uuid, wan: bool) -> BTreeMap<String, String> {
    let rev = option_env!("UNSU_REVISION").and_then(|r| r.get(..8));
    let mut t: BTreeMap<String, String> = [
        ("role", SERVER_ROLE.to_owned()),       // §4 role
        ("dc", cfg.datacenter.clone()),         // §4 dc
        ("segment", String::new()),             // §4 segment: empty in CE
        ("id", node_id.to_string()),            // §4 id
        ("vsn", "2".to_owned()),                // §4 vsn
        ("vsn_min", "2".to_owned()),            // §4 vsn_min
        ("vsn_max", "3".to_owned()),            // §4 vsn_max
        ("raft_vsn", "3".to_owned()),           // §4 raft_vsn
        ("port", cfg.ports.server.to_string()), // §4 port
        ("acls", "0".to_owned()),               // §4 acls: ACLs off (M4-Q11)
        ("ft_fs", "1".to_owned()),              // §4 ft_fs
        ("ft_si", "1".to_owned()),              // §4 ft_si
        // §4 build; ruling: M4d-Q11
        (
            "build",
            format!("{BUILD_VERSION}:{}", rev.unwrap_or(NO_REVISION)),
        ),
        (UNSU_TAG, env!("CARGO_PKG_VERSION").to_owned()), // ruling: M4d-Q10
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    let mut set = |k: &str, v: String| t.insert(k.to_owned(), v);
    if cfg.ports.grpc_tls > 0 {
        set("grpc_tls_port", cfg.ports.grpc_tls.to_string()); // §4 grpc_tls_port, if port > 0
    }
    if cfg.ports.grpc > 0 {
        set("grpc_port", cfg.ports.grpc.to_string()); // §4 grpc_port, if port > 0
    }
    if !wan && cfg.ports.serf_wan > 0 {
        set("wan_join_port", cfg.ports.serf_wan.to_string()); // §4 wan_join_port, LAN only
    }
    // ruling: M4d-Q25
    if cfg.bootstrap_expect >= 2 {
        set("expect", cfg.bootstrap_expect.to_string()); // §4 expect
    }
    if cfg.bootstrap || cfg.bootstrap_expect == 1 {
        set("bootstrap", "1".to_owned()); // §4 bootstrap
    }
    let rpc = &cfg.tls.internal_rpc;
    if rpc.ca_file.is_some() || rpc.ca_path.is_some() {
        set("use_tls", "1".to_owned()); // §4 use_tls: internal RPC CA configured
    }
    t
}

/// The LAN memberlist timings (`gossip.md` §9.1); with `dev`, those of `config.md` §9.5.
#[must_use]
pub fn lan_timings(dev: bool) -> Timings {
    dev_timings(
        dev,
        Timings {
            gossip_interval: 200 * MS,  // §9.1 Gossip interval, LAN (obs)
            gossip_nodes: 3,            // §9.1 Gossip nodes per tick (obs)
            probe_interval: S,          // §9.1 Probe interval, LAN (obs)
            probe_timeout: 500 * MS,    // §9.1 Probe timeout, LAN (obs)
            indirect_checks: 3,         // §9.1 Indirect probe peers (lib)
            retransmit_mult: 4,         // §9.1 Retransmit multiplier (obs)
            suspicion_mult: 4,          // §9.1 Suspicion multiplier, LAN (obs)
            suspicion_max_mult: 6,      // §9.1 Suspicion maximum multiplier (lib)
            awareness_max_mult: 8,      // §9.1 Awareness maximum multiplier (lib)
            tcp_timeout: 10 * S,        // §9.1 TCP stream timeout, LAN
            push_pull_interval: 30 * S, // §9.1 Push/pull interval, LAN (obs)
            gossip_to_the_dead: 30 * S, // §9.1 Gossip-to-the-dead window, LAN (lib)
            dead_node_reclaim: 30 * S,  // §9.1 Dead node reclaim time (c1.16)
            tcp_fallback_ping: true,    // §9.1 TCP fallback ping (lib)
            handoff_queue_depth: 1024,  // §9.1 Hand-off queue depth (lib)
        },
    )
}

/// The WAN memberlist timings (`gossip.md` §9.1); with `dev`, those of `config.md` §9.5.
#[must_use]
pub fn wan_timings(dev: bool) -> Timings {
    dev_timings(
        dev,
        Timings {
            gossip_interval: 500 * MS,  // §9.1 Gossip interval, WAN (obs)
            gossip_nodes: 3,            // §9.1 Gossip nodes per tick (obs)
            probe_interval: 5 * S,      // §9.1 Probe interval, WAN (obs)
            probe_timeout: 3 * S,       // §9.1 Probe timeout, WAN (obs)
            indirect_checks: 3,         // §9.1 Indirect probe peers (lib)
            retransmit_mult: 4,         // §9.1 Retransmit multiplier (obs)
            suspicion_mult: 6,          // §9.1 Suspicion multiplier, WAN (obs)
            suspicion_max_mult: 6,      // §9.1 Suspicion maximum multiplier (lib)
            awareness_max_mult: 8,      // §9.1 Awareness maximum multiplier (lib)
            tcp_timeout: 30 * S,        // §9.1 TCP stream timeout, WAN
            push_pull_interval: 60 * S, // §9.1 Push/pull interval, WAN (obs)
            gossip_to_the_dead: 60 * S, // §9.1 Gossip-to-the-dead window, WAN
            dead_node_reclaim: 30 * S,  // §9.1 Dead node reclaim time (c1.16)
            tcp_fallback_ping: true,    // §9.1 TCP fallback ping (lib)
            handoff_queue_depth: 1024,  // §9.1 Hand-off queue depth (lib)
        },
    )
}

/// `t`, or with `dev` its `-dev` gossip settings, the same for both pools (`config.md` §9.5).
fn dev_timings(dev: bool, t: Timings) -> Timings {
    if !dev {
        return t;
    }
    Timings {
        gossip_interval: 100 * MS, // config.md §9.5 Gossip{LAN,WAN}GossipInterval
        probe_interval: 100 * MS,  // config.md §9.5 ...ProbeInterval
        probe_timeout: 100 * MS,   // config.md §9.5 ...ProbeTimeout
        suspicion_mult: 3,         // config.md §9.5 ...SuspicionMult
        ..t
    }
}

/// The Serf timings (`gossip.md` §9.2), failed members kept for `reconnect`.
#[must_use]
pub fn serf_timings(reconnect: Duration) -> SerfTimings {
    SerfTimings {
        broadcast_timeout: 5 * S,          // §9.2 Broadcast timeout (lib)
        leave_propagate_delay: 3 * S,      // §9.2 Leave propagate delay (c1.16)
        reap_interval: 15 * S,             // §9.2 Reap interval (lib)
        reconnect_interval: 30 * S,        // §9.2 Reconnect interval (obs)
        reconnect_timeout: reconnect,      // §9.2 Reconnect timeout
        tombstone_timeout: 24 * 3600 * S,  // §9.2 Tombstone timeout (lib)
        recent_intent_timeout: 5 * 60 * S, // §9.2 Recent intent timeout (lib)
        queue_check_interval: 30 * S,      // §9.2 Queue check interval (lib)
        query_timeout_mult: 16,            // §9.2 Query timeout multiplier (lib)
    }
}

/// Node ID to node name of the LAN members that have not left, kept by the LAN merge check
/// and [`Membership`]'s event pump (ruling M4d-Q33).
type Ids = Arc<Mutex<BTreeMap<String, String>>>;

/// The two pools' configs, from [`gossip_options`]. `Debug` never shows a key (SEC-004).
pub struct GossipOptions {
    /// The LAN pool.
    pub lan: PoolConfig,
    /// The WAN pool; `None` when `ports.serf_wan` is disabled.
    pub wan: Option<PoolConfig>,
    /// `encrypt`, for the first keyring files (ruling M4d-Q32).
    encrypt: Option<Secret>,
    ids: Ids,
}

impl fmt::Debug for GossipOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GossipOptions")
            .field("lan", &self.lan)
            .field("wan", &self.wan)
            .field("encrypt", &self.encrypt.is_some())
            .finish_non_exhaustive()
    }
}

/// The pools of the server `node_id` that peers reach at `advertise` (WAN:
/// `advertise_addr_wan`, else `advertise`): names, ports, tags, timings, the keyring with the
/// verify flags, the snapshot and keyring files in `<data_dir>/serf` and the merge checks
/// (`gossip.md` §2 to §5, §9; rulings M4d-Q12 to Q14). It writes no file (ruling M4d-Q32).
///
/// # Errors
/// [`StartError::Keyring`] for an `encrypt` key that is not 16, 24 or 32 bytes (`config.md`
/// §9.8), [`StartError::Gossip`] for a gossip port that is not a port, or a config the pools
/// refuse.
pub fn gossip_options(
    cfg: &Config,
    node_id: uuid::Uuid,
    advertise: IpAddr,
) -> Result<GossipOptions, StartError> {
    let mut framing =
        Framing::new().with_verify(cfg.encrypt_verify_incoming, cfg.encrypt_verify_outgoing);
    if let Some(key) = &cfg.encrypt {
        let key = SecretKey::from_base64(key.expose()).map_err(bad_key)?;
        framing = framing.with_keyring(KeyringHandle::new(Keyring::new(Vec::new(), key)));
    }
    let ids: Ids = Arc::new(Mutex::new(BTreeMap::from([(
        node_id.to_string(),
        cfg.node_name.clone(),
    )])));
    let lan_check = lan_check(cfg.datacenter.clone(), Arc::clone(&ids));
    let lan = pool_config(
        cfg,
        Which::Lan,
        node_id,
        advertise,
        framing.clone(),
        lan_check,
    )?;
    let wan = if cfg.ports.serf_wan > 0 {
        let ip = cfg.advertise_addr_wan.unwrap_or(advertise);
        Some(pool_config(
            cfg,
            Which::Wan,
            node_id,
            ip,
            framing,
            wan_check(),
        )?)
    } else {
        None
    };
    Ok(GossipOptions {
        lan,
        wan,
        encrypt: cfg.encrypt.clone(),
        ids,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Which {
    Lan,
    Wan,
}

/// One pool's config (`gossip.md` §2, §3, §5; rulings M4d-Q12 to Q14).
fn pool_config(
    cfg: &Config,
    pool: Which,
    node_id: uuid::Uuid,
    ip: IpAddr,
    framing: Framing,
    check: MergeCheck,
) -> Result<PoolConfig, StartError> {
    let wan = pool == Which::Wan;
    let (name, key, port, timings, reconnect, stem) = if wan {
        let name = format!("{}.{}", cfg.node_name, cfg.datacenter); // gossip.md §2 node names
        let t = wan_timings(cfg.dev);
        (
            name,
            "serf_wan",
            cfg.ports.serf_wan,
            t,
            cfg.reconnect_timeout_wan,
            "remote",
        )
    } else {
        let t = lan_timings(cfg.dev);
        let name = cfg.node_name.clone();
        (
            name,
            "serf_lan",
            cfg.ports.serf_lan,
            t,
            cfg.reconnect_timeout,
            "local",
        )
    };
    let port = u16::try_from(port)
        .ok()
        .filter(|p| *p > 0)
        // unsu text
        .ok_or_else(|| StartError::Gossip(format!("ports.{key}: {port} is not a port")))?;
    let ml = MemberlistConfig::new(
        name,
        SocketAddr::new(ip, port),
        timings,
        framing,
        VSN,
        Vec::new(),
    )
    .map_err(gossip)?;
    let timings = serf_timings(reconnect.unwrap_or(RECONNECT_TIMEOUT));
    let mut serf = SerfConfig::new(server_tags(cfg, node_id, wan), timings).map_err(gossip)?;
    serf.name_conflict_resolution = false; // gossip.md §3: off for servers
    let mut p = PoolConfig::new(ml, serf);
    // gossip.md §5: `serf/{local,remote}.{snapshot,keyring}`; rulings M4d-Q12, Q13
    let dir = cfg.data_dir.as_ref().map(|d| d.join("serf"));
    p.snapshot_path = dir.as_ref().map(|d| d.join(format!("{stem}.snapshot")));
    if !cfg.disable_keyring_file {
        p.keyring_path = dir.map(|d| d.join(format!("{stem}.keyring")));
    }
    p.merge_check = Some(check);
    Ok(p)
}

fn gossip(e: impl fmt::Display) -> StartError {
    StartError::Gossip(e.to_string())
}

/// `config.md` §9.8's refusal of a key of another size.
fn bad_key(e: KeyError) -> StartError {
    match e {
        KeyError::Length(_) => {
            StartError::Keyring("Invalid key: key size must be 16, 24 or 32 bytes".to_owned()) // config.md §9.8
        }
        // unsu text; it holds no key material
        e => StartError::Keyring(format!("Invalid key: {e}")),
    }
}

/// The LAN merge check (`gossip.md` §2, §13.8; ruling M4d-Q33): refuses a member of another
/// datacenter, one with a network segment, and one whose node ID another name holds in `ids`.
/// It runs under the memberlist core lock, so it never calls into the pool.
fn lan_check(dc: String, ids: Ids) -> MergeCheck {
    Arc::new(move |members: &[SerfMember]| {
        let mut held = ids.lock().unwrap_or_else(PoisonError::into_inner);
        for m in members {
            let tag = |k: &str| m.tags.get(k).map_or("", String::as_str);
            let (name, theirs, id) = (&m.name, tag("dc"), tag("id"));
            // unsu text, for each rule
            if theirs != dc {
                return Err(format!(
                    "member {name} is in datacenter {theirs:?}, not {dc:?}"
                ));
            }
            if !tag("segment").is_empty() {
                return Err(format!(
                    "member {name} has network segment {:?}: segments are not supported",
                    tag("segment")
                ));
            }
            if let Some(other) = held.get(id).filter(|n| *n != name) {
                return Err(format!(
                    "member {name} has node ID {id}, which member {other} holds"
                ));
            }
        }
        // A single member is an `alive` (§13.8), so it is live. A join set may hold left
        // members, which the check cannot tell apart, so the event pump records those.
        if let [m] = members
            && let Some(id) = m.tags.get("id").filter(|id| !id.is_empty())
        {
            held.entry(id.clone()).or_insert_with(|| m.name.clone());
        }
        Ok(())
    })
}

/// The WAN merge check (`gossip.md` §2): every member is a server.
fn wan_check() -> MergeCheck {
    Arc::new(|members: &[SerfMember]| {
        match members
            .iter()
            .find(|m| m.tags.get("role").map(String::as_str) != Some(SERVER_ROLE))
        {
            Some(m) => Err(format!("Member '{}' is not a server", m.name)), // gossip.md §2
            None => Ok(()),
        }
    })
}

/// A Serf member as unsu reads it (ruling M4d-Q30).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberView {
    /// Node name.
    pub name: String,
    /// Gossip address and port.
    pub addr: SocketAddr,
    /// Serf tags (`gossip.md` §4).
    pub tags: BTreeMap<String, String>,
    /// Serf status.
    pub status: MemberStatus,
    /// The six version bytes.
    pub vsn: Vsn,
}

impl From<&SerfMember> for MemberView {
    fn from(m: &SerfMember) -> Self {
        Self {
            name: m.name.clone(),
            addr: m.addr,
            tags: m.tags.clone(),
            status: m.status,
            vsn: m.vsn,
        }
    }
}

/// A LAN Serf event (ruling M4d-Q15); Serf queries are not forwarded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GossipEvent {
    /// A member became alive.
    Join(MemberView),
    /// A member left gracefully.
    Leave(MemberView),
    /// A member failed.
    Failed(MemberView),
    /// A member's address, tags or version changed.
    Update(MemberView),
    /// A member was erased.
    Reap(MemberView),
    /// A user event (`gossip.md` §5).
    User {
        /// The Serf event name.
        name: String,
        /// The Serf payload.
        payload: Vec<u8>,
    },
}

impl GossipEvent {
    fn from_serf(e: SerfEvent) -> Option<Self> {
        Some(match e {
            SerfEvent::MemberJoin(m) => Self::Join((&m).into()),
            SerfEvent::MemberLeave(m) => Self::Leave((&m).into()),
            SerfEvent::MemberFailed(m) => Self::Failed((&m).into()),
            SerfEvent::MemberUpdate(m) => Self::Update((&m).into()),
            SerfEvent::MemberReap(m) => Self::Reap((&m).into()),
            SerfEvent::User(u) => Self::User {
                name: u.name,
                payload: u.payload,
            },
            _ => return None,
        })
    }
}

/// Keeps `ids` in step with the LAN events (ruling M4d-Q33): a joined or updated member holds
/// its node ID; one that left or was reaped holds none. A failed one keeps it.
fn track(ids: &Ids, e: &SerfEvent) {
    let mut held = ids.lock().unwrap_or_else(PoisonError::into_inner);
    match e {
        SerfEvent::MemberJoin(m) | SerfEvent::MemberUpdate(m) => {
            held.retain(|_, n| *n != m.name);
            if let Some(id) = m.tags.get("id").filter(|id| !id.is_empty()) {
                held.insert(id.clone(), m.name.clone());
            }
        }
        SerfEvent::MemberLeave(m) | SerfEvent::MemberReap(m) => held.retain(|_, n| *n != m.name),
        _ => {}
    }
}

/// The running LAN and WAN pools (rulings M4d-Q14, Q15, Q34).
pub struct Membership<T: Transport> {
    lan: Arc<Pool<T>>,
    wan: Option<Arc<Pool<T>>>,
    events: broadcast::Sender<GossipEvent>,
    drop_next: Arc<AtomicUsize>,
    tasks: TaskTracker,
    stop: CancellationToken,
}

impl<T: Transport> Membership<T> {
    /// Writes the first keyring files (ruling M4d-Q32), starts the LAN pool on `lan` and, with
    /// `opts.wan`, the WAN pool on `wan`, and pumps the LAN events into [`Membership::subscribe`]
    /// while keeping the LAN merge check's node IDs (ruling M4d-Q33). WAN events are dropped
    /// (ruling M4d-Q14). With a keyring file, its keys are the pool's, and a configured key
    /// missing from it is logged and not used (ruling M4d-Q12).
    ///
    /// # Errors
    /// [`StartError::Gossip`] for `wan` without `opts.wan` or the reverse, or a pool that does
    /// not start; [`StartError::Keyring`] for a keyring file that cannot be read or written;
    /// [`StartError::Io`] for a `serf` directory that cannot be made.
    pub async fn start(
        t: T,
        lan: (T::Udp, T::Listener),
        wan: Option<(T::Udp, T::Listener)>,
        opts: GossipOptions,
        env: Env,
        stop: CancellationToken,
    ) -> Result<Self, StartError> {
        let GossipOptions {
            lan: mut lan_cfg,
            wan: wan_cfg,
            encrypt,
            ids,
        } = opts;
        let wan = match (wan, wan_cfg) {
            (Some(sockets), Some(cfg)) => Some((sockets, cfg)),
            (None, None) => None,
            // unsu text
            _ => {
                return Err(StartError::Gossip(
                    "the WAN sockets and the WAN pool options go together".to_owned(),
                ));
            }
        };
        prepare(&mut lan_cfg, encrypt.as_ref(), "LAN")?;
        let mut wan = wan;
        if let Some((_, cfg)) = &mut wan {
            prepare(cfg, encrypt.as_ref(), "WAN")?;
        }
        let stop = stop.child_token();
        let (udp, listener) = lan;
        let (lan, lan_events) =
            Pool::start(t.clone(), udp, listener, lan_cfg, env.clone(), stop.clone())
                .await
                .map_err(gossip)?;
        let tasks = TaskTracker::new();
        let wan = match wan {
            Some(((udp, listener), cfg)) => {
                let (pool, events) = Pool::start(t, udp, listener, cfg, env, stop.clone())
                    .await
                    .map_err(gossip)?;
                tasks.spawn(drain(events, stop.clone()));
                Some(Arc::new(pool))
            }
            None => None,
        };
        let (events, _) = broadcast::channel(EVENT_BUFFER);
        let drop_next = Arc::new(AtomicUsize::new(0));
        tasks.spawn(pump(
            lan_events,
            events.clone(),
            ids,
            Arc::clone(&drop_next),
            stop.clone(),
        ));
        Ok(Self {
            lan: Arc::new(lan),
            wan,
            events,
            drop_next,
            tasks,
            stop,
        })
    }

    /// The LAN pool.
    #[must_use]
    pub fn lan(&self) -> &Arc<Pool<T>> {
        &self.lan
    }

    /// The WAN pool, when it runs.
    #[must_use]
    pub fn wan(&self) -> Option<&Arc<Pool<T>>> {
        self.wan.as_ref()
    }

    /// The LAN events from now on. A receiver that lags loses the oldest (ruling M4d-Q15).
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<GossipEvent> {
        self.events.subscribe()
    }

    /// Test hook: sends `ev` to the subscribers as the pump does.
    #[doc(hidden)]
    pub fn inject(&self, ev: GossipEvent) {
        // No subscriber: nothing to deliver.
        let _ = self.events.send(ev);
    }

    /// Test hook: the pump discards the next `n` LAN events, as a lagging subscriber would
    /// lose them.
    #[doc(hidden)]
    pub fn drop_next_events(&self, n: usize) {
        self.drop_next.fetch_add(n, Ordering::SeqCst);
    }

    /// Leaves both pools gracefully, at once (`gossip.md` §13.3). A failure is logged.
    pub async fn leave(&self) {
        let wan = async {
            if let Some(w) = &self.wan {
                leave(w, "WAN").await;
            }
        };
        tokio::join!(leave(&self.lan, "LAN"), wan);
    }

    /// Stops both pools and the pump. Call it after every other `Arc` of the pools is
    /// dropped; a pool still shared is only stopped, without waiting for it.
    pub async fn shutdown(self) {
        for (pool, name) in [(Some(self.lan), "LAN"), (self.wan, "WAN")] {
            match pool.map(Arc::try_unwrap) {
                Some(Ok(p)) => p.shutdown().await,
                // unsu text
                Some(Err(_)) => warn!(pool = name, "gossip pool still shared at shutdown"),
                None => {}
            }
        }
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}

async fn leave<T: Transport>(p: &Pool<T>, name: &str) {
    if let Err(e) = p.leave().await {
        // unsu text
        warn!(pool = name, error = %e, "gossip leave failed");
    }
}

/// Makes the `serf` directory and the first keyring file, then leaves the pool's keys to the
/// file (rulings M4d-Q12, Q32).
fn prepare(cfg: &mut PoolConfig, key: Option<&Secret>, pool: &str) -> Result<(), StartError> {
    let dir = cfg.snapshot_path.as_deref().or(cfg.keyring_path.as_deref());
    if let Some(dir) = dir.and_then(Path::parent) {
        private_dir(dir)?; // config.md §9.6: `serf` is 0700
    }
    let Some(path) = cfg.keyring_path.as_deref() else {
        return Ok(());
    };
    let failed = |e: &dyn fmt::Display| StartError::Keyring(format!("{}: {e}", path.display()));
    match read_keyring_file(path) {
        Ok(ring) => {
            let key = key.and_then(|k| SecretKey::from_base64(k.expose()).ok());
            if key.is_some_and(|k| !ring.keys().contains(&k)) {
                // config.md §9.6
                warn!(
                    keyring = pool,
                    "keyring doesn't include key provided with -encrypt, using keyring"
                );
            }
        }
        Err(KeyringFileError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
            if let Some(key) = key {
                write_first_keyring(path, key.expose()).map_err(|e| failed(&e))?;
            }
        }
        Err(e) => return Err(failed(&e)),
    }
    // The pool loads the file's keys; a configured key stays out of it (ruling M4d-Q12).
    cfg.memberlist.framing.keyring = None;
    Ok(())
}

/// Writes `["<key>"]` on one line without a newline, mode 0600, as Consul's first start does
/// (`gossip.md` §8.5, `config.md` §9.6; ruling M4d-Q32): aside, synced, then renamed.
fn write_first_keyring(path: &Path, key: &str) -> io::Result<()> {
    // Standard base64 needs no JSON escape.
    let body = Zeroizing::new(format!("[\"{key}\"]"));
    let tmp = path.with_extension("keyring.tmp");
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    f.write_all(body.as_bytes())?;
    f.sync_all()?;
    fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Forwards the LAN events to the subscribers and keeps `ids` (rulings M4d-Q15, Q33).
async fn pump(
    mut rx: EventStream,
    tx: broadcast::Sender<GossipEvent>,
    ids: Ids,
    drop_next: Arc<AtomicUsize>,
    stop: CancellationToken,
) {
    let mut lagged: u64 = 0;
    loop {
        let e = tokio::select! {
            () = stop.cancelled() => return,
            e = rx.recv() => match e {
                Some(e) => e,
                None => return,
            },
        };
        track(&ids, &e);
        let Some(ev) = GossipEvent::from_serf(e) else {
            continue;
        };
        if drop_next
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            lagged = lagged.saturating_add(1);
            // unsu text
            warn!(lagged, "gossip event subscribers lagged: event dropped");
            continue;
        }
        // No subscriber: nothing to deliver.
        let _ = tx.send(ev);
    }
}

/// Reads and drops the WAN events (ruling M4d-Q14).
async fn drain(mut rx: EventStream, stop: CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            e = rx.recv() => if e.is_none() { return },
        }
    }
}
