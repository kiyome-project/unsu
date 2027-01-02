//! A server's LAN and WAN gossip pools (`gossip.md` §2 to §9; `config.md` §9.5, §9.6): the Serf
//! tags, the timings, the keyring files and the merge checks, and [`Membership`], which runs both
//! pools and fans the LAN events out to subscribers (ruling M4d-Q15).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use kiyome_core::Env;
use kiyome_gossip::{
    Coordinate, EventStream, Framing, KeyError, Keyring, KeyringFileError, KeyringHandle,
    MemberStatus, MemberlistConfig, MergeCheck, Pool, PoolConfig, SecretKey, SerfConfig, SerfEvent,
    SerfMember, SerfTimings, Timings, Transport, Vsn, read_keyring_file,
};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;
use unsu_config::{Config, Secret};
use zeroize::Zeroizing;

use crate::group::UNSET;
use crate::server::{StartError, private_dir, write_aside};

/// The Serf tag that carries the unsu version on every unsu server (ruling M4d-Q10).
pub const UNSU_TAG: &str = "unsu"; // ruling: M4d-Q10
/// The LAN tag that carries a server's Raft group ID, or zeros for "in a group, ID unknown"
/// (rulings M4d-Q94, Q97).
pub const GROUP_TAG: &str = "unsu_group"; // ruling: M4d-Q94
/// The LAN tag with a server's [`unsu_fsm::LOG_VERSION`]; a server without it has 0, as one of Consul
/// (ruling M13-Q16a).
pub const LOG_TAG: &str = "unsu_log";
/// The capacity of the event fan-out (ruling M4d-Q15).
pub const EVENT_BUFFER: usize = 256; // ruling: M4d-Q15

/// `Vsn` of every Consul 2.1.1 member: memberlist 1, 5, 2 and Serf 2, 5, 4.
const VSN: Vsn = Vsn([1, 5, 2, 2, 5, 4]); // gossip.md §3, §8.1 (obs)
/// The Consul version that unsu shows as its own: the version part of the `build` tag.
pub const BUILD_VERSION: &str = "2.1.1"; // gossip.md §4 `build`; ruling: M4d-Q11
/// The revision part of the `build` tag without `UNSU_REVISION`.
const NO_REVISION: &str = "00000000"; // ruling: M4d-Q11
/// The `role` of a server.
pub const SERVER_ROLE: &str = "consul"; // gossip.md §4 `role`
/// The `role` of a client agent.
const CLIENT_ROLE: &str = "node"; // gossip.md §4 `role`
/// Failed members are kept this long unless `reconnect_timeout` says otherwise.
const RECONNECT_TIMEOUT: Duration = Duration::from_hours(72); // gossip.md §9.2 (c1.16)

const S: Duration = Duration::from_secs(1);
const MS: Duration = Duration::from_millis(1);

/// The tag with a server's `advertise_addr_wan`, if it has one: the leader enters the server in the
/// catalog (unsu name; ruling M8-Q29).
pub(crate) const WAN_TAG: &str = "unsu_wan";

/// The value of the `build` tag (§4 build).
// ruling: M4d-Q11 — the first 8 characters; a shorter revision is used as given, and an
// unset or empty one is `00000000`.
fn build_tag() -> String {
    let rev: Option<String> = option_env!("UNSU_REVISION")
        .filter(|r| !r.is_empty())
        .map(|r| r.chars().take(8).collect());
    format!("{BUILD_VERSION}:{}", rev.as_deref().unwrap_or(NO_REVISION))
}

/// What of the Raft log the server with these tags applies.
pub(crate) fn log_version(tags: &BTreeMap<String, String>) -> u32 {
    let tag = tags.get(LOG_TAG).and_then(|v| v.parse().ok());
    tag.unwrap_or_default()
}

/// The tags that every agent has (`gossip.md` §4), with [`UNSU_TAG`] (rulings M4d-Q10, M9-Q2): all
/// that a client agent has.
fn agent_tags(cfg: &Config, node_id: uuid::Uuid, wan: bool) -> BTreeMap<String, String> {
    let role = if cfg.server { SERVER_ROLE } else { CLIENT_ROLE };
    let mut tags: BTreeMap<_, _> = [
        ("role", role.to_owned()),      // §4 role
        ("dc", cfg.datacenter.clone()), // §4 dc
        ("segment", String::new()),     // §4 segment: empty in CE
        ("id", node_id.to_string()),    // §4 id
        ("vsn", "2".to_owned()),        // §4 vsn
        ("vsn_min", "2".to_owned()),    // §4 vsn_min
        ("vsn_max", "3".to_owned()),    // §4 vsn_max
        ("build", build_tag()),
        (UNSU_TAG, env!("CARGO_PKG_VERSION").to_owned()), // ruling: M4d-Q10
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    // ruling: M8-Q29
    if let Some(ip) = cfg.advertise_addr_wan.filter(|_| !wan) {
        tags.insert(WAN_TAG.to_owned(), ip.to_canonical().to_string());
    }
    tags
}

/// The tags of a server's LAN pool, or with `wan` its WAN pool (`gossip.md` §4, server
/// columns), with [`UNSU_TAG`] (ruling M4d-Q10).
#[must_use]
pub fn server_tags(cfg: &Config, node_id: uuid::Uuid, wan: bool) -> BTreeMap<String, String> {
    let mut t = agent_tags(cfg, node_id, wan);
    let mut set = |k: &str, v: String| t.insert(k.to_owned(), v);
    set("raft_vsn", "3".to_owned()); // §4 raft_vsn
    set("port", cfg.ports.server.to_string()); // §4 port
    set("acls", "0".to_owned()); // §4 acls: ACLs off (M4-Q11)
    set("ft_fs", "1".to_owned()); // §4 ft_fs
    set("ft_si", "1".to_owned()); // §4 ft_si
    if !wan {
        set(LOG_TAG, unsu_fsm::LOG_VERSION.to_string());
    }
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

/// Node ID to node name of the accepted LAN members that are alive or leaving, written only by
/// [`Membership`]'s event pump and read by the LAN merge check (rulings M4d-Q33, Q41).
type Ids = Arc<Mutex<BTreeMap<u128, String>>>;

/// The node ID of a canonical `id` tag: a lowercase hyphenated UUID, so each ID has one
/// spelling (ruling M4d-Q41).
fn canonical_id(id: &str) -> Option<u128> {
    let u = uuid::Uuid::parse_str(id).ok()?;
    (u.hyphenated().to_string() == id).then_some(u.as_u128())
}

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

/// The pools of the agent `node_id`, a server or a client as `cfg.server` says, that peers reach at
/// `advertise` (WAN: `advertise_addr_wan`, else `advertise`): names, ports, tags, timings, the
/// keyring with the verify flags, the snapshot and keyring files in `<data_dir>/serf` and the merge
/// checks (`gossip.md` §2 to §5, §9; rulings M4d-Q12 to Q14). It writes no file (ruling M4d-Q32). A
/// client has no WAN pool (ruling M9-Q2).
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
    let key = cfg
        .encrypt
        .as_ref()
        .map(|k| SecretKey::from_base64(k.expose()))
        .transpose()
        .map_err(bad_key)?;
    // Each pool gets its own keyring, so a change to one leaves the other as it is.
    let framing = || {
        let f =
            Framing::new().with_verify(cfg.encrypt_verify_incoming, cfg.encrypt_verify_outgoing);
        match &key {
            Some(k) => f.with_keyring(KeyringHandle::new(Keyring::new(Vec::new(), k.clone()))),
            None => f,
        }
    };
    let ids: Ids = Arc::new(Mutex::new(BTreeMap::from([(
        node_id.as_u128(),
        cfg.node_name.clone(),
    )])));
    let lan_check = lan_check(cfg.datacenter.clone(), Arc::clone(&ids));
    let lan = pool_config(cfg, Which::Lan, node_id, advertise, framing(), lan_check)?;
    // ruling: M4d-Q42 — no WAN pool when `ports.serf_wan` ≤ 0, a disabled port.
    let wan = if cfg.server && cfg.ports.serf_wan > 0 {
        let ip = cfg.advertise_addr_wan.unwrap_or(advertise);
        Some(pool_config(
            cfg,
            Which::Wan,
            node_id,
            ip,
            framing(),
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
    let mut tags = if cfg.server {
        server_tags(cfg, node_id, wan)
    } else {
        agent_tags(cfg, node_id, wan)
    };
    if cfg.server && !wan {
        // Room for the group ID: a server that could not announce it later would pass for one
        // that is joining, and a leader of another group would add it (ruling M4d-Q97).
        tags.insert(GROUP_TAG.to_owned(), UNSET.to_owned());
    }
    let mut serf = SerfConfig::new(tags, timings).map_err(gossip)?;
    serf.tags.remove(GROUP_TAG);
    serf.name_conflict_resolution = !cfg.server; // gossip.md §3, §13.7
    serf.ignore_old_events_on_join = true; // events.md §2.2
    let mut p = PoolConfig::new(ml, serf);
    // gossip.md §5: `serf/{local,remote}.{snapshot,keyring}`; rulings M4d-Q12, Q13
    let dir = cfg.data_dir.as_ref().map(|d| d.join("serf"));
    p.snapshot_path = dir.map(|d| d.join(format!("{stem}.snapshot")));
    p.keyring_path = keyring_file(cfg, stem);
    p.key_queries = key_queries_need(cfg).is_empty();
    p.merge_check = Some(check);
    p.rejoin_after_leave = cfg.rejoin_after_leave; // agent.md §9.1
    Ok(p)
}

/// What an agent with `cfg` lacks to ask for the keys of others and to answer with its own: both checks, as else
/// whoever reaches the port reads and changes them, and the snapshot, as else whoever recorded a change can have
/// it made once more after a restart.
// rulings: M13-Q19a, Q19c
pub(crate) fn key_queries_need(cfg: &Config) -> Vec<&'static str> {
    [
        (
            "encrypt_verify_incoming = true",
            cfg.encrypt_verify_incoming,
        ),
        (
            "encrypt_verify_outgoing = true",
            cfg.encrypt_verify_outgoing,
        ),
        ("a data_dir", cfg.data_dir.is_some()),
    ]
    .into_iter()
    .filter_map(|(need, is_there)| (!is_there).then_some(need))
    .collect()
}

/// The keyring file of the pool `stem` (gossip.md §5), unless `cfg` keeps the keys in memory only.
pub(crate) fn keyring_file(cfg: &Config, stem: &str) -> Option<PathBuf> {
    let dir = cfg
        .data_dir
        .as_deref()
        .filter(|_| !cfg.disable_keyring_file);
    dir.map(|d| d.join("serf").join(format!("{stem}.keyring")))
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

/// The LAN merge check (`gossip.md` §2, §13.8; rulings M4d-Q33, Q41): refuses a member of
/// another datacenter, one with a network segment, one whose `id` is not a canonical UUID, and
/// one whose node ID another name holds in `ids` or in the same join. A member that left holds no
/// ID; the other rules apply to it too. It only reads `ids`: a member it passes may still be
/// dropped by memberlist, so the event pump records the accepted ones. It runs under the
/// memberlist core lock, so it never calls into the pool.
fn lan_check(dc: String, ids: Ids) -> MergeCheck {
    Arc::new(move |members: &[SerfMember]| {
        let held = ids.lock().unwrap_or_else(PoisonError::into_inner);
        let mut joining = BTreeMap::new();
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
            if id.is_empty() || m.status == MemberStatus::Left {
                continue;
            }
            let Some(key) = canonical_id(id) else {
                return Err(format!(
                    "member {name} has node ID {id:?}, not a lowercase hyphenated UUID"
                ));
            };
            let first = *joining.entry(key).or_insert(name);
            let other = held.get(&key).unwrap_or(first);
            if other != name {
                return Err(format!(
                    "member {name} has node ID {id}, which member {other} holds"
                ));
            }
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

/// The coordinates of the alive servers of `dc` among the `members` of the WAN pool, by node
/// name: the member's without its datacenter (`gossip.md` §2). One without a coordinate is left
/// out.
pub(crate) fn server_coordinates(
    members: &[SerfMember],
    dc: &str,
    coordinate_of: impl Fn(&str) -> Option<Coordinate>,
) -> Vec<(String, Coordinate)> {
    let suffix = format!(".{dc}");
    let mut servers: Vec<_> = members
        .iter()
        .filter(|m| m.status == MemberStatus::Alive)
        .filter(|m| m.tags.get("dc").is_some_and(|theirs| theirs == dc))
        .filter_map(|m| {
            let node = m.name.strip_suffix(&suffix).unwrap_or(&m.name);
            Some((node.to_owned(), coordinate_of(&m.name)?))
        })
        .collect();
    // Consul's order varies (rpc.md §9.17 o); this one is unsu's.
    servers.sort_by(|(a, _), (b, _)| a.cmp(b));
    servers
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
        /// Its time on the clock of the events.
        ltime: u64,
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
                ltime: u.ltime,
            },
            _ => return None,
        })
    }
}

/// Keeps `ids` in step with the LAN events (rulings M4d-Q33, Q41): a joined or updated member
/// holds its node ID; one that left, failed or was reaped holds none, so that an agent which
/// crashed can join under another name (`server.md` §5.6 NI-A; ruling M4d-Q112).
fn track(ids: &Ids, e: &SerfEvent) {
    let mut held = ids.lock().unwrap_or_else(PoisonError::into_inner);
    match e {
        SerfEvent::MemberJoin(m) | SerfEvent::MemberUpdate(m) => {
            held.retain(|_, n| *n != m.name);
            if let Some(id) = m.tags.get("id").and_then(|id| canonical_id(id)) {
                held.insert(id, m.name.clone());
            }
        }
        SerfEvent::MemberLeave(m) | SerfEvent::MemberFailed(m) | SerfEvent::MemberReap(m) => {
            held.retain(|_, n| *n != m.name);
        }
        _ => {}
    }
}

/// Rebuilds `ids` from the pool's alive and leaving `members` (ruling M4d-Q112), after the pool
/// dropped events (M4b-Q80) that the pump never saw.
fn rebuild(ids: &Ids, members: &[SerfMember]) {
    let mut held = ids.lock().unwrap_or_else(PoisonError::into_inner);
    held.clear();
    for m in members {
        if matches!(m.status, MemberStatus::Alive | MemberStatus::Leaving)
            && let Some(id) = m.tags.get("id").and_then(|id| canonical_id(id))
        {
            held.insert(id, m.name.clone());
        }
    }
}

/// Where the id map stands against the pool's dropped events.
#[derive(Debug, Default)]
struct IdSync {
    /// `Pool::dropped_events` when last seen.
    dropped: u64,
    /// Events were dropped and the map is not yet rebuilt.
    stale: bool,
}

/// One pump step for the id map: applies `e` (an event, or `None` when the queue was found
/// empty), notes a change of the pool's `dropped` count, and rebuilds from `members` once
/// `caught_up`. The events queued before a drop are older than the dropped one, so the map is
/// rebuilt only after they are applied, never before; returns true when it rebuilt.
fn sync_ids(
    ids: &Ids,
    sync: &mut IdSync,
    e: Option<&SerfEvent>,
    dropped: u64,
    caught_up: bool,
    members: impl FnOnce() -> Vec<SerfMember>,
) -> bool {
    if let Some(e) = e {
        track(ids, e);
    }
    if dropped != sync.dropped {
        sync.dropped = dropped;
        sync.stale = true;
    }
    if sync.stale && caught_up {
        rebuild(ids, &members());
        sync.stale = false;
        return true;
    }
    false
}

/// The running LAN and WAN pools (rulings M4d-Q14, Q15, Q34).
pub struct Membership<T: Transport> {
    lan: Arc<Pool<T>>,
    wan: Option<Arc<Pool<T>>>,
    events: broadcast::Sender<GossipEvent>,
    drop_next: Arc<AtomicUsize>,
    /// See [`Membership::ended`].
    ended: CancellationToken,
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
        // Both pools' directory once, so one WARN about its owner.
        for dir in serf_dirs(&lan_cfg, wan.as_ref().map(|(_, cfg)| cfg)) {
            private_dir(&dir)?;
        }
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
        let lan = Arc::new(lan);
        let (events, _) = broadcast::channel(EVENT_BUFFER);
        let drop_next = Arc::new(AtomicUsize::new(0));
        let ended = CancellationToken::new();
        tasks.spawn(pump(
            Arc::downgrade(&lan),
            lan_events,
            events.clone(),
            ids,
            Arc::clone(&drop_next),
            ended.clone(),
            stop.clone(),
        ));
        Ok(Self {
            lan,
            wan,
            events,
            drop_next,
            ended,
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

    /// Cancelled when the LAN pool stopped on its own: this agent, a client, lost the conflict over
    /// its name (`gossip.md` §13.7).
    #[must_use]
    pub fn ended(&self) -> &CancellationToken {
        &self.ended
    }

    /// The LAN events from now on. A receiver that lags loses the oldest (ruling M4d-Q15).
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<GossipEvent> {
        self.events.subscribe()
    }

    /// For [`Self::subscribe`] later; it does not keep the events alive.
    pub(crate) fn weak_events(&self) -> broadcast::WeakSender<GossipEvent> {
        self.events.downgrade()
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
    /// dropped; a pool still shared is only stopped, without waiting for it. Returns whether
    /// every pool was waited for.
    #[must_use = "false means a pool was still shared and is not waited for"]
    pub async fn shutdown(self) -> bool {
        let mut waited = true;
        for (pool, name) in [(Some(self.lan), "LAN"), (self.wan, "WAN")] {
            match pool.map(Arc::try_unwrap) {
                Some(Ok(p)) => p.shutdown().await,
                Some(Err(_)) => {
                    // unsu text
                    warn!(pool = name, "gossip pool still shared at shutdown");
                    waited = false;
                }
                None => {}
            }
        }
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
        waited
    }
}

async fn leave<T: Transport>(p: &Pool<T>, name: &str) {
    if let Err(e) = p.leave().await {
        // unsu text
        warn!(pool = name, error = %e, "gossip leave failed");
    }
}

/// The directories of the pools' files: `serf/`, mode 0700 (config.md §9.6), unless the options
/// were built by hand.
fn serf_dirs(lan: &PoolConfig, wan: Option<&PoolConfig>) -> BTreeSet<PathBuf> {
    let file = |c: &'_ PoolConfig| c.snapshot_path.clone().or_else(|| c.keyring_path.clone());
    let files = [Some(lan), wan].into_iter().flatten().filter_map(file);
    files
        .filter_map(|f| f.parent().map(Path::to_owned))
        .collect()
}

/// Makes the first keyring file, then leaves the pool's keys to the file (rulings M4d-Q12, Q32).
// shortcut: the keyring I/O blocks the async start path (a few bytes, once);
// move it into `spawn_blocking` when the files grow or start becomes latency-bound.
fn prepare(cfg: &mut PoolConfig, key: Option<&Secret>, pool: &str) -> Result<(), StartError> {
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
/// (`gossip.md` §8.5, `config.md` §9.6; ruling M4d-Q32), through [`write_aside`], then syncs the
/// directory.
fn write_first_keyring(path: &Path, key: &str) -> io::Result<()> {
    // Standard base64 needs no JSON escape; one buffer, sized up front, so no unzeroized copy.
    let mut body = Zeroizing::new(String::with_capacity(key.len() + 4));
    body.push_str("[\"");
    body.push_str(key);
    body.push_str("\"]");
    write_aside(path, body.as_bytes())?;
    if let Some(dir) = path.parent() {
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Forwards the LAN events to the subscribers and keeps `ids` (rulings M4d-Q15, Q33, Q41).
/// When the pool dropped events (M4b-Q80), `ids` is rebuilt from `lan`'s members.
async fn pump<T: Transport>(
    lan: Weak<Pool<T>>,
    mut rx: EventStream,
    tx: broadcast::Sender<GossipEvent>,
    ids: Ids,
    drop_next: Arc<AtomicUsize>,
    ended: CancellationToken,
    stop: CancellationToken,
) {
    let mut lagged: u64 = 0;
    let mut sync = IdSync::default();
    // Applies `e`, or with `None` the caught-up point, to the id map.
    let mut apply = |e: Option<&SerfEvent>| {
        let Some(pool) = lan.upgrade() else {
            return;
        };
        let dropped = pool.dropped_events();
        if sync_ids(&ids, &mut sync, e, dropped, e.is_none(), || pool.members()) {
            // unsu text
            warn!(
                dropped,
                "gossip events dropped: node IDs rebuilt from the members"
            );
        }
    };
    loop {
        let e = tokio::select! {
            biased;
            () = stop.cancelled() => return,
            e = rx.recv() => e,
            // Nothing is queued: the pump has caught up.
            () = std::future::ready(()) => {
                apply(None);
                tokio::select! {
                    () = stop.cancelled() => return,
                    e = rx.recv() => e,
                }
            }
        };
        let Some(e) = e else {
            if !stop.is_cancelled() && lan.strong_count() > 0 {
                ended.cancel();
            }
            return;
        };
        apply(Some(&e));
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

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use std::time::Duration;

    use kiyome_gossip::internals::serf::{Serf, SerfDelegate, encode_tags};
    use kiyome_gossip::{Delegate as _, Member, MemberState};
    use kiyome_testkit::{FakeClock, SeededRng};

    use super::*;

    const S2: &str = "abcdef00-0000-4000-8000-00000000000b";

    /// A `SerfMember` as a merge check gets it, from an `alive` of `name` with `tags`.
    fn member(name: &str, tags: &[(&str, &str)]) -> SerfMember {
        let got: Arc<Mutex<Vec<SerfMember>>> = Arc::default();
        let g = Arc::clone(&got);
        let cfg = SerfConfig::new(BTreeMap::new(), serf_timings(RECONNECT_TIMEOUT)).unwrap();
        let rng = Arc::new(SeededRng::new(1));
        let serf = Serf::new(
            "local".into(),
            cfg,
            &lan_timings(false),
            rng,
            Duration::ZERO,
        );
        let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
        let d = SerfDelegate::new(serf, clock, 1).with_merge_check(Arc::new(move |m| {
            g.lock().unwrap().extend_from_slice(m);
            Ok(())
        }));
        let tags: BTreeMap<String, String> = tags
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let addr = "192.0.2.9:8301".parse().unwrap();
        let meta = encode_tags(&tags, 512).unwrap();
        let m = Member::new(
            name.into(),
            addr,
            meta,
            VSN,
            1,
            MemberState::Alive,
            Duration::ZERO,
        );
        d.notify_alive(&m).unwrap();
        got.lock().unwrap().pop().unwrap()
    }

    fn dc1(name: &str, id: &str) -> SerfMember {
        member(name, &[("dc", "dc1"), ("id", id)])
    }

    /// The map with `s2` accepted, and the LAN check over it.
    fn held() -> (Ids, MergeCheck) {
        let ids: Ids = Arc::default();
        track(&ids, &SerfEvent::MemberJoin(dc1("s2", S2)));
        let check = lan_check("dc1".into(), Arc::clone(&ids));
        (ids, check)
    }

    // req: CAT-003, WIRE-008
    #[test]
    fn server_coordinates_are_of_the_alive_servers_of_the_datacenter() {
        let of = |name: &str, dc: &str| member(name, &[("dc", dc)]);
        let mut failed = of("failed.dc1", "dc1");
        failed.status = MemberStatus::Failed;
        let members = [
            of("a-b.dc1", "dc1"),
            of("a.dc1", "dc1"),
            failed,
            of("new.dc1", "dc1"),
            of("other.dc2", "dc2"),
        ];
        let height = |name: &str| if name == "a.dc1" { 1.0 } else { 2.0 };
        let coordinate = |name: &str| Coordinate {
            adjustment: 0.0,
            error: 1.5,
            height: height(name),
            vec: vec![0.0; 8],
        };
        let known = |name: &str| (name != "new.dc1").then(|| coordinate(name));
        let want = [
            ("a".to_owned(), coordinate("a.dc1")),
            ("a-b".to_owned(), coordinate("a-b.dc1")),
        ];
        assert_eq!(server_coordinates(&members, "dc1", known), want);
    }

    // req: WIRE-001, SEC-004
    #[test]
    /// A guard, not a regression test: the check refuses before anything could be recorded.
    fn guard_a_refused_member_is_not_recorded() {
        let (ids, check) = held();
        let other = "00000000-0000-4000-8000-000000000003";
        assert!(check(&[member("s3", &[("dc", "dc2"), ("id", other)])]).is_err());
        assert_eq!(ids.lock().unwrap().len(), 1);
        assert!(
            !ids.lock()
                .unwrap()
                .contains_key(&canonical_id(other).unwrap())
        );
    }

    // req: WIRE-001, SEC-004
    #[test]
    fn a_flood_of_alives_leaves_the_map_as_it_is() {
        let (ids, check) = held();
        for n in 0..200u128 {
            let id = uuid::Uuid::from_u128(0x1000 + n).to_string();
            // A stale `alive` of a known name, and one of a refused member, each with a new id.
            assert!(check(&[dc1("s2", &id)]).is_ok());
            assert!(check(&[member("x", &[("dc", "dc2"), ("id", &id)])]).is_err());
        }
        assert_eq!(
            *ids.lock().unwrap(),
            BTreeMap::from([(canonical_id(S2).unwrap(), "s2".to_owned())])
        );
    }

    // req: WIRE-001
    #[test]
    fn another_spelling_of_a_held_id_is_refused() {
        let (_, check) = held();
        let upper = S2.to_uppercase();
        let e = check(&[dc1("s3", &upper)]).unwrap_err();
        assert!(
            e.contains("member s3") && e.contains("not a lowercase hyphenated UUID"),
            "{e}"
        );
        assert!(check(&[dc1("s2", &S2.replace('-', ""))]).is_err());
        assert!(
            check(&[dc1("s3", S2)])
                .unwrap_err()
                .contains("which member s2 holds")
        );
        assert!(check(&[dc1("s2", S2)]).is_ok());
        assert!(check(&[member("s4", &[("dc", "dc1")])]).is_ok());
    }

    // req: WIRE-001
    #[test]
    fn a_member_that_left_holds_no_id_in_a_join() {
        // gossip.md §13.8: left members are excepted from the ID rule, and from it alone.
        let (_, check) = held();
        let left = |mut m: SerfMember| {
            m.status = MemberStatus::Left;
            m
        };
        let old = left(dc1("old", S2));
        assert_eq!(check(std::slice::from_ref(&old)), Ok(()));
        let id = "00000000-0000-4000-8000-000000000003";
        let (old, new) = (left(dc1("old", id)), dc1("new", id));
        assert_eq!(check(&[old.clone(), new.clone()]), Ok(()));
        assert_eq!(check(&[new, old]), Ok(()));
        for m in [
            member("old", &[("dc", "dc2"), ("id", id)]),
            member("old", &[("dc", "dc1"), ("id", id), ("segment", "a")]),
        ] {
            assert!(check(&[left(m)]).is_err());
        }
        let odd = left(dc1("old", &S2.to_uppercase()));
        assert_eq!(check(&[odd]), Ok(()));
    }

    // req: WIRE-001, SEC-004
    #[test]
    fn two_members_of_one_join_with_one_id_are_refused() {
        // gossip.md §2, §13.8
        let (_, check) = held();
        let id = "00000000-0000-4000-8000-000000000003";
        let (a, b) = (dc1("a", id), dc1("b", id));
        assert_eq!(
            check(&[a.clone(), dc1("s2", S2), b]).unwrap_err(),
            format!("member b has node ID {id}, which member a holds")
        );
        assert_eq!(check(&[a.clone(), a]), Ok(()));
        // Members without an ID share none.
        let none = |name| member(name, &[("dc", "dc1")]);
        assert_eq!(check(&[none("a"), none("b")]), Ok(()));
    }

    // req: WIRE-001
    #[test]
    fn events_and_a_rebuild_keep_the_ids_of_accepted_members() {
        let (ids, _) = held();
        let s2 = canonical_id(S2).unwrap();
        assert!(ids.lock().unwrap().contains_key(&s2));
        track(&ids, &SerfEvent::MemberLeave(dc1("s2", S2)));
        assert!(ids.lock().unwrap().is_empty());
        let s3 = "00000000-0000-4000-8000-000000000003";
        let mut left = dc1("s3", s3);
        left.status = MemberStatus::Left;
        let mut leaving = dc1("s4", "00000000-0000-4000-8000-000000000004");
        leaving.status = MemberStatus::Leaving;
        rebuild(&ids, &[dc1("s2", S2), left, leaving]);
        let mut names: Vec<String> = ids.lock().unwrap().values().cloned().collect();
        names.sort();
        assert_eq!(names, vec!["s2".to_owned(), "s4".to_owned()]);
    }

    // req: WIRE-001
    #[test]
    fn a_failed_member_holds_no_id() {
        // ruling: M4d-Q112; server.md §5.6 (NI-A)
        let (ids, check) = held();
        let renamed = dc1("s3", S2);
        assert!(check(std::slice::from_ref(&renamed)).is_err());
        let mut failed = dc1("s2", S2);
        failed.status = MemberStatus::Failed;
        track(&ids, &SerfEvent::MemberFailed(failed.clone()));
        assert!(check(std::slice::from_ref(&renamed)).is_ok());
        // Back under its own name, or renamed: the ID is held again.
        assert!(check(&[dc1("s2", S2)]).is_ok());
        track(&ids, &SerfEvent::MemberJoin(renamed.clone()));
        assert!(check(&[dc1("s2", S2)]).is_err());
        // The old name's later events leave the new holder.
        track(&ids, &SerfEvent::MemberFailed(failed.clone()));
        track(&ids, &SerfEvent::MemberReap(failed.clone()));
        assert_eq!(names(&ids), ["s3"]);
        // In either order of the members, and with a leaving one, which holds its ID.
        let mut leaving = renamed;
        leaving.status = MemberStatus::Leaving;
        rebuild(&ids, &[leaving.clone(), failed.clone()]);
        assert_eq!(names(&ids), ["s3"]);
        rebuild(&ids, &[failed.clone(), leaving]);
        assert_eq!(names(&ids), ["s3"]);
        rebuild(&ids, &[failed]);
        assert_eq!(names(&ids), Vec::<String>::new());
    }

    fn names(ids: &Ids) -> Vec<String> {
        ids.lock().unwrap().values().cloned().collect()
    }

    // req: WIRE-001
    #[test]
    fn a_queued_join_does_not_survive_its_dropped_leave() {
        // s2 is held. Queued: an update of s2; dropped (the queue was full): s2's leave.
        let (ids, _) = held();
        let mut sync = IdSync::default();
        let mut left = dc1("s2", S2);
        left.status = MemberStatus::Left;
        let now = || vec![left.clone()];
        let update = SerfEvent::MemberUpdate(dc1("s2", S2));
        assert!(!sync_ids(&ids, &mut sync, Some(&update), 1, false, now));
        assert_eq!(
            names(&ids),
            vec!["s2".to_owned()],
            "not rebuilt before the queue drains"
        );
        let join = SerfEvent::MemberJoin(dc1("s2", S2));
        assert!(!sync_ids(&ids, &mut sync, Some(&join), 1, false, now));
        assert!(sync_ids(&ids, &mut sync, None, 1, true, now));
        assert_eq!(names(&ids), Vec::<String>::new());
        // Caught up again with no new drop: no second rebuild.
        assert!(!sync_ids(&ids, &mut sync, None, 1, true, now));
    }

    // req: WIRE-001
    #[test]
    fn a_queued_leave_does_not_remove_a_rejoined_member() {
        // s2 is held. Queued: s2's leave; dropped: s2's join after it came back.
        let (ids, _) = held();
        let mut sync = IdSync::default();
        let s4 = dc1("s4", "00000000-0000-4000-8000-000000000004");
        let now = || vec![dc1("s2", S2), s4.clone()];
        // The first event after the drop is another member's; s2's leave comes after it.
        let join = SerfEvent::MemberJoin(s4.clone());
        assert!(!sync_ids(&ids, &mut sync, Some(&join), 1, false, now));
        let leave = SerfEvent::MemberLeave(dc1("s2", S2));
        assert!(!sync_ids(&ids, &mut sync, Some(&leave), 1, false, now));
        assert_eq!(
            names(&ids),
            vec!["s4".to_owned()],
            "not rebuilt before the queue drains"
        );
        assert!(sync_ids(&ids, &mut sync, None, 1, true, now));
        let mut held = names(&ids);
        held.sort();
        assert_eq!(held, vec!["s2".to_owned(), "s4".to_owned()]);
    }

    // req: SEC-004
    #[test]
    fn the_pools_share_one_directory() {
        // It is made, and its owner looked at, once for both.
        for hcl in ["", "disable_keyring_file = true"] {
            let cfg = crate::support::config(Path::new("/d"), "", hcl);
            let ip = [192, 0, 2, 1].into();
            let opts = gossip_options(&cfg, uuid::Uuid::from_u128(1), ip).unwrap();
            let wan = opts.wan.as_ref();
            assert!(wan.is_some());
            assert_eq!(serf_dirs(&opts.lan, wan), [PathBuf::from("/d/serf")].into());
        }
    }

    // req: SEC-004
    #[test]
    fn a_symlinked_private_dir_is_refused_and_its_target_kept() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        fs::create_dir(&target).unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();
        let serf = dir.path().join("serf");
        std::os::unix::fs::symlink(&target, &serf).unwrap();
        let e = private_dir(&serf).unwrap_err();
        assert!(e.to_string().contains("is a symlink"), "{e}");
        assert_eq!(mode(&target), 0o755);
        // Its target is gone, and is not made.
        fs::remove_dir(&target).unwrap();
        let e = private_dir(&serf).unwrap_err().to_string();
        let want = format!("{} is a symlink", serf.display());
        assert!(e.starts_with(&want) && !target.exists(), "{e}");
        let file = dir.path().join("file");
        fs::write(&file, "").unwrap();
        let e = private_dir(&file).unwrap_err().to_string();
        assert!(e.starts_with(&format!("{}: ", file.display())), "{e}");
        // A real directory that is too wide is tightened.
        let real = dir.path().join("real");
        fs::create_dir(&real).unwrap();
        fs::set_permissions(&real, fs::Permissions::from_mode(0o755)).unwrap();
        private_dir(&real).unwrap();
        assert_eq!(mode(&real), 0o700);
    }

    fn mode(p: &Path) -> u32 {
        fs::symlink_metadata(p).unwrap().permissions().mode() & 0o777
    }

    // req: SEC-004
    #[test]
    fn a_stale_temporary_keyring_file_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("local.keyring");
        let tmp = dir.path().join("local.keyring.tmp");
        fs::write(&tmp, "old").unwrap();
        fs::set_permissions(&tmp, fs::Permissions::from_mode(0o644)).unwrap();
        write_first_keyring(&path, "a2V5").unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "[\"a2V5\"]");
        assert_eq!(mode(&path), 0o600);
        assert!(!tmp.exists());
    }

    // req: SEC-004
    #[test]
    fn a_symlink_at_the_temporary_file_is_not_followed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("local.keyring");
        let target = dir.path().join("elsewhere");
        fs::write(&target, "untouched").unwrap();
        std::os::unix::fs::symlink(&target, dir.path().join("local.keyring.tmp")).unwrap();
        write_first_keyring(&path, "a2V5").unwrap();
        assert_eq!(fs::read_to_string(&target).unwrap(), "untouched");
        assert_eq!(fs::read_to_string(&path).unwrap(), "[\"a2V5\"]");
        assert_eq!(mode(&path), 0o600);
    }

    // req: SEC-004
    #[test]
    fn a_failed_keyring_write_leaves_no_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        // The rename fails: `path` is a directory that is not empty.
        let path = dir.path().join("local.keyring");
        fs::create_dir(&path).unwrap();
        fs::write(path.join("x"), "").unwrap();
        assert!(write_first_keyring(&path, "a2V5").is_err());
        assert!(!dir.path().join("local.keyring.tmp").exists());
    }

    // req: WIRE-001, RFT-004
    #[test]
    fn tags_with_the_group_id_fit_the_meta_limit() {
        // ruling: M4d-Q97: a server whose ID does not fit would pass for one that is joining.
        let options = |dc: &str| {
            let hcl = format!(
                "node_name = \"{}\"\ndatacenter = \"{dc}\"\nbootstrap_expect = 2147483647\n\
                 advertise_addr_wan = \"2001:db8:1111:2222:3333:4444:5555:6666\"\n\
                 ports {{\n  server = 65535\n  grpc = 65534\n  grpc_tls = 65533\n  serf_wan = 65532\n}}\n\
                 tls {{\n  internal_rpc {{\n    ca_file = \"ca.pem\"\n  }}\n}}",
                "n".repeat(63)
            );
            let cfg = crate::support::config(Path::new("/nowhere"), "", &hcl);
            let id = uuid::Uuid::from_u128(u128::MAX);
            gossip_options(&cfg, id, "192.0.2.1".parse().unwrap())
        };
        // gossip.md §8.7: 512 bytes.
        let mut lan = options(&"d".repeat(63)).unwrap().lan.serf;
        assert_eq!(lan.tags.get(GROUP_TAG), None);
        assert!(lan.tags.contains_key(WAN_TAG));
        lan.tags.insert(GROUP_TAG.into(), "f".repeat(32));
        lan.validate().unwrap();
        let used = encode_tags(&lan.tags, 512).unwrap().len();
        // Tags that leave no room for it refuse the start; without it they would fit.
        let long = "d".repeat(63 + 512 - used + 1);
        let e = options(&long).unwrap_err();
        assert!(matches!(e, StartError::Gossip(_)), "{e:?}");
        let fits = "d".repeat(63 + 512 - used);
        assert!(options(&fits).is_ok());
    }
}
