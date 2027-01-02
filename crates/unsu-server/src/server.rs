//! The server: its Raft node, the RPC port and the options read from the config (spec 05 §1;
//! RFT-001).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Write as _};
use std::net::{IpAddr, SocketAddr};
use std::os::unix::fs::{
    DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

use kiyome_core::{Clock, Env, IdGen, Rng};
use kiyome_raft::durable;
use kiyome_raft::log_store::{RedbLogStore, StoreError};
use kiyome_raft::network::{Connector, StreamNetworkFactory};
use kiyome_raft::openraft::error::{
    ChangeMembershipError, ClientWriteError, Fatal, InitializeError, RaftError,
};
use kiyome_raft::openraft::raft::ClientWriteResponse;
use kiyome_raft::openraft::storage::RaftLogStorage as _;
use kiyome_raft::openraft::{
    BasicNode, ChangeMembers, Config as RaftConfig, Raft, RaftMetrics, ServerState, SnapshotPolicy,
    StorageError, Vote,
};
use kiyome_rpc::{Body, ChargedReply, ClientTls, Net};
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use unsu_config::{
    Config, ConfigError, RaftTimings, RpcTls, no_own_certificate, raft_timings, rpc_tls,
};
use unsu_fsm::{DEFAULT_RESTORE_LIMITS, RestoreLimits};
use unsu_rpc::{
    Endpoints, GROUP_LEN, LISTENER_BUDGET, RaftConnector, Request, Target, dispatch_table,
    group_hex,
};
use unsu_structs::RaftStats;
use unsu_structs::go::duration::format_go;
use unsu_structs::go::quote;

use crate::coordinates::Pending;
use crate::endpoints::Transfers;
use crate::forward::{BLOCKING_REPLY_BUDGET, Forward, Peer, QuorumAck, forwarder};
use crate::gossip::keyring_file;
use crate::gossip_view::Gossip;
use crate::group::{GroupFile, Joining, UNSET, is_voter};
use crate::health::HealthState;
use crate::keyring::Turns;
use crate::leader::Members;
use crate::listen::{IpSlots, Serving, WriteSlots, listener_config, log_reports};
use crate::propose::ProposeError;
use crate::raft::{
    APPLY_RESTORE_LIMITS, HaltCell, Machine, MachineError, RAFT_BUDGET, TypeConfig,
    UNSU_RAFT_FRAME, has_pair, logged, sync_dir,
};
use crate::rare::Rare;
use crate::session_ttl::SessionTimers;
use crate::subscribe::{StreamLimits, Subscribers};
use crate::view::{Subscriptions, Views};

/// How a new Raft log is initialised (ruling M4c-Q17). A log that holds entries or a vote is
/// never initialised again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Bootstrap {
    /// Not initialised here: the server waits to be added.
    None,
    /// This server alone (`bootstrap = true`).
    Single,
    /// These voters, by node ID, with their RPC addresses (static clusters; M4d maps
    /// `bootstrap_expect` here).
    Members(BTreeMap<u128, String>),
}

/// What [`Server::start`] runs with.
#[derive(Debug)]
pub struct ServerOptions {
    /// The agent config.
    pub config: Arc<Config>,
    /// The openraft node ID, the `u128` of the node UUID (ruling M4c-Q16, M4-Q8).
    pub node_id: u128,
    /// The RPC address other servers and clients reach this server at.
    pub rpc_addr: String,
    /// How a new log is initialised.
    pub bootstrap: Bootstrap,
    /// RPC TLS, used by the listener and by every outgoing Raft connection.
    pub tls: Option<RpcTls>,
    /// The openraft timings (ruling M4c-Q13).
    pub timings: RaftTimings,
    /// How long [`Server::propose`] waits for the commit (ruling M4c-Q30).
    pub propose_timeout: Duration,
    /// The bytes that replies to forwarded blocking reads may hold together (ruling M4c-Q90).
    /// The 32 MiB one client IP may hold (ruling M4d-Q40) does not scale with it.
    pub blocking_reply_budget: usize,
    /// The size a snapshot must fit before it is built: [`APPLY_RESTORE_LIMITS`], which an
    /// install is held to (ruling M4d-Q77). Lowered only by tests.
    #[doc(hidden)]
    pub snapshot_limits: RestoreLimits,
    /// What the streams of `Subscribe` may take. Lowered only by tests.
    #[doc(hidden)]
    pub stream_limits: StreamLimits,
    /// Whether it runs in a node with a LAN pool, which it looks at before it joins a group
    /// ([`Server::may_join`]).
    pub(crate) pooled: bool,
}

/// What to do with a server whose Raft data is lost; the crate docs explain it.
const WAY_OUT: &str = "Keep its data directory. If it is one of several servers, first start the \
    others: once they have a leader, remove this server (operator raft remove-peer), take \
    bootstrap or bootstrap_expect = 1 out of its config, move its data directory away and start \
    it again. If it is the only server, or the others can never elect a leader again: stop them \
    all, keep every data directory, start a new cluster on empty ones and restore the newest \
    snapshot, a saved one or a raft/snapshots/*.snap file of any of the servers"; // unsu text

/// Why a server did not start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StartError {
    /// No `data_dir` (`-dev` without one is M4d's).
    // unsu text
    #[error("data_dir is not set")]
    NoDataDir,
    /// The node ID in the config or in `data_dir/node-id` is not a UUID, or another start wrote
    /// that file after this one had drawn its own ID; or there is Raft data of another node ID
    /// than the config's, or of one that neither the config nor that file names (ruling
    /// M4d-Q104).
    // unsu text
    #[error("node ID: {0}")]
    NodeId(String),
    /// `ports.server` is not a port number.
    // unsu text
    #[error("ports.server: {0} is not a port")]
    Port(i32),
    /// The TLS material.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// The data directory.
    // unsu text
    #[error("data_dir: {0}")]
    Io(#[from] io::Error),
    /// The snapshot directory.
    #[error(transparent)]
    Machine(#[from] MachineError),
    /// The Raft log.
    // unsu text
    #[error(
        "raft log: {0}. If raft/raft.redb is damaged, first copy raft/ elsewhere: it may hold the \
         only copy of the state. Only if this server never finished its first start, so if there \
         is neither raft/group nor a snapshot in raft/snapshots, remove raft/ as a whole and start \
         again. Otherwise: {WAY_OUT}"
    )]
    Log(#[from] StoreError),
    /// The Raft log is purged beyond the newest snapshot pair that loads, so the entries between
    /// are gone (ruling M4d-Q84). The two ways out are explained in the crate docs.
    // unsu text
    #[error("raft: {0}; this server cannot continue from its data. {WAY_OUT}")]
    LogPurged(String),
    /// There is a snapshot, but the Raft log holds neither a vote nor an entry nor a purge mark;
    /// or there is a group ID (`raft/group`) and `raft.redb` is gone, a file of 0 bytes or, without
    /// `bootstrap = true`, without data (rulings M4d-Q95, Q113): it was deleted or replaced. Raft would go on from
    /// the snapshot's membership, vote a second time in a term, or lead itself if it was the only
    /// voter then.
    // unsu text
    #[error(
        "raft: there is a snapshot or a group ID (raft/group), but raft/raft.redb is gone or holds \
         neither a vote nor a log entry; this server cannot continue from its data. {WAY_OUT}. \
         Never remove a single file of it: without a snapshot, and once the server is removed from \
         the cluster, it is enough to remove raft/ as a whole"
    )]
    LogLost,
    /// openraft refused the config, did not start or did not initialise.
    // unsu text
    #[error("raft: {0}")]
    Raft(String),
    /// A TLS verify flag without the certificate and key it needs (ruling M4c-Q47).
    #[error("{0}")]
    TlsMaterial(String),
    /// The address other servers would reach this one at is unspecified (ruling M4c-Q50).
    #[error("{0}")]
    Advertise(String),
    /// The config turns ACLs on, which unsu does not have yet (ruling M4c-Q75).
    #[error("{0}")]
    Acl(String),
    /// A gossip pool did not start, or its options are invalid.
    // unsu text
    #[error("gossip: {0}")]
    Gossip(String),
    /// A `retry_join` entry is a cloud auto-join string; the entry, which can hold
    /// credentials, is not repeated (ruling M4d-Q26).
    // unsu text
    #[error("retry_join: cloud auto-join (provider=...) is not supported")]
    CloudAutoJoin,
    /// A `retry_join` entry holds whitespace or `=`, so it is no `[name/]host[:port]`; the
    /// entry is not repeated.
    // unsu text
    #[error("retry_join: an entry is not [name/]host[:port]")]
    RetryJoinEntry,
    /// The gossip key or a keyring file (config.md §9.8).
    #[error("Failed to configure keyring: {0}")]
    Keyring(String),
}

impl ServerOptions {
    /// The options of `cfg`: the node ID from `node_id`, else from `data_dir/node-id`, else a
    /// new one from `ids`; [`Server::start`] writes it there (mode 0600, rulings M4c-Q16,
    /// M4d-Q104), and nothing in `data_dir` changes here. The RPC address from
    /// `advertise_addr` (else `bind_addr`) and `ports.server`; [`Bootstrap::Single`] for
    /// `bootstrap = true`; and `propose_timeout` from `performance.rpc_hold_timeout`
    /// (ruling M4c-Q30).
    ///
    /// # Errors
    /// [`StartError`] for a missing `data_dir`, a node ID that is not a UUID, a node ID file
    /// that cannot be read, a bad server port, an unspecified advertise address,
    /// TLS material that does not load, or a TLS verify flag without material.
    pub fn from_config(cfg: Arc<Config>, ids: &dyn IdGen) -> Result<Self, StartError> {
        let port =
            u16::try_from(cfg.ports.server).map_err(|_| StartError::Port(cfg.ports.server))?;
        let Identity { node_id, ip, tls } = Identity::from_config(&cfg, ids)?;
        Ok(Self {
            node_id,
            // As gossip announces it, so that both name this server the same way.
            rpc_addr: SocketAddr::new(ip.to_canonical(), port).to_string(),
            bootstrap: if cfg.bootstrap {
                Bootstrap::Single
            } else {
                Bootstrap::None
            },
            tls,
            timings: raft_timings(&cfg).0,
            propose_timeout: cfg.performance.rpc_hold_timeout,
            blocking_reply_budget: BLOCKING_REPLY_BUDGET,
            snapshot_limits: APPLY_RESTORE_LIMITS,
            stream_limits: StreamLimits::default(),
            pooled: false,
            config: cfg,
        })
    }

    /// The limits of user restores: `limits.restore_max_bytes` and `restore_max_elements`, and
    /// the fixed 1 MiB of the small members (ruling M4c-Q10), never above what the apply takes
    /// (ruling M8-Q18). The node's own snapshots and Raft
    /// installs are not held to them (ruling M4c-Q51).
    #[must_use]
    pub fn restore_limits(&self) -> RestoreLimits {
        restore_limits(&self.config)
    }
}

/// See [`ServerOptions::restore_limits`].
pub(crate) fn restore_limits(cfg: &Config) -> RestoreLimits {
    let r = cfg.restore();
    let mut limits = DEFAULT_RESTORE_LIMITS;
    limits.archive.state_bin = r.max_bytes.min(APPLY_RESTORE_LIMITS.archive.state_bin);
    limits.max_elements = r.max_elements;
    limits.decoded_bytes = r.max_bytes;
    limits
}

/// What an agent of either kind takes from its config and its data directory at the start.
#[derive(Debug)]
pub struct Identity {
    /// Its node ID (ruling M4c-Q16).
    pub node_id: u128,
    /// Where the other agents reach it.
    pub ip: IpAddr,
    /// RPC TLS.
    pub tls: Option<RpcTls>,
}

impl Identity {
    /// The identity of the agent with `cfg`; it writes nothing. See
    /// [`ServerOptions::from_config`].
    ///
    /// # Errors
    /// As [`ServerOptions::from_config`].
    pub fn from_config(cfg: &Config, ids: &dyn IdGen) -> Result<Self, StartError> {
        let data_dir = cfg.data_dir.as_deref().ok_or(StartError::NoDataDir)?;
        let (key, ip) = match cfg.advertise_addr {
            Some(ip) => ("advertise_addr", ip),
            None => ("bind_addr", cfg.bind_addr),
        };
        // ruling: M4c-Q50: the address goes into the Raft membership for good.
        if ip.to_canonical().is_unspecified() {
            let e = ConfigError::Unspecified { key, ip };
            return Err(StartError::Advertise(e.to_string()));
        }
        let t = &cfg.tls.internal_rpc;
        // Before `rpc_tls`, which refuses a half pair in its own words.
        if (t.cert_file.is_none() || t.key_file.is_none()) && !no_own_certificate(cfg) {
            refuse_verify_without_material(t)?;
        }
        let tls = rpc_tls(cfg)?;
        let known = match &cfg.node_id {
            Some(id) => Some(
                parse_node_id(id)
                    .map_err(|e| StartError::NodeId(format!("node_id: {id:?}: {e}")))?,
            ),
            None => stored_node_id(data_dir)?,
        };
        Ok(Self {
            node_id: known.unwrap_or_else(|| ids.generate().as_u128()),
            ip,
            tls,
        })
    }

    /// Writes the node ID of a client agent with `cfg` to its data directory, as
    /// [`Server::start`] does for a server.
    ///
    /// # Errors
    /// [`StartError::NodeId`], with nothing changed, when that would put the Raft data that a
    /// server left there under a new ID; [`StartError::Io`] for the write's.
    pub fn keep(&self, cfg: &Config) -> Result<(), StartError> {
        let data_dir = cfg.data_dir.as_deref().ok_or(StartError::NoDataDir)?;
        private_dir(data_dir)?;
        let raft_data = data_dir.join("raft").try_exists()?;
        keep_node_id(data_dir, cfg.node_id.is_some(), self.node_id, raft_data)?;
        sync_dir(data_dir)?;
        Ok(())
    }
}

/// Refuses `verify_incoming` or `verify_server_hostname` without `cert_file` and `key_file`:
/// the port would otherwise serve plain Raft to any host; and `verify_outgoing` without them,
/// or Raft would be dialled in plaintext (ruling M4c-Q47 (amended), fail closed).
fn refuse_verify_without_material(t: &unsu_config::Tls) -> Result<(), StartError> {
    // ruling: M4c-Q47 (amended): verify_outgoing too, or Raft would be dialled in plaintext.
    let flag = if t.verify_incoming {
        "verify_incoming"
    } else if t.verify_outgoing {
        "verify_outgoing"
    } else if t.verify_server_hostname {
        "verify_server_hostname"
    } else {
        return Ok(());
    };
    let missing: Vec<&str> = [("cert_file", &t.cert_file), ("key_file", &t.key_file)]
        .into_iter()
        .filter_map(|(key, set)| set.is_none().then_some(key))
        .collect();
    // Both set: options built by hand without their `tls`.
    let missing = if missing.is_empty() {
        "ServerOptions::tls".to_owned()
    } else {
        missing.join(" and ")
    };
    // ruling: M4c-Q47. unsu text
    Err(StartError::TlsMaterial(format!(
        "tls.internal_rpc.{flag} is set without {missing}: set both cert_file and key_file"
    )))
}

/// What the operator of an agent with `cfg` should know at its start: which of its RPC, gossip and
/// API ports any host can use (WIRE-006, SEC-002, M5-Q29; the accepted risks in the crate docs),
/// which gossip pool does not listen where it is announced, and whether the API is open to the web
/// pages of other sites.
#[must_use]
pub fn start_warnings(cfg: &Config) -> Vec<String> {
    let mut all = Vec::new();
    let rpc = &cfg.tls.internal_rpc;
    if cfg.server && is_open(cfg.bind_addr) && !(rpc.verify_incoming && rpc.verify_server_hostname)
    {
        let who = if rpc.verify_incoming {
            "any host with a certificate of the CA, a client agent's too, can act as a server"
        } else {
            "any host that reaches it can read and change all data"
        };
        // unsu text
        all.push(format!(
            "the RPC port listens on {} without tls.internal_rpc.verify_incoming and \
             tls.internal_rpc.verify_server_hostname both set: {who}",
            cfg.bind_addr
        ));
    }
    let wan = ("WAN", cfg.serf_wan, cfg.advertise_addr_wan, "remote");
    let wan = (cfg.server && cfg.ports.serf_wan > 0).then_some(wan);
    for (pool, ip, to, stem) in [Some(("LAN", cfg.serf_lan, None, "local")), wan]
        .into_iter()
        .flatten()
    {
        let ip = ip.unwrap_or(cfg.bind_addr);
        // rpc.md §9.20: Consul too listens there and announces `advertise_addr`.
        let to = to.or(cfg.advertise_addr).unwrap_or(cfg.bind_addr);
        if !ip.is_unspecified() && ip.to_canonical() != to.to_canonical() {
            // unsu text
            all.push(format!(
                "the {pool} gossip pool listens on {ip} only, but is announced at {to}: unless \
                 something passes packets on from there (NAT), the other agents cannot reach it"
            ));
        }
        // A file that cannot be looked for refuses the start, so it needs no warning.
        let file = || keyring_file(cfg, stem).is_some_and(|f| f.try_exists().unwrap_or(true));
        let why = if cfg.encrypt.is_none() && !file() {
            "without a gossip key (encrypt)"
        } else if !cfg.encrypt_verify_incoming {
            "with encrypt_verify_incoming = false, so it takes plaintext"
        } else {
            continue;
        };
        if is_open(ip) {
            // unsu text
            all.push(format!(
                "the {pool} gossip port listens on {ip} {why}: any host that reaches it can join \
                 the pool, as a server too"
            ));
        }
    }
    // ruling: M5-Q29
    let (ports, addrs) = (&cfg.ports, &cfg.addresses);
    for (api, port, ips, verified) in [
        ("HTTP", ports.http, &addrs.http, false),
        (
            "HTTPS",
            ports.https,
            &addrs.https,
            cfg.tls.https.verify_incoming,
        ),
    ] {
        let ips = ips.iter().filter(|ip| port > 0 && is_open(**ip));
        let ips: Vec<String> = ips.map(ToString::to_string).collect();
        if ips.is_empty() {
            continue;
        }
        let who = if verified {
            "any client with a certificate of the CA"
        } else {
            "any host that reaches it"
        };
        let can = if cfg.http_config.allow_write_http_from.is_empty() {
            "read and write all data"
        } else {
            "read all data, and write it from an address in http_config.allow_write_http_from"
        };
        let but = if cfg.http_config.block_endpoints.is_empty() {
            ""
        } else {
            "; http_config.block_endpoints closes paths, not the data behind them"
        };
        // unsu text
        all.push(format!(
            "the {api} API listens on {}, and unsu has no ACLs yet: {who} can {can}{but}",
            ips.join(", ")
        ));
    }
    all.extend(script_warning(cfg));
    all.extend(exec_warning(cfg));
    all.extend(dns_warning(cfg));
    let odd = |e: &&String| !e.is_empty() && (!e.starts_with('/') || e.contains('%'));
    for entry in cfg.http_config.block_endpoints.iter().filter(odd) {
        // unsu text
        all.push(format!(
            "http_config.block_endpoints: {} may block nothing: an entry must begin with /, and \
             it is compared with the decoded path",
            quote(entry)
        ));
    }
    let mut own = cfg.http_config.response_headers.keys();
    let name = "Access-Control-Allow-Origin";
    // ruling: M5-Q42
    if (ports.http > 0 || ports.https > 0) && own.any(|n| n.eq_ignore_ascii_case(name)) {
        // unsu text
        all.push(format!(
            "http_config.response_headers sets {name}: the web pages it names can read all data \
             through any browser that reaches the API, and pages of every other site learn which \
             keys, nodes and services exist"
        ));
    }
    all
}

/// Whether others than this host reach `ip`.
fn is_open(ip: IpAddr) -> bool {
    !ip.to_canonical().is_loopback()
}

/// That others can run programs on this host (ruling M11-Q10).
fn script_warning(cfg: &Config) -> Option<String> {
    let open = cfg.ports.http > 0 || cfg.ports.https > 0;
    let all = cfg.http_config.allow_write_http_from.is_empty();
    // unsu text
    (open && all && cfg.enable_script_checks).then(|| {
        "enable_script_checks is on, http_config.allow_write_http_from is empty, and unsu has no ACLs \
         yet: whoever reaches the HTTP API can run any program as the user of this agent. \
         enable_local_script_checks runs only those in the config files"
            .to_owned()
    })
}

/// The same by `consul exec`, which an agent hears of by gossip: its own API can be closed (ruling M14-Q7).
fn exec_warning(cfg: &Config) -> Option<String> {
    let all = cfg.http_config.allow_write_http_from.is_empty();
    // unsu text
    (all && !cfg.disable_remote_exec).then(|| {
        "disable_remote_exec is false, http_config.allow_write_http_from is empty, and unsu has no ACLs \
         yet: whoever may write to the HTTP API of any agent of the cluster can run any program here as \
         the user of this agent"
            .to_owned()
    })
}

/// ruling: M6-Q22
fn dns_warning(cfg: &Config) -> Option<String> {
    let ips = cfg.addresses.dns.iter();
    let ips: Vec<String> = ips
        .filter(|ip| cfg.ports.dns > 0 && is_open(**ip))
        .map(ToString::to_string)
        .collect();
    // ruling: REC-Q13. unsu text
    let recursion = match (cfg.dns.recursors.is_empty(), cfg.compat_mode) {
        (true, _) => "",
        (false, false) => {
            ". Its recursors are asked for clients of inner networks only (loopback, private, shared \
             and link-local addresses)"
        }
        (false, true) => {
            ". compat_mode = true lets every client have its recursors asked: an open resolver, \
             which others use for attacks"
        }
    };
    // unsu text
    (!ips.is_empty()).then(|| {
        format!(
            "DNS listens on {}: any host that reaches it can look up all nodes and services, and \
             with a forged address have answers of up to 4096 bytes sent to another host: keep the \
             port off the internet{recursion}",
            ips.join(", ")
        )
    })
}

/// Refuses options the server must not run with, whoever built them.
fn refuse(opts: &ServerOptions) -> Result<(), StartError> {
    // `load` has done this for its configs.
    unsu_config::check_acls(&opts.config).map_err(|e| StartError::Acl(e.to_string()))?;
    // ruling: M4c-Q47: also for options not built by `from_config`.
    if opts.tls.is_none() {
        refuse_verify_without_material(&opts.config.tls.internal_rpc)?;
    }
    Ok(())
}

fn parse_node_id(text: &str) -> Result<u128, uuid::Error> {
    uuid::Uuid::parse_str(text.trim()).map(|u| u.as_u128())
}

/// The refusal of a start whose node ID and data do not go together: `why`, what to do `first`,
/// and where the ID this server had is found: not in the lines of a start whose ID was wrong or
/// freshly drawn. It never advises to delete the data (ruling M4d-Q104, amended).
fn node_id_refusal(why: &str, first: &str) -> StartError {
    // unsu text
    StartError::NodeId(format!(
        "{why}. {first}. The ID this server had is in the log lines of the last start after which \
         it had a leader, not of a refused start and not of one that logged that its node ID could \
         not be checked, and in the catalog of the other servers. Keep the data directory, it can \
         hold the only copy of the cluster's data. Move it away only when the other servers have a \
         leader and this one is out of the cluster (operator raft remove-peer), and take bootstrap \
         or bootstrap_expect = 1 out of its config before it starts empty"
    ))
}

/// The node ID in the `node-id` file in `data_dir`, if there is one (ruling M4c-Q16).
fn stored_node_id(data_dir: &Path) -> Result<Option<u128>, StartError> {
    let file = data_dir.join("node-id");
    match fs::read(&file) {
        Ok(bytes) => match parse_node_id(&String::from_utf8_lossy(&bytes)) {
            Ok(id) => Ok(Some(id)),
            Err(e) => Err(node_id_refusal(
                &format!("the file {} holds no node ID ({e})", file.display()),
                "Write the ID this server had into the file, do not delete it",
            )),
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Makes the `node-id` file in `data_dir`, whose lock the caller holds, name the node ID of
/// an agent, `node_id`; the caller syncs `data_dir` before Raft uses the ID. `configured`: whether
/// the ID is the config's. `raft_data`: whether the Raft log holds anything.
///
/// # Errors
/// [`StartError::NodeId`], with nothing changed, when that would put old Raft data under a new
/// node ID (ruling M4d-Q104), or when another start wrote the file meanwhile.
fn keep_node_id(
    data_dir: &Path,
    configured: bool,
    node_id: u128,
    raft_data: bool,
) -> Result<(), StartError> {
    let file = data_dir.join("node-id");
    let own = uuid::Uuid::from_u128(node_id);
    // unsu texts
    match stored_node_id(data_dir) {
        Ok(Some(id)) if id == node_id => return Ok(()),
        // Whatever the file holds: nothing depends on it.
        _ if configured && !raft_data => {}
        Ok(Some(id)) if configured => {
            let id = uuid::Uuid::from_u128(id);
            return Err(node_id_refusal(
                &format!(
                    "node_id {own} is configured, but the file {} says {id}, and there is Raft \
                     data, which belongs to the ID this server had",
                    file.display()
                ),
                &format!(
                    "Set node_id to {id}; change the file only if a WARN said that its ID could \
                     not be checked"
                ),
            ));
        }
        Ok(Some(_)) => {
            return Err(StartError::NodeId(
                "another start has written the node-id file meanwhile: start again".to_owned(),
            ));
        }
        Ok(None) if raft_data && !configured => {
            return Err(node_id_refusal(
                &format!(
                    "there is Raft data, but the file {} is missing and no node_id is configured",
                    file.display()
                ),
                "Set node_id to the ID this server had",
            ));
        }
        Ok(None) => {}
        Err(e) => return Err(e),
    }
    write_aside(&file, own.to_string().as_bytes())?;
    if raft_data {
        tracing::warn!(
            "node ID {own} written to {}, which was missing; it could not be checked against the \
             Raft data. With a wrong ID this server is not the one its log and the other servers \
             know, and may never have a leader: then correct it in node_id and in that file",
            file.display()
        );
    }
    Ok(())
}

/// Writes `bytes` to `file` (mode 0600) aside, as a new `<file>.tmp` (never an existing file or a
/// symlink), and renames it, so a crash never leaves a short file; the caller syncs the directory.
/// On an error the temporary file is removed.
pub(crate) fn write_aside(file: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut tmp = file.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = Path::new(&tmp);
    let create = || {
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(tmp)
    };
    // A stale temporary file (or a symlink) is removed once: `mode` applies only on creation,
    // and `create_new` never follows a symlink.
    let mut f = match create() {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            fs::remove_file(tmp)?;
            create()?
        }
        other => other?,
    };
    let written = f
        .write_all(bytes)
        .and_then(|()| f.sync_all())
        .and_then(|()| fs::rename(tmp, file));
    if written.is_err() {
        // Best effort: the error that matters is the write's.
        let _ = fs::remove_file(tmp);
    }
    written
}

/// Creates `dir` and its missing parents with mode 0700: the Raft log holds user archives, CA
/// key included, as the snapshot files do (SEC-004). An existing `dir` is
/// tightened to that mode; a symlink is refused, so no mode change reaches its target. One of
/// another user gets a WARN.
///
/// # Errors
/// It cannot be made or tightened, or is a symlink.
pub fn private_dir(dir: &Path) -> io::Result<()> {
    let made = fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir);
    // Also for a link to nothing, which `create` calls a file that exists.
    if fs::symlink_metadata(dir).is_ok_and(|m| m.file_type().is_symlink()) {
        // unsu text
        return Err(io::Error::other(format!(
            "{} is a symlink: make it a directory owned by this user",
            dir.display()
        )));
    }
    made.map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", dir.display())))?;
    let meta = fs::symlink_metadata(dir)?;
    if meta.permissions().mode() & 0o077 != 0 {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).map_err(|e| {
            // unsu text
            io::Error::new(
                e.kind(),
                format!("{}: cannot set mode 0700: {e}", dir.display()),
            )
        })?;
    }
    // The owner of this directory is the user of this process.
    let me = fs::metadata("/proc/self").map(|m| m.uid());
    if let Some(warning) = me.ok().and_then(|me| of_another(dir, meta.uid(), me)) {
        tracing::warn!("{warning}");
    }
    Ok(())
}

/// What to say of `dir`, a directory of the user ID `owner`, when this process runs as `me`. No
/// refusal: root can read both, so a server that moved to another service user would not start.
fn of_another(dir: &Path, owner: u32, me: u32) -> Option<String> {
    // unsu text
    (owner != me).then(|| {
        format!(
            "{} belongs to user {owner}, and this server runs as user {me}: user {owner} can read \
             the server's data there; change its owner",
            dir.display()
        )
    })
}

/// The dialer of outgoing Raft connections.
fn raft_connector<N: Net>(net: N, opts: &ServerOptions, group: &GroupFile) -> RaftConnector<N> {
    RaftConnector {
        net,
        // ruling: M4c-Q45: outgoing Raft always uses TLS when it is configured;
        // `RaftConnector` writes the 0x03 byte.
        tls: opts.tls.as_ref().map(|t| ClientTls {
            byte: None,
            config: Arc::clone(&t.client),
            server_name: t.server_name.clone(),
        }),
        // The peer's listener closes a slower handshake anyway (rpc.md §8.1).
        timeout: opts.config.limits.rpc_handshake_timeout,
        group: group.group().clone(),
    }
}

/// openraft's config from the timings (ruling M4c-Q13, Q29).
fn raft_config(t: &RaftTimings) -> Result<RaftConfig, StartError> {
    RaftConfig {
        heartbeat_interval: t.heartbeat_ms,
        election_timeout_min: t.election_min_ms,
        election_timeout_max: t.election_max_ms,
        install_snapshot_timeout: t.install_snapshot_timeout_ms,
        // ruling: M4d-Q77: unsu triggers builds itself, after a size check (`snapshots`).
        snapshot_policy: SnapshotPolicy::Never,
        // ruling: M4c-Q49: the log usually reaches back to the older pair, which a fallback then
        // replays from: builds that follow each other are about `threshold` entries apart. After
        // a refused or failed build, a build that took longer than the entries kept here, or an
        // install, it may not, and if the newest pair is then lost the server does not start.
        max_in_snapshot_log_to_keep: t.trailing_logs.saturating_add(t.snapshot_threshold),
        snapshot_max_chunk_size: t.chunk_bytes,
        // ruling: M8-Q27: `call_elections` does it.
        enable_elect: false,
        ..RaftConfig::default()
    }
    .validate()
    .map_err(|e| StartError::Raft(e.to_string()))
}

/// A server: the Raft node over the state machine, and the RPC port. Clones share it.
#[derive(Clone)]
pub struct Server(pub(crate) Arc<Inner>);

/// See [`Server::wan_coordinates_from`].
type WanCoordinates = Box<dyn Fn() -> Vec<(String, kiyome_gossip::Coordinate)> + Send + Sync>;

pub(crate) struct Inner {
    pub(crate) raft: Raft<TypeConfig>,
    pub(crate) machine: Machine,
    /// The Raft group ID (ruling M4d-Q94).
    pub(crate) group: GroupFile,
    pub(crate) halt: HaltCell,
    pub(crate) clock: Arc<dyn Clock>,
    /// The jitter of blocking reads (ruling M4c-Q58, ARC-7).
    pub(crate) rng: Arc<dyn Rng>,
    pub(crate) config: Arc<Config>,
    /// Session IDs (ruling M4c-Q66, ARC-7).
    pub(crate) ids: Arc<dyn IdGen>,
    /// The write lane (ruling M4c-Q63): `propose` holds a read guard until its entry applied,
    /// `propose_checked` the write guard.
    pub(crate) lane: tokio::sync::RwLock<()>,
    /// One snapshot operation at a time (ruling M4c-Q102); owned by the operation's blocking
    /// work too.
    pub(crate) snapshot_op: Arc<tokio::sync::Mutex<()>>,
    pub(crate) propose_timeout: Duration,
    /// Calls to the leader (ruling M4c-Q60).
    pub(crate) forward: Arc<dyn Forward>,
    /// The bytes replies to forwarded blocking reads may hold together (ruling M4c-Q90).
    blocking_reply_budget: Arc<Semaphore>,
    /// The address other servers reach this one at; never forwarded to.
    pub(crate) rpc_addr: String,
    /// Forwarded blocking reads by client IP (ruling M4c-Q81).
    pub(crate) blocking_ips: IpSlots,
    /// Permits for detached forwarded blocking reads, all clients together (rulings M4c-Q84,
    /// Q85).
    pub(crate) detached: Arc<Semaphore>,
    /// Permits for the bytes of their bodies, one per byte (ruling M4c-Q85).
    pub(crate) detached_bytes: Arc<Semaphore>,
    /// Writes served or forwarded here by client IP, and the permits of the writes served
    /// here (rulings M4c-Q110 (amended), Q113).
    pub(crate) write_slots: Arc<WriteSlots>,
    pub(crate) writes: Arc<Semaphore>,
    /// The reads inside `block` now.
    pub(crate) blocking_reads: AtomicUsize,
    /// The leader that could not be reached, when it was last asked, and why (ruling M8-Q28).
    pub(crate) refused: Mutex<Option<(Peer, tokio::time::Instant, String)>>,
    pub(crate) refused_line: Rare,
    /// The read budget of `0x04` sessions (ruling M4c-Q33).
    pub(crate) listener_budget: Arc<Semaphore>,
    /// When a request of a leader was last accepted (rulings M4c-Q62, Q71, M5-Q9).
    pub(crate) last_contact: Mutex<Option<tokio::time::Instant>>,
    /// When a quorum last answered this server as the leader (ruling M5-Q38).
    pub(crate) quorum_ack: Arc<QuorumAck>,
    /// The vote of the leader that this server lost: see [`Server::known_leader`].
    pub(crate) lost: watch::Sender<Option<Vote<u128>>>,
    /// When the Raft server started (ruling M4d-Q62).
    pub(crate) raft_started: tokio::time::Instant,
    /// The servers' health after the health loop's last tick (ruling M4d-Q53).
    pub(crate) health: Mutex<HealthState>,
    /// The members that show another group's ID, and since when without a break
    /// ([`Server::groups`]).
    pub(crate) strangers: Mutex<BTreeMap<String, Duration>>,
    /// With [`ServerOptions::pooled`]: what [`Server::may_join`] looks at.
    pub(crate) joining: Option<Joining>,
    /// The LAN pool, once it runs. Weak: it must be the last to stop (ruling M4d-Q31).
    pub(crate) lan: OnceLock<Weak<dyn Members>>,
    /// The leadership transfer, if one runs (rulings M4c-Q139, M4d-Q87).
    pub(crate) transfers: watch::Sender<Transfers>,
    /// Held while a transfer looks for a target that answers.
    pub(crate) probing: tokio::sync::Mutex<()>,
    /// Set for good when this server begins to hand over because it leaves (ruling M4d-Q107).
    pub(crate) leaving: AtomicBool,
    /// The `:authority` of the latest gRPC calls served here, for the tests.
    pub(crate) grpc_authorities: Mutex<Vec<String>>,
    /// Permits for `TransferLeader` relays to the leader (ruling M4c-Q147).
    pub(crate) grpc_relays: Arc<Semaphore>,
    /// What `Subscribe` tells of the services that somebody subscribed to (ruling M10-Q2).
    pub(crate) views: Views,
    pub(crate) subscribers: Subscribers,
    /// The session TTL timers, active while the `session-timers` subsystem runs (ruling M4d-Q49).
    pub(crate) session_timers: SessionTimers,
    /// The destroys the timers proposed.
    pub(crate) session_expiries: AtomicU64,
    /// The coordinate updates waiting for the leader's next flush (ruling M4d-Q51).
    pub(crate) coordinates: Arc<Mutex<Pending>>,
    /// See [`Server::wan_coordinates_from`]; unset without a WAN pool.
    pub(crate) wan_coordinates: OnceLock<WanCoordinates>,
    /// Held around the check and the change of every membership change unsu makes on its own
    /// (ruling M4d-Q61).
    membership_lock: Arc<tokio::sync::Mutex<()>>,
    /// Asks the `autopilot` subsystem to prune the dead learners at once, no voter; coalescing
    /// (rulings M4d-Q57, Q72 (b)).
    pub(crate) autopilot_kick: Notify,
    /// Asks the `reconciler` subsystem for a full reconcile at once; coalescing.
    pub(crate) reconcile_kick: Notify,
    leadership: watch::Receiver<Option<u64>>,
    /// See [`Server::caught_up`].
    pub(crate) caught_up: watch::Sender<bool>,
    /// Cancelled by `shutdown` and `Drop`: stops the listener and detached forwarded reads.
    pub(crate) stop: CancellationToken,
    /// The Raft requests of peers that run, also past the deadline of their connection.
    pub(crate) raft_requests: TaskTracker,
    /// The pools for keyring operations; unset until they run.
    pub(crate) gossip: OnceLock<Gossip>,
    pub(crate) keyrings: Arc<Turns>,
    listener: Mutex<Option<JoinHandle<()>>>,
    /// The runtime `start` ran on; `Drop` stops Raft on it.
    runtime: tokio::runtime::Handle,
    /// See [`RAFT_BUDGET`].
    raft_budget: Arc<Semaphore>,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("halted", &self.halted())
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Opens the Raft log (`data_dir/raft/raft.redb`), which one process at a time can, and the
    /// state machine (`data_dir/raft/snapshots`), starts Raft, initialises an empty log as
    /// `opts.bootstrap` says, and serves the RPC port on `listener`.
    ///
    /// # Errors
    /// [`StartError`] when the data directory, the log, the snapshots or the group ID
    /// (`data_dir/raft/group`) cannot be opened, the Raft data belongs to another node ID or
    /// another start gave the directory its own meanwhile ([`StartError::NodeId`]), the
    /// log is purged beyond the snapshots ([`StartError::LogPurged`]) or lost
    /// ([`StartError::LogLost`]), openraft refuses to
    /// start or to initialise, the config turns ACLs on ([`StartError::Acl`]), or the config
    /// sets a TLS verify flag and `opts.tls` is `None` ([`StartError::TlsMaterial`]).
    #[allow(clippy::too_many_lines, reason = "one step after the other")]
    pub async fn start<N: Net>(
        net: N,
        listener: N::Listener,
        opts: ServerOptions,
        env: Env,
    ) -> Result<Self, StartError> {
        let cfg = Arc::clone(&opts.config);
        refuse(&opts)?;
        // ruling: M4c-Q13: one info line per ignored key.
        for line in raft_timings(&cfg).1 {
            tracing::info!("{line}");
        }
        let data_dir = cfg.data_dir.as_deref().ok_or(StartError::NoDataDir)?;
        let raft_dir = data_dir.join("raft");
        // First: its file lock keeps a second process from changing the running server's files.
        let mut log = open_log(&raft_dir)?;
        // ruling: M8-Q29: Consul's way back after most servers are lost.
        if raft_dir.join("peers.json").exists() {
            // unsu text
            tracing::warn!(
                "raft/peers.json in the data directory is not read: see \"Most servers are lost for good\" in docs/operating.md"
            );
        }
        // Before `Machine::open`, whose refusal can send the operator to another version of unsu:
        // that one must not start under a wrong node ID.
        let group = open_group(&mut log, data_dir, &opts).await?;
        let halt = HaltCell::default();
        let machine = Machine::open(
            &raft_dir.join("snapshots"),
            opts.restore_limits(),
            halt.clone(),
            Arc::clone(env.clock()),
        )?
        // ruling: M4c-Q53: peers are authenticated servers only with TLS and verify_server_hostname.
        .with_verified_peers(opts.tls.as_ref().is_some_and(|t| t.verify_server_hostname))
        .with_snapshot_limits(opts.snapshot_limits)
        .with_group(group.clone());
        // Raft relies on the node ID, the log, the vote and the pairs, so on the entries that lead
        // to them outlasting a power loss, once all of them exist. Before anything stores a group
        // ID: `open_log` relies on it.
        sync_dir(&raft_dir)?;
        sync_dir(data_dir)?;
        let raft_started = tokio::time::Instant::now();
        // ruling: M4c-Q29.
        let network = StreamNetworkFactory::new(raft_connector(net.clone(), &opts, &group))
            .with_max_frame(UNSU_RAFT_FRAME);
        let config = Arc::new(raft_config(&opts.timings)?);
        // ruling: M4d-Q84: the log is purged only up to a published pair. Nothing may touch
        // `machine` between the two calls.
        let (log, wrapped) = (durable::pair(log, machine.clone()).await).map_err(|e| match e {
            durable::StartError::Storage(_) => StartError::Raft(e.to_string()),
            _ => StartError::LogPurged(e.to_string()),
        })?;
        let raft = Raft::new(opts.node_id, config, network.clone(), log, wrapped)
            .await
            .map_err(|e| StartError::Raft(e.to_string()))?;
        machine.remove_unreadable();
        bootstrap(&raft, &opts, &group, env.rng().as_ref()).await?;

        let replies = Arc::new(Semaphore::new(opts.blocking_reply_budget));
        let forward = forwarder(net.clone(), &cfg, opts.tls.as_ref(), Arc::clone(&replies));
        let quorum_ack = Arc::new(QuorumAck::new(raft.metrics()));
        let server = Self(Arc::new(Inner {
            leadership: leadership(&raft, halt.watch(), Arc::clone(&quorum_ack)),
            quorum_ack,
            raft,
            machine,
            group,
            halt,
            clock: Arc::clone(env.clock()),
            rng: Arc::clone(env.rng()),
            config: Arc::clone(&cfg),
            ids: Arc::clone(env.ids()),
            lane: tokio::sync::RwLock::new(()),
            snapshot_op: Arc::default(),
            propose_timeout: opts.propose_timeout,
            forward: Arc::new(forward),
            blocking_reply_budget: replies,
            refused: Mutex::default(),
            refused_line: Rare::default(),
            last_contact: Mutex::new(None),
            raft_started,
            health: Mutex::default(),
            strangers: Mutex::default(),
            joining: opts.pooled.then(Joining::default),
            lan: OnceLock::new(),
            transfers: watch::Sender::default(),
            probing: tokio::sync::Mutex::default(),
            leaving: AtomicBool::new(false),
            grpc_authorities: Mutex::default(),
            grpc_relays: Arc::new(Semaphore::new(crate::grpc_conn::RELAYS_MAX)),
            views: Views::new(opts.stream_limits.bytes, opts.stream_limits.old_bytes),
            subscribers: Subscribers::new(opts.stream_limits),
            session_timers: SessionTimers::default(),
            session_expiries: AtomicU64::new(0),
            coordinates: Arc::default(),
            wan_coordinates: OnceLock::new(),
            membership_lock: Arc::default(),
            autopilot_kick: Notify::new(),
            reconcile_kick: Notify::new(),
            caught_up: watch::Sender::default(),
            rpc_addr: opts.rpc_addr.clone(),
            blocking_ips: IpSlots::default(),
            detached: Arc::new(Semaphore::new(crate::endpoints::DETACHED_MAX)),
            detached_bytes: Arc::new(Semaphore::new(crate::endpoints::DETACHED_BYTES)),
            write_slots: Arc::default(),
            writes: Arc::new(Semaphore::new(crate::endpoints::WRITES_MAX)),
            blocking_reads: AtomicUsize::new(0),
            listener_budget: Arc::new(Semaphore::new(LISTENER_BUDGET)),
            lost: watch::Sender::new(None),
            stop: CancellationToken::new(),
            raft_requests: TaskTracker::new(),
            gossip: OnceLock::new(),
            keyrings: Arc::default(),
            listener: Mutex::new(None),
            runtime: tokio::runtime::Handle::current(),
            raft_budget: Arc::new(Semaphore::new(RAFT_BUDGET)),
        }));
        let refused = Rare::default();
        let serving = Serving::new(
            Arc::downgrade(&server.0),
            Arc::clone(&server.0.listener_budget),
            Arc::clone(&server.0.raft_budget),
            &cfg,
            opts.tls.as_ref(),
            refused.clone(),
        );
        let listening = kiyome_rpc::serve(
            net,
            listener,
            Arc::new(dispatch_table()),
            listener_config(&cfg, opts.tls.as_ref(), server.metrics()),
            serving,
            log_reports(refused),
            server.0.stop.clone(),
        );
        *server.listener() = Some(tokio::spawn(listening));
        // Before anything waits for a leader.
        call_elections(&server, network);
        // ruling: M4d-Q77: on every server, until Raft stops or the server does.
        crate::snapshots::spawn(&server, &opts);
        crate::catch_up::spawn(&server);
        Ok(server)
    }

    fn listener(&self) -> std::sync::MutexGuard<'_, Option<JoinHandle<()>>> {
        self.0
            .listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The committed state.
    #[must_use]
    pub fn reader(&self) -> unsu_state::Reader {
        self.0.machine.reader()
    }

    /// openraft's metrics. The leader that they name can be gone: see [`Server::leader_addr`].
    #[must_use]
    pub fn metrics(&self) -> watch::Receiver<RaftMetrics<u128, BasicNode>> {
        self.0.raft.metrics()
    }

    /// The leader's RPC address, if a leader is known (ruling M4c-Q27); a leader without its
    /// quorum knows none (ruling M5-Q38).
    #[must_use]
    pub fn leader_addr(&self) -> Option<String> {
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let leader = self.known_leader(&m)?;
        if leader == m.id && !self.leads(&m) {
            return None;
        }
        let node = m.membership_config.membership().get_node(&leader)?;
        Some(node.addr.clone())
    }

    /// The voters' RPC addresses in the Raft configuration order, ascending node ID (ruling
    /// M4c-Q27): the same on every server, whoever leads.
    #[must_use]
    pub fn peers(&self) -> Vec<String> {
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let membership = m.membership_config.membership();
        membership
            .voter_ids()
            .filter_map(|id| membership.get_node(&id).map(|n| n.addr.clone()))
            .collect()
    }

    /// The forwarded blocking reads running detached on this server (rulings M4c-Q84, Q85).
    #[must_use]
    pub fn detached_reads(&self) -> usize {
        crate::endpoints::DETACHED_MAX - self.0.detached.available_permits()
    }

    /// The writes served here that are in flight, each in a task of its own (rulings M4c-Q109,
    /// Q110).
    #[must_use]
    pub fn detached_writes(&self) -> usize {
        crate::endpoints::WRITES_MAX - self.0.writes.available_permits()
    }

    /// The writes holding an IP's slot on this server, served here or forwarded (rulings
    /// M4c-Q110 (amended), Q113).
    #[must_use]
    pub fn client_writes(&self) -> usize {
        self.0.write_slots.held()
    }

    /// The reads waiting in a blocking query on this server now.
    #[must_use]
    pub fn blocking_reads(&self) -> usize {
        self.0.blocking_reads.load(Ordering::Relaxed)
    }

    /// The free permits of the `0x04` listener budget ([`LISTENER_BUDGET`]).
    #[must_use]
    pub fn listener_budget_free(&self) -> usize {
        self.0.listener_budget.available_permits()
    }

    /// The free permits of the blocking lanes' reply budget
    /// ([`ServerOptions::blocking_reply_budget`]): a reply stays charged until written (ruling
    /// M4d-Q7).
    #[must_use]
    pub fn blocking_reply_budget_free(&self) -> usize {
        self.0.blocking_reply_budget.available_permits()
    }

    /// The free permits of [`RAFT_BUDGET`]: bytes of incoming Raft frames that may still be
    /// received.
    #[must_use]
    pub fn raft_budget_free(&self) -> usize {
        self.0.raft_budget.available_permits()
    }

    /// Whether this server hands its leadership over now (rulings M4c-Q139, M8-Q20).
    #[must_use]
    pub fn transferring(&self) -> bool {
        self.0.transfers.borrow().running
    }

    /// Waits while a leadership transfer runs (ruling M4d-Q82): an entry or a confirmation of the
    /// leadership would renew the followers' leases, and the next leader would not win. The one
    /// gate of everything the leader does on its own; client calls wait by [`Server::defers`]. A
    /// transfer ends within [`Server::longest_transfer`], and after one that fails none starts for
    /// as long (ruling M4d-Q87), so a waiter gets its turn.
    pub(crate) async fn unpaused(&self) {
        let mut transfers = self.0.transfers.subscribe();
        // The sender is in `self`, so this ends only when none runs.
        let _ = transfers.wait_for(|t| !t.running).await;
    }

    /// The `:authority` of each gRPC call served here, oldest first; the latest 64 only.
    #[must_use]
    pub fn grpc_authorities(&self) -> Vec<String> {
        self.0
            .grpc_authorities
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The `TransferLeader` calls this server relays to the leader now (ruling M4c-Q147).
    #[must_use]
    pub fn grpc_relays(&self) -> usize {
        crate::grpc_conn::RELAYS_MAX - self.0.grpc_relays.available_permits()
    }

    /// What the streams of `Subscribe` take here (ruling M10-Q11).
    #[must_use]
    pub fn subscriptions(&self) -> Subscriptions {
        self.0.views.subscriptions(self.0.subscribers.open())
    }

    /// The Raft group ID, once known (ruling M4d-Q94).
    #[doc(hidden)]
    #[must_use]
    pub fn group(&self) -> Option<[u8; GROUP_LEN]> {
        self.0.group.group().get()
    }

    /// The LAN tag `unsu_group` of this server now (ruling M4d-Q97): its group ID; zeros while it
    /// is a voter in its own effective membership and knows none; or no tag. A learner without an
    /// ID has none: cut off and pruned before it had the ID, it must be addable again.
    ///
    /// # Errors
    /// [`StartError::Raft`] when Raft stopped.
    pub(crate) async fn group_tag(&self) -> Result<Option<String>, StartError> {
        if let Some(id) = self.group() {
            return Ok(Some(group_hex(&id)));
        }
        let me = self.0.raft.metrics().borrow().id;
        // Not the metrics: they are empty until Raft's first round.
        let voter = self.0.raft.with_raft_state(move |st| {
            let members = st.membership_state.effective().membership();
            is_voter(members, me)
        });
        let voter = voter.await.map_err(|e| StartError::Raft(e.to_string()))?;
        Ok(voter.then(|| UNSET.to_owned()))
    }

    /// Whether the log proves that the group this server leads was never given an ID (ruling
    /// M4d-Q95): nothing is purged, there is no snapshot, and the machine, which has applied
    /// everything before the leader's own first entry, has met no `Group` entry. Once false it
    /// stays so. No server is added while it holds.
    pub(crate) fn group_open(&self) -> bool {
        // Before the metrics are borrowed.
        if self.0.machine.group_entry_seen() {
            return false;
        }
        let m = self.0.raft.metrics();
        let m = m.borrow();
        m.purged.is_none() && m.snapshot.is_none()
    }

    /// This server's node ID and the nodes of its effective membership.
    pub(crate) fn nodes(&self) -> (u128, BTreeMap<u128, BasicNode>) {
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let nodes = m.membership_config.membership().nodes();
        (m.id, nodes.map(|(id, n)| (*id, n.clone())).collect())
    }

    /// The session TTL timers armed here; 0 on followers (ruling M4d-Q49).
    #[doc(hidden)]
    #[must_use]
    pub fn session_timers(&self) -> usize {
        self.0.session_timers.len()
    }

    /// The session destroys this server's TTL timers proposed.
    #[doc(hidden)]
    #[must_use]
    pub fn session_expiries(&self) -> u64 {
        self.0.session_expiries.load(Ordering::SeqCst)
    }

    /// The nodes whose coordinate updates wait for the next flush; `None` while the buffer is
    /// inactive, that is unless the `coordinates` subsystem runs (rulings M4d-Q51, Q66).
    #[doc(hidden)]
    #[must_use]
    pub fn pending_coordinates(&self) -> Option<usize> {
        crate::coordinates::lock(&self.0.coordinates).len()
    }

    /// How long ago this server heard from its leader, 0 on the leader; `None` if it has not since it
    /// started.
    #[must_use]
    pub fn leader_contact(&self) -> Option<Duration> {
        let (known_leader, nanos) = self.contact_meta();
        let age = Duration::from_nanos(u64::try_from(nanos).unwrap_or_default());
        (known_leader || !age.is_zero()).then_some(age)
    }

    /// The time since the last accepted request of a leader; `None` before any (rulings M4c-Q62,
    /// M5-Q9).
    pub(crate) fn last_contact_age(&self) -> Option<Duration> {
        let last = *self
            .0
            .last_contact
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        last.map(|t| t.elapsed())
    }

    /// The time since the last accepted request of a leader, or since the Raft server started when
    /// there was none (ruling M4d-Q62).
    pub(crate) fn contact_age(&self) -> Duration {
        self.last_contact_age()
            .unwrap_or_else(|| self.0.raft_started.elapsed())
    }

    /// The `Status.RaftStats` reply (`rpc.md` §9.19; ruling M4d-Q52): openraft's
    /// `last_log_index` (0 when none) and `current_term`, and [`last_contact_text`]; from a leader
    /// without its quorum the time since that last answered (ruling M5-Q38).
    pub(crate) fn raft_stats(&self) -> RaftStats {
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let (leads, age) = self.heard(&m);
        RaftStats {
            last_contact: last_contact_text(leads, age),
            last_index: m.last_log_index.unwrap_or(0),
            last_term: m.current_term,
        }
    }

    /// The groups `consul` and `raft` of `Stats` in `/v1/agent/self` (http-api.md §9.13). `term` is
    /// the term of the last entry too, as in `Status.RaftStats` (ruling M4d-Q52), and what is
    /// applied here is what counts as committed: openraft's metrics have neither.
    #[must_use]
    pub fn stats(&self) -> BTreeMap<&'static str, BTreeMap<&'static str, String>> {
        // Before the metrics are borrowed.
        let leader_addr = self.leader_addr().unwrap_or_default();
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let (leads, age) = self.heard(&m);
        let membership = m.membership_config.membership();
        let voters: BTreeSet<u128> = membership.voter_ids().collect();
        let servers = membership.nodes().map(|(id, node)| {
            let suffrage = if voters.contains(id) {
                "Voter"
            } else {
                "Nonvoter"
            };
            let (id, address) = (uuid::Uuid::from_u128(*id), &node.addr);
            format!("{{Suffrage:{suffrage} ID:{id} Address:{address}}}")
        });
        let servers = servers.collect::<Vec<_>>().join(" ");
        let applied = m.last_applied.map_or(0, |id| id.index);
        let (snapshot_index, snapshot_term) = m
            .snapshot
            .map_or((0, 0), |id| (id.index, id.leader_id.term));
        let state = if leads { "Leader" } else { "Follower" };
        let peers = voters.iter().filter(|id| **id != m.id).count();
        let consul = [
            ("acl", "disabled".to_owned()), // M4-Q11
            ("bootstrap", self.0.config.bootstrap.to_string()),
            // As `/v1/catalog/datacenters`: its own alone.
            ("known_datacenters", "1".to_owned()),
            ("leader", leads.to_string()),
            ("leader_addr", leader_addr),
            ("server", "true".to_owned()),
        ];
        let raft = [
            ("applied_index", applied.to_string()),
            ("commit_index", applied.to_string()),
            ("fsm_pending", "0".to_owned()),
            ("last_contact", last_contact_text(leads, age)),
            ("last_log_index", m.last_log_index.unwrap_or(0).to_string()),
            ("last_log_term", m.current_term.to_string()),
            ("last_snapshot_index", snapshot_index.to_string()),
            ("last_snapshot_term", snapshot_term.to_string()),
            // unsu's own key: Consul has none for its store (RFT-006).
            ("log_store", "unsu-redb".to_owned()),
            ("latest_configuration", format!("[{servers}]")),
            ("latest_configuration_index", "0".to_owned()),
            ("num_peers", peers.to_string()),
            ("protocol_version", "3".to_owned()),
            ("protocol_version_max", "3".to_owned()),
            ("protocol_version_min", "0".to_owned()),
            ("snapshot_version_max", "1".to_owned()),
            ("snapshot_version_min", "0".to_owned()),
            ("state", state.to_owned()),
            ("term", m.current_term.to_string()),
        ];
        BTreeMap::from([("consul", consul.into()), ("raft", raft.into())])
    }

    /// Why the state machine halted, if it did (FSM-2, ruling M4c-Q26).
    #[must_use]
    pub fn halted(&self) -> Option<String> {
        self.0.halt.get().map(str::to_owned)
    }

    /// `Some(term)` while this server leads in `term` and has applied the term's first entry;
    /// `None` otherwise (ronin's leadership rule), and for good once it halted (ruling
    /// M4d-Q16). A term rather than a flag, so losing and regaining leadership between two
    /// looks is seen.
    #[must_use]
    pub fn leadership(&self) -> watch::Receiver<Option<u64>> {
        self.0.leadership.clone()
    }

    /// Whether this server has had, at some time since its start, all that the leader had when it was
    /// first asked, or has led (ruling M8-Q9). Before that, what it does not find can be there.
    #[must_use]
    pub fn caught_up(&self) -> bool {
        *self.0.caught_up.borrow()
    }

    /// The log index of the last user restore installed here since the start (ruling M4d-Q17).
    #[must_use]
    pub fn restores(&self) -> watch::Receiver<u64> {
        self.0.machine.restores()
    }

    /// Whether the Raft log or the vote holds anything (`server.md` §3 step 1, F3). A Raft that
    /// stopped counts as holding data, so it is never bootstrapped.
    pub async fn raft_data(&self) -> bool {
        self.0.raft.is_initialized().await.unwrap_or(true)
    }

    /// Initialises an empty Raft log with `voters`, node ID to `<member IP>:<port tag>`
    /// (`server.md` §3 step 5; rulings M4d-Q24, Q34). A log that holds anything is left alone,
    /// and so is one another server initialised first.
    ///
    /// # Errors
    /// [`StartError::Raft`] when openraft refuses otherwise, as when this server is not among
    /// `voters`.
    pub async fn initialize(&self, voters: BTreeMap<u128, String>) -> Result<(), StartError> {
        let members = voters
            .into_iter()
            .map(|(id, a)| (id, BasicNode::new(a)))
            .collect();
        initialize(&self.0.raft, members).await
    }

    /// Stops accepting, drains the RPC port for up to `performance.leave_drain_time` (ruling
    /// M4c-Q5), then shuts Raft down.
    pub async fn shutdown(self) {
        self.0.stop.cancel();
        let listening = self.listener().take();
        if let Some(listening) = listening {
            // The listener's task does not panic; a cancelled one has stopped too.
            let _ = listening.await;
        }
        // Before Raft stops: an install that ends now still gives the group ID. Raft would wait
        // for that install, too.
        self.0.raft_requests.close();
        self.0.raft_requests.wait().await;
        if let Err(e) = self.0.raft.shutdown().await {
            tracing::warn!("raft shutdown: {e}");
        }
    }
}

impl Drop for Inner {
    /// Dropping the last [`Server`] without [`Server::shutdown`] stops it the same way: the
    /// listener task holds only a weak reference. Each RPC call in progress holds
    /// a strong one, though, and new calls take one while any is held: with blocking reads kept
    /// open (an agent always has some, `rpc.md` §9.6) the drop may wait for as long as calls
    /// keep arriving. [`Server::shutdown`] is the reliable stop.
    fn drop(&mut self) {
        self.stop.cancel();
        let listening = self
            .listener
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let (raft, requests) = (self.raft.clone(), self.raft_requests.clone());
        // On the runtime the server runs on, wherever the last `Server` is dropped.
        self.runtime.spawn(async move {
            if let Some(listening) = listening {
                let _ = listening.await;
            }
            requests.close();
            requests.wait().await;
            // openraft warns of a second shutdown. Not `stop`: a `shutdown` dropped halfway has
            // set that, and Raft still runs.
            if raft.metrics().borrow().running_state.is_ok() {
                let _ = raft.shutdown().await;
            }
        });
    }
}

/// Opens the Raft log in `raft_dir`, or creates both.
///
/// # Errors
/// [`StartError::LogLost`] when there is a group ID but no log (ruling M4d-Q113): the log is
/// created, and its directory synced, before an ID is stored, so only a deleted log leaves that.
/// Also for a log of 0 bytes beside a group ID or a snapshot pair: no start leaves that, and redb
/// would begin it anew. Nothing is changed then.
fn open_log(raft_dir: &Path) -> Result<RedbLogStore<TypeConfig>, StartError> {
    let log = raft_dir.join("raft.redb");
    // The ID first: another process may be starting here, and it creates the log first.
    let there = |file: &Path| {
        // As `private_dir` names it.
        let named = |e: io::Error| io::Error::new(e.kind(), format!("{}: {e}", raft_dir.display()));
        file.try_exists().map_err(named)
    };
    if there(&raft_dir.join("group"))? && !there(&log)? {
        return Err(StartError::LogLost);
    }
    let is_empty = fs::metadata(&log).is_ok_and(|m| m.is_file() && m.len() == 0);
    if is_empty && (there(&raft_dir.join("group"))? || has_pair(&raft_dir.join("snapshots"))?) {
        return Err(StartError::LogLost);
    }
    private_dir(raft_dir)?;
    Ok(RedbLogStore::open(log)?)
}

/// The Raft group ID that the log in `data_dir` goes with: unknown beside a log that holds nothing,
/// so no vote, no entry and no purge mark. Keeps the node ID of `opts` ([`keep_node_id`]), whose
/// data that is.
///
/// # Errors
/// [`StartError::LogLost`] when there is a snapshot pair beside it (ruling M4d-Q113):
/// Raft saves its vote before it installs a snapshot, and its log before it builds one, so only
/// a lost log leaves that. Also when there is a group ID (ruling M4d-Q95), except for
/// [`Bootstrap::Single`]: a founder that died before it initialised Raft leaves one, and draws
/// another. Called before anything there is changed. Then those of [`keep_node_id`]; also when the
/// group file cannot be read.
async fn open_group(
    log: &mut RedbLogStore<TypeConfig>,
    data_dir: &Path,
    opts: &ServerOptions,
) -> Result<GroupFile, StartError> {
    let raft_dir = data_dir.join("raft");
    let configured = opts.config.node_id.is_some();
    let raft_error = |e: StorageError<u128>| StartError::Raft(e.to_string());
    let vote = log.read_vote().await.map_err(raft_error)?;
    // Its last log ID is the purge mark when the log is empty.
    let state = log.get_log_state().await.map_err(raft_error)?;
    if vote.unwrap_or_default() != Vote::default() || state.last_log_id.is_some() {
        keep_node_id(data_dir, configured, opts.node_id, true)?;
        return GroupFile::open(&raft_dir);
    }
    let named = opts.bootstrap != Bootstrap::Single && raft_dir.join("group").try_exists()?;
    if named || has_pair(&raft_dir.join("snapshots"))? {
        return Err(StartError::LogLost);
    }
    keep_node_id(data_dir, configured, opts.node_id, false)?;
    Ok(GroupFile::unknown(&raft_dir))
}

/// Runs the election timer of `server` (ruling M8-Q27): openraft's own is off. A server that leaves
/// or hands its leadership over calls no election and does not step down.
fn call_elections<K: Connector>(server: &Server, network: StreamNetworkFactory<TypeConfig, K>) {
    let inner = Arc::downgrade(&server.0);
    let may_elect = move || {
        inner.upgrade().is_some_and(|inner| {
            !inner.leaving.load(Ordering::SeqCst) && !inner.transfers.borrow().running
        })
    };
    let raft = server.0.raft.clone();
    let elections = kiyome_raft::elections(raft, network, may_elect, server.0.lost.clone());
    let halt = server.0.halt.clone();
    let elections = tokio::spawn(elections);
    tokio::spawn(halt_without(elections, server.metrics(), halt));
}

/// Halts the server when `elections` ends, or panics, while Raft runs: it would never call another
/// election, and nobody would know.
async fn halt_without(
    elections: JoinHandle<()>,
    metrics: watch::Receiver<RaftMetrics<u128, BasicNode>>,
    halt: HaltCell,
) {
    let ended = elections.await;
    if stopped(&metrics).is_none() {
        let why = ended.err().map(|e| format!(": {e}")).unwrap_or_default();
        // unsu text
        halt.set(format!("the election timer of this server ended{why}"));
    }
}

/// Initialises an empty log with the members of `opts.bootstrap` (ruling M4c-Q17).
async fn bootstrap(
    raft: &Raft<TypeConfig>,
    opts: &ServerOptions,
    group: &GroupFile,
    rng: &dyn Rng,
) -> Result<(), StartError> {
    let members: BTreeMap<u128, BasicNode> = match &opts.bootstrap {
        Bootstrap::None => return Ok(()),
        Bootstrap::Single => {
            // ruling: M4d-Q95 (a): on disk before the group exists.
            if !is_initialized(raft).await? {
                group.create(rng)?;
            }
            BTreeMap::from([(opts.node_id, BasicNode::new(&opts.rpc_addr))])
        }
        Bootstrap::Members(m) => m.iter().map(|(id, a)| (*id, BasicNode::new(a))).collect(),
    };
    initialize(raft, members).await
}

/// Initialises `raft` with `members` unless its log or vote holds anything. A log that stopped
/// being empty since the check is not an error: another server initialised this one first
/// (F3; ruling M4d-Q24).
async fn initialize(
    raft: &Raft<TypeConfig>,
    members: BTreeMap<u128, BasicNode>,
) -> Result<(), StartError> {
    if is_initialized(raft).await? {
        return Ok(());
    }
    match raft.initialize(members).await {
        Err(RaftError::APIError(InitializeError::NotAllowed(_))) | Ok(()) => Ok(()),
        Err(e) => Err(StartError::Raft(e.to_string())),
    }
}

async fn is_initialized(raft: &Raft<TypeConfig>) -> Result<bool, StartError> {
    let initialized = raft.is_initialized().await;
    initialized.map_err(|e| StartError::Raft(e.to_string()))
}

/// The leadership signal of [`Server::leadership`], following `raft`'s metrics until Raft
/// stops or the machine halts (ruling M4d-Q16); then `None`. Logs each new leader meanwhile, and
/// takes the time of each answer of a quorum.
fn leadership(
    raft: &Raft<TypeConfig>,
    mut halted: watch::Receiver<bool>,
    quorum_ack: Arc<QuorumAck>,
) -> watch::Receiver<Option<u64>> {
    let (tx, rx) = watch::channel(None);
    let mut metrics = raft.metrics();
    tokio::spawn(async move {
        let mut known = None;
        while !*halted.borrow() {
            let now = {
                let m = metrics.borrow_and_update();
                quorum_ack.age(&m);
                log_leader(&m, &mut known);
                leading(&m)
            };
            tx.send_if_modified(|was| std::mem::replace(was, now) != now);
            tokio::select! {
                changed = metrics.changed() => if changed.is_err() { break },
                // A halt is for good; a closed cell means the machine is gone.
                _ = halted.wait_for(|h| *h) => break,
            }
        }
        tx.send_replace(None);
    });
    rx
}

/// Logs the leader of `m`, once its address is known, when it is another one than `known`, the last
/// that was logged. After a start that can be the leader of the saved vote, who may be gone.
fn log_leader(m: &RaftMetrics<u128, BasicNode>, known: &mut Option<u128>) {
    let members = m.membership_config.membership();
    if let Some(id) = m.current_leader.filter(|id| Some(*id) != *known)
        && let Some(node) = members.get_node(&id)
    {
        *known = Some(id);
        // unsu text
        tracing::info!(leader = %uuid::Uuid::from_u128(id), address = ?logged(&node.addr), "new Raft leader");
    }
}

/// `LastContact` of `Status.RaftStats` (`rpc.md` §9.19): `0` on the leader, `never` before any
/// contact (ruling M4d-Q62, amended), else the Go duration since the last one.
pub(crate) fn last_contact_text(leads: bool, age: Option<Duration>) -> String {
    match (leads, age) {
        (true, _) => "0".to_owned(),
        (false, None) => "never".to_owned(),
        (false, Some(age)) => format_go(age),
    }
}

/// ronin's rule: a leader leads once the first entry of its term is applied.
pub(crate) fn leading(m: &RaftMetrics<u128, BasicNode>) -> Option<u64> {
    let applied_term = m.last_applied.map(|id| id.leader_id.term);
    (m.state == ServerState::Leader && applied_term == Some(m.current_term))
        .then_some(m.current_term)
}

/// Why a Raft membership change did not commit.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MembershipError {
    /// As for a proposal; [`ProposeError::LeaderChanged`] when the leadership was lost or the
    /// server stopped after the change was sent, so it is not sent again (ruling M4c-Q83).
    #[error(transparent)]
    Propose(#[from] ProposeError),
    /// openraft refused the change; the text `Operator.RaftRemovePeer*` answers.
    #[error("{0}")]
    Refused(&'static str),
}

impl Server {
    /// Adds `id` at `addr` as a learner, a non-voter (ruling M4d-Q20), and waits for the
    /// commit, not for the catch-up.
    ///
    /// # Errors
    /// [`MembershipError`]: not the leader, the leadership lost, a change in progress (F3), or
    /// no commit within the propose timeout, the wait for the membership lock included (ruling
    /// M4d-Q61).
    pub async fn add_nonvoter(&self, id: u128, addr: String) -> Result<(), MembershipError> {
        let raft = self.0.raft.clone();
        self.change(|| {
            Ok(Some(async move {
                raft.add_learner(id, BasicNode::new(addr), false).await
            }))
        })
        .await
    }

    /// Removes `id` from the membership: `RemoveVoters` for a voter, `RemoveNodes` for a
    /// learner, so it is not kept as a learner (rulings M4c-Q98, M4d-Q21). A node that is no
    /// member by the time the membership lock is held is not changed: another removal won.
    ///
    /// # Errors
    /// As [`Server::add_nonvoter`]; also the last voter.
    pub async fn remove_server(&self, id: u128) -> Result<(), MembershipError> {
        self.remove_server_if(id, || true).await
    }

    /// [`Server::remove_server`] if `still` holds once the membership lock is held (ruling
    /// M4d-Q83); otherwise nothing changes.
    pub(crate) async fn remove_server_if(
        &self,
        id: u128,
        still: impl FnOnce() -> bool,
    ) -> Result<(), MembershipError> {
        self.change(|| Ok(if still() { self.removal(id) } else { None }))
            .await
    }

    /// [`Server::remove_server`] for `Operator.RaftRemovePeer*`: refused with the in-progress
    /// text once another membership change has been under way for [`OTHER_CHANGE`], and as by a
    /// follower if this server leads no more after the wait. Dropped, it ends the wait, but not a
    /// change that has begun. `find` is how the caller found `id`. After the wait it may find
    /// another server, or `id` be somewhere else: neither is removed, and the text is the same.
    // ruling: M4d-Q61 (amended)
    pub(crate) async fn remove_server_now(
        &self,
        id: u128,
        find: impl Fn(&RaftMetrics<u128, BasicNode>) -> Option<u128>,
    ) -> Result<(), MembershipError> {
        // Of a shorter hold the same part: the call ends with it.
        let call = self.0.config.performance.rpc_hold_timeout;
        let until = tokio::time::Instant::now() + OTHER_CHANGE.min(call * 5 / 7);
        loop {
            let lock = Arc::clone(&self.0.membership_lock).lock_owned();
            let Ok(held) = tokio::time::timeout_at(until, lock).await else {
                return Err(MembershipError::Refused(IN_PROGRESS));
            };
            let leads = self.0.raft.metrics().borrow().state == ServerState::Leader;
            if !leads || self.defers(true) {
                return Err(ProposeError::NotLeader { leader: None }.into());
            }
            let found = find(&self.0.raft.metrics().borrow());
            let change = match self.removal(id) {
                // Another removal was faster.
                None if found.is_none() => return Ok(()),
                Some(change) if found == Some(id) => change,
                _ => return Err(MembershipError::Refused(IN_PROGRESS)),
            };
            let (this, deadline) = (
                self.clone(),
                tokio::time::Instant::now() + self.0.propose_timeout,
            );
            // ruling: M16-Q17: here, as the note does not go along into the task. No other change is
            // one that a client waits for.
            crate::propose::proposes();
            let task = tokio::spawn(async move {
                let _held = held;
                this.run_change(change, deadline).await
            });
            // It does not panic; the runtime stops.
            let lost = |_| Err(ProposeError::LeaderChanged { leader: None }.into());
            let done = task.await.unwrap_or_else(lost);
            // openraft can have one under way without the lock: of the leader before, or of a caller
            // that went away.
            let again = tokio::time::Instant::now() + Duration::from_millis(100);
            if done != Err(MembershipError::Refused(IN_PROGRESS)) || again > until {
                return done;
            }
            tokio::time::sleep_until(again).await;
        }
    }

    /// The change that removes `id`, or `None` when it is no member.
    fn removal(
        &self,
        id: u128,
    ) -> Option<impl Future<Output = ChangeResult> + Send + 'static + use<>> {
        let (member, voter) = self.membership_of(id);
        let ids = BTreeSet::from([id]);
        let change = if voter {
            ChangeMembers::RemoveVoters(ids)
        } else {
            ChangeMembers::RemoveNodes(ids)
        };
        let raft = self.0.raft.clone();
        member.then_some(async move { raft.change_membership(change, false).await })
    }

    /// Makes voters, in one `AddVoterIds` change, those of `judged` (node ID to the address they
    /// were judged at) that are learners at that address (rulings M4d-Q56, Q71). `judged` runs
    /// once the membership lock is held; none changes nothing.
    ///
    /// # Errors
    /// As [`Server::add_nonvoter`].
    pub(crate) async fn promote(
        &self,
        judged: impl FnOnce() -> BTreeMap<u128, String>,
    ) -> Result<(), MembershipError> {
        let raft = self.0.raft.clone();
        self.change(|| {
            let learners = judged();
            let ids: BTreeSet<u128> = {
                let metrics = self.0.raft.metrics();
                let m = metrics.borrow();
                let membership = m.membership_config.membership();
                let now: BTreeSet<u128> = membership.learner_ids().collect();
                learners
                    .iter()
                    .filter(|(id, addr)| {
                        now.contains(id)
                            && membership.get_node(id).is_some_and(|n| n.addr == **addr)
                    })
                    .map(|(id, _)| *id)
                    .collect()
            };
            Ok((!ids.is_empty()).then_some(async move {
                raft.change_membership(ChangeMembers::AddVoterIds(ids), false)
                    .await
            }))
        })
        .await
    }

    /// Whether another Raft member than `id` has address `addr`.
    pub(crate) fn address_taken(&self, id: u128, addr: &str) -> bool {
        let nodes = self.nodes().1;
        nodes
            .iter()
            .any(|(other, n)| *other != id && n.addr == addr)
    }

    /// The address the Raft configuration has this server at, if that is not the one it
    /// advertises.
    pub(crate) fn elsewhere(&self) -> Option<String> {
        let (me, mut nodes) = self.nodes();
        let old = nodes.remove(&me)?.addr;
        (old != self.0.rpc_addr).then_some(old)
    }

    /// Logs an ERROR when the Raft configuration has this server at another address than the one
    /// it advertises (ruling M4d-Q124). No refusal: one moved server mostly heals ([`Self::elsewhere`]).
    ///
    /// # Errors
    /// [`StartError::Raft`] when Raft stopped.
    pub(crate) async fn log_other_address(&self) -> Result<(), StartError> {
        let me = self.0.raft.metrics().borrow().id;
        // Not the metrics: they are empty until Raft's first round.
        let old = self.0.raft.with_raft_state(move |st| {
            let members = st.membership_state.effective().membership();
            members.get_node(&me).map(|n| n.addr.clone())
        });
        let old = old.await.map_err(|e| StartError::Raft(e.to_string()))?;
        if let Some(old) = old.filter(|old| *old != self.0.rpc_addr) {
            // unsu text
            tracing::error!(
                old = ?logged(&old),
                new = %self.0.rpc_addr,
                "the Raft configuration has this server at another address than the one it \
                 advertises. That is put right if it is the only server, or if it moved alone \
                 and the others are a quorum without it. Otherwise no leader may be elected: \
                 then start each moved server at its old address, and let one at a time leave \
                 before it moves"
            );
        }
        Ok(())
    }

    /// Sets the address of `id`, a learner or this server itself, to `addr` in place with
    /// `SetNodes`: no removal, the voters unchanged (rulings M4d-Q44 (c), Q124). openraft warns
    /// that `SetNodes` on a voter can split the cluster, so another voter is refused; this server
    /// knows its own address, and a leader's vote goes over no network. `SetNodes` adds or
    /// replaces: a node that is no member would be added back, so one is refused too. The checks
    /// run under the membership lock, so no promotion or removal of unsu's own comes between them
    /// and the change (ruling M4d-Q61). A joint membership stays joint.
    ///
    /// # Errors
    /// As [`Server::add_nonvoter`]; [`MembershipError::Refused`] for another voter, a node that
    /// is no member, or an address that another member has.
    pub(crate) async fn readdress(&self, id: u128, addr: String) -> Result<(), MembershipError> {
        let raft = self.0.raft.clone();
        self.change(|| {
            let (member, voter) = self.membership_of(id);
            // unsu text
            if voter && (id != self.nodes().0 || addr != self.0.rpc_addr) {
                return Err(MembershipError::Refused("a voter's address is not changed"));
            }
            if !member {
                return Err(MembershipError::Refused(
                    "not a member of the Raft configuration",
                ));
            }
            if self.address_taken(id, &addr) {
                return Err(MembershipError::Refused(ADDRESS_TAKEN));
            }
            let nodes = BTreeMap::from([(id, BasicNode::new(addr))]);
            Ok(Some(async move {
                raft.change_membership(ChangeMembers::SetNodes(nodes), true)
                    .await
            }))
        })
        .await
    }

    /// Finishes a joint membership a lost leader left behind (ruling M4c-Q109's uniform step):
    /// one change that adds no voter takes it to its new voters, and drops the removed ones as
    /// [`Server::remove_server`] does. A uniform membership is not changed. A server that it
    /// drops may have come back since, so every member is reconciled at once.
    ///
    /// # Errors
    /// As [`Server::add_nonvoter`].
    pub(crate) async fn finish_joint(&self) -> Result<(), MembershipError> {
        let sets = || {
            let metrics = self.0.raft.metrics();
            let m = metrics.borrow();
            m.membership_config.membership().get_joint_config().clone()
        };
        let joint = || sets().len() > 1;
        // The usual case does not wait for the lock.
        if !joint() {
            return Ok(());
        }
        let raft = self.0.raft.clone();
        let mut open = None;
        self.change(|| {
            open = Some(sets()).filter(|sets| sets.len() > 1);
            Ok(open.is_some().then_some(async move {
                raft.change_membership(ChangeMembers::AddVoterIds(BTreeSet::new()), false)
                    .await
            }))
        })
        .await?;
        if let Some([old, new]) = open.as_deref() {
            let names = |a: &BTreeSet<u128>, b| {
                let ids = a
                    .difference(b)
                    .map(|id| uuid::Uuid::from_u128(*id).to_string());
                ids.collect::<Vec<_>>().join(", ")
            };
            // unsu text
            tracing::info!(
                added = names(new, old),
                removed = names(old, new),
                "finished a change of the Raft voters that an earlier leader had begun"
            );
            self.0.reconcile_kick.notify_one();
        }
        Ok(())
    }

    /// Whether `id` is a member, and a voter, of the membership now.
    fn membership_of(&self, id: u128) -> (bool, bool) {
        let metrics = self.0.raft.metrics();
        let m = metrics.borrow();
        let membership = m.membership_config.membership();
        let voter = membership.voter_ids().any(|v| v == id);
        (membership.get_node(&id).is_some(), voter)
    }

    /// Waits for at most `performance.leave_drain_time` until this server, which has left the
    /// gossip pools, is out of the membership, and serves Raft meanwhile: with two servers its
    /// vote commits its removal (ruling M4d-Q107). Whether it is out; the entry that removes it
    /// may never reach it. While it leads nobody removes it, so that ends the wait.
    pub(crate) async fn removed(&self) -> bool {
        let wait = self.0.config.performance.leave_drain_time;
        self.wait_for(tokio::time::Instant::now() + wait, |m| {
            let member = m.membership_config.membership().get_node(&m.id).is_some();
            (!member || m.state == ServerState::Leader).then_some(!member)
        })
        .await
        .unwrap_or(false)
    }

    /// Says what the operator has to know when [`Server::removed`] was false: a leader stops
    /// sending to a server that it has removed, but the entry often does not reach that server.
    pub(crate) fn log_unseen_removal(&self) {
        let (leads, alone) = {
            let m = self.0.raft.metrics();
            let m = m.borrow();
            let mut voters = m.membership_config.membership().voter_ids();
            (m.state == ServerState::Leader, voters.all(|v| v == m.id))
        };
        if alone {
            return; // Nobody could remove it.
        }
        let late = 4 * raft_timings(&self.0.config).0.heartbeat_ms;
        // unsu texts
        if leads || self.contact_age() < Duration::from_millis(late) {
            tracing::warn!(
                "this server has left, but is probably still in the Raft configuration: ask \
                 another server (operator raft list-peers) before its data is deleted"
            );
        } else {
            tracing::info!(
                "this server cannot tell whether it is out of the Raft configuration: ask another \
                 server (operator raft list-peers) before its data is deleted"
            );
        }
    }

    /// The membership lock (ruling M4d-Q61).
    #[doc(hidden)]
    #[must_use]
    pub fn membership_lock(&self) -> &tokio::sync::Mutex<()> {
        &self.0.membership_lock
    }

    /// Asks the `autopilot` subsystem to prune the dead learners at once (`server.md` §9.1);
    /// dead voters wait for its tick (ruling M4d-Q72 (b)).
    pub(crate) fn kick_autopilot(&self) {
        self.0.autopilot_kick.notify_one();
    }

    /// Waits for the end of a leadership transfer (ruling M4d-Q82) and for the membership lock,
    /// then runs `make`'s check and its change under it; `None` changes nothing. The wait for
    /// the lock counts toward the propose timeout (ruling M4d-Q61), the one for the transfer
    /// does not.
    async fn change<F>(
        &self,
        make: impl FnOnce() -> Result<Option<F>, MembershipError>,
    ) -> Result<(), MembershipError>
    where
        F: Future<Output = ChangeResult> + Send + 'static,
    {
        let (deadline, _held) = loop {
            self.unpaused().await;
            let deadline = tokio::time::Instant::now() + self.0.propose_timeout;
            let lock = self.0.membership_lock.lock();
            let Ok(held) = tokio::time::timeout_at(deadline, lock).await else {
                return Err(ProposeError::Timeout.into());
            };
            // A transfer that began meanwhile is waited for without the lock.
            if !self.transferring() {
                break (deadline, held);
            }
        };
        match make()? {
            Some(change) => self.run_change(change, deadline).await,
            None => Ok(()),
        }
    }

    /// Runs the membership change `change` in a task of its own, so the uniform step follows
    /// the joint one even when the caller goes away; only `shutdown` stops it (ruling M4c-Q109).
    /// The caller waits for it until `deadline` ([`ProposeError::Timeout`]).
    async fn run_change(
        &self,
        change: impl Future<Output = ChangeResult> + Send + 'static,
        deadline: tokio::time::Instant,
    ) -> Result<(), MembershipError> {
        let stop = self.0.stop.clone();
        let task = tokio::spawn(async move { stop.run_until_cancelled(change).await });
        let changed = |leader| MembershipError::Propose(ProposeError::LeaderChanged { leader });
        // A leader without a quorum stays leader for a while (M4c-Q30, M8-Q27), so the caller waits
        // at most the propose timeout; the task goes on and may still commit.
        let Ok(done) = tokio::time::timeout_at(deadline, task).await else {
            return Err(ProposeError::Timeout.into());
        };
        match done {
            Ok(Some(Ok(_))) => Ok(()),
            // ruling: M4c-Q83: it may have been appended, so it is not sent again; at shutdown
            // too (ruling M4c-Q110).
            Ok(None) | Err(_) => Err(changed(None)),
            Ok(Some(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))))) => {
                Err(changed(f.leader_node.map(|n| n.addr)))
            }
            Ok(Some(Err(RaftError::APIError(ClientWriteError::ChangeMembershipError(e))))) => {
                Err(MembershipError::Refused(membership_refusal(&e)))
            }
            Ok(Some(Err(e))) => Err(ProposeError::Raft(e.to_string()).into()),
        }
    }
}

/// What a membership change answers.
type ChangeResult = Result<ClientWriteResponse<TypeConfig>, ChangeRaftError>;

/// Why a member is not added or moved (rulings M4d-Q44, Q124). unsu text
pub(crate) const ADDRESS_TAKEN: &str = "another Raft member has its address";
/// How long an operator's removal waits for another change (unsu value).
// ruling: M4d-Q61 (amended)
const OTHER_CHANGE: Duration = Duration::from_secs(5);
/// unsu text: a change is in progress, in openraft or under the membership lock.
pub(crate) const IN_PROGRESS: &str = "a Raft configuration change is in progress; try again";
/// openraft's answer to a membership change.
type ChangeRaftError = RaftError<u128, ClientWriteError<u128, BasicNode>>;

/// The text of a membership change openraft refused; `rpc.md` §9.17 p records none.
fn membership_refusal(e: &ChangeMembershipError<u128>) -> &'static str {
    match e {
        ChangeMembershipError::InProgress(_) => IN_PROGRESS,
        // unsu text
        ChangeMembershipError::EmptyMembership(_) => {
            "cannot remove the last voter of the Raft configuration"
        }
        // unsu text
        ChangeMembershipError::LearnerNotFound(_) => "the server left the Raft configuration",
    }
}

/// Why the Raft of `metrics` stopped, or `None` while it runs.
pub(crate) fn stopped(
    metrics: &watch::Receiver<RaftMetrics<u128, BasicNode>>,
) -> Option<Fatal<u128>> {
    // A core that panics says nothing, but its sender is gone.
    let gone = metrics.has_changed().is_err();
    let ended = metrics.borrow().running_state.clone().err();
    ended.or_else(|| gone.then_some(Fatal::Panicked))
}

impl Endpoints for Server {
    fn call(
        &self,
        request: Request,
        body: Body,
        peer: SocketAddr,
        forwarded: bool,
    ) -> impl Future<Output = ChargedReply> + Send {
        self.handle(request, body, peer, forwarded)
    }

    fn takes(&self, to: &Target) -> bool {
        self.takes(to)
    }
}

#[cfg(test)]
mod tests {
    use kiyome_raft::network::{Envelope, Request, write_frame};
    use kiyome_raft::openraft::raft::{AppendEntriesRequest, VoteRequest};
    use kiyome_raft::openraft::{
        CommittedLeaderId, Entry, EntryPayload, LogId, Membership, StoredMembership,
    };
    use tokio::io::AsyncWriteExt as _;
    use unsu_state::KvRead as _;

    use super::*;
    use crate::raft::{LogEntry, set_install_delay, set_restore_delay, set_sync_dir_fails};
    use crate::support::{
        Cluster, Opts, PORT, addr, config, env, heal, host, install, isolate, kv_set, node_id,
        read_all, sim, wait_until,
    };

    fn mode(path: &Path) -> u32 {
        fs::symlink_metadata(path).unwrap().permissions().mode() & 0o777
    }

    // req: RFT-004
    #[tokio::test]
    async fn a_server_halts_when_its_election_timer_ends_while_raft_runs() {
        // ruling: M8-Q27
        let (raft, metrics) = watch::channel(RaftMetrics::new_initial(1));
        let halt = HaltCell::default();
        halt_without(tokio::spawn(async {}), metrics.clone(), halt.clone()).await;
        assert_eq!(halt.get(), Some("the election timer of this server ended"));

        let halt = HaltCell::default();
        halt_without(
            tokio::spawn(async { panic!("why") }),
            metrics.clone(),
            halt.clone(),
        )
        .await;
        let why = halt.get().unwrap();
        assert!(why.contains("ended: ") && why.contains("panicked"), "{why}");

        // As in each shutdown.
        raft.send_modify(|m| m.running_state = Err(Fatal::Stopped));
        let halt = HaltCell::default();
        halt_without(tokio::spawn(async {}), metrics, halt.clone()).await;
        assert_eq!(halt.get(), None);
    }

    // req: SEC-004
    #[test]
    fn a_file_is_written_aside_without_following_a_link() {
        let tmp = tempfile::tempdir().unwrap();
        let elsewhere = tmp.path().join("elsewhere");
        fs::write(&elsewhere, "untouched").unwrap();
        for name in ["node-id", "group"] {
            let file = tmp.path().join(name);
            let aside = tmp.path().join(format!("{name}.tmp"));
            std::os::unix::fs::symlink(&elsewhere, &aside).unwrap();
            write_aside(&file, b"first").unwrap();
            assert_eq!(fs::read(&elsewhere).unwrap(), b"untouched");
            assert!(!file.is_symlink());
            // Left by a crash, with a mode of its own.
            fs::write(&aside, "stale").unwrap();
            fs::set_permissions(&aside, fs::Permissions::from_mode(0o644)).unwrap();
            write_aside(&file, b"second").unwrap();
            assert_eq!(fs::read(&file).unwrap(), b"second");
            assert_eq!(mode(&file), 0o600);
            assert!(!aside.exists());
        }
    }

    // req: SEC-004
    #[test]
    fn a_directory_of_another_user_is_warned_about() {
        let dir = Path::new("/d/raft");
        for (owner, me, warned) in [(0, 0, false), (7, 7, false), (7, 0, true), (0, 7, true)] {
            let text = of_another(dir, owner, me);
            assert_eq!(text.is_some(), warned, "{owner} {me}");
            let want = format!("/d/raft belongs to user {owner}, ");
            assert!(text.is_none_or(|t| t.starts_with(&want)));
        }
    }

    // req: SEC-004
    #[test]
    fn an_existing_raft_directory_is_tightened() {
        let tmp = tempfile::tempdir().unwrap();
        let [raft, target, link] = ["raft", "target", "link"].map(|n| tmp.path().join(n));
        for dir in [&raft, &target] {
            fs::create_dir(dir).unwrap();
            fs::set_permissions(dir, fs::Permissions::from_mode(0o755)).unwrap();
        }
        drop(open_log(&raft).unwrap());
        assert_eq!(mode(&raft), 0o700);
        // As for `serf/`: no mode change reaches the target of a link.
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let e = open_log(&link).err().unwrap();
        assert!(e.to_string().contains("is a symlink"), "{e}");
        assert_eq!(mode(&target), 0o755);
        assert_eq!(fs::read_dir(&target).unwrap().count(), 0);
    }

    // req: RFT-001
    #[test]
    fn a_leader_is_logged_once_until_another_leads() {
        let nodes = |ids: &[u128]| {
            let nodes = ids.iter().map(|&i| (i, BasicNode::new(format!("s{i}"))));
            let nodes: BTreeMap<_, _> = nodes.collect();
            let voters = nodes.keys().copied().collect();
            StoredMembership::new(None, Membership::new(vec![voters], nodes))
        };
        let logs = crate::support::capture::Logs::default();
        let seen = logs.clone();
        tracing::subscriber::with_default(logs, || {
            let mut known = None;
            // The leader and the members, and whether that is a line.
            for (leader, members, line) in [
                (None, &[1, 2][..], false),
                // Its address comes with the log.
                (Some(1), &[], false),
                (Some(1), &[1, 2], true),
                (Some(1), &[1, 2, 3], false),
                (None, &[1, 2], false),
                (Some(1), &[1, 2], false),
                (Some(2), &[1, 2], true),
                (Some(1), &[1, 2], true),
            ] {
                let before = seen.lines().len();
                let mut m = RaftMetrics::new_initial(9);
                m.current_leader = leader;
                m.membership_config = Arc::new(nodes(members));
                log_leader(&m, &mut known);
                let new = seen.lines().split_off(before);
                assert_eq!(new.len(), usize::from(line), "{leader:?} {members:?}");
                if let (Some(l), Some(id)) = (new.first(), leader) {
                    let id = uuid::Uuid::from_u128(id);
                    assert!(l.contains(&format!("leader={id}")), "{l}");
                    assert!(l.contains(&format!("address=\"s{}\"", id.as_u128())), "{l}");
                }
            }
        });
    }

    // req: RFT-004
    #[test]
    fn a_raft_directory_that_is_none_is_named() {
        let tmp = tempfile::tempdir().unwrap();
        let [file, around] = ["file", "around"].map(|n| tmp.path().join(n));
        fs::write(&file, "").unwrap();
        std::os::unix::fs::symlink(&around, &around).unwrap();
        for raft in [file, around] {
            let e = open_log(&raft).err().unwrap().to_string();
            assert!(e.contains(&format!("{}", raft.display())), "{e}");
        }
    }

    // req: RFT-003, FSM-3
    #[test]
    fn a_new_raft_directory_and_its_log_are_synced_before_raft_starts() {
        // The vote and the log are gone if a power loss takes back the entry of `raft.redb`, or
        // of `raft/` itself.
        let mut sim = sim(10);
        sim.client("s1", async move {
            for name in ["raft.redb", "raft", "node-id"] {
                let tmp = tempfile::tempdir()?;
                let ids = kiyome_testkit::SeqIdGen::default();
                let opts = ServerOptions::from_config(config(tmp.path(), "", ""), &ids)?;
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                set_sync_dir_fails(Some(name));
                let r = Server::start(kiyome_rpc::TurmoilNet, listener, opts, env(1)).await;
                set_sync_dir_fails(None);
                let e = r.err().map(|e| e.to_string());
                assert_eq!(e.as_deref(), Some("data_dir: sync refused"), "{name}");
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-003, FSM-3
    #[test]
    fn a_crash_inside_an_install_leaves_a_server_that_starts_again() {
        // ruling: M4d-Q84: the log is purged only once the installed pair is published.
        let mut sim = sim(300);
        let opts = Opts {
            hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 3, &opts);
        let cc = c.clone();
        sim.client("test", async move {
            c.started().await?;
            let leader = c.wait_leader(&c.all()).await?;
            let lag = c.all().into_iter().find(|i| *i != leader).unwrap();
            let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != lag).collect();
            isolate(lag, &rest);
            for i in 0..50 {
                c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                    .await?;
            }
            c.purged_past(&rest, lag).await?;
            // Its log ends here; only an installed snapshot can take it further.
            let last = c.server(lag).unwrap().metrics().borrow().last_log_index;
            // Longer than the test: the install starts and never publishes.
            set_install_delay(Duration::from_hours(1));
            heal(lag, &rest);
            wait_until("an install", || {
                let applied = c.server(lag).and_then(|s| s.0.machine.applied());
                applied.map(|id| id.index) > last
            })
            .await?;
            // Time for a purge that did not wait.
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(std::fs::read_dir(c.snapshots(lag))?.count(), 0);
            c.crash(lag);
            wait_until("crash", || !c.running().contains(&lag)).await?;
            set_install_delay(Duration::ZERO);
            c.restart(lag);
            c.started().await?;
            let data = c.converged(&c.all()).await?;
            assert!(data.kv_get("k49").0.is_some());
            Ok(())
        });
        cc.run(&mut sim);
    }

    /// Sends host 1 `request` behind group ID `id`, and waits for no answer.
    async fn send(
        id: [u8; GROUP_LEN],
        target: u128,
        request: Request<TypeConfig>,
    ) -> crate::support::Result<turmoil::net::TcpStream> {
        let mut io = turmoil::net::TcpStream::connect(addr(1)).await?;
        io.write_all(&[&[0x55], &id[..]].concat()).await?;
        write_frame(&mut io, &Envelope { target, request }).await?;
        Ok(io)
    }

    /// A vote request of node 8 in term 5000, which no election here reaches.
    fn late_vote() -> Request<TypeConfig> {
        let last = LogId::new(CommittedLeaderId::new(5, 7), 9);
        Request::Vote(VoteRequest::new(Vote::new(5000, 8), Some(last)))
    }

    fn joiner() -> Opts {
        Opts {
            no_bootstrap: true,
            ..Opts::default()
        }
    }

    // req: RFT-004
    #[test]
    fn an_install_past_the_client_timeout_still_gives_the_id() {
        // ruling: M4d-Q96 (amended): a large state takes minutes, and the server would refuse a
        // leader that its new membership does not name.
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 1, &joiner());
        sim.client("test", async move {
            c.started().await?;
            let s = c.server(1).unwrap();
            let me = s.metrics().borrow().id;
            let deadline = s.0.config.limits.rpc_client_timeout;
            let free = s.raft_budget_free();
            set_install_delay(deadline * 2);
            let id = [0x61; GROUP_LEN];
            let snapshot = Request::Snapshot(install(7, 5, 9, &[me, 8]));
            let mut io = send(id, me, snapshot).await?;
            let mut waiter = send(id, me, late_vote()).await?;
            // The connection ends without an answer; the install still holds its budget.
            assert_eq!(read_all(&mut io).await.0, b"");
            assert_eq!(read_all(&mut waiter).await.0, b"");
            assert_eq!(s.group(), None);
            assert!(s.raft_budget_free() < free);
            tokio::time::sleep(deadline * 2).await;
            set_install_delay(Duration::ZERO);
            assert_eq!(s.group(), Some(id));
            // The request that still waited at its deadline has not run.
            assert!(s.metrics().borrow().current_term < 5000);
            assert_eq!(s.raft_budget_free(), free);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004
    #[test]
    fn a_stop_during_an_install_waits_for_the_id() {
        // ruling: M4d-Q96 (amended): else the next start is a voter that refuses its leader.
        // Shorter and longer than the listener waits for its connections.
        for drains in [0.4, 4.0] {
            let mut sim = crate::support::sim(300);
            let c = Cluster::start(&mut sim, 1, &joiner());
            sim.client("test", async move {
                c.started().await?;
                let s = c.take(1).unwrap();
                let me = s.metrics().borrow().id;
                let file = c.dir(1).join("raft/group");
                set_install_delay(s.0.config.performance.leave_drain_time.mul_f32(drains));
                let metrics = s.metrics();
                let id = [0x61; GROUP_LEN];
                let snapshot = Request::Snapshot(install(7, 5, 9, &[me, 8]));
                let io = send(id, me, snapshot).await?;
                let waiter = send(id, me, late_vote()).await?;
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert!(!file.exists());
                s.shutdown().await;
                set_install_delay(Duration::ZERO);
                assert_eq!(
                    std::fs::read_to_string(file)?,
                    format!("{}\n", "61".repeat(16))
                );
                // The stop ended the wait of the other request.
                assert!(metrics.borrow().current_term < 5000);
                drop((io, waiter));
                Ok(())
            });
            sim.run().unwrap();
        }
    }

    // req: RFT-004
    #[test]
    fn no_frame_of_another_group_runs_during_a_first_install() {
        // ruling: M4d-Q96 (amended): the check of a frame, Raft and the ID it gives are one step.
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &joiner());
        sim.client("test", async move {
            c.started().await?;
            let s = c.server(1).unwrap();
            let me = s.metrics().borrow().id;
            let (ours, theirs) = ([0x61; GROUP_LEN], [0x72; GROUP_LEN]);
            // `me` is a learner in it.
            let mut snapshot = install(7, 5, 9, &[7, 8]);
            let last = snapshot.meta.last_log_id;
            let nodes = [7, 8, me].map(|id| (id, BasicNode::new("s1:8300")));
            let voters = vec![[7, 8].into()];
            let members = Membership::new(voters, BTreeMap::from(nodes));
            snapshot.meta.last_membership = StoredMembership::new(last, members);
            set_install_delay(Duration::from_secs(5));
            let mut first = send(ours, me, Request::Snapshot(snapshot)).await?;
            tokio::time::sleep(Duration::from_secs(1)).await;
            let append = AppendEntriesRequest {
                vote: Vote::new_committed(9, 9),
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: None,
            };
            let mut others = Vec::new();
            for request in [
                Request::Vote(VoteRequest::new(Vote::new(9, 9), last)),
                Request::Append(append),
                Request::Snapshot(install(9, 9, 20, &[9, 8])),
            ] {
                others.push(send(theirs, me, request).await?);
            }
            assert_ne!(read_all(&mut first).await.0, b"");
            set_install_delay(Duration::ZERO);
            for mut io in others {
                assert_eq!(read_all(&mut io).await.0, b"");
            }
            assert_eq!(s.group(), Some(ours));
            let m = s.metrics().borrow().clone();
            assert_eq!((m.vote, m.snapshot), (Vote::new_committed(5, 7), last));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004
    #[test]
    fn a_learner_behind_its_committed_log_serves_only_its_leader() {
        // ruling: M4d-Q96 (amended): the backlog can hold the `Group` entry, and nothing keeps it
        // from giving the ID between the check of a frame and its Raft call.
        let (ours, theirs, none) = ([0x61; GROUP_LEN], [0x72; GROUP_LEN], [0; GROUP_LEN]);
        for (named, voter) in [(true, false), (false, false), (false, true)] {
            let mut sim = crate::support::sim(60);
            let c = Cluster::start(&mut sim, 1, &joiner());
            let logs = crate::support::capture::Logs::default();
            let lines = logs.clone();
            sim.client("test", async move {
                c.started().await?;
                let s = c.server(1).unwrap();
                let me = s.metrics().borrow().id;
                let nodes = [7, 8, me].map(|id| (id, BasicNode::new("s1:8300")));
                let mut voters = BTreeSet::from([7, 8]);
                voters.extend(voter.then_some(me));
                let members = Membership::new(vec![voters], BTreeMap::from(nodes));
                let bytes = crate::support::archive_with(5, &[("k".into(), b"v".to_vec())]);
                let (id, len) = (1, bytes.len() as u64);
                let last = if named {
                    LogEntry::Group { id: ours }
                } else {
                    LogEntry::Restore { id, len }
                };
                let part = LogEntry::RestorePart {
                    id,
                    offset: 0,
                    bytes,
                };
                let entries: Vec<Entry<TypeConfig>> = [
                    EntryPayload::Membership(members),
                    EntryPayload::Normal(part),
                    // Applied for as long as the test says.
                    EntryPayload::Normal(LogEntry::Restore { id, len }),
                    EntryPayload::Normal(last),
                ]
                .into_iter()
                .zip(0..)
                .map(|(payload, i)| Entry {
                    log_id: LogId::new(CommittedLeaderId::new(5, 7), i),
                    payload,
                })
                .collect();
                let last = entries.last().map(|e| e.log_id);
                let leader = Vote::new_committed(5, 7);
                let append = |vote, prev_log_id, entries| {
                    Request::Append(AppendEntriesRequest {
                        vote,
                        prev_log_id,
                        entries,
                        leader_commit: last,
                    })
                };
                let answered = async |id, request| {
                    let mut io = send(id, me, request).await?;
                    crate::support::Result::Ok(!read_all(&mut io).await.0.is_empty())
                };
                let applied = || s.0.machine.applied();
                set_restore_delay(Duration::from_secs(5));
                assert!(answered(none, append(leader, None, entries)).await?);
                assert!(applied() < last);
                if voter {
                    // Left out, so that elections go on.
                    let vote = VoteRequest::new(Vote::new(6, 8), last);
                    assert!(answered(none, Request::Vote(vote)).await?);
                    assert!(applied() < last);
                    set_restore_delay(Duration::ZERO);
                    return Ok(());
                }
                // With another ID, and without one.
                for id in [theirs, none] {
                    for request in [
                        Request::Vote(VoteRequest::new(Vote::new(9, 9), last)),
                        append(Vote::new_committed(9, 9), last, Vec::new()),
                        Request::Snapshot(install(9, 9, 20, &[9, 8])),
                    ] {
                        assert!(!answered(id, request).await?);
                    }
                }
                assert!(answered(none, append(leader, last, Vec::new())).await?);
                assert_eq!(s.metrics().borrow().vote, leader);
                assert!(applied() < last);
                set_restore_delay(Duration::ZERO);
                wait_until("the backlog", || applied() == last).await?;
                assert_eq!(s.group(), named.then_some(ours));
                // Without an ID it may be joining the other group.
                let vote = Request::Vote(VoteRequest::new(Vote::new(9, 9), last));
                assert_eq!(answered(theirs, vote).await?, !named);
                Ok(())
            });
            tracing::subscriber::with_default(logs, || sim.run()).unwrap();
            // Until the ID is known, no line calls the frames foreign.
            let refused = |l: &&String| l.contains("Raft connection") && l.contains("refused");
            let lines = lines.lines();
            assert_eq!(lines.iter().filter(refused).count(), usize::from(named));
        }
    }

    // req: RFT-004
    #[test]
    fn a_founder_whose_start_failed_behind_its_id_starts_again() {
        // ruling: M4d-Q95: the ID is on disk and Raft holds nothing, as after a failed
        // `initialize`. The founder draws another one; any other start may have forgotten its vote.
        let mut sim = sim(60);
        sim.client("s1", async move {
            for bootstrap in [true, false] {
                let tmp = tempfile::tempdir()?;
                let file = tmp.path().join("raft/group");
                let start = async |bootstrap: bool, i| {
                    let cfg = config(tmp.path(), "", &format!("bootstrap = {bootstrap}"));
                    let ids = kiyome_testkit::SeqIdGen::default();
                    let opts = ServerOptions::from_config(cfg, &ids)?;
                    let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                    Server::start(kiyome_rpc::TurmoilNet, listener, opts, env(i)).await
                };
                set_sync_dir_fails(Some("group"));
                let failed = start(true, 1).await;
                set_sync_dir_fails(None);
                assert!(matches!(failed, Err(StartError::Io(_))), "{failed:?}");
                let left = std::fs::read_to_string(&file)?;
                // The dropped Raft lets go of its log.
                tokio::time::sleep(Duration::from_secs(1)).await;
                let next = start(bootstrap, 2).await;
                let now = std::fs::read_to_string(&file)?;
                if !bootstrap {
                    assert!(matches!(next, Err(StartError::LogLost)), "{next:?}");
                    assert_eq!(now, left);
                    return Ok(());
                }
                let s = next?;
                assert!(s.raft_data().await);
                assert_ne!(now, left);
                assert_eq!(now, format!("{}\n", group_hex(&s.group().unwrap())));
                s.shutdown().await;
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004, FSM-2
    #[test]
    fn a_halt_ends_leadership_while_raft_still_runs() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let (halt, halted) = watch::channel(false);
            let lead = leadership(&s.0.raft, halted, Arc::clone(&s.0.quorum_ack));
            wait_until("leadership", || lead.borrow().is_some()).await?;
            halt.send_replace(true);
            wait_until("no leadership", || lead.borrow().is_none()).await?;
            // Only the watch ended it: this Raft still leads, and the machine never halted.
            assert_eq!(s.metrics().borrow().state, ServerState::Leader);
            assert!(s.halted().is_none());
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn readdress_waits_for_a_promotion_in_flight() {
        use crate::support::{NodeOpts, node_uuid};

        let mut sim = sim(120);
        // server.md §9.5: s4 joins after autopilot's young window (30 s from the
        // establishment), and needs 30 s of stability, so autopilot does not promote it while
        // the test holds the lock.
        let opts = NodeOpts {
            n: 3,
            hcl: "autopilot {\n  server_stabilization_time = \"30s\"\n}".into(),
            start_after: vec![
                Duration::ZERO,
                Duration::ZERO,
                Duration::ZERO,
                Duration::from_secs(40),
            ],
            ..NodeOpts::default()
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        c.add_node(&mut sim, &opts);
        sim.client("test", async move {
            c.started().await?;
            let id = node_uuid(4).as_u128();
            let mut leader = None;
            wait_until("s4 is a learner", || {
                leader = c.leader(&c.all()).and_then(|l| c.server(l));
                leader.as_ref().is_some_and(|s| {
                    let m = s.metrics();
                    let m = m.borrow();
                    m.membership_config
                        .membership()
                        .learner_ids()
                        .any(|l| l == id)
                })
            })
            .await?;
            let s = leader.unwrap();
            let held = s.membership_lock().lock().await;
            assert_eq!(s.membership_of(id), (true, false));
            let promote = tokio::spawn({
                let s = s.clone();
                let at = s
                    .view()
                    .nodes
                    .into_iter()
                    .find(|n| n.id == id)
                    .unwrap()
                    .addr;
                async move { s.promote(|| BTreeMap::from([(id, at)])).await }
            });
            tokio::time::sleep(Duration::from_millis(10)).await;
            let readdress = tokio::spawn({
                let s = s.clone();
                async move { s.readdress(id, "192.0.2.9:8300".into()).await }
            });
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(!promote.is_finished() && !readdress.is_finished());
            // ruling M4d-Q61: tokio's `Mutex` is FIFO, so the promotion runs first and the
            // readdress sees a voter.
            drop(held);
            promote.await??;
            assert_eq!(
                readdress.await?,
                Err(MembershipError::Refused("a voter's address is not changed"))
            );
            assert_eq!(s.membership_of(id), (true, true));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn an_operators_removal_waits_for_a_change_without_the_lock() {
        // ruling: M4d-Q61 (amended): one whose caller went away, or of the leader before.
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            c.converged(&c.all()).await?;
            let s = c.server(l).unwrap();
            let others: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
            let id = node_id(others[0], 3);
            for i in &others {
                turmoil::hold(host(l), host(*i));
            }
            let add = s.add_nonvoter(7, "192.0.2.7:8300".into());
            let cut = tokio::time::timeout(Duration::from_millis(100), add).await;
            assert!(cut.is_err() && s.membership_lock().try_lock().is_ok());
            let removed = s.remove_server_now(id, |_| Some(id));
            let (removed, ()) = tokio::join!(removed, async {
                tokio::time::sleep(Duration::from_millis(400)).await;
                for i in &others {
                    turmoil::release(host(l), host(*i));
                }
            });
            assert_eq!(removed, Ok(()));
            assert_eq!(s.membership_of(id), (false, false));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn a_server_that_has_moved_in_the_wait_is_not_removed() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let (old, new) = ("192.0.2.7:8300", "192.0.2.9:8300");
            s.add_nonvoter(7, old.into()).await?;
            // The lock is served in order.
            let (moved, removed) = tokio::join!(
                s.readdress(7, new.into()),
                s.remove_server_now(7, |m| {
                    let mut nodes = m.membership_config.membership().nodes();
                    nodes.find(|(_, n)| n.addr == old).map(|(id, _)| *id)
                })
            );
            moved?;
            assert_eq!(removed, Err(MembershipError::Refused(IN_PROGRESS)));
            assert_eq!(s.membership_of(7), (true, false));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn a_pause_that_begins_in_the_wait_for_the_lock_is_waited_for() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            let held = s.membership_lock().lock().await;
            let (added, ()) = tokio::join!(s.add_nonvoter(7, "192.0.2.7:8300".into()), async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                s.0.transfers.send_modify(|t| t.running = true);
                drop(held);
                tokio::time::sleep(Duration::from_secs(1)).await;
                // ruling M4d-Q82: nor does it hold the lock.
                assert_eq!(s.membership_of(7), (false, false));
                assert!(s.membership_lock().try_lock().is_ok());
                s.0.transfers.send_modify(|t| t.running = false);
            });
            added?;
            assert_eq!(s.membership_of(7), (true, false));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-005
    #[test]
    fn promotion_skips_a_learner_gone_or_moved() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let view = s.view();
            let others: BTreeMap<u128, String> = view
                .nodes
                .iter()
                .filter(|n| n.id != view.me)
                .map(|n| (n.id, n.addr.clone()))
                .collect();
            let demote = |ids: BTreeSet<u128>| {
                let raft = s.0.raft.clone();
                async move {
                    raft.change_membership(ChangeMembers::RemoveVoters(ids), true)
                        .await
                }
            };
            demote(others.keys().copied().collect()).await?;
            let (moved, gone) = {
                let mut ids = others.keys().copied();
                (ids.next().unwrap(), ids.next().unwrap())
            };
            assert_eq!(s.membership_of(moved), (true, false));
            // ruling M4d-Q71: `gone` is removed after it was judged; `moved` still promotes.
            s.remove_server(gone).await?;
            s.promote(|| others.clone()).await?;
            assert_eq!(s.membership_of(moved), (true, true));
            assert_eq!(s.membership_of(gone), (false, false));
            // A learner judged at another address than it is at now is not promoted.
            demote(BTreeSet::from([moved])).await?;
            s.promote(|| BTreeMap::from([(moved, "192.0.2.9:8300".to_owned())]))
                .await?;
            assert_eq!(s.membership_of(moved), (true, false));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-003
    #[test]
    fn log_is_kept_back_to_the_older_snapshot() {
        // ruling: M4c-Q49: config.md §9.2's defaults keep 10240 + 16384 entries.
        let t = RaftTimings {
            heartbeat_ms: 100,
            contact_tick_ms: 20,
            election_min_ms: 1000,
            election_max_ms: 2000,
            install_snapshot_timeout_ms: 1000,
            snapshot_threshold: 16384,
            trailing_logs: 10240,
            chunk_bytes: 1 << 20,
        };
        assert_eq!(raft_config(&t).unwrap().max_in_snapshot_log_to_keep, 26624);
        let huge = RaftTimings {
            trailing_logs: u64::MAX,
            ..t
        };
        assert_eq!(
            raft_config(&huge).unwrap().max_in_snapshot_log_to_keep,
            u64::MAX
        );
    }
}
