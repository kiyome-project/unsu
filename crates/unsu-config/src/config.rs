//! The typed agent config (config.md §4, §5, §9).

use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use http::{HeaderName, HeaderValue};
use kiyome_gotypes::duration::parse_go_signed;
use kiyome_gotypes::quote;

use crate::error::ConfigError;
use crate::secret::Secret;
use crate::tree::{Map, Node};

/// The merged and validated agent config.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct Config {
    /// `-dev` (config.md §9.5).
    pub dev: bool,
    /// `datacenter` (§4).
    pub datacenter: String,
    /// `data_dir` (§4); required unless `-dev` (§9.8).
    pub data_dir: Option<PathBuf>,
    /// `server` (§4).
    pub server: bool,
    /// `bootstrap` (§5.1, §9.2).
    pub bootstrap: bool,
    /// `bootstrap_expect` (§4, §9.2).
    pub bootstrap_expect: u32,
    /// `node_name` (§5.1); the hostname when unset.
    pub node_name: String,
    /// `node_id` (§5.1).
    pub node_id: Option<String>,
    /// `node_meta` (§5.1).
    pub node_meta: BTreeMap<String, String>,
    /// `tagged_addresses` (§5.1), without the four that the agent writes itself.
    pub tagged_addresses: BTreeMap<String, String>,
    /// `bind_addr` (§4).
    pub bind_addr: IpAddr,
    /// `advertise_addr` (§5.1); unset follows the bind address.
    pub advertise_addr: Option<IpAddr>,
    /// `advertise_addr_wan` (§5.1); unset follows the advertise address.
    pub advertise_addr_wan: Option<IpAddr>,
    /// `client_addr` (§4), space-separated addresses; none when it is empty (§5.2), which only a
    /// config with both `addresses.http` and `addresses.https` may have.
    pub client_addr: Vec<IpAddr>,
    /// `serf_lan` bind address (§9.2); unset follows the bind address.
    pub serf_lan: Option<IpAddr>,
    /// `serf_wan` bind address (§9.2); unset follows the bind address.
    pub serf_wan: Option<IpAddr>,
    /// `domain` (§5.1).
    pub domain: String,
    /// `alt_domain` (§5.1), a second one for DNS; empty when unset.
    pub alt_domain: String,
    /// `ports` (§5.2).
    pub ports: Ports,
    /// `addresses` (§5.2).
    pub addresses: Addresses,
    /// `dns_config` (§5.5).
    pub dns: Dns,
    /// `http_config`.
    pub http_config: HttpConfig,
    /// `enable_script_checks` (§4), false: checks that run programs come over the API and in files.
    pub enable_script_checks: bool,
    /// `enable_local_script_checks` (§4), false: such checks come in files.
    pub enable_local_script_checks: bool,
    /// `enable_agent_tls_for_checks` (checks.md §4), false: checks use the CA and the certificate of `tls.defaults`.
    pub enable_agent_tls_for_checks: bool,
    /// `disable_http_unprintable_char_filter` (http-api.md §9.3), false.
    pub disable_http_unprintable_char_filter: bool,
    /// `discovery_max_stale` (http-api.md §9.10); unset, 0 and below are zero, which is off.
    pub discovery_max_stale: Duration,
    /// `use_streaming_backend`, true: whether a client agent has the instances of a service from
    /// `Subscribe`, not by blocking calls.
    // ruling: M12-Q16
    pub use_streaming_backend: bool,
    /// `compat_mode` (unsu only), false: as Consul where unsu is stricter by default.
    // ruling: M5-Q11
    pub compat_mode: bool,
    /// `retry_join` (§4), flag entries first (§9.4).
    pub retry_join: Vec<String>,
    /// `retry_interval` (§5.1).
    pub retry_interval: Duration,
    /// `retry_max` (§5.1); 0 retries forever.
    pub retry_max: u32,
    /// `rejoin_after_leave` (§5.1).
    pub rejoin_after_leave: bool,
    /// `raft_protocol` (§9.2).
    pub raft_protocol: u8,
    /// `raft_snapshot_threshold` (§9.2).
    pub raft_snapshot_threshold: u64,
    /// `raft_snapshot_interval` (§9.2), if set; it has no openraft
    /// counterpart (ruling M4c-Q13).
    pub raft_snapshot_interval: Option<Duration>,
    /// `raft_trailing_logs` (§9.2, §9.3: observed 10240).
    pub raft_trailing_logs: u64,
    /// `performance` (§5.7).
    pub performance: Performance,
    /// `limits` (§5.7, ruling M4c-Q10).
    pub limits: Limits,
    /// `check_update_interval`, 5 min (`golden/server.json`): how long a new output of a check waits
    /// for the catalog, half of it more or less (`agent.md` §2.2). A negative one counts as 0.
    pub check_update_interval: Duration,
    /// `check_output_max_size`, 4096, and at most [`CHECK_OUTPUT_CEILING`]: the most bytes of an output
    /// that are kept (agent-operations.md §14).
    pub check_output_max_size: usize,
    /// `discard_check_output`: every output is empty, but for those of TTL checks.
    pub discard_check_output: bool,
    /// `disable_remote_exec`, `true`: without it `consul exec` runs programs here (ruling M14-Q7).
    pub disable_remote_exec: bool,
    /// `session_ttl_min` (§9.2); unset, 0 and below mean 10 s (server.md §6.1; ruling M4d-Q102).
    /// Above 24 h, the largest TTL, it leaves no TTL that a session can have.
    pub session_ttl_min: Option<Duration>,
    /// `reconnect_timeout` (§9.2).
    pub reconnect_timeout: Option<Duration>,
    /// `reconnect_timeout_wan` (§9.2).
    pub reconnect_timeout_wan: Option<Duration>,
    /// `leave_on_terminate` (§9.2): server `false`, client `true`.
    pub leave_on_terminate: bool,
    /// `skip_leave_on_interrupt` (§9.2): server `true`, client `false`.
    pub skip_leave_on_interrupt: bool,
    /// `encrypt` (§5.1, §9.6), checked as base64 only; the key size is
    /// checked when the keyring is set up (§9.8).
    pub encrypt: Option<Secret>,
    /// `encrypt_verify_incoming` (§5.1).
    pub encrypt_verify_incoming: bool,
    /// `encrypt_verify_outgoing` (§5.1).
    pub encrypt_verify_outgoing: bool,
    /// `disable_keyring_file` (§9.2).
    pub disable_keyring_file: bool,
    /// `tls.defaults`, `tls.internal_rpc` and `tls.https` (§5.4).
    pub tls: TlsKeys,
    /// `autopilot` (§5.1).
    pub autopilot: Autopilot,
    /// `log_level` (§4).
    pub log_level: String,
    /// `log_json`, `log_file` and `log_rotate_*` (§5.1).
    pub log: LogFileKeys,
    /// `telemetry` (§5.6).
    pub telemetry: Telemetry,
    /// `ui_config.enabled`, or the deprecated `ui` (§5.6).
    pub ui: bool,
    /// `acl.enabled` (§5.3); the server refuses to start with it (ruling M4c-Q75).
    pub acl_enabled: bool,
    /// `acl.default_policy` (§5.3), `allow`; any other value refuses start (ruling M4c-Q75,
    /// amended).
    pub acl_default_policy: String,
}

/// What unsu reads of `telemetry` (config.md §5.6; ruling M13-Q14).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Telemetry {
    /// `prometheus_retention_time`, 0. Above 0 the metrics are there in the form of Prometheus too.
    pub prometheus_retention_time: Duration,
    /// `disable_hostname`: the names of gauges do without the name of the host.
    pub disable_hostname: bool,
}

/// `ports` (config.md §5.2, §9.2). `-1` disables a listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ports {
    /// `ports.server`, 8300.
    pub server: i32,
    /// `ports.serf_lan`, 8301.
    pub serf_lan: i32,
    /// `ports.serf_wan`, 8302.
    pub serf_wan: i32,
    /// `ports.http`, 8500.
    pub http: i32,
    /// `ports.https`, -1.
    pub https: i32,
    /// `ports.dns`, 8600.
    pub dns: i32,
    /// `ports.grpc`, -1; 8502 with `-dev`.
    pub grpc: i32,
    /// `ports.grpc_tls`, 8503.
    pub grpc_tls: i32,
}

/// `addresses` (config.md §5.2); unset follows `client_addr`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Addresses {
    /// `addresses.dns`; empty is unset. No address when `client_addr` has none either.
    pub dns: Vec<IpAddr>,
    /// `addresses.http`, at least one address.
    pub http: Vec<IpAddr>,
    /// `addresses.https`, at least one address.
    pub https: Vec<IpAddr>,
}

/// `dns_config` (config.md §5.5); the defaults that it does not state are those of
/// `fixtures/config/golden/server.json`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct Dns {
    /// `allow_stale`, true.
    pub allow_stale: bool,
    /// `max_stale`, 87600 h.
    pub max_stale: Duration,
    /// `node_ttl`, 0.
    pub node_ttl: Duration,
    /// `service_ttl`: names in lower case (ruling: M6-Q35); one with a `*` at its end is a prefix.
    pub service_ttl: BTreeMap<String, Duration>,
    /// `enable_truncate`, false.
    pub enable_truncate: bool,
    /// `only_passing`, false.
    pub only_passing: bool,
    /// `disable_compression`, false.
    pub disable_compression: bool,
    /// `udp_answer_limit`, 3; 0 is no limit of its own (ruling M6-Q31).
    pub udp_answer_limit: u32,
    /// `a_record_limit`, 0, which is no limit (dns.md §13.4).
    pub a_record_limit: u32,
    /// `enable_additional_node_meta_txt`, true.
    pub node_meta_txt: bool,
    /// `soa`.
    pub soa: Soa,
    /// `recursors`, in their order; none: no recursion.
    pub recursors: Vec<SocketAddr>,
    /// `recursor_strategy`, `sequential`.
    pub recursor_strategy: RecursorStrategy,
    /// `recursor_timeout`, 2 s, for each of them.
    pub recursor_timeout: Duration,
    /// `use_cache`, false: whether answers come from what the agent keeps.
    pub use_cache: bool,
    /// `cache_max_age`, 0: how old that of a prepared query may be (ruling M12-Q4).
    pub cache_max_age: Duration,
}

/// `dns_config.recursor_strategy` (config.md §5.5): with which of `recursors` a search begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecursorStrategy {
    /// `sequential`: with the first, each time.
    Sequential,
    /// `random`.
    Random,
}

impl RecursorStrategy {
    /// As in the config.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sequential => "sequential",
            Self::Random => "random",
        }
    }
}

/// `dns_config.soa` (config.md §5.5), in seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Soa {
    /// `expire`, 86400.
    pub expire: u32,
    /// `refresh`, 3600.
    pub refresh: u32,
    /// `retry`, 600.
    pub retry: u32,
    /// `min_ttl`, 0.
    pub min_ttl: u32,
}

/// `http_config`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpConfig {
    /// `response_headers`, names as written. [`load`](crate::load) has checked each with
    /// `HeaderName::from_bytes` and `HeaderValue::from_bytes`; two names may differ in case only.
    pub response_headers: BTreeMap<String, String>,
    /// `allow_write_http_from` (config.md §5.8): whose `PUT`, `POST` and `DELETE` are taken, by
    /// the address of the TCP connection; empty is everybody. Loopback is not exempt.
    pub allow_write_http_from: Vec<Cidr>,
    /// `block_endpoints` (config.md §5.8): refused is each path that begins with one of these once
    /// it is decoded; an empty one refuses every route. This does not protect a key: a
    /// transaction, or a path that is cleaned to the same key (`/v1/kv/x%2F..%2Fa`), still reaches
    /// it (http-api.md §9.12; ruling M5-Q57).
    pub block_endpoints: Vec<String>,
    /// `use_cache`, true: whether `?cached` has an effect.
    pub use_cache: bool,
}

/// The addresses that begin with the same bits. IPv4 and IPv6 hold nothing of each other, but an
/// IPv4-mapped address counts as IPv4.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cidr {
    /// Canonical, and 0 behind the first `bits`.
    addr: IpAddr,
    bits: u8,
}

impl Cidr {
    /// `address/length`; `None` for anything else, an address without a length too. What is behind
    /// the length does not count: `10.1.2.3/8` is `10.0.0.0/8`. unsu's choice: an IPv4-mapped one
    /// is IPv4, `::ffff:10.0.0.0/104` is the same again, and one shorter than `/96` is `None`.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        let (addr, length) = s.split_once('/')?;
        let addr: IpAddr = addr.parse().ok()?;
        let mut bits: u8 = length.parse().ok()?;
        // Neither `+8` nor `010`.
        if bits.to_string() != length {
            return None;
        }
        let canonical = addr.to_canonical();
        if canonical != addr {
            // Behind `::ffff:`.
            bits = bits.checked_sub(96)?;
        }
        let addr = network(canonical, bits)?;
        Some(Self { addr, bits })
    }

    /// Whether `ip` is one of them.
    #[must_use]
    pub fn contains(&self, ip: IpAddr) -> bool {
        network(ip.to_canonical(), self.bits) == Some(self.addr)
    }
}

/// `address/length`, as [`Cidr::parse`] reads it.
impl fmt::Display for Cidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.addr, self.bits)
    }
}

/// The first `bits` of `ip`, the others 0; `None` when it has fewer.
fn network(ip: IpAddr, bits: u8) -> Option<IpAddr> {
    let bits = u32::from(bits);
    Some(match ip {
        IpAddr::V4(ip) => {
            let mask = u32::MAX.checked_shl(32_u32.checked_sub(bits)?);
            Ipv4Addr::from_bits(ip.to_bits() & mask.unwrap_or(0)).into()
        }
        IpAddr::V6(ip) => {
            let mask = u128::MAX.checked_shl(128_u32.checked_sub(bits)?);
            Ipv6Addr::from_bits(ip.to_bits() & mask.unwrap_or(0)).into()
        }
    })
}

/// `performance` (config.md §5.7, §9.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Performance {
    /// `raft_multiplier`, 1 to 10; 5 when unset. One `AppendEntries` frame of up to 4 MiB has
    /// this × 100 ms to arrive, so it sets the link speed servers need ("A slow link between
    /// servers" in the docs of `unsu-server`; ADR-0002).
    pub raft_multiplier: u8,
    /// `rpc_hold_timeout`, 7 s.
    pub rpc_hold_timeout: Duration,
    /// `leave_drain_time`, 5 s.
    pub leave_drain_time: Duration,
}

/// The bytes of an output that are kept without `check_output_max_size`, and by a check of a file that names
/// no number of its own, whatever that is (agent-operations.md §14).
pub(crate) const CHECK_OUTPUT: usize = 4096;

/// The most that `check_output_max_size` can be (ruling M13-Q18).
pub const CHECK_OUTPUT_CEILING: usize = 1 << 20;

/// The decompressed `state.bin` that every server's restore apply accepts (ruling M4c-Q115).
pub const RESTORE_MAX_BYTES_CEILING: u64 = 16 << 30;

/// The bytes that its records may decode to there: twice what a proposer's own limit can be, which
/// decides. The count goes by the size of Rust types, so another build of unsu may count an entry
/// otherwise: only the distance keeps servers from answering it differently (rulings M5-Q91,
/// M8-Q18).
pub const RESTORE_DECODED_CEILING: u64 = 2 * RESTORE_USER_MAX_BYTES;

/// The largest `limits.restore_max_elements`, which every server's restore apply accepts
/// (ruling M4c-Q115).
pub const RESTORE_MAX_ELEMENTS_CEILING: u64 = 1 << 28;

/// The largest `limits.restore_max_bytes` (ruling M8-Q6): a state at its limit of 12 GiB (ruling
/// M4d-Q100) counts some two and a half times as much where its objects are small.
pub const RESTORE_USER_MAX_BYTES: u64 = 64 << 30;

/// `limits` (config.md §5.7; the restore keys are ruling M4c-Q10).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// `http_max_conns_per_client`, 200; 0 is no limit, and so are the negative numbers, which
    /// read as 0 (http-api.md §9.8, ruling M5-Q13).
    pub http_max_conns_per_client: u32,
    /// `https_handshake_timeout`, 5 s. Consul ignores the key and waits 10 s (http-api.md §9.7,
    /// ruling M5-Q12).
    pub https_handshake_timeout: Duration,
    /// `http_max_request_body_size`, 524288, above 0: the bytes of a body on the routes that the
    /// next two do not name (http-api.md §9.14).
    pub http_max_request_body_size: u64,
    /// `rpc_handshake_timeout`, 5 s.
    pub rpc_handshake_timeout: Duration,
    /// `rpc_client_timeout`, 60 s.
    pub rpc_client_timeout: Duration,
    /// `rpc_max_conns_per_client`, 100.
    pub rpc_max_conns_per_client: u32,
    /// `kv_max_value_size`, 524288 (`server.json` `KVMaxValueSize`): the bytes of a KV value.
    pub kv_max_value_size: u64,
    /// `txn_max_req_len`: the bytes of a transaction's body; `kv_max_value_size` when unset
    /// (http-api.md §9.14).
    pub txn_max_req_len: u64,
    /// `restore_max_bytes`, `1 << 30` (unsu only).
    pub restore_max_bytes: u64,
    /// `restore_max_elements`, `1 << 26` (unsu only; ruling M5-Q91).
    pub restore_max_elements: u64,
}

/// One TLS block (config.md §5.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tls {
    /// `ca_file`.
    pub ca_file: Option<PathBuf>,
    /// `ca_path`, a directory of CA certificates; used only when `ca_file`
    /// is unset (ruling M4c-Q46).
    pub ca_path: Option<PathBuf>,
    /// `cert_file`.
    pub cert_file: Option<PathBuf>,
    /// `key_file`, a path; the key itself is read later.
    pub key_file: Option<PathBuf>,
    /// `verify_incoming`, false.
    pub verify_incoming: bool,
    /// `verify_outgoing`, false.
    pub verify_outgoing: bool,
    /// `verify_server_hostname`, false.
    pub verify_server_hostname: bool,
    /// `tls_min_version`, `TLSv1_2`; one of `TLSv1_0` to `TLSv1_3`, where
    /// `TLSv1_0` and `TLSv1_1` mean 1.2 (ruling M4c-Q44).
    pub tls_min_version: String,
}

/// `tls.defaults`, `tls.internal_rpc` and `tls.https`; the last two inherit `defaults`
/// key by key (config.md §5.4), and `ca_file` with `ca_path` as one unit
/// (ruling M4c-Q46).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsKeys {
    /// `tls.defaults`.
    pub defaults: Tls,
    /// `tls.internal_rpc`.
    pub internal_rpc: Tls,
    /// `tls.https`; `verify_server_hostname` has no meaning here.
    pub https: Tls,
}

/// `autopilot` (config.md §5.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Autopilot {
    /// `cleanup_dead_servers`, true.
    pub cleanup_dead_servers: bool,
    /// `last_contact_threshold`, 200 ms.
    pub last_contact_threshold: Duration,
    /// `max_trailing_logs`, 250.
    pub max_trailing_logs: u64,
    /// `min_quorum`, 0.
    pub min_quorum: u32,
    /// `server_stabilization_time`, 10 s.
    pub server_stabilization_time: Duration,
}

/// The settings of a fresh `Tls` block (config.md §5.4).
fn tls_defaults() -> Tls {
    Tls {
        ca_file: None,
        ca_path: None,
        cert_file: None,
        key_file: None,
        verify_incoming: false,
        verify_outgoing: false,
        verify_server_hostname: false,
        tls_min_version: "TLSv1_2".to_owned(),
    }
}

/// The least that a log file holds before it turns over (ruling M13-Q15).
pub const LOG_FILE_MIN: i64 = 64 << 10;

/// The form of the log and its file (agent-operations.md §12).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogFileKeys {
    /// `log_json`.
    pub json: bool,
    /// `log_file`; empty for none.
    pub file: String,
    /// `log_rotate_bytes`; no limit at 0 and below.
    pub rotate_bytes: i64,
    /// `log_rotate_duration`; 0 for 24 h.
    pub rotate_duration: Duration,
    /// `log_rotate_max_files`: how many full files stay, all at 0 and none below.
    pub rotate_max_files: i64,
}

/// The log keys; what unsu takes otherwise goes to `warnings`, as unsu texts.
fn log(t: &Tree, warnings: &mut Vec<String>) -> Result<LogFileKeys, ConfigError> {
    let keys = LogFileKeys {
        json: t.bool("log_json").unwrap_or(false),
        file: t.str("log_file").unwrap_or_default().to_owned(),
        rotate_bytes: t.num("log_rotate_bytes", 0)?,
        rotate_duration: t.dur_or("log_rotate_duration", Duration::ZERO)?,
        rotate_max_files: t.num("log_rotate_max_files", 0)?,
    };
    // Without a file the others do nothing, and nothing is said of them.
    if keys.file.is_empty() {
        return Ok(keys);
    }
    // ruling: M13-Q15, both
    if (1..LOG_FILE_MIN).contains(&keys.rotate_bytes) {
        warnings.push(format!(
            "log_rotate_bytes = {} counts as {LOG_FILE_MIN}, the least",
            keys.rotate_bytes
        ));
    }
    let time = t.str("log_rotate_duration").unwrap_or_default();
    if parse_go_signed(time).is_ok_and(|n| n < 0) {
        warnings.push(format!(
            "log_rotate_duration = {} counts as 24h",
            quote(time)
        ));
    }
    Ok(keys)
}

/// `s` as a Go duration for `key`. A negative duration reads as zero:
/// `session_ttl_min = "-5s"` validates (golden `validate-sttlneg`).
pub(crate) fn parse_duration(key: &str, s: &str) -> Result<Duration, ConfigError> {
    match parse_go_signed(s) {
        Ok(nanos) => Ok(Duration::from_nanos(u64::try_from(nanos).unwrap_or(0))),
        // config.md §9.2, `session_ttl_min`
        Err(e) => Err(ConfigError::Invalid(format!(
            "{key}: invalid duration: {}: {e}",
            quote(s)
        ))),
    }
}

/// Reads a merged and key-checked tree. Types were checked by `keys::check`,
/// so a value of another type reads as unset.
struct Tree(Map);

impl Tree {
    fn get(&self, path: &str) -> Option<&Node> {
        let mut parts = path.split('.');
        let mut node = self.0.get(parts.next()?)?;
        for part in parts {
            match node {
                Node::Map(m) => node = m.get(part)?,
                _ => return None,
            }
        }
        Some(node)
    }

    fn str(&self, path: &str) -> Option<&str> {
        match self.get(path) {
            Some(Node::Str(s)) => Some(s.as_str()),
            _ => None,
        }
    }

    fn bool(&self, path: &str) -> Option<bool> {
        match self.get(path) {
            Some(Node::Bool(b)) => Some(*b),
            _ => None,
        }
    }

    fn int(&self, path: &str) -> Option<i64> {
        match self.get(path) {
            Some(Node::Int(i)) => Some(*i),
            _ => None,
        }
    }

    /// `path` narrowed to `T`, or `default` when unset.
    fn num<T: TryFrom<i64>>(&self, path: &str, default: T) -> Result<T, ConfigError> {
        self.int(path).map_or(Ok(default), |v| narrow(path, v))
    }

    /// As `num`, for a port that unsu opens.
    fn port(&self, path: &str, default: i32) -> Result<i32, ConfigError> {
        match self.int(path) {
            Some(n) if n > i64::from(u16::MAX) => Err(bad_port(path, n)),
            _ => self.num(path, default),
        }
    }

    /// As `num`, but a negative value is 0, which is no limit.
    fn limit(&self, path: &str, default: i64) -> Result<u32, ConfigError> {
        narrow(path, self.int(path).unwrap_or(default).max(0))
    }

    /// As `num`, but a negative value has the text of dns.md §13.4.
    fn answers(&self, path: &str, default: u32) -> Result<u32, ConfigError> {
        if let Some(n) = self.int(path).filter(|n| *n < 0) {
            return Err(ConfigError::Invalid(format!(
                "{path} cannot be {n}. Must be greater than or equal to zero"
            )));
        }
        self.num(path, default)
    }

    /// As `num`, but a value above `max` fails (rulings M4c-Q115, M4d-Q58).
    fn num_at_most(&self, path: &str, default: u64, max: u64) -> Result<u64, ConfigError> {
        let n: u64 = self.num(path, default)?;
        if n > max {
            // unsu text, in the form of `raft_multiplier`'s (config.md §9.7).
            return Err(ConfigError::Invalid(format!(
                "{path} cannot be {n}. Must be at most {max}"
            )));
        }
        Ok(n)
    }

    fn dur(&self, path: &str) -> Result<Option<Duration>, ConfigError> {
        self.str(path).map(|s| parse_duration(path, s)).transpose()
    }

    fn dur_or(&self, path: &str, default: Duration) -> Result<Duration, ConfigError> {
        Ok(self.dur(path)?.unwrap_or(default))
    }

    /// As `dur`, but zero and negative values fail: they would end RPC connections and
    /// proposals at once, or make a loop spin (ruling M4d-Q102).
    fn positive_dur(&self, path: &str) -> Result<Option<Duration>, ConfigError> {
        match self.str(path) {
            Some(s) if parse_go_signed(s).is_ok_and(|n| n <= 0) => {
                // unsu text: Consul's was not recorded.
                Err(ConfigError::Invalid(format!(
                    "{path}: duration must be positive: {}",
                    quote(s)
                )))
            }
            _ => self.dur(path),
        }
    }

    fn positive_dur_or(&self, path: &str, default: Duration) -> Result<Duration, ConfigError> {
        Ok(self.positive_dur(path)?.unwrap_or(default))
    }

    fn strings(&self, path: &str) -> Vec<String> {
        match self.get(path) {
            Some(Node::List(items)) => items
                .iter()
                .filter_map(|n| match n {
                    Node::Str(s) => Some(s.to_string()),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    fn str_map(&self, path: &str) -> BTreeMap<String, String> {
        match self.get(path) {
            Some(Node::Map(m)) => m
                .iter()
                .filter_map(|(k, v)| match v {
                    Node::Str(s) => Some((k.clone(), s.to_string())),
                    _ => None,
                })
                .collect(),
            _ => BTreeMap::new(),
        }
    }

    /// One TLS block: its own key, else the `fallback` block's value. The
    /// CA keys are inherited as one unit (ruling M4c-Q46, amended).
    fn tls(&self, block: &str, fallback: &Tls) -> Tls {
        let path = |key: &str| format!("tls.{block}.{key}");
        let own = |key: &str| self.str(&path(key)).map(PathBuf::from);
        let file = |key: &str, other: &Option<PathBuf>| own(key).or_else(|| other.clone());
        // ruling: M4c-Q46. A block that names its own CA takes none from `fallback`.
        let own_ca = own("ca_file").is_some() || own("ca_path").is_some();
        let (ca_file, ca_path) = if own_ca {
            (own("ca_file"), own("ca_path"))
        } else {
            (fallback.ca_file.clone(), fallback.ca_path.clone())
        };
        Tls {
            ca_file,
            ca_path,
            cert_file: file("cert_file", &fallback.cert_file),
            key_file: file("key_file", &fallback.key_file),
            verify_incoming: self
                .bool(&path("verify_incoming"))
                .unwrap_or(fallback.verify_incoming),
            verify_outgoing: self
                .bool(&path("verify_outgoing"))
                .unwrap_or(fallback.verify_outgoing),
            verify_server_hostname: self
                .bool(&path("verify_server_hostname"))
                .unwrap_or(fallback.verify_server_hostname),
            tls_min_version: self
                .str(&path("tls_min_version"))
                .map_or_else(|| fallback.tls_min_version.clone(), str::to_owned),
        }
    }
}

/// `v` as `T` for `key`; integers are read as `i64` and checked here.
fn narrow<T: TryFrom<i64>>(key: &str, v: i64) -> Result<T, ConfigError> {
    // unsu text: Consul's out-of-range error was not recorded.
    T::try_from(v).map_err(|_| ConfigError::Invalid(format!("{key}: {v} is out of range")))
}

// unsu text
const TWO_SERVERS: &str = "bootstrap_expect = 2: when one of two servers is lost, the other has no leader; use 3 or more, or 1";
/// config.md §9.8 (`fail-short-key.log`); not observed for an expect of 1.
const BOOTSTRAP_IS_SET: &str = "bootstrap = true: do not enable unless necessary";

/// What there is to say about how the cluster begins: by a server that `is_alone` with `bootstrap`,
/// or by as many as are expected, 0 when the config does not say. Never by both.
fn bootstrap_warnings(is_alone: bool, expected: u32) -> Vec<String> {
    let waits = format!("bootstrap_expect > 0: expecting {expected} servers");
    match expected {
        0 if is_alone => vec![BOOTSTRAP_IS_SET.to_owned()],
        0 => Vec::new(),
        2 => vec![TWO_SERVERS.to_owned(), waits],
        _ => vec![waits],
    }
}

fn bad_port(path: &str, n: i64) -> ConfigError {
    // cli.md §6.10
    ConfigError::BadValue(format!("{path}: invalid port: {n}"))
}

fn cidr(key: &str, s: &str) -> Result<Cidr, ConfigError> {
    // config.md §5.8
    Cidr::parse(s).ok_or_else(|| ConfigError::BadValue(format!("{key}: invalid cidr: {s}")))
}

/// One address. A go-sockaddr template fails (ruling: M4c-Q24).
fn addr(key: &str, s: &str) -> Result<IpAddr, ConfigError> {
    if s.contains("{{") {
        return Err(ConfigError::Invalid(format!(
            "{key}: go-sockaddr templates are not supported: {s}"
        )));
    }
    // config.md §9.2: `bind_addr: invalid ip address: 999.1.1.1`
    s.parse()
        .map_err(|_| ConfigError::BadValue(format!("{key}: invalid ip address: {s}")))
}

/// Addresses separated by spaces, each once (ruling M5-Q18).
fn addrs(key: &str, s: &str) -> Result<Vec<IpAddr>, ConfigError> {
    // A template may hold spaces.
    if s.contains("{{") {
        return Ok(vec![addr(key, s)?]);
    }
    let mut addrs: Vec<IpAddr> = Vec::new();
    for a in s.split_whitespace() {
        if a.starts_with("unix:") {
            // unsu text
            return Err(ConfigError::Invalid(format!(
                "{key}: unix sockets are not supported: {a}"
            )));
        }
        // config.md §5.2: no other address takes brackets.
        let ip = addr(key, if a == "[::]" { "::" } else { a })?;
        // A second listener on it, the IPv4-mapped form included, would find the port taken.
        if !addrs.iter().any(|b| b.to_canonical() == ip.to_canonical()) {
            addrs.push(ip);
        }
    }
    Ok(addrs)
}

/// `addrs`, which `key` gave, unless there is none (ruling M5-Q35).
fn some_addrs(key: &str, addrs: Vec<IpAddr>) -> Result<Vec<IpAddr>, ConfigError> {
    if addrs.is_empty() {
        // unsu text
        return Err(ConfigError::Invalid(format!(
            "{key}: at least one ip address is needed"
        )));
    }
    Ok(addrs)
}

fn opt_addr(t: &Tree, key: &str) -> Result<Option<IpAddr>, ConfigError> {
    t.str(key).map(|s| addr(key, s)).transpose()
}

/// The most time for all recursors of a query together (unsu value; ruling: REC-Q4).
pub const RECURSION_TIME: Duration = Duration::from_secs(10);

/// `recursors`, each once (dns.md §19.5). More is refused than there (ruling: REC-Q11).
fn recursors(t: &Tree) -> Result<Vec<SocketAddr>, ConfigError> {
    let mut all = Vec::new();
    for s in t.strings("recursors") {
        let addr = recursor(&s).map_err(|why| {
            // dns.md §19 for the beginning, the rest is unsu text
            ConfigError::Invalid(format!("Invalid recursor address: {} {why}", quote(&s)))
        })?;
        if !all.contains(&addr) {
            all.push(addr);
        }
    }
    Ok(all)
}

/// One of `recursors`, with port 53 if `s` has none, or what is wrong with it.
fn recursor(s: &str) -> Result<SocketAddr, &'static str> {
    let bare = s.strip_prefix('[').and_then(|s| s.strip_suffix(']'));
    let ip = match bare {
        Some(v6) => v6.parse().ok().map(IpAddr::V6),
        None => s.parse().ok(),
    };
    let addr = s.parse().ok().or_else(|| Some(SocketAddr::new(ip?, 53)));
    let mut addr: SocketAddr = addr.ok_or("is no IP address, with or without a port")?;
    addr.set_ip(addr.ip().to_canonical());
    if addr.port() == 0 {
        return Err("has port 0");
    }
    let is_broadcast = addr.ip() == IpAddr::V4(Ipv4Addr::BROADCAST);
    if addr.ip().is_unspecified() || addr.ip().is_multicast() || is_broadcast {
        return Err("is not the address of one host");
    }
    if let SocketAddr::V6(v6) = addr
        && v6.ip().is_unicast_link_local()
        && v6.scope_id() == 0
    {
        return Err("needs the number of its interface, as in [fe80::1%2]:53");
    }
    Ok(addr)
}

/// Refuses a recursor that is the DNS of this agent, which would ask itself until the timeout
/// (dns.md §19.6; ruling: REC-Q6).
pub(crate) fn check_recursors(c: &Config) -> Result<(), ConfigError> {
    let on: Vec<IpAddr> = c.addresses.dns.iter().map(IpAddr::to_canonical).collect();
    // Whether DNS listens on every address of the kind of `ip`. `::` takes IPv4 too, but not beside
    // an IPv4 address of its own.
    let is_on_all = |ip: IpAddr| {
        let any6 = on.contains(&Ipv6Addr::UNSPECIFIED.into());
        let any4 = on.contains(&Ipv4Addr::UNSPECIFIED.into());
        any6 && (ip.is_ipv6() || !on.iter().any(IpAddr::is_ipv4)) || any4 && ip.is_ipv4()
    };
    let is_host = |ip: IpAddr| {
        let hosts = [Some(c.bind_addr), c.advertise_addr];
        ip.is_loopback() || hosts.into_iter().flatten().any(|h| h.to_canonical() == ip)
    };
    let is_own = |r: &&SocketAddr| {
        i32::from(r.port()) == c.ports.dns
            && (on.contains(&r.ip()) || is_on_all(r.ip()) && is_host(r.ip()))
    };
    match c.dns.recursors.iter().find(is_own) {
        // unsu text, but for the beginning
        Some(own) => Err(ConfigError::Invalid(format!(
            "Invalid recursor address: {own} is the DNS of this agent, which would ask itself"
        ))),
        None => Ok(()),
    }
}

fn check_output_max_size(t: &Tree, warnings: &mut Vec<String>) -> Result<usize, ConfigError> {
    let n: usize = match t.int("check_output_max_size") {
        None => return Ok(CHECK_OUTPUT),
        // agent-operations.md §14
        Some(n) if n <= 0 => {
            return Err(ConfigError::Invalid(
                "check_output_max_size must be positive, to discard check output use the \
                 discard_check_output flag"
                    .to_owned(),
            ));
        }
        Some(n) => usize::try_from(n).unwrap_or(usize::MAX),
    };
    // ruling: M13-Q18
    if n > CHECK_OUTPUT_CEILING {
        // unsu text
        warnings.push(format!(
            "check_output_max_size: {n} counts as {CHECK_OUTPUT_CEILING}, which is the most: every \
             output goes into the catalog of all servers"
        ));
    }
    Ok(n.min(CHECK_OUTPUT_CEILING))
}

/// `dns_config` and `recursors`, with a warning for recursors that take longer than unsu waits, and
/// for each `service_ttl` that no service can have or that takes the place of another. A negative
/// duration reads as 0, as `session_ttl_min` does (config.md §9.2); for `max_stale` that means
/// never stale. `recursor_timeout` has to be positive.
fn dns(t: &Tree, warnings: &mut Vec<String>) -> Result<Dns, ConfigError> {
    let mut service_ttl = BTreeMap::new();
    for (name, ttl) in t.str_map("dns_config.service_ttl") {
        let ttl = parse_duration(&format!("dns_config.service_ttl.{name}"), &ttl)?;
        if name.strip_suffix('*').unwrap_or(&name).contains('*') {
            // ruling: M6-Q35. unsu text
            warnings.push(format!(
                "dns_config.service_ttl: {} matches no service: a `*` counts only at the end",
                quote(&name)
            ));
        } else {
            // As `unsu_state::fold`, with which DNS looks them up: each character alone.
            let lower = name.chars().map(|c| c.to_lowercase().next().unwrap_or(c));
            if service_ttl.insert(lower.collect(), ttl).is_some() {
                // unsu text
                warnings.push(format!(
                    "dns_config.service_ttl: {} is there more than once, as names have no case: {ttl:?} counts",
                    quote(&name)
                ));
            }
        }
    }
    let recursors = recursors(t)?;
    let recursor_strategy = match t.str("dns_config.recursor_strategy") {
        None | Some("sequential") => RecursorStrategy::Sequential,
        Some("random") => RecursorStrategy::Random,
        // unsu text
        Some(other) => {
            return Err(ConfigError::Invalid(format!(
                "dns_config.recursor_strategy must be one of 'sequential' or 'random', got {}",
                quote(other)
            )));
        }
    };
    let recursor_timeout =
        t.positive_dur_or("dns_config.recursor_timeout", Duration::from_secs(2))?;
    let number = u32::try_from(recursors.len()).unwrap_or(u32::MAX);
    if recursor_timeout.saturating_mul(number) > RECURSION_TIME {
        let never = if number > 1 {
            ": the last ones may never be asked"
        } else {
            ""
        };
        // unsu text
        warnings.push(format!(
            "dns_config.recursor_timeout: {recursor_timeout:?} for each recursor, with {number} of \
             them, is more than {RECURSION_TIME:?}, after which a query fails{never}"
        ));
    }
    let on = |key: &str, default| t.bool(key).unwrap_or(default);
    // config.md §5.5; `fixtures/config/golden/server.json` where it states no default.
    Ok(Dns {
        allow_stale: on("dns_config.allow_stale", true),
        max_stale: t.dur_or("dns_config.max_stale", Duration::from_hours(87600))?,
        node_ttl: t.dur_or("dns_config.node_ttl", Duration::ZERO)?,
        service_ttl,
        enable_truncate: on("dns_config.enable_truncate", false),
        only_passing: on("dns_config.only_passing", false),
        disable_compression: on("dns_config.disable_compression", false),
        udp_answer_limit: t.answers("dns_config.udp_answer_limit", 3)?,
        a_record_limit: t.answers("dns_config.a_record_limit", 0)?,
        node_meta_txt: on("dns_config.enable_additional_node_meta_txt", true),
        soa: Soa {
            expire: t.num("dns_config.soa.expire", 86400)?,
            refresh: t.num("dns_config.soa.refresh", 3600)?,
            retry: t.num("dns_config.soa.retry", 600)?,
            min_ttl: t.num("dns_config.soa.min_ttl", 0)?,
        },
        recursors,
        recursor_strategy,
        recursor_timeout,
        use_cache: on("dns_config.use_cache", false),
        cache_max_age: t.dur_or("dns_config.cache_max_age", Duration::ZERO)?,
    })
}

/// The `tagged_addresses` without the four of the agent itself, which have no effect (config.md §5.1).
/// Refuses what a server would refuse in the agent's registration, which has these and the four.
// ruling: M5-Q72
fn tagged_addresses(
    mut used: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, ConfigError> {
    used.retain(|name, _| !matches!(&**name, "lan" | "wan" | "lan_ipv4" | "wan_ipv4"));
    // unsu text
    let refused = |text| Err(ConfigError::Invalid(format!("tagged_addresses: {text}")));
    if used.len() > 60 {
        return refused("at most 60 are allowed besides lan, wan, lan_ipv4 and wan_ipv4");
    }
    if used
        .iter()
        .any(|(name, value)| name.len() > 128 || value.len() > 512)
    {
        return refused("a name has at most 128 bytes and a value at most 512");
    }
    Ok(used)
}

/// The hostname, the default `node_name` (config.md §5.1).
// shortcut: Linux only, reads /proc; move to unsu-sys when another OS is supported.
fn hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|h| h.trim().to_owned())
        .unwrap_or_default()
}

/// The offset Go's `base64.StdEncoding` reports for `s`, or `None` if `s`
/// decodes: the first byte outside the alphabet or misplaced padding, else
/// the start of an incomplete final quantum (`bad`: byte 0, config.md §9.2).
// shortcut: Go also skips `\r` and `\n`; refused here, as no key has them.
fn base64_error(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let last = bytes.len().saturating_sub(4) / 4 * 4;
    for (i, &b) in bytes.iter().enumerate() {
        let padding_ok = b == b'='
            && bytes.len().is_multiple_of(4)
            && i >= last
            && (i % 4 == 3 || (i % 4 == 2 && bytes.get(i + 1) == Some(&b'=')));
        if !(b.is_ascii_alphanumeric() || b == b'+' || b == b'/' || padding_ok) {
            return Some(i);
        }
    }
    (!bytes.len().is_multiple_of(4)).then_some(bytes.len() / 4 * 4)
}

/// `datacenter` (config.md §9.2): lowercase alphanumerics, `-` and `_`.
fn check_datacenter(dc: &str) -> Result<(), ConfigError> {
    if dc.is_empty() {
        return Err(ConfigError::Invalid(
            "datacenter cannot be empty".to_owned(),
        ));
    }
    if !dc
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(ConfigError::Invalid(format!(
            "datacenter can only contain lowercase alphanumeric, - or _ characters. received: {}",
            quote(dc)
        )));
    }
    Ok(())
}

/// A `tls_min_version` value (ruling M4c-Q44): rustls has nothing below
/// TLS 1.2, so `TLSv1_0` and `TLSv1_1` warn and mean 1.2.
pub(crate) fn check_tls_min_version(
    key: &str,
    v: &str,
    warnings: &mut Vec<String>,
) -> Result<(), ConfigError> {
    match v {
        "TLSv1_2" | "TLSv1_3" => Ok(()),
        "TLSv1_0" | "TLSv1_1" => {
            // unsu text
            let w = format!("tls_min_version {v} is not supported, using TLSv1_2");
            if !warnings.contains(&w) {
                warnings.push(w);
            }
            Ok(())
        }
        // unsu text
        _ => Err(ConfigError::Invalid(format!(
            "{key}: unsupported TLS version {}; use TLSv1_2 or TLSv1_3",
            quote(v)
        ))),
    }
}

/// Headers that frame the message or belong to the connection (ruling M5-Q35).
const FRAMING: [&str; 8] = [
    "content-length",
    "transfer-encoding",
    "connection",
    "keep-alive",
    "te",
    "trailer",
    "upgrade",
    "proxy-connection",
];

/// Whether every header can be sent (rulings M5-Q19, Q35). An error leaves the value out.
pub(crate) fn check_response_headers(c: &HttpConfig) -> Result<(), ConfigError> {
    for (name, value) in &c.response_headers {
        let problem = if HeaderName::from_bytes(name.as_bytes()).is_err() {
            format!("{} is not a header name", quote(name))
        } else if FRAMING.iter().any(|f| f.eq_ignore_ascii_case(name)) {
            format!("{} cannot be set, it frames the message", quote(name))
        } else if HeaderValue::from_bytes(value.as_bytes()).is_err() {
            format!("the value of {} is not a header value", quote(name))
        } else {
            continue;
        };
        // unsu text
        return Err(ConfigError::Invalid(format!(
            "http_config.response_headers: {problem}"
        )));
    }
    Ok(())
}

/// The typed config of a merged, key-checked `tree`, with its warnings.
#[allow(clippy::too_many_lines)]
pub(crate) fn build(
    mut tree: Map,
    dev: bool,
    warnings: &mut Vec<String>,
) -> Result<Config, ConfigError> {
    let encrypt = match tree.remove("encrypt") {
        Some(Node::Str(s)) => Some(s),
        _ => None,
    };
    let t = Tree(tree);
    let server = t.bool("server").unwrap_or(false);

    // config.md §9.2: several addresses are refused before they are parsed.
    let bind = t.str("bind_addr").unwrap_or("0.0.0.0");
    if !bind.contains("{{") && bind.split_whitespace().nth(1).is_some() {
        return Err(ConfigError::Invalid(
            "bind_addr cannot contain multiple addresses. Use 'addresses.{dns,http,https}' instead."
                .to_owned(),
        ));
    }
    let bind_addr = addr("bind_addr", bind)?;
    let advertise_addr = opt_addr(&t, "advertise_addr")?;
    if advertise_addr.is_some_and(|a| a.to_canonical().is_unspecified()) {
        return Err(ConfigError::Invalid(
            "Advertise address cannot be 0.0.0.0, :: or [::]".to_owned(),
        ));
    }
    let advertise_addr_wan = opt_addr(&t, "advertise_addr_wan")?;
    if advertise_addr_wan.is_some_and(|a| a.to_canonical().is_unspecified()) {
        // ruling: M4c-Q50. unsu text
        return Err(ConfigError::Invalid(
            "advertise_addr_wan cannot be 0.0.0.0, :: or [::]".to_owned(),
        ));
    }
    let client_addr = addrs("client_addr", t.str("client_addr").unwrap_or("127.0.0.1"))?;
    let listen = |key: &str| {
        t.str(key).map_or_else(
            || some_addrs("client_addr", client_addr.clone()),
            |s| some_addrs(key, addrs(key, s)?),
        )
    };
    let mut dns_addrs = addrs("addresses.dns", t.str("addresses.dns").unwrap_or(""))?;
    if dns_addrs.is_empty() {
        // config.md §5.2, as observed for `addresses.http`.
        dns_addrs.clone_from(&client_addr);
    }
    let addresses = Addresses {
        dns: dns_addrs,
        http: listen("addresses.http")?,
        https: listen("addresses.https")?,
    };

    let expect = t.int("bootstrap_expect").unwrap_or(0);
    if expect < 0 {
        return Err(ConfigError::Invalid(format!(
            "bootstrap_expect cannot be {expect}. Must be greater than or equal to zero"
        )));
    }
    let mut bootstrap_expect: u32 = narrow("bootstrap_expect", expect)?;
    let raft_protocol = t.int("raft_protocol").unwrap_or(3);
    if raft_protocol != 3 {
        return Err(ConfigError::Invalid(format!(
            "raft_protocol version {raft_protocol} is not supported by this version of Consul"
        )));
    }
    let raft_snapshot_threshold = match t.int("raft_snapshot_threshold") {
        // ruling: M4d-Q102. unsu text, in the form of `raft_multiplier`'s.
        Some(n @ ..=0) => {
            return Err(ConfigError::Invalid(format!(
                "raft_snapshot_threshold cannot be {n}. Must be greater than zero"
            )));
        }
        _ => t.num("raft_snapshot_threshold", 16384)?,
    };
    let http_max_conns_per_client = t.limit("limits.http_max_conns_per_client", 200)?;
    let max_body = "limits.http_max_request_body_size";
    let http_max_request_body_size = match t.int(max_body) {
        Some(n @ ..=0) => {
            // http-api.md §9.14
            return Err(ConfigError::Invalid(format!(
                "{max_body} must be strictly positive, was: {n}"
            )));
        }
        _ => t.num(max_body, 524_288)?,
    };
    let kv_max_value_size = t.num("limits.kv_max_value_size", 524_288)?;
    let raft_multiplier = match t.int("performance.raft_multiplier") {
        None => 5,
        Some(n @ 1..=10) => narrow("performance.raft_multiplier", n)?,
        Some(n) => {
            return Err(ConfigError::Invalid(format!(
                "performance.raft_multiplier cannot be {n}. Must be between 1 and 10"
            )));
        }
    };

    let ports = Ports {
        server: t.port("ports.server", 8300)?,
        serf_lan: t.port("ports.serf_lan", 8301)?,
        serf_wan: t.port("ports.serf_wan", 8302)?,
        http: t.port("ports.http", 8500)?,
        https: t.port("ports.https", -1)?,
        dns: t.port("ports.dns", 8600)?,
        // Not opened yet, so a config with a wrong one starts.
        grpc: t.num("ports.grpc", -1)?,
        grpc_tls: t.num("ports.grpc_tls", 8503)?,
    };
    if server && ports.serf_lan <= 0 {
        // A server cannot run without its LAN pool, whose port the others must know. unsu text
        return Err(bad_port("ports.serf_lan", ports.serf_lan.into()));
    }

    // Deprecated top-level TLS keys feed `tls.defaults` (config.md §5.4).
    let top = Tls {
        ca_file: t.str("ca_file").map(PathBuf::from),
        ca_path: None,
        cert_file: t.str("cert_file").map(PathBuf::from),
        key_file: t.str("key_file").map(PathBuf::from),
        verify_incoming: t.bool("verify_incoming").unwrap_or(false),
        verify_outgoing: t.bool("verify_outgoing").unwrap_or(false),
        verify_server_hostname: t.bool("verify_server_hostname").unwrap_or(false),
        tls_min_version: t
            .str("tls_min_version")
            .map_or_else(|| tls_defaults().tls_min_version, str::to_owned),
    };
    for key in [
        "tls_min_version",
        "tls.defaults.tls_min_version",
        "tls.internal_rpc.tls_min_version",
        "tls.https.tls_min_version",
    ] {
        if let Some(v) = t.str(key) {
            check_tls_min_version(key, v, warnings)?;
        }
    }
    // ruling: M5-Q34. One of the two would win without a word, a `false` over a `true` too.
    for (old, new) in [
        ("verify_incoming", "tls.defaults.verify_incoming"),
        ("verify_outgoing", "tls.defaults.verify_outgoing"),
        (
            "verify_server_hostname",
            "tls.defaults.verify_server_hostname",
        ),
        ("verify_incoming_rpc", "tls.internal_rpc.verify_incoming"),
        ("verify_incoming_https", "tls.https.verify_incoming"),
        ("tls_min_version", "tls.defaults.tls_min_version"),
    ] {
        let value = |key: &str| {
            t.bool(key)
                .map(|b| b.to_string())
                .or_else(|| t.str(key).map(quote))
        };
        if let (Some(a), Some(b)) = (value(old), value(new))
            && a != b
        {
            // unsu text
            return Err(ConfigError::Invalid(format!(
                "{old} = {a} contradicts {new} = {b}: remove {old}, which is deprecated"
            )));
        }
    }
    let defaults = t.tls("defaults", &top);
    let mut rpc_fallback = defaults.clone();
    if let Some(v) = t.bool("verify_incoming_rpc") {
        rpc_fallback.verify_incoming = v;
    }
    let internal_rpc = t.tls("internal_rpc", &rpc_fallback);
    let mut https_fallback = defaults.clone();
    if let Some(v) = t.bool("verify_incoming_https") {
        https_fallback.verify_incoming = v;
    }
    let https = t.tls("https", &https_fallback);
    let own_ca = t.str("tls.https.ca_file").or(t.str("tls.https.ca_path"));
    if own_ca.is_some() && ports.https > 0 && !https.verify_incoming {
        // unsu text
        warnings.push(
            "tls.https names a CA, but verify_incoming is off: the HTTPS port does not check its clients"
                .to_owned(),
        );
    }

    let mut bootstrap = t.bool("bootstrap").unwrap_or(false);
    let data_dir = t
        .str("data_dir")
        .filter(|d| !d.is_empty())
        .map(PathBuf::from);
    let datacenter = t.str("datacenter").unwrap_or("dc1").to_owned();
    let node_name = t.str("node_name").map_or_else(hostname, str::to_owned);

    // config.md §9.8, §9.2, §9.5: cross-key checks.
    if !dev && data_dir.is_none() {
        return Err(ConfigError::Invalid("data_dir cannot be empty".to_owned()));
    }
    check_datacenter(&datacenter)?;
    if dev && bootstrap_expect > 0 {
        return Err(ConfigError::Invalid(
            "'bootstrap_expect > 0' not allowed in dev mode".to_owned(),
        ));
    }
    if bootstrap_expect > 0 && !server {
        return Err(ConfigError::Invalid(
            "'bootstrap_expect > 0' requires 'server = true'".to_owned(),
        ));
    }
    if bootstrap && !server {
        return Err(ConfigError::Invalid(
            "'bootstrap = true' requires 'server = true'".to_owned(),
        ));
    }
    // config.md §3, §7 (`dup.hcl`): 1 is bootstrap mode; `golden/prec-all`
    // starts with `-bootstrap` and `bootstrap_expect = 1`.
    let from_expect = bootstrap_expect == 1;
    if from_expect {
        // unsu text, assembled: §3 and §7 record only the fragments
        // `BootstrapExpect is set to 1` and `same as Bootstrap mode`.
        warnings
            .push("BootstrapExpect is set to 1; this is the same as Bootstrap mode.".to_owned());
        bootstrap = true;
        bootstrap_expect = 0;
    }
    if bootstrap && bootstrap_expect > 0 {
        return Err(ConfigError::Invalid(
            "'bootstrap_expect > 0' and 'bootstrap = true' are mutually exclusive".to_owned(),
        ));
    }
    if server && ports.server <= 0 {
        return Err(ConfigError::Invalid(
            "server-port must be greater than zero".to_owned(),
        ));
    }
    if t.str("raft_logstore.backend")
        .is_some_and(|b| b != "boltdb" && b != "wal")
    {
        return Err(ConfigError::Invalid(
            "raft_logstore.backend must be one of 'boltdb' or 'wal'".to_owned(),
        ));
    }
    if let Some(at) = encrypt.as_deref().and_then(|k| base64_error(k)) {
        return Err(ConfigError::Invalid(format!(
            "encrypt has invalid key: illegal base64 data at input byte {at}"
        )));
    }

    let node_meta = t.str_map("node_meta");
    if let Err(why) = unsu_structs::check_meta(&node_meta) {
        // config.md §5.1
        return Err(ConfigError::Invalid(format!("node_meta invalid: {why}")));
    }
    let tagged_addresses = tagged_addresses(t.str_map("tagged_addresses"))?;

    // Warnings, as `consul validate` prints them (config.md §2, §9.2, §9.8).
    if !node_name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        warnings.push(format!(
            "Node name {} will not be discoverable via DNS due to invalid characters. Valid characters include all alpha-numerics and dashes.",
            quote(&node_name)
        ));
    }
    warnings.extend(bootstrap_warnings(
        bootstrap && !from_expect,
        bootstrap_expect,
    ));
    let ui_old = t.bool("ui");
    if ui_old.is_some() {
        // golden `validate-uidir.stderr`
        warnings.push(
            "The 'ui' field is deprecated. Use the 'ui_config.enabled' field instead.".to_owned(),
        );
    }

    Ok(Config {
        dev,
        datacenter,
        data_dir,
        server,
        bootstrap,
        bootstrap_expect,
        node_name,
        node_id: t.str("node_id").map(str::to_owned),
        node_meta,
        tagged_addresses,
        bind_addr,
        advertise_addr,
        advertise_addr_wan,
        client_addr,
        serf_lan: opt_addr(&t, "serf_lan")?,
        serf_wan: opt_addr(&t, "serf_wan")?,
        domain: t.str("domain").unwrap_or("consul.").to_owned(),
        alt_domain: t.str("alt_domain").unwrap_or_default().to_owned(),
        ports,
        addresses,
        dns: dns(&t, warnings)?,
        http_config: HttpConfig {
            response_headers: t.str_map("http_config.response_headers"),
            allow_write_http_from: t
                .strings("http_config.allow_write_http_from")
                .iter()
                .map(|s| cidr("allow_write_http_from", s))
                .collect::<Result<_, _>>()?,
            block_endpoints: t.strings("http_config.block_endpoints"),
            use_cache: t.bool("http_config.use_cache").unwrap_or(true),
        },
        enable_script_checks: t.bool("enable_script_checks").unwrap_or(false),
        enable_local_script_checks: t.bool("enable_local_script_checks").unwrap_or(false),
        enable_agent_tls_for_checks: t.bool("enable_agent_tls_for_checks").unwrap_or(false),
        disable_http_unprintable_char_filter: t
            .bool("disable_http_unprintable_char_filter")
            .unwrap_or(false),
        discovery_max_stale: t.dur_or("discovery_max_stale", Duration::ZERO)?,
        use_streaming_backend: t.bool("use_streaming_backend").unwrap_or(true),
        compat_mode: t.bool("compat_mode").unwrap_or(false),
        // config.md §3.1: an empty entry is dropped.
        retry_join: (t.strings("retry_join").into_iter())
            .filter(|entry| !entry.is_empty())
            .collect(),
        retry_interval: t.positive_dur_or("retry_interval", Duration::from_secs(30))?,
        retry_max: t.num("retry_max", 0)?,
        rejoin_after_leave: t.bool("rejoin_after_leave").unwrap_or(false),
        raft_protocol: narrow("raft_protocol", raft_protocol)?,
        raft_snapshot_threshold,
        raft_snapshot_interval: t.dur("raft_snapshot_interval")?,
        raft_trailing_logs: t.num("raft_trailing_logs", 10240)?,
        performance: Performance {
            raft_multiplier,
            rpc_hold_timeout: t
                .positive_dur_or("performance.rpc_hold_timeout", Duration::from_secs(7))?,
            leave_drain_time: t
                .positive_dur_or("performance.leave_drain_time", Duration::from_secs(5))?,
        },
        limits: Limits {
            http_max_conns_per_client,
            https_handshake_timeout: t
                .positive_dur_or("limits.https_handshake_timeout", Duration::from_secs(5))?,
            http_max_request_body_size,
            rpc_handshake_timeout: t
                .positive_dur_or("limits.rpc_handshake_timeout", Duration::from_secs(5))?,
            rpc_client_timeout: t
                .positive_dur_or("limits.rpc_client_timeout", Duration::from_secs(60))?,
            rpc_max_conns_per_client: t.num("limits.rpc_max_conns_per_client", 100)?,
            kv_max_value_size,
            txn_max_req_len: t.num("limits.txn_max_req_len", kv_max_value_size)?,
            restore_max_bytes: t.num_at_most(
                "limits.restore_max_bytes",
                1 << 30,
                RESTORE_USER_MAX_BYTES,
            )?,
            restore_max_elements: t.num_at_most(
                "limits.restore_max_elements",
                1 << 26,
                RESTORE_MAX_ELEMENTS_CEILING,
            )?,
        },
        check_output_max_size: check_output_max_size(&t, warnings)?,
        discard_check_output: t.bool("discard_check_output").unwrap_or(false),
        disable_remote_exec: t.bool("disable_remote_exec").unwrap_or(true),
        check_update_interval: t
            .dur("check_update_interval")?
            .unwrap_or(Duration::from_secs(300)),
        // ruling: M4d-Q102
        session_ttl_min: t.dur("session_ttl_min")?.filter(|d| !d.is_zero()),
        acl_enabled: t.bool("acl.enabled").unwrap_or(false),
        acl_default_policy: t.str("acl.default_policy").unwrap_or("allow").to_owned(),
        reconnect_timeout: t.positive_dur("reconnect_timeout")?,
        reconnect_timeout_wan: t.positive_dur("reconnect_timeout_wan")?,
        leave_on_terminate: t.bool("leave_on_terminate").unwrap_or(!server),
        skip_leave_on_interrupt: t.bool("skip_leave_on_interrupt").unwrap_or(server),
        encrypt: encrypt.map(Secret::from_zeroizing),
        encrypt_verify_incoming: t.bool("encrypt_verify_incoming").unwrap_or(true),
        encrypt_verify_outgoing: t.bool("encrypt_verify_outgoing").unwrap_or(true),
        disable_keyring_file: t.bool("disable_keyring_file").unwrap_or(false),
        tls: TlsKeys {
            defaults,
            internal_rpc,
            https,
        },
        autopilot: Autopilot {
            cleanup_dead_servers: t.bool("autopilot.cleanup_dead_servers").unwrap_or(true),
            last_contact_threshold: t.positive_dur_or(
                "autopilot.last_contact_threshold",
                Duration::from_millis(200),
            )?,
            max_trailing_logs: t.num("autopilot.max_trailing_logs", 250)?,
            min_quorum: t.num("autopilot.min_quorum", 0)?,
            server_stabilization_time: t.dur_or(
                "autopilot.server_stabilization_time",
                Duration::from_secs(10),
            )?,
        },
        log_level: t.str("log_level").unwrap_or("info").to_owned(),
        log: log(&t, warnings)?,
        telemetry: Telemetry {
            prometheus_retention_time: t
                .dur_or("telemetry.prometheus_retention_time", Duration::ZERO)?,
            disable_hostname: t.bool("telemetry.disable_hostname").unwrap_or(false),
        },
        ui: t.bool("ui_config.enabled").unwrap_or(false) || ui_old.unwrap_or(false),
    })
}

#[cfg(test)]
mod tests {
    use super::base64_error;

    // req: ARC-6
    #[test]
    fn base64_offsets() {
        for (s, want) in [
            ("", None),
            ("AAAA", None),
            ("AA==", None),
            ("AAA=", None),
            ("bad", Some(0)),
            ("AAAAA", Some(4)),
            ("AA=A", Some(2)),
            ("A===", Some(1)),
            ("AA==AAAA", Some(2)),
            ("AAAA!AAA", Some(4)),
            ("AAA=!", Some(3)),
        ] {
            assert_eq!(base64_error(s), want, "{s}");
        }
    }
}
