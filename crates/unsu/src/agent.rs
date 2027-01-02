//! `unsu agent`: the flags, and a server or client agent from its start to its exit code (rulings
//! M4d-Q105, Q106, M9-Q13).

use std::fs::{self, Permissions};
use std::io::{self, Write as _};
use std::net::{IpAddr, SocketAddr};
use std::os::fd::{AsFd as _, BorrowedFd};
use std::os::unix::fs::PermissionsExt as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{Context as _, anyhow};
use clap::ArgMatches;
use clap::builder::{PathBufValueParser, StringValueParser, TypedValueParser as _};
use kiyome_core::{Clock, Env};
use kiyome_gossip::TokioTransport;
use kiyome_rpc::TokioNet;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpSocket, UdpSocket};
use tokio::runtime::{Handle, Runtime};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};
use unsu_agent::{
    Cache, ClientNode, ClientOptions, Exec, Own, RedbStore, Upstream, Watches, check_watches,
};
use unsu_checks::{Places, Runner, Runs, SOCKETS, System, TlsFiles};
use unsu_cli::flags::{FLAG_NOT_DEFINED, go_bool};
use unsu_cli::io::printable;
use unsu_config::{
    Config, ConfigError, Flags, Format, Live, Loaded, RpcTls, Secret, Source, Sources, load,
};
use unsu_dns::{Dns, DnsServer};
use unsu_http::{Api, HttpServer, Itself, Listener, Operate as _};
use unsu_server::{
    Bootstrap, Gossip, GossipOptions, GossipSockets, NodeOptions, ServerNode, StartError,
    start_warnings,
};
use unsu_telemetry::metrics;

use crate::logfile::LogFile;
use crate::logging::{self, Form, Log};
use crate::operate::Process;
use crate::reload::Reload;

/// How long a `-dev` agent that ends at once waits for its tasks before it removes its directory
/// (unsu value).
const DEV_GRACE: Duration = Duration::from_secs(1);

/// The kernel receive buffer asked for a gossip socket (gossip.md §8.7) and for one of DNS (ruling
/// M6-Q20).
const UDP_BUFFER: usize = 2 << 20;

/// The most checks of the network at once (ruling M11-Q13).
const PLACES: u64 = 1024;

/// The agent flags of `fixtures/cli/golden/help-agent.stdout` that unsu does not have.
const UNSUPPORTED: &[&str] = &[
    "auto-reload-config",
    "default-query-time",
    "disable-host-node-id",
    "grpc-port",
    "grpc-tls-port",
    "join",
    "join-wan",
    "max-query-time",
    "non-voting-server",
    "pid-file",
    "primary-gateway",
    "protocol",
    "read-replica",
    "retry-interval-wan",
    "retry-join-wan",
    "retry-max-wan",
    "segment",
    "serf-lan-allowed-cidrs",
    "serf-wan-allowed-cidrs",
    "syslog",
    "token-dirs",
    "ui-content-path",
    "ui-dir",
];

/// The error `text` of a flag; for one of [`UNSUPPORTED`] one that says so (ruling M4d-Q105).
pub(crate) fn unsupported(text: &str) -> String {
    let name = text.strip_prefix(FLAG_NOT_DEFINED).map(str::trim);
    match name.and_then(|n| n.strip_prefix('-')) {
        Some(name) if UNSUPPORTED.contains(&name) => {
            format!("flag -{name} is not supported by unsu yet")
        }
        _ => text.to_owned(),
    }
}

/// The flags of cli.md §5.1 that unsu has. As with Go's `flag`, the last of a repeated one counts.
#[derive(clap::Args)]
#[command(args_override_self = true)]
pub(crate) struct Args {
    /// Run as a server; without it the agent is a client of the servers that it joins
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    server: Option<bool>,
    /// Run one development server on loopback, with a data directory in the temporary directory that
    /// is removed at the end, but not after a kill (SIGKILL, SIGQUIT) or a crash
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    dev: Option<bool>,
    /// A config file, JSON or HCL by its extension; repeatable
    #[arg(long, value_name = "PATH", value_parser = PathBufValueParser::new().map(Source::File))]
    config_file: Vec<Source>,
    /// A directory of .json and .hcl config files, read in the order of their names; repeatable
    #[arg(long, value_name = "PATH", value_parser = PathBufValueParser::new().map(Source::Dir))]
    config_dir: Vec<Source>,
    /// The format of all config files, whatever their extension: hcl or json
    #[arg(long, value_name = "FORMAT", value_parser = str::parse::<Format>)]
    config_format: Option<Format>,
    /// A piece of HCL config, which counts over files and flags; repeatable
    #[arg(long, value_name = "FRAGMENT", value_parser = StringValueParser::new().map(Source::Hcl))]
    hcl: Vec<Source>,
    /// Where the agent keeps its state
    #[arg(long, value_name = "PATH")]
    data_dir: Option<String>,
    /// The name of this node, unique in the cluster; the hostname by default
    #[arg(long, value_name = "NAME")]
    node: Option<String>,
    /// The ID of this node, a UUID; a random one that the data directory keeps by default
    #[arg(long, value_name = "UUID")]
    node_id: Option<String>,
    /// Metadata of this node; repeatable
    #[arg(long, value_name = "KEY:VALUE")]
    node_meta: Vec<String>,
    /// The datacenter of this node
    #[arg(long, value_name = "NAME")]
    datacenter: Option<String>,
    /// Lead a new cluster alone
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    bootstrap: Option<bool>,
    /// Form a cluster once this many servers are there
    #[arg(long, value_name = "N")]
    bootstrap_expect: Option<i64>,
    /// The address of a server to join, tried until one answers; repeatable
    #[arg(long, value_name = "ADDRESS")]
    retry_join: Vec<String>,
    /// The time between two attempts to join
    #[arg(long, value_name = "DURATION")]
    retry_interval: Option<String>,
    /// The attempts to join before the agent gives up; 0 for no limit
    #[arg(long, value_name = "N")]
    retry_max: Option<i64>,
    /// Join the members known before at start, also after a leave
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    rejoin: Option<bool>,
    /// The address the server and gossip ports listen on
    #[arg(long, value_name = "ADDRESS")]
    bind: Option<String>,
    /// The address other agents reach this one at
    #[arg(long, value_name = "ADDRESS")]
    advertise: Option<String>,
    /// The address servers of other datacenters reach this one at
    #[arg(long, value_name = "ADDRESS")]
    advertise_wan: Option<String>,
    /// The address the HTTP and HTTPS API and DNS listen on, or several, separated by spaces
    #[arg(long, value_name = "ADDRESS")]
    client: Option<String>,
    /// Who may write through the HTTP and HTTPS API, as 192.0.2.0/24; everybody by default;
    /// repeatable
    #[arg(long, value_name = "CIDR")]
    allow_write_http_from: Vec<String>,
    /// Run the programs of script and Docker checks, whoever registers them over the API. Prefer
    /// -enable-local-script-checks: with this one everybody who may write runs programs on this host
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    enable_script_checks: Option<bool>,
    /// Run the programs of script and Docker checks that are in the config files
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    enable_local_script_checks: Option<bool>,
    /// The port of the HTTP API; -1 turns it off
    #[arg(long, value_name = "PORT")]
    http_port: Option<i64>,
    /// The port of the HTTPS API, which needs a certificate; off by default
    #[arg(long, value_name = "PORT")]
    https_port: Option<i64>,
    /// The port of DNS, UDP and TCP; -1 turns it off
    #[arg(long, value_name = "PORT")]
    dns_port: Option<i64>,
    /// The domain that DNS answers for; consul. by default
    #[arg(long, value_name = "DOMAIN")]
    domain: Option<String>,
    /// A second domain that DNS answers for
    #[arg(long, value_name = "NAME")]
    alt_domain: Option<String>,
    /// The address of a DNS server for names outside of the domain, with port 53 or `ip:port`;
    /// repeatable
    #[arg(long, value_name = "ADDRESS")]
    recursor: Vec<String>,
    /// The port of the server RPC
    #[arg(long, value_name = "PORT")]
    server_port: Option<i64>,
    /// The address of the LAN gossip
    #[arg(long, value_name = "ADDRESS")]
    serf_lan_bind: Option<String>,
    /// The port of the LAN gossip
    #[arg(long, value_name = "PORT")]
    serf_lan_port: Option<i64>,
    /// The address of the WAN gossip
    #[arg(long, value_name = "ADDRESS")]
    serf_wan_bind: Option<String>,
    /// The port of the WAN gossip; -1 turns it off
    #[arg(long, value_name = "PORT")]
    serf_wan_port: Option<i64>,
    /// The gossip key, base64; every user of this host can read a command line, so prefer a file
    #[arg(long, value_name = "KEY", value_parser = StringValueParser::new().map(Secret::new))]
    encrypt: Option<Secret>,
    /// Keep the gossip keys in memory only
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    disable_keyring_file: Option<bool>,
    /// The Raft protocol version; 3 is the only one
    #[arg(long, value_name = "N")]
    raft_protocol: Option<i64>,
    /// Serve the web UI; no effect yet
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    ui: Option<bool>,
    /// The least severe lines to log: trace, debug, info, warn or error
    #[arg(long, value_name = "LEVEL")]
    log_level: Option<String>,
    /// Log each line as a JSON object
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", value_parser = go_bool)]
    log_json: Option<bool>,
    /// Log to this file too; in a directory, if it ends with a slash, to consul.log
    #[arg(long, value_name = "PATH")]
    log_file: Option<String>,
    /// The size at which a log file is full, 65536 or more; no limit by default
    #[arg(long, value_name = "BYTES")]
    log_rotate_bytes: Option<i64>,
    /// The time after which a new log file begins; 24h by default
    #[arg(long, value_name = "DURATION")]
    log_rotate_duration: Option<String>,
    /// How many full log files stay; 0, the default, for all, and none below 0
    #[arg(long, value_name = "N")]
    log_rotate_max_files: Option<i64>,
    /// The most bytes of the output of a check that are kept; 4096 by default
    #[arg(long = "check_output_max_size", value_name = "BYTES")]
    check_output_max_size: Option<i64>,
}

impl Args {
    /// What [`load`] reads; `given` is what the flags were parsed from, for their order.
    pub(crate) fn sources(self, given: &ArgMatches) -> Sources {
        let mut sources: Vec<(usize, Source)> = Vec::new();
        for (id, values) in [
            ("config_file", self.config_file),
            ("config_dir", self.config_dir),
            ("hcl", self.hcl),
        ] {
            sources.extend(given.indices_of(id).into_iter().flatten().zip(values));
        }
        sources.sort_by_key(|(at, _)| *at);
        Sources {
            sources: sources.into_iter().map(|(_, s)| s).collect(),
            format: self.config_format,
            flags: Flags {
                dev: self.dev.unwrap_or(false),
                server: self.server,
                bootstrap: self.bootstrap,
                bootstrap_expect: self.bootstrap_expect,
                allow_write_http_from: self.allow_write_http_from,
                enable_script_checks: self.enable_script_checks,
                enable_local_script_checks: self.enable_local_script_checks,
                retry_join: self.retry_join,
                recursors: self.recursor,
                retry_interval: self.retry_interval,
                retry_max: self.retry_max,
                data_dir: self.data_dir,
                node: self.node,
                node_id: self.node_id,
                bind: self.bind,
                advertise: self.advertise,
                advertise_wan: self.advertise_wan,
                serf_lan_bind: self.serf_lan_bind,
                serf_wan_bind: self.serf_wan_bind,
                serf_lan_port: self.serf_lan_port,
                serf_wan_port: self.serf_wan_port,
                server_port: self.server_port,
                http_port: self.http_port,
                https_port: self.https_port,
                dns_port: self.dns_port,
                domain: self.domain,
                alt_domain: self.alt_domain,
                client: self.client,
                datacenter: self.datacenter,
                encrypt: self.encrypt,
                disable_keyring_file: self.disable_keyring_file,
                raft_protocol: self.raft_protocol,
                ui: self.ui,
                rejoin: self.rejoin,
                node_meta: self.node_meta,
                log_level: self.log_level,
                log_json: self.log_json,
                log_file: self.log_file,
                log_rotate_bytes: self.log_rotate_bytes,
                log_rotate_duration: self.log_rotate_duration,
                log_rotate_max_files: self.log_rotate_max_files,
                check_output_max_size: self.check_output_max_size,
            },
        }
    }
}

/// A signal the agent handles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Signal {
    /// SIGTERM.
    Terminate,
    /// SIGINT.
    Interrupt,
    /// SIGHUP.
    Hangup,
}

/// Whether the agent leaves its cluster at `s` (config.md §9.9).
fn leaves(cfg: &Config, s: Signal) -> bool {
    match s {
        Signal::Terminate => cfg.leave_on_terminate,
        Signal::Interrupt => !cfg.skip_leave_on_interrupt,
        Signal::Hangup => false,
    }
}

/// Handles the signals from now on.
fn signals() -> io::Result<mpsc::Receiver<Signal>> {
    let (tx, rx) = mpsc::channel(8);
    for (kind, s) in [
        (SignalKind::terminate(), Signal::Terminate),
        (SignalKind::interrupt(), Signal::Interrupt),
        (SignalKind::hangup(), Signal::Hangup),
    ] {
        let (mut stream, tx) = (signal(kind)?, tx.clone());
        tokio::spawn(
            async move { while stream.recv().await.is_some() && tx.send(s).await.is_ok() {} },
        );
    }
    Ok(rx)
}

/// The next signal that ends the agent. A SIGHUP goes to `reloads`, which keeps one until somebody looks.
async fn ending(signals: &mut mpsc::Receiver<Signal>, reloads: &Notify) -> Signal {
    loop {
        match signals.recv().await {
            Some(Signal::Hangup) => {
                info!("caught SIGHUP");
                reloads.notify_one();
            }
            Some(s) => return s,
            None => std::future::pending().await,
        }
    }
}

/// Why the agent does not start, as it is told without a log (config.md §9.8).
fn refused(why: &str) -> String {
    format!("==> {}\n", printable(why))
}

/// Runs the agent of `sources` until it ends.
pub(crate) fn run(sources: Sources) -> ExitCode {
    let log = match Log::new(io::stderr()) {
        Ok(log) => log,
        Err(e) => {
            let _ = writeln!(io::stderr(), "==> cannot start a thread: {e}");
            return ExitCode::FAILURE;
        }
    };
    let ended = run_dev_or_server(sources, &log);
    log.end(ended.as_ref().err().map(|e| refused(&format!("{e:#}"))));
    ended.unwrap_or(ExitCode::FAILURE)
}

/// What starts programs, as soon as it is there.
#[derive(Default)]
pub(crate) struct Started {
    checks: OnceLock<Arc<Runner>>,
    watches: OnceLock<Watches>,
    exec: OnceLock<Exec>,
}
type Slot = Arc<Started>;

fn run_dev_or_server(sources: Sources, log: &Log) -> anyhow::Result<ExitCode> {
    let rt = Runtime::new().context("cannot start the runtime")?;
    let signals = {
        let _in_rt = rt.enter();
        signals().context("cannot handle signals")?
    };
    // Here and not in the start, which a signal can cut short.
    let dev = sources.flags.dev.then(|| {
        tempfile::Builder::new()
            .prefix("unsu-dev-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir()
    });
    let dev = dev
        .transpose()
        .context("cannot create the temporary directory of -dev")?;
    let path = dev.as_ref().map(|d| d.path().to_owned());
    let runner = Slot::default();
    let code = until_end(&rt, serve(sources, path, signals, log.clone(), &runner));
    // Here, as this is on every way out: the runtime is forgotten below, and nobody else would end the programs of
    // checks, watches and `consul exec` (ruling M11-Q11).
    rt.block_on(async {
        let checks = async {
            if let Some(runner) = runner.checks.get() {
                runner.stop().await;
            }
        };
        let watches = async {
            if let Some(watches) = runner.watches.get() {
                watches.stop().await;
            }
        };
        let exec = async {
            if let Some(exec) = runner.exec.get() {
                exec.stop().await;
            }
        };
        tokio::join!(checks, watches, exec)
    });
    if let Some(dir) = dev {
        remove(rt, dir).context("cannot remove the temporary directory of -dev")?;
    } else {
        // The process ends now. What a signal cut short must not see its runtime go before.
        std::mem::forget(rt);
    }
    Ok(code)
}

/// Runs `agent` on `rt`. After a panic, which its hook has logged, the process ends in order too, so
/// the log is written and the directory of `-dev` goes.
fn until_end(rt: &Runtime, agent: impl Future<Output = ExitCode>) -> ExitCode {
    catch_unwind(AssertUnwindSafe(|| rt.block_on(agent))).unwrap_or(ExitCode::FAILURE)
}

/// Removes `dir`, the directory of `-dev`, once the tasks of `rt` have ended, which can still write
/// there, or after [`DEV_GRACE`].
fn remove(rt: Runtime, dir: TempDir) -> io::Result<()> {
    rt.shutdown_timeout(DEV_GRACE);
    dir.close()
}

/// Starts the agent and runs it until it ends; `dev` is the data directory of `-dev`.
async fn serve(
    sources: Sources,
    dev: Option<PathBuf>,
    mut signals: mpsc::Receiver<Signal>,
    log: Log,
    runner: &Slot,
) -> ExitCode {
    let runner = Arc::clone(runner);
    let (rt, is_dev) = (Handle::current(), dev.is_some());
    let reloads = Arc::new(Notify::new());
    let (starting, cut_short) = oneshot::channel::<()>();
    // On a thread of its own: it reads the log and the snapshot in synchronous calls, and with one
    // CPU no signal would arrive meanwhile (ruling M4d-Q106).
    let mut start = tokio::task::spawn_blocking(move || {
        rt.block_on(async {
            tokio::select! {
                agent = start(sources, dev, log, &runner) => agent,
                _ = cut_short => None,
            }
        })
    });
    let agent = tokio::select! {
        agent = &mut start => agent,
        s = ending(&mut signals, &reloads) => {
            warn!(signal = ?s, "ending during the start");
            drop(starting);
            // Every write of a start is crash-safe, so only `-dev`, which removes them, waits.
            if is_dev {
                let _ = tokio::time::timeout(DEV_GRACE, start).await;
            }
            return ExitCode::FAILURE;
        }
    };
    match agent {
        Ok(Some(agent)) => agent.run_until(signals, reloads).await,
        // The reason is on stderr; a panic's too.
        Ok(None) | Err(_) => ExitCode::FAILURE,
    }
}

/// Reads the config, begins the log and starts the agent; `None`, with the reason on stderr, when
/// one of them fails.
async fn start(sources: Sources, dev: Option<PathBuf>, log: Log, runner: &Slot) -> Option<Agent> {
    let ready = configure(&sources, dev.clone()).and_then(|loaded| {
        let env = Env::system().map_err(|e| e.to_string())?;
        begin(&log, &loaded.config, &env)?;
        Ok((loaded, env))
    });
    let (loaded, env) = ready.map_err(|why| log.say(refused(&why))).ok()?;
    let agent = Agent::start(loaded, env, runner, log.clone(), (sources, dev)).await;
    agent
        .map_err(|e| error!("the agent does not start: {e}"))
        .ok()
}

/// Begins the log of `config`.
fn begin(log: &Log, config: &Config, env: &Env) -> Result<(), String> {
    let level = logging::level(&config.log_level)?;
    let form = if config.log.json {
        Form::Json
    } else {
        Form::Text
    };
    let file = LogFile::new(&config.log, form, Arc::clone(env.clock()))?;
    log.init(level, form, file)
}

/// Loads the config, with `dev` for its data directory, and settles which address it advertises.
///
/// # Errors
/// Why the agent cannot run with it.
pub(crate) fn configure(sources: &Sources, dev: Option<PathBuf>) -> Result<Loaded, String> {
    let mut loaded = load(sources).map_err(|e| e.refusal())?;
    let config = &mut loaded.config;
    let private = unsu_sys::private_ipv4()
        .map_err(|e| format!("cannot list the addresses of this host: {e}"))?;
    unsu_config::resolve_advertise(config, &private).map_err(|e| e.refusal())?;
    // `fixtures/config/golden/fail-dev-client.log`: a client agent has to name its own.
    if config.server
        && let Some(dev) = dev
        && let Some(given) = config.data_dir.replace(dev)
    {
        // unsu text (ruling M4d-Q105)
        loaded.warnings.push(format!(
            "-dev keeps no data: the data directory {} is not used",
            given.display()
        ));
    }
    Ok(loaded)
}

/// Logs what the operator should know of a config, never a value of an ignored key.
pub(crate) fn report(loaded: &Loaded) {
    for warning in loaded
        .warnings
        .iter()
        .chain(&start_warnings(&loaded.config))
        .chain(&loaded.exposed)
    {
        warn!("{warning}");
    }
    if !loaded.ignored.is_empty() {
        info!(
            "config keys that have no effect in unsu yet: {}",
            loaded.ignored.join(", ")
        );
    }
    let dir = loaded.config.data_dir.as_deref();
    let mode = dir
        .and_then(|d| fs::metadata(d).ok())
        .map(|m| m.permissions().mode() & 0o777);
    if let (Some(dir), Some(mode)) = (dir, mode)
        && mode & 0o077 != 0
    {
        warn!(
            "other users can get into the data directory {} (mode {mode:04o}): give it mode 0700",
            dir.display()
        );
    }
}

/// `ports.<key>` of `ip`.
fn at(key: &str, ip: IpAddr, port: i32) -> anyhow::Result<SocketAddr> {
    let port = u16::try_from(port).with_context(|| format!("ports.{key}: {port} is not a port"))?;
    Ok(SocketAddr::new(ip, port))
}

async fn listen(key: &str, addr: SocketAddr) -> anyhow::Result<TcpListener> {
    let bound = TcpListener::bind(addr).await;
    bound.map_err(|e| not_bound(key, addr, "TCP", &e))
}

fn not_bound(key: &str, addr: SocketAddr, over: &str, e: &io::Error) -> anyhow::Error {
    anyhow!("ports.{key}: cannot listen on {addr} ({over}): {e}")
}

/// A UDP socket on `addr` with a large buffer, for IPv6 only if `v6_only`.
async fn listen_udp(key: &str, addr: SocketAddr, v6_only: bool) -> anyhow::Result<UdpSocket> {
    let udp = async {
        let udp = if v6_only {
            UdpSocket::from_std(unsu_sys::udp_v6_only(addr)?)?
        } else {
            UdpSocket::bind(addr).await?
        };
        unsu_sys::receive_buffer(&udp, UDP_BUFFER)?;
        Ok(udp)
    };
    udp.await.map_err(|e| not_bound(key, addr, "UDP", &e))
}

/// [`listen_udp`] for DNS. On all addresses a reply has to come from the one that was asked, so each
/// packet says which: from here on, as some come before DNS starts (ruling: M6-Q24).
async fn listen_dns(addr: SocketAddr, v6_only: bool) -> anyhow::Result<UdpSocket> {
    let udp = listen_udp("dns", addr, v6_only).await?;
    if addr.ip().is_unspecified() {
        ask_for_addresses(udp.as_fd(), addr);
    }
    Ok(udp)
}

/// Without the addresses DNS runs all the same.
fn ask_for_addresses(udp: BorrowedFd<'_>, addr: SocketAddr) {
    if let Err(e) = unsu_sys::local_addresses(&udp) {
        // unsu text
        warn!(%addr, "DNS replies over UDP may leave from another address than the one asked: {e}");
    }
}

/// Listens on `addr` for IPv6 only, otherwise as `TcpListener::bind` does.
fn listen_v6_only(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = TcpSocket::new_v6()?;
    unsu_sys::v6_only(&socket)?;
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(1024)
}

/// `port` of each of `ips`, the addresses of the HTTP or HTTPS API or of DNS, and whether to listen
/// there for IPv6 only; none when that is off, with a port of 0 or below (config.md §5.2; dns.md
/// §17).
fn client_addrs(key: &str, ips: &[IpAddr], port: i32) -> anyhow::Result<Vec<(SocketAddr, bool)>> {
    if port <= 0 {
        return Ok(Vec::new());
    }
    let ips: Vec<IpAddr> = ips.iter().map(IpAddr::to_canonical).collect();
    // ruling: M5-Q18: `::` takes the IPv4 port too, unless an IPv4 address is there as well.
    let both = ips.iter().any(IpAddr::is_ipv4);
    let addrs = ips.into_iter();
    let addrs = addrs.map(|ip| Ok((at(key, ip, port)?, both && ip.is_ipv6())));
    addrs.collect()
}

/// Listens on `port` of each of `ips`, as [`client_addrs`] has them.
async fn listen_api(key: &str, ips: &[IpAddr], port: i32) -> anyhow::Result<Vec<TcpListener>> {
    let mut bound = Vec::new();
    for (addr, v6_only) in client_addrs(key, ips, port)? {
        bound.push(if v6_only {
            listen_v6_only(addr).map_err(|e| not_bound(key, addr, "TCP", &e))?
        } else {
            listen(key, addr).await?
        });
    }
    Ok(bound)
}

/// Listens for the gossip pools; gives their sockets and the addresses of the LAN and the WAN pool.
async fn listen_gossip(
    config: &Config,
    has_wan: bool,
) -> anyhow::Result<(
    GossipSockets<TokioTransport>,
    SocketAddr,
    Option<SocketAddr>,
)> {
    let ports = config.ports;
    let lan = config.serf_lan.unwrap_or(config.bind_addr);
    let lan = at("serf_lan", lan, ports.serf_lan)?;
    let mut sockets = GossipSockets {
        transport: TokioTransport,
        lan: gossip("serf_lan", lan).await?,
        wan: None,
    };
    let mut wan = None;
    if has_wan {
        let ip = config.serf_wan.unwrap_or(config.bind_addr);
        let addr = wan.insert(at("serf_wan", ip, ports.serf_wan)?);
        sockets.wan = Some(gossip("serf_wan", *addr).await?);
    }
    Ok((sockets, lan, wan))
}

/// Measures this process and its gossip pools at the start and at the begin of each interval (ruling
/// M13-Q14).
async fn measure(gossip: Gossip, clock: Arc<dyn Clock>) {
    #[expect(clippy::cast_precision_loss, reason = "a figure to look at")]
    let set = |name, labels, value: u64| metrics::gauge(name, labels, value as f64);
    loop {
        let now = clock.now();
        metrics::turn(now.as_second());
        set(
            "runtime.alloc_bytes",
            metrics::NONE,
            unsu_sys::resident_memory(),
        );
        for (wan, network) in [(false, "lan"), (true, "wan")] {
            for (state, members) in gossip.statuses(wan).await.unwrap_or_default() {
                let labels = [("network", network), ("node_state", state)];
                set("memberlist.node.instances", labels, members as u64);
            }
        }
        let length = metrics::INTERVAL * 1000;
        let gone = clock.now().as_millisecond().rem_euclid(length);
        clock
            .sleep(Duration::from_millis((length - gone).unsigned_abs()))
            .await;
    }
}

/// Where `bound` listens, for the log.
fn addresses(bound: &[TcpListener]) -> String {
    let addrs = bound.iter().filter_map(|l| l.local_addr().ok());
    let addrs: Vec<String> = addrs.map(|a| a.to_string()).collect();
    if addrs.is_empty() {
        "off".to_owned()
    } else {
        addrs.join(",")
    }
}

/// The sockets of a gossip pool.
async fn gossip(key: &str, addr: SocketAddr) -> anyhow::Result<(UdpSocket, TcpListener)> {
    let udp = listen_udp(key, addr, false).await?;
    Ok((udp, listen(key, addr).await?))
}

/// `e`, with the data directory it is about where its text leaves that out.
fn named(e: StartError, dir: Option<&Path>) -> anyhow::Error {
    match (&e, dir) {
        (
            StartError::Io(_)
            | StartError::Machine(_)
            | StartError::Log(_)
            | StartError::LogPurged(_)
            | StartError::LogLost,
            Some(dir),
        ) => anyhow!("data directory {}: {e}", dir.display()),
        _ => e.into(),
    }
}

/// The part of an agent that is in the cluster.
enum Node {
    Server(ServerNode<TokioTransport>),
    Client(ClientNode<TokioTransport>),
}

impl Node {
    fn upstream(&self) -> Upstream {
        match self {
            Self::Server(node) => node.server().clone().into(),
            Self::Client(node) => node.client().clone().into(),
        }
    }

    fn gossip(&self) -> Gossip {
        match self {
            Self::Server(node) => node.gossip(),
            Self::Client(node) => node.gossip(),
        }
    }

    fn fatal(&self) -> watch::Receiver<Option<String>> {
        match self {
            Self::Server(node) => node.fatal(),
            Self::Client(node) => node.fatal(),
        }
    }

    /// Leaves, and still answers.
    async fn leave(&self) {
        match self {
            Self::Server(node) => node.leave().await,
            Self::Client(node) => node.leave().await,
        }
    }

    async fn shutdown(self, leave: bool) {
        match self {
            Self::Server(node) => node.shutdown(leave).await,
            Self::Client(node) => node.shutdown(leave).await,
        }
    }
}

/// What [`Node`] starts with.
pub(crate) enum Options {
    /// With the address of the RPC port.
    Server(Box<NodeOptions>, SocketAddr),
    Client(Box<ClientOptions>),
}

impl Options {
    pub(crate) fn from_config(config: &Arc<Config>, env: &Env) -> anyhow::Result<Self> {
        let (cfg, ids) = (Arc::clone(config), &**env.ids());
        let named = |e| named(e, config.data_dir.as_deref());
        if !config.server {
            let opts = ClientOptions::from_config(cfg, ids);
            return opts.map(|o| Self::Client(Box::new(o))).map_err(named);
        }
        let mut opts = NodeOptions::from_config(cfg, ids).map_err(named)?;
        if config.dev {
            opts.server.bootstrap = Bootstrap::Single;
        }
        let rpc = at("server", config.bind_addr, config.ports.server)?;
        Ok(Self::Server(Box::new(opts), rpc))
    }

    pub(crate) fn rpc_tls(&self) -> Option<&RpcTls> {
        match self {
            Self::Server(opts, _) => opts.server.tls.as_ref(),
            Self::Client(opts) => opts.identity.tls.as_ref(),
        }
    }

    fn gossip(&self) -> &GossipOptions {
        match self {
            Self::Server(opts, _) => &opts.gossip,
            Self::Client(opts) => &opts.gossip,
        }
    }

    /// The node ID, where the others reach the node, and the RPC port.
    fn identity(&self) -> (u128, String, Option<SocketAddr>) {
        match self {
            Self::Server(opts, rpc) => {
                let server = &opts.server;
                (server.node_id, server.rpc_addr.clone(), Some(*rpc))
            }
            Self::Client(opts) => {
                let own = &opts.identity;
                (own.node_id, own.ip.to_string(), None)
            }
        }
    }

    /// The outer error is that of the RPC port.
    async fn start(
        self,
        gossip: GossipSockets<TokioTransport>,
        env: Env,
    ) -> anyhow::Result<Result<Node, StartError>> {
        Ok(match self {
            Self::Server(opts, rpc) => {
                let rpc = listen("server", rpc).await?;
                let node = ServerNode::start(TokioNet, rpc, gossip, *opts, env).await;
                node.map(Node::Server)
            }
            Self::Client(opts) => {
                let node = Box::pin(ClientNode::start(TokioNet, gossip, *opts, env)).await;
                node.map(Node::Client)
            }
        })
    }
}

/// The TLS that `config` gives the checks.
pub(crate) fn checks_files(config: &Config) -> Result<TlsFiles, ConfigError> {
    let tls = unsu_config::checks_tls(config)?;
    Ok(TlsFiles {
        ca: tls.ca,
        own: tls.own,
    })
}

/// What runs the checks of an agent with `config`; `slot` has it, too.
fn runs(config: &Config, slot: &Slot) -> anyhow::Result<Arc<Runner>> {
    let runner = Runner::new(Arc::new(System::default()), checks_files(config)?);
    let runner = runner.context("tls.defaults, for checks")?;
    let runner = Arc::new(runner.output_max(config.check_output_max_size));
    runner.discard(config.discard_check_output);
    Ok(Arc::clone(slot.checks.get_or_init(|| runner)))
}

/// How many checks run at once: they get a quarter of the files that this process may open.
fn places() -> Places {
    let files = unsu_sys::open_files().unwrap_or(PLACES);
    let places = (files / 4 / SOCKETS as u64).clamp(1, PLACES);
    Places::new(usize::try_from(places).unwrap_or(1))
}

/// What the agent is, for its log.
fn kind(config: &Config) -> &'static str {
    if config.server { "server" } else { "client" }
}

/// A running agent.
pub(crate) struct Agent {
    config: Arc<Config>,
    node: Node,
    /// Its services and checks.
    own: unsu_agent::Agent,
    watches: Watches,
    exec: Exec,
    cache: Cache,
    http: HttpServer,
    dns: DnsServer,
    process: Process,
    /// See [`measure`].
    measuring: JoinHandle<()>,
    /// Logs the line of the start.
    started: Box<dyn FnOnce() + Send>,
}

impl Agent {
    /// Listens on the ports of the node, the API and DNS, then starts all three. An error leaves
    /// nothing running but what `runner` has, which is there as soon as a check can run. `sources` is what
    /// `loaded` was read from, and `dev` the directory of `-dev`, for a reload.
    #[expect(clippy::too_many_lines, reason = "one step after the other")]
    pub(crate) async fn start(
        loaded: Loaded,
        env: Env,
        runner: &Slot,
        log: Log,
        (sources, dev): (Sources, Option<PathBuf>),
    ) -> anyhow::Result<Self> {
        report(&loaded);
        // Each client connection holds a file, and Raft and gossip need some, too.
        if let Err(e) = unsu_sys::raise_open_files() {
            warn!("cannot raise the soft limit of open files to the hard one: {e}");
        }
        let (config, definitions) = (Arc::new(loaded.config), loaded.definitions);
        let watches = loaded.watches;
        let dir = config.data_dir.as_deref();
        // Before anything is written or a port is bound.
        let tls = unsu_config::https_tls(&config)?.map(Live::from);
        let checks = runs(&config, runner)?;
        // Not with the certificate of the agent, which checks can have.
        let sends = Runner::new(Arc::new(System::default()), TlsFiles::default());
        let sends = sends.context("the CAs of the system, for watches")?;
        Dns::check(&config)?;
        // The start of the services says the warnings.
        unsu_agent::check_files(definitions.clone(), (&*config).into())?;
        let (watches, warnings) = check_watches(watches).map_err(|e| anyhow!(e))?;
        for warning in warnings {
            warn!("{warning}");
        }
        // Before the node ID is there, which tells the store that the agent has run before.
        let of = dir.ok_or(StartError::NoDataDir)?;
        let store =
            RedbStore::open(of).map_err(|e| anyhow!("data directory {}: {e}", of.display()))?;
        let opts = Options::from_config(&config, &env)?;
        let ports = config.ports;
        let (sockets, lan, wan) = listen_gossip(&config, opts.gossip().wan.is_some()).await?;
        let http = listen_api("http", &config.addresses.http, ports.http).await?;
        let https = listen_api("https", &config.addresses.https, ports.https).await?;
        let dns_tcp = listen_api("dns", &config.addresses.dns, ports.dns).await?;
        let mut dns_udp = Vec::new();
        for (addr, v6_only) in client_addrs("dns", &config.addresses.dns, ports.dns)? {
            dns_udp.push(listen_dns(addr, v6_only).await?);
        }
        let (id, advertise, rpc) = opts.identity();
        let rpc_tls = opts.rpc_tls().cloned();
        let own = Own::new(&config, id);
        let node = Box::pin(opts.start(sockets, env.clone())).await?;
        let node = node.map_err(|e| named(e, dir))?;
        let (upstream, about) = (node.upstream(), (Arc::clone(&config), own));
        let own = unsu_agent::Agent::start(
            upstream,
            Arc::new(store),
            definitions,
            about,
            node.gossip(),
            (Arc::clone(&checks) as Arc<dyn Runs>, places()),
            env.clone(),
        );
        let own = match own.await {
            Ok(own) => own,
            Err(e) => {
                node.shutdown(false).await;
                return Err(e.into());
            }
        };
        let on = [&http, &https, &dns_tcp].map(|bound| addresses(bound));
        let off =
            |addr: Option<SocketAddr>| addr.map_or_else(|| "off".to_owned(), |a| a.to_string());
        let c = Arc::clone(&config);
        let started = Box::new(move || {
            info!(
                version = env!("CARGO_PKG_VERSION"),
                node_id = %uuid::Uuid::from_u128(id),
                node_name = c.node_name,
                datacenter = c.datacenter,
                data_dir = %c.data_dir.as_deref().unwrap_or(Path::new("")).display(),
                %advertise,
                rpc = %off(rpc),
                serf_lan = %lan,
                serf_wan = %off(wan),
                http = %on[0],
                https = %on[1],
                dns = %on[2],
                "unsu {} started",
                kind(&c)
            );
        });
        let plain = http.into_iter().map(|tcp| Listener { tcp, tls: None });
        let of_https = tls.clone();
        let secure = https.into_iter().map(move |tcp| Listener {
            tcp,
            tls: of_https.clone(),
        });
        let live = Live::from(Arc::clone(&config));
        let api = Api::new(node.upstream(), live.clone(), node.gossip());
        let cache = Cache::new(node.upstream(), Arc::clone(&config), env.clone());
        let dns = Dns::new(node.upstream(), Arc::clone(&config), env.clone())?;
        let dns = dns.with_cache(cache.clone());
        let clock = Arc::clone(env.clock());
        let api = api.with_own(own.clone()).with_cache(cache.clone());
        let watches = Watches::start(
            watches,
            Arc::new(Itself::new(api.clone())),
            Arc::new(sends),
            env.clone(),
        );
        let watches = runner.watches.get_or_init(|| watches).clone();
        let events = own.events().remote_exec();
        let exec = Exec::start(
            events,
            node.upstream(),
            &config,
            id,
            Arc::clone(env.clock()),
        );
        let exec = runner.exec.get_or_init(|| exec).clone();
        let process = Process::new(Reload {
            sources,
            dev,
            node_id: id,
            env,
            config: live,
            own: own.clone(),
            watches: watches.clone(),
            rpc: rpc_tls,
            https: tls,
            dns: dns.clone(),
            checks,
            log,
            reader: Arc::new(Semaphore::new(1)),
        });
        let api = api.with_operate(Arc::new(process.clone()));
        let http = HttpServer::start(plain.chain(secure).collect(), api);
        let dns = DnsServer::start(dns_udp, dns_tcp, dns);
        let measuring = tokio::spawn(measure(node.gossip(), clock));
        Ok(Self {
            config,
            node,
            own,
            watches,
            exec,
            cache,
            http,
            dns,
            process,
            measuring,
            started,
        })
    }

    /// Runs until a signal, a leave over HTTP or [`Node::fatal`] ends the agent, then stops the API, DNS and the
    /// node; its exit code (config.md §9.9; ruling M4d-Q106). A second signal cuts the stop short.
    pub(crate) async fn run_until(
        self,
        mut signals: mpsc::Receiver<Signal>,
        reloads: Arc<Notify>,
    ) -> ExitCode {
        // Only now: the ID of a refused start can be wrong or freshly drawn, and the refusals send
        // the operator to this line for the right one (ruling M4d-Q104). And a signal before this
        // ends the start without a leave, whatever the config says.
        (self.started)();
        let kind = kind(&self.config);
        let mut fatal = self.node.fatal();
        let (process, hangups) = (self.process.clone(), Arc::clone(&reloads));
        let hangups = tokio::spawn(async move {
            loop {
                hangups.notified().await;
                // The log has what came of it.
                let _ = process.reload().await;
            }
        });
        let (leave, asked) = tokio::select! {
            s = ending(&mut signals, &reloads) => {
                let leave = leaves(&self.config, s);
                info!(signal = ?s, leaving = if leave { "yes" } else { "no" }, "stopping");
                (leave, false)
            }
            () = self.process.asked() => {
                info!(leaving = "yes", "stopping, as the HTTP API was asked to");
                (true, true)
            }
            _ = fatal.wait_for(Option::is_some) => (false, false),
        };
        hangups.abort();
        // ruling: M5-Q15, M6-Q28: the API and DNS first, so that open requests get their answer.
        // The node ends no blocked read. The services before the node, which removes them if it leaves.
        let stop = async {
            tokio::join!(self.watches.stop(), self.exec.stop());
            if asked {
                // ruling: M13-Q9: the answer says that the pools are left.
                self.own.shutdown().await;
                self.node.leave().await;
                self.process.left();
            }
            tokio::join!(self.http.shutdown(), self.dns.shutdown());
            self.cache.stop();
            // It can hold a pool.
            self.measuring.abort();
            let _ = self.measuring.await;
            self.own.shutdown().await;
            self.node.shutdown(leave && !asked).await;
        };
        tokio::select! {
            () = stop => {}
            s = ending(&mut signals, &reloads) => {
                warn!(signal = ?s, "ending at once, before the {kind} has stopped");
                return ExitCode::FAILURE;
            }
        }
        if let Some(reason) = fatal.borrow().as_deref() {
            // It can quote a peer.
            error!("the agent had to end: {reason:?}");
            return ExitCode::FAILURE;
        }
        if leave {
            // Whether it is out of the cluster, `Node::shutdown` says.
            info!("the {kind} has stopped after a leave");
            ExitCode::SUCCESS
        } else {
            info!("the {kind} has stopped without a leave");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::ffi::OsString;

    use unsu_cli::Io;

    use super::*;
    use crate::logging::captured::Log as Captured;
    use crate::{agent_command, agent_sources, support};

    /// Shows one setting.
    type Shown = fn(&Config) -> String;

    /// What `unsu agent <args>` loads.
    fn sources(args: &[&str]) -> Sources {
        let (mut stdin, mut out, mut err) = (io::empty(), Vec::new(), Vec::new());
        let mut io = Io::new(&mut stdin, &mut out, &mut err);
        agent_sources(args.iter().map(OsString::from).collect(), &mut io).unwrap()
    }

    fn config(args: &[&str]) -> Config {
        load(&sources(args)).unwrap().config
    }

    // req: SEC-004
    #[test]
    fn a_refusal_does_not_steer_the_terminal() {
        assert_eq!(refused("a\u{1b}[2J\n\tb"), "==> a\\x1b[2J\n\tb\n");
    }

    // req: DNS-006
    #[tokio::test]
    async fn a_packet_that_waits_for_dns_to_start_has_its_address() {
        // ruling: M6-Q24
        let addr = "0.0.0.0:0".parse().unwrap();
        let udp = listen_dns(addr, false).await.unwrap();
        let port = udp.local_addr().unwrap().port();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        client.send_to(b"query", ("127.0.0.2", port)).await.unwrap();
        udp.readable().await.unwrap();
        let (_, _, asked) = unsu_sys::receive_at(&udp, &mut [0; 8]).unwrap();
        assert_eq!(asked, Some([127, 0, 0, 2].into()));
    }

    // req: DNS-006
    #[test]
    fn dns_warns_if_it_cannot_ask_for_the_addresses() {
        // No socket of IP, so the system refuses.
        let (socket, _other) = std::os::unix::net::UnixDatagram::pair().unwrap();
        let addr = "0.0.0.0:8600".parse().unwrap();
        let log = Captured::of("info", || ask_for_addresses(socket.as_fd(), addr));
        let text = "may leave from another address than the one asked";
        for part in [" WARN ", text, "0.0.0.0:8600"] {
            assert!(log.contains(part), "{log}");
        }
    }

    // req: CLI-002
    #[test]
    fn leave_follows_the_two_settings() {
        // config.md §9.9: signal, leave_on_terminate, skip_leave_on_interrupt, leaves.
        for (s, on_term, skip_int, want) in [
            (Signal::Terminate, false, true, false),
            (Signal::Terminate, false, false, false),
            (Signal::Terminate, true, true, true),
            (Signal::Terminate, true, false, true),
            (Signal::Interrupt, false, true, false),
            (Signal::Interrupt, false, false, true),
            (Signal::Interrupt, true, true, false),
            (Signal::Interrupt, true, false, true),
        ] {
            let hcl =
                format!("leave_on_terminate = {on_term}\nskip_leave_on_interrupt = {skip_int}");
            let cfg = config(&["-dev", "-hcl", &hcl]);
            assert_eq!(leaves(&cfg, s), want, "{s:?} {hcl}");
        }
        let cfg = config(&["-dev", "-hcl", "skip_leave_on_interrupt = false"]);
        assert!(!leaves(&cfg, Signal::Hangup));
        // The defaults of a server (config.md §9.2).
        let cfg = config(&["-dev"]);
        assert!(!leaves(&cfg, Signal::Terminate));
        assert!(!leaves(&cfg, Signal::Interrupt));
    }

    // req: CLI-002
    #[test]
    #[allow(clippy::too_many_lines)] // a table
    fn every_flag_reaches_the_config() {
        let tmp = tempfile::tempdir().unwrap();
        let path = |name: &str| tmp.path().join(name).display().to_string();
        let (hcl, sub, odd) = (path("a.hcl"), path("conf.d"), path("noext"));
        fs::create_dir(&sub).unwrap();
        for file in [&hcl, &format!("{sub}/b.hcl"), &odd] {
            fs::write(file, "node_name = \"from-file\"\n").unwrap();
        }
        let id = "00000000-0000-4000-8000-000000000001";
        let key = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=";
        let on = "true";
        // cli.md §5.1: the flag, its value, the flags it needs, what shows it, and how.
        let rows: &[(&str, &str, &[&str], Shown, &str)] = &[
            ("server", on, &[], |c| c.server.to_string(), on),
            ("dev", on, &[], |c| c.dev.to_string(), on),
            (
                "config-file",
                &hcl,
                &[],
                |c| c.node_name.clone(),
                "from-file",
            ),
            (
                "config-dir",
                &sub,
                &[],
                |c| c.node_name.clone(),
                "from-file",
            ),
            (
                "config-format",
                "hcl",
                &["-config-file", &odd],
                |c| c.node_name.clone(),
                "from-file",
            ),
            (
                "hcl",
                "node_name = \"n9\"",
                &[],
                |c| c.node_name.clone(),
                "n9",
            ),
            (
                "data-dir",
                "/d",
                &[],
                |c| c.data_dir.as_ref().unwrap().display().to_string(),
                "/d",
            ),
            ("node", "n1", &[], |c| c.node_name.clone(), "n1"),
            ("node-id", id, &[], |c| c.node_id.clone().unwrap(), id),
            (
                "node-meta",
                "k:v:w",
                &[],
                |c| format!("{:?}", c.node_meta),
                "{\"k\": \"v:w\"}",
            ),
            ("datacenter", "dc7", &[], |c| c.datacenter.clone(), "dc7"),
            (
                "bootstrap",
                on,
                &["-server"],
                |c| c.bootstrap.to_string(),
                on,
            ),
            (
                "bootstrap-expect",
                "3",
                &["-server"],
                |c| c.bootstrap_expect.to_string(),
                "3",
            ),
            (
                "retry-join",
                "192.0.2.1",
                &[],
                |c| c.retry_join.join(","),
                "192.0.2.1",
            ),
            (
                "retry-interval",
                "7s",
                &[],
                |c| format!("{:?}", c.retry_interval),
                "7s",
            ),
            ("retry-max", "4", &[], |c| c.retry_max.to_string(), "4"),
            ("rejoin", on, &[], |c| c.rejoin_after_leave.to_string(), on),
            (
                "bind",
                "127.0.0.2",
                &[],
                |c| c.bind_addr.to_string(),
                "127.0.0.2",
            ),
            (
                "advertise",
                "192.0.2.2",
                &[],
                |c| c.advertise_addr.unwrap().to_string(),
                "192.0.2.2",
            ),
            (
                "advertise-wan",
                "192.0.2.3",
                &[],
                |c| c.advertise_addr_wan.unwrap().to_string(),
                "192.0.2.3",
            ),
            (
                "client",
                "127.0.0.3",
                &[],
                |c| format!("{:?}", c.client_addr),
                "[127.0.0.3]",
            ),
            (
                "allow-write-http-from",
                "192.0.2.1/24",
                &[],
                |c| {
                    let cidrs = &c.http_config.allow_write_http_from;
                    let same = *cidrs == [unsu_config::Cidr::parse("192.0.2.0/24").unwrap()];
                    same.to_string()
                },
                "true",
            ),
            (
                "enable-script-checks",
                on,
                &[],
                |c| c.enable_script_checks.to_string(),
                on,
            ),
            (
                "enable-local-script-checks",
                on,
                &[],
                |c| c.enable_local_script_checks.to_string(),
                on,
            ),
            (
                "server-port",
                "1001",
                &[],
                |c| c.ports.server.to_string(),
                "1001",
            ),
            (
                "http-port",
                "1004",
                &[],
                |c| c.ports.http.to_string(),
                "1004",
            ),
            (
                "https-port",
                "1005",
                &["-hcl", "cert_file = \"/c\"\nkey_file = \"/k\""],
                |c| c.ports.https.to_string(),
                "1005",
            ),
            ("dns-port", "1006", &[], |c| c.ports.dns.to_string(), "1006"),
            ("domain", "x.", &[], |c| c.domain.clone(), "x."),
            ("alt-domain", "x.", &[], |c| c.alt_domain.clone(), "x."),
            (
                "serf-lan-bind",
                "127.0.0.4",
                &[],
                |c| c.serf_lan.unwrap().to_string(),
                "127.0.0.4",
            ),
            (
                "serf-lan-port",
                "1002",
                &[],
                |c| c.ports.serf_lan.to_string(),
                "1002",
            ),
            (
                "serf-wan-bind",
                "127.0.0.5",
                &[],
                |c| c.serf_wan.unwrap().to_string(),
                "127.0.0.5",
            ),
            (
                "serf-wan-port",
                "-1",
                &[],
                |c| c.ports.serf_wan.to_string(),
                "-1",
            ),
            (
                "encrypt",
                key,
                &[],
                |c| c.encrypt.as_ref().unwrap().expose().to_owned(),
                key,
            ),
            (
                "disable-keyring-file",
                on,
                &[],
                |c| c.disable_keyring_file.to_string(),
                on,
            ),
            ("ui", on, &[], |c| c.ui.to_string(), on),
            ("log-level", "warn", &[], |c| c.log_level.clone(), "warn"),
            ("log-json", on, &[], |c| c.log.json.to_string(), on),
            ("log-file", "/l", &[], |c| c.log.file.clone(), "/l"),
            (
                "log-rotate-bytes",
                "70000",
                &[],
                |c| c.log.rotate_bytes.to_string(),
                "70000",
            ),
            (
                "log-rotate-duration",
                "1h",
                &[],
                |c| format!("{:?}", c.log.rotate_duration),
                "3600s",
            ),
            (
                "log-rotate-max-files",
                "3",
                &[],
                |c| c.log.rotate_max_files.to_string(),
                "3",
            ),
            (
                "check_output_max_size",
                "9000",
                &[],
                |c| c.check_output_max_size.to_string(),
                "9000",
            ),
            (
                "recursor",
                "192.0.2.4",
                &[],
                |c| format!("{:?}", c.dns.recursors),
                "[192.0.2.4:53]",
            ),
        ];
        for (name, value, needs, shown, want) in rows {
            let spaced = if *value == on {
                vec![format!("-{name}")]
            } else {
                vec![format!("-{name}"), (*value).to_owned()]
            };
            for flag in [
                spaced,
                vec![format!("-{name}={value}")],
                vec![format!("--{name}={value}")],
            ] {
                let mut args = vec!["-data-dir=/x"];
                args.extend(*needs);
                args.extend(flag.iter().map(String::as_str));
                assert_eq!(shown(&config(&args)), *want, "{args:?}");
            }
        }
        fs::write(&odd, "{\"node_name\": \"from-json\"}").unwrap();
        let args = ["-data-dir=/x", "-config-format=json", "-config-file", &odd];
        assert_eq!(config(&args).node_name, "from-json");
        // 3 is the only version, and the default.
        for args in [
            &["-raft-protocol", "2"][..],
            &["-raft-protocol=2"],
            &["--raft-protocol=2"],
        ] {
            let e = load(&sources(&[&["-data-dir=/x"], args].concat())).unwrap_err();
            assert!(e.to_string().starts_with("raft_protocol version 2"), "{e}");
        }

        let mut agent = agent_command();
        agent.build();
        let known: BTreeSet<&str> = agent
            .get_arguments()
            .filter_map(clap::Arg::get_long)
            .collect();
        let tested = rows
            .iter()
            .map(|r| r.0)
            .chain(["raft-protocol", "help"])
            .collect();
        assert_eq!(known, tested);
    }

    // req: CLI-002
    #[test]
    fn sources_keep_their_order_and_the_last_of_a_repeated_flag_counts() {
        let given = sources(&[
            "-hcl=a",
            "-config-dir",
            "b",
            "-node=n1",
            "-config-file=c",
            "-hcl",
            "d",
            "-node",
            "n2",
            "-config-dir=e",
            "-retry-join=x",
            "-allow-write-http-from=10.0.0.0/8",
            "-ui",
            "-retry-join=y",
            "-allow-write-http-from",
            "::1/128",
            "-recursor=192.0.2.1",
            "-ui=false",
            "-recursor",
            "192.0.2.2",
        ]);
        assert_eq!(
            format!("{:?}", given.sources),
            r#"[Hcl(<1 bytes>), Dir("b"), File("c"), Hcl(<1 bytes>), Dir("e")]"#
        );
        assert!(matches!(&given.sources[3], Source::Hcl(text) if text == "d"));
        assert_eq!(given.flags.node.as_deref(), Some("n2"));
        assert_eq!(given.flags.ui, Some(false));
        assert_eq!(given.flags.retry_join, ["x", "y"]);
        let writers = ["10.0.0.0/8", "::1/128"];
        assert_eq!(given.flags.allow_write_http_from, writers);
        assert_eq!(given.flags.recursors, ["192.0.2.1", "192.0.2.2"]);
    }

    // req: DNSS-003, CLI-002
    #[test]
    fn recursors_of_the_command_line_come_first() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("a.hcl");
        fs::write(&file, "recursors = [\"192.0.2.3\"]").unwrap();
        let file = format!("-config-file={}", file.display());
        let flags = ["-recursor=192.0.2.1", "-recursor=192.0.2.2"];
        let args = [&["-data-dir=/x", &file][..], &flags].concat();
        let got = config(&args).dns.recursors.into_iter().map(|r| r.ip());
        // dns.md §19
        let want: [IpAddr; 3] = [1, 2, 3].map(|n| [192, 0, 2, n].into());
        assert_eq!(got.collect::<Vec<_>>(), want);
    }

    // req: AGT-001, SEC-004
    #[test]
    fn load_warnings_are_logged_at_start() {
        let hcl = "enable_syslog = true\nprimary_datacenter = \"a-value\"\n\
                   acl {\n  tokens {\n    default = \"a-value\"\n  }\n}\n\
                   bind_addr = \"192.0.2.1\"";
        let mut loaded = load(&sources(&["-server", "-data-dir=/x", "-hcl", hcl])).unwrap();
        assert_eq!(loaded.ignored.len(), 3, "{:?}", loaded.ignored);
        loaded.warnings = vec!["the first".into(), "the second".into()];
        let log = Captured::of("info", || report(&loaded));
        let lines = |level: &str, text: &str| {
            let found = |l: &&str| l.contains(&format!(" {level} ")) && l.contains(text);
            log.lines().filter(found).count()
        };
        for text in [
            "the first",
            "the second",
            "without tls.internal_rpc.verify_incoming",
        ] {
            assert_eq!(lines("WARN", text), 1, "{text}: {log}");
        }
        assert_eq!(log.matches(" INFO ").count(), 1, "{log}");
        assert_eq!(lines("INFO", &loaded.ignored.join(", ")), 1, "{log}");
        assert!(!log.contains("a-value"), "{log}");
    }

    // req: SEC-004
    #[test]
    fn the_dev_directory_goes_after_the_tasks_that_write_there() {
        let (rt, dir) = (Runtime::new().unwrap(), tempfile::tempdir().unwrap());
        let path = dir.path().to_owned();
        let (tx, rx) = std::sync::mpsc::channel();
        let raft = path.join("raft");
        rt.spawn_blocking(move || {
            tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(200));
            let _ = fs::create_dir_all(raft);
            tx.send(()).unwrap();
        });
        rx.recv().unwrap();
        remove(rt, dir).unwrap();
        rx.recv().unwrap();
        assert!(!path.exists());
    }

    // req: RFT-004
    #[test]
    fn a_panic_of_the_main_thread_ends_with_exit_1() {
        let rt = Runtime::new().unwrap();
        assert_eq!(
            until_end(&rt, async { ExitCode::SUCCESS }),
            ExitCode::SUCCESS
        );
        assert_eq!(
            until_end(&rt, async { panic!("on purpose") }),
            ExitCode::FAILURE
        );
    }

    // req: SEC-004
    #[test]
    fn a_key_that_others_can_read_is_warned_about() {
        const KEY: &str = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=";
        let tmp = tempfile::tempdir().unwrap();
        let file = |name: &str, text: &str, mode| {
            let path = tmp.path().join(name);
            fs::write(&path, text).unwrap();
            fs::set_permissions(&path, Permissions::from_mode(mode)).unwrap();
            path.display().to_string()
        };
        let encrypt = format!("encrypt = \"{KEY}\"");
        let sub = tmp.path().join("conf.d");
        fs::create_dir(&sub).unwrap();
        let open = file("open.hcl", &encrypt, 0o604);
        // Read by a group on purpose, or without a key.
        let group = file("group.hcl", &encrypt, 0o640);
        let other = file("other.hcl", "log_level = \"warn\"", 0o644);
        let listed = file(
            "conf.d/a.json",
            &format!("{{\"Encrypt\": \"{KEY}\"}}"),
            0o644,
        );
        let (tls_open, tls_own) = (file("open.pem", "", 0o644), file("own.pem", "", 0o600));
        let tls = |key: &str| {
            format!(
                "tls {{\n  internal_rpc {{\n    cert_file = \"/c\"\n    key_file = \"{key}\"\n  }}\n}}"
            )
        };
        let (tls_open_hcl, tls_own_hcl) = (tls(&tls_open), tls(&tls_own));
        let sub = sub.display().to_string();
        let line = "command line";
        // The flags, and what each line names.
        let rows: &[(&[&str], &[&str])] = &[
            (&[], &[]),
            (&["-encrypt", KEY], &[line]),
            (&["-hcl", &encrypt], &[line]),
            // One line, however often it is there.
            (&["-hcl", &encrypt, "-encrypt", KEY], &[line]),
            (&["-config-file", &open], &[&open]),
            (&["-config-file", &group, "-config-file", &other], &[]),
            (
                &["-config-file", &open, "-config-dir", &sub, "-encrypt", KEY],
                &[&open, &listed, line],
            ),
            (&["-hcl", &tls_open_hcl], &[&tls_open]),
            (&["-hcl", &tls_own_hcl], &[]),
        ];
        for (args, want) in rows {
            let args = [&["-server", "-data-dir=/x", "-bind=127.0.0.1"], *args].concat();
            let loaded = load(&sources(&args)).unwrap();
            let log = Captured::of("info", || report(&loaded));
            let warned: Vec<&str> = log.lines().filter(|l| l.contains(" WARN ")).collect();
            assert_eq!(warned.len(), want.len(), "{args:?}: {log}");
            for (l, want) in warned.iter().zip(*want) {
                assert!(l.contains(want), "{l}");
                assert!(l.contains("every user of this host"), "{l}");
            }
            assert!(!log.contains(&KEY[..40]), "{log}");
        }
    }

    // req: AGT-001
    #[test]
    fn the_config_gets_its_advertise_address_from_the_interfaces() {
        // No socket is opened. Which addresses this host has differs.
        let args = ["-server", "-data-dir=/x", "-bind=0.0.0.0"];
        let mut want = config(&args);
        let private = unsu_sys::private_ipv4().unwrap();
        let resolved = unsu_config::resolve_advertise(&mut want, &private);
        match (configure(&sources(&args), None), resolved) {
            (Ok(got), Ok(())) => {
                assert!(want.advertise_addr.is_some());
                assert_eq!(got.config.advertise_addr, want.advertise_addr);
            }
            (Err(got), Err(e)) => assert_eq!(got, e.to_string()),
            (got, want) => panic!("{got:?} {want:?}"),
        }
    }

    /// The API on the addresses of `list` and a free port. Only sockets, no agent behind them.
    async fn listeners(list: &str) -> Vec<TcpListener> {
        let ips = config(&["-dev", "-client", list]).addresses.http;
        let mut bound = None;
        for _ in 0..20 {
            // Another test can take the port.
            let [port] = support::ports();
            let tried = listen_api("http", &ips, port.into()).await;
            bound = bound.or(tried.ok());
        }
        bound.expect("no free port")
    }

    // req: AGT-001
    #[tokio::test]
    async fn the_api_listens_on_the_addresses_it_is_given() {
        let ips = |bound: &[TcpListener]| -> Vec<String> {
            let ips = bound.iter().map(|l| l.local_addr().unwrap().ip());
            ips.map(|ip| ip.to_string()).collect()
        };
        assert_eq!(ips(&listeners("::ffff:127.0.0.1").await), ["127.0.0.1"]);
        // config.md §5.2: off.
        for port in [0, -1] {
            let bound = listen_api("http", &[[127, 0, 0, 1].into()], port).await;
            assert_eq!(bound.unwrap().len(), 0);
        }
        if std::net::TcpListener::bind("[::1]:0").is_err() {
            return; // This host has no IPv6.
        }
        // ruling: M5-Q18
        assert_eq!(ips(&listeners("0.0.0.0 ::").await), ["0.0.0.0", "::"]);
        let any = listeners("::").await;
        let port = any[0].local_addr().unwrap().port();
        for to in ["127.0.0.1", "::1"] {
            let to = (to.parse::<IpAddr>().unwrap(), port);
            assert!(std::net::TcpStream::connect(to).is_ok(), "{to:?}");
        }
    }

    /// A development agent on loopback, with data in `dir`.
    async fn dev(dir: &Path, hcl: &str) -> Agent {
        for _ in 0..20 {
            let [server, lan, wan, http, dns] = support::ports();
            let ports = [
                format!("-server-port={server}"),
                format!("-serf-lan-port={lan}"),
                format!("-serf-wan-port={wan}"),
                format!("-http-port={http}"),
                format!("-dns-port={dns}"),
            ];
            let mut args: Vec<&str> = ports.iter().map(String::as_str).collect();
            args.extend(["-dev", "-hcl", hcl]);
            let (sources, dir) = (sources(&args), Some(dir.to_owned()));
            let loaded = configure(&sources, dir.clone()).unwrap();
            match Agent::start(
                loaded,
                Env::system().unwrap(),
                &Slot::default(),
                Log::new(io::sink()).unwrap(),
                (sources, dir),
            )
            .await
            {
                Ok(agent) => return agent,
                Err(e) if e.to_string().contains("Address already in use") => {}
                Err(e) => panic!("{e}"),
            }
        }
        panic!("no free port");
    }

    // req: API-009
    #[tokio::test(flavor = "multi_thread")]
    async fn the_api_shows_the_pools_of_the_agent() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let tmp = tempfile::tempdir().unwrap();
        let agent = dev(tmp.path(), "node_name = \"made-up\"").await;
        let port = u16::try_from(agent.config.ports.http).unwrap();
        for (query, name) in [("", "made-up"), ("?wan=1", "made-up.dc1")] {
            let to = ("127.0.0.1", port);
            let mut api = tokio::net::TcpStream::connect(to).await.unwrap();
            let ask = format!(
                "GET /v1/agent/members{query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            );
            api.write_all(ask.as_bytes()).await.unwrap();
            let mut answer = String::new();
            api.read_to_string(&mut answer).await.unwrap();
            assert!(answer.contains(&format!("\"Name\":\"{name}\"")), "{query}");
        }
        agent.http.shutdown().await;
        agent.node.shutdown(false).await;
    }

    // req: ARC-6 (ruling M13-Q3)
    #[tokio::test]
    async fn sighup_during_the_start_is_kept() {
        let (tx, mut rx) = mpsc::channel(3);
        for s in [Signal::Hangup, Signal::Hangup, Signal::Terminate] {
            tx.send(s).await.unwrap();
        }
        let reloads = Notify::new();
        assert_eq!(ending(&mut rx, &reloads).await, Signal::Terminate);
        // One reload for all that came before anybody could do it.
        reloads.notified().await;
        let more = tokio::time::timeout(Duration::from_millis(50), reloads.notified());
        more.await.unwrap_err();
    }

    // req: RFT-004, FSM-2
    #[tokio::test(flavor = "multi_thread")]
    async fn halted_agent_exits_1() {
        const BOUND: Duration = Duration::from_secs(60);
        for leaving in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let agent = dev(tmp.path(), "leave_on_terminate = true").await;
            let Node::Server(node) = &agent.node else {
                panic!("a client");
            };
            let (server, steps) = (node.server().clone(), node.shutdown_log());
            let mut leads = server.leadership();
            let led = tokio::time::timeout(BOUND, leads.wait_for(Option::is_some)).await;
            drop(led.unwrap().unwrap());
            // The API and DNS are open until the agent ends, and close before the server stops.
            let open = [agent.config.ports.http, agent.config.ports.dns].map(|port| {
                let port = u16::try_from(port).unwrap();
                let io = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
                io.set_nonblocking(true).unwrap();
                io
            });
            let closed = || {
                open.each_ref().map(|mut io| {
                    let read = std::io::Read::read(&mut io, &mut [0]);
                    read.map_err(|e| e.kind()) != Err(io::ErrorKind::WouldBlock)
                })
            };
            assert_eq!(closed(), [false; 2]);
            let (tx, rx) = mpsc::channel(1);
            let ended = tokio::spawn(agent.run_until(rx, Arc::default()));
            if leaving {
                let begun = async {
                    while steps.lock().unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                };
                // `begun` is polled first, so it waits at least once: the coverage is the same in
                // every run.
                let begun = tokio::time::timeout(BOUND, begun);
                let (begun, sent) = tokio::join!(begun, tx.send(Signal::Terminate));
                begun.unwrap();
                sent.unwrap();
                assert_eq!(closed(), [true; 2]);
            }
            // Without its senders the agent waits for what else can end it.
            drop(tx);
            assert!(!ended.is_finished());
            // Type 127 without the ignore flag is unknown: FSM-2 halts.
            assert!(server.propose(vec![0x7f, 0x80]).await.is_err());
            assert!(server.halted().is_some());
            drop(server);
            let code = tokio::time::timeout(BOUND, ended).await.unwrap().unwrap();
            assert_eq!(code, ExitCode::FAILURE, "leaving: {leaving}");
            assert_eq!(closed(), [true; 2]);
            let left = steps.lock().unwrap().iter().any(|s| s == "leave");
            assert_eq!(left, leaving);
        }
    }
}
