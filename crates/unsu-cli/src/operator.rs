//! `unsu operator raft` and `unsu operator autopilot` (cli.md §6.6 and §6.7; rulings M7-Q12, Q22 and
//! Q23).

use std::ffi::OsString;
use std::fmt::Write as _;

use unsu_api::{AutopilotConfig, AutopilotState, Error, RaftPeer, escape};
use unsu_structs::RaftConfigurationResponse;
use unsu_structs::go::duration::{format_go_signed, parse_go_signed};
use unsu_structs::go::quote;

use crate::command::Run;
use crate::flags::go_bool;
use crate::global::{Connection, Env, enterprise};
use crate::io::{DONE, Exit, Io, Stop, go_json};
use crate::table::columns;

#[derive(clap::Args)]
pub(crate) struct ListPeers {
    #[command(flatten)]
    connection: Connection,
    // Consul takes it without a word (`fixtures/cli/more/f13-operator.txt`).
    #[arg(hide = true)]
    _arguments: Vec<OsString>,
}

#[derive(clap::Args)]
#[command(
    after_help = "Give one of -address and -id. This is for a server that is gone for good: autopilot removes \
                  dead servers itself, and one that still runs should leave."
)]
pub(crate) struct RemovePeer {
    #[command(flatten)]
    connection: Connection,
    /// The server with this address and RPC port, as `list-peers` shows it
    #[arg(long, value_name = "IP:PORT")]
    address: Option<String>,
    /// The server with this ID
    #[arg(long, value_name = "ID")]
    id: Option<String>,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
#[command(
    after_help = "`Success` does not say which server leads now: `list-peers` shows which. With -id it can be \
                  another one than you named."
)]
pub(crate) struct TransferLeader {
    #[command(flatten)]
    connection: Connection,
    /// The ID of the server that is to lead; without this flag any other one, but an empty one is
    /// refused
    #[arg(long, value_name = "ID")]
    id: Option<String>,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
pub(crate) struct GetConfig {
    #[command(flatten)]
    connection: Connection,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
#[command(after_help = "What no flag names stays as it is.")]
pub(crate) struct SetConfig {
    #[command(flatten)]
    connection: Connection,
    /// Remove dead servers when a new one has come
    #[arg(long, value_name = "true|false", value_parser = go_bool)]
    cleanup_dead_servers: Option<bool>,
    #[arg(long, hide = true)]
    disable_upgrade_migration: Option<String>,
    /// How long a healthy server may be without contact to the leader, such as `200ms`
    #[arg(long, value_name = "DURATION", value_parser = parse_go_signed, allow_hyphen_values = true)]
    last_contact_threshold: Option<i64>,
    /// How many log entries a healthy server may be behind the leader
    #[arg(long, value_name = "NUMBER", value_parser = number)]
    max_trailing_logs: Option<u64>,
    /// Never remove dead servers if fewer than this many would be left
    #[arg(long, value_name = "NUMBER", value_parser = number)]
    min_quorum: Option<u64>,
    #[arg(long, hide = true)]
    redundancy_zone_tag: Option<String>,
    /// How long a new server must be healthy before it votes, such as `10s`
    #[arg(long, value_name = "DURATION", value_parser = parse_go_signed, allow_hyphen_values = true)]
    server_stabilization_time: Option<i64>,
    #[arg(long, hide = true)]
    upgrade_version_tag: Option<String>,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
pub(crate) struct State {
    #[command(flatten)]
    connection: Connection,
    /// pretty or json
    #[arg(long, value_name = "FORMAT", default_value = "pretty")]
    format: String,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

impl Run for ListPeers {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.connection.client(env, io)?;
        let found = client.raft_configuration(&self.connection.query()).await;
        let found = found.map_err(|e| {
            let why = "Error getting peers: Failed to retrieve raft configuration";
            Stop::Failed(format!("{why}: {e}"))
        })?;
        io.out(peers_table(found).as_bytes())?;
        Ok(Exit::Ok)
    }
}

/// The servers as `list-peers` shows them.
pub(crate) fn peers_table(found: RaftConfigurationResponse) -> String {
    let servers = found.servers.unwrap_or_default();
    let leader = servers.iter().find(|s| s.leader);
    // Without a leader it is 0, and the lag that of the recording: near 2^64.
    let last = leader.map_or(0, |s| s.last_index);
    let head = [
        "Node",
        "ID",
        "Address",
        "State",
        "Voter",
        "RaftProtocol",
        "Commit Index",
        "Trails Leader By",
    ];
    let mut rows = vec![head.map(str::to_owned).to_vec()];
    rows.extend(servers.into_iter().map(|s| {
        let lag = match last.wrapping_sub(s.last_index) {
            _ if s.leader => "-".to_owned(),
            1 => "1 commit".to_owned(),
            n => format!("{n} commits"),
        };
        let state = if s.leader { "leader" } else { "follower" };
        let (voter, index) = (s.voter.to_string(), s.last_index.to_string());
        let state = state.to_owned();
        vec![
            s.node,
            s.id,
            s.address,
            state,
            voter,
            s.protocol_version,
            index,
            lag,
        ]
    }));
    columns(&rows)
}

impl Run for RemovePeer {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        no_arguments(&self.arguments)?;
        let given = |text: &Option<String>| text.clone().filter(|t| !t.is_empty());
        let (id, address) = (given(&self.id), given(&self.address));
        let (peer, what, name) = match (&id, &address) {
            (Some(id), None) => (RaftPeer::Id(id), "id", id),
            (None, Some(address)) => (RaftPeer::Address(address), "address", address),
            (Some(_), Some(_)) => {
                let why = "Error removing peer: cannot give both an address and id";
                return Err(Stop::Failed(why.to_owned()));
            }
            (None, None) => {
                let why =
                    "Error removing peer: an address or id is required for the peer to remove";
                return Err(Stop::Failed(why.to_owned()));
            }
        };
        let client = self.connection.client(env, io)?;
        let dc = self.connection.query().dc;
        let done = client.raft_remove_peer(peer, dc.as_deref()).await;
        done.map_err(|e| lost("Error removing peer: ", &e))?;
        io.written(&format!("Removed peer with {what} {}", quote(name)), DONE);
        Ok(Exit::Ok)
    }
}

impl Run for TransferLeader {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        no_arguments(&self.arguments)?;
        let client = self.connection.client(env, io)?;
        let id = self.id.as_deref();
        if id.is_some_and(|id| id.trim().is_empty()) {
            // Of the review of M7 Task 8. unsu text: `-id="$X"` without an `X`.
            let why =
                "Error transfering leadership: -id is empty. Without -id any other server may lead";
            return Err(Stop::Failed(why.to_owned()));
        }
        let dc = self.connection.query().dc;
        let done = client.raft_transfer_leader(id, dc.as_deref()).await;
        // No colon behind it, as recorded.
        let what = "Error transfering leadership: Failed to transfer leadership ";
        let done = done.map_err(|e| lost(what, &e))?;
        if !done {
            // unsu text
            return Err(Stop::Failed(format!("{what}(the server refused)")));
        }
        io.written("Success", DONE);
        Ok(Exit::Ok)
    }
}

impl Run for GetConfig {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        no_arguments(&self.arguments)?;
        let client = self.connection.client(env, io)?;
        let found = client
            .autopilot_configuration(&self.connection.query())
            .await;
        let c = found.map_err(|e| Stop::Failed(format!("{QUERYING}: {e}")))?;
        let text = format!(
            "CleanupDeadServers = {}\n\
             LastContactThreshold = {}\n\
             MaxTrailingLogs = {}\n\
             MinQuorum = {}\n\
             ServerStabilizationTime = {}\n\
             RedundancyZoneTag = {}\n\
             DisableUpgradeMigration = {}\n\
             UpgradeVersionTag = {}\n",
            c.cleanup_dead_servers,
            format_go_signed(c.last_contact_threshold),
            c.max_trailing_logs,
            c.min_quorum,
            format_go_signed(c.server_stabilization_time),
            quote(&c.redundancy_zone_tag),
            c.disable_upgrade_migration,
            quote(&c.upgrade_version_tag),
        );
        io.out(text.as_bytes())?;
        Ok(Exit::Ok)
    }
}

impl Run for SetConfig {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        for (flag, value) in [
            ("disable-upgrade-migration", &self.disable_upgrade_migration),
            ("redundancy-zone-tag", &self.redundancy_zone_tag),
            ("upgrade-version-tag", &self.upgrade_version_tag),
        ] {
            enterprise(flag, value.as_deref())?;
        }
        no_arguments(&self.arguments)?;
        let client = self.connection.client(env, io)?;
        let query = self.connection.query();
        // From the leader, whatever -stale says: an old index would only be refused.
        let current = unsu_api::Query {
            stale: false,
            ..query.clone()
        };
        let current = client.autopilot_configuration(&current).await;
        let current = current.map_err(|e| Stop::Failed(format!("{QUERYING}: {e}")))?;
        let index = current.modify_index;
        let config = AutopilotConfig {
            cleanup_dead_servers: self
                .cleanup_dead_servers
                .unwrap_or(current.cleanup_dead_servers),
            last_contact_threshold: self
                .last_contact_threshold
                .unwrap_or(current.last_contact_threshold),
            max_trailing_logs: self.max_trailing_logs.unwrap_or(current.max_trailing_logs),
            min_quorum: self.min_quorum.unwrap_or(current.min_quorum),
            server_stabilization_time: self
                .server_stabilization_time
                .unwrap_or(current.server_stabilization_time),
            ..current
        };
        let done = client
            .autopilot_set_configuration(&config, Some(index), query.dc.as_deref())
            .await;
        // unsu text
        if !done.map_err(|e| Stop::write("Error setting Autopilot configuration", &e))? {
            // cli.md §6.6: on standard output
            let why = "Configuration could not be atomically updated, please try again";
            // Without this text a lost output would look like that of a write that was done.
            let told = io.out(format!("{why}\n").as_bytes());
            told.map_err(|_| Stop::Failed(why.to_owned()))?;
            return Ok(Exit::Error);
        }
        io.written("Configuration updated!", DONE);
        Ok(Exit::Ok)
    }
}

impl Run for State {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        no_arguments(&self.arguments)?;
        if !matches!(&*self.format, "pretty" | "json") {
            return Err(Stop::Failed(format!("Unknown format: {}", self.format)));
        }
        let client = self.connection.client(env, io)?;
        let state = client.autopilot_state(&self.connection.query()).await;
        let state =
            state.map_err(|e| Stop::Failed(format!("Error querying Autopilot state: {e}")))?;
        if self.format == "json" {
            io.out(&go_json(&state, b"    ")?)?;
        } else {
            io.out(pretty(&state).as_bytes())?;
        }
        Ok(Exit::Ok)
    }
}

const QUERYING: &str = "Error querying Autopilot configuration";

/// `golden/autopilot-state.stdout`
fn pretty(state: &AutopilotState) -> String {
    let mut out = String::new();
    // Names and metadata come from other servers.
    let mut line = |depth: usize, name: &str, width: usize, value: &str| {
        let (name, value) = (escape(name), escape(value));
        let _ = writeln!(out, "{:depth$}{name:<width$}{value}", "");
    };
    let mut top = |name, value: &str| line(0, name, 30, value);
    top("Healthy:", &state.healthy.to_string());
    top("Failure Tolerance:", &state.failure_tolerance.to_string());
    let optimistic = state.optimistic_failure_tolerance.to_string();
    top("Optimistic Failure Tolerance:", &optimistic);
    top("Leader:", &state.leader);
    line(0, "Voters:", 0, "");
    for id in state.voters.iter().flatten() {
        line(3, id, 0, "");
    }
    line(0, "Servers:", 0, "");
    for (id, s) in &state.servers {
        line(3, id, 0, "");
        for (name, value) in [
            ("Name:", &*s.name),
            ("Address:", &s.address),
            ("Version:", &s.version),
            ("Status:", &s.status),
            ("Node Type:", &s.node_type),
            ("Node Status:", &s.node_status),
            ("Healthy:", &s.healthy.to_string()),
            ("Last Contact:", &s.last_contact),
            ("Last Term:", &s.last_term.to_string()),
            ("Last Index:", &s.last_index.to_string()),
        ] {
            line(6, name, 17, value);
        }
        line(6, "Meta", 0, "");
        for (name, value) in s.meta.iter().flatten() {
            line(9, &format!("{}: {}", quote(name), quote(value)), 0, "");
        }
    }
    out.push('\n');
    out
}

/// The end of a write to the Raft configuration (ruling M7-Q23).
fn lost(what: &str, e: &Error) -> Stop {
    let more = if e.may_have_been_done() {
        // unsu text
        "`unsu operator raft list-peers` shows how it stands."
    } else {
        ""
    };
    Stop::write_and(what, e, more)
}

/// Not without a word: `set-config min-quorum=3` would change nothing, and `transfer-leader ID` make
/// any server the leader.
fn no_arguments(given: &[OsString]) -> Result<(), Stop> {
    crate::catalog::no_arguments(given)
}

/// `fixtures/cli/more/f13-operator.txt`
pub(crate) fn number(text: &str) -> Result<u64, String> {
    let digits = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    let why = if digits {
        "value out of range"
    } else {
        "invalid syntax"
    };
    let number = text.parse().ok().filter(|_| digits);
    number.ok_or_else(|| format!("strconv.ParseUint: parsing {}: {why}", quote(text)))
}

#[cfg(test)]
mod tests;
