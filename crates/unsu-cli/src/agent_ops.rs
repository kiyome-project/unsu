//! `unsu force-leave`, `join`, `keygen`, `leave`, `maint` and `reload` (agent-operations.md §2).

use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::File;
use std::io::Read as _;

use clap::ArgAction;
use unsu_api::{escape, os_text};
use unsu_structs::go::Bytes;

use crate::command::Run;
use crate::flags::go_bool;
use crate::global::{Env, Short};
use crate::io::{DONE, Exit, Io, Stop};

#[derive(clap::Args)]
#[command(
    after_help = "The key is for `encrypt` in the config of each agent: 32 random bytes in Base64. Who has it \
                  can join the cluster and read its gossip."
)]
pub(crate) struct Keygen {
    // agent-operations.md §2: nothing is said of them.
    #[arg(hide = true)]
    _ignored: Vec<OsString>,
}

impl Run for Keygen {
    #[expect(clippy::unused_async_trait_impl, reason = "it asks no agent")]
    async fn run(self, _: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        // Of the system and not of a generator with a seed: it is a key.
        let mut key = vec![0; 32];
        let read = File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut key));
        // unsu text
        let failed = |why: String| Stop::Failed(format!("Error reading random data: {why}"));
        read.map_err(|e| failed(os_text(&e)))?;
        let text = serde_json::to_string(&Bytes(key)).map_err(|e| failed(e.to_string()))?;
        io.out(format!("{}\n", text.trim_matches('"')).as_bytes())?;
        Ok(Exit::Ok)
    }
}

#[derive(clap::Args)]
#[command(
    after_help = "Without a flag the output shows what is in maintenance, and why; nothing if nothing is. In \
                  maintenance a node or a service has a critical check, so DNS and health queries leave it \
                  out. It stays so after a restart of the agent, until -disable. With -enable a second time \
                  a new -reason replaces the old one."
)]
pub(crate) struct Maint {
    #[command(flatten)]
    short: Short,
    /// End the maintenance
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    disable: bool,
    /// Begin the maintenance
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    enable: bool,
    /// With -enable: why, for those who look at the check
    #[arg(long, value_name = "TEXT", default_value = "")]
    reason: String,
    /// The ID of a service of this agent, in place of the whole node
    #[arg(long, value_name = "ID")]
    service: Option<String>,
    // agent-operations.md §2: nothing is said of them.
    #[arg(hide = true)]
    _ignored: Vec<OsString>,
}

/// The checks that stand for it (agent.md §4.4).
const NODE: &str = "_node_maintenance";
const SERVICE: &str = "_service_maintenance:";

impl Run for Maint {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let change = self.enable || self.disable;
        for (wrong, why) in [
            (
                self.enable && self.disable,
                "Only one of -enable or -disable may be provided",
            ),
            (
                !self.enable && !self.reason.is_empty(),
                "Reason may only be provided with -enable",
            ),
            (
                !change && self.service.is_some(),
                "Service requires either -enable or -disable",
            ),
            (
                // unsu text: a script with an empty variable would take the whole node out.
                self.service.as_deref() == Some(""),
                "-service needs the ID of a service; without the flag it is the whole node",
            ),
        ] {
            if wrong {
                return Err(Stop::Failed(why.to_owned()));
            }
        }
        let client = self.short.client(env, io)?;
        if !change {
            let failed = |e| Stop::Failed(format!("Error querying Consul agent: {e}"));
            let agent = client.agent_self().await.map_err(failed)?;
            let checks = client.agent_checks().await.map_err(failed)?;
            let mut text = String::new();
            // ruling: M13 plan, Task 3: always in this order, where Consul changes it.
            let block = |text: &mut String, what: &str, label: &str, name: &str, why: &str| {
                let (name, why) = (escape(name), escape(why));
                let _ = write!(text, "{what}:\n  {label:<8}{name}\n  Reason: {why}\n\n");
            };
            if let Some(check) = checks.get(NODE) {
                block(
                    &mut text,
                    "Node",
                    "Name:",
                    &agent.config.node_name,
                    &check.notes,
                );
            }
            for check in checks.values().filter(|c| c.check_id.starts_with(SERVICE)) {
                block(&mut text, "Service", "ID:", &check.service_id, &check.notes);
            }
            io.out(text.as_bytes())?;
            return Ok(Exit::Ok);
        }
        let service = self.service.as_deref();
        let reason = self.enable.then_some(&*self.reason);
        let (doing, done) = if self.enable {
            ("enabling", "enabled")
        } else {
            ("disabling", "disabled")
        };
        let what = if service.is_some() { "service" } else { "node" };
        let sent = client.agent_maintenance(service, reason).await;
        sent.map_err(|e| Stop::write(&format!("Error {doing} {what} maintenance"), &e))?;
        let line = service.map_or_else(
            || format!("Node maintenance is now {done}"),
            |id| format!("Service maintenance is now {done} for \"{}\"", escape(id)),
        );
        io.written(&line, DONE);
        Ok(Exit::Ok)
    }
}

/// The arguments as texts; an address or a name has no byte that is none.
fn texts(all: &[OsString]) -> Vec<String> {
    let texts = all.iter().map(|a| a.to_string_lossy().into_owned());
    texts.collect()
}

#[derive(clap::Args)]
#[command(
    after_help = "ADDRESS is the host of any agent of the cluster, with its gossip port if that is not the one \
                  of this agent. Each is tried, and one that answers is enough."
)]
pub(crate) struct Join {
    #[command(flatten)]
    short: Short,
    #[arg(long, hide = true)]
    partition: Option<String>,
    /// Join the WAN pool, as a server does with those of other datacenters
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    wan: bool,
    #[arg(value_name = "ADDRESS")]
    addresses: Vec<OsString>,
}

impl Run for Join {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let addresses = texts(&self.addresses);
        if addresses.is_empty() {
            // The second line is unsu text.
            let why = "At least one address to join must be specified.\n\n\
                       Usage: unsu join [options] ADDRESS...";
            return Err(Stop::Failed(why.to_owned()));
        }
        let client = self.short.client(env, io)?;
        let mut joined = 0;
        for address in &addresses {
            let of = self.partition.as_deref();
            match client.agent_join(address, self.wan, of).await {
                Ok(()) => joined += 1,
                Err(e) => io.err(&format!("Error joining address '{}': {e}", escape(address))),
            }
        }
        if joined == 0 {
            return Err(Stop::Failed("Failed to join any nodes.".to_owned()));
        }
        let line = format!("Successfully joined cluster by contacting {joined} nodes.");
        io.written(&line, DONE);
        Ok(Exit::Ok)
    }
}

#[derive(clap::Args)]
#[command(
    after_help = "The agent takes its services and itself out of the catalog and ends. If something starts it \
                  again, it has to join again."
)]
pub(crate) struct Leave {
    #[command(flatten)]
    short: Short,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

impl Run for Leave {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        if !self.arguments.is_empty() {
            // agent-operations.md §2: on standard output.
            io.out(b"Usage: unsu leave [options]\n")?;
            let all = texts(&self.arguments).join(" ");
            let why = format!("Error found unexpected args: [{}]", escape(&all));
            return Err(Stop::Failed(why));
        }
        let client = self.short.client(env, io)?;
        let left = client.agent_leave().await;
        left.map_err(|e| Stop::write("Error leaving", &e))?;
        io.written("Graceful leave complete", DONE);
        Ok(Exit::Ok)
    }
}

#[derive(clap::Args)]
#[command(
    after_help = "The agent reads its config files again, as after a SIGHUP. Services, checks, certificates and a \
                  few settings change; what needs a restart is named in its log. With an error in the files \
                  nothing changes."
)]
pub(crate) struct Reload {
    #[command(flatten)]
    short: Short,
    /// They change nothing (agent-operations.md §2).
    #[arg(hide = true)]
    _arguments: Vec<OsString>,
}

impl Run for Reload {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.short.client(env, io)?;
        let done = client.agent_reload().await;
        done.map_err(|e| Stop::write("Error reloading", &e))?;
        io.written("Configuration reload triggered", DONE);
        Ok(Exit::Ok)
    }
}

#[derive(clap::Args)]
#[command(
    after_help = "For an agent that failed and will not come back: the others stop looking for it, and its \
                  node and services leave the catalog. One that is alive comes back by itself. NAME is that \
                  of `members`, with -wan that of `members -wan`: NAME.DATACENTER."
)]
pub(crate) struct ForceLeave {
    #[command(flatten)]
    short: Short,
    #[arg(long, hide = true)]
    partition: Option<String>,
    /// Take it from the list of the members too
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    prune: bool,
    /// From the WAN pool only
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    wan: bool,
    #[arg(value_name = "NAME")]
    nodes: Vec<OsString>,
}

impl Run for ForceLeave {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let [node] = &*texts(&self.nodes) else {
            // The second line is unsu text.
            let why = "A single node name must be specified to force leave.\n\n\
                       Usage: unsu force-leave [options] NAME";
            return Err(Stop::Failed(why.to_owned()));
        };
        let client = self.short.client(env, io)?;
        let of = self.partition.as_deref();
        let left = client.agent_force_leave(node, self.wan, self.prune, of);
        left.await
            .map_err(|e| Stop::write("Error force leaving", &e))?;
        Ok(Exit::Ok)
    }
}

#[cfg(test)]
mod tests;
