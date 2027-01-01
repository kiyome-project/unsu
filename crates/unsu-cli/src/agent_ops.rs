//! `unsu keygen` and `unsu maint` (agent-operations.md §2).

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

#[cfg(test)]
mod tests;
