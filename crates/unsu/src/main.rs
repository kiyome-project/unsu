//! The `unsu` binary: argument dispatch and the agent's runner; see
//! `docs/spec/03-architecture.md` section 2.

mod agent;
mod logging;
#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod support;

use std::ffi::OsString;
use std::io::{self, Write};
use std::process::ExitCode;

use clap::error::ErrorKind;
use clap::{ArgMatches, CommandFactory, FromArgMatches, Parser, Subcommand};
use unsu_cli::flags::{flag_error_text, go_flags, value_flags};

/// Consul API version this build is compatible with (spec README baseline, OQ-03).
const CONSUL_COMPAT_VERSION: &str = "2.1.1";

#[derive(Parser)]
#[command(name = "unsu", about = "Consul-compatible service mesh and discovery")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a server.
    Agent(Box<agent::Args>),
    /// Print the unsu and Consul compatibility versions.
    Version,
}

/// Writes `text` and a newline: the way of all output but that of a running agent, which goes
/// through [`logging::Stderr`].
fn say(mut out: impl Write, text: &str) -> io::Result<()> {
    writeln!(out, "{text}")
}

/// A command line that is not run: a refusal, or a request for help.
struct Usage {
    text: String,
    refused: bool,
}

/// Reads `args`, those after a command's name the Go way (cli.md §4).
fn parse(mut args: Vec<OsString>) -> Result<(Cli, ArgMatches), Usage> {
    let mut cmd = Cli::command();
    cmd.build();
    let name = args.get(1).and_then(|a| a.to_str()).unwrap_or_default();
    // clap's own `help` takes the names of commands, and none of the Go way's `--` before them.
    let sub = cmd
        .find_subcommand(name)
        .filter(|s| s.get_name() != "help")
        .cloned();
    if let Some(sub) = &sub {
        let values = value_flags(sub);
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        let rest = args.split_off(2);
        args.extend(go_flags(rest, &values));
    }
    let mut shown = sub.unwrap_or_else(|| cmd.clone());
    let parsed = cmd
        .try_get_matches_from(args)
        .and_then(|m| Ok((Cli::from_arg_matches(&m)?, m)));
    parsed.map_err(|e| {
        let refused = e.use_stderr();
        // clap's own text for an error can repeat a word that is a secret.
        let text = if refused && e.kind() != ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand {
            let why = agent::unsupported(&flag_error_text(&e));
            format!("{why}\n{}", shown.render_help())
        } else {
            e.render().to_string()
        };
        Usage { text, refused }
    })
}

fn run() -> io::Result<ExitCode> {
    let (cli, matches) = match parse(std::env::args_os().collect()) {
        Ok(parsed) => parsed,
        Err(usage) if usage.refused => {
            say(io::stderr(), usage.text.trim_end())?;
            return Ok(ExitCode::FAILURE);
        }
        Err(usage) => {
            say(io::stdout(), usage.text.trim_end())?;
            return Ok(ExitCode::SUCCESS);
        }
    };
    match cli.command {
        Command::Agent(args) => {
            let given = matches.subcommand_matches("agent").unwrap_or(&matches);
            Ok(agent::run(args.sources(given)))
        }
        Command::Version => {
            let text = format!(
                "unsu v{}\nCompatible with Consul {CONSUL_COMPAT_VERSION}",
                env!("CARGO_PKG_VERSION")
            );
            say(io::stdout(), &text)?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn main() -> ExitCode {
    // Only a stdout or stderr that cannot be written to.
    run().unwrap_or(ExitCode::FAILURE)
}
