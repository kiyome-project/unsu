//! The `unsu` binary: argument dispatch and the agent's runner; see
//! `docs/spec/03-architecture.md` section 2.

mod agent;
mod logfile;
mod logging;
mod operate;
mod reload;
#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod support;

use std::ffi::OsString;
use std::io::{self, IsTerminal as _};
use std::process::ExitCode;

use clap::{ArgMatches, Args as _, FromArgMatches as _};
use unsu_cli::command::parse;
use unsu_cli::flags::flag_error_text;
use unsu_cli::{Exit, Io};
use unsu_config::Sources;

/// The command line of `unsu agent`.
fn agent_command() -> clap::Command {
    let cmd = clap::Command::new("unsu").bin_name("unsu agent");
    agent::Args::augment_args(cmd).about("Run a server or a client agent")
}

/// Reads `args`, the words after `agent`.
fn agent_sources(args: Vec<OsString>, io: &mut Io<'_>) -> Result<Sources, Exit> {
    let given: ArgMatches = parse(agent_command(), args, agent::unsupported, io)?;
    let args = agent::Args::from_arg_matches(&given).map_err(|e| {
        io.err(&flag_error_text(&e));
        Exit::Error
    })?;
    Ok(args.sources(&given))
}

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let (mut stdin, mut stdout, mut stderr) = (io::stdin(), io::stdout(), io::stderr());
    let env = |name: &str| std::env::var_os(name);
    let is_terminal = stdout.is_terminal();
    let mut io = Io::new(&mut stdin, &mut stdout, &mut stderr);
    io.is_terminal = is_terminal;
    if let Some(exit) = unsu_cli::run(args.clone(), &env, io) {
        return exit.into();
    }
    // `agent …`, or `help agent`, which looks at nothing more.
    let args = if args.first().is_some_and(|word| word == "help") {
        vec!["-h".into()]
    } else {
        args.into_iter().skip(1).collect()
    };
    let mut io = Io::new(&mut stdin, &mut stdout, &mut stderr);
    match agent_sources(args, &mut io) {
        Ok(sources) => agent::run(sources),
        Err(exit) => io.finish(exit).into(),
    }
}
