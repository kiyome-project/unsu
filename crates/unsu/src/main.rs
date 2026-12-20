//! The `unsu` binary: argument dispatch only; see `docs/spec/03-architecture.md` section 2.

use std::io::Write;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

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
    /// Print the unsu and Consul compatibility versions.
    Version,
}

fn print_version() -> std::io::Result<()> {
    writeln!(
        std::io::stdout(),
        "unsu v{}\nCompatible with Consul {CONSUL_COMPAT_VERSION}",
        env!("CARGO_PKG_VERSION")
    )
}

fn main() -> anyhow::Result<ExitCode> {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => {
            err.print()?;
            // Usage errors exit 1 (clap defaults to 2); --help and --version stay 0.
            return Ok(ExitCode::from(u8::from(err.use_stderr())));
        }
    };
    match cli.command {
        Command::Version => print_version()?,
    }
    Ok(ExitCode::SUCCESS)
}
