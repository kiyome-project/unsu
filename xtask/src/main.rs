//! `cargo xtask` entry point.

mod compat;
mod compat_cli;
mod compat_dns;
mod compat_snapshot;

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args_os().collect();
    let (mut out, mut err) = (std::io::stdout(), std::io::stderr());
    // unsu's own commands, taken before kiyome-xtask reads the arguments
    if args.get(1).is_some_and(|arg| arg == "fixtures") {
        let own = args.iter().skip(2).cloned();
        match args.get(2).and_then(|arg| arg.to_str()) {
            Some("compat") => return ExitCode::from(compat::run(own, &mut out, &mut err)),
            Some("compat-cli") => return ExitCode::from(compat_cli::run(own, &mut out, &mut err)),
            Some("compat-dns") => return ExitCode::from(compat_dns::run(own, &mut out, &mut err)),
            Some("compat-snapshot") => {
                return ExitCode::from(compat_snapshot::run(own, &mut out, &mut err));
            }
            Some("snapshot-records") => {
                return ExitCode::from(compat_snapshot::run_records(own, &mut out, &mut err));
            }
            _ => {}
        }
    }
    // Unlocked: wire-capture's threads log to stderr while `run` is still going.
    ExitCode::from(kiyome_xtask::run(args, &mut out, &mut err))
}
