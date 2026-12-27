//! `cargo xtask` entry point.

mod compat;

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args_os().collect();
    let (mut out, mut err) = (std::io::stdout(), std::io::stderr());
    // unsu's own command, taken before kiyome-xtask reads the arguments
    if let [_, fixtures, sub, ..] = args.as_slice()
        && fixtures == "fixtures"
        && sub == "compat"
    {
        return ExitCode::from(compat::run(args.into_iter().skip(2), &mut out, &mut err));
    }
    // Unlocked: wire-capture's threads log to stderr while `run` is still going.
    ExitCode::from(kiyome_xtask::run(args, &mut out, &mut err))
}
