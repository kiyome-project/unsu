//! `unsu monitor` (agent-operations.md §2, §4).

use clap::ArgAction;
use tokio::signal::unix::{SignalKind, signal};

use crate::command::Run;
use crate::flags::go_bool;
use crate::global::{Env, Short};
use crate::io::{Exit, Io, Stop, printable};

#[derive(clap::Args)]
#[command(
    after_help = "It shows what is logged from now on, until Ctrl-C. The level of the agent's own log does not \
                  matter. An agent does not wait for who reads slowly: it says how many lines are missing."
)]
pub(crate) struct Monitor {
    #[command(flatten)]
    short: Short,
    /// Show each line as a JSON object
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    log_json: bool,
    /// The least severe lines to show: trace, debug, info, warn or error
    #[arg(long, value_name = "LEVEL", default_value = "INFO")]
    log_level: String,
}

impl Run for Monitor {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        // unsu text
        let heard =
            |kind| signal(kind).map_err(|e| Stop::Failed(format!("cannot wait for signals: {e}")));
        let mut interrupt = heard(SignalKind::interrupt())?;
        let mut terminate = heard(SignalKind::terminate())?;
        let shown = async {
            let client = self.short.client(env, io)?;
            let lines = client.agent_monitor(&self.log_level, self.log_json).await;
            let mut lines =
                lines.map_err(|e| Stop::Failed(format!("Error starting monitor: {e}")))?;
            let mut rest = Vec::new();
            // A connection that breaks is the end of the agent too.
            while let Ok(Some(piece)) = lines.next().await {
                rest.extend_from_slice(&piece);
                let whole = rest
                    .iter()
                    .rposition(|b| *b == b'\n')
                    .map_or(0, |at| at + 1);
                let whole: Vec<u8> = rest.drain(..whole).collect();
                io.out(printable(&String::from_utf8_lossy(&whole)).as_bytes())?;
                io.flush()?;
            }
            // Of an agent that was cut off within a line.
            io.out(printable(&String::from_utf8_lossy(&rest)).as_bytes())?;
            // agent-operations.md §2
            let end = "\nRemote side ended the monitor! This usually means that the\n\
                       remote side has exited or crashed.\n";
            io.out(end.as_bytes())?;
            Ok(Exit::Error)
        };
        tokio::select! {
            ended = shown => ended,
            _ = interrupt.recv() => Ok(Exit::Ok),
            _ = terminate.recv() => Ok(Exit::Ok),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;

    use super::*;
    use crate::command::tests::{agent_case, asked, talk};

    // req: CLI-001, CLI-003
    #[test]
    fn monitor_as_recorded() {
        for case in ["gone-monitor", "monitor-bad-level"] {
            let (got, want) = agent_case(case, |path| {
                assert_eq!(path, "/v1/agent/monitor?loglevel=bogus");
                (400, "Unknown log level: bogus".to_owned())
            });
            assert_eq!(got, want, "{case}");
        }
    }

    /// Standard output that nobody reads.
    struct Closed;
    impl std::io::Write for Closed {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // req: CLI-001, SEC-004 (agent-operations.md §2)
    #[test]
    fn the_log_is_shown_until_the_agent_ends() {
        for (args, want) in [
            (&["monitor"][..], "loglevel=INFO"),
            (&["monitor", "-log-json=false"], "loglevel=INFO"),
            (
                &["monitor", "-log-json", "-log-level=debug"],
                "logjson=true&loglevel=debug",
            ),
        ] {
            let ((exit, out, err), line) = asked(args, 200, "one\n\u{1b}[2Jtwo\nthr");
            assert_eq!(line, format!("GET /v1/agent/monitor?{want} HTTP/1.1"));
            let end = "\nRemote side ended the monitor! This usually means that the\nremote side has \
                       exited or crashed.\n";
            assert_eq!(out, format!("one\n\\x1b[2Jtwo\nthr{end}"));
            assert_eq!((exit, &*err), (Exit::Error, ""));
        }
        // Nobody reads: it ends at once.
        let answers = vec![Some((200, "line\n".to_owned()))];
        let ran = talk(&[OsStr::new("monitor")], &[], &mut Closed, answers);
        assert_eq!(ran.exit, Exit::ClosedPipe);
    }
}
