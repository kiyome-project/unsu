//! The agent's log (ruling M4d-Q108): plain lines, without colours.

use tracing::Subscriber;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::{MakeWriter, layer};
use tracing_subscriber::layer::SubscriberExt as _;

/// Writes the log to `out` at `level` from now on, for the whole process.
///
/// # Errors
/// A `level` that is none (config.md §9.8), or a second call.
pub(crate) fn init<W>(level: &str, out: W) -> Result<(), String>
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    tracing::subscriber::set_global_default(subscriber(level, out)?).map_err(|e| e.to_string())
}

fn subscriber<W>(level: &str, out: W) -> Result<impl Subscriber, String>
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    // config.md §9.8
    let level = match level.to_ascii_uppercase().as_str() {
        "TRACE" => LevelFilter::TRACE,
        "DEBUG" => LevelFilter::DEBUG,
        "INFO" => LevelFilter::INFO,
        "WARN" => LevelFilter::WARN,
        "ERR" | "ERROR" => LevelFilter::ERROR,
        _ => {
            return Err(format!(
                "Invalid log level: {level}. Valid log levels are: [TRACE DEBUG INFO WARN ERR ERROR]"
            ));
        }
    };
    // openraft logs an INFO line for each heartbeat it triggers. Its WARN lines stay: only one of
    // them tells of a follower that lost its log (ruling M4d-Q120).
    let raft = if level == LevelFilter::TRACE {
        level
    } else {
        level.min(LevelFilter::WARN)
    };
    let filter = Targets::new()
        .with_default(level)
        .with_target("openraft", raft)
        .with_target("kiyome_raft", raft);
    let lines = layer()
        .with_writer(out)
        .with_ansi(false)
        // Else it panics when stderr is a closed pipe.
        .log_internal_errors(false);
    Ok(tracing_subscriber::registry().with(filter).with(lines))
}

/// A log that a test reads.
#[cfg(test)]
pub(crate) mod captured {
    use std::io;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    pub(crate) struct Log(Arc<Mutex<Vec<u8>>>);

    impl Log {
        /// What `f` logs at `level`.
        pub(crate) fn of(level: &str, f: impl FnOnce()) -> String {
            let log = Self::default();
            let out = log.clone();
            let subscriber = super::subscriber(level, move || out.clone()).unwrap();
            tracing::subscriber::with_default(subscriber, f);
            String::from_utf8(log.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl io::Write for Log {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use tracing::{debug, error, info, trace, warn};

    use super::captured::Log;

    /// One line of each level under each target, named after both.
    fn all() {
        macro_rules! lines {
            ($($target:literal),*) => {$(
                error!(target: $target, "{} error;", $target);
                warn!(target: $target, "{} warn;", $target);
                info!(target: $target, "{} info;", $target);
                debug!(target: $target, "{} debug;", $target);
                trace!(target: $target, "{} trace;", $target);
            )*};
        }
        lines!(
            "openraft::core::raft_core",
            "kiyome_raft::log_store",
            "unsu_server"
        );
    }

    // req: RFT-004
    #[test]
    fn openraft_info_lines_are_dropped_below_trace() {
        // The levels shown under the Raft targets, and under the others.
        for (level, raft, rest) in [
            ("error", 1, 1),
            ("ERR", 1, 1),
            ("Warn", 2, 2),
            ("INFO", 2, 3),
            ("debug", 2, 4),
            ("trace", 5, 5),
        ] {
            let log = Log::of(level, all);
            for (target, shown) in [
                ("openraft::core::raft_core", raft),
                ("kiyome_raft::log_store", raft),
                ("unsu_server", rest),
            ] {
                for (i, name) in ["error", "warn", "info", "debug", "trace"]
                    .iter()
                    .enumerate()
                {
                    let line = format!("{target} {name};");
                    assert_eq!(log.contains(&line), i < shown, "{level}: {line}\n{log}");
                }
            }
            assert!(!log.contains('\x1b'), "{log}");
        }
    }

    // req: AGT-001
    #[test]
    fn an_unknown_level_is_refused() {
        for level in ["nonsense", "", "warning"] {
            // config.md §9.8
            assert_eq!(
                super::init(level, std::io::sink).unwrap_err(),
                format!(
                    "Invalid log level: {level}. Valid log levels are: [TRACE DEBUG INFO WARN ERR ERROR]"
                )
            );
        }
    }
}
