//! The agent's log (rulings M4d-Q108, Q123): plain lines, without colours, through a queue to
//! stderr, so that nothing in the agent waits for whoever reads them.

use std::backtrace::{Backtrace, BacktraceStatus};
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread;
use std::time::{Duration, Instant};

use tracing::level_filters::LevelFilter;
use tracing::{Subscriber, error};
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::layer;
use tracing_subscriber::layer::SubscriberExt as _;

/// The most lines that wait for stderr; further ones are lost (unsu value).
const QUEUE: usize = 4096;
/// How long the end of the process waits for stderr (unsu value).
const LAST: Duration = Duration::from_secs(1);

/// The way to stderr: a thread of its own writes what is queued.
#[derive(Clone)]
pub(crate) struct Stderr {
    queue: SyncSender<Vec<u8>>,
    counts: Arc<Counts>,
}

#[derive(Default)]
struct Counts {
    /// The lines that are not written yet.
    waiting: AtomicUsize,
    /// The lines that found the queue full since the last report of them.
    lost: AtomicU64,
}

impl Stderr {
    /// Starts the thread that writes to `to`.
    pub(crate) fn new(mut to: impl Write + Send + 'static) -> io::Result<Self> {
        let (queue, lines) = sync_channel::<Vec<u8>>(QUEUE);
        let counts = Arc::<Counts>::default();
        let seen = Arc::clone(&counts);
        thread::Builder::new()
            .name("stderr".to_owned())
            .spawn(move || {
                for line in lines {
                    // A stderr that is closed changes nothing.
                    let _ = to.write_all(&line);
                    // Nothing else waits: the reader is back.
                    if seen.waiting.load(Ordering::SeqCst) == 1 {
                        let lost = seen.lost.swap(0, Ordering::SeqCst);
                        if lost > 0 {
                            // At every `log_level`: they can have been errors. unsu text
                            error!(lost, "log lines were lost, as nobody read stderr");
                        }
                    }
                    seen.waiting.fetch_sub(1, Ordering::SeqCst);
                }
            })?;
        Ok(Self { queue, counts })
    }

    /// Queues `line`, or counts it as lost; never waits.
    pub(crate) fn push(&self, line: Vec<u8>) {
        self.counts.waiting.fetch_add(1, Ordering::SeqCst);
        if self.queue.try_send(line).is_err() {
            self.counts.lost.fetch_add(1, Ordering::SeqCst);
            self.counts.waiting.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Ends the output of the process: what is queued, then `last`, within [`LAST`].
    pub(crate) fn end(&self, last: Option<String>) {
        let end = Instant::now() + LAST;
        let written = || {
            while self.counts.waiting.load(Ordering::SeqCst) > 0 && Instant::now() < end {
                thread::sleep(Duration::from_millis(1));
            }
        };
        written();
        if let Some(text) = last {
            self.push(text.into_bytes());
            written();
        }
    }
}

/// Gives each line of the log at `level` to `out` from now on, for the whole process.
///
/// # Errors
/// A `level` that is none (config.md §9.8), or a second call.
pub(crate) fn init(
    level: &str,
    out: impl Fn(Vec<u8>) + Send + Sync + 'static,
) -> Result<(), String> {
    tracing::subscriber::set_global_default(subscriber(level, out)?).map_err(|e| e.to_string())?;
    // The default hook writes to stderr itself, and would wait for it.
    std::panic::set_hook(Box::new(|panic| {
        let (thread, trace) = (thread::current(), Backtrace::capture());
        let thread = thread.name().unwrap_or("<unnamed>");
        if trace.status() == BacktraceStatus::Captured {
            error!(thread, "{panic}\n{trace}");
        } else {
            error!(thread, "{panic}");
        }
    }));
    Ok(())
}

/// Gives `out` each event as one line.
struct Lines<F>(Arc<F>);

impl<F: Fn(Vec<u8>)> Write for Lines<F> {
    /// The formatter writes an event in one call.
    fn write(&mut self, event: &[u8]) -> io::Result<usize> {
        (self.0)(line(event));
        Ok(event.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// `event` with its control characters escaped, except tabs and the newline at its end: a name or
/// a text that a peer chose must not begin a line of its own or reach the terminal as a command
/// (SEC-004).
fn line(event: &[u8]) -> Vec<u8> {
    let text = String::from_utf8_lossy(event);
    let mut out = String::with_capacity(text.len());
    for c in text.strip_suffix('\n').unwrap_or(&text).chars() {
        if c.is_control() && c != '\t' {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out.push('\n');
    out.into_bytes()
}

fn subscriber(
    level: &str,
    out: impl Fn(Vec<u8>) + Send + Sync + 'static,
) -> Result<impl Subscriber, String> {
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
    // They write about 8 lines a second for one dead server, which unsu's own WARN names (ruling
    // M4d-Q125).
    let replication = if level >= LevelFilter::DEBUG {
        raft
    } else {
        LevelFilter::OFF
    };
    let filter = Targets::new()
        .with_default(level)
        .with_target("openraft", raft)
        .with_target("openraft::replication", replication)
        .with_target(
            "openraft::engine::handler::replication_handler",
            replication,
        )
        .with_target("kiyome_raft", raft);
    let out = Arc::new(out);
    let lines = layer()
        .with_writer(move || Lines(Arc::clone(&out)))
        .with_ansi(false)
        // It would write them to stderr itself.
        .log_internal_errors(false);
    Ok(tracing_subscriber::registry().with(filter).with(lines))
}

/// A log that a test reads.
#[cfg(test)]
pub(crate) mod captured {
    use std::sync::{Arc, Mutex};

    pub(crate) struct Log;

    impl Log {
        /// What `f` logs at `level`.
        pub(crate) fn of(level: &str, f: impl FnOnce()) -> String {
            let log = Arc::new(Mutex::new(Vec::new()));
            let out = Arc::clone(&log);
            let push = move |line: Vec<u8>| out.lock().unwrap().extend(line);
            let subscriber = super::subscriber(level, push).unwrap();
            tracing::subscriber::with_default(subscriber, f);
            String::from_utf8(log.lock().unwrap().clone()).unwrap()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;
    use std::sync::Mutex;

    use tracing::{debug, error, info, trace, warn};

    use super::captured::Log;
    use super::*;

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
            "openraft::progress::entry",
            "openraft::replication",
            "openraft::engine::handler::replication_handler",
            "kiyome_raft::log_store",
            "unsu_server"
        );
    }

    // req: RFT-004
    #[test]
    fn openraft_info_lines_are_dropped_below_trace() {
        // The levels shown under the Raft targets, under those of openraft's replication (ruling
        // M4d-Q125), and under the others.
        for (level, raft, replication, rest) in [
            ("error", 1, 0, 1),
            ("ERR", 1, 0, 1),
            ("Warn", 2, 0, 2),
            ("INFO", 2, 0, 3),
            ("debug", 2, 2, 4),
            ("trace", 5, 5, 5),
        ] {
            let log = Log::of(level, all);
            for (target, shown) in [
                ("openraft::core::raft_core", raft),
                // Where the WARN of ruling M4d-Q120 comes from.
                ("openraft::progress::entry", raft),
                ("openraft::replication", replication),
                (
                    "openraft::engine::handler::replication_handler",
                    replication,
                ),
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

    // req: SEC-004, ARC-6
    #[test]
    fn a_line_cannot_be_forged() {
        // A peer chooses its name.
        let name = "s2\nFORGED \x1b[31mred\x7f\u{9b}1m\r";
        let log = Log::of("info", || {
            info!(server = %name, "one\ttab");
            info!("named {name}");
        });
        assert!(log.ends_with('\n'), "{log:?}");
        assert_eq!(log.lines().count(), 2, "{log:?}");
        let bad = |c: char| c.is_control() && !matches!(c, '\n' | '\t');
        assert!(!log.contains(bad), "{log:?}");
        assert!(log.contains("one\ttab"), "{log:?}");
        assert_eq!(log.matches(r"s2\nFORGED ").count(), 2, "{log:?}");
    }

    /// Runs the test `name` of this module in a process of its own, as it sets what is one per
    /// process; whether this is that process. With `backtrace` for `RUST_BACKTRACE`.
    fn alone(name: &str, backtrace: &str) -> bool {
        const ALONE: &str = "UNSU_TEST_ALONE";
        if std::env::var_os(ALONE).is_some() {
            return true;
        }
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("logging::tests::{name}"), "--nocapture"])
            .env(ALONE, "1")
            .env("RUST_BACKTRACE", backtrace)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&[out.stdout, out.stderr].concat()).into_owned();
        assert!(out.status.success(), "{text}");
        assert!(text.contains("1 passed"), "{text}");
        false
    }

    // req: ARC-6
    #[test]
    fn a_reader_that_stops_loses_lines_and_holds_nobody_up() {
        const NAME: &str = "a_reader_that_stops_loses_lines_and_holds_nobody_up";
        for backtrace in ["0", "1"] {
            if alone(NAME, backtrace) {
                return a_reader_that_stops();
            }
        }
    }

    fn a_reader_that_stops() {
        let (mut read, write) = io::pipe().unwrap();
        let err = Stderr::new(write).unwrap();
        let out = err.clone();
        // At every level: each line lost here was an ERROR.
        init("error", move |line| out.push(line)).unwrap();
        // Only for the panic below: it would swallow what this test says.
        let hook = std::panic::take_hook();
        // More than a pipe holds, so the thread waits in this write.
        let long = 1 << 20;
        err.push(vec![b'x'; long]);
        read.read_exact(&mut [0]).unwrap();
        for i in 0..QUEUE + 7 {
            error!("line {i};");
        }
        let at = Instant::now();
        err.end(Some("==> lost, too\n".to_owned()));
        let took = at.elapsed();
        assert!(took >= LAST, "{took:?}");
        assert!(took < 5 * LAST, "{took:?}");

        // The reader is back.
        let all = Arc::<Mutex<Vec<u8>>>::default();
        let to = Arc::clone(&all);
        thread::spawn(move || {
            let mut buf = [0; 4096];
            while let Ok(n @ 1..) = read.read(&mut buf) {
                to.lock().unwrap().extend(&buf[..n]);
            }
        });
        let has = |text: &str| {
            let end = Instant::now() + 30 * LAST;
            while !String::from_utf8_lossy(&all.lock().unwrap()).contains(text) {
                assert!(Instant::now() < end, "{text} is not there");
                thread::sleep(Duration::from_millis(20));
            }
        };
        has("log lines were lost");
        // A panic goes the same way.
        std::panic::set_hook(hook);
        let thread = thread::Builder::new().name("a thread".to_owned());
        let panicked = thread.spawn(|| panic!("it\nbroke")).unwrap().join();
        drop(std::panic::take_hook());
        assert!(panicked.is_err());
        err.end(Some("the end\n".to_owned()));
        has("the end\n");
        let all = String::from_utf8(all.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = all[long - 1..].lines().collect();
        assert_eq!(lines.len(), QUEUE + 3);
        for (i, line) in lines[..QUEUE].iter().enumerate() {
            assert!(line.ends_with(&format!(" line {i};")), "{line}");
        }
        // The seven, and the text of the first end.
        let (told, panic) = (lines[QUEUE], lines[QUEUE + 1]);
        assert!(told.contains(" ERROR "), "{told}");
        assert!(told.ends_with("stderr lost=8"), "{told}");
        assert!(panic.contains(" ERROR "), "{panic}");
        assert!(panic.contains(r"it\nbroke"), "{panic}");
        assert!(panic.contains(r#"thread="a thread""#), "{panic}");
        // Only when it is asked for.
        let asked = std::env::var("RUST_BACKTRACE").unwrap() == "1";
        assert_eq!(panic.contains("a_reader_that_stops"), asked, "{panic}");
    }

    // req: AGT-001
    #[test]
    fn an_unknown_level_is_refused() {
        for level in ["nonsense", "", "warning"] {
            // config.md §9.8
            assert_eq!(
                super::init(level, drop).unwrap_err(),
                format!(
                    "Invalid log level: {level}. Valid log levels are: [TRACE DEBUG INFO WARN ERR ERROR]"
                )
            );
        }
    }
}
