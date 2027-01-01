//! The agent's log (rulings M4d-Q108, Q123, M13-Q4, Q7, Q15): lines without colours, as text or
//! JSON, each through a queue of its own to stderr, to the log file and to those who watch, so that
//! nothing in the agent waits for whoever reads them.

use std::backtrace::{Backtrace, BacktraceStatus};
use std::fmt::{self, Write as _};
use std::io::{self, Write};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::task::{self, Poll, ready};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Map, Number, Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::{Event, Level, Metadata, Subscriber, callsite, error, warn};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::{FormatTime as _, SystemTime};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};
use unsu_http::Feed;

use crate::logfile::LogFile;

/// The most lines, and their most bytes, that wait for one reader; further ones are lost (ruling
/// M13-Q7).
const QUEUE: usize = 4096;
const QUEUE_BYTES: usize = 4 << 20;
/// The most of a message and its fields that a line has, before it is escaped (unsu value).
const LONGEST: usize = 64 << 10;
/// How many can watch the log at once (ruling M13-Q7).
const MONITORS: usize = 16;
/// How long the end of the process waits for stderr and the file (unsu value).
const LAST: Duration = Duration::from_secs(1);

/// The targets, by how they begin, whose lines below WARN can be shown; every other crate ends at
/// WARN, also at `trace` (ruling M13-Q4). Who adds one reads all lines of that crate first, as no
/// line may hold a token, a key or a KV value (SEC-004):
///
/// - `unsu`: our own crates, with the rule above for each line.
/// - `kiyome_raft`: one line below WARN, the vote of a leader that steps down. `kiyome_gossip`,
///   `kiyome_rpc`, `kiyome_core` and the other crates of that repository log nothing.
///
/// Read and left out: `openraft` (its lines hold entries and answers, so KV values), `h2` (frames
/// with their headers, so `X-Consul-Token`), `hyper_util` (addresses of URLs), `hickory_proto`
/// (whole records). `hyper`, `axum`, `tower` and `redb` are built without `tracing`, and `rustls`
/// and `yamux` use `log`, which nothing here listens to. What all of them say at WARN and above
/// names errors, log IDs, limits and DNS records.
const BELOW_WARN: &[&str] = &["unsu", "kiyome_raft"];
/// They write about 8 lines a second for one dead server, which unsu's own WARN names (ruling
/// M4d-Q125).
const REPLICATION: &[&str] = &[
    "openraft::replication",
    "openraft::engine::handler::replication_handler",
];

/// Whether a log at `level` has the lines of `meta`.
fn shows(level: LevelFilter, meta: &Metadata<'_>) -> bool {
    let from = |crates: &[&str]| crates.iter().any(|c| meta.target().starts_with(c));
    let most = if from(REPLICATION) && level < LevelFilter::DEBUG {
        LevelFilter::OFF
    } else if !from(BELOW_WARN)
        // ruling: M4d-Q120
        || (from(&["kiyome_raft"]) && level < LevelFilter::TRACE)
    {
        level.min(LevelFilter::WARN)
    } else {
        level
    };
    *meta.level() <= most
}

/// The level with the name `text`, in any case (config.md §9.8).
pub(crate) fn level(text: &str) -> Result<LevelFilter, String> {
    Ok(match text.to_ascii_uppercase().as_str() {
        "TRACE" => LevelFilter::TRACE,
        "DEBUG" => LevelFilter::DEBUG,
        "INFO" => LevelFilter::INFO,
        "WARN" => LevelFilter::WARN,
        "ERR" | "ERROR" => LevelFilter::ERROR,
        // config.md §9.8
        _ => {
            return Err(format!(
                "Invalid log level: {text}. Valid log levels are: [TRACE DEBUG INFO WARN ERR ERROR]"
            ));
        }
    })
}

/// How a line is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Form {
    Text,
    /// One object, with the keys of agent-operations.md §4.
    Json,
}

/// The value of a field.
enum Shown {
    /// A text, in quotes in the text form.
    Str(String),
    /// What a value says of itself.
    Said(String),
    Plain(Value),
}

/// One event, with at most [`LONGEST`] bytes of what it says.
struct Line {
    at: String,
    level: Level,
    target: String,
    message: String,
    fields: Vec<(&'static str, Shown)>,
    left: usize,
    cut: bool,
}

/// Takes text until `left` is used up, then ends what writes it.
struct Cut<'a> {
    text: String,
    line: &'a mut Line,
}

impl fmt::Write for Cut<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let fits = s.floor_char_boundary(self.line.left);
        self.text.push_str(s.get(..fits).unwrap_or_default());
        self.line.left -= fits;
        if fits < s.len() {
            (self.line.left, self.line.cut) = (0, true);
            return Err(fmt::Error);
        }
        Ok(())
    }
}

impl Line {
    fn new(level: Level, target: &str) -> Self {
        let mut at = String::new();
        // A clock before 1970 has no text.
        let _ = SystemTime.format_time(&mut Writer::new(&mut at));
        Self {
            at,
            level,
            target: target.to_owned(),
            message: String::new(),
            fields: Vec::new(),
            left: LONGEST,
            cut: false,
        }
    }

    fn of(event: &Event<'_>) -> Self {
        let meta = event.metadata();
        let mut line = Self::new(*meta.level(), meta.target());
        event.record(&mut line);
        if line.cut {
            // unsu text
            line.fields.push(("cut", Shown::Plain(json!(true))));
        }
        line
    }

    fn cut(&mut self, value: fmt::Arguments<'_>) -> String {
        let text = String::new();
        let mut cut = Cut { text, line: self };
        let _ = cut.write_fmt(value);
        cut.text
    }

    fn text(&self) -> String {
        let mut out = format!("{} {:>5} {}:", self.at, self.level, self.target);
        if !self.message.is_empty() {
            let _ = write!(out, " {}", self.message);
        }
        for (name, value) in &self.fields {
            let _ = match value {
                Shown::Str(s) => write!(out, " {name}={s:?}"),
                Shown::Said(s) => write!(out, " {name}={s}"),
                Shown::Plain(v) => write!(out, " {name}={v}"),
            };
        }
        out
    }

    fn json(&self) -> String {
        let mut all = Map::new();
        let level = self.level.as_str().to_ascii_lowercase();
        for (key, value) in [
            ("@level", level.as_str()),
            ("@message", &self.message),
            ("@module", &self.target),
            ("@timestamp", &self.at),
        ] {
            all.insert(key.to_owned(), json!(value));
        }
        for (name, value) in &self.fields {
            let value = match value {
                Shown::Str(s) | Shown::Said(s) => json!(s),
                Shown::Plain(v) => v.clone(),
            };
            all.insert((*name).to_owned(), value);
        }
        Value::Object(all).to_string()
    }

    /// The bytes of the line. A name or a text that a peer chose must not begin a line of its own or
    /// reach the terminal as a command (SEC-004), so control characters are escaped.
    fn bytes(&self, form: Form) -> Arc<[u8]> {
        let text = match form {
            Form::Text => self.text(),
            Form::Json => self.json(),
        };
        let mut out = String::with_capacity(text.len() + 1);
        for c in text.chars() {
            if !c.is_control() || (c == '\t' && form == Form::Text) {
                out.push(c);
            } else if form == Form::Text {
                out.extend(c.escape_default());
            } else {
                // `serde_json` has escaped those below U+0020.
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
        }
        out.push('\n');
        out.into_bytes().into()
    }
}

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let text = self.cut(format_args!("{value:?}"));
        if field.name() == "message" {
            self.message = text;
        } else {
            self.fields.push((field.name(), Shown::Said(text)));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        let text = self.cut(format_args!("{value}"));
        if field.name() == "message" {
            self.message = text;
        } else {
            self.fields.push((field.name(), Shown::Str(text)));
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.push((field.name(), Shown::Plain(json!(value))));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields.push((field.name(), Shown::Plain(json!(value))));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields.push((field.name(), Shown::Plain(json!(value))));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        let number = Number::from_f64(value);
        let shown = number.map_or_else(
            || Shown::Said(value.to_string()),
            |n| Shown::Plain(n.into()),
        );
        self.fields.push((field.name(), shown));
    }
}

/// A line of the log itself: `n` lines are missing where it stands, as `text` says.
pub(crate) fn missing(form: Form, level: Level, text: &str, n: u64) -> Arc<[u8]> {
    let mut line = Line::new(level, module_path!());
    text.clone_into(&mut line.message);
    line.fields.push(("lost", Shown::Plain(json!(n))));
    line.bytes(form)
}

/// The recorded line (agent-operations.md §4), as text and as a message with a field.
fn dropped(form: Form, n: u64) -> Arc<[u8]> {
    let mut line = Line::new(Level::WARN, "agent");
    line.message = match form {
        Form::Text => dropped_text(n),
        Form::Json => "Dropped logs during monitor request".to_owned(),
    };
    if form == Form::Json {
        let n = Shown::Plain(json!(n));
        line.fields.push(("dropped_count", n));
    }
    line.bytes(form)
}

fn dropped_text(n: u64) -> String {
    format!("Dropped logs during monitor request: dropped_count={n}")
}

/// A line that waits, after `lost` others that did not fit.
pub(crate) struct Waiting {
    pub(crate) lost: u64,
    pub(crate) line: Arc<[u8]>,
}

/// The lines that wait for one reader. Who adds one never waits.
pub(crate) struct Queue {
    to: UnboundedSender<Waiting>,
    load: Mutex<Load>,
}

#[derive(Default)]
struct Load {
    lines: usize,
    bytes: usize,
    /// The lines that found no room since the last one that did.
    lost: u64,
}

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Queue {
    fn new() -> (Arc<Self>, UnboundedReceiver<Waiting>) {
        let (to, lines) = unbounded_channel();
        let load = Mutex::default();
        (Arc::new(Self { to, load }), lines)
    }

    fn push(&self, line: Arc<[u8]>) {
        let mut load = lock(&self.load);
        if load.lines >= QUEUE || load.bytes + line.len() > QUEUE_BYTES {
            load.lost += 1;
            return;
        }
        load.lines += 1;
        load.bytes += line.len();
        let lost = std::mem::take(&mut load.lost);
        // Under the lock, so that the lines and the gaps keep their order.
        let _ = self.to.send(Waiting { lost, line });
    }

    /// The lines lost since the last one that fitted, if no more than `held` lines are left: then no
    /// later one tells of them.
    fn lost_at_the_end(&self, held: usize) -> u64 {
        let mut load = lock(&self.load);
        if load.lines <= held {
            std::mem::take(&mut load.lost)
        } else {
            0
        }
    }

    /// `line` needs its room no longer.
    fn done(&self, line: &[u8]) {
        let mut load = lock(&self.load);
        load.lines = load.lines.saturating_sub(1);
        load.bytes = load.bytes.saturating_sub(line.len());
    }

    /// Gives each line to `write` on a thread of its own, with the number of those lost before it;
    /// an empty line after the last one, if others were lost there.
    fn serve(
        self: &Arc<Self>,
        name: &str,
        mut lines: UnboundedReceiver<Waiting>,
        mut write: impl FnMut(u64, &[u8]) + Send + 'static,
    ) -> io::Result<()> {
        let queue = Arc::clone(self);
        let thread = thread::Builder::new().name(name.to_owned());
        thread.spawn(move || {
            while let Some(Waiting { lost, line }) = lines.blocking_recv() {
                write(lost, &line);
                // Before the line is done, so that the end of the process waits for this one too.
                let lost = queue.lost_at_the_end(1);
                if lost > 0 {
                    write(lost, &[]);
                }
                queue.done(&line);
            }
        })?;
        Ok(())
    }
}

/// Who watches the log.
struct Monitor {
    level: LevelFilter,
    form: Form,
    queue: Arc<Queue>,
}

struct State {
    /// The level and the form of stderr and the file.
    level: LevelFilter,
    form: Form,
    file: Option<Arc<Queue>>,
    monitors: Vec<Monitor>,
}

struct Inner {
    stderr: Arc<Queue>,
    state: RwLock<State>,
}

impl Inner {
    fn read(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    /// The level of who wants the most.
    fn most(&self) -> LevelFilter {
        let monitors = self.monitors.iter().map(|m| m.level);
        monitors.fold(self.level, Ord::max)
    }
}

/// The log of the process.
#[derive(Clone)]
pub(crate) struct Log(Arc<Inner>);

impl Log {
    /// Starts the thread that writes to `to`, which is stderr.
    pub(crate) fn new(mut to: impl Write + Send + 'static) -> io::Result<Self> {
        let (log, lines) = Self::queued();
        let inner = Arc::clone(&log.0);
        log.0.stderr.serve("stderr", lines, move |lost, line| {
            // A stderr that is closed changes nothing.
            if lost > 0 {
                let form = inner.read().form;
                // unsu text
                let text = "log lines were lost, as nobody read stderr";
                let _ = to.write_all(&missing(form, Level::ERROR, text, lost));
            }
            let _ = to.write_all(line);
        })?;
        Ok(log)
    }

    /// A log whose lines for stderr wait to be taken.
    fn queued() -> (Self, UnboundedReceiver<Waiting>) {
        let (stderr, lines) = Queue::new();
        let state = RwLock::new(State {
            level: LevelFilter::INFO,
            form: Form::Text,
            file: None,
            monitors: Vec::new(),
        });
        (Self(Arc::new(Inner { stderr, state })), lines)
    }

    /// Writes `text` to stderr, as it is.
    pub(crate) fn say(&self, text: String) {
        self.0.stderr.push(text.into_bytes().into());
    }

    /// Takes the events of the whole process from now on, at `level`, for stderr and `file`.
    ///
    /// # Errors
    /// No thread for the file, or a second call.
    pub(crate) fn init(
        &self,
        level: LevelFilter,
        form: Form,
        file: Option<LogFile>,
    ) -> Result<(), String> {
        let file = file.map(|mut file| {
            let (queue, lines) = Queue::new();
            queue.serve("log-file", lines, move |lost, line| file.write(lost, line))?;
            Ok(queue)
        });
        let file = file
            .transpose()
            .map_err(|e: io::Error| format!("cannot start a thread: {e}"))?;
        {
            let mut state = self.0.write();
            (state.level, state.form, state.file) = (level, form, file);
        }
        tracing::subscriber::set_global_default(self.subscriber()).map_err(|e| e.to_string())?;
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

    fn subscriber(&self) -> impl Subscriber + use<> {
        tracing_subscriber::registry().with(Events(Arc::clone(&self.0)))
    }

    /// Changes the level of stderr and the file.
    #[cfg_attr(not(test), expect(dead_code, reason = "M13 Task 11: the reload"))]
    pub(crate) fn set_level(&self, level: LevelFilter) {
        self.0.write().level = level;
        // `tracing` asks once for each place in the code whether it has somebody who reads it.
        callsite::rebuild_interest_cache();
    }

    /// What is logged from now on, at `level` and in `form`, whatever the level of stderr is, until
    /// the result is dropped.
    ///
    /// # Errors
    /// [`MONITORS`] of them run already.
    pub(crate) fn monitor(&self, level: LevelFilter, form: Form) -> Result<Lines, Busy> {
        let (queue, lines) = Queue::new();
        {
            let mut state = self.0.write();
            if state.monitors.len() >= MONITORS {
                return Err(Busy);
            }
            let queue = Arc::clone(&queue);
            state.monitors.push(Monitor { level, form, queue });
        }
        callsite::rebuild_interest_cache();
        Ok(Lines {
            log: self.clone(),
            form,
            queue,
            waiting: lines,
            next: None,
            lost: 0,
        })
    }

    /// Ends the output of the process: what waits for stderr and the file, then `last` for stderr,
    /// within [`LAST`].
    pub(crate) fn end(&self, last: Option<String>) {
        let end = Instant::now() + LAST;
        let file = self.0.read().file.clone();
        let written = || {
            let waits = |queue: &Queue| lock(&queue.load).lines > 0;
            while (waits(&self.0.stderr) || file.as_deref().is_some_and(waits))
                && Instant::now() < end
            {
                thread::sleep(Duration::from_millis(1));
            }
        };
        written();
        if let Some(text) = last {
            self.say(text);
            written();
        }
    }
}

/// There are [`MONITORS`] already.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Busy;

/// What one who watches the log reads.
pub(crate) struct Lines {
    log: Log,
    form: Form,
    queue: Arc<Queue>,
    waiting: UnboundedReceiver<Waiting>,
    /// The line after the gap that was told last.
    next: Option<Arc<[u8]>>,
    lost: u64,
}

impl Feed for Lines {
    /// The next line, once there is one; where lines were lost, one that says so.
    fn poll_next(&mut self, cx: &mut task::Context<'_>) -> Poll<Option<Arc<[u8]>>> {
        if let Some(line) = self.next.take() {
            return Poll::Ready(Some(line));
        }
        let mut lost = self.queue.lost_at_the_end(0);
        if lost == 0 {
            let Some(waiting) = ready!(self.waiting.poll_recv(cx)) else {
                return Poll::Ready(None);
            };
            self.queue.done(&waiting.line);
            if waiting.lost == 0 {
                return Poll::Ready(Some(waiting.line));
            }
            lost = waiting.lost;
            self.next = Some(waiting.line);
        }
        self.lost += lost;
        Poll::Ready(Some(dropped(self.form, lost)))
    }
}

#[cfg(test)]
impl Lines {
    pub(crate) async fn next(&mut self) -> Option<Arc<[u8]>> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }
}

impl Drop for Lines {
    fn drop(&mut self) {
        let own = |m: &Monitor| Arc::ptr_eq(&m.queue, &self.queue);
        self.log.0.write().monitors.retain(|m| !own(m));
        callsite::rebuild_interest_cache();
        let mut lost = self.lost + lock(&self.queue.load).lost;
        while let Ok(waiting) = self.waiting.try_recv() {
            lost += waiting.lost;
        }
        if lost > 0 {
            // agent-operations.md §4
            warn!(target: "agent", "{}", dropped_text(lost));
        }
    }
}

/// Gives each event to all who want it.
struct Events(Arc<Inner>);

impl<S: Subscriber> Layer<S> for Events {
    fn enabled(&self, meta: &Metadata<'_>, _: Context<'_, S>) -> bool {
        !meta.is_span() && shows(self.0.read().most(), meta)
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(self.0.read().most())
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        // Before the lock: a value can log while it shows itself.
        let line = Line::of(event);
        let (mut text, mut json) = (None, None);
        let mut bytes = |form| {
            let made = match form {
                Form::Text => &mut text,
                Form::Json => &mut json,
            };
            Arc::clone(made.get_or_insert_with(|| line.bytes(form)))
        };
        let state = self.0.read();
        if shows(state.level, event.metadata()) {
            for queue in std::iter::once(&self.0.stderr).chain(&state.file) {
                queue.push(bytes(state.form));
            }
        }
        for m in &state.monitors {
            if shows(m.level, event.metadata()) {
                m.queue.push(bytes(m.form));
            }
        }
    }
}

/// A log that a test reads.
#[cfg(test)]
pub(crate) mod captured {
    use tokio::sync::mpsc::UnboundedReceiver;
    use tracing::subscriber::with_default;

    use super::{Form, Waiting, level};

    pub(crate) struct Log;

    impl Log {
        /// What `f` logs at `level`.
        pub(crate) fn of(level: &str, f: impl FnOnce()) -> String {
            Self::with(level, Form::Text, |_| f())
        }

        /// What `f`, which gets the log, logs for stderr in `form`.
        pub(crate) fn with(at: &str, form: Form, f: impl FnOnce(&super::Log)) -> String {
            let (log, mut lines) = super::Log::queued();
            {
                let mut state = log.0.write();
                (state.level, state.form) = (level(at).unwrap(), form);
            }
            with_default(log.subscriber(), || f(&log));
            taken(&mut lines)
        }
    }

    fn taken(lines: &mut UnboundedReceiver<Waiting>) -> String {
        let all = std::iter::from_fn(|| lines.try_recv().ok());
        let all = all.flat_map(|w| w.line.to_vec()).collect();
        String::from_utf8(all).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;

    use tracing::{debug, info, trace};

    use super::captured::Log as Captured;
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
            "h2::codec",
            "unsu_server"
        );
    }

    // req: RFT-004, SEC-004
    #[test]
    fn foreign_crates_end_at_warn() {
        // The levels shown under the targets of others (ruling M13-Q4), under those of openraft's
        // replication (ruling M4d-Q125), of `kiyome_raft` (M4d-Q120), and of unsu.
        for (level, raft, replication, own, rest) in [
            ("error", 1, 0, 1, 1),
            ("ERR", 1, 0, 1, 1),
            ("Warn", 2, 0, 2, 2),
            ("INFO", 2, 0, 2, 3),
            ("debug", 2, 2, 2, 4),
            ("trace", 2, 2, 5, 5),
        ] {
            let log = Captured::of(level, all);
            for (target, shown) in [
                ("openraft::core::raft_core", raft),
                // Where the WARN of ruling M4d-Q120 comes from.
                ("openraft::progress::entry", raft),
                ("openraft::replication", replication),
                (
                    "openraft::engine::handler::replication_handler",
                    replication,
                ),
                ("h2::codec", raft),
                ("kiyome_raft::log_store", own),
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
        let log = Captured::of("info", || {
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
        let log = super::Log::new(write).unwrap();
        // At every level: each line lost here was an ERROR.
        log.init(LevelFilter::ERROR, Form::Text, None).unwrap();
        // Only for the panic below: it would swallow what this test says.
        let hook = std::panic::take_hook();
        // More than a pipe holds, so the thread waits in this write.
        let filler = 1 << 20;
        log.say("x".repeat(filler));
        read.read_exact(&mut [0]).unwrap();
        for i in 0..QUEUE + 7 {
            error!("line {i};");
        }
        let at = Instant::now();
        log.end(Some("==> lost, too\n".to_owned()));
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
        log.end(Some("the end\n".to_owned()));
        has("the end\n");
        let all = String::from_utf8(all.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = all[filler - 1..].lines().collect();
        // The line that is being written counts too.
        let kept = QUEUE - 1;
        assert_eq!(lines.len(), kept + 3);
        for (i, line) in lines[..kept].iter().enumerate() {
            assert!(line.ends_with(&format!(" line {i};")), "{line}");
        }
        // The eight, and the text of the first end.
        let (told, panic) = (lines[kept], lines[kept + 1]);
        assert!(told.contains(" ERROR "), "{told}");
        assert!(told.ends_with("stderr lost=9"), "{told}");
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
                super::level(level).unwrap_err(),
                format!(
                    "Invalid log level: {level}. Valid log levels are: [TRACE DEBUG INFO WARN ERR ERROR]"
                )
            );
        }
    }

    /// The lines that `lines` has by now.
    fn watched(lines: &mut Lines) -> Vec<String> {
        let next = || {
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            match std::pin::pin!(lines.next()).poll(&mut cx) {
                std::task::Poll::Ready(line) => String::from_utf8(line?.to_vec()).ok(),
                std::task::Poll::Pending => None,
            }
        };
        std::iter::from_fn(next).collect()
    }

    /// The next of `lines`.
    fn one(lines: &mut Lines) -> String {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match std::pin::pin!(lines.next()).poll(&mut cx) {
            std::task::Poll::Ready(Some(line)) => String::from_utf8(line.to_vec()).unwrap(),
            _ => panic!("no line waits"),
        }
    }

    // req: API-007
    #[test]
    fn a_monitor_sees_more_than_the_log() {
        let stderr = Captured::with("warn", Form::Text, |log| {
            let mut all = log.monitor(LevelFilter::TRACE, Form::Text).unwrap();
            let mut few = log.monitor(LevelFilter::ERROR, Form::Json).unwrap();
            trace!("one");
            warn!("two");
            error!("three");
            let all = watched(&mut all);
            assert_eq!(all.len(), 3, "{all:?}");
            for (line, end) in all.iter().zip(["one\n", "two\n", "three\n"]) {
                assert!(line.ends_with(end), "{line}");
            }
            let few = watched(&mut few);
            assert_eq!(few.len(), 1);
            let line: Value = serde_json::from_str(&few[0]).unwrap();
            assert_eq!(line["@message"], "three");
        });
        assert_eq!(stderr.lines().count(), 2, "{stderr}");
        assert!(!stderr.contains("one"), "{stderr}");
    }

    // req: API-007, SEC-001
    #[test]
    fn the_level_goes_back_when_the_last_monitor_ends() {
        let stderr = Captured::with("warn", Form::Text, |log| {
            // `tracing` skips what nobody wants without asking.
            let debug = || tracing::enabled!(target: "unsu", Level::DEBUG);
            assert!(!debug());
            let monitor = || log.monitor(LevelFilter::DEBUG, Form::Text);
            let mut watching: Vec<Lines> = (0..MONITORS).map(|_| monitor().unwrap()).collect();
            assert_eq!(monitor().err(), Some(Busy));
            watching.truncate(1);
            assert!(debug());
            assert!(monitor().is_ok());
            assert!(debug());
            watching.clear();
            assert!(!debug());
        });
        assert_eq!(stderr, "");
    }

    // req: API-007
    #[test]
    fn a_lost_line_is_counted_in_its_place() {
        // agent-operations.md §4
        const DROPPED: &str = "Dropped logs during monitor request";
        for form in [Form::Text, Form::Json] {
            let log = Captured::with("warn", Form::Text, |log| {
                let mut lines = log.monitor(LevelFilter::INFO, form).unwrap();
                for i in 0..QUEUE + 3 {
                    info!("line {i};");
                }
                let mut all = watched(&mut lines);
                info!("later");
                all.extend(watched(&mut lines));
                assert_eq!(all.len(), QUEUE + 2);
                assert!(all[QUEUE - 1].contains(&format!("line {};", QUEUE - 1)));
                let told = &all[QUEUE];
                if form == Form::Text {
                    let want = format!(" WARN agent: {DROPPED}: dropped_count=3\n");
                    assert!(told.ends_with(&want), "{told}");
                } else {
                    let told: Value = serde_json::from_str(told).unwrap();
                    for (key, want) in [
                        ("@level", json!("warn")),
                        ("@message", json!(DROPPED)),
                        ("@module", json!("agent")),
                        ("dropped_count", json!(3)),
                    ] {
                        assert_eq!(told[key], want, "{told}");
                    }
                }
                assert!(all[QUEUE + 1].contains("later"));

                // Two more are lost in the middle, and then one fits.
                for i in 0..QUEUE + 2 {
                    info!("line {i};");
                }
                assert!(one(&mut lines).contains("line 0;"));
                info!("fits");
                let rest = watched(&mut lines);
                assert_eq!(rest.len(), QUEUE + 1);
                assert!(rest[QUEUE - 1].contains(DROPPED), "{}", rest[QUEUE - 1]);
                assert!(rest[QUEUE].contains("fits"));

                // Nobody reads that these are missing.
                for _ in 0..QUEUE + 4 {
                    info!("x");
                }
                drop(lines);
                // One that lost none says nothing.
                drop(log.monitor(LevelFilter::INFO, Form::Text));
            });
            // At the end the agent says it of all.
            assert_eq!(log.lines().count(), 1, "{log}");
            let want = format!(" WARN agent: {DROPPED}: dropped_count=9\n");
            assert!(log.ends_with(&want), "{log}");
        }
    }

    // req: API-007, ARC-6
    #[test]
    fn nobody_waits_for_a_reader() {
        Captured::with("error", Form::Text, |log| {
            let mut lines = log.monitor(LevelFilter::INFO, Form::Text).unwrap();
            // Each line has some 64 KiB, so the bytes are the limit and not the number.
            let long = "x".repeat(LONGEST);
            let at = Instant::now();
            for _ in 0..200 {
                info!("{long}");
            }
            assert!(at.elapsed() < 30 * LAST, "{:?}", at.elapsed());
            let all = watched(&mut lines);
            assert_eq!(all.len(), 64, "63 lines and what is said of the others");
            assert!(all[63].ends_with("dropped_count=137\n"), "{}", all[63]);
            let bytes: usize = all.iter().map(String::len).sum();
            assert!(bytes <= QUEUE_BYTES, "{bytes}");
        });
    }

    // req: SEC-004, API-007
    #[test]
    fn json_lines_are_json() {
        let name = b"s2\n\"FORGED\" \x1b[31m\xff\xc2\x9b1m\x7f";
        let name = String::from_utf8_lossy(name).into_owned();
        let log = Captured::with("info", Form::Json, |_| {
            info!(
                target: "unsu_agent",
                service = "m", n = 7, down = -7, ok = true, half = 0.5, none = f64::NAN,
                said = %name, shown = ?name,
                "named {name}"
            );
            info!("");
        });
        assert_eq!(log.lines().count(), 2, "{log:?}");
        let bad = |c: char| c.is_control() && c != '\n';
        assert!(!log.contains(bad), "{log:?}");
        let line = log.lines().next().unwrap();
        // The keys of `fixtures/server/m13/logs/e2monitor-1.txt`, in their order.
        let begins = r#"{"@level":"info","@message":"named s2\n\"FORGED\" "#;
        assert!(line.starts_with(begins), "{line}");
        let line: Value = serde_json::from_str(line).unwrap();
        let at = line["@timestamp"].as_str().unwrap();
        assert!(at.ends_with('Z'), "{at}");
        assert_eq!(at.len(), "2026-12-31T10:33:22.763280Z".len(), "{at}");
        for (key, want) in [
            ("@message", json!(format!("named {name}"))),
            ("@module", json!("unsu_agent")),
            ("service", json!("m")),
            ("n", json!(7)),
            ("down", json!(-7)),
            ("ok", json!(true)),
            ("half", json!(0.5)),
            ("none", json!("NaN")),
            ("said", json!(name)),
            ("shown", json!(format!("{name:?}"))),
        ] {
            assert_eq!(line[key], want, "{key}");
        }
        // The same fields as text.
        let log = Captured::of("info", || {
            info!(
                target: "unsu_agent",
                service = "m", n = 7, down = -7, ok = true, half = 0.5, none = f64::NAN, said = %1
            );
        });
        let want = r#"  INFO unsu_agent: service="m" n=7 down=-7 ok=true half=0.5 none=NaN said=1"#;
        assert_eq!(log.trim_end().split_once('Z').unwrap().1, want);
    }

    // req: ARC-6, SEC-004
    #[test]
    fn a_long_line_is_cut() {
        /// Counts how often it is asked for more.
        struct Endless(std::cell::Cell<usize>);
        impl fmt::Display for Endless {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                for _ in 0..1 << 30 {
                    self.0.set(self.0.get() + 1);
                    f.write_str("\u{9b}ä")?;
                }
                Ok(())
            }
        }
        for form in [Form::Text, Form::Json] {
            let endless = Endless(std::cell::Cell::new(0));
            let log = Captured::with("info", form, |_| info!(after = "gone", "{endless}"));
            // It stops while it is built (M9-Q18).
            assert!(endless.0.get() <= LONGEST / 4 + 1, "{}", endless.0.get());
            // Six bytes for two.
            assert!(log.len() < 5 * LONGEST, "{}", log.len());
            assert_eq!(log.lines().count(), 1);
            if form == Form::Text {
                assert!(log.ends_with(" cut=true\n"), "{}", &log[log.len() - 90..]);
            } else {
                let line: Value = serde_json::from_str(&log).unwrap();
                assert_eq!(line["cut"], true);
            }
            assert!(!log.contains("gone"));
        }
        let fits = "x".repeat(LONGEST);
        assert!(!Captured::of("info", || info!("{fits}")).contains("cut"));
        assert!(Captured::of("info", || info!("{fits}x")).contains("cut=true"));
    }

    // req: AGT-001
    #[test]
    fn a_level_changes_while_running() {
        let log = Captured::with("warn", Form::Text, |log| {
            let line = |n: u8| info!("line {n};");
            line(1);
            log.set_level(level("debug").unwrap());
            line(2);
            log.set_level(level("warn").unwrap());
            line(3);
        });
        assert_eq!(log.lines().count(), 1, "{log}");
        assert!(log.contains("line 2;"), "{log}");
    }
}
