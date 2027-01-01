//! `unsu debug` (agent-operations.md §6; rulings M13-Q4 and Q8).

use std::cell::Cell;
use std::convert::Infallible;
use std::ffi::{OsStr, OsString};
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Write as _};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::ArgAction;
use flate2::Compression;
use flate2::write::GzEncoder;
use nix::sys::statvfs::statvfs;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep_until, timeout, timeout_at};
use unsu_api::{AgentPage, Client, Monitor, Query, os_text};
use unsu_structs::go::GoTime;
use unsu_structs::go::duration::format_go_signed;

use crate::command::Run;
use crate::decode::{HIDDEN, has_key, hide, is_secret};
use crate::flags::go_bool;
use crate::global::{Env, Short};
use crate::io::{Exit, Io, Stop, go_json, printable};
use crate::lock::duration;
use crate::operator::peers_table;
use crate::snapshot::signalled;

#[derive(clap::Args)]
#[command(
    after_help = "It asks one agent for its config, its host, its members and the Raft group, and \
                  reads its metrics and its log at level TRACE until the time is over or Ctrl-C. What \
                  is there then is in the archive. It ends before its time if the agent ends, if the \
                  files reach 512 MiB, or if the disk is nearly full.\n\n\
                  Tokens, keys and passwords are written as `hidden` where their name says what they \
                  are, as `snapshot decode` does it, and so are all arguments of scripts. A line of the log, \
                  and each other text, goes only up to there, and what follows in the log is hidden \
                  until its next line with a time. An agent of Consul can log a token without such a name, and names, addresses and the metadata of \
                  nodes are not hidden: look into the archive before you pass it on. There are no \
                  profiles of an unsu agent, and unsu takes none of a Consul agent."
)]
pub(crate) struct Debug {
    #[command(flatten)]
    short: Short,
    /// Write one file, NAME.tar.gz; with =false, a directory
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "true", value_parser = go_bool, action = ArgAction::Set)]
    archive: bool,
    /// What to get: metrics, logs, host, agent or members. Give it again for more; without it, all
    #[arg(long, value_name = "WHAT")]
    capture: Vec<String>,
    /// How long to read the metrics and the log, 10s at least
    #[arg(long, value_name = "DURATION", value_parser = duration, default_value = "5m",
          allow_hyphen_values = true)]
    duration: i64,
    /// How often to say that it still reads, 5s at least
    #[arg(long, value_name = "DURATION", value_parser = duration, default_value = "30s",
          allow_hyphen_values = true)]
    interval: i64,
    /// Where to write: a name without `.tar.gz`. Nothing that is there is overwritten. Without it,
    /// consul-debug-TIME in this directory
    #[arg(long, value_name = "NAME", default_value = "")]
    output: OsString,
    /// Refused: Consul starts another program for it, which unsu does not have
    #[arg(long, value_name = "TIME")]
    since: Option<String>,
    #[arg(hide = true)]
    arguments: Vec<OsString>,
}

/// All that can be captured, in the order of `debug-archive.stdout`.
const TARGETS: [&str; 6] = ["metrics", "logs", "pprof", "host", "agent", "members"];
/// The most bytes of all files together (unsu value).
const MOST: u64 = 512 << 20;
/// What stays free on the disk (unsu value).
const SPARE: u64 = 64 << 20;
/// The most bytes of one answer, or of one interval of the metrics (unsu value).
const PAGE: usize = 64 << 20;
/// The most [`weight`] of them (unsu value): that of the members of some 25 000 nodes, and at most some 400 MB of
/// memory.
const VALUES: u64 = 2_000_000;
/// The longest line of the log (unsu value).
const LINE: usize = 1 << 20;
/// The most time for an answer that has an end (unsu value).
const ANSWER: Duration = Duration::from_secs(60);
/// How much longer than the given time the streams are read (`e2debug-1`: 13 s with 11 s), so that an
/// interval of the metrics ends within the shortest time.
const MORE: Duration = Duration::from_secs(2);

fn refused(why: &str) -> Stop {
    Stop::Failed(format!("==> Capture validation failed: {why}"))
}

impl Run for Debug {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let mut plan = self.plan()?;
        let client = self.short.client(env, io)?;
        let own = page(&client, AgentPage::Own).await.map_err(|e| {
            refused(&format!(
                "error querying target agent: {e}. verify connectivity and agent address"
            ))
        })?;
        let version = own.pointer("/Config/Version").and_then(Value::as_str);
        plan.version = version.unwrap_or_default().to_owned();
        // unsu text
        let heard = signalled();
        let heard = heard.map_err(|e| refused(&format!("no signals: {}", os_text(&e))))?;
        // ruling: M13-Q8
        if plan.has("pprof") {
            io.err(
                "[WARN] Unable to capture pprof. Set enable_debug to true on target agent to enable \
                 profiling.",
            );
            plan.targets.retain(|t| *t != "pprof");
        }
        let work = Work::new(&plan.output, self.archive, MOST)?;
        say(
            io,
            &format!(
                "==> Starting debugger and capturing static information...\n\
                 {:>18}: '{}'\n{:>18}: '{}'\n{:>18}: '{}'\n{:>18}: '{}'\n{:>18}: '{}'",
                "Agent Version",
                plan.version,
                "Interval",
                format_go_signed(self.interval),
                "Duration",
                format_go_signed(self.duration),
                "Output",
                plan.output.display(),
                "Capture",
                plan.targets.join(", "),
            ),
        );
        let ended = tokio::select! {
            biased;
            () = heard => Some((Exit::Ok, "stopping collection due to shutdown signal".to_owned())),
            read = plan.collect(&client, &own, &work, io) => read.err().map(|why| (Exit::Error, why)),
        };
        let exit = ended.map_or(Exit::Ok, |(exit, why)| {
            io.err(&format!("==> Error encountered during collection: {why}"));
            exit
        });
        work.finish(&plan.output)?;
        say(
            io,
            &format!("    Saved debug archive: {}", plan.output.display()),
        );
        Ok(exit)
    }
}

/// A line of standard output. That nobody reads it any more is no reason to lose what was read; the exit
/// code says it at the end.
fn say(io: &mut Io<'_>, line: &str) {
    let _ = io.out(format!("{}\n", printable(line)).as_bytes());
    let _ = io.flush();
}

/// What to do.
struct Plan {
    targets: Vec<&'static str>,
    duration: Duration,
    interval: Duration,
    /// The archive or the directory.
    output: PathBuf,
    /// That of the agent.
    version: String,
}

impl Debug {
    fn plan(&self) -> Result<Plan, Stop> {
        if !self.arguments.is_empty() {
            let why = "==> debug: Too many arguments provided, expected 0";
            return Err(Stop::Failed(why.to_owned()));
        }
        if self.since.is_some() {
            // unsu text
            let why = "-since starts another program, which unsu does not have: use -duration";
            return Err(refused(why));
        }
        let mut targets = Vec::new();
        for name in &self.capture {
            let target = TARGETS.iter().find(|t| *t == name);
            let target = target.ok_or_else(|| refused(&format!("target not found: {name}")))?;
            if !targets.contains(target) {
                targets.push(*target);
            }
        }
        if targets.is_empty() {
            targets = TARGETS.to_vec();
        }
        // §6: 10 s and 5 s are taken, whatever the texts say.
        if self.duration < 10_000_000_000 {
            return Err(refused("duration must be longer than 10s"));
        }
        if self.interval < 5_000_000_000 {
            return Err(refused("interval must be longer than 10s"));
        }
        if self.duration < self.interval {
            return Err(refused(&format!(
                "duration ({}) must be longer than interval ({})",
                format_go_signed(self.duration),
                format_go_signed(self.interval)
            )));
        }
        let output = self.output()?;
        if fs::symlink_metadata(&output).is_ok() {
            let output = output.display();
            return Err(refused(&format!(
                "output directory already exists: {output}"
            )));
        }
        Ok(Plan {
            targets,
            duration: Duration::from_nanos(self.duration.unsigned_abs()),
            interval: Duration::from_nanos(self.interval.unsigned_abs()),
            output,
            version: String::new(),
        })
    }

    fn output(&self) -> Result<PathBuf, Stop> {
        let given = if self.output.is_empty() {
            let now = rfc3339().replace(':', "-");
            PathBuf::from(format!("consul-debug-{}Z", now.get(..19).unwrap_or(&now)))
        } else {
            PathBuf::from(&self.output)
        };
        let Some(name) = given.file_name() else {
            // unsu text
            return Err(refused("-output must end with a name"));
        };
        let mut name = name.to_owned();
        if self.archive && !name.as_encoded_bytes().ends_with(b".tar.gz") {
            name.push(".tar.gz");
        }
        Ok(given.with_file_name(name))
    }
}

/// The time as `2026-12-31T10:33:01.616417892Z`.
fn rfc3339() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.unwrap_or_default();
    let secs = i64::try_from(now.as_secs()).unwrap_or_default();
    let time = GoTime::from_unix(secs, now.subsec_nanos());
    time.to_rfc3339().unwrap_or_default()
}

/// The time as Go prints it (`e2debug-1`).
fn now() -> String {
    rfc3339().replace('T', " ").replace('Z', " +0000 UTC")
}

impl Plan {
    fn has(&self, target: &str) -> bool {
        self.targets.contains(&target)
    }

    /// Writes all files. An error is why it ended before its time.
    async fn collect(
        &self,
        client: &Client,
        own: &Value,
        work: &Work,
        io: &mut Io<'_>,
    ) -> Result<(), String> {
        for (target, of) in [
            ("host", AgentPage::Host),
            ("agent", AgentPage::Own),
            ("members", AgentPage::Members),
        ] {
            if !self.has(target) {
                continue;
            }
            let file = format!("{target}.json");
            match page(client, of).await {
                Ok(mut value) => {
                    hide_all(&mut value, false);
                    work.json(&file, &value)?;
                }
                Err(why) => io.err(&missing(&file, &why)),
            }
        }
        let index = json!({
            "Version": 1,
            "AgentVersion": self.version,
            "Interval": format_go_signed(nanos(self.interval)),
            "Duration": format_go_signed(nanos(self.duration)),
            "Targets": self.targets,
        });
        work.json("index.json", &index)?;
        work.json("ports.json", &ports(client.host(), own).await)?;
        let peers = async {
            let query = Query::default();
            let found = client.raft_configuration(&query);
            let found = match timeout(ANSWER, found).await {
                Ok(found) => found.map_err(|e| e.to_string()),
                Err(_) => Err("no answer in time".to_owned()),
            };
            match found {
                // §6: a table, whatever the name says.
                Ok(found) => work.save("listpeers.json", peers_table(found).as_bytes()),
                Err(why) => {
                    return Ok(Some(missing("listpeers.json", &why)));
                }
            }
            .map(|()| None)
        };
        let warning = if self.has("metrics") || self.has("logs") {
            let start = Instant::now();
            let end = start + self.duration + MORE;
            let metrics = until(end, self.has("metrics"), metrics(client, work));
            let log = until(end, self.has("logs"), log(client, work));
            let said = async {
                say(io, &format!("==> Beginning capture interval {} (0)", now()));
                let mut at = Duration::ZERO;
                let mut round = 0_u64;
                while at <= self.duration {
                    sleep_until(start + at).await;
                    say(io, &format!("==> Capture successful {} ({round})", now()));
                    at += self.interval;
                    round += 1;
                }
                Ok(())
            };
            tokio::try_join!(peers, metrics, log, said)?.0
        } else {
            peers.await?
        };
        if let Some(warning) = warning {
            io.err(&warning);
        }
        Ok(())
    }
}

// unsu text
fn missing(file: &str, why: &str) -> String {
    format!("[WARN] {file} is missing: {why}")
}

fn nanos(time: Duration) -> i64 {
    i64::try_from(time.as_nanos()).unwrap_or(i64::MAX)
}

/// Reads a stream until `end`, if it is `wanted`. That the stream ends first is the error.
async fn until(
    end: Instant,
    wanted: bool,
    stream: impl Future<Output = Result<Infallible, String>>,
) -> Result<(), String> {
    if wanted && let Ok(Err(why)) = timeout_at(end, stream).await {
        return Err(why);
    }
    Ok(())
}

/// The next piece of `stream`, which has no end as long as its agent lives.
async fn piece(stream: &mut Monitor<'_>, what: &str) -> Result<Vec<u8>, String> {
    let piece = stream.next().await.map_err(|e| e.to_string())?;
    // unsu text
    piece.ok_or_else(|| format!("the agent ended the stream of its {what}"))
}

/// Writes the metrics, an object for each interval.
async fn metrics(client: &Client, work: &Work) -> Result<Infallible, String> {
    let mut file = work.create("metrics.json")?;
    let stream = client.agent_page(AgentPage::Metrics).await;
    let mut stream = stream.map_err(|e| e.to_string())?;
    let mut rest = Vec::new();
    loop {
        rest.extend(piece(&mut stream, "metrics").await?);
        if rest.len() > PAGE {
            // unsu text
            return Err("an interval of the metrics has more than 64 MiB".to_owned());
        }
        // Only an object that can be whole, or each piece would be read again and again.
        if !rest.trim_ascii_end().ends_with(b"}") {
            continue;
        }
        if weight(&rest) > VALUES {
            // unsu text
            return Err("an interval of the metrics has too many values".to_owned());
        }
        let mut values = serde_json::Deserializer::from_slice(&rest).into_iter::<Value>();
        let mut read = 0;
        while let Some(value) = values.next() {
            let mut value = match value {
                Ok(value) => value,
                Err(e) if e.is_eof() => break,
                // unsu text. Not the one of serde, which shows what it found.
                Err(_) => return Err("the metrics are not the JSON expected here".to_owned()),
            };
            hide_all(&mut value, false);
            work.append(&mut file, &indented(&value)?)?;
            read = values.byte_offset();
        }
        rest.drain(..read);
    }
}

/// Writes the log of the agent.
async fn log(client: &Client, work: &Work) -> Result<Infallible, String> {
    let mut file = work.create("consul.log")?;
    let stream = client.agent_monitor("TRACE", false).await;
    let mut stream = stream.map_err(|e| e.to_string())?;
    let mut lines = Lines::default();
    loop {
        let piece = piece(&mut stream, "log").await?;
        work.append(&mut file, lines.shown(&piece).as_bytes())?;
        if lines.rest.len() > LINE {
            // unsu text
            return Err("the log is not one of lines".to_owned());
        }
    }
}

/// The log as it comes, in pieces that can end anywhere.
#[derive(Default)]
struct Lines {
    /// The begin of a line.
    rest: Vec<u8>,
    /// What follows can belong to a secret, until the next record.
    hides: bool,
}

impl Lines {
    /// The lines that are whole with `piece`, without their secrets.
    fn shown(&mut self, piece: &[u8]) -> String {
        self.rest.extend_from_slice(piece);
        let whole = self.rest.iter().rposition(|b| *b == b'\n');
        let whole: Vec<u8> = self.rest.drain(..whole.map_or(0, |at| at + 1)).collect();
        let mut text = String::new();
        for line in String::from_utf8_lossy(&whole).lines() {
            self.hides &= !is_record(line);
            if self.hides {
                text.push_str(HIDDEN);
            } else {
                let shown = without_secrets(line);
                self.hides = shown != line || ends_in_a_name(line);
                text.push_str(&shown);
            }
            text.push('\n');
        }
        text
    }
}

/// Whether a record of the log begins with `line`, and not only one more line of its text: with the time and
/// the level, or as the JSON of `log_json`.
fn is_record(line: &str) -> bool {
    if line.starts_with('{') {
        let json = serde_json::from_str::<Value>(line);
        return json.is_ok_and(|json| json.get("@timestamp").is_some());
    }
    let mut words = line.split_whitespace();
    let time = words.next().unwrap_or_default();
    // All times begin alike, whatever their fraction and zone: `2026-12-31T10:33:01`.
    let form = "0000-00-00T00:00:00".chars();
    let digits = time
        .chars()
        .map(|c| if c.is_ascii_digit() { '0' } else { c });
    let level = words.next().unwrap_or_default();
    digits.take(19).eq(form)
        && ["TRACE", "DEBUG", "INFO", "WARN", "ERROR"].contains(&level.trim_matches(['[', ']']))
}

/// Whether `c` can stand in a name.
fn in_name(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '-' | '_')
}

/// Whether `word` is the name of a secret, of a flag too.
fn names_a_secret(word: &str) -> bool {
    is_secret(word) || word.trim_matches('-').eq_ignore_ascii_case("encrypt")
}

/// Whether `line` ends in the name of a secret, whose value can be on the next one.
fn ends_in_a_name(line: &str) -> bool {
    let line = line.trim_end_matches(|c: char| !c.is_alphanumeric());
    let name = line.rsplit(|c| !in_name(c));
    name.take(1).any(names_a_secret)
}

/// A line of the log, up to the first thing in it that can be a secret: an agent of Consul logs
/// `token=<the token>` (§6). Nobody can tell what stands between a name and its value, or where that ends.
// ruling: M13-Q4, as M13-Q11c
fn without_secrets(line: &str) -> String {
    if has_key(line) {
        return HIDDEN.to_owned();
    }
    // Where the secret begins, and what is there before it.
    let mut cut = None;
    let mut at = 0;
    for piece in line.split_inclusive(|c| !in_name(c)) {
        let word = piece.trim_end_matches(|c| !in_name(c));
        if names_a_secret(word) {
            let end = at + word.len();
            let is_mark = piece.ends_with(['=', ':']);
            cut = Some(if is_mark { (end + 1, "") } else { (end, " ") });
            break;
        }
        at += piece.len();
    }
    // A URL with an `@` may have blanks before it.
    let url = line
        .find("://")
        .filter(|at| line.get(*at..).is_some_and(|rest| rest.contains('@')));
    let mut from = 0;
    let in_word = line.split(char::is_whitespace).find_map(|word| {
        let begin = from;
        from += word.len()
            + line
                .get(from + word.len()..)?
                .chars()
                .next()
                .map_or(0, char::len_utf8);
        // And the query of a URL.
        let scheme = word.find("://");
        let query = scheme.and_then(|at| Some(at + word.get(at..)?.find('?')?));
        [password(word), query]
            .into_iter()
            .flatten()
            .min()
            .map(|at| begin + at)
    });
    let in_url = [url, in_word]
        .into_iter()
        .flatten()
        .min()
        .map(|at| (at + 1, ""));
    let cut = [cut, in_url].into_iter().flatten().min();
    let parts = cut.and_then(|(at, mark)| Some((line.get(..at)?, mark, line.get(at..)?)));
    match parts {
        Some((shown, mark, rest)) if rest.contains(char::is_alphanumeric) => {
            format!("{shown}{mark}{HIDDEN}")
        }
        _ => line.to_owned(),
    }
}

/// Where `word` has the `:` of `user:password@host`. Not that of `"x":"y","@timestamp"`.
fn password(word: &str) -> Option<usize> {
    let colon = word.find(':')?;
    let mut before = ' ';
    for c in word.get(colon..)?.chars() {
        if c == '@' && !matches!(before, '"' | '\'' | '{' | '[' | '(' | ',') {
            return Some(colon);
        }
        before = c;
    }
    None
}

/// Hides what [`hide`] does, all arguments of scripts, and in each other text what is hidden in the log:
/// this is made to be passed on.
// ruling: M13-Q11a
fn hide_all(value: &mut Value, secret: bool) {
    hide(value, secret);
    match value {
        Value::String(text) => *text = without_secrets(text),
        Value::Array(all) => all.iter_mut().for_each(|v| hide_all(v, secret)),
        Value::Object(all) => {
            for (name, value) in all {
                let plain = name.replace('_', "").to_lowercase();
                let is_args = matches!(&*plain, "args" | "scriptargs");
                hide_all(value, secret || is_args || names_a_secret(name));
            }
        }
        _ => {}
    }
}

/// The values in `json`, each as often as it is deep, which is a measure for the memory that they take and
/// for the text that they become. Wrong for what is no JSON.
fn weight(json: &[u8]) -> u64 {
    let (mut weight, mut depth, mut in_text, mut is_escaped) = (1, 1_u64, false, false);
    for byte in json {
        if in_text {
            in_text = is_escaped || *byte != b'"';
            is_escaped = !is_escaped && *byte == b'\\';
            continue;
        }
        match byte {
            b'"' => in_text = true,
            b'[' | b'{' => {
                depth = depth.saturating_add(1);
                weight += depth;
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            b',' => weight += depth,
            _ => {}
        }
    }
    weight
}

/// An answer of the agent.
async fn page(client: &Client, of: AgentPage) -> Result<Value, String> {
    let read = async {
        let mut stream = client.agent_page(of).await.map_err(|e| e.to_string())?;
        let mut body = Vec::new();
        while let Some(piece) = stream.next().await.map_err(|e| e.to_string())? {
            body.extend(piece);
            if body.len() > PAGE {
                // unsu text
                return Err("the answer has more than 64 MiB".to_owned());
            }
        }
        if weight(&body) > VALUES {
            // unsu text
            return Err("the answer has too many values".to_owned());
        }
        // unsu text. Not the one of serde, which shows what it found.
        serde_json::from_slice(&body).map_err(|_| "the answer is not JSON".to_owned())
    };
    // unsu text
    let late = |_| Err("no whole answer in 60 s".to_owned());
    timeout(ANSWER, read).await.unwrap_or_else(late)
}

/// Which TCP ports of the agent take a connection, at the `host` that it is asked at: the eight that
/// `agent/self` names. That these are the ones meant is concluded from their number in `e2debug-1`, and
/// the form of the texts is not recorded.
async fn ports(host: &str, own: &Value) -> Value {
    let (mut open, mut closed) = (Vec::new(), Vec::new());
    for name in [
        "DNSPort",
        "HTTPPort",
        "HTTPSPort",
        "GRPCPort",
        "GRPCTLSPort",
        "SerfPortLAN",
        "SerfPortWAN",
        "ServerPort",
    ] {
        let port = own.get("DebugConfig").and_then(|c| c.get(name));
        let Some(port) = port.and_then(Value::as_i64) else {
            continue;
        };
        let at = format!("{host}:{port}");
        // One that is switched off is -1.
        let taken = match u16::try_from(port) {
            Ok(port) if port > 0 => {
                let host = host.trim_matches(['[', ']']);
                let dialed = timeout(Duration::from_secs(1), TcpStream::connect((host, port)));
                matches!(dialed.await, Ok(Ok(_)))
            }
            _ => false,
        };
        if taken { &mut open } else { &mut closed }.push(at);
    }
    json!({ "Open": open, "Closed": closed })
}

fn indented(value: &Value) -> Result<Vec<u8>, String> {
    go_json(value, b"    ").map_err(|_| "the JSON cannot be written".to_owned()) // unsu text
}

/// The files, which only their owner can read.
struct Work {
    files: PathBuf,
    /// The directory beside the archive that holds `files` and goes at the end.
    beside: Option<PathBuf>,
    used: Cell<u64>,
    most: u64,
}

impl Work {
    fn new(output: &Path, archive: bool, most: u64) -> Result<Self, Stop> {
        let failed = |path: &Path, e: &io::Error| {
            let (path, why) = (path.display(), os_text(e));
            refused(&format!("cannot make the directory {path}: {why}")) // unsu text
        };
        if let Some(parent) = output.parent() {
            fs::create_dir_all(parent).map_err(|e| failed(parent, &e))?;
        }
        // Each of them fails if something is there.
        let make = |path: &Path| {
            let made = DirBuilder::new().mode(0o700).create(path);
            made.map_err(|e| failed(path, &e))
        };
        let mut work = Self {
            files: output.to_owned(),
            beside: None,
            used: Cell::new(0),
            most,
        };
        if archive {
            let mut beside = output.as_os_str().to_owned();
            beside.push(format!(".{}.part", std::process::id()));
            let beside = PathBuf::from(beside);
            make(&beside)?;
            work.files = beside.join("files");
            work.beside = Some(beside);
        }
        make(&work.files)?;
        Ok(work)
    }

    /// Takes the room for `bytes` more: that of the archive is kept too.
    fn take(&self, bytes: usize) -> Result<(), String> {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        let used = self.used.get().saturating_add(bytes);
        if used > self.most {
            let most = self.most >> 20;
            return Err(format!("the files would have more than {most} MiB")); // unsu text
        }
        let disk = statvfs(&self.files).map_err(|e| failed(&self.files, &e.into()))?;
        let free = disk.blocks_available().saturating_mul(disk.fragment_size());
        if free < bytes.saturating_add(used).saturating_add(SPARE) {
            return Err("the disk is nearly full".to_owned()); // unsu text
        }
        self.used.set(used);
        Ok(())
    }

    fn create(&self, name: &str) -> Result<File, String> {
        let path = self.files.join(name);
        private(&path).map_err(|e| failed(&path, &e))
    }

    fn append(&self, file: &mut File, bytes: &[u8]) -> Result<(), String> {
        self.take(bytes.len())?;
        file.write_all(bytes).map_err(|e| failed(&self.files, &e))
    }

    fn save(&self, name: &str, bytes: &[u8]) -> Result<(), String> {
        self.append(&mut self.create(name)?, bytes)
    }

    fn json(&self, name: &str, value: &Value) -> Result<(), String> {
        self.save(name, &indented(value)?)
    }

    /// Makes the archive, if there is to be one. If that fails the files stay.
    fn finish(mut self, output: &Path) -> Result<(), Stop> {
        let Some(beside) = self.beside.take() else {
            return Ok(());
        };
        let made = archive(&self.files, &beside.join("archive"), output);
        made.map_err(|e| {
            let (output, files) = (output.display(), self.files.display());
            // unsu text
            Stop::Failed(format!(
                "==> Error creating the archive {output}: {}\nThe files are in {files}",
                os_text(&e)
            ))
        })?;
        self.beside = Some(beside);
        Ok(())
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        if let Some(beside) = &self.beside {
            let _ = fs::remove_dir_all(beside);
        }
    }
}

// unsu text
fn failed(path: &Path, e: &io::Error) -> String {
    format!("cannot write {}: {}", path.display(), os_text(e))
}

/// A new file.
fn private(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true).mode(0o600).open(path)
}

/// Packs `files` as `part`, and gives it the name `output`, which nothing may have.
fn archive(files: &Path, part: &Path, output: &Path) -> io::Result<()> {
    // §6: in a directory named as the archive.
    let root = output.file_name().unwrap_or_default().as_encoded_bytes();
    let root = root.strip_suffix(b".tar.gz").filter(|r| !r.is_empty());
    let root = root.map_or(OsStr::new("debug"), os_str);
    let file = private(part)?;
    let mut tar = tar::Builder::new(GzEncoder::new(file, Compression::default()));
    tar.append_dir_all(root, files)?;
    tar.into_inner()?.finish()?.sync_all()?;
    // A rename would replace what has come there since.
    fs::hard_link(part, output)
}

fn os_str(bytes: &[u8]) -> &OsStr {
    std::os::unix::ffi::OsStrExt::from_bytes(bytes)
}

#[cfg(test)]
mod tests;
