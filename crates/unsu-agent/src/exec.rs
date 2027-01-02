//! `consul exec` at an agent (EXEC-001, `events.md` §4; rulings M14-Q7 to Q9, Q11 and Q12): who may make it run
//! something, and what that may cost.
//!
//! What is run comes over the network. So nothing here quotes it: neither a log line nor an error has a command, a
//! script, or what was read in its place.

use std::collections::VecDeque;
use std::env::temp_dir;
use std::fs::{self, Permissions};
use std::future::Future;
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use kiyome_core::{Clock, Supervisor};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tempfile::TempPath;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use unsu_checks::{Program, Start};
use unsu_config::Config;
use unsu_rpc::Request;
use unsu_server::Rare;
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, IndexedDirEntries, IndexedSessions, KVSRequest, KeyRequest, SessionSpecificRequest,
};
use uuid::Uuid;

use crate::{Event, Upstream};

/// The most commands at once (unsu value, ruling M14-Q12).
const PLACES: usize = 4;

/// The sessions that have had their command (ruling M14-Q9).
const SESSIONS: usize = 256;

/// The bytes of a piece of output, and how long less than that waits for more (`events.md` §4.2).
const PIECE: usize = 4096;
const MORE: Duration = Duration::from_millis(500);

/// The most output of a command (unsu value).
const OUTPUT_MAX: usize = 1 << 20;

/// `Wait`: the least that counts, the most, and what counts in place of less (ruling M14-Q9).
const WAIT_MIN: Duration = Duration::from_millis(100);
const WAIT_MAX: Duration = Duration::from_mins(10);
const WAIT: Duration = Duration::from_secs(2);

/// How often a command looks for its session, how long it goes on without an answer, and how long in all (ruling
/// M14-Q8).
const LOOK: Duration = Duration::from_secs(10);
const LOST: Duration = Duration::from_mins(10);
const LIMIT: Duration = Duration::from_hours(24);

/// From one try of a write to the next, and how long all that is before a command may take.
const AGAIN: Duration = Duration::from_secs(1);
const BEFORE: Duration = Duration::from_secs(30);

/// How long to look for the one who asked.
const ASKER: Duration = Duration::from_secs(2);

/// How long a start may take, and from SIGTERM to SIGKILL; the same when the agent stops, which has 1 s in all.
const START: Duration = Duration::from_secs(10);
const GRACE: Duration = Duration::from_secs(10);
const STOP_GRACE: Duration = Duration::from_millis(500);
const STOP: Duration = Duration::from_secs(1);

/// The exit code of what did not start or has none (`events.md` §4.2).
const NO_CODE: i32 = 255;

type Reply<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

/// The keys of the cluster, as far as they are needed here.
trait Keys: Send + Sync {
    /// The value of `key` and the session that holds it.
    fn get<'a>(&'a self, key: &'a str, stale: bool) -> Reply<'a, Option<(Vec<u8>, String)>>;
    /// Writes `key` and holds it with `session`. Whether it does.
    fn lock<'a>(&'a self, key: &'a str, value: &'a [u8], session: &'a str) -> Reply<'a, bool>;
    /// The node that made `session`.
    fn asker<'a>(&'a self, session: &'a str) -> Reply<'a, Option<String>>;
}

struct Servers {
    upstream: Upstream,
    datacenter: String,
}

impl Servers {
    async fn ask<T: DeserializeOwned>(&self, request: Request) -> Result<T, String> {
        let local = SocketAddr::from(([127, 0, 0, 1], 0));
        let reply = self.upstream.call(request, local).await?;
        let permit = reply.permit().await;
        reply.decode(&permit)
    }
}

impl Keys for Servers {
    fn get<'a>(&'a self, key: &'a str, stale: bool) -> Reply<'a, Option<(Vec<u8>, String)>> {
        Box::pin(async move {
            let found: IndexedDirEntries = self
                .ask(Request::KvsGet(Box::new(KeyRequest {
                    datacenter: self.datacenter.clone(),
                    key: key.to_owned(),
                    allow_stale: stale,
                    require_consistent: !stale,
                    ..KeyRequest::default()
                })))
                .await?;
            let entry = found.entries.unwrap_or_default().into_iter().next();
            Ok(entry.map(|e| (e.value.unwrap_or_default().0, e.session)))
        })
    }

    fn lock<'a>(&'a self, key: &'a str, value: &'a [u8], session: &'a str) -> Reply<'a, bool> {
        let request = Request::KvsApply(Box::new(KVSRequest {
            datacenter: self.datacenter.clone(),
            op: "lock".into(),
            dir_ent: DirEntry {
                key: key.to_owned(),
                value: Some(Bytes(value.to_vec())),
                session: session.to_owned(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        }));
        Box::pin(self.ask(request))
    }

    fn asker<'a>(&'a self, session: &'a str) -> Reply<'a, Option<String>> {
        Box::pin(async move {
            let found: IndexedSessions = self
                .ask(Request::SessionGet(Box::new(SessionSpecificRequest {
                    datacenter: self.datacenter.clone(),
                    session_id: session.to_owned(),
                    allow_stale: true,
                    ..SessionSpecificRequest::default()
                })))
                .await?;
            let session = found.sessions.unwrap_or_default().into_iter().next();
            Ok(session.map(|s| s.node.clone()))
        })
    }
}

/// What runs the commands of `consul exec`. Clones share it.
#[derive(Clone)]
pub struct Exec(Arc<Inner>);

struct Inner {
    /// `disable_remote_exec`.
    off: bool,
    /// Events that are ignored, and those that cannot be read: everybody in the pool can send them.
    ignored: Rare,
    unread: Rare,
    /// And one event can be sent again and again: jobs that cannot be read, sessions that had their command,
    /// `ack`s that failed.
    broken: Rare,
    old: Rare,
    unacked: Rare,
    node: String,
    keys: Box<dyn Keys>,
    places: Arc<Semaphore>,
    /// The begin of the names of its scripts, with the ID of this node.
    files: String,
    clock: Arc<dyn Clock>,
    work: Supervisor,
}

impl Exec {
    /// Runs what the `events` ask for, if the config of the start allows it, for the agent with `id`.
    #[must_use]
    pub fn start(
        events: mpsc::Receiver<Arc<Event>>,
        upstream: Upstream,
        config: &Config,
        id: u128,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let keys = Servers {
            upstream,
            datacenter: config.datacenter.clone(),
        };
        let (off, node) = (config.disable_remote_exec, config.node_name.clone());
        Self::with(events, Box::new(keys), (off, node), id, clock)
    }

    fn with(
        mut events: mpsc::Receiver<Arc<Event>>,
        keys: Box<dyn Keys>,
        (off, node): (bool, String),
        id: u128,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let exec = Self(Arc::new(Inner {
            off,
            ignored: Rare::default(),
            unread: Rare::default(),
            broken: Rare::default(),
            old: Rare::default(),
            unacked: Rare::default(),
            node,
            keys,
            places: Arc::new(Semaphore::new(PLACES)),
            files: format!("unsu-exec-{}-", Uuid::from_u128(id)),
            clock,
            work: Supervisor::new("exec"),
        }));
        let inner = Arc::clone(&exec.0);
        drop(exec.0.work.spawn(|stop| async move {
            let all = async {
                let files = inner.files.clone();
                let _ = tokio::task::spawn_blocking(move || remove_left(&files)).await;
                let mut had = VecDeque::new();
                // One after the other, and the queue of the events has an end: so they cannot pile up.
                while let Some(event) = events.recv().await {
                    inner.take(&event, &mut had).await;
                }
            };
            stop.run_until_cancelled(all).await;
        }));
        exec
    }

    /// Ends all commands, within 1 s. None starts after it.
    pub async fn stop(&self) {
        if let Err(e) = self.0.work.shutdown(&*self.0.clock, STOP).await {
            warn!(error = %e, "not all commands of remote exec have ended"); // unsu text
        }
    }
}

/// Removes the scripts whose names begin with `files`: they are there if the agent was killed.
fn remove_left(files: &str) {
    for entry in fs::read_dir(temp_dir()).into_iter().flatten().flatten() {
        if (entry.file_name().to_str()).is_some_and(|name| name.starts_with(files)) {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// What a job runs (`events.md` §4.5). No `Debug`.
enum What {
    Args(Vec<String>),
    Script(Vec<u8>),
    Command(String),
}

struct Job {
    session: String,
    /// The keys of this node below the job.
    keys: String,
    what: What,
    wait: Duration,
}

/// Says the end of a command, on every way out.
struct Trace<'a> {
    session: &'a str,
    /// Its exit code, or why it has none.
    end: Result<i32, &'static str>,
}

impl Drop for Trace<'_> {
    fn drop(&mut self) {
        let session = self.session;
        match self.end {
            Ok(code) => info!(session, code, "remote exec ended"),
            Err(why) => info!(session, why, "remote exec ended"),
        }
    }
}

/// The servers say that the session is gone.
struct Gone;

/// How a command came to its end.
enum End {
    /// Its exit code is written.
    Code(i32),
    /// It has to end, and nobody is to be told.
    Ended(&'static str),
    Late,
}

/// The object in `text` with `null` for an empty one, without a word of it in the error.
fn object(text: &[u8]) -> Result<Map<String, Value>, &'static str> {
    match serde_json::from_slice(text) {
        Ok(Value::Object(object)) => Ok(object),
        Ok(Value::Null) => Ok(Map::new()),
        Ok(_) => Err("it is no JSON object"),
        Err(_) if text.is_empty() => Err("unexpected end of JSON input"),
        Err(_) => Err("it is no JSON"),
    }
}

/// `value` as a text; `null` leaves it empty, as in Go.
fn text(value: Value, wrong: &'static str) -> Result<String, &'static str> {
    match value {
        Value::Null => Ok(String::new()),
        Value::String(text) => Ok(text),
        _ => Err(wrong),
    }
}

/// The prefix and the session that an event names.
fn asked(payload: &[u8]) -> Result<(String, String), &'static str> {
    let (mut prefix, mut session) = (String::new(), String::new());
    for (name, value) in object(payload)? {
        if name.eq_ignore_ascii_case("Prefix") {
            prefix = text(value, "Prefix is no text")?;
        } else if name.eq_ignore_ascii_case("Session") {
            session = text(value, "Session is no text")?;
        }
    }
    Ok((prefix, session))
}

/// What the value of `job` asks for, and its `Wait` (`events.md` §4.5).
fn job(value: &[u8]) -> Result<(What, Duration), &'static str> {
    let (mut args, mut script, mut command) = (Vec::new(), Vec::new(), String::new());
    let mut wait = 0;
    for (name, value) in object(value)? {
        if name.eq_ignore_ascii_case("Command") {
            command = text(value, "Command is no text")?;
        } else if name.eq_ignore_ascii_case("Script") {
            let wrong = "Script is no base64";
            let read = unsu_structs::base64(text(value, wrong)?.as_bytes());
            script = read.map_err(|_| wrong)?;
        } else if name.eq_ignore_ascii_case("Args") {
            let wrong = "Args is no list of texts";
            args = match value {
                Value::Null => Vec::new(),
                Value::Array(all) => {
                    let all = all.into_iter().map(|arg| text(arg, wrong));
                    all.collect::<Result<_, _>>()?
                }
                _ => return Err(wrong),
            };
        } else if name.eq_ignore_ascii_case("Wait") && !value.is_null() {
            wait = value.as_i64().ok_or("Wait is no whole number")?;
        }
    }
    let wait = Duration::from_nanos(u64::try_from(wait).unwrap_or(0));
    let wait = if wait < WAIT_MIN {
        WAIT
    } else {
        wait.min(WAIT_MAX)
    };
    let what = if !args.is_empty() {
        What::Args(args)
    } else if !script.is_empty() {
        What::Script(script)
    } else {
        What::Command(command)
    };
    Ok((what, wait))
}

impl Inner {
    /// Does what `event` asks for, or not; `had` are the sessions that have had their command. This does not wait
    /// for a command.
    async fn take(self: &Arc<Self>, event: &Event, had: &mut VecDeque<String>) {
        let id = event.id.to_string();
        if self.off {
            if let Some(left_out) = self.ignored.due() {
                info!(
                    event_name = event.name,
                    event_id = id,
                    left_out,
                    "ignoring remote exec event, disabled."
                );
            }
            return;
        }
        debug!(id, "received remote exec event");
        let end = Instant::now() + BEFORE;
        let Ok(found) = timeout_at(end, self.find(event, had)).await else {
            return error!(id, "remote exec aborted, the servers do not answer"); // unsu text
        };
        let Some((job, size)) = found else { return };
        let session = &*job.session;
        // Its `ack` may be there, without an answer: so the session is in the log.
        let Ok(is_acked) = timeout_at(end, self.ack(&job)).await else {
            return error!(session, "remote exec aborted, the servers do not answer"); // unsu text
        };
        if !is_acked {
            return;
        }
        // The one who can be asked about it, if that is known: a foreign datacenter binds the session to a server.
        let asked_by = timeout(ASKER, self.keys.asker(session)).await;
        let asked_by = asked_by.ok().and_then(Result::ok).flatten();
        let kind = match &job.what {
            What::Args(_) => "args",
            What::Script(_) => "script",
            What::Command(_) => "command",
        };
        info!(
            session,
            event_id = id,
            asked_by = asked_by.as_deref().unwrap_or("unknown"),
            kind,
            size,
            "remote exec"
        );
        let place = Arc::clone(&self.places).try_acquire_owned();
        let inner = Arc::clone(self);
        if let Ok(place) = place {
            let run = |stop: CancellationToken| async move { inner.run(job, place, &stop).await };
            drop(self.work.spawn(run));
            return;
        }
        let mut trace = Trace {
            session: &job.session,
            end: Err("too many commands run already"),
        };
        // unsu text
        let why = format!("unsu: not run, as {PLACES} commands of exec run on this agent\n");
        let out = Out::new(self, &job);
        if let Ok(Ok(())) = timeout(BEFORE, out.refuse(why.as_bytes())).await {
            trace.end = Ok(NO_CODE);
        }
    }

    /// The job that `event` names, if its session had none yet, and how long its text is.
    async fn find(&self, event: &Event, had: &mut VecDeque<String>) -> Option<(Job, usize)> {
        let id = event.id.to_string();
        let (prefix, session) = asked(&event.payload)
            .map_err(|why| {
                if let Some(left_out) = self.unread.due() {
                    error!(id, left_out, error = ?why, "failed to decode remote exec event");
                }
            })
            .ok()?;
        // ruling: M14-Q9: at most once. Looked at before anything is read.
        if had.contains(&session) {
            self.had_it(&session);
            return None;
        }
        // Nothing is put in the place of one that is missing (`events.md` §4.5).
        let mut found = None;
        if !prefix.is_empty() && !session.is_empty() {
            let key = format!("{prefix}/{session}/job");
            for stale in [true, false] {
                if !stale {
                    debug!("trying consistent fetch of remote exec job spec");
                }
                match self.keys.get(&key, stale).await {
                    Ok(None) => {}
                    Ok(Some((value, _))) => {
                        found = Some(value);
                        break;
                    }
                    // A server that lags or has no leader: the other read may do.
                    Err(why) if stale => debug!(error = ?why, "failed to get remote exec job"),
                    Err(why) => {
                        error!(error = ?why, "failed to get remote exec job");
                        return None;
                    }
                }
            }
        }
        let Some(value) = found else {
            debug!("remote exec aborted, job spec missing");
            return None;
        };
        let (what, wait) = job(&value)
            .map_err(|why| {
                if let Some(left_out) = self.broken.due() {
                    error!(session, error = ?why, left_out, "failed to decode remote exec spec");
                }
            })
            .ok()?;
        let job = Job {
            keys: format!("{prefix}/{session}/{}", self.node),
            session,
            what,
            wait,
        };
        let session = &*job.session;
        // ruling: M14-Q9: after a restart the key says it.
        let ack = format!("{}/ack", job.keys);
        match self.keys.get(&ack, false).await {
            Ok(None) => {}
            Ok(Some(_)) => {
                self.had_it(session);
                return None;
            }
            Err(why) => {
                self.unacked(session, &why);
                return None;
            }
        }
        if had.len() == SESSIONS {
            had.pop_front();
        }
        had.push_back(job.session.clone());
        Some((job, value.len()))
    }

    fn had_it(&self, session: &str) {
        if let Some(left_out) = self.old.due() {
            // unsu text
            info!(
                session,
                left_out, "remote exec aborted, its session had its command"
            );
        }
    }

    fn unacked(&self, session: &str, why: &str) {
        if let Some(left_out) = self.unacked.due() {
            error!(session, error = ?why, left_out, "failed to ack remote exec job");
        }
    }

    /// Writes the `ack` of `job`. Whether it is there: a session that there is not gets none.
    async fn ack(&self, job: &Job) -> bool {
        let session = &*job.session;
        let is_acked = self.write(&format!("{}/ack", job.keys), b"", session).await;
        let why = match is_acked {
            Ok(true) => None,
            Ok(false) => Some("another session holds its key".to_owned()), // unsu text
            Err(Gone) => Some(format!("invalid session {session:?}")),
        };
        if let Some(why) = why {
            self.unacked(session, &why);
            return false;
        }
        true
    }

    /// Writes `key`, again and again until a server has an answer. Whether `session` holds it.
    async fn write(&self, key: &str, value: &[u8], session: &str) -> Result<bool, Gone> {
        loop {
            match self.keys.lock(key, value, session).await {
                Ok(held) => return Ok(held),
                // `events.md` §4.5
                Err(why) if why.contains("invalid session \"") => return Err(Gone),
                Err(why) => debug!(session, error = ?why, "failed to write for remote exec"),
            }
            sleep(AGAIN).await;
        }
    }

    /// Runs `job` until its end, or until it has to end.
    async fn run(&self, job: Job, place: OwnedSemaphorePermit, stop: &CancellationToken) {
        let session = &*job.session;
        let stops = "the agent stops";
        let mut trace = Trace {
            session,
            end: Err(stops),
        };
        let launched = stop.run_until_cancelled(self.launch(&job.what, place));
        let Some(started) = launched.await else {
            return;
        };
        let out = Out::new(self, &job);
        // The file goes after the program.
        let (_file, _place, mut program) = match started {
            Ok(started) => started,
            Err(why) => {
                debug!(session, "failed to start remote exec");
                trace.end = Err("it did not start");
                let why = format!("{why}\n");
                let told = timeout(BEFORE, out.refuse(why.as_bytes()));
                if let Some(Ok(Ok(()))) = stop.run_until_cancelled(told).await {
                    trace.end = Ok(NO_CODE);
                }
                return;
            }
        };
        let end = tokio::select! {
            biased;
            end = out.all_of(&mut program) => end.map_or_else(End::Ended, End::Code),
            end = out.look() => end,
            () = stop.cancelled() => End::Ended(stops),
        };
        trace.end = match end {
            End::Code(code) => {
                trace.end = Ok(code);
                return;
            }
            End::Ended(why) => Err(why),
            End::Late => Err("it ran for 24 hours"),
        };
        let stopped = async {
            stop.cancelled().await;
            sleep(STOP_GRACE).await;
        };
        // Dropped, the group is killed.
        tokio::select! {
            () = program.end(GRACE) => {}
            () = stopped => {}
        }
        if matches!(end, End::Late) {
            // unsu text
            let why = b"unsu: ended, as it ran for 24 hours\n";
            let told = timeout(BEFORE, out.refuse(why));
            let _ = stop.run_until_cancelled(told).await;
        }
    }

    /// Starts `what`. The file of a script is there as long as the command.
    async fn launch(&self, what: &What, place: OwnedSemaphorePermit) -> Result<Started, String> {
        let (mut args, script) = match what {
            What::Args(args) => (args.clone(), None),
            What::Command(line) => (["/bin/sh", "-c", line].map(str::to_owned).into(), None),
            What::Script(text) => (Vec::new(), Some(text.clone())),
        };
        let files = self.files.clone();
        // One that hangs keeps its place, as it has a thread; if it comes back later it is killed.
        let started = tokio::spawn(async move {
            let mut file = None;
            if let Some(text) = script {
                // The kernel runs nothing else; `events.md` §4.2, a script without `#!`.
                let is_program = text.starts_with(b"#!") || text.starts_with(b"\x7fELF");
                let stored = tokio::task::spawn_blocking(move || store(&files, &text)).await;
                let stored = stored.map_err(|_| "its start was lost".to_owned())?;
                let stored = stored.map_err(|e| format!("the script cannot be stored: {e}"))?;
                if !is_program {
                    args.push("/bin/sh".to_owned());
                }
                args.push(stored.to_str().ok_or("TMPDIR is no UTF-8 text")?.to_owned());
                file = Some(stored);
            }
            let program = Program::start(Start {
                args,
                ..Start::default()
            });
            Ok((file, place, program.await?))
        });
        // unsu texts
        match timeout(START, started).await {
            Ok(Ok(started)) => started,
            Ok(Err(_)) => Err("its start was lost".to_owned()),
            Err(_) => Err("its start took too long".to_owned()),
        }
    }
}

type Started = (Option<TempPath>, OwnedSemaphorePermit, Program);

/// Puts a script into a new file, which is closed: else it could not be run (ruling M14-Q11).
fn store(files: &str, text: &[u8]) -> io::Result<TempPath> {
    let mut file = tempfile::Builder::new()
        .prefix(files)
        .permissions(Permissions::from_mode(0o700))
        .tempfile()?;
    file.write_all(text)?;
    Ok(file.into_temp_path())
}

const GONE: &str = "its session is gone";
const HELD: &str = "another session holds one of its keys";

/// What a command writes into the keys.
struct Out<'a> {
    of: &'a Inner,
    job: &'a Job,
    /// The number of the next piece.
    next: AtomicU32,
    /// When a server had an answer last.
    heard: Mutex<Instant>,
}

impl<'a> Out<'a> {
    fn new(of: &'a Inner, job: &'a Job) -> Self {
        Self {
            of,
            job,
            next: AtomicU32::new(0),
            heard: Mutex::new(Instant::now()),
        }
    }

    fn heard(&self) -> MutexGuard<'_, Instant> {
        self.heard.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Writes the key `name`, or says why the command has to end.
    async fn put(&self, name: &str, value: &[u8]) -> Result<(), &'static str> {
        let Job { session, keys, .. } = self.job;
        let key = format!("{keys}/{name}");
        let is_held = self.of.write(&key, value, session).await;
        *self.heard() = Instant::now();
        // Else its output would be lost without a word.
        if is_held.map_err(|Gone| GONE)? {
            Ok(())
        } else {
            Err(HELD)
        }
    }

    /// Writes the next piece (`events.md` §4.2).
    async fn piece(&self, value: &[u8]) -> Result<(), &'static str> {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        self.put(&format!("out/{n:05x}"), value).await
    }

    async fn exit(&self, code: i32) -> Result<(), &'static str> {
        self.put("exit", code.to_string().as_bytes()).await
    }

    /// Says `why` there is no exit code.
    async fn refuse(&self, why: &[u8]) -> Result<(), &'static str> {
        self.piece(why).await?;
        self.exit(NO_CODE).await
    }

    /// Writes all that `program` says, and then its exit code.
    async fn all_of(&self, program: &mut Program) -> Result<i32, &'static str> {
        let wait = self.job.wait;
        let (mut part, mut held) = (Vec::new(), Vec::new());
        let (mut room, mut is_cut) = (OUTPUT_MAX, false);
        let (mut quiet, mut full) = (Instant::now() + wait, None);
        let mut goes_on = true;
        while goes_on {
            // The timer first: output that is dropped must not hold it up, as the other side waits.
            let is_due = tokio::select! {
                biased;
                () = sleep_until(full.unwrap_or(quiet)) => true,
                more = program.read(&mut part) => {
                    goes_on = more;
                    let kept = part.get(..room.min(part.len())).unwrap_or_default();
                    held.extend_from_slice(kept);
                    if part.len() > room && !is_cut {
                        is_cut = true;
                        // unsu text. The rest is read, as the program would wait for that, and dropped.
                        held.extend_from_slice(b"\nunsu: no more than 1 MiB of output is kept\n");
                    }
                    room -= kept.len();
                    false
                }
            };
            let mut rest = &*held;
            while let Some((first, _)) = rest.split_at_checked(PIECE)
                && let Some((piece, more)) = rest.split_at_checked(whole(first))
            {
                self.piece(piece).await?;
                (rest, full, quiet) = (more, None, Instant::now() + wait);
            }
            // After `MORE` what there is, and after silence an empty one, which keeps the other side waiting.
            if is_due {
                self.piece(rest).await?;
                (rest, full, quiet) = (&[], None, Instant::now() + wait);
            } else if !rest.is_empty() && full.is_none() {
                full = Some(Instant::now() + MORE);
            }
            held = rest.to_vec();
        }
        if !held.is_empty() {
            self.piece(&held).await?;
        }
        // It can run on after it closed its output, and silence would end it.
        let code = loop {
            tokio::select! {
                biased;
                code = program.code() => break code.unwrap_or(NO_CODE),
                () = sleep_until(quiet) => {
                    self.piece(b"").await?;
                    quiet = Instant::now() + wait;
                }
            }
        };
        self.exit(code).await?;
        Ok(code)
    }

    /// Looks for the session until the command has to end (ruling M14-Q8).
    async fn look(&self) -> End {
        let begun = Instant::now();
        let ack = format!("{}/ack", self.job.keys);
        loop {
            sleep(LOOK).await;
            if begun.elapsed() >= LIMIT {
                return End::Late;
            }
            match self.of.keys.get(&ack, false).await {
                Ok(Some((_, holder))) if holder == self.job.session => {
                    *self.heard() = Instant::now();
                }
                Ok(_) => return End::Ended(GONE),
                // No answer is no end: nobody has one during an election.
                Err(why) => {
                    debug!(session = self.job.session, error = ?why, "failed to look for remote exec");
                    if self.heard().elapsed() >= LOST {
                        return End::Ended("no server answers for 10 minutes");
                    }
                }
            }
        }
    }
}

/// How much of `text` ends with a whole character, if it is text: less than it by 3 at most.
fn whole(text: &[u8]) -> usize {
    let is_begin = |at: &usize| {
        let end = text.get(*at..).unwrap_or_default();
        str::from_utf8(end).is_err_and(|e| e.valid_up_to() == 0 && e.error_len().is_none())
    };
    let all = text.len();
    (all.saturating_sub(3)..all).find(is_begin).unwrap_or(all)
}

#[cfg(test)]
mod tests;
