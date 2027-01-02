//! The watches of an agent (WCH-001, `events.md` §3; rulings M14-Q4 to Q6 and Q12): whom a change is for, and how
//! many programs run at once. What is watched, and how, is in [`unsu_api::watch`].

use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_core::Env;
use serde_json::{Map, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{debug, error, warn};
use unsu_api::watch::{Asks, Seen, Watch, follow, take_state};
use unsu_checks::{Plan, Probe, Program, Runs, Start, Status, Tls};
use unsu_config::WatchInFile;
use unsu_structs::go::duration::parse_go_signed;

/// The most watches of an agent (unsu value).
const WATCHES: usize = 256;

/// The most programs at once, and the most requests of `http` handlers (unsu value). They are not the places of
/// checks: a handler of an hour holds up none.
const PLACES: usize = 16;

/// How long a program may run, and when the log first has it that one still does, and how often from then on
/// (ruling M14-Q4).
const LIMIT: Duration = Duration::from_hours(1);
const SLOW: Duration = Duration::from_mins(1);
const SLOW_AGAIN: Duration = Duration::from_mins(10);

/// How long a start may take: its file can be on a dead network drive (unsu value).
const START: Duration = Duration::from_secs(10);

/// How long the output is still read once a program has ended: what it left in the background can hold it (unsu
/// value).
const AFTER: Duration = Duration::from_secs(5);

/// From SIGTERM to SIGKILL, and the same when the agent stops, which has 1 s in all (rulings M14-Q4, M11-Q11).
const GRACE: Duration = Duration::from_secs(10);
const STOP_GRACE: Duration = Duration::from_millis(500);
const STOP: Duration = Duration::from_secs(1);

/// Who is told of a change. No `Debug`: arguments, headers and URLs can hold a secret.
#[derive(Clone, PartialEq)]
pub enum Handler {
    /// A program and its arguments; none runs nothing.
    Script(Vec<String>),
    /// A line for the shell.
    Shell(String),
    /// A request, without the body and the index.
    Http(Plan),
}

/// What is watched, and for whom.
pub type Watched = (Watch, Handler);

/// Reads the watches of the config files, and gives the warnings (ruling M14-Q6).
///
/// # Errors
/// The texts of `events.md` §3.5. None shows a value but that of a type and of a timeout.
pub fn check_watches(defs: Vec<WatchInFile>) -> Result<(Vec<Watched>, Vec<String>), String> {
    if defs.len() > WATCHES {
        // unsu text
        let n = defs.len();
        return Err(format!(
            "{n} watches are defined, and {WATCHES} is the most"
        ));
    }
    let (mut all, mut warnings) = (Vec::new(), Vec::new());
    for WatchInFile { place, params } in defs {
        let (def, more) =
            parse(params).map_err(|why| format!("Failed to parse watch ({place}): {why}"))?;
        all.push(def);
        warnings.extend(more.into_iter().map(|why| format!("{place}: {why}")));
    }
    Ok((all, warnings))
}

type Object = Map<String, Value>;

fn parse(mut params: Object) -> Result<(Watched, Vec<String>), String> {
    let kind = params.get("type").and_then(Value::as_str);
    if let Some(kind @ ("connect_roots" | "connect_leaf")) = kind {
        return Err(format!("Watch type {kind} is not allowed in agent config"));
    }
    let mut take = |name| one(params.remove(name).unwrap_or_default());
    let [args, line, how, http] =
        ["args", "handler", "handler_type", "http_handler_config"].map(&mut take);
    let how = text("handler_type", how)?;
    let (watch, mut warnings) = Watch::parse(params)?;
    let is_http = how == "http";
    let unused = match (is_http, args.is_null() && line.is_null(), http.is_null()) {
        (true, false, _) => Some("args and handler are not used, as its handler_type is http"),
        (false, _, false) => Some("http_handler_config is not used without the handler_type http"),
        _ => None,
    };
    // unsu texts
    warnings.extend(unused.map(str::to_owned));
    let handler = if is_http {
        Handler::Http(request(http, &mut warnings)?)
    } else if !["", "script"].contains(&&*how) {
        return Err(format!("Handler type '{how}' not recognized"));
    } else {
        match (args, line) {
            (Value::Null, Value::Null) => return Err("Must define a watch handler".to_owned()),
            (args, Value::Null) => {
                let args = list(args)
                    .ok_or("Expecting args to be a string or a list of strings".to_owned())?;
                if args.is_empty() {
                    warnings.push("its args are empty, so nothing runs".to_owned());
                }
                Handler::Script(args)
            }
            (Value::Null, line) => {
                warnings.push(
                    "The 'handler' field in watches has been deprecated and replaced with the 'args' field"
                        .to_owned(),
                );
                Handler::Shell(text("handler", line)?)
            }
            _ => return Err("Only one watch handler allowed".to_owned()),
        }
    };
    Ok(((watch, handler), warnings))
}

/// What is in a list of one: HCL has a block so, and Consul takes it for a text too.
fn one(value: Value) -> Value {
    match value {
        Value::Array(mut list) if list.len() == 1 => list.pop().unwrap_or_default(),
        value => value,
    }
}

fn text(name: &str, value: Value) -> Result<String, String> {
    match value {
        Value::Null => Ok(String::new()),
        Value::String(text) => Ok(text),
        _ => Err(format!("Expecting {name} to be a string")),
    }
}

/// A list of texts, or one text.
fn list(value: Value) -> Option<Vec<String>> {
    let all = match value {
        Value::Array(list) => list,
        one => vec![one],
    };
    all.into_iter()
        .map(|v| match v {
            Value::String(text) => Some(text),
            _ => None,
        })
        .collect()
}

/// The request of `http_handler_config`.
fn request(config: Value, warnings: &mut Vec<String>) -> Result<Plan, String> {
    let wrong = |why: String| format!("Failed to parse 'http_handler_config': {why}");
    let mut config = match config {
        Value::Null => {
            return Err("Handler type 'http' requires 'http_handler_config' to be set".to_owned());
        }
        Value::Object(config) => config,
        // unsu text
        _ => return Err(wrong("it is no object".to_owned())),
    };
    let mut take = |name| one(config.remove(name).unwrap_or_default());
    let [url, method, limit] =
        ["path", "method", "timeout"].map(|name| text(name, take(name)).map_err(wrong));
    let (url, mut method, limit) = (url?, method?, limit?);
    if url.is_empty() {
        return Err(wrong("Requires 'path' to be set".to_owned()));
    }
    if method.is_empty() {
        "POST".clone_into(&mut method);
    }
    // 0 is 10 s in a plan, as recorded here.
    let limit = match &*limit {
        "" => 0,
        text => {
            parse_go_signed(text).map_err(|e| wrong(format!("Failed to parse timeout: {e}")))?
        }
    };
    let limit = Duration::from_nanos(u64::try_from(limit).unwrap_or(0)).min(LIMIT);
    let skip_verify = match take("tls_skip_verify") {
        Value::Null => false,
        Value::Bool(skip) => skip,
        // unsu text, as the next one
        _ => {
            return Err(wrong(
                "Expecting tls_skip_verify to be a boolean".to_owned(),
            ));
        }
    };
    let header = match take("header") {
        Value::Null => Object::new(),
        Value::Object(header) => header,
        _ => return Err(wrong("Expecting header to be an object".to_owned())),
    };
    // What each request has. shortcut: it also has the Accept of a check, which Consul does not send; if a target
    // minds, `Probe::Http` has to say so.
    let own = [
        ("User-Agent", vec!["Go-http-client/1.1".to_owned()]),
        ("Content-Type", vec!["application/json".to_owned()]),
    ];
    let mut all: Vec<_> = own.map(|(name, values)| (name.to_owned(), values)).into();
    for (name, values) in header {
        let values = values.is_array().then(|| list(values)).flatten();
        let values = values.ok_or_else(|| {
            wrong(format!(
                "Expecting the header {name:?} to be a list of strings"
            ))
        })?;
        all.push((name, values));
    }
    let scheme = url.split_once("://").map(|(scheme, _)| scheme);
    // unsu texts
    if !scheme.is_some_and(|s| ["http", "https"].iter().any(|h| s.eq_ignore_ascii_case(h))) {
        warnings.push("the path of its http_handler_config is no URL of http or https".to_owned());
    }
    if !config.is_empty() {
        let names: Vec<_> = config.keys().map(String::as_str).collect();
        warnings.push(format!(
            "its http_handler_config has keys that nobody knows: {names:?}"
        ));
    }
    let probe = Probe::Http {
        url,
        method,
        header: all,
        body: String::new(),
        redirects: true,
        tls: Tls {
            name: String::new(),
            skip_verify,
        },
    };
    Ok(Plan::new(probe, Duration::ZERO, limit, 0))
}

/// The watches of an agent, which run until [`Watches::stop`]. Clones share them.
#[derive(Clone)]
pub struct Watches(Arc<Inner>);

struct Inner {
    asks: Arc<dyn Asks>,
    runs: Arc<dyn Runs>,
    env: Env,
    programs: Arc<Semaphore>,
    requests: Arc<Semaphore>,
    stop: CancellationToken,
    running: Mutex<Running>,
}

#[derive(Default)]
struct Running {
    now: Vec<One>,
    /// The ends of those that a reload took away.
    going: Vec<CancellationToken>,
}

struct One {
    def: Arc<Watched>,
    /// A reload takes it away, or the agent stops.
    gone: CancellationToken,
    /// It has ended, and its program too.
    ended: CancellationToken,
}

impl Watches {
    /// Starts `defs`, which ask `asks`; `runs` sends the requests of `http` handlers.
    #[must_use]
    pub fn start(defs: Vec<Watched>, asks: Arc<dyn Asks>, runs: Arc<dyn Runs>, env: Env) -> Self {
        let places = || Arc::new(Semaphore::new(PLACES));
        let all = Self(Arc::new(Inner {
            asks,
            runs,
            env,
            programs: places(),
            requests: places(),
            stop: CancellationToken::new(),
            running: Mutex::default(),
        }));
        all.replace(defs);
        all
    }

    /// Has `defs` from now on. One that is there already goes on as it is, without a run (ruling M14-Q6). The
    /// others end with their programs, and only then the new ones begin; this waits for neither.
    pub fn replace(&self, defs: Vec<Watched>) {
        let mut running = (self.0.running.lock()).unwrap_or_else(PoisonError::into_inner);
        let Running { now, going } = &mut *running;
        let (mut old, mut new) = (std::mem::take(now), Vec::new());
        // One that was lost to a panic is there no more.
        old.retain(|one| !one.ended.is_cancelled());
        for def in defs {
            match old.iter().position(|one| *one.def == def) {
                Some(at) => now.push(old.swap_remove(at)),
                None => new.push(def),
            }
        }
        going.retain(|ended| !ended.is_cancelled());
        for one in old {
            one.gone.cancel();
            going.push(one.ended);
        }
        for def in new {
            let one = One {
                def: Arc::new(def),
                gone: self.0.stop.child_token(),
                ended: CancellationToken::new(),
            };
            let (def, gone, ended) = (
                Arc::clone(&one.def),
                one.gone.clone(),
                one.ended.clone().drop_guard(),
            );
            let run = Arc::clone(&self.0).run(def, gone, going.clone(), ended);
            tokio::spawn(run);
            now.push(one);
        }
    }

    /// Ends all of them, and their programs, within 1 s. None starts after it.
    pub async fn stop(&self) {
        self.0.stop.cancel();
        let all: Vec<_> = {
            let running = (self.0.running.lock()).unwrap_or_else(PoisonError::into_inner);
            let now = running.now.iter().map(|one| one.ended.clone());
            now.chain(running.going.iter().cloned()).collect()
        };
        let ended = async {
            for one in all {
                one.cancelled().await;
            }
        };
        if timeout(STOP, ended).await.is_err() {
            // unsu text
            warn!("not all handlers of watches have ended");
        }
    }
}

/// How a program came to its end.
enum End {
    Code(Option<i32>),
    Gone,
    Late,
}

impl Inner {
    async fn run(
        self: Arc<Self>,
        def: Arc<Watched>,
        gone: CancellationToken,
        before: Vec<CancellationToken>,
        _ended: DropGuard,
    ) {
        let waits = async {
            for one in before {
                one.cancelled().await;
            }
        };
        if gone.run_until_cancelled(waits).await.is_none() {
            return;
        }
        let (watch, handler) = &*def;
        let kind = watch.kind();
        let (states, changes) = watch::channel(None);
        let failed = |why: &str, again: Duration| {
            error!(r#type = kind, error = ?why, retry = ?again, "Watch errored");
        };
        let follow = follow(
            watch.clone(),
            Arc::clone(&self.asks),
            self.env.clone(),
            states.clone(),
            failed,
        );
        tokio::join!(
            gone.run_until_cancelled(follow),
            self.tell(kind, handler, states, changes, &gone)
        );
    }

    /// Hands each state to `handler`, one after the other; of those that come meanwhile the last.
    async fn tell(
        &self,
        kind: &str,
        handler: &Handler,
        states: watch::Sender<Option<Seen>>,
        mut changes: watch::Receiver<Option<Seen>>,
        gone: &CancellationToken,
    ) {
        let places = match handler {
            Handler::Http(_) => &self.requests,
            Handler::Script(_) | Handler::Shell(_) => &self.programs,
        };
        let next = async |changes: &mut watch::Receiver<Option<Seen>>| {
            changes.changed().await.ok()?;
            let mut place = pin!(Arc::clone(places).acquire_owned());
            if let Ok(place) = timeout(SLOW, &mut place).await {
                return place.ok();
            }
            // unsu text
            warn!(r#type = kind, "a watch handler waits for a place");
            place.await.ok()
        };
        while let Some(Some(place)) = gone.run_until_cancelled(next(&mut changes)).await {
            // Taken out, as it can be large and a handler can run for an hour.
            // The one of a change that came while this waited for its place.
            let Some(seen) = take_state(&states) else {
                continue;
            };
            match handler {
                Handler::Script(args) if args.is_empty() => {}
                Handler::Script(args) => self.start(kind, args.clone(), seen, place, gone).await,
                Handler::Shell(line) => {
                    let args = ["/bin/sh", "-c", line].map(str::to_owned).into();
                    self.start(kind, args, seen, place, gone).await;
                }
                Handler::Http(plan) => {
                    let sent = self.send(kind, plan.clone(), &seen);
                    gone.run_until_cancelled(sent).await;
                }
            }
        }
    }

    /// Runs a program until its end, or until it has to end.
    async fn start(
        &self,
        kind: &str,
        args: Vec<String>,
        seen: Seen,
        place: OwnedSemaphorePermit,
        gone: &CancellationToken,
    ) {
        // Never the arguments (ruling M14-Q12), and a text in place of a list can have them in its first word.
        let whole = args.first().cloned().unwrap_or_default();
        let program = whole.split_whitespace().next().unwrap_or_default();
        let failed =
            |why: &str| error!(r#type = kind, program, error = ?why, "Failed to run watch handler");
        let start = Start {
            args,
            env: vec![("CONSUL_INDEX".to_owned(), seen.index.to_string())],
            stdin: Some(seen.body),
        };
        // One that hangs keeps its place, as it has a thread; if it comes back later it is killed.
        let started = tokio::spawn(async move { (Program::start(start).await, place) });
        // unsu texts
        let (mut started, _place) = match timeout(START, started).await {
            Ok(Ok((Ok(program), place))) => (program, place),
            Ok(Ok((Err(why), _))) => {
                let is_plain = program == whole;
                return failed(if is_plain {
                    &why
                } else {
                    "it does not start; args is one text and not a list"
                });
            }
            Ok(Err(_)) => return failed("its start was lost"),
            Err(_) => return failed("its start took too long"),
        };
        let mut bytes = 0;
        let end = {
            let ran = started.run_out(AFTER, &mut bytes);
            let still_runs = async {
                let begun = Instant::now();
                let mut wait = SLOW;
                loop {
                    sleep(wait).await;
                    wait = SLOW_AGAIN;
                    let after = begun.elapsed().as_secs();
                    warn!(r#type = kind, program, after, "a watch handler still runs");
                }
            };
            // The output last: one that never pauses would hold up the timers.
            tokio::select! {
                biased;
                () = gone.cancelled() => End::Gone,
                () = sleep(LIMIT) => End::Late,
                () = still_runs => End::Late,
                code = ran => End::Code(code),
            }
        };
        // It has its code then, and what it has left in the background is let be.
        let end = match end {
            End::Gone | End::Late if started.has_ended() => End::Code(started.code().await),
            end => end,
        };
        if let End::Code(_) = end {
            started.leave();
        }
        debug!(r#type = kind, program, bytes, "watch handler output");
        match end {
            End::Code(Some(0)) => return,
            End::Code(Some(code)) => return failed(&format!("exit status {code}")),
            End::Code(None) => return failed("a signal ended it"),
            End::Gone => {}
            End::Late => failed("it ran for an hour, and is ended"),
        }
        let stops = async {
            self.stop.cancelled().await;
            sleep(STOP_GRACE).await;
        };
        // Dropped, the group is killed.
        tokio::select! {
            () = started.end(GRACE) => {}
            () = stops => {}
        }
    }

    /// Sends one request.
    async fn send(&self, kind: &str, mut plan: Plan, seen: &Seen) {
        if let Probe::Http { header, body, .. } = &mut plan.probe {
            *body = String::from_utf8_lossy(&seen.body).into_owned();
            header.push(("X-Consul-Index".to_owned(), vec![seen.index.to_string()]));
        }
        let state = self.runs.run(&plan).await;
        if state.status == Status::Passing {
            return;
        }
        // Neither the URL, which can be a secret as a whole, nor what the other side said (ruling M14-Q12).
        let said = &state.output;
        if said.starts_with("HTTP ") {
            let head = said
                .split_once(" Output: ")
                .map_or(&**said, |(head, _)| head);
            let status = head.rsplit_once(": ").map_or("", |(_, status)| status);
            error!(r#type = kind, ?status, "http watch handler failed");
        } else {
            let why = said.rsplit_once("\": ").map_or(&**said, |(_, why)| why);
            error!(r#type = kind, error = ?why, "Failed to invoke http watch handler");
        }
    }
}

#[cfg(test)]
mod tests;
