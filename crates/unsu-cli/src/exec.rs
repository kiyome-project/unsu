//! `unsu exec` (`events.md` §4; rulings M14-Q1, Q10 and Q17).

use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, HashSet};
use std::ffi::OsString;
use std::hash::BuildHasher as _;
use std::io::Read as _;
use std::thread;
use std::time::Duration;

use clap::ArgAction;
use nix::sys::signal::Signal;
use serde::Serialize;
use serde_json::json;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use unsu_api::{Client, EventFilters, KvDelete, KvPut, NewSession, Query, check_key, go_escapes};
use unsu_structs::go::{Bytes, quote};

use crate::command::Run;
use crate::event::check_patterns;
use crate::flags::go_bool;
use crate::global::{Connection, Env};
use crate::io::{Exit, Io, Stop, printable};
use crate::lock::{Signals, duration};

#[derive(clap::Args)]
#[command(
    after_help = "Runs COMMAND on each node whose agent allows it, as the user of that agent, and prints what it \
                  says there. An agent of Consul or unsu allows it only with disable_remote_exec = false, and \
                  nobody says which ones do not.\n\n\
                  COMMAND is joined by blanks and run by /bin/sh: write it as one quoted word. With \
                  -shell=false its words reach the program as they are. With - a script is read from \
                  standard input, of 390 KB at most; without #! and an interpreter /bin/sh runs it.\n\n\
                  Everybody who may read the keys below -prefix can read COMMAND and its output while it \
                  runs: no place for a secret.\n\n\
                  The exit code is 2 if COMMAND failed on a node, or did not end there, and 0 if no node took \
                  part. At SIGINT agents of unsu end COMMAND; those of Consul let it run to its end. \
                  -stale has no effect."
)]
pub(crate) struct Exec {
    #[command(flatten)]
    connection: Connection,
    /// Only on the nodes in whose name this regular expression is found
    #[arg(long, value_name = "REGEXP", default_value = "")]
    node: String,
    /// Only on the nodes with a service in whose ID this regular expression is found
    #[arg(long, value_name = "REGEXP", default_value = "")]
    service: String,
    /// Only if one of the tags of this service has this regular expression too; needs -service
    #[arg(long, value_name = "REGEXP", default_value = "")]
    tag: String,
    /// Where the keys of this command are
    #[arg(long, value_name = "PREFIX", default_value = "_rexec")]
    prefix: String,
    /// Let a shell run COMMAND
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "true", value_parser = go_bool, action = ArgAction::Set)]
    shell: bool,
    /// Say what happens
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    verbose: bool,
    /// How long after the last news to end; twice that while a node has not ended
    #[arg(long, value_name = "DURATION", default_value = "2s", value_parser = duration, allow_hyphen_values = true)]
    wait: i64,
    /// How long the command has to reach the other servers, before the nodes read it
    #[arg(long, value_name = "DURATION", default_value = "200ms", value_parser = duration, allow_hyphen_values = true)]
    wait_repl: i64,
    #[arg(value_name = "COMMAND")]
    arguments: Vec<OsString>,
}

/// The most bytes of a value in the KV by default (`events.md` §4.3).
const JOB_MAX: usize = 512 << 10;

/// The least `-wait`: an agent of unsu takes less for none (ruling M14-Q9).
const WAIT_MIN: Duration = Duration::from_millis(100);

/// The session, and how often it is renewed (`events.md` §4.1).
const TTL: &str = "15s";
const RENEW: Duration = Duration::from_secs(5);

/// The `wait` of a read (`events.md` §4.1).
const POLL: Duration = Duration::from_secs(2);

/// How long to ask again when no answer comes, and the pause between (unsu values).
const LOST: Duration = Duration::from_secs(15);
const AGAIN: Duration = Duration::from_millis(500);

/// How much later than asked for an answer comes if all is well (unsu value).
const STALL: Duration = Duration::from_millis(500);

/// The most for one request that cleans up or reads a value, and for the one that makes the session.
const STEP: Duration = Duration::from_secs(10);

/// What `job` holds (`events.md` §4.1).
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Job {
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    args: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    script: Option<Bytes>,
    wait: i64,
}

fn failed(why: impl Into<String>) -> Stop {
    Stop::Failed(why.into())
}

impl Run for Exec {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let job = self.job(io)?;
        let client = self.connection.client(env, io)?;
        let agent = client.agent_self().await;
        let agent = agent.map_err(|e| failed(format!("Error querying Consul agent: {e}")))?;
        // What the flags can be wrong in is said above.
        let renews = {
            let (mut none, mut out, mut err) = (std::io::empty(), std::io::sink(), std::io::sink());
            let mut quiet = Io::new(&mut none, &mut out, &mut err);
            self.connection.client(env, &mut quiet)?
        };
        let dc = self.connection.query().dc;
        let own = agent.config;
        let foreign = dc.as_ref().filter(|dc| **dc != own.datacenter);
        let mut session = NewSession {
            behavior: Some("delete".to_owned()),
            name: "Remote Exec".to_owned(),
            ttl: TTL.to_owned(),
            node: Some(own.node_name.clone()),
            node_checks: Some(vec!["serfHealth".to_owned()]),
        };
        if let Some(dc) = foreign {
            self.say(io, "Remote exec in foreign datacenter, using Session TTL")?;
            // One of its servers, as the session needs a node there (`events.md` §4.3).
            let query = self.connection.query();
            let servers = client.catalog_service("consul", &query).await;
            let servers = servers.map_err(|e| {
                failed(format!(
                    "Failed to create session: Failed to find Consul server in remote datacenter: {e}"
                ))
            })?;
            let server = servers.into_iter().next().ok_or_else(|| {
                // unsu text
                failed(format!(
                    "Failed to create session: no server of {dc} is known"
                ))
            })?;
            let node = &server.node;
            self.say(io, &format!("Binding session to remote node {node}@{dc}"))?;
            session.name = format!("Remote Exec via {}@{}", own.node_name, own.datacenter);
            session.node = Some(server.node);
            session.node_checks = Some(Vec::new());
        }

        // Before the session is made: a signal from now on is heard below, when the ID is known. unsu text
        let mut signals = Signals::of(&[], &[Signal::SIGINT, Signal::SIGTERM, Signal::SIGHUP])
            .map_err(|e| failed(format!("cannot wait for signals: {e}")))?;
        let made = timeout(STEP, client.session_create(&session, dc.as_deref())).await;
        // unsu text
        let made = made.map_err(|_| failed("Failed to create session: no answer within 10s"))?;
        let id = made.map_err(|e| failed(format!("Failed to create session: {e}")))?;
        let (stop, gone) = (CancellationToken::new(), CancellationToken::new());
        renew(renews, id.clone(), dc.clone(), stop.clone(), gone.clone());
        let place = Place {
            client: &client,
            below: format!("{}/{id}", self.prefix),
            id,
            dc,
        };
        let exit = tokio::select! {
            biased;
            // As recorded: 1, and not a word.
            _ = signals.end() => Ok(Exit::Error),
            // unsu text
            () = gone.cancelled() => Err(failed(
                "the session of this command is gone, and its output with it; agents of unsu end the command",
            )),
            exit = self.attend(&place, job, io) => exit,
        };
        // On every way out, and no second signal cuts it short: nobody else would do it for 30 s.
        place.clean(io).await;
        stop.cancel();
        exit
    }
}

impl Exec {
    /// What the agents shall do, as JSON, after all that can be wrong here was looked at.
    fn job(&self, io: &mut Io<'_>) -> Result<Vec<u8>, Stop> {
        if self.arguments.is_empty() {
            return Err(failed("Must specify a command to execute"));
        }
        check_patterns(&self.node, &self.service, &self.tag)?;
        // unsu texts from here
        if u64::try_from(self.wait).map_or(Duration::ZERO, Duration::from_nanos) < WAIT_MIN {
            return Err(failed("-wait must be 100ms at least"));
        }
        if self.prefix.is_empty() || self.prefix.starts_with('/') {
            return Err(failed("-prefix must not be empty or begin with /"));
        }
        check_key(&self.prefix).map_err(|e| failed(e.to_string()))?;
        let mut job = Job {
            command: None,
            args: None,
            script: None,
            wait: self.wait,
        };
        if matches!(&*self.arguments, [one] if one == "-") {
            let mut script = Vec::new();
            let read = (&mut *io.stdin).take(JOB_MAX as u64 + 1);
            let read = { read }.read_to_end(&mut script);
            read.map_err(|e| failed(format!("Failed to read stdin: {e}")))?;
            job.script = Some(Bytes(script));
        } else {
            let words = self.arguments.iter().map(|word| word.to_str());
            let words: Option<Vec<_>> = words.map(|word| word.map(str::to_owned)).collect();
            let words = words.ok_or_else(|| failed("COMMAND is no UTF-8 text"))?;
            if self.shell {
                job.command = Some(words.join(" "));
            } else {
                job.args = Some(words);
            }
        }
        let text = serde_json::to_string(&job);
        let text = text.map_err(|e| failed(format!("the JSON cannot be written: {e}")))?;
        let text = go_escapes(text).into_bytes();
        // Said before a session is made.
        if text.len() > JOB_MAX {
            return Err(failed(format!(
                "Failed to create job file: the command is too large: {JOB_MAX} bytes are the most, a script in base64"
            )));
        }
        Ok(text)
    }

    /// A line of `-verbose`.
    fn say(&self, io: &mut Io<'_>, line: &str) -> Result<(), Stop> {
        if !self.verbose {
            return Ok(());
        }
        io.out(shown(format!("{line}\n").as_bytes(), io.is_terminal).as_slice())
    }

    /// Puts the job where the agents find it, calls them, and prints what they say.
    async fn attend(&self, at: &Place<'_>, job: Vec<u8>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let Place { client, id, dc, .. } = at;
        self.say(io, &format!("Created remote execution session: {id}"))?;
        let how = KvPut {
            acquire: Some(id.clone()),
            dc: dc.clone(),
            ..KvPut::default()
        };
        let put = client.kv_put(&format!("{}/job", at.below), job, how).await;
        let put = put.map_err(|e| failed(format!("Failed to create job file: {e}")))?;
        if !put {
            // unsu text
            return Err(failed(
                "Failed to create job file: its key is held by another session",
            ));
        }
        self.say(io, "Uploaded remote execution spec")?;
        let pause = u64::try_from(self.wait_repl).unwrap_or(0);
        sleep(Duration::from_nanos(pause)).await;
        let payload = json!({ "Prefix": self.prefix, "Session": id });
        let to = EventFilters {
            node: self.node.clone(),
            service: self.service.clone(),
            tag: self.tag.clone(),
            dc: dc.clone(),
        };
        let fired = client.event_fire("_rexec", payload.to_string().into_bytes(), to);
        // unsu text: none was recorded
        let fired = fired
            .await
            .map_err(|e| failed(format!("Failed to fire event: {e}")))?;
        self.say(io, &format!("Fired remote execution event: {fired}"))?;

        let begun = Instant::now();
        let mut seen = Nodes::default();
        self.follow(at, &mut seen, io).await?;
        io.out(seen.line().as_bytes())?;
        self.say(
            io,
            &format!("Completed in {:.2} seconds", begun.elapsed().as_secs_f64()),
        )?;
        if seen.acked.is_empty() && seen.ended.is_empty() {
            // ruling: M14-Q10. unsu text
            io.err(
                "no node took part: exec is off on agents by default (disable_remote_exec), or the filters match \
                 none",
            );
        }
        Ok(seen.exit())
    }

    /// Prints what the nodes say, until nobody has said anything for `-wait`.
    async fn follow(&self, at: &Place<'_>, seen: &mut Nodes, io: &mut Io<'_>) -> Result<(), Stop> {
        let wait = Duration::from_nanos(u64::try_from(self.wait).unwrap_or(0));
        let below = format!("{}/", at.below);
        let mut known = HashSet::new();
        let hasher = RandomState::new();
        let mut news = Instant::now();
        // Since when nobody has an answer, and why.
        let mut silent: Option<(Instant, String)> = None;
        let mut index = 0;
        loop {
            // `events.md` §4.6
            let wait = if seen.all_ended() { wait } else { 2 * wait };
            let (begun, end) = (Instant::now(), news + wait);
            // Only an answer says that there are no news. With the index 0 it comes at once, from a leader.
            let is_over = silent.is_none() && end <= begun;
            let (from, hold) = match index {
                0 => (0, Duration::ZERO),
                _ if is_over => (0, Duration::ZERO),
                _ if silent.is_some() => (index, POLL),
                _ => (index, POLL.min(end - begun)),
            };
            let query = Query {
                dc: at.dc.clone(),
                wait: Some((from, hold)),
                ..Query::default()
            };
            let lost = silent.as_ref().map_or(begun, |(since, _)| *since) + LOST;
            let asked = timeout_at(lost, at.client.kv_keys(&below, "", &query)).await;
            let keys = match asked {
                Ok(Ok(keys)) => keys,
                // An election is no end, and no silence of the nodes either.
                Ok(Err(e)) => {
                    silent.get_or_insert((begun, e.to_string()));
                    sleep(AGAIN).await;
                    continue;
                }
                Err(_) => {
                    let why = silent.map_or("no answer".to_owned(), |(_, why)| why);
                    // unsu text
                    return Err(failed(format!(
                        "Error reading the answers of the nodes: {why}"
                    )));
                }
            };
            // A server without a leader holds a request for some seconds: then the nodes could not write either.
            let is_late = begun.elapsed() > hold + hold / 16 + STALL;
            let Some((now, mut keys)) = keys else {
                // The job was there: the keys are gone. That is silence too, as the session can live on.
                // unsu text
                let why = "the keys of this command are gone".to_owned();
                silent.get_or_insert((begun, why));
                index = 0;
                sleep(AGAIN).await;
                continue;
            };
            // `http-api.md` §3.4: an index that goes back begins anew.
            index = if now < index { 0 } else { now.max(1) };
            let (mut is_new, mut is_read) = (false, true);
            // They are sorted by name, and the output of a node comes before its end.
            keys.sort_by_key(|key| key.ends_with("/exit"));
            for key in keys {
                let Some(name) = key.strip_prefix(&below) else {
                    continue;
                };
                // A hash of each is enough, and short.
                if name == "job" || !known.insert(hasher.hash_one(name)) {
                    continue;
                }
                // `/v1/txn` can write keys that no request can name.
                if let Err(e) = check_key(&key) {
                    io.err(&e.to_string());
                    continue;
                }
                if !self.take(at, &key, name, seen, io).await? {
                    known.remove(&hasher.hash_one(name));
                    // No leader has the value now.
                    let why = "no value of a key that is there".to_owned();
                    silent.get_or_insert((Instant::now(), why));
                    (index, is_read) = (0, false);
                    sleep(AGAIN).await;
                    break;
                }
                is_new = true;
            }
            if !is_read {
                continue;
            }
            if silent.take().is_some() || is_new || is_late {
                news = Instant::now();
            } else if is_over {
                return Ok(());
            }
        }
    }

    /// Takes the new key `name`, prints what it says; `false` if its value cannot be read now.
    async fn take(
        &self,
        at: &Place<'_>,
        key: &str,
        name: &str,
        seen: &mut Nodes,
        io: &mut Io<'_>,
    ) -> Result<bool, Stop> {
        let read = async || {
            let query = Query {
                dc: at.dc.clone(),
                ..Query::default()
            };
            let found = timeout(STEP, at.client.kv_get(key, &query)).await;
            let found = found.ok()?.ok()?;
            Some(found.map(|(_, e)| e.value.unwrap_or_default().0))
        };
        // The name of a node can have slashes (`events.md` §4.6).
        if let Some((node, _)) = name.split_once("/out/") {
            let Some(value) = read().await else {
                return Ok(false);
            };
            let value = value.unwrap_or_default();
            io.out(&shown(&lines(node, &value), io.is_terminal))?;
        } else if let Some(node) = name.strip_suffix("/ack") {
            seen.acked.insert(node.to_owned());
            self.say(io, &format!("==> {node}: acknowledged"))?;
        } else if let Some(node) = name.strip_suffix("/exit") {
            let Some(value) = read().await else {
                return Ok(false);
            };
            let text = String::from_utf8_lossy(&value.unwrap_or_default()).into_owned();
            match text.parse::<i64>() {
                Ok(code) => {
                    seen.ended.insert(node.to_owned());
                    seen.has_failed |= code != 0;
                    let line = format!("==> {node}: finished with exit code {code}\n");
                    io.out(&shown(line.as_bytes(), io.is_terminal))?;
                }
                Err(_) => io.err(&format!(
                    "Failed to parse exit code '{text}': strconv.ParseInt: parsing {}: invalid syntax",
                    quote(&text)
                )),
            }
        } else {
            io.err(&format!("Unknown key '{name}', ignoring."));
        }
        Ok(true)
    }
}

/// Where the keys of this command are, and its session.
struct Place<'a> {
    client: &'a Client,
    /// The prefix and the session.
    below: String,
    id: String,
    dc: Option<String>,
}

impl Place<'_> {
    /// Ends the session and removes its keys, and once more, as a write that was on its way can come between
    /// (`events.md` §4.1).
    async fn clean(&self, io: &mut Io<'_>) {
        let dc = self.dc.as_deref();
        let destroy = async || {
            let ended = timeout(STEP, self.client.session_destroy(&self.id, dc)).await;
            matches!(ended, Ok(Ok(())))
        };
        let first = destroy().await;
        let how = KvDelete {
            recurse: true,
            dc: self.dc.clone(),
            ..KvDelete::default()
        };
        let deleted = timeout(STEP, self.client.kv_delete(&self.below, how)).await;
        let is_gone = destroy().await || first;
        // unsu texts
        if !is_gone {
            io.err(&format!(
                "the session {} could not be ended: it ends by itself within 30 s",
                self.id
            ));
        } else if !matches!(deleted, Ok(Ok(true))) {
            io.err(&format!(
                "the keys below {} could not be removed",
                self.below
            ));
        }
    }
}

/// Renews the session until `stop`, and says if it is `gone`. On a thread of its own, as whoever reads the output
/// may hold this one up, a pager for hours.
fn renew(
    client: Client,
    id: String,
    dc: Option<String>,
    stop: CancellationToken,
    gone: CancellationToken,
) {
    let renews = async move {
        loop {
            sleep(RENEW).await;
            // The next one is soon: it has the same answer.
            if let Ok(Ok(None)) = timeout(RENEW, client.session_renew(&id, dc.as_deref())).await {
                return gone.cancel();
            }
        }
    };
    let run = move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        // Without one the session ends, and with it the command: there is nothing better to do.
        if let Ok(runtime) = runtime.enable_all().build() {
            runtime.block_on(stop.run_until_cancelled(renews));
        }
    };
    drop(thread::Builder::new().spawn(run));
}

/// What the nodes have said, by their names.
#[derive(Default)]
struct Nodes {
    acked: BTreeSet<String>,
    ended: BTreeSet<String>,
    /// A code was not 0.
    has_failed: bool,
}

impl Nodes {
    /// Whether all that began have ended: the end of another one does not count for them.
    fn all_ended(&self) -> bool {
        self.acked.is_subset(&self.ended)
    }

    fn line(&self) -> String {
        let (ended, acked) = (self.ended.len(), self.acked.len());
        format!("{ended} / {acked} node(s) completed / acknowledged\n")
    }

    fn exit(&self) -> Exit {
        if self.has_failed || !self.all_ended() {
            Exit::NoMatch
        } else {
            Exit::Ok
        }
    }
}

/// `value` with the node before each line, as recorded (`events.md` §4.6).
fn lines(node: &str, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    if value.is_empty() {
        return out;
    }
    for line in value.split(|b| *b == b'\n') {
        out.extend_from_slice(format!("    {node}:").as_bytes());
        if !line.is_empty() {
            out.push(b' ');
            out.extend_from_slice(line);
        }
        out.push(b'\n');
    }
    out
}

/// What a node says, for a terminal without what would steer it, else as it is (ruling M14-Q17).
fn shown(bytes: &[u8], is_terminal: bool) -> Vec<u8> {
    if is_terminal {
        printable(&String::from_utf8_lossy(bytes)).into_bytes()
    } else {
        bytes.to_vec()
    }
}

#[cfg(test)]
mod tests;
