//! `unsu watch` (`events.md` §3.6).

use std::ffi::OsString;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use clap::ArgAction;
use kiyome_core::Env as Chance;
use nix::sys::signal::Signal;
use serde_json::{Map, Value};
use tokio::io::AsyncWriteExt as _;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::watch::channel;
use tokio::time::sleep;
use unsu_api::watch::{Seen, What, follow, take_state};
use unsu_api::{check_key, os_text};

use crate::child::{GRACE, Watched, argv, shell};
use crate::command::Run;
use crate::flags::go_bool;
use crate::global::{Connection, Env};
use crate::io::{Exit, Io, Stop};
use crate::lock::{Signals, cannot_end, not_ended, start_error, status_text};

#[derive(clap::Args)]
#[command(
    after_help = "Without COMMAND it prints what is there now as JSON, and ends. With one it runs COMMAND now \
                  and after each change, until SIGINT, with the JSON on standard input and the index in \
                  CONSUL_INDEX. One run ends before the next begins, and what changed meanwhile comes as one \
                  state, the last. A COMMAND that fails ends unsu watch with exit code 1.\n\n\
                  COMMAND is joined by blanks and run by $SHELL, else /bin/sh: write it as one quoted word. \
                  Names and values that others chose are in the JSON: let COMMAND read them as data.\n\n\
                  If the agent cannot answer, or refuses the filter, unsu watch says so and asks again, after \
                  5 s and then every 20 s."
)]
pub(crate) struct Watch {
    #[command(flatten)]
    connection: Connection,
    /// What to watch: key, keyprefix, services, nodes, service, checks or event
    #[arg(long, value_name = "TYPE", default_value = "")]
    r#type: String,
    /// The key, for the type key
    #[arg(long, value_name = "KEY", default_value = "")]
    key: String,
    /// What the keys begin with, for keyprefix
    #[arg(long, value_name = "PREFIX", default_value = "")]
    prefix: String,
    /// The service, for service and checks
    #[arg(long, value_name = "NAME", default_value = "")]
    service: String,
    /// Only instances with this tag, for service; with more than one, those that have all
    #[arg(long, value_name = "TAG")]
    tag: Vec<String>,
    /// Whether only instances count whose checks all pass, for service: true or false
    #[arg(long, value_name = "BOOL", default_value = "")]
    passingonly: String,
    /// Only checks in this state, for checks: passing, warning, critical or any
    #[arg(long, value_name = "STATE", default_value = "")]
    state: String,
    /// Only events of this name, for event
    #[arg(long, value_name = "NAME", default_value = "")]
    name: String,
    /// An expression that the servers evaluate, for services, nodes, service and checks
    #[arg(long, value_name = "FILTER", default_value = "")]
    filter: String,
    /// Let a shell run COMMAND
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "true", value_parser = go_bool, action = ArgAction::Set)]
    shell: bool,
    #[arg(value_name = "COMMAND")]
    arguments: Vec<OsString>,
}

/// Why a question failed, for standard error.
type Errors = UnboundedReceiver<String>;

impl Run for Watch {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let failed = |why: String| Stop::Failed(why);
        let watch = self.watch()?;
        let client = self.connection.client(env, io)?;
        // unsu texts
        let mut signals = Signals::of(&[], &[Signal::SIGINT, Signal::SIGTERM, Signal::SIGHUP])
            .map_err(|e| failed(format!("cannot wait for signals: {e}")))?;
        let chance = Chance::system().map_err(|e| failed(format!("no random numbers: {e}")))?;
        tokio::select! {
            // As Consul does it: without an agent it ends, and does not ask again.
            leader = client.leader() => {
                leader.map_err(|e| failed(format!("Error querying Consul agent: {e}")))?;
            }
            _ = signals.end() => return Ok(Exit::Ok),
        }
        let (states, mut seen) = channel(None);
        let (tell, mut errors) = unbounded_channel();
        let (kind, clock) = (watch.kind(), Arc::clone(chance.clock()));
        // It ends with the runtime, and goes on while the command runs.
        tokio::spawn(follow(
            watch,
            Arc::new(client),
            chance,
            states.clone(),
            move |why, again| {
                let line = format!("{:.3} {}", clock.now(), errored(kind, why, again));
                // Nobody reads it only at the end.
                let _ = tell.send(line);
            },
        ));
        loop {
            tokio::select! {
                biased;
                _ = signals.end() => return Ok(Exit::Ok),
                Some(why) = errors.recv() => io.err(&why),
                changed = seen.changed() => {
                    // unsu text
                    changed.map_err(|_| failed("the watch has ended".to_owned()))?;
                    let Some(now) = take_state(&states) else {
                        continue;
                    };
                    if self.arguments.is_empty() {
                        io.out(&now.indented())?;
                        return Ok(Exit::Ok);
                    }
                    if let Some(exit) = self.handle(now, &mut signals, &mut errors, env, io).await? {
                        return Ok(exit);
                    }
                }
            }
        }
    }
}

/// The line for a question that failed, without its time (`fixtures/cli/agent/watch-bad-filter.stderr`): in
/// `why` only quotes are escaped.
fn errored(kind: &str, why: &str, again: Duration) -> String {
    let (why, again) = (why.replace('"', "\\\""), again.as_secs());
    format!("[ERROR] watch.watch: Watch errored: type={kind} error=\"{why}\" retry={again}s")
}

impl Watch {
    /// What the flags say, as a definition has it.
    fn watch(&self) -> Result<unsu_api::watch::Watch, Stop> {
        let failed = |why: String| Stop::Failed(why);
        // `agent_service` was not tried: no flag has the ID.
        if ["connect_roots", "connect_leaf", "agent_service"].contains(&&*self.r#type) {
            let kind = &self.r#type;
            return Err(failed(format!(
                "Type {kind} is not supported in the CLI tool"
            )));
        }
        let mut params = Map::new();
        for (name, value) in [
            ("type", &self.r#type),
            ("key", &self.key),
            ("prefix", &self.prefix),
            ("service", &self.service),
            ("state", &self.state),
            ("name", &self.name),
            ("filter", &self.filter),
        ] {
            if !value.is_empty() {
                params.insert(name.to_owned(), value.as_str().into());
            }
        }
        if !self.tag.is_empty() {
            params.insert("tag".to_owned(), self.tag.as_slice().into());
        }
        if !self.passingonly.is_empty() {
            let flag = go_bool(&self.passingonly);
            let flag =
                flag.map_err(|e| failed(format!("Failed to parse passingonly flag: {e}")))?;
            params.insert("passingonly".to_owned(), flag.into());
        }
        let query = self.connection.query();
        params.insert("stale".to_owned(), query.stale.into());
        params.insert(
            "datacenter".to_owned(),
            query.dc.map_or(Value::Null, Value::from),
        );
        // Its warnings are for an agent: here the answer shows the same at once (ruling M14-Q16).
        let (watch, _) = unsu_api::watch::Watch::parse(params).map_err(failed)?;
        if let What::Key(key) | What::KeyPrefix(key) = &watch.what {
            check_key(key).map_err(|e| failed(e.to_string()))?;
        }
        Ok(watch)
    }

    /// Runs the command once with `now`. The exit code, if it was the last time.
    async fn handle(
        &self,
        now: Seen,
        signals: &mut Signals,
        errors: &mut Errors,
        env: Env<'_>,
        io: &mut Io<'_>,
    ) -> Result<Option<Exit>, Stop> {
        let not_started = |why: &str| Err(Stop::Failed(format!("Error starting handler: {why}")));
        let shell = self.shell.then(|| shell(env));
        let Some(argv) = argv(self.arguments.clone(), shell) else {
            return not_started("exec: no command");
        };
        // One for each run: it kills its group at the end, and the number of that may be another's then.
        let mut watched = match Watched::start().await {
            Ok(watched) => watched,
            // unsu text
            Err(e) => return not_started(&format!("its guard: {}", os_text(&e))),
        };
        let index = now.index.to_string();
        let started = watched.start_with(&argv, Some(Stdio::piped()), ("CONSUL_INDEX", &index));
        let mut child = match started {
            Ok(child) => child,
            Err(e) => {
                let program = argv.first().cloned().unwrap_or_default();
                return not_started(&start_error(&program, &e));
            }
        };
        let input = child.input();
        let feed = async {
            if let Some(mut input) = input {
                // It may end, or close this, before it has read all.
                let _ = input.write_all(&now.body).await;
            }
        };
        tokio::pin!(feed);
        let mut is_fed = false;
        let signal = loop {
            tokio::select! {
                biased;
                signal = signals.end() => break Some(signal),
                _ = child.wait() => break None,
                () = &mut feed, if !is_fed => is_fed = true,
                Some(why) = errors.recv() => io.err(&why),
            }
        };
        if let Some(signal) = signal {
            watched.ending(&mut child);
            let over = async {
                tokio::select! {
                    () = sleep(GRACE) => {}
                    _ = signals.end() => {}
                }
            };
            // If this fails the guard is dropped, and does it.
            let ended = child.end(signal, over).await.map_err(cannot_end)?;
            if !ended.left.is_empty() {
                return Err(Stop::Failed(not_ended(&ended.left, false)));
            }
            watched.dismiss();
            return Ok(Some(Exit::Ok));
        }
        // Before anything is written, which can take long: the ID of the child is free now.
        watched.dismiss();
        let status = child.wait().await.map_err(cannot_end)?;
        if status.success() {
            return Ok(None);
        }
        let why = status_text(status);
        Err(Stop::Failed(format!("Error executing handler: {why}")))
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::time::Duration;

    use super::errored;
    use crate::command::tests::{golden, talk, unsu};
    use crate::io::Exit;

    fn recorded(case: &str, what: &str) -> String {
        golden(&format!("../agent/{case}.{what}"))
    }

    /// The arguments of a recorded case.
    fn args(case: &str) -> Vec<String> {
        let line = recorded(case, "cmd").replace("\\ ", "\u{a0}");
        let words = line.split([' ', '\n']).filter(|w| !w.is_empty());
        words.skip(1).map(|w| w.replace('\u{a0}', " ")).collect()
    }

    // req: WCH-001, CLI-001, CLI-003
    #[test]
    fn what_is_refused_asks_nobody() {
        for case in [
            "watch-none",
            "watch-bad-type",
            "watch-not-in-cli",
            "watch-key-none",
            "watch-keyprefix-none",
            "watch-service-none",
            "watch-service-passing-bad",
            "watch-checks-both",
            "watch-parameter-of-another",
        ] {
            let args = args(case);
            let args: Vec<_> = args.iter().map(String::as_str).collect();
            let err = recorded(case, "stderr");
            // Behind this one Consul has the whole help.
            let want = format!("{}\n", err.lines().next().expect("a reason"));
            assert_eq!(unsu(&args), (Exit::Error, String::new(), want), "{case}");
            assert_eq!(recorded(case, "code"), "1\n");
        }
        // unsu: the URL would mean another key (ruling M7-Q18).
        let (exit, _, err) = unsu(&["watch", "-type=key", "-key=a/../b"]);
        assert!(
            exit == Exit::Error && err.starts_with("Invalid key. "),
            "{err}"
        );
        let got = unsu(&["watch", "-type=nodes", "-http-addr=127.0.0.1:1"]);
        assert_eq!(
            got,
            (
                Exit::Error,
                String::new(),
                recorded("gone-watch-type", "stderr")
            )
        );
    }

    // req: WCH-001, CLI-001, CLI-003
    #[test]
    fn without_a_program_it_prints_once() {
        for (case, path) in [
            ("watch-key", "kv/w/a"),
            ("watch-key-missing", "kv/nokey"),
            ("watch-keyprefix", "kv/w/?recurse="),
            ("watch-keyprefix-missing", "kv/nokey?recurse="),
            ("watch-services", "catalog/services"),
            (
                "watch-services-filter",
                "catalog/services?filter=ServiceName%20%3D%3D%20web",
            ),
            ("watch-nodes", "catalog/nodes"),
            ("watch-service", "health/service/web"),
            ("watch-service-passing", "health/service/web?passing=1"),
            ("watch-service-tag", "health/service/web?tag=no"),
            ("watch-service-missing", "health/service/nosvc"),
            ("watch-checks", "health/state/any"),
            ("watch-checks-service", "health/checks/web"),
            ("watch-checks-state", "health/state/critical"),
            ("watch-event", "event/list?name=deploy"),
            ("watch-event-none", "event/list"),
            ("watch-event-unknown", "event/list?name=nope"),
        ] {
            // What the recorder has masked may be anything.
            let want = recorded(case, "stdout");
            let want = want.replace("<n>", "7").replace(['<', '>'], "");
            let json = want.trim();
            let answer = match case {
                "watch-key" => (200, format!("[{json}]")),
                _ if json == "null" => (404, String::new()),
                _ => (200, json.to_owned()),
            };
            let args = args(case);
            let args: Vec<_> = args.iter().map(OsStr::new).collect();
            let mut out = Vec::new();
            let leader = Some((200, "\"10.0.0.1:8300\"".to_owned()));
            let ran = talk(&args, b"", &mut out, vec![leader, Some(answer)]);
            assert_eq!((ran.exit, &*ran.err), (Exit::Ok, ""), "{case}");
            assert_eq!(String::from_utf8_lossy(&out), want, "{case}");
            let asked: Vec<_> = ran.requests.iter().map(|(line, _)| line.as_str()).collect();
            assert_eq!(asked, ["GET /v1/status/leader", &format!("GET /v1/{path}")]);
        }
    }

    // req: WCH-001, CLI-003
    #[test]
    fn a_failed_question_looks_as_recorded() {
        let why = r#"Unexpected response code: 500 (rpc error making call: Failed to create boolean expression evaluator: 1:9 (8): no match found, expected: "-", "0", "\"", "`", [ \t\r\n], [1-9] or [a-zA-Z])"#;
        let line = errored("nodes", why, Duration::from_secs(5));
        let want = recorded("watch-bad-filter", "stderr");
        assert_eq!(format!("<time> {line}\n"), want);
    }

    // req: WCH-001, CLI-004: what `consul watch` says on the command line goes into the question.
    #[test]
    fn every_flag_counts() {
        let all = [
            "watch",
            "-type=service",
            "-service=a",
            "-tag=t",
            "-tag",
            "u",
            "-passingonly=1",
            "-filter=Node == x",
            "-datacenter=dc2",
            "-stale",
        ];
        let args: Vec<_> = all.iter().map(OsStr::new).collect();
        let (mut out, say) = (Vec::new(), |text: &str| Some((200, text.to_owned())));
        let ran = talk(&args, b"", &mut out, vec![say("\"a:1\""), say("[]")]);
        assert_eq!((ran.exit, &*out), (Exit::Ok, &b"[]\n"[..]), "{}", ran.err);
        let want =
            "GET /v1/health/service/a?tag=t&tag=u&passing=1&filter=Node%20%3D%3D%20x&dc=dc2&stale=";
        assert_eq!(ran.requests[1].0, want);
    }
}
