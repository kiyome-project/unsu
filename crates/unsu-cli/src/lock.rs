//! `unsu lock` (cli.md §6.5; rulings M7-Q15 and Q31 to Q35).
//!
//! While the child runs nothing is written: a pipe that nobody reads would hold up the renewals, and
//! the signals after a loss.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::process::ExitStatus;
use std::time::Duration;

use clap::ArgAction;
use nix::sys::signal::Signal;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{Instant, interval, sleep, timeout};
use tokio_util::sync::CancellationToken;
use unsu_api::{Client, Held, LockError, LockFailure, LockOptions, Lost, acquire, os_text};
use unsu_structs::go::duration::parse_go_signed;
use unsu_structs::go::quote;

use crate::child::{Child, GRACE, Watched, argv};
use crate::command::Run;
use crate::flags::{go_bool, go_int};
use crate::global::{Connection, Env};
use crate::io::{Exit, Io, Stop};

#[derive(clap::Args)]
#[command(
    after_help = "Runs COMMAND while a lock below PREFIX is held, and gives the lock back at its end. \
                  `consul lock` with the same PREFIX and -n keeps to it too.\n\n\
                  COMMAND is joined by blanks and run by $SHELL, else /bin/sh. So write it as one \
                  quoted word: unsu lock jobs/backup 'tar -cf \"$FILE\" /srv && sync'. With \
                  -shell=false its words reach the program as they are.\n\n\
                  When the lock is lost, or cannot be renewed for 10 s, COMMAND and all that it \
                  started get SIGTERM, and SIGKILL 5 s later. So do they when unsu gets SIGINT, \
                  SIGTERM or SIGHUP; a second signal kills at once. Ctrl-Z has no effect. Never send \
                  SIGSTOP to unsu alone: COMMAND would go on without its lock.\n\n\
                  A COMMAND that asks for something at the terminal needs -pass-stdin; without it, it \
                  is ended.\n\n\
                  A COMMAND that fails is exit code 0 without -child-exit-code. -stale has no effect."
)]
#[expect(clippy::struct_excessive_bools, reason = "flags")]
pub(crate) struct Lock {
    #[command(flatten)]
    connection: Connection,
    /// How many may hold it at once: the same number for all that use PREFIX
    #[arg(long, value_name = "NUMBER", default_value = "1", value_parser = go_int, allow_hyphen_values = true)]
    n: i64,
    /// The name of the session, which everybody who may list sessions reads
    #[arg(long, value_name = "NAME", default_value = "")]
    name: String,
    /// The longest to wait for the lock, such as 30s; 0 waits for ever
    #[arg(long, value_name = "DURATION", value_parser = duration, allow_hyphen_values = true)]
    timeout: Option<i64>,
    /// The old name of -timeout
    #[arg(long, value_name = "DURATION", value_parser = duration, allow_hyphen_values = true)]
    r#try: Option<i64>,
    /// How often to try again, once a second, when the lock cannot be looked at while COMMAND runs
    #[arg(long, value_name = "NUMBER", default_value = "3", value_parser = go_int, allow_hyphen_values = true)]
    monitor_retry: i64,
    /// End with exit code 2 if COMMAND fails
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    child_exit_code: bool,
    /// Give standard input and the terminal to COMMAND, which reads nothing otherwise
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    pass_stdin: bool,
    /// Let a shell run COMMAND
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "true", value_parser = go_bool, action = ArgAction::Set)]
    shell: bool,
    /// Say what happens
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    verbose: bool,
    #[arg(value_name = "PREFIX COMMAND")]
    arguments: Vec<OsString>,
}

/// cli.md §6.5.4: not the text that other commands have.
pub(crate) fn duration(value: &str) -> Result<i64, String> {
    parse_go_signed(value).map_err(|_| "parse error".to_owned())
}

// cli.md §6.5.4 and §6.5.6
const SHUTDOWN: &str = "Shutdown triggered during lock acquisition";
// unsu text
const ASKED: &str = "the command was ended: it asked for something at the terminal, which needs \
                     -pass-stdin";
const TIMED_OUT: &str = "Shutdown triggered or timeout during lock acquisition";

impl Run for Lock {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let failed = |why: &str| Stop::Failed(why.to_owned());
        let options = self.options()?;
        // Before anything is asked: a signal must not leave a session, nor a child without a guard.
        // unsu text
        let mut signals =
            Signals::new().map_err(|e| failed(&format!("cannot wait for signals: {e}")))?;
        let watched = tokio::select! {
            watched = Watched::start() => watched.map_err(|e| {
                let why = os_text(&e);
                failed(&format!("cannot start the guard of the child: {why}"))
            })?,
            _ = signals.end() => {
                io.err(SHUTDOWN);
                return Ok(Exit::Ok);
            }
        };
        let client = self.connection.client(env, io)?;

        let began = Instant::now();
        let limit = options.timeout.unwrap_or(Duration::MAX);
        tokio::select! {
            asked = timeout(limit, client.agent_self()) => {
                asked
                    .map_err(|_| failed(TIMED_OUT))?
                    .map_err(|e| failed(&format!("Error querying Consul agent: {e}")))?;
            }
            _ = signals.end() => {
                io.err(SHUTDOWN);
                return Ok(Exit::Ok);
            }
        }
        let options = LockOptions {
            timeout: options.timeout.map(|t| t.saturating_sub(began.elapsed())),
            ..options
        };
        // cli.md §6.5.1 and §6.5.2
        let prefix = options.prefix.trim_start_matches('/');
        self.say(
            io,
            &if options.limit == 1 {
                let below = prefix.trim_end_matches('/');
                let slash = if below.is_empty() { "" } else { "/" };
                format!("Setting up lock at path: {below}{slash}.lock")
            } else {
                format!(
                    "Setting up semaphore (limit {}) at prefix: {prefix}",
                    options.limit
                )
            },
        );
        self.say(io, "Attempting lock acquisition");
        let Some(mut held) = Box::pin(self.wait(&client, options, &mut signals, io)).await? else {
            return Ok(Exit::Ok);
        };
        let ran = self.run_child(&mut held, watched, &mut signals, env, io);
        let exit = ran.await;
        let given = held.release().await;
        // cli.md §6.5.5
        let is_clean = given.map_err(|e| failed(&format!("Lock release failed: {e}")))?;
        self.say_clean(io, is_clean);
        exit
    }
}

impl Lock {
    /// What the flags say, checked in the order of the golden files.
    fn options(&self) -> Result<LockOptions, Stop> {
        let failed = |why: &str| Stop::Failed(why.to_owned());
        let prefix = self.arguments.first().filter(|_| self.arguments.len() > 1);
        // cli.md §6.5
        let prefix =
            prefix.ok_or_else(|| failed("Key prefix and child command must be specified"))?;
        // unsu text
        let prefix = prefix
            .to_str()
            .ok_or_else(|| failed("the prefix is no UTF-8 text"))?;
        if self.n <= 0 {
            return Err(failed("Lock holder limit must be positive"));
        }
        // unsu text
        let limit = u32::try_from(self.n).map_err(|_| failed("-n is too large"))?;
        let monitor_retry = u64::try_from(self.monitor_retry)
            .map_err(|_| failed("Number for 'monitor-retry' must be >= 0"))?;
        let wait = self.timeout.or(self.r#try).unwrap_or(0);
        let wait = u64::try_from(wait).map_err(|_| failed("Timeout must be positive"))?;
        Ok(LockOptions {
            prefix: prefix.to_owned(),
            limit,
            name: Some(self.name.clone()),
            timeout: (wait > 0).then(|| Duration::from_nanos(wait)),
            monitor_retry: u32::try_from(monitor_retry).unwrap_or(u32::MAX),
            grace: GRACE,
            datacenter: self.connection.query().dc,
            unanswered: CancellationToken::new(),
        })
    }

    /// A line of `-verbose`. If nobody reads it the exit code says so at the end; the lock and the
    /// child go on (ruling M7-Q15).
    fn say(&self, io: &mut Io<'_>, line: &str) {
        if self.verbose {
            let _ = io.out(format!("{line}\n").as_bytes());
        }
    }

    // cli.md §6.5.3
    fn say_clean(&self, io: &mut Io<'_>, is_clean: bool) {
        self.say(
            io,
            if is_clean {
                "Cleanup succeeded"
            } else {
                "Cleanup aborted, lock in use"
            },
        );
    }

    /// Waits for the lock. `None` after a signal: then it is given back.
    async fn wait<'c>(
        &self,
        client: &'c Client,
        options: LockOptions,
        signals: &mut Signals,
        io: &mut Io<'_>,
    ) -> Result<Option<Held<'c>>, Stop> {
        let stop = CancellationToken::new();
        let unanswered = options.unanswered.clone();
        let taking = acquire(client, options, stop.clone());
        tokio::pin!(taking);
        let taken = tokio::select! {
            taken = async {
                tokio::select! {
                    taken = &mut taking => return taken,
                    () = unanswered.cancelled() => {}
                }
                // unsu text
                io.err("[WARN] no answer to a write for a minute: unsu lock tries again until -timeout");
                (&mut taking).await
            } => taken,
            _ = signals.end() => {
                stop.cancel();
                match taking.await {
                    // It had it in the same moment.
                    Ok(held) => held.release().await.and(Err(LockError {
                        failure: LockFailure::Stopped,
                        why: String::new(),
                        left: None,
                    })),
                    taken => taken,
                }
            }
        };
        let e = match taken {
            Ok(held) => return Ok(Some(held)),
            Err(e) => e,
        };
        // cli.md §6.5.2 and §6.5.4
        Err(Stop::Failed(match e.failure {
            LockFailure::Stopped if e.left.is_none() => {
                self.say_clean(io, true);
                io.err(SHUTDOWN);
                return Ok(None);
            }
            LockFailure::Stopped | LockFailure::TimedOut => e.to_string(),
            LockFailure::Options => format!("Lock setup failed: {e}"),
            LockFailure::Failed => format!("Lock acquisition failed: {e}"),
        }))
    }

    /// Runs the child as long as the lock is held.
    async fn run_child(
        &self,
        held: &mut Held<'_>,
        mut watched: Watched,
        signals: &mut Signals,
        env: Env<'_>,
        io: &mut Io<'_>,
    ) -> Result<Exit, Stop> {
        let before = Instant::now();
        self.say(io, "Starting handler");
        // Whoever reads the output may have held it up, while nobody looked after the lock.
        let look = if before.elapsed() > Duration::from_secs(1) {
            Duration::from_secs(3)
        } else {
            Duration::ZERO
        };
        if let Ok(lost) = timeout(look, held.lost()).await {
            // unsu text
            io.err(&format!(
                "The lock was lost before the command was started: {}",
                lost.why
            ));
            return Ok(Exit::Ok);
        }
        // cli.md §6.5.7
        let shell = env("SHELL").filter(|s| !s.is_empty());
        let shell = self
            .shell
            .then(|| shell.unwrap_or_else(|| "/bin/sh".into()));
        let words = self.arguments.get(1..).unwrap_or_default().to_vec();
        let Some(argv) = argv(words, shell) else {
            return Ok(self.not_started(io, "exec: no command"));
        };
        // Nobody would end the command if `unsu lock` is killed.
        if !watched.is_there() {
            // unsu text
            let why = "the guard of the child has ended, so the command was not started";
            return Err(Stop::Failed(why.to_owned()));
        }
        let mut child = match watched.run(&argv, self.pass_stdin) {
            Ok(child) => child,
            Err(e) => {
                let program = argv.first().cloned().unwrap_or_default();
                return Ok(self.not_started(io, &start_error(&program, &e)));
            }
        };
        let mut looks = interval(Duration::from_millis(500));
        let ending = loop {
            tokio::select! {
                biased;
                lost = held.lost() => break Some(Ending::Lost(lost)),
                signal = signals.next() => match signal {
                    // The terminal has stopped the child, if that is in its group.
                    Signal::SIGTSTP if self.pass_stdin => child.wake(),
                    Signal::SIGTSTP => {}
                    signal => break Some(Ending::Signal(signal)),
                },
                _ = child.wait() => break None,
                _ = looks.tick(), if !self.pass_stdin => if child.is_refused_the_terminal() {
                    break Some(Ending::Asked);
                },
            }
        };
        if let Some(ending) = ending {
            watched.ending(&mut child);
            self.end(ending, &mut child, watched, held, signals, io)
                .await?;
        } else {
            // Before anything is written, which can take long: the ID of the child is free now.
            watched.dismiss();
            self.say(io, "Child terminated, releasing lock");
        }
        let status = child.wait().await.map_err(cannot_end)?;
        if status.success() {
            return Ok(Exit::Ok);
        }
        io.err(&format!("Error running handler: {}", status_text(status)));
        Ok(self.child_failed())
    }

    /// Ends the child before somebody else can have the lock, and says so when it is done.
    async fn end(
        &self,
        ending: Ending,
        child: &mut Child,
        watched: Watched,
        held: &mut Held<'_>,
        signals: &mut Signals,
        io: &mut Io<'_>,
    ) -> Result<(), Stop> {
        let is_asked = matches!(ending, Ending::Asked);
        let (what, signal, mut lost) = match ending {
            Ending::Lost(lost) => ("Lock lost, killing child", Signal::SIGTERM, Some(lost)),
            Ending::Signal(signal) => ("Shutdown triggered, killing child", signal, None),
            Ending::Asked => (
                "Child asked at the terminal, killing it",
                Signal::SIGTERM,
                None,
            ),
        };
        let was_lost = lost.is_some();
        let given_up = held.give_up(what);
        let over = async {
            tokio::select! {
                () = async {
                    if lost.is_none() {
                        // It is renewed meanwhile: somebody may be left at the end.
                        tokio::select! {
                            () = given_up.deadline() => return,
                            now = held.lost() => lost = Some(now),
                        }
                    }
                    if let Some(lost) = &lost {
                        lost.deadline().await;
                    }
                } => {}
                // ruling: M7-Q33
                _ = signals.end() => {}
            }
        };
        // If this fails the guard is dropped, and does it.
        let mut ended = child.end(signal, over).await.map_err(cannot_end)?;
        if !ended.left.is_empty() && lost.is_none() {
            // The next one must not come in while somebody works.
            io.err(&(not_ended(&ended.left, false) + KEPT));
            let second = async {
                tokio::select! {
                    now = held.lost() => lost = Some(now),
                    _ = signals.end() => {}
                }
            };
            ended.left = until_gone(|| child.left(), second)
                .await
                .map_err(cannot_end)?;
        }
        let lost = lost.map(|lost| lost.why);
        if ended.left.is_empty() {
            watched.dismiss();
        }
        // cli.md §6.5.5
        self.say(io, what);
        self.say(io, &format!("Terminating child pid {}", child.pid));
        if ended.is_killed {
            self.say(io, "Child did not exit after grace period of 5s");
            self.say(io, &format!("Killing child pid {}", child.pid));
        } else {
            self.say(io, "Child terminated");
        }
        if !ended.left.is_empty() {
            return Err(Stop::Failed(not_ended(&ended.left, lost.is_some())));
        }
        if let Some(why) = lost.filter(|_| was_lost) {
            // unsu text (ruling M7-Q32: not only with -verbose)
            io.err(&format!(
                "The lock was lost, so the command was ended: {why}"
            ));
        }
        if is_asked {
            return Err(Stop::Failed(ASKED.to_owned()));
        }
        Ok(())
    }

    fn not_started(&self, io: &mut Io<'_>, why: &str) -> Exit {
        io.err(&format!("Error starting handler: {why}"));
        self.child_failed()
    }

    fn child_failed(&self) -> Exit {
        if self.child_exit_code {
            Exit::NoMatch
        } else {
            Exit::Ok
        }
    }
}

/// Why the child is ended.
enum Ending {
    Lost(Lost),
    Signal(Signal),
    /// The terminal has stopped it.
    Asked,
}

/// The signals that end the wait or the child, and SIGTSTP, so that Ctrl-Z does not stop the renewals.
/// The child gets the default back with its start.
pub(crate) struct Signals(Vec<(Signal, tokio::signal::unix::Signal)>);

impl Signals {
    fn new() -> io::Result<Self> {
        // If the caller ignores it, the kernel keeps no exit code of a child.
        let _ = signal(SignalKind::child())?;
        // `nohup` and a shell script with `&` ignore some.
        Self::of(
            &[],
            &[
                Signal::SIGINT,
                Signal::SIGTERM,
                Signal::SIGHUP,
                Signal::SIGTSTP,
            ],
        )
    }

    /// Hears `all` from now on, and those of `others` that the caller does not ignore.
    pub(crate) fn of(all: &[Signal], others: &[Signal]) -> io::Result<Self> {
        let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
        let ignored = status.lines().find_map(|l| l.strip_prefix("SigIgn:"));
        let ignored = ignored.and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok());
        let ignored = ignored.unwrap_or(0);
        let others = others.iter();
        let others = others.filter(|s| ignored >> (**s as i32 - 1) & 1 == 0);
        let heard = all
            .iter()
            .chain(others)
            .map(|s| Ok((*s, signal(SignalKind::from_raw(*s as i32))?)));
        heard.collect::<io::Result<_>>().map(Self)
    }

    /// The next one.
    pub(crate) async fn next(&mut self) -> Signal {
        std::future::poll_fn(|cx| {
            for (signal, heard) in &mut self.0 {
                if heard.poll_recv(cx).is_ready() {
                    return std::task::Poll::Ready(*signal);
                }
            }
            std::task::Poll::Pending
        })
        .await
    }

    /// The next one that is to end something.
    async fn end(&mut self) -> Signal {
        loop {
            match self.next().await {
                Signal::SIGTSTP => {}
                signal => return signal,
            }
        }
    }
}

// unsu text
#[expect(clippy::needless_pass_by_value, reason = "for `map_err`")]
fn cannot_end(e: io::Error) -> Stop {
    Stop::Failed(format!("Error running handler: {}", os_text(&e)))
}

/// Waits until nobody is `left`, or for `gives_up`. Who is left then.
async fn until_gone(
    mut left: impl FnMut() -> io::Result<Vec<i32>>,
    gives_up: impl Future<Output = ()>,
) -> io::Result<Vec<i32>> {
    tokio::pin!(gives_up);
    loop {
        let left = left()?;
        if left.is_empty() {
            return Ok(left);
        }
        tokio::select! {
            () = &mut gives_up => return Ok(left),
            () = sleep(Duration::from_millis(500)) => {}
        }
    }
}

// unsu text
const KEPT: &str = ". The lock is kept until they end; a second signal gives it up";

/// Who goes on.
fn not_ended(left: &[i32], is_lost: bool) -> String {
    let left: Vec<_> = left.iter().map(ToString::to_string).collect();
    let lost = if is_lost {
        "The lock was lost, but "
    } else {
        ""
    };
    // unsu text
    format!(
        "{lost}the command could not be ended: still running: {}",
        left.join(", ")
    )
}

/// Why `program` did not start (cli.md §6.5.7).
fn start_error(program: &OsString, e: &io::Error) -> String {
    let name = program.to_string_lossy();
    if e.kind() == io::ErrorKind::NotFound && !program.as_bytes().contains(&b'/') {
        return format!("exec: {}: executable file not found in $PATH", quote(&name));
    }
    format!("fork/exec {name}: {}", os_text(e))
}

/// How a child ended that failed (cli.md §6.5.7).
fn status_text(status: ExitStatus) -> String {
    let Some(signal) = status.signal() else {
        return format!("exit status {}", status.code().unwrap_or_default());
    };
    match Signal::try_from(signal) {
        Ok(Signal::SIGKILL) => "signal: killed".to_owned(),
        Ok(Signal::SIGTERM) => "signal: terminated".to_owned(),
        // unsu text for all others: only these two were recorded
        Ok(signal) => format!("signal: {signal}"),
        Err(_) => format!("signal: {signal}"),
    }
}

#[cfg(test)]
mod tests;
