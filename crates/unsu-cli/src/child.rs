//! The child of `unsu lock`, and who ends it (cli.md §6.5.7; rulings M7-Q33 to Q35).
//!
//! **If `unsu lock` is killed** (SIGKILL, the OOM killer) nobody renews the lock, but the child would
//! go on. So a second process, the [`Guard`], waits at a pipe. The kernel closes it with `unsu lock`,
//! however that ends, and then the guard ends the child and all that is in its group. The group is
//! that of the guard, so there is no moment in which it does not know whom to end.
//! `PR_SET_PDEATHSIG` would reach the child only, not what a shell started, and needs `unsafe`.

use std::ffi::OsString;
use std::io::{self, Read as _, Write as _};
use std::os::unix::process::CommandExt as _;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;
use std::{fs, process};

use nix::sys::signal::{Signal, kill};
use nix::unistd::{Pid, getpgrp, getpid};
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{sleep, timeout};

use crate::command::Run;
use crate::global::Env;
use crate::io::{Exit, Io, Stop};

/// From SIGTERM to SIGKILL. cli.md §6.5.5
pub(crate) const GRACE: Duration = Duration::from_secs(5);
/// Between two looks whether a group is empty.
const LOOK: Duration = Duration::from_millis(50);

/// What to run for `words` (cli.md §6.5.7): with a shell they are joined by blanks for it. `None` if
/// there is nothing to run.
pub(crate) fn argv(words: Vec<OsString>, shell: Option<OsString>) -> Option<Vec<OsString>> {
    let argv = match shell {
        Some(shell) => vec![shell, "-c".into(), words.join(" ".as_ref())],
        None => words,
    };
    argv.first().is_some_and(|w| !w.is_empty()).then_some(argv)
}

/// A child that runs, or ran.
pub(crate) struct Child {
    process: tokio::process::Child,
    /// Its ID.
    pub(crate) pid: Pid,
    /// The ID of its group, which is that of the guard. None if it is in the group of the terminal.
    group: Option<Pid>,
}

impl Child {
    /// Its end. It may be dropped and called again.
    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.process.wait().await
    }

    /// Sends `signal` to it and its group.
    pub(crate) fn send(&self, signal: Signal) {
        let target = self.group.map_or(self.pid, all_of);
        // It may have ended.
        let _ = kill(target, signal);
    }

    /// Sends SIGTERM, and SIGKILL when `over` ends before the child and its whole group; whether it
    /// came to that.
    pub(crate) async fn end(&mut self, over: impl Future<Output = ()>) -> io::Result<bool> {
        self.send(Signal::SIGTERM);
        // One that is stopped would not see it.
        self.send(Signal::SIGCONT);
        let group = self.group;
        let ended = async {
            self.process.wait().await?;
            empty(group).await;
            Ok::<_, io::Error>(false)
        };
        let is_killed = tokio::select! {
            biased;
            ended = ended => ended?,
            () = over => true,
        };
        if is_killed {
            self.send(Signal::SIGKILL);
            self.process.wait().await?;
            // Not for ever: one that hangs in the kernel can do no more work.
            let _ = timeout(Duration::from_secs(1), empty(group)).await;
        }
        Ok(is_killed)
    }
}

/// The group `group`, as `kill` wants it.
fn all_of(group: Pid) -> Pid {
    Pid::from_raw(-group.as_raw())
}

/// Until nobody but the guard is left in its group.
async fn empty(group: Option<Pid>) {
    while group.is_some_and(is_used) {
        sleep(LOOK).await;
    }
}

/// Whether anybody but its first process is in `group`, and alive.
fn is_used(group: Pid) -> bool {
    let processes = fs::read_dir("/proc").into_iter().flatten().flatten();
    let ids = processes.filter_map(|e| e.file_name().to_str()?.parse::<i32>().ok());
    let mut others = ids.filter(|id| *id != group.as_raw());
    others.any(|id| {
        // Some end meanwhile. `ID (NAME) STATE PARENT GROUP …`, and a NAME can hold anything.
        let stat = fs::read(format!("/proc/{id}/stat")).unwrap_or_default();
        let stat = String::from_utf8_lossy(&stat);
        let mut fields = stat.rsplit(") ").next().unwrap_or_default().split(' ');
        let is_dead = matches!(fields.next(), None | Some("" | "Z" | "X"));
        !is_dead && fields.nth(1) == Some(&*group.to_string())
    })
}

/// Ends the child if `unsu lock` cannot. Dropped without [`Watched::dismiss`] it does so too.
pub(crate) struct Watched {
    guard: process::Child,
    id: Pid,
}

impl Watched {
    /// Starts a guard, and waits until no signal ends it.
    pub(crate) fn start() -> io::Result<Self> {
        // This program, even if its file was replaced meanwhile.
        let mut guard = process::Command::new("/proc/self/exe")
            .arg("lock-guard")
            // Not the directory of the caller, who may want to unmount it, nor a pipe that somebody
            // reads to its end.
            .current_dir("/")
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        if let Some(mut pipe) = guard.stdout.take() {
            pipe.read_exact(&mut [0])?;
        }
        let id = id_of(Some(guard.id()))?;
        Ok(Self { guard, id })
    }

    /// Starts `argv`. With `stdin` it has standard input and stays in the group of the terminal, as
    /// only that may read from it; else it has none, and is in the group of the guard.
    pub(crate) fn run(&mut self, argv: &[OsString], stdin: bool) -> io::Result<Child> {
        let (program, words) = argv.split_first().ok_or(io::ErrorKind::InvalidInput)?;
        let mut command = tokio::process::Command::new(program);
        command.args(words).env("CONSUL_LOCK_HELD", "true");
        let group = (!stdin).then_some(self.id);
        if let Some(group) = group {
            command.stdin(Stdio::null()).process_group(group.as_raw());
        }
        let process = command.spawn()?;
        let pid = id_of(process.id())?;
        if stdin {
            self.tell(&pid.to_string());
        }
        Ok(Child {
            process,
            pid,
            group,
        })
    }

    fn tell(&mut self, line: &str) {
        let pipe = self.guard.stdin.as_mut();
        // Without a guard there is still `unsu lock` itself.
        let _ = pipe.map(|pipe| writeln!(pipe, "{line}"));
    }

    /// The child has its time of grace from now on: it gets no second one.
    pub(crate) fn ending(&mut self) {
        self.tell(ENDING);
    }

    /// The child has ended. What it left in the background goes on.
    pub(crate) fn dismiss(mut self) {
        let _ = self.guard.kill();
        let _ = self.guard.wait();
    }
}

const ENDING: &str = "ending";

fn id_of(id: Option<u32>) -> io::Result<Pid> {
    let id = id.and_then(|id| i32::try_from(id).ok());
    // 0 and 1 would be others.
    let id = id.filter(|id| *id > 1).ok_or(io::ErrorKind::NotFound)?;
    Ok(Pid::from_raw(id))
}

/// `unsu lock-guard`: reads what is to be done until the pipe is closed, and does it then.
#[derive(clap::Args)]
pub(crate) struct Guard {
    arguments: Vec<OsString>,
}

impl Run for Guard {
    async fn run(self, _: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        // unsu text
        let failed = || Stop::Failed("this command is a part of `unsu lock`".to_owned());
        // Its group is what it ends: that of a script that calls it is not its own.
        if !self.arguments.is_empty() || getpgrp() != getpid() {
            return Err(failed());
        }
        // It gets the signals to the child too. A `pkill unsu` means `unsu lock`, which ends the child
        // and then this one.
        let kinds = [
            SignalKind::interrupt(),
            SignalKind::terminate(),
            SignalKind::hangup(),
            SignalKind::quit(),
            SignalKind::alarm(),
            SignalKind::user_defined1(),
            SignalKind::user_defined2(),
        ];
        let _ignored = kinds.map(signal);
        io.out(b"\n")?;
        io.flush()?;
        let mut told = String::new();
        io.stdin.read_to_string(&mut told).map_err(|_| failed())?;

        let child = told.lines().find_map(|l| l.parse().ok());
        let child = id_of(child).ok();
        let target = child.unwrap_or_else(|| all_of(getpid()));
        if !told.lines().any(|l| l == ENDING) {
            let _ = kill(target, Signal::SIGTERM);
            let _ = kill(target, Signal::SIGCONT);
            let gone = async {
                while child.map_or_else(|| is_used(getpid()), |c| kill(c, None).is_ok()) {
                    sleep(LOOK).await;
                }
            };
            if timeout(GRACE, gone).await.is_ok() {
                return Ok(Exit::Ok);
            }
        }
        // This one too, if the child is in its group.
        let _ = kill(target, Signal::SIGKILL);
        Ok(Exit::Ok)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::process::ExitStatusExt as _;
    use std::path::Path;
    use std::time::Instant;

    use super::*;

    fn os(words: &[&str]) -> Vec<OsString> {
        words.iter().map(OsString::from).collect()
    }

    /// A guard that only waits: this program is not `unsu`.
    fn watched() -> Watched {
        let guard = process::Command::new("cat")
            .process_group(0)
            .stdin(Stdio::piped())
            .spawn()
            .expect("a guard");
        let id = id_of(Some(guard.id())).expect("an ID");
        Watched { guard, id }
    }

    /// `script`, run by `sh`.
    fn sh(watched: &mut Watched, script: &str) -> Child {
        let argv = os(&["/bin/sh", "-c", script]);
        watched.run(&argv, false).expect("a child")
    }

    /// Waits until the child has written `file`, and gives what is in it.
    async fn written(file: &Path) -> String {
        loop {
            match fs::read_to_string(file) {
                Ok(text) if text.ends_with('\n') => return text,
                _ => sleep(LOOK).await,
            }
        }
    }

    // req: LOCK-001 (cli.md §6.5.7, `fixtures/cli/more/f3-child.txt`; ruling M7-Q35)
    #[test]
    fn the_words_of_the_child() {
        for (words, shell, want) in [
            (
                &["sh", "-c", "echo hi; exit 3"][..],
                Some("/bin/sh"),
                Some(&["/bin/sh", "-c", "sh -c echo hi; exit 3"][..]),
            ),
            (&["", ""], Some("bash"), Some(&["bash", "-c", " "])),
            (&["a b", "$X", ""], None, Some(&["a b", "$X", ""])),
            (&[""], None, None),
            (&[], None, None),
        ] {
            assert_eq!(argv(os(words), shell.map(Into::into)), want.map(os));
        }
    }

    // req: LOCK-001 (cli.md §6.5.7)
    #[tokio::test]
    async fn how_a_child_ends() {
        for (script, code, signal) in [
            ("test \"$CONSUL_LOCK_HELD\" = true", Some(0), None),
            ("exit 3", Some(3), None),
            ("kill -9 $$", None, Some(9)),
            // Nothing to read
            ("read x", Some(1), None),
        ] {
            let mut watched = watched();
            let status = sh(&mut watched, script).wait().await.expect("its end");
            assert_eq!((status.code(), status.signal()), (code, signal), "{script}");
        }
        assert!(watched().run(&os(&["/nosuch"]), false).is_err());
        assert!(watched().run(&[], false).is_err());
    }

    // req: LOCK-001 (cli.md §6.5.5; ruling M7-Q33)
    #[tokio::test]
    async fn nobody_is_left_of_the_group() {
        let dir = tempfile::tempdir().expect("a directory");
        for (i, (script, is_killed)) in [
            // The shell has a child, as with `prog; true`.
            ("sleep 100; true", false),
            ("sleep 100 & sleep 100", false),
            // One that was stopped has to see the signal too.
            ("kill -STOP $$", false),
            ("trap '' TERM; sleep 100; true", true),
            // The shell ends, what it started does not.
            ("(trap '' TERM; exec sleep 100) & sleep 100", true),
        ]
        .into_iter()
        .enumerate()
        {
            let file = dir.path().join(i.to_string());
            let mut watched = watched();
            let mut child = sh(
                &mut watched,
                &format!("echo $$ > {}; {script}", file.display()),
            );
            assert_eq!(written(&file).await, format!("{}\n", child.pid));
            sleep(Duration::from_millis(200)).await;
            let began = Instant::now();
            let killed = child.end(sleep(Duration::from_secs(1))).await;
            assert_eq!(killed.expect("its end"), is_killed, "{script}");
            assert!(began.elapsed() < Duration::from_millis(1_900), "{script}");
            assert!(!is_used(watched.id), "{script}");
            // It keeps its status.
            let status = child.wait().await.expect("its end");
            assert!(status.signal().is_some(), "{script}");
        }
    }

    // req: LOCK-001 (ruling M7-Q33): only itself, as the group is that of the terminal.
    #[tokio::test]
    async fn a_child_with_standard_input_stays_in_the_group() {
        let mut child = watched()
            .run(&os(&["sleep", "100"]), true)
            .expect("a child");
        let group = |pid| nix::unistd::getpgid(pid).expect("a group");
        assert_eq!(group(Some(child.pid)), group(None));
        let killed = child.end(sleep(GRACE)).await;
        assert!(!killed.expect("its end"));
    }

    // req: LOCK-001. `crates/unsu/tests/lock_command.rs` has what it does.
    #[test]
    fn a_guard_takes_no_words() {
        let (exit, _, err) = crate::command::tests::unsu(&["lock-guard", "-1"]);
        assert_eq!(exit, Exit::Error);
        assert!(err.starts_with("flag provided but not defined"), "{err}");
        let (exit, _, err) = crate::command::tests::unsu(&["lock-guard", "1"]);
        assert_eq!(exit, Exit::Error);
        assert_eq!(err, "this command is a part of `unsu lock`\n");
    }
}
