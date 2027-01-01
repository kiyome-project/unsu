//! The child of `unsu lock`, and who ends it (cli.md §6.5.7; rulings M7-Q33 to Q35). `unsu watch` has its
//! programs by it too.
//!
//! **If `unsu lock` is killed** (SIGKILL, the OOM killer) nobody renews the lock, but the child would
//! go on. So a second process, the [`Guard`], waits at a pipe. The kernel closes it with `unsu lock`,
//! however that ends, and then the guard ends the child and all that it started ([`Tree`]). The child
//! starts in the group of the guard, so the guard knows it from the start. shortcut: one that leaves
//! this group at once, or is not in it (`-pass-stdin`), is known a moment after its start only; if
//! SIGKILL in this moment matters, start it through a stub that waits until the guard knows it.
//! `PR_SET_PDEATHSIG` would reach the child only, not what a shell started, and needs `unsafe`.

use std::ffi::OsString;
use std::io::{self, Write as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};
use std::{fs, process};

use nix::errno::Errno;
use nix::sys::signal::{Signal, kill};
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid};
use nix::unistd::{Pid, getpgid, getpgrp, getpid, getppid};
use tokio::io::AsyncReadExt as _;
use tokio::process::ChildStdin;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{sleep, timeout};

use crate::command::Run;
use crate::global::Env;
use crate::io::{Exit, Io, Stop};

/// From SIGTERM to SIGKILL. cli.md §6.5.5
pub(crate) const GRACE: Duration = Duration::from_secs(5);
/// Between two looks whether anybody is left.
const LOOK: Duration = Duration::from_millis(50);
/// The most to wait until all have stopped before the first signal. Whoever has not stopped by then can start
/// another process that nobody finds, and that goes on without the lock. On a busy host it took 3 s, mostly
/// as the whole host stood still. The price: a program that hangs in the kernel, and so never stops, delays
/// the end by this much.
const STOP: Duration = Duration::from_secs(5);
/// For so many looks one that blocks SIGTERM counts as one that has not stopped, or for [`EARLY_MOST`], but
/// then for [`LEAST`] at least: a host can stand still for longer. The others lose this time of [`GRACE`]. It goes on in every second look, so it
/// has some 0.25 s, and less if it waits for a processor. Only the first thread is asked. Many programs block
/// SIGTERM in all their workers for good, and some in all threads and wait for it: these cost all the looks.
/// If another thread than the first starts a program, a free one takes the SIGTERM at once. shortcut: who
/// blocks SIGTERM for longer, and then starts a program in a group of its own, leaves it behind; if that
/// matters, put the child into a cgroup.
const EARLY: u32 = 100;
const EARLY_MOST: Duration = Duration::from_secs(1);
const LEAST: u32 = 20;

/// The shell that runs the words of a command line (cli.md §6.5.7).
pub(crate) fn shell(env: Env<'_>) -> OsString {
    let shell = env("SHELL").filter(|s| !s.is_empty());
    shell.unwrap_or_else(|| "/bin/sh".into())
}

/// What to run for `words` (cli.md §6.5.7): with a shell they are joined by blanks for it. `None` if
/// there is nothing to run.
pub(crate) fn argv(words: Vec<OsString>, shell: Option<OsString>) -> Option<Vec<OsString>> {
    let argv = match shell {
        Some(shell) => vec![shell, "-c".into(), words.join(" ".as_ref())],
        None => words,
    };
    argv.first().is_some_and(|w| !w.is_empty()).then_some(argv)
}

/// A process that is alive. Another one with the same ID has another `start`.
struct Process {
    id: i32,
    start: u64,
    parent: i32,
    group: i32,
    is_stopped: bool,
    /// In the kernel, as one is that has started another until that runs a program.
    is_waiting: bool,
    /// It has run no program yet.
    is_new: bool,
}

impl Process {
    fn read(id: i32) -> Option<Self> {
        // `ID (NAME) STATE PARENT GROUP …`, and a NAME can hold anything.
        let stat = |path: &Path| {
            let stat = fs::read(path.join("stat")).ok()?;
            let stat = String::from_utf8_lossy(&stat);
            Some(stat.rsplit(") ").next()?.to_owned())
        };
        let is_alive = |stat: &String| !stat.starts_with(['Z', 'X']);
        let path = PathBuf::from(format!("/proc/{id}"));
        let all = stat(&path)?;
        let state = if is_alive(&all) {
            all.clone()
        } else {
            // The first thread can end before the others.
            let threads = fs::read_dir(path.join("task")).ok()?.flatten();
            threads.filter_map(|t| stat(&t.path())).find(is_alive)?
        };
        let mut fields = all.split(' ').skip(1);
        Some(Self {
            id,
            is_stopped: state.starts_with(['T', 't']),
            is_waiting: state.starts_with('D'),
            parent: fields.next()?.parse().ok()?,
            group: fields.next()?.parse().ok()?,
            // PF_FORKNOEXEC
            is_new: fields.nth(3)?.parse::<u32>().ok()? & 0x40 != 0,
            start: fields.nth(12)?.parse().ok()?,
        })
    }

    fn all() -> Vec<Self> {
        let names = fs::read_dir("/proc").into_iter().flatten().flatten();
        let ids = names.filter_map(|e| e.file_name().to_str()?.parse().ok());
        ids.filter_map(Self::read).collect()
    }
}

/// What a stop does next.
#[derive(Debug, PartialEq)]
enum Step {
    /// Nobody can start another.
    Quiet,
    Stop,
    /// Lets these go on for a moment, and nobody else: who works on does so without the lock, or is in the
    /// next start when this one is done.
    Wake(Vec<i32>),
}

impl Step {
    fn of(
        found: &[Process],
        is_of_another_user: impl Fn(i32) -> bool,
        blocks_sigterm: impl Fn(i32) -> bool,
    ) -> Self {
        let is_ready = |p: &Process| p.is_stopped && !blocks_sigterm(p.id);
        if found
            .iter()
            .all(|p| is_ready(p) || is_of_another_user(p.id))
        {
            return Self::Quiet;
        }
        let is_held = |p: &Process| p.is_stopped || p.is_waiting || is_of_another_user(p.id);
        if !found.iter().all(is_held) {
            return Self::Stop;
        }
        // One that waits in the kernel for its new program stops only when that goes on. A worker that runs
        // no program of its own looks the same, and goes on in slices if its parent hangs in the kernel.
        let is_awaited =
            |p: &Process| p.is_new && found.iter().any(|o| o.is_waiting && o.id == p.parent);
        let needs = |p: &&Process| p.is_stopped && (blocks_sigterm(p.id) || is_awaited(p));
        Self::Wake(found.iter().filter(needs).map(|p| p.id).collect())
    }
}

/// The child, what it started, and the process groups of these: `timeout` and `set -m` make their own.
/// Whoever left all of them, as a daemon does, is not found.
struct Tree {
    /// It counts for nobody; its group does.
    guard: i32,
    /// The group of `unsu lock`, in which its caller can be: never signalled as a whole.
    caller: i32,
    found: Vec<Process>,
    /// Those that were there at every look, so their IDs are not those of others.
    groups: Vec<i32>,
}

impl Tree {
    fn new(guard: Pid, caller: Pid) -> Self {
        Self {
            guard: guard.as_raw(),
            caller: caller.as_raw(),
            found: Vec::new(),
            groups: vec![guard.as_raw()],
        }
    }

    /// Looks who is there now; whether anybody is.
    fn look(&mut self) -> bool {
        // One that starts another and ends while /proc is read hides both, but not twice.
        self.scan() || self.scan()
    }

    fn scan(&mut self) -> bool {
        let old = std::mem::take(&mut self.found);
        let mut rest = Process::all();
        rest.retain(|p| p.id != self.guard);
        // The kernel knows better than a scan.
        let guard = self.guard;
        self.groups
            .retain(|g| *g == guard || kill(Pid::from_raw(-g), None) != Err(Errno::ESRCH));
        let is_old = |p: &Process| old.iter().any(|o| (o.id, o.start) == (p.id, p.start));
        let (mut new, mut rest): (Vec<_>, Vec<_>) = rest.into_iter().partition(is_old);
        loop {
            for p in &new {
                // To signal the group 1 would be to signal everybody.
                if p.group > 1 && p.group != self.caller && !self.groups.contains(&p.group) {
                    self.groups.push(p.group);
                }
            }
            let is_of_them = |p: &Process| {
                self.groups.contains(&p.group) || new.iter().any(|n| n.id == p.parent)
            };
            let (more, others) = rest.into_iter().partition(is_of_them);
            rest = others;
            self.found.append(&mut new);
            new = more;
            if new.is_empty() {
                return !self.found.is_empty();
            }
        }
    }

    /// Sends `signals` to all of them, also to those that are stopped, when all have stopped or after
    /// `limit`.
    async fn send(&mut self, signals: &[Signal], limit: Duration) {
        let is_term = signals.contains(&Signal::SIGTERM);
        self.stop(limit, is_term).await;
        for signal in signals {
            self.signal(*signal);
        }
        self.signal(Signal::SIGCONT);
    }

    /// Stops all of them. Else one that ends by a signal could have started another since the last look,
    /// and nobody would know whose that is. On a busy host it takes a while until a process stops; one
    /// that hangs in the kernel does not.
    ///
    /// A shell blocks its signals while it starts a program. Stopped there, it would start the program after
    /// SIGCONT and only then end by the SIGTERM (`is_term`), and nobody would know the new one. So it has to
    /// finish the start first.
    async fn stop(&mut self, limit: Duration, is_term: bool) {
        let began = Instant::now();
        let mut was_quiet = false;
        let mut looks = 0;
        loop {
            self.look();
            looks += 1;
            let is_over = began.elapsed() >= limit;
            let is_early = is_term
                && looks
                    <= if began.elapsed() >= EARLY_MOST {
                        LEAST
                    } else {
                        EARLY
                    };
            let step = Step::of(&self.found, is_of_another_user, |id| {
                is_early && blocks_sigterm(id)
            });
            let is_quiet = step == Step::Quiet;
            // What was started before the last one stopped can be missing in the first such look.
            if is_quiet && was_quiet || is_over && !is_early {
                return;
            }
            was_quiet = is_quiet;
            if let Step::Wake(ids) = step {
                for id in ids {
                    // It may have ended.
                    let _ = kill(Pid::from_raw(id), Signal::SIGCONT);
                }
            } else {
                self.signal(Signal::SIGSTOP);
            }
            sleep(Duration::from_millis(5)).await;
        }
    }

    /// Sends `signal` to all that the last look has found.
    fn signal(&self, signal: Signal) {
        // The guard hears no other signal.
        let is_unheard = !matches!(signal, Signal::SIGKILL | Signal::SIGSTOP);
        let spared = (!is_unheard).then_some(self.guard);
        let groups = self.groups.iter().filter(|g| Some(**g) != spared);
        let groups: Vec<_> = groups.copied().collect();
        let alone = self.found.iter().filter(|p| !groups.contains(&p.group));
        let targets = groups.iter().map(|g| -g).chain(alone.map(|p| p.id));
        // Parents last: if a shell ends while a group of its children is stopped, that gets SIGHUP.
        for target in targets.collect::<Vec<_>>().into_iter().rev() {
            // It may have ended.
            let _ = kill(Pid::from_raw(target), signal);
        }
    }

    /// Kills them, and those that they start meanwhile. Not for ever: one that hangs in the kernel, or
    /// belongs to another user, stays.
    async fn kill(&mut self) {
        let mut limit = STOP;
        for _ in 0..20 {
            self.send(&[Signal::SIGKILL], limit).await;
            limit = 2 * LOOK;
            sleep(LOOK).await;
            if !self.look() {
                return;
            }
        }
    }
}

/// Whether SIGTERM would have to wait (`proc_pid_status(5)`).
fn blocks_sigterm(id: i32) -> bool {
    let status = fs::read_to_string(format!("/proc/{id}/status")).unwrap_or_default();
    let mask = status.lines().find_map(|l| l.strip_prefix("SigBlk:"));
    let mask = mask.and_then(|m| u64::from_str_radix(m.trim(), 16).ok());
    mask.is_some_and(|m| m & (1 << (Signal::SIGTERM as u32 - 1)) != 0)
}

fn is_of_another_user(id: i32) -> bool {
    kill(Pid::from_raw(id), None) == Err(Errno::EPERM)
}

/// A child that runs, or ran.
pub(crate) struct Child {
    process: tokio::process::Child,
    /// Its ID.
    pub(crate) pid: Pid,
    tree: Tree,
}

/// How [`Child::end`] went.
pub(crate) struct Ended {
    /// Whether SIGKILL was needed.
    pub(crate) is_killed: bool,
    /// Who is still there.
    pub(crate) left: Vec<i32>,
}

impl Child {
    /// Its end. It may be dropped and called again.
    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.process.wait().await
    }

    /// The end of its standard input that [`Watched::start_with`] has made.
    pub(crate) fn input(&mut self) -> Option<ChildStdin> {
        self.process.stdin.take()
    }

    /// Lets it and all that it started go on after the terminal has stopped them.
    pub(crate) fn wake(&mut self) {
        self.tree.look();
        self.tree.signal(Signal::SIGCONT);
        // The next look can be hours away, and the IDs of these be those of others then.
        self.tree.groups.truncate(1);
    }

    /// Whether the kernel has stopped it, as only the group of the terminal may read from that or change
    /// it.
    pub(crate) fn is_refused_the_terminal(&self) -> bool {
        let flags = WaitPidFlag::WSTOPPED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
        let status = waitid(Id::Pid(self.pid), flags);
        matches!(
            status,
            Ok(WaitStatus::Stopped(_, Signal::SIGTTIN | Signal::SIGTTOU))
        )
    }

    /// Sends `signal` and SIGTERM, and SIGKILL when `over` ends before all of them.
    pub(crate) async fn end(
        &mut self,
        signal: Signal,
        over: impl Future<Output = ()>,
    ) -> io::Result<Ended> {
        let both = [signal, Signal::SIGTERM];
        let signals = if signal == Signal::SIGTERM {
            &both[1..]
        } else {
            &both
        };
        self.tree.send(signals, STOP).await;
        let (process, tree) = (&mut self.process, &mut self.tree);
        let ended = async {
            loop {
                // Always both: a group that is empty at a look is forgotten.
                let is_there = tree.look();
                if process.try_wait()?.is_some() && !is_there {
                    return Ok::<_, io::Error>(false);
                }
                sleep(LOOK).await;
            }
        };
        let is_killed = tokio::select! {
            biased;
            ended = ended => ended?,
            () = over => true,
        };
        if is_killed {
            self.tree.kill().await;
        }
        let left = self.left()?;
        Ok(Ended { is_killed, left })
    }

    /// Who is there now.
    pub(crate) fn left(&mut self) -> io::Result<Vec<i32>> {
        self.tree.look();
        let mut left: Vec<_> = self.tree.found.iter().map(|p| p.id).collect();
        // With `hidepid` it may not be seen there.
        let pid = self.pid.as_raw();
        if self.process.try_wait()?.is_none() && !left.contains(&pid) {
            left.push(pid);
        }
        Ok(left)
    }
}

/// Ends the child if `unsu lock` cannot. Dropped without [`Watched::dismiss`] it does so too.
pub(crate) struct Watched {
    guard: process::Child,
    id: Pid,
}

impl Watched {
    /// Starts a guard, and waits until no signal ends it.
    pub(crate) async fn start() -> io::Result<Self> {
        // This program, even if its file was replaced meanwhile.
        let mut guard = process::Command::new("/proc/self/exe")
            .arg0("unsu")
            .arg("lock-guard")
            // Not the directory of the caller, who may want to unmount it, nor a pipe that somebody
            // reads to its end.
            .current_dir("/")
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        if let Some(pipe) = guard.stdout.take() {
            let mut pipe = tokio::process::ChildStdout::from_std(pipe)?;
            pipe.read_exact(&mut [0]).await?;
        }
        let id = id_of(Some(guard.id()))?;
        Ok(Self { guard, id })
    }

    /// Whether the guard is still there.
    pub(crate) fn is_there(&mut self) -> bool {
        matches!(self.guard.try_wait(), Ok(None))
    }

    /// Starts `argv` for `unsu lock`, with its standard input if `stdin`.
    pub(crate) fn run(&mut self, argv: &[OsString], stdin: bool) -> io::Result<Child> {
        let stdin = stdin.then(Stdio::inherit);
        self.start_with(argv, stdin, ("CONSUL_LOCK_HELD", "true"))
    }

    /// Starts `argv` with a variable. With `stdin` it stays in the group of the terminal, as only that may
    /// read from it; else it reads nothing, and is in the group of the guard.
    pub(crate) fn start_with(
        &mut self,
        argv: &[OsString],
        stdin: Option<Stdio>,
        (name, value): (&str, &str),
    ) -> io::Result<Child> {
        let (program, words) = argv.split_first().ok_or(io::ErrorKind::InvalidInput)?;
        let mut command = tokio::process::Command::new(program);
        command.args(words).env(name, value);
        match stdin {
            Some(stdin) => command.stdin(stdin),
            None => command.stdin(Stdio::null()).process_group(self.id.as_raw()),
        };
        let process = command.spawn()?;
        let pid = id_of(process.id())?;
        let mut tree = Tree::new(self.id, getpgrp());
        tree.found.extend(Process::read(pid.as_raw()));
        self.tell(&tree);
        Ok(Child { process, pid, tree })
    }

    fn tell(&mut self, tree: &Tree) {
        let lines = tree.found.iter().map(|p| format!("{} {}\n", p.id, p.start));
        self.write(&lines.collect::<String>());
    }

    fn write(&mut self, lines: &str) {
        let pipe = self.guard.stdin.as_mut();
        // Without a guard there is still `unsu lock` itself.
        let _ = pipe.map(|pipe| pipe.write_all(lines.as_bytes()));
    }

    /// The child has its time of grace from now on: it gets no second one.
    pub(crate) fn ending(&mut self, child: &mut Child) {
        // The first process may end before those that it started: nobody would find them then.
        child.tree.look();
        self.tell(&child.tree);
        self.write(ENDING);
    }

    /// The child has ended. What it left in the background goes on.
    pub(crate) fn dismiss(mut self) {
        let _ = self.guard.kill();
        let _ = self.guard.wait();
    }
}

const ENDING: &str = "ending\n";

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
        let caller = getpgid(Some(getppid())).unwrap_or(getppid());
        // It gets the signals to the child too. A `pkill -f unsu` means `unsu lock`, which ends the
        // child and then this one.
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

        let mut tree = Tree::new(getpid(), caller);
        tree.found.extend(told.lines().filter_map(|l| {
            let (id, start) = l.split_once(' ')?;
            Some(Process {
                id: id.parse().ok()?,
                start: start.parse().ok()?,
                parent: 0,
                group: 0,
                is_stopped: false,
                is_waiting: false,
                is_new: false,
            })
        }));
        if !told.ends_with(ENDING) {
            tree.send(&[Signal::SIGTERM], STOP).await;
            let gone = async {
                while tree.look() {
                    sleep(LOOK).await;
                }
            };
            if timeout(GRACE, gone).await.is_ok() {
                return Ok(Exit::Ok);
            }
        }
        tree.kill().await;
        Ok(Exit::Ok)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::process::ExitStatusExt as _;

    use super::*;

    fn os(words: &[&str]) -> Vec<OsString> {
        words.iter().map(OsString::from).collect()
    }

    /// A guard that only waits: this program is not `unsu`.
    fn watched() -> Watched {
        let guard = process::Command::new("cat")
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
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

    // req: LOCK-001: a signal to the group 1 is one to everybody.
    #[test]
    fn who_cannot_be_a_child() {
        assert!(id_of(Some(1)).is_err());
        assert!(id_of(Some(2)).is_ok());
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
            let over = sleep(Duration::from_secs(1));
            let killed = child.end(Signal::SIGTERM, over).await;
            let killed = killed.expect("its end");
            assert_eq!(killed.is_killed, is_killed, "{script}");
            assert!(killed.left.is_empty(), "{script}");
            // Far below the 100 s of the commands, and enough for a busy host.
            assert!(began.elapsed() < Duration::from_secs(20), "{script}");
            assert!(!child.tree.look(), "{script}");
            // It keeps its status.
            let status = child.wait().await.expect("its end");
            assert!(status.signal().is_some(), "{script}");
        }
    }

    // req: LOCK-001 (ruling M7-Q33): the group is that of the terminal.
    #[tokio::test]
    async fn a_child_with_standard_input_stays_in_the_group() {
        let mut child = watched()
            .run(&os(&["sleep", "100"]), true)
            .expect("a child");
        let group = |pid| nix::unistd::getpgid(pid).expect("a group");
        assert_eq!(group(Some(child.pid)), group(None));
        let killed = child.end(Signal::SIGINT, sleep(GRACE)).await;
        assert!(!killed.expect("its end").is_killed);
    }

    // req: LOCK-001 (ruling M7-Q33): whose groups are signalled.
    #[test]
    fn whom_a_look_finds() {
        // No process has these.
        let (guard, gone) = (1 << 30, 1 << 29);
        let tree = |id: i32, caller: Pid| {
            let mut tree = Tree::new(Pid::from_raw(guard), caller);
            tree.groups.push(gone);
            tree.found.extend(Process::read(id));
            tree
        };
        // A group that is empty is forgotten, as its ID can be used again.
        let mut nobody = Tree::new(Pid::from_raw(guard), getpgrp());
        nobody.groups.push(gone);
        assert!(!nobody.look());
        assert_eq!(nobody.groups, [guard]);

        let start = |script: &str| {
            let mut sh = process::Command::new("sh");
            sh.args(["-c", script]).stdin(Stdio::piped());
            sh.stdout(Stdio::piped()).spawn().expect("a child")
        };
        let mut child = start("exec 3<&0; cat <&3 & echo; wait");
        let id = child.id().cast_signed();
        let mut pipe = child.stdout.take().expect("its output");
        io::Read::read_exact(&mut pipe, &mut [0]).expect("a line");
        let ids = |tree: &Tree| tree.found.iter().map(|p| p.id).collect::<Vec<_>>();
        // In the group of the caller: the child and its own one, but not the group.
        let mut alone = tree(id, getpgrp());
        assert!(alone.look());
        assert_eq!((ids(&alone).len(), &alone.groups[..]), (2, &[guard][..]));
        assert!(ids(&alone).contains(&id));
        // In another group: all that is in it, so this test too.
        let own = getpgrp().as_raw();
        let mut all = tree(id, Pid::from_raw(gone));
        assert!(all.look());
        assert_eq!(all.groups, [guard, own]);
        assert!(ids(&all).contains(&getpid().as_raw()));
        // The guard does not count.
        let mut one = Tree::new(Pid::from_raw(id), getpgrp());
        one.found.extend(Process::read(id));
        one.look();
        assert!(!ids(&one).contains(&id));
        // Another process with the same ID
        let mut other = tree(id, getpgrp());
        other.found[0].start += 1;
        assert!(!other.look());
        // A signal to the group 1 is one to everybody.
        let mut init = tree(1, getpgrp());
        assert!(init.look());
        assert!(!init.groups.contains(&1), "{:?}", init.groups);
        drop(child.stdin.take());
        child.wait().expect("its end");
    }

    // req: LOCK-001 (ruling M7-Q33): Ctrl-Z can be hours before the end, and a group be gone by then.
    #[tokio::test]
    async fn ctrl_z_leaves_no_group_behind() {
        let mut watched = watched();
        let argv = os(&["setsid", "sleep", "100"]);
        let mut child = watched.run(&argv, true).expect("a child");
        // `setsid` becomes the leader of a group.
        while child.tree.groups.len() == 1 {
            child.tree.look();
            sleep(LOOK).await;
        }
        assert_eq!(child.tree.groups[1], child.pid.as_raw());
        child.wake();
        assert_eq!(child.tree.groups, [watched.id.as_raw()]);
        let ended = child.end(Signal::SIGTERM, sleep(GRACE)).await;
        assert_eq!(ended.expect("its end").left, [0; 0]);
    }

    // req: LOCK-001: one look can miss what was started before the last one stopped.
    #[tokio::test(start_paused = true)]
    async fn a_stop_looks_twice() {
        let mut watched = watched();
        let mut child = sh(&mut watched, "kill -STOP $$");
        while !Process::read(child.pid.as_raw()).is_some_and(|p| p.is_stopped) {
            std::thread::sleep(LOOK);
        }
        let began = tokio::time::Instant::now();
        child.tree.stop(STOP, true).await;
        assert!(!began.elapsed().is_zero(), "it looked once");
        child.tree.signal(Signal::SIGKILL);
        child.wait().await.expect("its end");
    }

    // req: LOCK-001: nobody works on without the lock because another one has to finish a start.
    #[test]
    fn whom_a_stop_wakes() {
        // The state; `n` for one that has run no program yet, `b` for one that blocks SIGTERM, `o` for one
        // of another user; the parent. Their IDs are 1, 2 and so on.
        for (all, want) in [
            (&[][..], Step::Quiet),
            (&[("T", 0), ("T", 1)], Step::Quiet),
            (&[("T", 0), ("S", 1)], Step::Stop),
            // Out of reach
            (&[("T", 0), ("So", 1)], Step::Quiet),
            (&[("T", 0), ("Do", 1)], Step::Quiet),
            (&[("T", 0), ("Tbo", 1)], Step::Quiet),
            (&[("Tb", 0), ("So", 1), ("T", 0)], Step::Wake(vec![1])),
            // All are stopped first.
            (&[("Tb", 0), ("S", 0)], Step::Stop),
            (&[("Sb", 0), ("T", 0)], Step::Stop),
            (&[("Tb", 0), ("T", 0), ("Tb", 2)], Step::Wake(vec![1, 3])),
            // The new one of one that waits for it, and not that of another
            (
                &[("D", 0), ("Tn", 1), ("T", 0), ("Tn", 3)],
                Step::Wake(vec![2]),
            ),
            (&[("D", 0), ("Tnb", 1)], Step::Wake(vec![2])),
            (&[("D", 0), ("Sn", 1)], Step::Stop),
            // One that hangs in the kernel, and what it has started before, and others
            (&[("D", 0), ("T", 1), ("T", 0)], Step::Wake(vec![])),
            (&[("D", 0), ("T", 1), ("S", 0)], Step::Stop),
            (&[("D", 0), ("Tb", 0), ("T", 0)], Step::Wake(vec![2])),
        ] {
            let is = |id: i32, what: char| {
                let at = usize::try_from(id - 1).expect("an index");
                all.get(at).is_some_and(|(p, _)| p.contains(what))
            };
            let found: Vec<_> = (1..)
                .zip(all)
                .map(|(id, (_, parent))| Process {
                    id,
                    start: 0,
                    parent: *parent,
                    group: 1,
                    is_stopped: is(id, 'T'),
                    is_waiting: is(id, 'D'),
                    is_new: is(id, 'n'),
                })
                .collect();
            let step = Step::of(&found, |id| is(id, 'o'), |id| is(id, 'b'));
            assert_eq!(step, want, "{all:?}");
        }
    }

    // req: LOCK-001: the same with a real one that hangs, before SIGTERM and before SIGKILL.
    #[tokio::test]
    async fn nobody_works_on_beside_one_that_hangs() {
        let dir = tempfile::tempdir().expect("a directory");
        let log = dir.path().join("log");
        // CLONE_VFORK: it waits in the kernel until the new one runs a program.
        let script = format!(
            "perl -e 'syscall({}, 0x4000 | 17, 0, 0, 0, 0); sleep 1000' & exec perl -e \
             '$| = 1; while (1) {{ print 1; select(undef, undef, undef, 0.001) }}' > {}",
            nix::libc::SYS_clone,
            log.display()
        );
        let mut watched = watched();
        let mut child = sh(&mut watched, &script);
        let size = || fs::metadata(&log).map_or(0, |m| m.len());
        while size() == 0 || !child.tree.found.iter().any(|p| p.is_waiting) {
            sleep(LOOK).await;
            child.tree.look();
        }
        // Until the first signal it works on, for as long as a look takes on this host.
        child.tree.stop(STOP / 10, true).await;
        let began = Instant::now();
        while !Process::read(child.pid.as_raw()).is_some_and(|p| p.is_stopped) {
            assert!(began.elapsed() < 2 * STOP, "it works on");
            sleep(LOOK).await;
        }
        for is_term in [true, false] {
            let before = size();
            child.tree.stop(STOP / 10, is_term).await;
            assert_eq!(size(), before, "{is_term}");
        }
        child.tree.signal(Signal::SIGKILL);
        child.wait().await.expect("its end");
    }

    // req: LOCK-001: the first thread of a program can end before the others.
    #[tokio::test]
    async fn one_without_its_first_thread_is_found() {
        let script = format!(
            "exec perl -e 'use threads; threads->create(sub {{ sleep 1000 }}); syscall({}, 0)'",
            nix::libc::SYS_exit
        );
        let mut watched = watched();
        let mut child = sh(&mut watched, &script);
        let stat = format!("/proc/{}/stat", child.pid);
        while !fs::read_to_string(&stat).is_ok_and(|s| s.contains(") Z ")) {
            sleep(LOOK).await;
        }
        assert!(child.tree.look());
        let ended = child
            .end(Signal::SIGTERM, sleep(GRACE))
            .await
            .expect("its end");
        assert!(!ended.is_killed);
        assert_eq!(ended.left, [0; 0]);
    }

    // req: LOCK-001: only for one that gets no signal is there no wait until it stops.
    #[test]
    fn whom_no_signal_reaches() {
        assert!(!is_of_another_user(getpid().as_raw()));
        // CI is root, `./dev` only with `PRIVILEGED=1`.
        if !nix::unistd::geteuid().is_root() {
            println!("skipped: the rest needs root");
            return;
        }
        let mut other = process::Command::new("sleep")
            .arg("100")
            .uid(1000)
            .spawn()
            .expect("a child");
        // Only for this look: a root that is somebody else may not signal others.
        let me = |id| nix::unistd::seteuid(id).expect("another ID");
        me(2000.into());
        let is_other = is_of_another_user(other.id().cast_signed());
        me(0.into());
        assert!(is_other);
        other.kill().expect("its end");
        other.wait().expect("its end");
    }

    // req: LOCK-001: nobody says that a command was ended if it was not.
    #[tokio::test]
    async fn one_that_cannot_be_ended_is_named() {
        let mut child = watched()
            .run(&os(&["sleep", "100"]), true)
            .expect("a child");
        // As with `hidepid`, where /proc does not show those of others.
        child.tree.found.clear();
        let ended = child.end(Signal::SIGTERM, async {}).await.expect("a look");
        assert!(ended.is_killed);
        assert_eq!(ended.left, vec![child.pid.as_raw()]);
        child.process.kill().await.expect("its end");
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
