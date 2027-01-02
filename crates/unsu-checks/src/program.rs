//! A program with a process group of its own: of a check, of the handler of a watch, or of `consul exec`
//! (rulings M11-Q11, M14-Q4, Q8 and Q11).

use std::io;
use std::os::fd::{AsFd as _, OwnedFd};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use nix::sys::signal::{Signal, killpg};
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid};
use nix::unistd::Pid;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::unix::pipe::Receiver;
use tokio::process::{Child, Command};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};
use tracing::{error, warn};

use crate::out::{short, system};

/// How long a killed process may take to end: one that waits for a disk does not hear a signal.
pub(crate) const END: Duration = Duration::from_millis(500);

/// How long a start is tried again while the file of the program is open for writing (ruling M14-Q11).
const BUSY: Duration = Duration::from_secs(1);

/// From one such start to the next, and from one look at a program that is to end to the next.
const LOOK: Duration = Duration::from_millis(20);

/// How many programs in the background can have their output read: each costs a file descriptor (unsu value).
const LEFT: usize = 64;

/// The place of a program, free once its start has failed or it is reaped.
pub(crate) type Place = Arc<OwnedSemaphorePermit>;

/// `args` in a group of its own, with `output` for stdout and stderr.
pub(crate) fn command(args: &[String], output: io::PipeWriter) -> io::Result<Command> {
    let (program, args) = args.split_first().ok_or(io::ErrorKind::InvalidInput)?;
    // The writing end goes with the command: only the program holds it then.
    let mut command = Command::new(program);
    command
        .args(args)
        .stdout(output.try_clone()?)
        .stderr(output)
        .process_group(0);
    Ok(command)
}

/// A program that was started, and with it its process group, whose number is that of the program.
///
/// **That number can belong to nobody else as long as the program is not reaped**, and `child` is reaped in
/// [`Group::end`] or after the drop, by tokio, which then has no `id` any more.
pub(crate) struct Group {
    /// There until the drop, with its place, if it has one.
    child: Option<(Child, Option<Place>)>,
}

impl Group {
    pub(crate) fn new(child: Child, place: Option<Place>) -> Self {
        Self {
            child: Some((child, place)),
        }
    }

    /// The number of the program and of its group, until it is reaped.
    fn id(&self) -> Option<Pid> {
        let id = self.child.as_ref()?.0.id()?;
        i32::try_from(id).ok().map(Pid::from_raw)
    }

    /// SIGKILL for all in the group, if its program is not reaped.
    pub(crate) fn kill(&mut self) {
        if let Some(id) = self.id() {
            // It fails if there is nobody left.
            let _ = killpg(id, Signal::SIGKILL);
            // One that has moved into another group.
            if let Some((child, _)) = &mut self.child {
                let _ = child.start_kill();
            }
        }
    }

    /// Waits for the end of the program.
    pub(crate) async fn end(&mut self) -> Option<i32> {
        self.child.as_mut()?.0.wait().await.ok()?.code()
    }
}

impl Drop for Group {
    /// Nobody would hold it to its timeout any more. It keeps its place until it is reaped, which one that
    /// hangs in the kernel can be much later.
    fn drop(&mut self) {
        self.kill();
        if let Some((mut child, place)) = self.child.take()
            && child.id().is_some()
            && let Ok(runtime) = Handle::try_current()
        {
            runtime.spawn(async move {
                let _ = child.wait().await;
                drop(place);
            });
        }
    }
}

/// Why `program` did not start (`checks.md` §6.2).
pub(crate) fn failed(program: &str, e: &io::Error) -> String {
    let is_path = program.contains('/');
    match e.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied if !is_path => {
            format!("exec: {program:?}: executable file not found in $PATH")
        }
        _ => format!("fork/exec {program}: {}", system(e)),
    }
}

/// The same if the thread that started it is gone. What a panic says is for the log.
pub(crate) fn lost(program: &str, e: &tokio::task::JoinError) -> String {
    // unsu texts
    error!("the start of a program was lost: {e}");
    format!("fork/exec {program}: the start was lost")
}

/// What is started, and with what. No `Debug`: each of these can hold a secret.
#[derive(Clone, Default)]
pub struct Start {
    /// The program, looked for in `PATH`, and its arguments.
    pub args: Vec<String>,
    /// Beside what this process has; one that it has too is replaced.
    pub env: Vec<(String, String)>,
    /// What it can read, up to its end; `/dev/null` without.
    pub stdin: Option<Bytes>,
}

/// A program with the user and the directory of this process, in a group of its own. Dropped, the group is
/// killed, if [`code`](Self::code) has not given an answer. How many there are at once is for the caller.
pub struct Program {
    group: Group,
    output: Receiver,
    /// Writes its stdin. It ends with the program, or if that does not read.
    _feeds: JoinSet<()>,
}

impl Program {
    /// Starts it, again for up to 1 s while its file is open for writing: a start beside this one holds for a
    /// moment all that this process has open.
    ///
    /// # Errors
    /// The texts of `checks.md` §6.2.
    pub async fn start(s: Start) -> Result<Self, String> {
        if s.args.first().is_none_or(String::is_empty) {
            return Err("exec: no command".to_owned());
        }
        let program = short(s.args.first().map_or("", String::as_str)).to_owned();
        let (stdin, s) = (s.stdin.clone(), Arc::new(s));
        let begun = Instant::now();
        loop {
            let s = Arc::clone(&s);
            // It waits for the disk that the program is on. If nobody waits for this any more, the group is
            // dropped as soon as it is there.
            let started = tokio::task::spawn_blocking(move || {
                let (reader, writer) = io::pipe()?;
                let has_input = s.stdin.is_some();
                let mut child = command(&s.args, writer)?
                    .stdin(if has_input {
                        Stdio::piped()
                    } else {
                        Stdio::null()
                    })
                    .envs(s.env.iter().map(|(name, value)| (name, value)))
                    .spawn()?;
                let input = child.stdin.take();
                let group = Group::new(child, None);
                let output = Receiver::from_owned_fd(OwnedFd::from(reader))?;
                Ok::<_, io::Error>((group, input, output))
            });
            let (group, input, output) = match started.await {
                Ok(Ok(started)) => started,
                Ok(Err(e))
                    if e.kind() == io::ErrorKind::ExecutableFileBusy
                        && BUSY.checked_sub(begun.elapsed()).is_some() =>
                {
                    sleep(LOOK).await;
                    continue;
                }
                Ok(Err(e)) => return Err(failed(&program, &e)),
                Err(e) => return Err(lost(&program, &e)),
            };
            let mut feeds = JoinSet::new();
            if let Some((mut input, text)) = input.zip(stdin) {
                feeds.spawn(async move {
                    // It may end, or close this, before it has read all.
                    let _ = input.write_all(&text).await;
                });
            }
            return Ok(Self {
                group,
                output,
                _feeds: feeds,
            });
        }
    }

    /// Puts what the program and its children write next, to stdout or stderr, in place of `part`. `false`:
    /// nobody holds the output any more. Nothing is lost if this is not waited for.
    pub async fn read(&mut self, part: &mut Vec<u8>) -> bool {
        part.clear();
        part.reserve(8192);
        matches!(self.output.read_buf(part).await, Ok(1..))
    }

    /// [`read`](Self::read) until nobody holds the output, but for `after` at most once the program itself has
    /// ended, then its [`code`](Self::code). What it has left in the background gets no signal then. Puts the
    /// bytes that were read and thrown away on `bytes`.
    pub async fn run_out(&mut self, after: Duration, bytes: &mut usize) -> Option<i32> {
        let Self { group, output, .. } = self;
        let left = async {
            group.end().await;
            sleep(after).await;
        };
        let drain = drain(output, |read| *bytes += read);
        // The timer first: output that never pauses uses up what tokio lets a task do in one go.
        tokio::select! {
            biased;
            () = left => {}
            () = drain => {}
        }
        self.code().await
    }

    /// Goes on to read and throw away what those in the background write, as long as this process lives: else
    /// their next write would fail, which ends most programs. For [`LEFT`] at once.
    pub fn leave(&self) {
        static PLACES: Semaphore = Semaphore::const_new(LEFT);
        let Ok(place) = PLACES.try_acquire() else {
            // unsu text
            warn!(
                "too many programs in the background hold their output; that of one more is closed"
            );
            return;
        };
        let output = self.output.as_fd().try_clone_to_owned();
        if let Ok(mut output) = output.and_then(Receiver::from_owned_fd) {
            tokio::spawn(async move {
                drain(&mut output, |_| ()).await;
                drop(place);
            });
        }
    }

    /// Whether the program itself has ended; its children can still hold the output.
    pub fn has_ended(&self) -> bool {
        self.group.id().is_none_or(has_ended)
    }

    /// Waits for the end of the program; its exit code, `None` after a signal. Children are not waited for,
    /// and after this no signal reaches them: so first [`read`](Self::read) until nobody holds the output.
    pub async fn code(&mut self) -> Option<i32> {
        self.group.end().await
    }

    /// Ends the whole group: SIGTERM, and SIGKILL after `grace`, or as soon as the program has ended and
    /// nobody holds its output. What is still written is thrown away.
    pub async fn end(mut self, grace: Duration) {
        let Some(id) = self.group.id() else {
            return;
        };
        let _ = killpg(id, Signal::SIGTERM);
        let ended = async {
            let mut part = Vec::new();
            while self.read(&mut part).await {}
            // Not reaped here: the number of the group is needed for the signal below.
            while !has_ended(id) {
                sleep(LOOK).await;
            }
        };
        let _ = timeout(grace, ended).await;
        self.group.kill();
        let _ = timeout(END, self.group.end()).await;
    }
}

/// Reads `output` until nobody holds it, and tells `count` how much each time.
async fn drain(output: &mut Receiver, mut count: impl FnMut(usize)) {
    let mut part = Vec::with_capacity(8192);
    while let Ok(read @ 1..) = output.read_buf(&mut part).await {
        count(read);
        part.clear();
    }
}

/// Whether the child `id`, which is not reaped, has ended.
fn has_ended(id: Pid) -> bool {
    let flags = WaitPidFlag::WEXITED
        .union(WaitPidFlag::WNOHANG)
        .union(WaitPidFlag::WNOWAIT);
    !matches!(waitid(Id::Pid(id), flags), Ok(WaitStatus::StillAlive))
}
