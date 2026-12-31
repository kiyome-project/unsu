//! Script checks (`checks.md` §6; ruling M11-Q11).

use std::io;
use std::os::fd::OwnedFd;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use tokio::io::AsyncReadExt as _;
use tokio::net::unix::pipe::Receiver;
use tokio::process::{Child, Command};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::{Instant, timeout, timeout_at};

use crate::out::{Tail, captured, short, system, timed_out};
use crate::{Plan, State, Status};

/// How long a killed process may take to end: one that waits for a disk does not hear a signal.
const END: Duration = Duration::from_millis(500);

/// The most programs that are there at once, with those that hang at their start or their end (ruling M11-Q13).
const PROGRAMS: usize = 64;

/// How a program is started, with this for its output. It may block.
type Spawn = dyn Fn(&[String], io::PipeWriter) -> io::Result<Child> + Send + Sync;

/// Starts programs, but not more than there are places. Clones share them.
#[derive(Clone)]
pub(crate) struct Scripts {
    places: Arc<Semaphore>,
    spawn: Arc<Spawn>,
}

impl Default for Scripts {
    fn default() -> Self {
        Self::with_spawn(spawn)
    }
}

fn spawn(args: &[String], output: io::PipeWriter) -> io::Result<Child> {
    let (program, args) = args.split_first().ok_or(io::ErrorKind::InvalidInput)?;
    // The writing end goes with the command: only the program holds it then.
    Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(output.try_clone()?)
        .stderr(output)
        .process_group(0)
        .spawn()
}

/// A program that was started, and with it its process group, whose number is that of the program.
///
/// **That number can belong to nobody else as long as the program is not reaped**, and `child` is reaped in
/// [`Group::end`] or after the drop, by tokio, which then has no `id` any more.
struct Group {
    /// There until the drop, with its place.
    child: Option<(Child, OwnedSemaphorePermit)>,
}

impl Group {
    /// SIGKILL for all in the group, if its program is not reaped.
    fn kill(&mut self) {
        if let Some((child, _)) = &mut self.child
            && let Some(id) = child.id().and_then(|id| i32::try_from(id).ok())
        {
            // It fails if there is nobody left.
            let _ = killpg(Pid::from_raw(id), Signal::SIGKILL);
            // One that has moved into another group.
            let _ = child.start_kill();
        }
    }

    /// Waits for the end of the program.
    async fn end(&mut self) -> Option<i32> {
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

/// Runs the program of `args` until it has ended and nobody holds its output, or kills its group at `deadline`,
/// or when `stops` is true.
pub(crate) async fn run(
    scripts: Scripts,
    args: Vec<String>,
    plan: Plan,
    deadline: Instant,
    mut stops: watch::Receiver<bool>,
) -> State {
    let critical = |output| State {
        status: Status::Critical,
        output,
    };
    if args.first().is_none_or(String::is_empty) {
        return critical("exec: no command".to_owned());
    }
    let mut tail = Tail::new(plan.output_max);
    // `stop` waits for one that is being started too: it is killed below.
    let started = timeout_at(deadline, scripts.start(args, deadline, stops.clone())).await;
    let (mut group, mut output) = match started {
        Ok(Ok(Some(started))) => started,
        Ok(Err(why)) => return critical(why),
        Ok(Ok(None)) if *stops.borrow() => return critical(STOPS.to_owned()),
        Ok(Ok(None)) | Err(_) => return critical(timed_out(plan.timeout, tail)),
    };
    let work = timeout_at(deadline, async {
        let mut part = vec![0; 8 << 10];
        while let Ok(length @ 1..) = output.read(&mut part).await {
            tail.push(part.get(..length).unwrap_or_default());
        }
        // Not before: a program that has ended and is not reaped keeps the number of the group for the signal.
        group.end().await
    });
    let ended = tokio::select! {
        biased;
        _ = stops.wait_for(|stops| *stops) => None,
        ended = work => Some(ended),
    };
    if let Some(Ok(code)) = ended {
        return State {
            status: match code {
                Some(0) => Status::Passing,
                Some(1) => Status::Warning,
                _ => Status::Critical,
            },
            output: captured(tail),
        };
    }
    group.kill();
    let _ = timeout(END, group.end()).await;
    critical(match ended {
        None => STOPS.to_owned(),
        Some(_) => timed_out(plan.timeout, tail),
    })
}

/// unsu text
pub(crate) const STOPS: &str = "the agent stops";

impl Scripts {
    fn with_spawn(
        spawn: impl Fn(&[String], io::PipeWriter) -> io::Result<Child> + Send + Sync + 'static,
    ) -> Self {
        Self {
            places: Arc::new(Semaphore::new(PROGRAMS)),
            spawn: Arc::new(spawn),
        }
    }

    /// The program of `args`, and the reading end of its output, or what a check says of it (`checks.md` §6.2).
    /// `None` if it is too late to start it.
    async fn start(
        self,
        args: Vec<String>,
        deadline: Instant,
        mut stops: watch::Receiver<bool>,
    ) -> Result<Option<(Group, Receiver)>, String> {
        let program = args.first().map(|p| short(p).to_owned());
        let program = program.unwrap_or_default();
        let place = tokio::select! {
            biased;
            _ = stops.wait_for(|stops| *stops) => return Ok(None),
            place = self.places.acquire_owned() => place,
        };
        // It is never closed.
        let Ok(place) = place else {
            return Ok(None);
        };
        // The start of a program waits for the disk that it is on, for ever if that is a dead one: the thread is
        // taken until then, and so is the place. If nobody waits for this any more, the group is dropped as
        // soon as it is there.
        let started = tokio::task::spawn_blocking(move || {
            // It may have waited for a thread.
            if *stops.borrow() || Instant::now() >= deadline {
                return Ok(None);
            }
            let (reader, writer) = io::pipe()?;
            let child = Some(((self.spawn)(&args, writer)?, place));
            let group = Group { child };
            let reader = Receiver::from_owned_fd(OwnedFd::from(reader))?;
            Ok(Some((group, reader)))
        });
        let started = started.await.map_err(io::Error::other);
        started.flatten().map_err(|e| failed(&program, &e))
    }
}

/// Why `program` did not start (`checks.md` §6.2).
fn failed(program: &str, e: &io::Error) -> String {
    let is_path = program.contains('/');
    match e.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied if !is_path => {
            format!("exec: {program:?}: executable file not found in $PATH")
        }
        _ => format!("fork/exec {program}: {}", system(e)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::sync::{Mutex, PoisonError};

    use tokio::task::JoinSet;

    use super::*;
    use crate::Probe;

    const S: Duration = Duration::from_secs(1);

    /// A starter that waits for the end of the channel, and how often it was asked.
    fn hangs() -> (Scripts, mpsc::Sender<()>, Arc<AtomicUsize>) {
        let (end, gate) = mpsc::channel::<()>();
        let (gate, asked) = (Mutex::new(gate), Arc::new(AtomicUsize::new(0)));
        let count = Arc::clone(&asked);
        let scripts = Scripts::with_spawn(move |args, output| {
            count.fetch_add(1, Ordering::SeqCst);
            let gate = gate.lock().unwrap_or_else(PoisonError::into_inner);
            let _ = gate.recv();
            drop(gate);
            spawn(args, output)
        });
        (scripts, end, asked)
    }

    fn one(
        scripts: &Scripts,
        timeout: Duration,
        stops: &watch::Sender<bool>,
    ) -> impl Future<Output = State> + Send + 'static {
        let args = vec!["true".to_owned()];
        let probe = Probe::Script { args: args.clone() };
        let plan = Plan::new(probe, S, timeout, 0);
        let deadline = Instant::now() + timeout;
        run(scripts.clone(), args, plan, deadline, stops.subscribe())
    }

    async fn all_are_free(scripts: &Scripts) {
        let free = async {
            while scripts.places.available_permits() < PROGRAMS {
                tokio::time::sleep(S / 100).await;
            }
        };
        timeout(10 * S, free).await.expect("a place is lost");
    }

    // req: CHK-001 (ruling M11-Q13)
    #[tokio::test]
    async fn starts_that_hang_leave_threads_for_others() {
        let (scripts, end, asked) = hangs();
        let stops = watch::Sender::new(false);
        // More than once on a busy host: a thread that begins after the timeout starts nothing.
        while asked.load(Ordering::SeqCst) < PROGRAMS {
            let mut runs = JoinSet::new();
            for _ in 0..1000 {
                runs.spawn(one(&scripts, S / 10, &stops));
            }
            while let Some(run) = runs.join_next().await {
                assert_eq!(run.unwrap().output, "Timed out (100ms) running check");
            }
        }
        // The runs are over, their threads are not.
        let other = tokio::task::spawn_blocking(|| 7);
        assert_eq!(timeout(S, other).await.unwrap().unwrap(), 7);
        // One that waits for a place hears that the agent stops.
        let waits = tokio::spawn(one(&scripts, 60 * S, &stops));
        tokio::time::sleep(S / 10).await;
        stops.send_replace(true);
        let state = timeout(S, waits).await.expect("it waits").unwrap();
        assert_eq!(state.output, STOPS);
        drop(end);
        all_are_free(&scripts).await;
        assert_eq!(asked.load(Ordering::SeqCst), PROGRAMS);
        stops.send_replace(false);
        let state = one(&scripts, 10 * S, &stops).await;
        assert!(state.status == Status::Passing, "{}", state.output);
        all_are_free(&scripts).await;
    }

    // req: CHK-001 (ruling M11-Q11)
    #[test]
    fn nothing_starts_too_late() {
        // One thread for all that blocks, and it is taken.
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().max_blocking_threads(1).build();
        runtime.unwrap().block_on(async {
            let (scripts, end, asked) = hangs();
            drop(end);
            let stops = watch::Sender::new(false);
            let block = || {
                let (end, gate) = mpsc::channel::<()>();
                tokio::task::spawn_blocking(move || gate.recv());
                end
            };
            let end = block();
            let late = one(&scripts, S / 10, &stops).await;
            assert_eq!(late.output, "Timed out (100ms) running check");
            drop(end);
            all_are_free(&scripts).await;
            let end = block();
            let stopped = tokio::spawn(one(&scripts, 60 * S, &stops));
            tokio::time::sleep(S / 10).await;
            stops.send_replace(true);
            drop(end);
            assert_eq!(stopped.await.unwrap().output, STOPS);
            all_are_free(&scripts).await;
            assert_eq!(asked.load(Ordering::SeqCst), 0);
        });
    }

    // req: CHK-001 (checks.md §6.2)
    #[test]
    fn why_a_program_does_not_start() {
        let refused = io::Error::from_raw_os_error(13);
        let want = "exec: \"x\": executable file not found in $PATH";
        assert_eq!(failed("x", &refused), want);
        assert_eq!(failed("./x", &refused), "fork/exec ./x: permission denied");
        let busy = io::Error::from_raw_os_error(26);
        assert_eq!(failed("x", &busy), "fork/exec x: text file busy");
    }
}
