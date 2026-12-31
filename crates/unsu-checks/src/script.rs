//! Script checks (`checks.md` §6; ruling M11-Q11).

use std::io;
use std::os::fd::OwnedFd;
use std::process::Stdio;
use std::time::Duration;

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use tokio::io::AsyncReadExt as _;
use tokio::net::unix::pipe::Receiver;
use tokio::process::{Child, Command};
use tokio::sync::watch;
use tokio::time::{Instant, timeout, timeout_at};

use crate::out::{Tail, captured, short, system, timed_out};
use crate::{Plan, State, Status};

/// How long a killed process may take to end: one that waits for a disk does not hear a signal.
const END: Duration = Duration::from_millis(500);

/// The most that is read of what a killed group had written: what a pipe holds, so that one with a session of
/// its own cannot go on for ever.
const REST: usize = 64 << 10;

/// A program that was started, and with it its process group, whose number is that of the program.
///
/// **That number can belong to nobody else as long as the program is not reaped**, and `child` is reaped in
/// [`Group::end`] alone, by tokio, which then has no `id` any more.
struct Group {
    child: Child,
}

impl Group {
    fn start(args: &[String], output: io::PipeWriter) -> io::Result<Self> {
        let (program, args) = args.split_first().ok_or(io::ErrorKind::InvalidInput)?;
        let child = Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .stdout(output.try_clone()?)
            .stderr(output)
            .process_group(0)
            .spawn()?;
        // The writing end goes with the command: only the program holds it now.
        Ok(Self { child })
    }

    /// SIGKILL for all in the group, if its program is not reaped.
    fn kill(&self) {
        let id = self.child.id().and_then(|id| i32::try_from(id).ok());
        if let Some(id) = id {
            // It fails if there is nobody left.
            let _ = killpg(Pid::from_raw(id), Signal::SIGKILL);
        }
    }

    /// Waits for the end of the program.
    async fn end(&mut self) -> Option<i32> {
        self.child.wait().await.ok()?.code()
    }
}

impl Drop for Group {
    /// Nobody would hold it to its timeout any more. tokio reaps what is dropped.
    fn drop(&mut self) {
        self.kill();
    }
}

/// Runs the program of `plan` until it has ended and nobody holds its output, or kills its group at `deadline`,
/// or when `stops` is true.
pub(crate) async fn run(
    args: &[String],
    plan: &Plan,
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
    let start = timeout_at(deadline, start(args));
    let started = tokio::select! {
        biased;
        _ = stops.wait_for(|stops| *stops) => return critical(STOPS.to_owned()),
        started = start => started,
    };
    let (mut group, mut output) = match started {
        Err(_) => return critical(timed_out(plan.timeout, tail)),
        Ok(Err(why)) => return critical(why),
        Ok(Ok(started)) => started,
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
    let mut part = vec![0; REST];
    let mut rest = REST;
    while let Ok(length @ 1..) = output.try_read(part.get_mut(..rest).unwrap_or_default()) {
        tail.push(part.get(..length).unwrap_or_default());
        rest -= length;
    }
    critical(match ended {
        None => STOPS.to_owned(),
        Some(_) => timed_out(plan.timeout, tail),
    })
}

/// unsu text
pub(crate) const STOPS: &str = "the agent stops";

/// The program of `args`, and the reading end of its output, or what a check says of it (`checks.md` §6.2).
async fn start(args: &[String]) -> Result<(Group, Receiver), String> {
    let program = args.first().map(|p| short(p)).unwrap_or_default();
    let failed = |e: io::Error| {
        let is_path = program.contains('/');
        match e.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied if !is_path => {
                format!("exec: {program:?}: executable file not found in $PATH")
            }
            _ => format!("fork/exec {program}: {}", system(&e)),
        }
    };
    let args = args.to_vec();
    // The start of a program waits for the disk that it is on. If nobody waits for this any more, the group is
    // dropped as soon as it is there.
    let started = tokio::task::spawn_blocking(move || {
        let (reader, writer) = io::pipe()?;
        let group = Group::start(&args, writer)?;
        let reader = Receiver::from_owned_fd(OwnedFd::from(reader))?;
        Ok((group, reader))
    });
    let started = started.await.map_err(io::Error::other);
    started.flatten().map_err(failed)
}
