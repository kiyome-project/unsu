//! `unsu agent` as a process on loopback, for the tests of the binary.
#![allow(dead_code)] // each test crate uses a different part

use std::fs;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

pub use crate::support::ports;

/// The most anything here is waited for.
pub const BOUND: Duration = Duration::from_secs(60);

/// What a server and a client agent say once they run.
const STARTED: [&str; 2] = ["unsu server started", "unsu client started"];

/// An `unsu agent`, killed when it goes out of scope.
pub struct Agent {
    pub child: Child,
    pub stdout: Arc<Mutex<Vec<u8>>>,
    pub stderr: Arc<Mutex<Vec<u8>>>,
    /// Of the RPC, the LAN, the WAN, the HTTP API and DNS.
    pub ports: [u16; 5],
}

impl Drop for Agent {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn unsu() -> Command {
    let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
    // One worker: a start that blocks its thread must not hold up a signal.
    cmd.arg("agent").env("TOKIO_WORKER_THREADS", "1");
    cmd
}

/// `unsu agent` with `args`, in which `HTTP_PORT` is that of the HTTP API, on loopback `ports`.
pub fn command(ports: [u16; 5], args: &[&str], tmp: &Path) -> Command {
    with_flags(unsu(), ports, args, tmp)
}

/// `cmd`, an `agent` command, as [`command`].
pub fn with_flags(mut cmd: Command, ports: [u16; 5], args: &[&str], tmp: &Path) -> Command {
    let http = ports[3].to_string();
    cmd.args(["-bind=127.0.0.1", "-advertise=127.0.0.1", "-node=n1"])
        .arg(format!("-server-port={}", ports[0]))
        .arg(format!("-serf-lan-port={}", ports[1]))
        .arg(format!("-serf-wan-port={}", ports[2]))
        .arg(format!("-http-port={http}"))
        .arg(format!("-dns-port={}", ports[4]))
        .args(args.iter().map(|a| a.replace("HTTP_PORT", &http)))
        .env("TMPDIR", tmp)
        .stdin(Stdio::null());
    cmd
}

/// The fields of each TCP socket of this host (`proc_net_tcp(5)`, Linux).
pub fn tcp_sockets() -> Vec<Vec<String>> {
    let tables = ["/proc/net/tcp", "/proc/net/tcp6"];
    let tables = tables.map(|t| fs::read_to_string(t).unwrap_or_default());
    let lines = tables.iter().flat_map(|t| t.lines().skip(1));
    let fields = |l: &str| l.split_whitespace().map(str::to_owned).collect();
    lines.map(fields).collect()
}

/// Collects what `from` gives, until it ends.
pub fn collect(mut from: impl std::io::Read + Send + 'static) -> Arc<Mutex<Vec<u8>>> {
    let all = Arc::<Mutex<Vec<u8>>>::default();
    let to = Arc::clone(&all);
    std::thread::spawn(move || {
        let mut buf = [0; 4096];
        while let Ok(n @ 1..) = from.read(&mut buf) {
            to.lock().unwrap().extend(&buf[..n]);
        }
    });
    all
}

/// Whether the process `pid` runs. One that has ended and that nobody has asked for yet does not.
pub fn runs(pid: &str) -> bool {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    // proc(5): the state comes after the name in brackets.
    stat.rsplit_once(") ")
        .is_some_and(|(_, s)| !s.starts_with('Z'))
}

pub fn wait_until(what: &str, bound: Duration, mut cond: impl FnMut() -> bool) {
    let end = Instant::now() + bound;
    while !cond() {
        assert!(Instant::now() < end, "not within {bound:?}: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

impl Agent {
    /// `unsu agent` with `args` on loopback `ports`.
    pub fn spawn(ports: [u16; 5], args: &[&str], tmp: &Path) -> Self {
        Self::run(command(ports, args, tmp), ports)
    }

    /// `cmd`, which has `ports`.
    pub fn run(mut cmd: Command, ports: [u16; 5]) -> Self {
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self {
            stdout: collect(child.stdout.take().unwrap()),
            stderr: collect(child.stderr.take().unwrap()),
            child,
            ports,
        }
    }

    /// Starts an agent with `args`, on other ports when one was taken meanwhile, and waits until it
    /// says that it has started.
    pub fn start(args: &[&str], tmp: &Path) -> Self {
        Self::start_as(|ports| command(ports, args, tmp))
    }

    /// As [`Agent::start`], with the command that `of` gives for the ports.
    pub fn start_as(of: impl Fn([u16; 5]) -> Command) -> Self {
        for _ in 0..20 {
            let ports = ports();
            let mut agent = Self::run(of(ports), ports);
            wait_until("the start", BOUND, || {
                agent.has_started() || agent.exited().is_some()
            });
            if agent.has_started() {
                return agent;
            }
            let log = agent.ended().1;
            assert!(log.contains("Address already in use"), "{log}");
        }
        panic!("no free port");
    }

    pub fn log(&self) -> String {
        String::from_utf8(self.stderr.lock().unwrap().clone()).unwrap()
    }

    pub fn has(&self, text: &str) -> bool {
        self.log().contains(text)
    }

    pub fn has_started(&self) -> bool {
        STARTED.iter().any(|s| self.has(s))
    }

    pub fn exited(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().unwrap()
    }

    /// Waits for the end; the exit code, and the whole log. Nothing is ever on stdout.
    pub fn ended(&mut self) -> (Option<i32>, String) {
        wait_until("the end", BOUND, || self.exited().is_some());
        let code = self.exited().unwrap().code();
        // The threads that collect hold the other handle until the pipe is empty.
        wait_until("the log", BOUND, || {
            Arc::strong_count(&self.stderr) == 1 && Arc::strong_count(&self.stdout) == 1
        });
        assert_eq!(*self.stdout.lock().unwrap(), b"");
        (code, self.log())
    }

    pub fn http_addr(&self) -> String {
        format!("127.0.0.1:{}", self.ports[3])
    }

    pub fn dns_addr(&self) -> String {
        format!("127.0.0.1:{}", self.ports[4])
    }

    /// The value of `field` in the line of the start.
    pub fn started(&self, field: &str) -> String {
        let log = self.log();
        let line = log
            .lines()
            .find(|l| STARTED.iter().any(|s| l.contains(s)))
            .unwrap();
        let (_, value) = line.split_once(&format!(" {field}=")).unwrap();
        value
            .split(' ')
            .next()
            .unwrap()
            .trim_matches('"')
            .to_owned()
    }

    pub fn signal(&self, s: Signal) {
        kill(Pid::from_raw(self.child.id().cast_signed()), s).unwrap();
    }

    /// How many TCP ports the process listens on (proc(5), Linux).
    pub fn listening(&self) -> usize {
        // Refused for one that has ended, as on a port that was taken.
        let Ok(fds) = fs::read_dir(format!("/proc/{}/fd", self.child.id())) else {
            return 0;
        };
        let links = fds.filter_map(|fd| fs::read_link(fd.unwrap().path()).ok());
        let own: Vec<String> = links.map(|l| l.display().to_string()).collect();
        let listens = |s: &Vec<String>| s[3] == "0A" && own.contains(&format!("socket:[{}]", s[9]));
        tcp_sockets().iter().filter(|s| listens(s)).count()
    }
}
