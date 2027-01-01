//! The border between what runs a check and who wants to know.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::{Instant, timeout};
use tokio_util::task::AbortOnDropHandle;
use tracing::{error, warn};

use crate::docker::Docker;
use crate::script::Scripts;
use crate::tls::Connector;
use crate::{
    Net, OUTPUT_MAX, Plan, Probe, State, Status, TlsFiles, grpc, h2ping, http, script, tcp, udp,
};

/// The most programs and Docker runs at once (ruling M11-Q13).
const PROGRAMS: usize = 64;

/// Runs a plan once and always comes back, within its timeout: with what the target said, or why it
/// could not be asked.
///
/// A run of a network probe can be dropped at any time; its connection is closed then. **A run of a
/// script ([`Plan::is_script`]) is not dropped before its end**: that kills its program, and Docker goes on
/// with one that nobody knows. Who does not want the result any more throws it away (ruling M11-Q5).
/// No type says so.
pub trait Runs: Send + Sync {
    /// One run of `plan`.
    fn run<'a>(&'a self, plan: &'a Plan) -> Pin<Box<dyn Future<Output = State> + Send + 'a>>;
}

/// Runs checks for real.
///
/// **It runs what it is given**: a [`Plan`] with a script starts that program with the rights and the whole
/// environment of the agent. Whether scripts are allowed, and who may define them, is asked before (ruling
/// M11-Q10).
pub struct Runner {
    net: Arc<dyn Net>,
    /// Each run takes the one of its beginning.
    tls: RwLock<Arc<Connector>>,
    docker: Docker,
    scripts: Scripts,
    /// The most bytes of an output that are kept.
    output_max: usize,
    /// Whether none is kept.
    discards: AtomicBool,
    /// Whether the agent stops. Each run of a program has a receiver until its group has ended.
    stops: watch::Sender<bool>,
}

impl Runner {
    /// Reads the certificates of the system, unless `tls` has others, and `DOCKER_HOST` of the environment.
    ///
    /// # Errors
    /// A CA, a certificate or a key that is none.
    pub fn new(net: Arc<dyn Net>, tls: TlsFiles) -> io::Result<Self> {
        let tls = Connector::new(tls)?;
        let host = std::env::var("DOCKER_HOST").unwrap_or_default();
        Ok(Self {
            net,
            tls: RwLock::new(Arc::new(tls)),
            docker: Docker::new(&host),
            scripts: Scripts::default(),
            output_max: OUTPUT_MAX,
            discards: AtomicBool::new(false),
            stops: watch::Sender::new(false),
        })
    }

    /// With this instead of `DOCKER_HOST`.
    #[must_use]
    pub fn docker_host(mut self, host: &str) -> Self {
        self.docker = Docker::new(host);
        self
    }

    /// Keeps so many bytes of an output at most, instead of [`OUTPUT_MAX`]; those of Docker checks stay as they
    /// are (`checks.md` §7).
    #[must_use]
    pub fn output_max(mut self, bytes: usize) -> Self {
        self.output_max = bytes;
        self
    }

    /// Whether the runs from now on have no output, but for their status (agent-operations.md §14).
    pub fn discard(&self, all: bool) {
        self.discards.store(all, Ordering::Relaxed);
    }

    /// The most bytes of an output of `plan`: the smaller number counts (agent-operations.md §14).
    fn most(&self, plan: &Plan) -> usize {
        match plan.output_max {
            0 => self.output_max,
            own => own.min(self.output_max),
        }
    }

    /// Uses `tls` for each run from now on (ruling M13-Q13).
    pub fn replace_tls(&self, tls: Connector) {
        *self.tls.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(tls);
    }

    /// Kills the groups of all scripts that run, and waits at most 1 s for their end; none starts after it.
    /// Nobody has to poll their runs meanwhile. One that is dropped kills its group too, but not if the runtime
    /// is forgotten.
    pub async fn stop(&self) {
        self.stops.send_replace(true);
        let ended = async {
            self.stops.closed().await;
            // A program that hangs is there longer than its run.
            self.scripts.ended().await;
        };
        let ended = timeout(Duration::from_secs(1), ended).await;
        if ended.is_err() {
            // unsu text
            warn!("not all programs of checks have ended");
        }
    }
}

impl Runs for Runner {
    fn run<'a>(&'a self, plan: &'a Plan) -> Pin<Box<dyn Future<Output = State> + Send + 'a>> {
        let net = &*self.net;
        let deadline = Instant::now() + plan.timeout;
        let tls = Arc::clone(&self.tls.read().unwrap_or_else(PoisonError::into_inner));
        let most = self.most(plan);
        let run: Pin<Box<dyn Future<Output = State> + Send + 'a>> = match &plan.probe {
            Probe::Http { .. } => {
                Box::pin(async move { http::run(net, &tls, plan, most, deadline).await })
            }
            Probe::Tcp { addr, tls: how } => {
                Box::pin(async move { tcp::run(net, &tls, addr, how.as_ref(), deadline).await })
            }
            Probe::Udp { addr } => Box::pin(udp::run(net, addr, deadline)),
            Probe::Grpc { addr, tls: how } => {
                Box::pin(async move { grpc::run(net, &tls, addr, how.as_ref(), deadline).await })
            }
            Probe::H2Ping { addr, tls: how } => {
                Box::pin(async move { h2ping::run(net, &tls, addr, how.as_ref(), deadline).await })
            }
            Probe::Script { args } => Box::pin(async move {
                let (scripts, stops) = (self.scripts.clone(), self.stops.subscribe());
                let run = script::run(scripts, args.clone(), (plan.timeout, most), deadline, stops);
                // A task of its own: it holds the program to its timeout, and hears that the agent stops, also
                // if nobody polls this.
                let ended = AbortOnDropHandle::new(tokio::spawn(run)).await;
                ended.unwrap_or_else(|e| {
                    // unsu texts
                    error!("the run of a script was lost: {e}");
                    State {
                        status: Status::Critical,
                        output: "the run is lost".to_owned(),
                    }
                })
            }),
            Probe::Docker { container, args } => {
                let mut stops = self.stops.subscribe();
                Box::pin(async move {
                    tokio::select! {
                        biased;
                        _ = stops.wait_for(|stops| *stops) => State {
                            status: Status::Critical,
                            output: script::STOPS.to_owned(),
                        },
                        state = self.docker.run(net, container, args, plan, deadline) => state,
                    }
                })
            }
        };
        if !self.discards.load(Ordering::Relaxed) {
            return run;
        }
        Box::pin(async move {
            State {
                output: String::new(),
                ..run.await
            }
        })
    }
}

/// How many runs there may be at once (ruling M11-Q13). [`Runner`] does not ask: who starts a run takes a
/// place before, as the timeout counts from its start, and keeps it until the end.
#[derive(Clone)]
pub struct Places {
    network: Arc<Semaphore>,
    programs: Arc<Semaphore>,
}

/// The place of one run, free again when it is dropped.
pub struct Place {
    _permit: Option<OwnedSemaphorePermit>,
}

impl Places {
    /// `network` places for probes of the network, and 64 for programs. A run of a probe can have
    /// [`SOCKETS`](crate::SOCKETS) open, so a quarter of the open files is `files / 4 / SOCKETS` places.
    #[must_use]
    pub fn new(network: usize) -> Self {
        Self {
            network: Arc::new(Semaphore::new(network)),
            programs: Arc::new(Semaphore::new(PROGRAMS)),
        }
    }

    /// Waits for a place for a run of `plan`; who came first gets it first.
    pub async fn take(&self, plan: &Plan) -> Place {
        let places = if plan.is_script() {
            &self.programs
        } else {
            &self.network
        };
        // It is never closed.
        Place {
            _permit: Arc::clone(places).acquire_owned().await.ok(),
        }
    }
}

#[cfg(any(test, feature = "test"))]
pub use fixed::{Answer, End, Fixed, Ran};

#[cfg(any(test, feature = "test"))]
mod fixed {
    use std::pin::Pin;
    use std::sync::{Mutex, MutexGuard, PoisonError};
    use std::time::Duration;

    use kiyome_core::Env;

    use super::Runs;
    use crate::{Plan, State};

    /// What a run of [`Fixed`] comes to.
    pub enum Answer {
        /// This state, after so long.
        After(Duration, State),
        /// Nothing, ever: no runner does this, as each has a timeout.
        Never,
    }

    /// The end of a run.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum End {
        /// It still runs.
        Runs,
        /// It gave its state at this time.
        Gave(Duration),
        /// It was dropped at this time: for a script that is a fault, see [`Runs`].
        Dropped(Duration),
    }

    /// A run of [`Fixed`]. Times are those of [`Env::clock`], monotonic.
    #[derive(Clone)]
    pub struct Ran {
        /// What was run.
        pub plan: Plan,
        /// When it began.
        pub began: Duration,
        /// Its end.
        pub end: End,
    }

    type Script = dyn FnMut(&Plan) -> Answer + Send;

    /// For tests of who runs checks: asks nobody, and answers as the test says.
    pub struct Fixed {
        env: Env,
        script: Mutex<Box<Script>>,
        runs: Mutex<Vec<Ran>>,
    }

    fn lock<T: ?Sized>(what: &Mutex<T>) -> MutexGuard<'_, T> {
        what.lock().unwrap_or_else(PoisonError::into_inner)
    }

    impl Fixed {
        /// `script` is asked at the start of each run.
        pub fn new(env: Env, script: impl FnMut(&Plan) -> Answer + Send + 'static) -> Self {
            Self {
                env,
                script: Mutex::new(Box::new(script)),
                runs: Mutex::default(),
            }
        }

        /// Notes a run, and gives its place.
        fn begin(&self, plan: &Plan) -> usize {
            let began = self.env.clock().monotonic();
            let mut runs = lock(&self.runs);
            runs.push(Ran {
                plan: plan.clone(),
                began,
                end: End::Runs,
            });
            runs.len() - 1
        }

        /// All runs until now, in the order in which they began.
        #[must_use]
        pub fn runs(&self) -> Vec<Ran> {
            lock(&self.runs).clone()
        }
    }

    /// Notes how a run ends, whoever ends it.
    struct Run<'a> {
        fixed: &'a Fixed,
        at: usize,
        gave: bool,
    }

    impl Drop for Run<'_> {
        fn drop(&mut self) {
            let now = self.fixed.env.clock().monotonic();
            let end = if self.gave {
                End::Gave(now)
            } else {
                End::Dropped(now)
            };
            if let Some(ran) = lock(&self.fixed.runs).get_mut(self.at) {
                ran.end = end;
            }
        }
    }

    impl Runs for Fixed {
        fn run<'a>(&'a self, plan: &'a Plan) -> Pin<Box<dyn Future<Output = State> + Send + 'a>> {
            Box::pin(async move {
                let clock = self.env.clock();
                let mut run = Run {
                    fixed: self,
                    at: self.begin(plan),
                    gave: false,
                };
                let answer = lock(&self.script)(plan);
                let Answer::After(late, state) = answer else {
                    return std::future::pending().await;
                };
                if !late.is_zero() {
                    clock.sleep(late).await;
                }
                run.gave = true;
                state
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use kiyome_core::Env;

    use super::*;
    use crate::{Probe, Status, System};

    const S: Duration = Duration::from_secs(1);

    fn plan(name: &str) -> Plan {
        let probe = Probe::Script {
            args: vec![name.to_owned()],
        };
        Plan::new(probe, S, S, 0)
    }

    /// Answers `late` after 3 s, `now` at once with the number of the run, and any other never.
    fn fixed() -> Arc<Fixed> {
        let (mut n, env) = (0, Env::system().unwrap());
        Arc::new(Fixed::new(env, move |plan| {
            n += 1;
            let output = n.to_string();
            let state = State {
                status: Status::Warning,
                output,
            };
            if *plan == self::plan("late") {
                Answer::After(3 * S, state)
            } else if *plan == self::plan("now") {
                Answer::After(Duration::ZERO, state)
            } else {
                Answer::Never
            }
        }))
    }

    // req: CHK-001
    #[tokio::test(start_paused = true)]
    async fn a_fixed_run_answers_by_its_plan() {
        // Through the trait, as the agent has it.
        let fixed = fixed();
        let runs: Arc<dyn Runs> = fixed.clone();
        let began = tokio::time::Instant::now();
        assert_eq!(runs.run(&plan("now")).await.output, "1");
        assert_eq!(runs.run(&plan("now")).await.output, "2");
        assert_eq!(began.elapsed(), Duration::ZERO);
        let state = runs.run(&plan("late")).await;
        assert!(
            state
                == State {
                    status: Status::Warning,
                    output: "3".to_owned()
                }
        );
        assert_eq!(began.elapsed(), 3 * S);
        assert!(fixed.runs()[2].plan == plan("late"));
    }

    // req: CHK-001 (ruling M11-Q11)
    #[tokio::test]
    async fn stop_waits_for_a_program_that_hangs() {
        let mut runner = Runner::new(Arc::new(System::default()), TlsFiles::default()).unwrap();
        let (end, gate) = std::sync::mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(gate);
        runner.scripts = Scripts::with_spawn(move |_, _| {
            let _ = gate.lock().unwrap().recv();
            Err(io::ErrorKind::NotFound.into())
        });
        let hangs = Plan::new(plan("x").probe, S, S / 100, 0);
        runner.run(&hangs).await;
        // The run is over, and nobody else would tell of the program.
        let began = Instant::now();
        runner.stop().await;
        assert!(began.elapsed() >= S);
        drop(end);
        let ended = timeout(10 * S, runner.scripts.ended()).await;
        ended.expect("it is still there");
        let began = Instant::now();
        runner.stop().await;
        assert!(began.elapsed() < S);
    }

    // req: CHK-001 (ruling M11-Q13)
    #[tokio::test(start_paused = true)]
    async fn programs_and_the_network_have_places_of_their_own() {
        let places = Places::new(2);
        let (script, udp) = (
            plan("x"),
            Probe::Udp {
                addr: String::new(),
            },
        );
        let udp = Plan::new(udp, S, S, 0);
        let full = async |plan| {
            let wait = tokio::time::timeout(S, places.take(plan));
            wait.await.is_err()
        };
        let one = places.take(&udp).await;
        let _two = places.take(&udp).await;
        assert!(full(&udp).await);
        let mut programs = Vec::new();
        for _ in 0..64 {
            assert!(!full(&script).await);
            programs.push(places.take(&script).await);
        }
        assert!(full(&script).await);
        drop(one);
        assert!(!full(&udp).await && full(&script).await);
    }

    // req: CHK-001 (ruling M11-Q5)
    #[tokio::test(start_paused = true)]
    async fn a_fixed_run_notes_its_end() {
        let fixed = fixed();
        fixed.run(&plan("now")).await;
        let hung = tokio::spawn({
            let fixed = Arc::clone(&fixed);
            async move { fixed.run(&plan("hangs")).await }
        });
        tokio::time::sleep(1000 * S).await;
        let ends = || fixed.runs().iter().map(|r| r.end).collect::<Vec<_>>();
        assert!(matches!(ends()[..], [End::Gave(_), End::Runs]));
        hung.abort();
        assert!(hung.await.is_err());
        assert!(matches!(ends()[..], [End::Gave(_), End::Dropped(_)]));
    }
}
