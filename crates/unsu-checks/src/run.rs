//! The border between what runs a check and who wants to know.

use std::pin::Pin;

use crate::{Plan, State};

/// Runs a plan once and always comes back, within its timeout: with what the target said, or why it
/// could not be asked.
///
/// A run of a network probe can be dropped at any time; its connection is closed then. **A run of a
/// script ([`Plan::is_script`]) is not dropped before its end**: its process would be lost, and nobody
/// would hold it to its timeout. Who does not want the result any more throws it away (ruling M11-Q5).
/// No type says so.
pub trait Runs: Send + Sync {
    /// One run of `plan`.
    fn run<'a>(&'a self, plan: &'a Plan) -> Pin<Box<dyn Future<Output = State> + Send + 'a>>;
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
    use crate::{Probe, Status};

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
