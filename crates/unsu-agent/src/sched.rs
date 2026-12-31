//! When the checks of an agent run (`checks.md` §2; rulings M11-Q4, Q5, Q9, Q13).

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, PoisonError, Weak};
use std::time::Duration;

use kiyome_core::{Env, rng::below};
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::warn;
use unsu_checks::{Places, Plan, Runs, State};

use crate::local::{Check, Kind, Run};
use crate::{Change, Scripts};

/// Within which time every check has begun its first run after a start (ruling M11-Q6).
const START: Duration = Duration::from_secs(10);

/// The least interval (`checks.md` §2).
const INTERVAL_MIN: i64 = 1_000_000_000;

/// How often the log has it that runs wait for a place (ruling M11-Q13).
const TELL_EVERY: Duration = Duration::from_secs(60);

/// How many results wait for the agent at most; then the runs wait.
pub(crate) const RESULTS: usize = 1024;

/// The result of a run.
pub struct Ended {
    /// The [`fold`](unsu_state::fold)ed ID of the check.
    pub key: String,
    /// The number of its runner.
    pub generation: u64,
    /// What came of it.
    pub state: State,
}

/// What all runs share.
struct Shared {
    runs: Arc<dyn Runs>,
    places: Places,
    env: Env,
    results: mpsc::Sender<Ended>,
    /// When the log had it last that a run waits.
    told: StdMutex<Option<Duration>>,
}

/// The runner of one check; it ends with this.
struct Task {
    generation: u64,
    /// Held while a script of this ID runs, which goes on to its end when its check is gone.
    script: Arc<Mutex<()>>,
    _stop: DropGuard,
}

/// One task for each check that runs.
pub(crate) struct Scheduler {
    shared: Arc<Shared>,
    scripts: Scripts,
    tasks: HashMap<String, Task>,
    /// [`Task::script`] of checks that are gone, while they may still run.
    left: HashMap<String, Weak<Mutex<()>>>,
}

impl Scheduler {
    /// Without a check yet. The results go to `results`.
    pub(crate) fn new(
        (runs, places): (Arc<dyn Runs>, Places),
        scripts: Scripts,
        env: Env,
        results: mpsc::Sender<Ended>,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                runs,
                places,
                env,
                results,
                told: StdMutex::default(),
            }),
            scripts,
            tasks: HashMap::new(),
            left: HashMap::new(),
        }
    }

    /// Makes the tasks agree with `change`, which was made; doing it twice is no harm. `starts`: these are the
    /// checks that the agent has at its start.
    pub(crate) fn follow(&mut self, change: &Change, starts: bool) {
        self.left.retain(|_, script| script.strong_count() > 0);
        for (key, check) in &change.checks {
            let new = check.as_deref().and_then(|c| self.runner(c));
            let old = self.tasks.get(key);
            if old.map(|t| t.generation) == new.as_ref().map(|r| r.generation) {
                continue;
            }
            // Dropped, it ends, but for a script that runs.
            let old = self.tasks.remove(key).map(|t| t.script);
            let script = old.or_else(|| self.left.remove(key)?.upgrade());
            let (
                Some(check),
                Some(Run {
                    plan, generation, ..
                }),
            ) = (check, new)
            else {
                if let Some(script) = script {
                    self.left.insert(key.clone(), Arc::downgrade(&script));
                }
                continue;
            };
            if check.def.interval < INTERVAL_MIN {
                // checks.md §2
                let id = format!("{:.512}", check.id);
                warn!(check = ?id, minimum_interval = "1s", "check has interval below minimum");
            }
            let script = script.unwrap_or_default();
            let stop = CancellationToken::new();
            let within = if starts {
                plan.interval.min(START)
            } else {
                plan.interval
            };
            let runner = Runner {
                shared: Arc::clone(&self.shared),
                key: key.clone(),
                generation,
                plan,
                script: Arc::clone(&script),
            };
            tokio::spawn(runner.run(within, stop.clone()));
            let task = Task {
                generation,
                script,
                _stop: stop.drop_guard(),
            };
            self.tasks.insert(key.clone(), task);
        }
    }

    /// The runner that `check` should have. Whether its script may run was asked at its registration, but a store
    /// can be older than the config (ruling M11-Q10).
    fn runner(&self, check: &Check) -> Option<Run> {
        let Kind::Run(run) = &check.kind else {
            return None;
        };
        let may = !run.plan.is_script() || self.scripts.allows(check.source);
        may.then(|| run.clone())
    }

    /// Ends all, but for scripts that run.
    pub(crate) fn stop(&mut self) {
        self.tasks.clear();
    }
}

struct Runner {
    shared: Arc<Shared>,
    key: String,
    generation: u64,
    plan: Arc<Plan>,
    script: Arc<Mutex<()>>,
}

impl Runner {
    /// Runs the check for the first time `within` this time, and then an interval after each end.
    async fn run(self, within: Duration, stop: CancellationToken) {
        let env = &self.shared.env;
        let most = u64::try_from(within.as_nanos()).unwrap_or(u64::MAX);
        let mut wait = Duration::from_nanos(below(&**env.rng(), most).unwrap_or_default());
        loop {
            let ready = async {
                env.clock().sleep(wait).await;
                let script = if self.plan.is_script() {
                    Some(self.script.lock().await)
                } else {
                    None
                };
                (script, self.place().await)
            };
            let Some(held) = stop.run_until_cancelled(ready).await else {
                return;
            };
            let run = self.shared.runs.run(&self.plan);
            let state = if self.plan.is_script() {
                run.await
            } else {
                match stop.run_until_cancelled(run).await {
                    Some(state) => state,
                    None => return,
                }
            };
            drop(held);
            let ended = Ended {
                key: self.key.clone(),
                generation: self.generation,
                state,
            };
            let sent = stop.run_until_cancelled(self.shared.results.send(ended));
            if !matches!(sent.await, Some(Ok(()))) {
                return;
            }
            wait = self.plan.interval;
        }
    }

    /// Waits for a place, and says so if that takes longer than the interval.
    async fn place(&self) -> unsu_checks::Place {
        let (place, clock) = (self.shared.places.take(&self.plan), self.shared.env.clock());
        tokio::pin!(place);
        tokio::select! {
            biased;
            place = &mut place => return place,
            () = clock.sleep(self.plan.interval) => {}
        }
        let now = clock.monotonic();
        let is_due = {
            let told = &mut *(self.shared.told.lock()).unwrap_or_else(PoisonError::into_inner);
            let is_due = told.is_none_or(|at| now.saturating_sub(at) >= TELL_EVERY);
            if is_due {
                *told = Some(now);
            }
            is_due
        };
        if is_due {
            let check = format!("{:.512}", self.key);
            // unsu text
            warn!(
                ?check,
                "checks wait longer than their interval for a place to run: too many of them are slow"
            );
        }
        place.await
    }
}

#[cfg(test)]
mod tests;
