//! A reload: the config files are read again, and what can change in a running agent does, all of it or nothing
//! (agent-operations.md §7; rulings M13-Q1 to Q4 and Q13).

use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use kiyome_core::Env;
use rustls::ServerConfig;
use tokio::sync::{Mutex, Semaphore, watch};
use tokio::time::timeout;
use tracing::level_filters::LevelFilter;
use tracing::warn;
use unsu_agent::{Own, Watched, Watches, check_watches};
use unsu_checks::{Connector, Runner};
use unsu_config::{Config, Live, Loaded, RpcTls, Sources, https_tls, rpc_tls};
use unsu_dns::Dns;

use crate::agent::{Options, checks_files, configure, report};
use crate::logging::{self, Log};

/// The most that the config files take (unsu value): a pipe or a dead network drive never answers.
const READ: Duration = Duration::from_secs(10);

/// What an agent was started with, and all that a reload changes of it.
pub(crate) struct Reload {
    pub(crate) sources: Sources,
    /// The data directory of `-dev`.
    pub(crate) dev: Option<PathBuf>,
    pub(crate) node_id: u128,
    pub(crate) env: Env,
    /// What is in effect.
    pub(crate) config: Live<Config>,
    pub(crate) own: unsu_agent::Agent,
    pub(crate) watches: Watches,
    pub(crate) rpc: Option<RpcTls>,
    pub(crate) https: Option<Live<ServerConfig>>,
    pub(crate) dns: Dns,
    pub(crate) checks: Arc<Runner>,
    pub(crate) log: Log,
    /// The thread that reads, which can hang.
    pub(crate) reader: Arc<Semaphore>,
}

/// New files, with all that can fail done.
struct Built {
    loaded: Loaded,
    config: Arc<Config>,
    /// The keys that differ and do not change.
    restart: Vec<&'static str>,
    rpc: Option<RpcTls>,
    https: Option<Arc<ServerConfig>>,
    checks: Connector,
    watches: Vec<Watched>,
    /// Those of the watches.
    warnings: Vec<String>,
    level: LevelFilter,
}

impl Reload {
    /// Reads the files and puts them into effect.
    ///
    /// # Errors
    /// An agent would not start with them, and nothing changed.
    pub(crate) async fn run(self: Arc<Self>) -> Result<(), String> {
        let (reload, reader) = (Arc::clone(&self), Arc::clone(&self.reader));
        let built = async move {
            // So one thread hangs at most, however often somebody asks. It is never closed.
            let turn = reader.acquire_owned().await;
            let built = tokio::task::spawn_blocking(move || {
                let _turn = turn;
                reload.build()
            });
            // unsu text
            built
                .await
                .map_err(|_| "unsu: the config was not read".to_owned())?
        };
        let built = timeout(READ, built).await;
        // unsu text
        let late = |_| {
            format!(
                "unsu: the config files were not read within {}s",
                READ.as_secs()
            )
        };
        let mut new = built.map_err(late)??;
        let definitions = std::mem::take(&mut new.loaded.definitions);
        let own = Own::new(&new.config, self.node_id);
        let discards = new.config.discard_check_output;
        let replaced = self.own.replace_files(definitions, own, discards).await;
        replaced.map_err(|e| e.to_string())?;
        // From here on nothing fails.
        if let (Some(live), Some(new)) = (&self.rpc, &new.rpc) {
            live.replace(new);
        }
        if let (Some(live), Some(new)) = (&self.https, new.https) {
            live.set(new);
        }
        self.checks.replace_tls(new.checks);
        self.checks.discard(new.config.discard_check_output);
        self.dns.replace(Arc::clone(&new.config));
        self.config.set(new.config);
        self.watches.replace(new.watches);
        self.log.set_level(new.level);
        report(&new.loaded);
        for warning in new.warnings {
            warn!("{warning}");
        }
        if !new.restart.is_empty() {
            // ruling: M13-Q4
            warn!("these settings need a restart: {}", new.restart.join(", "));
        }
        Ok(())
    }

    /// Reads the files and looks at all that a start looks at, but for the definitions. It blocks.
    fn build(&self) -> Result<Built, String> {
        let text = |e: &dyn std::fmt::Display| e.to_string();
        let mut loaded = configure(&self.sources, self.dev.clone())?;
        let level = logging::level(&loaded.config.log_level)?;
        let watches = check_watches(std::mem::take(&mut loaded.watches));
        // `events.md` §3.5
        let (watches, warnings) =
            watches.map_err(|why| format!("Failed reloading watches: {why}"))?;
        let new = Arc::new(loaded.config.clone());
        let opts = Options::from_config(&new, &self.env).map_err(|e| format!("{e:#}"))?;
        let has_https = https_tls(&new).map_err(|e| text(&e))?.is_some();
        Dns::check(&new).map_err(|e| text(&e))?;
        let (config, restart) = self.config.now().reloaded(&new);
        // Of what is in effect then. Where TLS comes or goes it is that of the start, whose files may be gone.
        let rpc = if self.rpc.is_some() && opts.rpc_tls().is_some() {
            rpc_tls(&config).map_err(|e| text(&e))?
        } else {
            None
        };
        let https = if self.https.is_some() && has_https {
            https_tls(&config).map_err(|e| text(&e))?
        } else {
            None
        };
        let checks = checks_files(&config).map_err(|e| text(&e))?;
        let checks =
            Connector::new(checks).map_err(|e| format!("tls.defaults, for checks: {e}"))?;
        Ok(Built {
            loaded,
            config: Arc::new(config),
            restart,
            rpc,
            https,
            checks,
            watches,
            warnings,
            level,
        })
    }
}

type Ended = watch::Receiver<Option<Result<(), String>>>;

/// One reload runs, and all who ask meanwhile get one more, as the files can have changed since it read them
/// (ruling M13-Q3).
#[derive(Default)]
pub(crate) struct Turns {
    /// The one that has not begun.
    next: StdMutex<Option<Ended>>,
    running: Mutex<()>,
}

impl Turns {
    fn next(&self) -> std::sync::MutexGuard<'_, Option<Ended>> {
        self.next.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The result of a run that begins after this was called: of `run`, or of that of somebody else. It goes
    /// to its end, also if nobody waits for it any more.
    pub(crate) async fn ask<F>(
        self: &Arc<Self>,
        run: impl FnOnce() -> F + Send + 'static,
    ) -> Result<(), String>
    where
        F: Future<Output = Result<(), String>> + Send,
    {
        let mut ended = {
            let next = &mut *self.next();
            if let Some(ended) = next {
                ended.clone()
            } else {
                let (tell, ended) = watch::channel(None);
                let turns = Arc::clone(self);
                tokio::spawn(async move {
                    let _running = turns.running.lock().await;
                    *turns.next() = None;
                    tell.send_replace(Some(run().await));
                });
                next.insert(ended).clone()
            }
        };
        let ended = ended.wait_for(Option::is_some).await;
        let ended = ended.ok().and_then(|ended| ended.clone());
        // unsu text
        ended.unwrap_or_else(|| Err("unsu: the reload was lost".to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    // req: ARC-6 (ruling M13-Q3)
    #[tokio::test(start_paused = true)]
    async fn twenty_at_once_run_twice() {
        let (turns, runs) = (Arc::new(Turns::default()), Arc::new(AtomicUsize::new(0)));
        // What the files have.
        let file = Arc::new(AtomicUsize::new(0));
        let ask = || {
            let (turns, runs, file) = (Arc::clone(&turns), Arc::clone(&runs), Arc::clone(&file));
            tokio::spawn(async move {
                let run = move || async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    let read = file.load(Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    Err(read.to_string())
                };
                turns.ask(run).await
            })
        };
        let first = ask();
        tokio::time::sleep(Duration::from_millis(500)).await;
        // Written while a reload runs: all of them have it.
        file.store(7, Ordering::SeqCst);
        let more: Vec<_> = (0..19).map(|_| ask()).collect();
        // Who does not wait for the answer does not end it.
        more[0].abort();
        assert_eq!(first.await.unwrap(), Err("0".to_owned()));
        for (i, one) in more.into_iter().enumerate() {
            if i > 0 {
                assert_eq!(one.await.unwrap(), Err("7".to_owned()));
            }
        }
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(ask().await.unwrap(), Err("7".to_owned()));
        assert_eq!(runs.load(Ordering::SeqCst), 3);
    }
}
