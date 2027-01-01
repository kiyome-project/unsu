//! What the API asks of this process: to leave the cluster and end, to reload, and its log.

use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::watch;
use tracing::{error, info};
use unsu_cli::io::printable;
use unsu_http::{Feed, Operate, Refused};

use crate::logging::{self, Busy, Form};
use crate::reload::{Reload, Turns};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Runs,
    /// Somebody asked for the leave.
    Asked,
    /// The gossip pools are left.
    Left,
}

/// The process, for the API and for what runs the agent.
#[derive(Clone)]
pub(crate) struct Process {
    reload: Arc<Reload>,
    turns: Arc<Turns>,
    stage: watch::Sender<Stage>,
}

impl Process {
    pub(crate) fn new(reload: Reload) -> Self {
        Self {
            reload: Arc::new(reload),
            turns: Arc::default(),
            stage: watch::Sender::new(Stage::Runs),
        }
    }

    fn runs(&self) -> Result<(), String> {
        if *self.stage.borrow() == Stage::Runs {
            return Ok(());
        }
        // unsu text
        Err("unsu: the agent leaves its cluster, so nothing is reloaded".to_owned())
    }

    async fn reaches(&self, stage: Stage) {
        // `self` has a sender, so it is never closed.
        let _ = self.stage.subscribe().wait_for(|s| *s == stage).await;
    }

    /// Done once somebody asked for the leave.
    pub(crate) async fn asked(&self) {
        self.reaches(Stage::Asked).await;
    }

    /// The pools are left: who asked gets his answer.
    pub(crate) fn left(&self) {
        self.stage.send_replace(Stage::Left);
    }
}

impl Operate for Process {
    fn leave(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.stage.send_if_modified(|stage| {
            let first = *stage == Stage::Runs;
            if first {
                *stage = Stage::Asked;
            }
            first
        });
        Box::pin(self.reaches(Stage::Left))
    }

    // ruling: M13-Q3
    fn reload(&self) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        let process = self.clone();
        Box::pin(async {
            self.runs()?;
            let run = || async move {
                // It can have waited for another one.
                process.runs()?;
                // unsu texts
                info!("reloading the config");
                let done = process.reload.run().await;
                match &done {
                    Ok(()) => info!("the config is reloaded"),
                    Err(why) => error!(
                        "the reload failed, and nothing has changed: {}",
                        printable(why)
                    ),
                }
                done
            };
            self.turns.ask(run).await
        })
    }

    fn monitor(&self, level: &str, json: bool) -> Result<Box<dyn Feed>, Refused> {
        let level = logging::level(level).map_err(|_| Refused::Level)?;
        let form = if json { Form::Json } else { Form::Text };
        let lines = self.reload.log.monitor(level, form);
        Ok(Box::new(lines.map_err(|Busy| Refused::Busy)?))
    }
}
