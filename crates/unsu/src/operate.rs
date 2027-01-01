//! What the API asks of this process: to leave the cluster and end, and its log.

use std::pin::Pin;

use tokio::sync::watch;
use unsu_http::{Feed, Operate, Refused};

use crate::logging::{self, Busy, Form, Log};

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
    log: Log,
    stage: watch::Sender<Stage>,
}

impl Process {
    pub(crate) fn new(log: Log) -> Self {
        let stage = watch::Sender::new(Stage::Runs);
        Self { log, stage }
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

    fn monitor(&self, level: &str, json: bool) -> Result<Box<dyn Feed>, Refused> {
        let level = logging::level(level).map_err(|_| Refused::Level)?;
        let form = if json { Form::Json } else { Form::Text };
        let lines = self.log.monitor(level, form);
        Ok(Box::new(lines.map_err(|Busy| Refused::Busy)?))
    }
}
