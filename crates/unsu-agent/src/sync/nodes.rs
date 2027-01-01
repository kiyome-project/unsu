//! The questions to the servers about the nodes of aliases (`checks.md` §8; ruling M11-Q15).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;
use tokio_util::sync::{CancellationToken, DropGuard};
use unsu_rpc::{NO_SERVERS, Request};
use unsu_state::fold;
use unsu_structs::{IndexedHealthChecks, IndexedNodeServices, NodeSpecificRequest};

use super::{Agent, State};
use crate::alias::{self, Node};
use crate::client::GONE;
use crate::{Change, Local};

/// How long a server may keep a question open, and how old its answer may be (`checks.md` §8).
const WAITS: i64 = 60_000_000_000;
const MAX_STALE: i64 = 15_000_000_000;

/// The least time from an answer to the next question about the node (unsu value).
const LEAST: Duration = Duration::from_millis(100);

/// The least time to the next question after one that failed, and the most on top (unsu values).
const AGAIN: Duration = Duration::from_secs(1);

/// One task for each node, by [`fold`]ed name. It ends with its entry.
#[derive(Default)]
pub(super) struct Nodes(HashMap<String, (Arc<Notify>, DropGuard)>);

impl Agent {
    /// Makes the questions agree with the aliases, of which `change` has the new ones.
    pub(super) fn follow_nodes(&self, state: &mut State, change: &Change) {
        let tasks = &mut state.nodes.0;
        let nodes = state.local.alias_nodes();
        tasks.retain(|node, _| nodes.contains_key(node));
        for check in change.checks.values().flatten() {
            if let Some(node) = alias::node_of(check)
                && let Some((again, _)) = tasks.get(&fold(node))
            {
                // It needs an answer, too.
                again.notify_one();
            }
        }
        for (key, name) in nodes {
            tasks.entry(key.clone()).or_insert_with(|| {
                let (again, stop) = (Arc::new(Notify::new()), CancellationToken::new());
                let (agent, asks) = (self.clone(), Arc::clone(&again));
                let ends = stop.clone();
                tokio::spawn(async move {
                    let asks = Box::pin(agent.ask_about(&key, &name, &asks));
                    ends.run_until_cancelled(asks).await;
                });
                (again, stop.drop_guard())
            });
        }
    }

    /// Asks about the node `name` again and again, or at once if `again` says so. Never ends.
    async fn ask_about(&self, key: &str, name: &str, again: &Notify) {
        let mut index = 0;
        let mut alone = None;
        loop {
            let ask = self.look_at(key, name, index);
            let seen = if index == 0 {
                ask.await
            } else {
                tokio::select! {
                    seen = ask => seen,
                    () = again.notified() => {
                        index = 0;
                        continue;
                    }
                }
            };
            let mut wait = LEAST;
            let seen = match seen {
                Ok((new, seen)) => {
                    alone = None;
                    // rpc.md §4: it went back, as after a restore.
                    index = if new < index { 0 } else { new.max(1) };
                    Ok(seen)
                }
                Err(why) => {
                    index = 0;
                    wait = self.drawn(AGAIN, AGAIN);
                    // The client does not wait for a server if it knows none, as before it has joined or after
                    // the last one has left: so this does (ruling M11-Q15).
                    if why == NO_SERVERS || why.ends_with(GONE) {
                        let now = self.now().monotonic;
                        let hold = self.0.cfg.performance.rpc_hold_timeout;
                        if now.saturating_sub(*alone.get_or_insert(now)) < hold {
                            self.0.env.clock().sleep(wait).await;
                            continue;
                        }
                    }
                    Err(why)
                }
            };
            {
                let state = &mut *self.0.state.lock().await;
                let now = self.now();
                let took = state.local.see_node(key, &seen, now);
                self.took(state, took, now);
            }
            self.0.env.clock().sleep(wait).await;
        }
    }

    /// What the servers say of the node once its checks are newer than `index`, and their index.
    async fn look_at(&self, key: &str, name: &str, index: u64) -> Result<(u64, Node), String> {
        let request = |index| {
            Box::new(NodeSpecificRequest {
                datacenter: self.0.cfg.datacenter.clone(),
                node: name.to_owned(),
                allow_stale: true,
                max_stale_duration: MAX_STALE,
                max_query_time: if index == 0 { 0 } else { WAITS },
                min_query_index: index,
                ..NodeSpecificRequest::default()
            })
        };
        let found: IndexedHealthChecks =
            self.ask(Request::HealthNodeChecks(request(index))).await?;
        let mut checks = found.health_checks.unwrap_or_default();
        checks.sort_by(|a, b| a.check_id.cmp(&b.check_id));
        let lacks = |local: &Local| {
            let mut aliases = local.aliases_on(key);
            aliases.any(|(_, c)| alias::lacks(c, &checks))
        };
        let lacks = lacks(&self.0.seen.borrow());
        let services = if lacks {
            let request = Request::CatalogNodeServices(request(0));
            Some(self.ask::<IndexedNodeServices>(request).await?)
        } else {
            None
        };
        let node = Node {
            name: name.to_owned(),
            is_own: fold(&self.0.own.name) == key,
            checks,
            services,
        };
        Ok((found.index, node))
    }
}
