//! The services and checks of an agent, on the disk and in the catalog (AE-001, AGT-003).
//!
//! What may be removed from the catalog is only what this agent does not have. So nothing is removed
//! before the agent has read all of its own ([`Agent::start`]), nor unless both answers of the catalog
//! are whole ([`Remote::read`]) and the leader showed it within [`LOOK_LASTS`], nor while the node has
//! another agent's ID, nor if the agent has the entry by now.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Env, Supervisor, rng::below};
use serde::de::DeserializeOwned;
use tokio::sync::{Mutex, Notify, mpsc, watch};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};
use unsu_checks::{Places, Runs, Status};
use unsu_config::{Config, Live};
use unsu_rpc::{NO_COMMIT, NO_LEADER, NO_SERVERS, Request};
use unsu_server::{Gossip, REQUEST_TOO_LARGE, SHUTDOWN_GRACE, Server, TOO_MANY_VALUES, wait_time};
use unsu_state::fold;
use unsu_structs::go::{self, duration::format_go_signed};
use unsu_structs::{
    DeregisterRequest, EventFireRequest, HealthCheck, NodeSpecificRequest, RegisterRequest,
};

use self::nodes::Nodes;
use crate::events::{Event, Events, encode};
use crate::files;
use crate::local::{OutputMax, Reaped};
use crate::plan::{Op, Own, Remote, Unread, plan};
use crate::sched::{Ended, RESULTS, Scheduler};
use crate::store::{ChangeError, Store, StoreError, Unstored, change};
use crate::{
    Change, Check, Definition, InFile, List, Local, Now, Refusal, Scripts, Source, Target, Upstream,
};

/// The least time from one full sync to the next, and with few members the most on top (`agent.md`
/// §2.3).
const INTERVAL: Duration = Duration::from_secs(60);

/// The least time to the next try after a sync or a write that failed, and the most on top (`agent.md`
/// §2.3, §8.3).
const AGAIN: Duration = Duration::from_secs(15);

/// The least time from finding a server again to the sync, and with few members the most on top
/// (`agent.md` §2.3).
const FOUND: Duration = Duration::from_secs(1);
const FOUND_MORE: Duration = Duration::from_secs(3);

/// How often the states of checks are stored at most (ruling M9-Q7).
const STORE_EVERY: Duration = Duration::from_secs(1);

/// The least time from one sync for the new status or output of a check to the next (ruling M11-Q14).
const SYNC_EVERY: Duration = Duration::from_secs(1);

/// How often the agent looks for services that are critical for too long (`checks.md` §10).
const REAP_EVERY: Duration = Duration::from_secs(30);

/// How often the log has the same trouble again (unsu value).
const TELL_EVERY: Duration = Duration::from_secs(60);

/// How old a stale answer of the catalog may be (`agent.md` §3), in nanoseconds.
const MAX_STALE: i64 = 2_000_000_000;

/// How long after its last write the agent asks only the leader (unsu value). A server that lags has a
/// service still that was removed and is registered again, and then nothing would be written.
const LAGS: Duration = Duration::from_secs(10);

/// How long after the leader showed the catalog it is a ground to remove something (unsu value). Another
/// agent can have taken the node name since.
const LOOK_LASTS: Duration = Duration::from_secs(5);

/// How often in all the two answers about the node are asked for while they do not belong together, and the
/// time between (unsu values).
const READS: usize = 3;
const READ_AGAIN: Duration = Duration::from_millis(200);

/// What the agent has, and all that waits.
struct State {
    local: Local,
    unstored: Unstored,
    /// Of the checks that were beaten without news: when they run out by the store.
    beaten: BTreeMap<String, i64>,
    /// When a new output of a check goes to the catalog (`agent.md` §2.2).
    outputs: BTreeMap<String, Duration>,
    /// The same by time.
    outputs_due: BTreeSet<(Duration, String)>,
    /// When the new states of checks go to the catalog, and the first time at which the next ones may.
    states_due: Option<Duration>,
    next_states: Duration,
    checks: Scheduler,
    nodes: Nodes,
    /// The writes that a server refused, as [`refusal`] calls them, and when they are tried again.
    refused: BTreeMap<Op, Duration>,
    /// The agent has stopped: nothing is changed any more.
    ended: bool,
}

struct Inner {
    upstream: Upstream,
    store: Arc<dyn Store>,
    gossip: Gossip,
    /// That of the start. What a reload changes of it is in `own`.
    cfg: Arc<Config>,
    own: Live<Own>,
    env: Env,
    state: Mutex<State>,
    /// `state.local`, for those that only look.
    seen: watch::Sender<Local>,
    events: Events,
    /// The catalog lacks something.
    due: Notify,
    /// The states of the checks are others, or are to be stored.
    kept: Notify,
    work: Supervisor,
}

/// The services and checks of a running agent of either kind. The disk has a change before it is
/// answered, and the catalog follows. Clones share it.
#[derive(Clone)]
pub struct Agent(Arc<Inner>);

impl Agent {
    /// Reads `store`, adds the `definitions` of the config files, and starts to keep the catalog of
    /// the cluster behind `upstream` in step. `runs` runs the checks, so many at once as there are places.
    ///
    /// # Errors
    /// The store or a definition cannot be used. The agent must not run without them: its first sync
    /// would remove from the catalog what is missing.
    pub async fn start(
        upstream: Upstream,
        store: Arc<dyn Store>,
        definitions: Vec<InFile>,
        (cfg, own): (Arc<Config>, Own),
        gossip: Gossip,
        runs: (Arc<dyn Runs>, Places),
        env: Env,
    ) -> Result<Self, ChangeError> {
        let scripts = Scripts::from(&*cfg);
        let now = Now::of(&**env.clock());
        let from = Arc::clone(&store);
        let saved = tokio::task::spawn_blocking(move || from.load(now)).await;
        let mut local = Local::restore(saved.map_err(|_| StoreError::Stopped)??);
        local.own = fold(&cfg.node_name);
        local.output_max = OutputMax(cfg.check_output_max_size);
        local.discards = cfg.discard_check_output;
        let mut unstored = Unstored::default();
        let (change, warnings) = files::register(&mut local, definitions, scripts, now, true)?;
        unstored.add(&change, true);
        for warning in warnings {
            warn!("{warning}");
        }
        unstored.add(&local.settle(), true);
        let (held, scripts_held) = local.hold_scripts(scripts);
        unstored.add(&held, false);
        let mut aliases = Change {
            urgent: true,
            ..Change::default()
        };
        local.follow_aliases(&mut aliases, now);
        unstored.add(&aliases, false);
        if scripts_held > 0 {
            // unsu text
            warn!(
                checks = scripts_held,
                "stored checks that are scripts do not run, as scripts are disabled on this agent; to enable, \
                 configure 'enable_script_checks' to true"
            );
        }
        unstored.store(&store, &local).await?;
        let (services, checks) = (local.services().count(), local.checks().count());
        // unsu text
        info!(services, checks, "the services and checks of this agent");
        let (results, ended) = mpsc::channel(RESULTS);
        let mut scheduler = Scheduler::new(runs, scripts, env.clone(), results);
        let all = local.all_checks();
        scheduler.follow(&all, true);
        let agent = Self(Arc::new(Inner {
            upstream,
            store,
            gossip,
            cfg,
            own: own.into(),
            env,
            seen: watch::Sender::new(local.clone()),
            state: Mutex::new(State {
                local,
                unstored,
                beaten: BTreeMap::new(),
                outputs: BTreeMap::new(),
                outputs_due: BTreeSet::new(),
                states_due: None,
                next_states: Duration::ZERO,
                checks: scheduler,
                nodes: Nodes::default(),
                refused: BTreeMap::new(),
                ended: false,
            }),
            events: Events::default(),
            due: Notify::new(),
            kept: Notify::new(),
            work: Supervisor::new("agent"),
        }));
        agent.follow_nodes(&mut *agent.0.state.lock().await, &all);
        let (keeps, syncs, takes) = (agent.clone(), agent.clone(), agent.clone());
        let reaps = agent.clone();
        let work = &agent.0.work;
        if let Some(pool) = agent.0.gossip.events() {
            let of = agent.clone();
            drop(work.spawn(|stop| async move {
                let node = &of.0.cfg.node_name;
                let all = of.0.events.follow(pool, node, || of.local());
                stop.run_until_cancelled(all).await;
            }));
        }
        drop(work.spawn(|stop| async move {
            stop.run_until_cancelled(keeps.keep()).await;
        }));
        drop(work.spawn(|stop| async move {
            stop.run_until_cancelled(takes.take(ended)).await;
        }));
        drop(work.spawn(|stop| async move {
            stop.run_until_cancelled(reaps.reap()).await;
        }));
        drop(work.spawn(|stop| async move {
            stop.run_until_cancelled(Box::pin(syncs.follow())).await;
        }));
        Ok(agent)
    }

    /// Registers `def` as the API does; see [`Local::register`].
    ///
    /// # Errors
    /// It is refused or cannot be stored, and nothing changed.
    pub async fn register(&self, def: Definition, replace_checks: bool) -> Result<(), ChangeError> {
        let scripts = (&*self.0.cfg).into();
        self.change(move |local, now| {
            local.register(def, replace_checks, Source::Api, scripts, now)
        })
        .await
    }

    /// Puts `definitions`, those of new config files, in the place of the old ones, and `own` in that of the
    /// node: all at once, so nobody sees a part of it. See [`Local::replace_files`]. `discards` is the new
    /// `discard_check_output`.
    ///
    /// # Errors
    /// An agent would not start with them, or the store fails, and nothing changed.
    pub async fn replace_files(
        &self,
        definitions: Vec<InFile>,
        own: Own,
        discards: bool,
    ) -> Result<(), ChangeError> {
        // Those of the start: a reload opens no scripts (ruling M13-Q13).
        let scripts = (&*self.0.cfg).into();
        let (tell, warnings) = std::sync::mpsc::channel();
        self.change(move |local, now| {
            let (change, warnings) = local.replace_files(definitions, scripts, now)?;
            let _ = tell.send(warnings);
            local.discards = discards;
            Ok(change)
        })
        .await?;
        for warning in warnings.iter().flatten() {
            warn!("{warning}");
        }
        if *self.0.own.now() != own {
            self.0.own.set(own);
            // It was refused as another one.
            self.0.state.lock().await.refused.remove(&Op::Node);
            self.0.due.notify_one();
        }
        Ok(())
    }

    /// Removes the service `id` with its checks.
    ///
    /// # Errors
    /// There is none, or the store fails, and nothing changed.
    pub async fn deregister(&self, id: &str) -> Result<(), ChangeError> {
        let id = id.to_owned();
        self.change(move |local, _| local.deregister(&id)).await
    }

    /// Removes the check `id`.
    ///
    /// # Errors
    /// There is none, or the store fails, and nothing changed.
    pub async fn deregister_check(&self, id: &str) -> Result<(), ChangeError> {
        let id = id.to_owned();
        self.change(move |local, _| local.deregister_check(&id))
            .await
    }

    /// Turns the maintenance mode of the node, or of the `service`, on or off; see
    /// [`Local::maintenance`].
    ///
    /// # Errors
    /// There is no such service, or the store fails, and nothing changed.
    pub async fn maintenance(
        &self,
        service: Option<&str>,
        reason: Option<&str>,
        on: bool,
    ) -> Result<(), ChangeError> {
        let (service, reason) = (service.map(str::to_owned), reason.map(str::to_owned));
        self.change(move |local, _| {
            let of = service.as_deref().map_or(Target::Node, Target::Service);
            local.maintenance(of, reason.as_deref(), on)
        })
        .await
    }

    /// A beat of the TTL check `check`; see [`Local::set_status`]. It is on the disk within a second or
    /// so, and with nothing new within a quarter of its TTL (ruling M9-Q7).
    ///
    /// # Errors
    /// There is no such check, or it has no TTL; or the agent has stopped.
    pub async fn update_check(
        &self,
        check: &str,
        status: Status,
        output: &str,
    ) -> Result<(), ChangeError> {
        let state = &mut *self.0.state.lock().await;
        if state.ended {
            return Err(StoreError::Stopped.into());
        }
        let key = fold(check);
        let before = state.local.check(&key).map_or(0, |c| c.expires);
        let now = self.now();
        let mut change = state.local.set_status(check, status, output, now)?;
        state.local.follow_aliases(&mut change, now);
        if !change.quiet {
            state.unstored.add(&change, false);
        } else if let Some(c) = state.local.check(&key)
            && !state.unstored.has_check(&key)
        {
            let stored = *state.beaten.entry(key.clone()).or_insert(before);
            let quarter = i64::try_from(c.ttl().unwrap_or_default().as_millis() / 4);
            if c.expires.saturating_sub(stored) >= quarter.unwrap_or(i64::MAX) {
                state.unstored.add_check(key);
            }
        }
        self.states_changed(state, &change, now);
        Ok(())
    }

    /// The services and checks as they are now.
    #[must_use]
    pub fn local(&self) -> Local {
        self.0.seen.borrow().clone()
    }

    /// Waits until the service `id` has not the [`Local::content_hash`] `hash` any more, for `wait`
    /// nanoseconds as in a blocking read. A change and a change back at once can go unseen: who waits has
    /// what is true.
    // ruling: M12-Q7
    pub async fn changes_from(&self, id: &str, hash: u64, wait: i64) {
        let mut seen = self.0.seen.subscribe();
        let changed = async {
            let other = seen.wait_for(|local| local.content_hash(id) != Some(hash));
            drop(other.await);
        };
        // The time is over.
        drop(timeout(wait_time(wait, &**self.0.env.rng()), changed).await);
    }

    /// The events of users that were for this agent.
    #[must_use]
    pub fn events(&self) -> &Events {
        &self.0.events
    }

    /// As [`Events::changed`] for `wait` nanoseconds, as in a blocking read.
    pub async fn events_from(&self, name: Option<&str>, index: u64, wait: i64) -> Arc<List> {
        let wait = wait_time(wait, &**self.0.env.rng());
        self.0.events.changed(name, index, wait).await
    }

    /// Sends `event`, which gets its ID here, to the agents of the datacenter `dc`, or of this one if it
    /// is empty. Its filters are not looked at.
    ///
    /// # Errors
    /// The error text of a server, or that the payload is too long.
    pub async fn fire(
        &self,
        event: &mut Event,
        dc: &str,
        token: &str,
        client: SocketAddr,
    ) -> Result<(), String> {
        event.id = self.0.env.ids().generate();
        event.version = 1;
        let (_, payload) = encode(event).map_err(|e| e.to_string())?;
        let own = &self.0.cfg.datacenter;
        // events.md §2.5
        let request = Request::InternalEventFire(Box::new(EventFireRequest {
            datacenter: if dc.is_empty() { own } else { dc }.to_owned(),
            name: event.name.clone(),
            payload: Some(go::Bytes(payload)),
            allow_stale: true,
            token: token.to_owned(),
            ..EventFireRequest::default()
        }));
        self.0.upstream.call(request, client).await.map(drop)
    }

    /// The group `agent` of `Stats` in `/v1/agent/self` (`http-api.md` §7.6).
    #[must_use]
    pub fn counts(&self) -> BTreeMap<&'static str, String> {
        let local = self.0.seen.borrow();
        let ttls = local.checks().filter(|(_, c)| c.ttl().is_some()).count();
        let scripts = Scripts::from(&*self.0.cfg);
        let runs = local
            .checks()
            .filter(|(_, c)| c.runs(scripts).is_some())
            .count();
        [
            ("check_monitors", runs),
            ("check_ttls", ttls),
            ("checks", local.checks().count()),
            ("services", local.services().count()),
        ]
        .map(|(name, n)| (name, n.to_string()))
        .into()
    }

    /// Ends the sync, takes no change any more, and stores all states of checks. The catalog keeps what
    /// it has. To be called before the node leaves: what a sync wrote after that would stay.
    pub async fn shutdown(&self) {
        let ended = self.0.work.shutdown(&**self.0.env.clock(), SHUTDOWN_GRACE);
        if let Err(e) = ended.await {
            warn!(error = %e, "agent shutdown"); // unsu text
        }
        let state = &mut *self.0.state.lock().await;
        state.ended = true;
        state.checks.stop();
        state.nodes = Nodes::default();
        for (_, key) in std::mem::take(&mut state.outputs_due) {
            state.unstored.add_check(key);
        }
        for key in std::mem::take(&mut state.beaten).into_keys() {
            state.unstored.add_check(key);
        }
        let stored = state.unstored.store(&self.0.store, &state.local).await;
        if let Err(e) = stored {
            error!("the last states of the checks are not stored: {e}"); // unsu text
        }
    }

    fn now(&self) -> Now {
        Now::of(&**self.0.env.clock())
    }

    /// `least` and a random part of up to `more`.
    fn drawn(&self, least: Duration, more: Duration) -> Duration {
        let more = u64::try_from(more.as_millis()).unwrap_or(u64::MAX);
        least + Duration::from_millis(below(&**self.0.env.rng(), more).unwrap_or_default())
    }

    /// Makes a change that is on the disk before the answer. In a task of its own, as [`change`] has to
    /// go to its end when the client hangs up.
    async fn change(
        &self,
        make: impl FnOnce(&mut Local, Now) -> Result<Change, Refusal> + Send + 'static,
    ) -> Result<(), ChangeError> {
        let agent = self.clone();
        let done = tokio::spawn(async move {
            let state = &mut *agent.0.state.lock().await;
            if state.ended {
                return Err(StoreError::Stopped.into());
            }
            let now = agent.now();
            let (local, unstored) = (&mut state.local, &mut state.unstored);
            let make = |local: &mut Local| {
                let mut change = make(local, now)?;
                local.follow_aliases(&mut change, now);
                Ok(change)
            };
            let changed = change(&agent.0.store, local, unstored, make).await;
            if changed.is_err() {
                agent.0.kept.notify_one();
            }
            let changed = changed?;
            for key in changed.checks.keys() {
                state.beaten.remove(key);
            }
            if changed.urgent {
                // What was refused before is another entry now.
                state.refused.retain(|op, _| !concerns(op, &changed));
            }
            if !changed.is_empty() {
                state.checks.follow(&changed, false);
                agent.follow_nodes(state, &changed);
                agent.changed(state, &changed);
            }
            Ok(())
        });
        done.await.map_err(|_| StoreError::Stopped)?
    }

    /// Shows `state.local`, which `change` made, and has the catalog follow.
    fn changed(&self, state: &mut State, change: &Change) {
        self.0.seen.send_replace(state.local.clone());
        self.0.kept.notify_one();
        if change.urgent {
            self.0.due.notify_one();
        }
    }

    /// [`Self::changed`] for states of checks: an output alone waits (`agent.md` §2.2), and a new status for a
    /// moment if the one before was just now.
    fn states_changed(&self, state: &mut State, change: &Change, now: Now) {
        if change.urgent {
            let due = now.monotonic.max(state.next_states);
            state.states_due.get_or_insert(due);
        } else if !change.quiet {
            let interval = self.0.cfg.check_update_interval;
            for key in change.checks.keys() {
                if !state.outputs.contains_key(key) {
                    let due = now.monotonic + self.drawn(interval / 2, interval);
                    state.outputs.insert(key.clone(), due);
                    state.outputs_due.insert((due, key.clone()));
                }
            }
        }
        self.0.seen.send_replace(state.local.clone());
        self.0.kept.notify_one();
    }

    /// Takes the results of the checks that run. Never ends.
    async fn take(self, mut ended: mpsc::Receiver<Ended>) {
        let mut results = Vec::new();
        while ended.recv_many(&mut results, RESULTS).await > 0 {
            let state = &mut *self.0.state.lock().await;
            let now = self.now();
            let took = state.local.apply(std::mem::take(&mut results), now);
            self.took(state, took, now);
        }
    }

    /// [`Self::states_changed`] for new statuses and for new outputs alone.
    fn took(&self, state: &mut State, (mut statuses, outputs): (Change, Change), now: Now) {
        state.local.follow_aliases(&mut statuses, now);
        state.unstored.add(&statuses, false);
        // An output alone is stored when it goes to the catalog (ruling M11-Q14).
        for change in [statuses, outputs] {
            if !change.is_empty() {
                self.states_changed(state, &change, now);
            }
        }
    }

    /// Removes the services that are critical for too long (`checks.md` §10). Never ends.
    async fn reap(self) {
        loop {
            self.0.env.clock().sleep(REAP_EVERY).await;
            let now = self.now();
            // A change wakes whoever waits for one.
            if self
                .0
                .state
                .lock()
                .await
                .local
                .overdue(now)
                .next()
                .is_none()
            {
                continue;
            }
            // Under the lock of every change: a registration comes before the look or after the removal.
            let (tell, reaped) = std::sync::mpsc::channel();
            let done = self.change(move |local, now| {
                let (change, reaped) = local.reap(now);
                let _ = tell.send(reaped);
                Ok(change)
            });
            if let Err(e) = done.await {
                // unsu text
                error!("the services that are critical for too long are not deregistered: {e}");
                continue;
            }
            for Reaped {
                service,
                check,
                after,
            } in reaped.iter().flatten()
            {
                // agent.md §4.3
                info!(
                    ?service,
                    check = ?format!("{check:.512}"),
                    timeout = %format_go_signed(after),
                    "deregistered service with critical health due to exceeding health check's \
                     'deregister_critical_service_after' timeout"
                );
            }
        }
    }

    /// Lets the checks run out, stores their states, and says when an output is due. Never ends.
    async fn keep(self) {
        let (mut next_store, mut told) = (Duration::ZERO, None);
        loop {
            let next = {
                let state = &mut *self.0.state.lock().await;
                let now = self.now();
                let mut change = state.local.expire(now);
                state.local.follow_aliases(&mut change, now);
                if !change.is_empty() {
                    state.unstored.add(&change, false);
                    self.states_changed(state, &change, now);
                }
                while let Some((due, key)) = state.outputs_due.pop_first() {
                    if due > now.monotonic {
                        state.outputs_due.insert((due, key));
                        break;
                    }
                    state.outputs.remove(&key);
                    if state.local.check(&key).is_some_and(Check::is_run) {
                        state.unstored.add_check(key);
                    }
                    state
                        .states_due
                        .get_or_insert(now.monotonic.max(state.next_states));
                }
                if state.states_due.is_some_and(|due| due <= now.monotonic) {
                    state.states_due = None;
                    state.next_states = now.monotonic + SYNC_EVERY;
                    self.0.due.notify_one();
                }
                if !state.unstored.is_empty() && now.monotonic >= next_store {
                    next_store = now.monotonic + STORE_EVERY;
                    match state.unstored.store(&self.0.store, &state.local).await {
                        Ok(stored) => state.beaten.retain(|key, _| !stored.contains(key)),
                        Err(e) if is_due(&mut told, now) => {
                            // unsu text
                            error!("the states of the checks are not stored: {e}");
                        }
                        Err(_) => {}
                    }
                }
                let store = (!state.unstored.is_empty()).then_some(next_store);
                let output = state.outputs_due.first().map(|(due, _)| *due);
                let next = [state.local.next_expiry(), store, output, state.states_due];
                next.into_iter().flatten().min()
            };
            let sleep = async {
                match next {
                    Some(next) => {
                        let left = next.saturating_sub(self.0.env.clock().monotonic());
                        let left = left.max(Duration::from_millis(1));
                        self.0.env.clock().sleep(left).await;
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = sleep => {}
                () = self.0.kept.notified() => {}
            }
        }
    }

    /// Syncs at once, after each change, and now and then. Never ends.
    // shortcut: each change reads the whole node, twice; upgrade to a sync of the changed entries alone
    // if an agent with thousands of services has checks that change all the time.
    async fn follow(self) {
        // The agent can have written until it was started again.
        let mut wrote = self.now().monotonic;
        let start = wrote;
        // So a server can take such a write after the first sync has read: one more (ruling M9-Q22).
        // Drawn after the first, as only then the members are known that it is spread over.
        let (mut first, mut second) = (true, None);
        // The start alone is no trouble: an agent that has just begun may know no server yet.
        let (mut told, mut took_over) = (Some(wrote), false);
        let upstream = &self.0.upstream;
        // One for all rounds: a restore during a sync counts too.
        let mut user_restores = upstream.server().map(Server::restores);
        loop {
            let asked = is_ready(upstream.found());
            let begun = self.now().monotonic;
            second = second.filter(|at| *at > begun);
            let ended = self.sync(&mut wrote).await;
            let failed = ended.is_err();
            if !failed && std::mem::take(&mut first) {
                let more = LAGS * spread(self.0.gossip.alive());
                second = Some(start + self.drawn(LAGS, more)).filter(|at| *at > begun);
            }
            match ended {
                // Its entries are another agent's, so at once, but not for ever.
                Ok(true) if !std::mem::replace(&mut took_over, true) => continue,
                Ok(_) => (told, took_over) = (None, false),
                Err(why) => {
                    let (services, checks) = {
                        let local = self.0.seen.borrow();
                        (local.services().count(), local.checks().count())
                    };
                    // unsu text
                    let text = "the catalog does not follow the services and checks of this agent";
                    let error = cut(&why);
                    if is_due(&mut told, self.now()) {
                        warn!(services, checks, ?error, "{text}");
                    } else {
                        debug!(?error, "{text}");
                    }
                }
            }
            let mut wait = self.wait(failed).await;
            if let Some(at) = second.filter(|_| !failed) {
                wait = wait.min(at.saturating_sub(self.now().monotonic));
            }
            // Not if there was somebody all the time, who does not answer.
            let found = async {
                if failed && !(asked && is_ready(upstream.found())) {
                    upstream.found().await;
                    // Many clients find the same server, and at the same time.
                    if upstream.server().is_none() {
                        let more = FOUND_MORE * spread(self.0.gossip.alive());
                        self.0.env.clock().sleep(self.drawn(FOUND, more)).await;
                    }
                } else {
                    std::future::pending::<()>().await;
                }
            };
            // It wakes no agent of Consul's either (agent.md §3), so a client waits for its time.
            let restored = async {
                if let Some(seen) = &mut user_restores
                    && seen.changed().await.is_ok()
                {
                    return;
                }
                std::future::pending::<()>().await;
            };
            tokio::select! {
                () = self.0.env.clock().sleep(wait) => {}
                () = self.0.due.notified() => {}
                () = found => {}
                () = restored => {}
            }
        }
    }

    /// How long until the next sync without a reason.
    async fn wait(&self, failed: bool) -> Duration {
        if failed {
            return self.drawn(AGAIN, AGAIN);
        }
        let now = self.now().monotonic;
        let state = self.0.state.lock().await;
        // While the node is refused, the others are not tried.
        let node = state.refused.get(&Op::Node);
        let again = node.or_else(|| state.refused.values().min());
        let again = again.map(|due| due.saturating_sub(now).max(Duration::from_millis(1)));
        drop(state);
        let interval = self.drawn(INTERVAL, INTERVAL * spread(self.0.gossip.alive()));
        again.map_or(interval, |again| again.min(interval))
    }

    /// Reads the catalog and makes it agree, but for what is refused. `wrote` is when that was
    /// last tried. Whether the node was another agent's and is this one's now: the next sync looks
    /// at its entries.
    ///
    /// # Errors
    /// The catalog could not be read whole, and nothing was written; or there is no server or leader any
    /// more.
    async fn sync(&self, wrote: &mut Duration) -> Result<bool, String> {
        // The next sync has what a reload makes of it meanwhile.
        let own = self.0.own.now();
        let own = &*own;
        let mut now = self.now().monotonic;
        let mut any = now.saturating_sub(*wrote) > LAGS;
        let mut remote = self.read(any).await?;
        if any && self.is_about_tags(&remote).await {
            (now, any) = (self.now().monotonic, false);
            remote = self.read(false).await?;
        }
        // When the leader was asked.
        let mut asked = (!any).then_some(now);
        let ops = {
            let state = &mut *self.0.state.lock().await;
            let change = state.local.adopt_tags(&remote, own);
            if !change.is_empty() {
                state.unstored.add(&change, true);
                self.changed(state, &change);
            }
            let waiting: BTreeSet<_> = state.outputs.keys().cloned().collect();
            let ops = plan(&state.local, &remote, own, &waiting);
            let still: BTreeSet<_> = ops.iter().map(refusal).collect();
            // One that is no difference for a moment, as of a check that flaps, waits all the same.
            let now = self.now().monotonic;
            let waits = |op: &Op, due: &mut Duration| *due > now || still.contains(op);
            state.refused.retain(waits);
            ops
        };
        for op in ops {
            let is_node = op == Op::Node;
            let now = self.now();
            let drops = matches!(op, Op::DropService(_) | Op::DropCheck(_));
            let lasts = |at| now.monotonic.saturating_sub(at) <= LOOK_LASTS;
            if drops && !asked.is_some_and(lasts) {
                if self.read(false).await?.is_of_another(own) {
                    return Ok(false);
                }
                asked = Some(now.monotonic);
            }
            let refusal = refusal(&op);
            let again = self.0.state.lock().await.refused.get(&refusal).copied();
            let done = match again {
                Some(due) if due > now.monotonic => false,
                _ => {
                    let written = self.write(&op).await;
                    *wrote = self.now().monotonic;
                    match written {
                        Ok(sent) => {
                            if drops && sent {
                                let (entry, name) = (cut(&named(&op)), cut(remote.name_of(&op)));
                                // unsu text
                                let text =
                                    "removed from the catalog, as this agent does not have it";
                                info!(?entry, ?name, node = ?own.name, "{text}");
                            }
                            self.0.state.lock().await.refused.remove(&refusal);
                            true
                        }
                        // Every other one would wait as long and fail alike.
                        Err(e)
                            if e == NO_SERVERS
                                || e.ends_with(NO_LEADER)
                                || e.ends_with(NO_COMMIT) =>
                        {
                            return Err(e);
                        }
                        Err(e) => {
                            let what = cut(&named(&op));
                            let error = cut(&e);
                            // unsu text
                            let text = "refused by the catalog, and tried again";
                            if is_node || again.is_none() {
                                warn!(entry = ?what, removal = drops, node = ?own.name, node_id = own.id, ?error, "{text}");
                            } else {
                                debug!(entry = ?what, removal = drops, ?error, "{text}");
                            }
                            let due = self.now().monotonic + self.drawn(AGAIN, AGAIN);
                            self.0.state.lock().await.refused.insert(refusal, due);
                            false
                        }
                    }
                }
            };
            if is_node && !done {
                // agent.md §8.3
                return Ok(false);
            }
        }
        Ok(remote.is_of_another(own))
    }

    /// Whether a sync with `remote` would take over tags from it, or send some to the leader. A server
    /// that lags has old ones, and then nothing would bring back the new ones.
    async fn is_about_tags(&self, remote: &Remote) -> bool {
        let state = self.0.state.lock().await;
        let local = &state.local;
        let waiting = state.outputs.keys().cloned().collect();
        let sends = |op: &Op| {
            let Op::Put { service, checks } = op else {
                return false;
            };
            let checks = checks.iter().filter_map(|id| local.check(id));
            let mut services = checks
                .filter_map(|c| c.service.as_deref())
                .chain(service.as_deref());
            services.any(|id| local.has_foreign_tags(id))
        };
        local.lacks_tags(remote)
            || plan(local, remote, &self.0.own.now(), &waiting)
                .iter()
                .any(sends)
    }

    /// The node in the catalog: of any server if it may be `stale`, else of the leader. Another one can
    /// change it between the two answers, as the leader that registers a server which has just joined, so
    /// answers that do not belong together are asked for again.
    async fn read(&self, stale: bool) -> Result<Remote, String> {
        for _ in 1..READS {
            match self.read_once(stale).await? {
                Err(Unread::Mixed) => self.0.env.clock().sleep(READ_AGAIN).await,
                read => return read.map_err(|e| e.to_string()),
            }
        }
        self.read_once(stale).await?.map_err(|e| e.to_string())
    }

    async fn read_once(&self, stale: bool) -> Result<Result<Remote, Unread>, String> {
        let own = self.0.own.now();
        let request = || {
            Box::new(NodeSpecificRequest {
                datacenter: self.0.cfg.datacenter.clone(),
                node: own.name.clone(),
                allow_stale: stale,
                max_stale_duration: if stale { MAX_STALE } else { 0 },
                ..NodeSpecificRequest::default()
            })
        };
        let services = self.ask(Request::CatalogNodeServiceList(request())).await?;
        let checks = self.ask(Request::HealthNodeChecks(request())).await?;
        Ok(Remote::read(&own.name, services, checks))
    }

    async fn ask<T: DeserializeOwned>(&self, request: Request) -> Result<T, String> {
        let reply = self.call(request).await?;
        let permit = reply.permit().await;
        reply.decode(&permit)
    }

    async fn call(&self, request: Request) -> Result<unsu_server::RawReply, String> {
        let local = SocketAddr::from(([127, 0, 0, 1], 0));
        self.0.upstream.call(request, local).await
    }

    /// Does `op` as [`Local`] is now: what changed since the plan was made is left to the next sync,
    /// which that change has asked for. Whether something was sent.
    async fn write(&self, op: &Op) -> Result<bool, String> {
        let own = self.0.own.now();
        let local = self.local();
        let gone = |service: &str, check: &str| {
            Request::CatalogDeregister(Box::new(DeregisterRequest {
                datacenter: self.0.cfg.datacenter.clone(),
                node: own.name.clone(),
                service_id: service.to_owned(),
                check_id: check.to_owned(),
                ..DeregisterRequest::default()
            }))
        };
        let request = match op {
            Op::Node => {
                let node = self.node(String::new());
                Request::CatalogRegister(Box::new(node))
            }
            Op::DropService(id) if local.service(id).is_none() => gone(id, ""),
            Op::DropCheck(id) if local.check(id).is_none() => gone("", id),
            Op::DropService(_) | Op::DropCheck(_) => return Ok(false),
            Op::Put { service, checks } => {
                let put = self.put(&local, service.as_deref(), checks).await;
                return put.map(|()| true);
            }
        };
        self.call(request).await.map(|_| true)
    }

    /// The fields of the node that every registration has (`agent.md` §3).
    fn node(&self, token: String) -> RegisterRequest {
        let own = self.0.own.now();
        RegisterRequest {
            datacenter: self.0.cfg.datacenter.clone(),
            node: own.name.clone(),
            id: own.id.clone(),
            address: own.address.clone(),
            node_meta: Some(own.meta.clone()),
            tagged_addresses: Some(own.tagged_addresses.clone()),
            token,
            ..RegisterRequest::default()
        }
    }

    /// Registers `service` and `checks`, each check with its service (`agent.md` §2.1): one request for
    /// all that have the same token, or more if that is too large.
    async fn put(
        &self,
        local: &Local,
        service: Option<&str>,
        checks: &[String],
    ) -> Result<(), String> {
        let mut parts: BTreeMap<(Option<String>, String), Vec<HealthCheck>> = BTreeMap::new();
        if let Some(s) = service.and_then(|id| local.service(id)) {
            let key = (Some(fold(&s.service.id)), s.token.expose().to_owned());
            parts.insert(key, Vec::new());
        }
        let own = self.0.own.now();
        for id in checks {
            if let (Some(c), Some(sent)) = (local.check(id), local.sent_check(id, &own.name)) {
                let key = (c.service.clone(), c.token.expose().to_owned());
                parts.entry(key).or_default().push(sent);
            }
        }
        for ((service, token), checks) in parts {
            let service = service.and_then(|id| local.sent_service(&id)).map(Box::new);
            let mut left = vec![checks];
            while let Some(mut checks) = left.pop() {
                let half = checks.len() / 2;
                let one = checks.len() == 1;
                let mut request = RegisterRequest {
                    service: service.clone(),
                    skip_node_update: true,
                    ..self.node(token.clone())
                };
                if one {
                    request.check = checks.first().cloned().map(Box::new);
                } else if !checks.is_empty() {
                    request.checks = Some(checks.clone());
                }
                let put = self.call(Request::CatalogRegister(Box::new(request))).await;
                let too_large = |e: &str| {
                    [REQUEST_TOO_LARGE, TOO_MANY_VALUES]
                        .iter()
                        .any(|t| e.ends_with(t))
                };
                match put {
                    Ok(_) => {}
                    Err(e) if half > 0 && too_large(&e) => {
                        left.push(checks.split_off(half));
                        left.push(checks);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(())
    }
}

/// What the refusal of `op` is kept under: which checks go with a service changes with their states.
fn refusal(op: &Op) -> Op {
    let mut op = op.clone();
    if let Op::Put {
        service: Some(_),
        checks,
    } = &mut op
    {
        checks.clear();
    }
    op
}

/// Whether `op`, a [`refusal`], is about something in `change`.
fn concerns(op: &Op, change: &Change) -> bool {
    let service = |id: &str| {
        let key = fold(id);
        let mut checks = change.checks.values().flatten();
        change.services.contains_key(&key) || checks.any(|c| c.service.as_ref() == Some(&key))
    };
    let check = |id: &str| change.checks.contains_key(&fold(id));
    match op {
        Op::Node => false,
        Op::Put {
            service: of,
            checks,
        } => of.as_deref().is_some_and(service) || checks.iter().any(|id| check(id)),
        Op::DropService(id) => service(id),
        Op::DropCheck(id) => check(id),
    }
}

/// What the log calls `op`.
fn named(op: &Op) -> String {
    match op {
        Op::Node => "node".to_owned(),
        Op::Put {
            service: Some(id), ..
        }
        | Op::DropService(id) => format!("service {id}"),
        Op::Put { checks, .. } => format!("check {}", checks.join(", ")),
        Op::DropCheck(id) => format!("check {id}"),
    }
}

/// A server's text as it is logged: it can quote names whole. To be logged with `?`.
fn cut(text: &str) -> String {
    format!("{text:.512}")
}

/// Whether the log should have a trouble at `now` that it had at `told`.
fn is_due(told: &mut Option<Duration>, now: Now) -> bool {
    let due = told.is_none_or(|at| now.monotonic.saturating_sub(at) >= TELL_EVERY);
    if due {
        *told = Some(now.monotonic);
    }
    due
}

/// Whether `future` ends without a wait.
fn is_ready(future: impl Future<Output = ()>) -> bool {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    std::pin::pin!(future).poll(&mut cx).is_ready()
}

/// How often [`INTERVAL`] is in the random part of the full sync, with `alive` members (`agent.md`
/// §2.3): once up to 128, twice up to 256, and once more for each doubling.
fn spread(alive: usize) -> u32 {
    match alive.saturating_sub(1).checked_ilog2() {
        Some(log) if log >= 7 => log - 5,
        _ => 1,
    }
}

mod nodes;
#[cfg(test)]
pub(crate) mod tests;
