//! The services and checks that an agent owns, and the rules for a change of them (AE-002).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use imbl::OrdMap;
use indexmap::IndexMap;
use kiyome_core::Clock;
use unsu_checks::{Event, State, Status, Ttl, Update};
use unsu_config::{CheckDefinition, Definition, Secret};
use unsu_rpc::BODY_MAX_ELEMENTS;
use unsu_server::{NAME_MAX, TEXT_MAX, check_service, fill_service, short};
use unsu_state::fold;
use unsu_structs::go::{GoZero, Opaque, quote};
use unsu_structs::{
    AgentService, AgentServiceConnect, AgentWeights, CheckType, HealthCheck, NodeService,
    RegisterRequest, ServiceAddress, ServiceDefinition, ServicePort, check_meta,
};

use crate::plan::{Own, Remote};

/// The most that all services and checks of an agent take, as the catalog has them: the answer that
/// a sync reads stays below the largest reply (ruling M9-Q11).
pub const SIZE_MAX: usize = 32 << 20;

/// The most bytes of an output that are kept (`agent.md` §4.3).
const OUTPUT_MAX: usize = 4096;

/// What a check takes besides its texts: the names of its keys and those of its `Definition`.
const CHECK_KEYS: usize = 700;

/// What a copy of a text takes in memory besides its bytes (ruling M9-Q20).
const COPY: usize = 48;

/// The most values of a service with one check: what one body may have, without those of the node (at
/// most 64 pairs of meta), which a write sends along (ruling M9-Q20).
const VALUES_MAX: u64 = BODY_MAX_ELEMENTS - 512;

/// What the servers own on every node (`agent.md` §3): the service of a server and its health.
pub(crate) const CONSUL: &str = "consul";
pub(crate) const SERF_HEALTH: &str = "serfHealth";

const NODE_MAINTENANCE: &str = "_node_maintenance";
const SERVICE_MAINTENANCE: &str = "_service_maintenance:";

/// The time of a change.
#[derive(Clone, Copy, Debug)]
pub struct Now {
    /// Since any fixed point.
    pub monotonic: Duration,
    /// Milliseconds since 1970.
    pub wall: i64,
}

impl Now {
    /// The time of `clock`.
    #[must_use]
    pub fn of(clock: &dyn Clock) -> Self {
        Self {
            monotonic: clock.monotonic(),
            wall: clock.now().as_millisecond(),
        }
    }

    fn after(self, time: Duration) -> i64 {
        let ms = i64::try_from(time.as_millis()).unwrap_or(i64::MAX);
        self.wall.saturating_add(ms)
    }
}

/// Who defined a service or check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// A request to the API. Only these are stored (ruling M9-Q6).
    Api,
    /// The configuration.
    File,
}

/// What a maintenance mode is for.
#[derive(Clone, Copy, Debug)]
pub enum Target<'a> {
    /// The node.
    Node,
    /// The service with this ID.
    Service(&'a str),
}

/// Why a change is refused. The text is the answer to the client.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    /// 404
    #[error("{0}")]
    Unknown(String),
    /// 400
    #[error("{0}")]
    Invalid(String),
    /// 500
    #[error("{0}")]
    Failed(String),
}

/// The kinds that show a `Proxy`. Of the kinds in `fixtures/feature-delta/consul-2.1.1.txt` only
/// `connect-proxy` is recorded with it, and an unknown one without
/// (`fixtures/cli/more/f12-services.txt`); that the other five show it is inferred.
const PROXIES: [&str; 6] = [
    "api-gateway",
    "connect-proxy",
    "inference-gateway",
    "ingress-gateway",
    "mesh-gateway",
    "terminating-gateway",
];

/// A service of the agent. Not `Debug`, as it has a token.
#[derive(Clone)]
pub struct Service {
    /// As the catalog shows it: with `Ports`, `port` is that of the default entry.
    pub service: NodeService,
    /// The token of its registration in the catalog.
    pub token: Secret,
    /// Who defined it.
    pub source: Source,
}

/// What a check does.
#[derive(Clone)]
pub(crate) enum Kind {
    Ttl(Ttl),
    Maintenance,
}

impl Kind {
    /// That of a check with `ttl`, which had `last` before a restart.
    pub(crate) fn after_restart(ttl: Option<Duration>, last: Last, now: Now) -> Self {
        ttl.map_or(Self::Maintenance, |ttl| {
            Self::Ttl(Ttl::new(ttl, last.after_restart(now), now.monotonic))
        })
    }
}

/// A check of the agent. Not `Debug`, as it has a token.
#[derive(Clone)]
pub struct Check {
    /// Its ID.
    pub id: String,
    /// Its name.
    pub name: String,
    /// Its notes.
    pub notes: String,
    /// The [`fold`]ed ID of its service; none for a check of the node.
    pub service: Option<String>,
    /// The token of its registration in the catalog.
    pub token: Secret,
    /// Who defined it.
    pub source: Source,
    /// When it runs out, in milliseconds since 1970, by its last beat or registration.
    pub expires: i64,
    /// `Interval` and `Timeout` are `0s` for one that was registered by itself (`agent.md` §5.1).
    pub(crate) alone: bool,
    pub(crate) kind: Kind,
}

impl Check {
    /// Its status.
    #[must_use]
    pub fn status(&self) -> Status {
        match &self.kind {
            Kind::Ttl(ttl) => ttl.state().status,
            Kind::Maintenance => Status::Critical,
        }
    }

    /// Its last output.
    #[must_use]
    pub fn output(&self) -> &str {
        match &self.kind {
            Kind::Ttl(ttl) => &ttl.state().output,
            Kind::Maintenance => "",
        }
    }

    /// Its TTL; none for a maintenance mode.
    #[must_use]
    pub fn ttl(&self) -> Option<Duration> {
        match &self.kind {
            Kind::Ttl(ttl) => Some(ttl.ttl()),
            Kind::Maintenance => None,
        }
    }
}

/// The last state of a check, as the store has it.
#[derive(Clone)]
pub struct Last {
    /// The state.
    pub state: State,
    /// [`Check::expires`].
    pub expires: i64,
}

impl Last {
    /// The state after a restart: the last one, unless the time ran out meanwhile (`agent.md` §5.2,
    /// ruling M9-Q7).
    fn after_restart(self, now: Now) -> State {
        if now.wall >= self.expires {
            return State {
                status: Status::Critical,
                output: String::new(),
            };
        }
        self.state
    }
}

/// What a store has.
#[derive(Default)]
pub struct Saved {
    /// The services that came over the API.
    pub services: Vec<Service>,
    /// The checks that came over the API, with their state after the restart.
    pub checks: Vec<Check>,
    /// The last states of the checks of files, by [`fold`]ed ID.
    pub last: BTreeMap<String, Last>,
}

/// What a change made of the services and checks, by [`fold`]ed ID; `None` for one that is gone.
#[derive(Clone, Default)]
pub struct Change {
    /// The services.
    pub services: BTreeMap<String, Option<Arc<Service>>>,
    /// The checks.
    pub checks: BTreeMap<String, Option<Arc<Check>>>,
    /// Whether the catalog should have it at once: more than a new output of a check, which waits
    /// (`agent.md` §2.2), or a new time to store.
    pub urgent: bool,
    /// Whether nothing is new but when checks run out. That is stored now and then only (ruling
    /// M9-Q7).
    pub quiet: bool,
}

impl Change {
    /// Whether nothing changed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.services.is_empty() && self.checks.is_empty()
    }

    /// This change and then `later`.
    pub fn merge(&mut self, later: Self) {
        self.services.extend(later.services);
        self.checks.extend(later.checks);
        self.urgent |= later.urgent;
        self.quiet &= later.quiet;
    }
}

/// The services and checks of an agent, by ID without regard to case (`server.md` §5.6). A clone is
/// cheap: a change is made in one, stored, and only then takes the place of the first.
#[derive(Clone, Default)]
pub struct Local {
    services: OrdMap<String, Arc<Service>>,
    checks: OrdMap<String, Arc<Check>>,
    /// The last states of checks of files that are not registered yet.
    last: OrdMap<String, Last>,
    pub(crate) size: usize,
    /// The hash of the tags of the catalog that found no room, by service; until something changes
    /// (ruling M9-Q20).
    no_room: OrdMap<String, u64>,
    /// Whether the log has it that tags found no room.
    told: bool,
}

/// What [`Local::copies`] found, for one change of many checks, in which no service changes. Else the
/// work would be the number of tags times that of the checks.
#[derive(Default)]
struct Copies(HashMap<String, usize>);

impl Copies {
    /// [`Local::check_size`] of `c`.
    fn check_size(&mut self, local: &Local, c: &Check) -> usize {
        let copies = c.service.as_ref().map_or(0, |key| {
            if let Some(size) = self.0.get(key) {
                return *size;
            }
            let size = local.copies(key);
            self.0.insert(key.clone(), size);
            size
        });
        own_size(c) + copies
    }
}

impl Local {
    /// What was stored, at the start. Next come the definitions of the files, then
    /// [`Local::settle`].
    #[must_use]
    pub fn restore(saved: Saved) -> Self {
        let mut local = Self::default();
        let mut change = Change::default();
        let mut skipped = 0;
        for s in saved.services {
            // The catalog would never take it (ruling M9-Q18). Its checks go with it, see `settle`.
            let names = service_names(&s.service.id, &s.service.service);
            if names.and_then(|()| values(&s.service)).is_err() {
                skipped += 1;
                continue;
            }
            local.put_service(&mut change, fold(&s.service.id), Some(s));
        }
        let mut copies = Copies::default();
        for c in saved.checks {
            if check_names(&c.id, &c.name).is_err() {
                skipped += 1;
                continue;
            }
            local.put_check(&mut change, &mut copies, fold(&c.id), Some(c));
        }
        if skipped > 0 {
            // unsu text
            tracing::warn!(
                skipped,
                "stored services or checks are left out, as the catalog does not take them: an ID or \
                 a name has at most {NAME_MAX} bytes for a service and {TEXT_MAX} for a check, and a \
                 service with one check {VALUES_MAX} values"
            );
        }
        local.last = saved.last.into_iter().collect();
        local
    }

    /// Ends the start, when all files are registered: a stored check whose service is gone goes too,
    /// and so do the states of checks that no file has any more.
    pub fn settle(&mut self) -> Change {
        let mut change = Change::default();
        let gone = |c: &Check| {
            let service = c.service.as_ref();
            service.is_some_and(|s| !self.services.contains_key(s))
        };
        let gone: Vec<_> = self.checks.iter().filter(|(_, c)| gone(c)).collect();
        let gone: Vec<_> = gone.into_iter().map(|(key, _)| key.clone()).collect();
        let mut copies = Copies::default();
        for key in gone {
            self.put_check(&mut change, &mut copies, key, None);
        }
        let last = std::mem::take(&mut self.last);
        let unused = last.keys().filter(|key| !self.checks.contains_key(*key));
        change.checks.extend(unused.map(|key| (key.clone(), None)));
        change
    }

    /// Registers `def`, in the place of one with the same ID. A check that stays keeps its state;
    /// `replace_checks` removes the other checks of the service.
    ///
    /// # Errors
    /// The definition is refused, and nothing changed.
    pub fn register(
        &mut self,
        def: Definition,
        replace_checks: bool,
        source: Source,
        now: Now,
    ) -> Result<Change, Refusal> {
        let mut next = self.clone();
        // Maintenance can bring it above: what makes it smaller is taken all the same.
        let most = SIZE_MAX.max(self.size);
        let checks = never_dropped(&def);
        let (id, change) = match def {
            Definition::Service(def) => {
                let id = if def.id.is_empty() {
                    &def.name
                } else {
                    &def.id
                };
                let id = id.clone();
                let change = next.add_service(*def, replace_checks, source, now, most)?;
                (id, change)
            }
            Definition::Check(def) => {
                let c = &def.check;
                let id = if c.check_id.is_empty() {
                    &c.name
                } else {
                    &c.check_id
                };
                (id.clone(), next.add_own_check(*def, source, now)?)
            }
        };
        fits(next.size, most)?;
        if checks > 0 {
            tracing::warn!(of = ?format!("{id:.512}"), checks, "{NEVER_DROPPED}");
        }
        *self = next;
        Ok(change)
    }

    fn add_service(
        &mut self,
        mut def: ServiceDefinition,
        replace_checks: bool,
        source: Source,
        now: Now,
        most: usize,
    ) -> Result<Change, Refusal> {
        if def.name.is_empty() {
            // http-api.md §3.7
            return Err(Refusal::Invalid("Missing service name".to_owned()));
        }
        // Before anything repeats them.
        service_names(&def.id, &def.name)?;
        // agent.md §4.2, §6: a file may have these.
        let api = source == Source::Api;
        if api && matches!(&*def.address, "0.0.0.0" | "[::]") {
            return Err(Refusal::Invalid("Invalid service address".to_owned()));
        }
        if let Some(w) = def.weights.as_deref() {
            let range = 0..=65535;
            let why = if w.passing < 0 || w.passing == 0 && (api || w.warning != 0) {
                "Passing must be greater than 0"
            } else if !range.contains(&w.passing) || !range.contains(&w.warning) {
                "DNS Weight must be between 0 and 65535"
            } else {
                ""
            };
            if !why.is_empty() {
                return Err(Refusal::Invalid(format!("Invalid Weights: {why}")));
            }
        }
        // http-api.md §4.3.1
        check_meta(def.meta.iter().flatten())
            .map_err(|why| Refusal::Invalid(format!("Invalid Service Meta: {why}")))?;
        let connect = def.connect.as_ref();
        if connect.is_some_and(|c| c.sidecar_service.is_some()) {
            // unsu text; ruling: M9-Q11
            let text = "Connect.SidecarService comes with a later version of unsu";
            return Err(Refusal::Invalid(text.to_owned()));
        }
        let mut checks = def.checks.take().unwrap_or_default();
        let one = std::mem::take(&mut def.check);
        if !one.is_go_zero() {
            checks.insert(0, one);
        }
        let token = Secret::new(std::mem::take(&mut def.token));
        let service = node_service(def)?;
        values(&service)?;
        let (id, name) = (service.id.clone(), service.service.clone());
        let key = fold(&id);
        if key == CONSUL {
            // unsu text: a sync leaves this ID alone (agent.md §3), so it would never be there.
            let text = "the service ID \"consul\" is that of the servers";
            return Err(Refusal::Invalid(text.to_owned()));
        }
        let count = checks.len();
        // More would not fit in any case, and their IDs would take memory.
        fits(count.saturating_mul(CHECK_KEYS), most)?;
        for (i, check) in checks.iter_mut().enumerate() {
            if check.check_id.is_empty() {
                // rpc.md §5.1 for one check. ruling: M9-Q11 for more of them.
                check.check_id = match count {
                    1 => format!("service:{id}"),
                    _ => format!("service:{id}:{}", i + 1),
                };
            }
        }
        let mut change = Change::default();
        // The size of each check that one of `checks` replaces, which goes off only then.
        let mut old: HashMap<String, usize> =
            checks.iter().map(|c| (fold(&c.check_id), 0)).collect();
        if replace_checks || !api {
            let mut copies = Copies::default();
            for gone in self.checks_of(&key) {
                let check = self.checks.get(&gone);
                let goes = check.is_some_and(|c| {
                    // ruling: M9-Q12, of a stored service that a file has too the checks of its
                    // definition are dropped: those of the file start as it has them (agent.md §6).
                    let of_old = if api {
                        !old.contains_key(&gone)
                    } else {
                        !c.alone
                    };
                    of_old && matches!(c.kind, Kind::Ttl(_))
                });
                if goes {
                    self.put_check(&mut change, &mut copies, gone, None);
                }
            }
        }
        let service = Service {
            service,
            token: token.clone(),
            source,
        };
        self.put_service(&mut change, key.clone(), Some(service));
        let mut copies = Copies::default();
        for (id, size) in &mut old {
            let there = self.checks.get(id);
            *size = there.map_or(0, |c| copies.check_size(self, c));
        }
        let mut leaves: usize = old.values().sum();
        fits(self.size.saturating_sub(leaves), most)?;
        for mut check in checks {
            if check.name.is_empty() {
                // agent.md §5.1
                check.name = format!("Service '{name}' check");
            }
            let check =
                self.new_check(check, Some(key.clone()), token.clone(), source, false, now)?;
            let id = fold(&check.id);
            leaves -= old.remove(&id).unwrap_or_default();
            self.put_check(&mut change, &mut copies, id, Some(check));
            // At once: a short request can have checks whose copies of the name and the tags of the
            // service take gigabytes (ruling M9-Q18).
            fits(self.size.saturating_sub(leaves), most)?;
        }
        Ok(change)
    }

    fn add_own_check(
        &mut self,
        def: CheckDefinition,
        source: Source,
        now: Now,
    ) -> Result<Change, Refusal> {
        let mut check = def.check;
        // agent.md §4.1, §4.2
        if check.name.is_empty() {
            return Err(Refusal::Invalid("Missing check name".to_owned()));
        }
        if check.check_id.is_empty() {
            check.check_id.clone_from(&check.name);
        }
        let service = (!def.service_id.is_empty()).then(|| fold(&def.service_id));
        if service
            .as_ref()
            .is_some_and(|s| !self.services.contains_key(s))
        {
            // agent.md §4.2
            let id = quote(&def.service_id);
            return Err(Refusal::Unknown(format!("ServiceID {id} does not exist")));
        }
        let token = Secret::new(def.token);
        let check = self.new_check(check, service, token, source, true, now)?;
        let mut change = Change::default();
        let key = fold(&check.id);
        self.put_check(&mut change, &mut Copies::default(), key, Some(check));
        Ok(change)
    }

    /// The check of `def`, with the state of one that has its ID and its service.
    fn new_check(
        &self,
        def: CheckType,
        service: Option<String>,
        token: Secret,
        source: Source,
        alone: bool,
        now: Now,
    ) -> Result<Check, Refusal> {
        let ttl = ttl_of(&def)?;
        check_names(&def.check_id, &def.name)?;
        let key = fold(&def.check_id);
        if key == fold(SERF_HEALTH) {
            // unsu text: as for the service `consul`
            let text = "the check ID \"serfHealth\" is that of the servers";
            return Err(Refusal::Invalid(text.to_owned()));
        }
        if key == NODE_MAINTENANCE || key.starts_with(SERVICE_MAINTENANCE) {
            // unsu text: it would take the place of the maintenance mode.
            let id = quote(&def.check_id);
            let text = format!("the check ID {id} is that of a maintenance mode");
            return Err(Refusal::Invalid(text));
        }
        let first = match &*def.status {
            // http-api.md §4.2
            "" => Status::Critical,
            word => Status::parse(word).ok_or_else(|| {
                // agent.md §4.2
                let text = if alone {
                    "Bad check status"
                } else {
                    "Status for checks must 'passing', 'warning', 'critical'"
                };
                Refusal::Invalid(text.to_owned())
            })?,
        };
        let old = self.checks.get(&key).filter(|c| c.service == service);
        // agent.md §6: a check of a service of a file starts as its definition has it.
        let last = self.last.get(&key).filter(|_| service.is_none());
        let mut expires = now.after(ttl);
        let kind = match (old.map(|c| &c.kind), last) {
            (Some(Kind::Ttl(old)), _) => Kind::Ttl(old.clone().again(ttl, now.monotonic)),
            (_, Some(last)) => {
                expires = last.expires;
                Kind::after_restart(Some(ttl), last.clone(), now)
            }
            _ => {
                let output = String::new();
                let state = State {
                    status: first,
                    output,
                };
                Kind::Ttl(Ttl::new(ttl, state, now.monotonic))
            }
        };
        Ok(Check {
            id: def.check_id,
            name: def.name,
            notes: def.notes,
            service,
            token,
            source,
            expires,
            alone,
            kind,
        })
    }

    /// Removes the service `id` with its checks.
    ///
    /// # Errors
    /// There is none.
    pub fn deregister(&mut self, id: &str) -> Result<Change, Refusal> {
        let key = fold(id);
        if !self.services.contains_key(&key) {
            return Err(unknown("service", id));
        }
        let mut change = Change::default();
        let mut copies = Copies::default();
        for check in self.checks_of(&key) {
            self.put_check(&mut change, &mut copies, check, None);
        }
        self.put_service(&mut change, key, None);
        Ok(change)
    }

    /// Removes the check `id`.
    ///
    /// # Errors
    /// There is none.
    pub fn deregister_check(&mut self, id: &str) -> Result<Change, Refusal> {
        let key = fold(id);
        if !self.checks.contains_key(&key) {
            return Err(unknown("check", id));
        }
        let mut change = Change::default();
        self.put_check(&mut change, &mut Copies::default(), key, None);
        Ok(change)
    }

    /// A beat of the TTL check `check`. A long `output` is cut, one for which there is no room left is
    /// dropped; the beat counts all the same.
    ///
    /// # Errors
    /// There is no such check, or it has no TTL.
    pub fn set_status(
        &mut self,
        check: &str,
        status: Status,
        output: &str,
        now: Now,
    ) -> Result<Change, Refusal> {
        let key = fold(check);
        let old = self.checks.get(&key).cloned();
        let old = old.ok_or_else(|| unknown("check", check))?;
        let Kind::Ttl(ttl) = &old.kind else {
            // agent.md §4.3
            let text = format!("CheckID {} does not have associated TTL", quote(check));
            return Err(Refusal::Failed(text));
        };
        let mut output = output.to_owned();
        if output.len() > OUTPUT_MAX {
            // agent.md §4.3
            let (all, cut) = (output.len(), output.floor_char_boundary(OUTPUT_MAX));
            output.truncate(cut);
            output = format!("{output} ... (captured {cut} of {all} bytes)");
        }
        let room = SIZE_MAX.saturating_sub(self.size);
        let fits = text_size(&output) <= text_size(old.output()).saturating_add(room);
        if !fits {
            output.clear();
        }
        let beat = Event::Beat(State { status, output });
        let (next, update) = ttl.step(beat, now.monotonic);
        let mut change = Change::default();
        let next = Check {
            expires: now.after(ttl.ttl()),
            kind: Kind::Ttl(next),
            ..Check::clone(&old)
        };
        self.put_check(&mut change, &mut Copies::default(), key, Some(next));
        change.urgent = update == Update::Status;
        change.quiet = update == Update::None;
        Ok(change)
    }

    /// Turns the TTL checks critical whose time is over.
    pub fn expire(&mut self, now: Now) -> Change {
        let mut change = Change::default();
        let mut copies = Copies::default();
        // Changing `self.checks` leaves a clone as it was.
        for (key, check) in &self.checks.clone() {
            let Kind::Ttl(ttl) = &check.kind else {
                continue;
            };
            let (next, update) = ttl.step(Event::Tick, now.monotonic);
            if update != Update::None {
                let next = Check {
                    kind: Kind::Ttl(next),
                    ..Check::clone(check)
                };
                let urgent = change.urgent || update == Update::Status;
                self.put_check(&mut change, &mut copies, key.clone(), Some(next));
                change.urgent = urgent;
            }
        }
        change
    }

    /// When [`Local::expire`] has something to do next, on the monotonic clock.
    #[must_use]
    pub fn next_expiry(&self) -> Option<Duration> {
        let ends = |c: &Arc<Check>| match &c.kind {
            Kind::Ttl(ttl) => ttl.ends(),
            Kind::Maintenance => None,
        };
        self.checks.values().filter_map(ends).min()
    }

    /// Turns the maintenance mode of `of` on, for `reason`, or off. Doing it twice is no error. A
    /// reason for which there is no room left is cut.
    ///
    /// # Errors
    /// There is no such service.
    pub fn maintenance(
        &mut self,
        of: Target<'_>,
        reason: Option<&str>,
        on: bool,
    ) -> Result<Change, Refusal> {
        // http-api.md §4.2
        let (id, name, what, service) = match of {
            Target::Node => {
                let id = NODE_MAINTENANCE.to_owned();
                (id, "Node Maintenance Mode", "node", None)
            }
            Target::Service(id) => {
                let key = fold(id);
                let service = self.services.get(&key);
                let service = service.ok_or_else(|| unknown("service", id))?;
                let id = format!("{SERVICE_MAINTENANCE}{}", service.service.id);
                (id, "Service Maintenance Mode", "service", Some(key))
            }
        };
        let token = service.as_ref().and_then(|key| self.services.get(key));
        let token = token.map_or_else(|| Secret::new(""), |s| s.token.clone());
        let mut change = Change::default();
        let key = fold(&id);
        let notes = reason.filter(|r| !r.is_empty()).map_or_else(
            // Recorded for the node.
            || {
                format!(
                    "Maintenance mode is enabled for this {what}, but no reason was provided. This \
                     is a default message."
                )
            },
            ToOwned::to_owned,
        );
        // agent.md §4.4: the first reason stays.
        if on == self.checks.contains_key(&key) {
            return Ok(change);
        }
        let mut check = Check {
            id,
            name: name.to_owned(),
            notes: String::new(),
            service,
            token,
            source: Source::Api,
            expires: 0,
            alone: false,
            kind: Kind::Maintenance,
        };
        let room = SIZE_MAX.saturating_sub(self.size + self.check_size(&check));
        let mut left = room;
        let fits = |c: &char| {
            let rest = left.checked_sub(text_size(c.encode_utf8(&mut [0; 4])));
            rest.inspect(|rest| left = *rest).is_some()
        };
        check.notes = notes.chars().take_while(fits).collect();
        let new = on.then_some(check);
        self.put_check(&mut change, &mut Copies::default(), key, new);
        Ok(change)
    }

    /// Whether the tags of the service `id` are those of the catalog.
    pub(crate) fn has_foreign_tags(&self, id: &str) -> bool {
        self.service(id)
            .is_some_and(|s| s.service.enable_tag_override)
    }

    /// Whether [`Local::adopt_tags`] finds other tags in `remote`.
    pub(crate) fn lacks_tags(&self, remote: &Remote) -> bool {
        remote.services().iter().any(|there| {
            let own = self.service(&there.id);
            own.is_some_and(|own| {
                own.service.enable_tag_override && tags(&own.service) != tags(there)
            })
        })
    }

    /// Takes over the tags that the catalog has for a service with `EnableTagOverride` (`agent.md`
    /// §3). To be called before each [`plan`](crate::plan()), which sends what follows from it. Tags
    /// for which there is no room are left in the catalog alone, and `plan` does not touch them.
    pub fn adopt_tags(&mut self, remote: &Remote, own: &Own) -> Change {
        let mut change = Change::default();
        if remote.is_of_another(own) {
            return change;
        }
        let mut full = OrdMap::new();
        let mut counts = None;
        for there in remote.services() {
            let key = fold(&there.id);
            let Some(own) = self.services.get(&key) else {
                continue;
            };
            if !own.service.enable_tag_override || tags(&own.service) == tags(there) {
                continue;
            }
            let mut hash = DefaultHasher::new();
            tags(there).hash(&mut hash);
            let hash = hash.finish();
            if self.no_room.get(&key) == Some(&hash) {
                full.insert(key, hash);
                continue;
            }
            let mut own = Service::clone(own);
            own.service.tags.clone_from(&there.tags);
            let checks = counts.get_or_insert_with(|| self.check_counts());
            let checks = checks.get(&key).copied().unwrap_or_default();
            let mut next = self.clone();
            let mut more = Change::default();
            let fit = values(&own.service).and_then(|()| {
                next.replace_service(&mut more, key.clone(), Some(own), checks);
                fits(next.size, SIZE_MAX.max(self.size))
            });
            if let Err(why) = fit {
                if !self.told {
                    let service = &there.id;
                    // unsu text
                    tracing::warn!(?service, %why, "the tags of the catalog are not taken over");
                }
                self.told = true;
                full.insert(key, hash);
                continue;
            }
            *self = next;
            change.merge(more);
        }
        self.told = !full.is_empty();
        // What was taken over may have left more room than there was for the others.
        self.no_room = if change.is_empty() {
            full
        } else {
            OrdMap::new()
        };
        change.urgent = false;
        change
    }

    /// The services by [`fold`]ed ID.
    pub fn services(&self) -> impl Iterator<Item = (&String, &Service)> {
        self.services.iter().map(|(key, s)| (key, &**s))
    }

    /// The checks by [`fold`]ed ID.
    pub fn checks(&self) -> impl Iterator<Item = (&String, &Check)> {
        self.checks.iter().map(|(key, c)| (key, &**c))
    }

    /// About the bytes of all of them in the catalog, at most [`SIZE_MAX`] or a bit more.
    #[must_use]
    pub fn size(&self) -> usize {
        self.size
    }

    /// The service `id` with its [`fold`]ed ID.
    #[must_use]
    pub fn entry(&self, id: &str) -> Option<(&String, &Service)> {
        let found = self.services.get_key_value(&fold(id));
        found.map(|(key, s)| (key, &**s))
    }

    /// The service `id`.
    #[must_use]
    pub fn service(&self, id: &str) -> Option<&Service> {
        self.services.get(&fold(id)).map(|s| &**s)
    }

    /// The check `id`.
    #[must_use]
    pub fn check(&self, id: &str) -> Option<&Check> {
        self.checks.get(&fold(id)).map(|c| &**c)
    }

    /// The services and checks with these [`fold`]ed IDs as they are now, for the store.
    pub(crate) fn entries(&self, services: &BTreeSet<String>, checks: &BTreeSet<String>) -> Change {
        let service = |key: &String| (key.clone(), self.services.get(key).cloned());
        let check = |key: &String| (key.clone(), self.checks.get(key).cloned());
        Change {
            services: services.iter().map(service).collect(),
            checks: checks.iter().map(check).collect(),
            ..Change::default()
        }
    }

    fn checks_of(&self, service: &str) -> Vec<String> {
        let of = |c: &Check| c.service.as_deref() == Some(service);
        let checks = self.checks.iter().filter(|(_, c)| of(c));
        checks.map(|(key, _)| key.clone()).collect()
    }

    /// How many checks each service has.
    fn check_counts(&self) -> HashMap<String, usize> {
        #[cfg(test)]
        tests::SCANS.set(tests::SCANS.get() + 1);
        let mut counts = HashMap::new();
        for service in self.checks.values().filter_map(|c| c.service.as_ref()) {
            if let Some(count) = counts.get_mut(service) {
                *count += 1;
            } else {
                counts.insert(service.clone(), 1);
            }
        }
        counts
    }

    fn put_service(&mut self, change: &mut Change, key: String, new: Option<Service>) {
        let checks = self.check_counts().remove(&key).unwrap_or_default();
        self.replace_service(change, key, new, checks);
    }

    /// [`Local::put_service`] of one that has so many `checks`.
    fn replace_service(
        &mut self,
        change: &mut Change,
        key: String,
        new: Option<Service>,
        checks: usize,
    ) {
        // Each check has a copy of what `copies` counts, which is long to count for each.
        let weigh = |all: &Self| -> usize {
            let service = all.services.get(&key).map_or(0, |s| service_size(s));
            service.saturating_add(checks.saturating_mul(all.copies(&key)))
        };
        let before = weigh(self);
        let new = new.map(Arc::new);
        // A server may take with another token what it has refused.
        let old = self.services.get(&key);
        change.urgent |= old.map(|s| &s.service) != new.as_ref().map(|s| &s.service)
            || old.map(|s| s.token.expose()) != new.as_ref().map(|s| s.token.expose());
        match &new {
            Some(new) => self.services.insert(key.clone(), Arc::clone(new)),
            None => self.services.remove(&key),
        };
        self.size = (self.size + weigh(self)).saturating_sub(before);
        self.no_room.clear();
        change.services.insert(key, new);
    }

    fn put_check(
        &mut self,
        change: &mut Change,
        copies: &mut Copies,
        key: String,
        new: Option<Check>,
    ) {
        let new = new.map(Arc::new);
        let old = self.checks.get(&key);
        change.urgent |= old.map(|c| c.token.expose()) != new.as_ref().map(|c| c.token.expose());
        let before = old.map_or(0, |c| copies.check_size(self, c));
        // Its service is the same before and after.
        change.urgent |= self.sent_part(self.checks.get(&key)) != self.sent_part(new.as_ref());
        match &new {
            Some(new) => self.checks.insert(key.clone(), Arc::clone(new)),
            None => self.checks.remove(&key),
        };
        let after = new.as_ref().map_or(0, |c| copies.check_size(self, c));
        self.size = (self.size + after).saturating_sub(before);
        if after != before {
            self.no_room.clear();
        }
        change.checks.insert(key, new);
    }

    /// What a sync sends of `check` besides what it takes from its service; none if that is not there.
    fn sent_part<'a>(&self, check: Option<&'a Arc<Check>>) -> Option<impl PartialEq + use<'a>> {
        let c = check?;
        let service = c.service.as_ref();
        let sent = service.is_none_or(|key| self.services.contains_key(key));
        let maintenance = matches!(c.kind, Kind::Maintenance);
        let texts = [&*c.id, &c.name, &c.notes, c.output()];
        sent.then_some((texts, c.status(), c.alone, maintenance, service))
    }

    /// About the bytes of `c`, most of them in the catalog.
    #[must_use]
    pub fn check_size(&self, c: &Check) -> usize {
        Copies::default().check_size(self, c)
    }

    /// What each check of `service` has a copy of: its ID, its name and its tags, as they are in
    /// memory (ruling M9-Q20).
    fn copies(&self, service: &str) -> usize {
        self.services.get(service).map_or(0, |s| {
            #[cfg(test)]
            tests::COPIES.set(tests::COPIES.get() + 1);
            let tags = s.service.tags.iter().flatten().map(|t| text_size(t) + COPY);
            let names = [&s.service.id, &s.service.service].map(|t| text_size(t) + COPY);
            names.iter().sum::<usize>() + tags.sum::<usize>()
        })
    }

    /// The service `key` as `GET /v1/agent/service/:id` shows it, without `ContentHash`.
    #[must_use]
    pub fn shown_service(&self, id: &str, datacenter: &str) -> Option<AgentService> {
        let s = &self.service(id)?.service;
        let weights = s.weights.as_deref().cloned().unwrap_or_default();
        // The two structs have the same keys (`http-api.md` §4.2: absent unless it is a proxy).
        let proxy = PROXIES
            .contains(&&*s.kind)
            .then(|| {
                serde_json::to_value(&s.proxy)
                    .and_then(serde_json::from_value)
                    .ok()
            })
            .flatten();
        Some(AgentService {
            address: s.address.clone(),
            connect: s.connect.native.then(|| {
                Box::new(AgentServiceConnect {
                    native: true,
                    ..AgentServiceConnect::default()
                })
            }),
            datacenter: datacenter.to_owned(),
            enable_tag_override: s.enable_tag_override,
            id: s.id.clone(),
            kind: s.kind.clone(),
            locality: s.locality.clone(),
            meta: Some(s.meta.clone().unwrap_or_default()),
            port: s.port,
            ports: ports(s),
            proxy,
            service: s.service.clone(),
            socket_path: s.socket_path.clone(),
            tagged_addresses: s.tagged_addresses.clone().filter(|t| !t.is_empty()),
            tags: Some(s.tags.clone().unwrap_or_default()),
            weights: AgentWeights {
                passing: weights.passing,
                warning: weights.warning,
            },
            ..AgentService::default()
        })
    }

    /// The service `id` as a sync sends it: `Port` is 0 beside `Ports` (`http-api.md` §9.20).
    #[must_use]
    pub fn sent_service(&self, id: &str) -> Option<NodeService> {
        let mut s = self.service(id)?.service.clone();
        if ports(&s).is_some() {
            s.port = 0;
        }
        Some(s)
    }

    /// The check `id` of the node `node` as `GET /v1/agent/checks` shows it.
    #[must_use]
    pub fn shown_check(&self, id: &str, node: &str) -> Option<HealthCheck> {
        let mut c = self.sent_check(id, node)?;
        c.service_tags.get_or_insert_default();
        Some(c)
    }

    /// The check `id` of the node `node` as a sync sends it (`agent.md` §3); none if its service is
    /// not there.
    #[must_use]
    pub fn sent_check(&self, id: &str, node: &str) -> Option<HealthCheck> {
        let c = self.check(id)?;
        let service = match &c.service {
            Some(key) => Some(&self.services.get(key)?.service),
            None => None,
        };
        let time = if c.alone { "0s" } else { "" };
        Some(HealthCheck {
            check_id: c.id.clone(),
            interval: time.to_owned(),
            name: c.name.clone(),
            node: node.to_owned(),
            notes: c.notes.clone(),
            output: c.output().to_owned(),
            service_id: service.map_or_else(String::new, |s| s.id.clone()),
            service_name: service.map_or_else(String::new, |s| s.service.clone()),
            service_tags: service.and_then(|s| s.tags.clone()),
            status: c.status().as_str().to_owned(),
            timeout: time.to_owned(),
            r#type: match c.kind {
                Kind::Ttl(_) => "ttl",
                Kind::Maintenance => "maintenance",
            }
            .to_owned(),
            ..HealthCheck::default()
        })
    }
}

/// unsu text
pub(crate) const NEVER_DROPPED: &str =
    "DeregisterCriticalServiceAfter has no effect in unsu yet: the service stays";

/// How many checks of `def` have a `DeregisterCriticalServiceAfter`.
pub(crate) fn never_dropped(def: &Definition) -> usize {
    let has = |c: &&CheckType| c.deregister_critical_service_after != 0;
    match def {
        Definition::Service(s) => {
            let checks = s.checks.iter().flatten().chain([&s.check]);
            checks.filter(has).count()
        }
        Definition::Check(c) => usize::from(has(&&c.check)),
    }
}

/// Refuses a registration that brings the size to `size` when `most` is allowed.
fn fits(size: usize, most: usize) -> Result<(), Refusal> {
    if size <= most {
        return Ok(());
    }
    // unsu text
    Err(Refusal::Invalid(format!(
        "the services and checks of this agent would take more than {SIZE_MAX} bytes, which is the \
         most"
    )))
}

/// Refuses what the catalog would (rulings M5-Q67 and M9-Q18), before it is taken for registered.
fn service_names(id: &str, name: &str) -> Result<(), Refusal> {
    short("ID of the service", id, NAME_MAX)
        .and_then(|()| short("name of the service", name, NAME_MAX))
        .map_err(Refusal::Invalid)
}

/// The same for a check.
fn check_names(id: &str, name: &str) -> Result<(), Refusal> {
    short("ID of the check", id, TEXT_MAX)
        .and_then(|()| short("name of the check", name, TEXT_MAX))
        .map_err(Refusal::Invalid)
}

/// Refuses a service that the catalog would for its number of values. A write has the tags twice, in
/// the service and in its check, and one check cannot be split. One without a check is refused
/// alike, as that of its maintenance can come at any time (ruling M9-Q20).
fn values(service: &NodeService) -> Result<(), Refusal> {
    let request = RegisterRequest {
        service: Some(Box::new(service.clone())),
        check: Some(Box::new(HealthCheck {
            service_tags: service.tags.clone(),
            ..HealthCheck::default()
        })),
        ..RegisterRequest::default()
    };
    let mut opts = kiyome_codec::Options::consul();
    opts.max_elements = Some(VALUES_MAX);
    let read = kiyome_codec::to_vec(&request)
        .and_then(|body| kiyome_codec::from_slice_with::<RegisterRequest>(&body, opts));
    match read {
        // unsu text
        Err(kiyome_codec::Error::Budget { .. }) => Err(Refusal::Invalid(format!(
            "the service has more than {VALUES_MAX} values, the most that the catalog takes at once \
             with one check: every field and every element of a list, and each tag twice"
        ))),
        _ => Ok(()),
    }
}

/// What `c` takes without the copies of what its service has. Its token is not in the catalog, but
/// in memory and in the store, once for each check of a registration.
fn own_size(c: &Check) -> usize {
    let own = [&*c.id, &c.name, &c.notes, c.output()].map(text_size);
    CHECK_KEYS + own.iter().sum::<usize>() + c.token.expose().len()
}

/// The recorded text for an ID that is not there.
fn unknown(what: &str, id: &str) -> Refusal {
    // http-api.md §4.2, scenario `agent`
    Refusal::Unknown(format!(
        "Unknown {what} ID {}. Ensure that the {what} ID is passed, not the {what} name.",
        quote(id)
    ))
}

/// The larger of its two forms: unsu's servers bound an answer by the size of its JSON (ruling
/// M8-Q10). And what its elements take in memory (ruling M9-Q21), and its token, as for a check.
fn service_size(s: &Service) -> usize {
    let json = serde_json::to_vec(&s.service).map_or(0, |b| b.len());
    let sent = kiyome_codec::to_vec(&s.service).map_or(0, |b| b.len().max(json));
    let elements = serde_json::to_value(&s.service).map_or(0, |v| elements(&v));
    sent + elements.saturating_mul(COPY) + s.token.expose().len()
}

/// How many elements `value` has in its lists and maps. An entry of a map counts three times: its key,
/// its value, and its place, for which a map keeps room ahead.
fn elements(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Array(all) => all.iter().map(|v| 1 + elements(v)).sum(),
        serde_json::Value::Object(all) => all.values().map(|v| 3 + elements(v)).sum(),
        _ => 0,
    }
}

/// The bytes of `text` in JSON, without its quotes; never less than it has itself.
fn text_size(text: &str) -> usize {
    let size = |c: char| match c {
        '"' | '\\' => 2,
        c if c < ' ' => 6,
        c => c.len_utf8(),
    };
    text.chars().map(size).sum()
}

pub(crate) fn tags(s: &NodeService) -> &[String] {
    s.tags.as_deref().unwrap_or_default()
}

/// The entries of `Ports`, if there are any.
pub(crate) fn ports(s: &NodeService) -> Option<Vec<ServicePort>> {
    if !matches!(&s.ports, Opaque::Array(all) if !all.is_empty()) {
        return None;
    }
    let bytes = kiyome_codec::to_vec(&s.ports).ok()?;
    kiyome_codec::from_slice(&bytes).ok()
}

/// The service of `def` with the defaults of the agent (`http-api.md` §4.2).
fn node_service(def: ServiceDefinition) -> Result<NodeService, Refusal> {
    let ports = kiyome_codec::to_vec(&def.ports).and_then(|b| kiyome_codec::from_slice(&b));
    let ports: Opaque = ports.map_err(|e| Refusal::Invalid(e.to_string()))?;
    let mut service = NodeService {
        ai: def.ai,
        address: def.address,
        connect: def.connect.map_or_else(Default::default, |c| *c),
        enable_tag_override: def.enable_tag_override,
        id: if def.id.is_empty() {
            def.name.clone()
        } else {
            def.id
        },
        kind: def.kind,
        locality: def.locality,
        meta: def.meta,
        port: def.port,
        ports,
        proxy: def.proxy.map_or_else(Default::default, |p| *p),
        service: def.name,
        socket_path: def.socket_path,
        tagged_addresses: def.tagged_addresses,
        tags: def.tags,
        weights: def.weights,
        ..NodeService::default()
    };
    fill_service(&mut service);
    // http-api.md §9.20
    check_service(&mut service)
        .map_err(|why| Refusal::Invalid(format!("Validation failed: {why}")))?;
    let mut tagged: IndexMap<_, _> = service.tagged_addresses.take().unwrap_or_default();
    if !service.address.is_empty() {
        // ruling: M9-Q11: only IPv4 is recorded; a name has none of the two.
        let names = match service.address.parse() {
            Ok(std::net::IpAddr::V4(_)) => ["lan_ipv4", "wan_ipv4"].as_slice(),
            Ok(std::net::IpAddr::V6(_)) => &["lan_ipv6", "wan_ipv6"],
            Err(_) => &[],
        };
        for name in names {
            let address = service.address.clone();
            let port = service.port;
            let own = ServiceAddress { address, port };
            tagged.entry((*name).to_owned()).or_insert(own);
        }
    }
    // `{}` without any (http-api.md §9.14).
    service.tagged_addresses = Some(tagged);
    Ok(service)
}

/// The TTL of `c`; every other type is refused by its name (ruling M9-Q11).
fn ttl_of(c: &CheckType) -> Result<Duration, Refusal> {
    let types = [
        ("Docker", !c.docker_container_id.is_empty()),
        (
            "script",
            c.script_args.as_ref().is_some_and(|a| !a.is_empty()),
        ),
        ("HTTP", !c.http.is_empty()),
        ("H2PING", !c.h2_ping.is_empty()),
        ("TCP", !c.tcp.is_empty()),
        ("UDP", !c.udp.is_empty()),
        ("gRPC", !c.grpc.is_empty()),
        ("OSService", !c.os_service.is_empty()),
        (
            "alias",
            !c.alias_node.is_empty() || !c.alias_service.is_empty(),
        ),
    ];
    // unsu text
    if let Some((name, _)) = types.iter().find(|(_, set)| *set) {
        let text = format!("a check of the type {name} comes with a later version of unsu");
        return Err(Refusal::Invalid(text));
    }
    // agent.md §4.2
    let invalid = |why| Err(Refusal::Invalid(format!("Invalid check: {why}")));
    if c.output_max_size < 0 {
        return invalid("MaxOutputMaxSize must be positive");
    }
    let ttl = u64::try_from(c.ttl).unwrap_or_default();
    if ttl == 0 {
        return invalid("TTL must be > 0 for TTL checks");
    }
    if c.interval != 0 {
        return invalid("Interval and TTL cannot both be specified");
    }
    Ok(Duration::from_nanos(ttl))
}

#[cfg(test)]
pub(crate) mod tests;
