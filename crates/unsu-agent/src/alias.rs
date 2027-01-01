//! What the aliases of an agent show (`checks.md` §8; rulings M11-Q3 and M11-Q15).

use std::collections::{BTreeSet, HashMap, HashSet};

use unsu_checks::{State, Status, alias, alias::Seen};
use unsu_state::{fold, folds_equal};
use unsu_structs::{HealthCheck, IndexedNodeServices};

use crate::Local;
use crate::local::{Check, Kind};

/// Where a check is that aliases see: of this service, or of the node under `""`. `None` for the aliases of this
/// node that are checks of it, which do not see each other: they know nothing that the others do not say (ruling
/// M11-Q20).
type Place<'a> = Option<&'a str>;

const NODE: Place<'static> = Some("");

/// Of each place the checks that can matter to an alias: for each status the first two, as one of them can be
/// the alias itself.
#[derive(Default)]
struct Firsts<'a> {
    of: HashMap<Option<String>, Vec<(&'a str, Seen<'a>)>>,
    /// The same for the critical checks that have [`was_found`].
    found: HashMap<Option<String>, Vec<&'a str>>,
}

impl<'a> Firsts<'a> {
    /// Adds the check `id`. They have to come in the order of their IDs.
    fn add(&mut self, place: Place<'_>, id: &'a str, seen: Seen<'a>, found: bool) {
        let place = place.map(str::to_owned);
        if found && seen.status == Status::Critical {
            let found = self.found.entry(place.clone()).or_default();
            if found.len() < 2 {
                found.push(id);
            }
        }
        let of = self.of.entry(place).or_default();
        if of.iter().filter(|(_, s)| s.status == seen.status).count() < 2 {
            of.push((id, seen));
        }
    }

    /// What an alias of `service` shows, or of the node, if it is the check `but`, and `of_node` if it is one
    /// of the node. And whether it was found to be so.
    fn state(&self, service: &str, but: Option<&str>, of_node: bool) -> Look {
        let mut places = vec![Some("")];
        places.extend((!service.is_empty()).then_some(Some(service)));
        places.extend((!of_node).then_some(None));
        let places: Vec<_> = places.into_iter().map(|p| p.map(str::to_owned)).collect();
        let is_other = |id: &str| but != Some(&*fold(id));
        let found = places.iter().filter_map(|p| self.found.get(p)).flatten();
        let found = { found }.any(|id| is_other(id));
        let mut all: Vec<_> = places
            .iter()
            .filter_map(|p| self.of.get(p))
            .flatten()
            .collect();
        all.retain(|(id, _)| is_other(id));
        all.sort_by_key(|(id, _)| *id);
        let state = alias::state(all.into_iter().map(|(_, seen)| *seen));
        Look { state, found }
    }
}

/// What an alias saw.
pub(crate) struct Look {
    pub(crate) state: State,
    /// Whether something was found to be wrong, if it is critical. Not if nobody answered, or if no critical
    /// check that it sees on this agent had a result: then the time of `DeregisterCriticalServiceAfter` does
    /// not run (ruling M11-Q21).
    pub(crate) found: bool,
}

/// Whether the status of `check`, if it is critical, was found.
fn was_found(check: &Check) -> bool {
    matches!(check.kind, Kind::Maintenance) || check.critical.is_running()
}

/// The node that `check` asks the servers about, if it is such an alias.
pub(crate) fn node_of(check: &Check) -> Option<&str> {
    let is_one = is_alias(check) && !check.def.alias_node.is_empty();
    is_one.then_some(&*check.def.alias_node)
}

fn is_alias(check: &Check) -> bool {
    matches!(check.kind, Kind::Alias(..))
}

/// Whether nothing is known of the alias `check` yet: what its registration says is no result, so nobody
/// counts it (ruling M11-Q20).
fn is_new(check: &Check) -> bool {
    matches!(check.kind, Kind::Alias(_, false))
}

/// `own` is the [`fold`]ed name of the node of this agent.
fn place<'a>(own: &str, check: &'a Check) -> Place<'a> {
    match &check.service {
        Some(service) => Some(service),
        None if is_alias(check) && node_of(check).is_none_or(|n| fold(n) == own) => None,
        None => NODE,
    }
}

/// How many checks are not passing.
#[derive(Clone, Copy, Default)]
struct Bad {
    warning: usize,
    critical: usize,
}

impl Bad {
    fn of(&mut self, status: Status) -> Option<&mut usize> {
        match status {
            Status::Passing => None,
            Status::Warning => Some(&mut self.warning),
            Status::Critical => Some(&mut self.critical),
        }
    }

    fn add(&mut self, status: Status) {
        if let Some(count) = self.of(status) {
            *count += 1;
        }
    }

    fn take(&mut self, status: Status) {
        if let Some(count) = self.of(status) {
            *count = count.saturating_sub(1);
        }
    }

    fn and(self, other: Self) -> Self {
        Self {
            warning: self.warning + other.warning,
            critical: self.critical + other.critical,
        }
    }

    /// What matters of it to an alias that is one of them, or none: only when this is another one, the aliases
    /// have to look again.
    fn view(self) -> [usize; 2] {
        let critical = self.critical.min(2);
        [
            critical,
            if critical == 2 {
                0
            } else {
                self.warning.min(2)
            },
        ]
    }

    fn worst(self) -> Status {
        if self.critical > 0 {
            Status::Critical
        } else if self.warning > 0 {
            Status::Warning
        } else {
            Status::Passing
        }
    }
}

/// What the aliases of `local` that look at it show now, by [`fold`]ed ID. All checks are gone through
/// once.
pub(crate) fn states(local: &Local) -> Vec<(String, Look)> {
    // The service of each alias, and the aliases of each service.
    let own = local.aliases().filter(|(_, c)| node_of(c).is_none());
    let own: Vec<_> = own
        .map(|(key, c)| (key, c, fold(&c.def.alias_service)))
        .collect();
    let mut aliases: Aliases<'_> = HashMap::new();
    for (key, check, of) in &own {
        aliases.entry(of).or_default().push((key, check));
    }
    let mut seen: HashMap<Place<'_>, Vec<(&str, &Check)>> = HashMap::new();
    #[cfg(test)]
    crate::local::tests::SCANS.set(crate::local::tests::SCANS.get() + 1);
    for (key, check) in local.checks() {
        let place = place(&local.own, check);
        if place.is_none_or(|of| of.is_empty() || aliases.contains_key(of)) {
            seen.entry(place).or_default().push((key, check));
        }
    }
    let status = settled(local, &aliases, &seen);
    let found = found(local, &aliases, &seen, &status);

    let mut firsts = Firsts::default();
    for (place, checks) in seen {
        for (key, check) in checks {
            let (status, found) = match status.get(key) {
                Some(status) => (*status, found.contains(key)),
                None if is_new(check) => continue,
                None => (check.status(), was_found(check)),
            };
            let seen = Seen {
                name: &check.name,
                status,
                output: check.output(),
                is_alias: is_alias(check),
            };
            firsts.add(place, key, seen, found);
        }
    }
    let state = |(key, check, of): (&String, &Check, String)| {
        let look = if local.service(&of).is_some() {
            firsts.state(&of, Some(key), check.service.is_none())
        } else {
            no_service(&check.def.alias_service, "")
        };
        (key.clone(), look)
    };
    own.into_iter().map(state).collect()
}

/// The aliases of each service.
type Aliases<'a> = HashMap<&'a str, Vec<(&'a str, &'a Check)>>;

/// The status of each of `aliases`, which can see each other: first those that get worse, until none
/// does, and then those that get better. So each changes four times at most, and two that see each other
/// hold each other up, as in Consul (ruling M11-Q3). `seen` are the checks of each place.
fn settled<'a>(
    local: &Local,
    aliases: &Aliases<'a>,
    seen: &HashMap<Place<'a>, Vec<(&'a str, &'a Check)>>,
) -> HashMap<&'a str, Status> {
    let now = |check: &Check| {
        if is_new(check) {
            Status::Passing
        } else {
            check.status()
        }
    };
    let all = aliases.values().flatten();
    let mut status: HashMap<&str, Status> = all.map(|(key, c)| (*key, now(c))).collect();
    let mut bad: HashMap<Place<'_>, Bad> = HashMap::new();
    for (place, checks) in seen {
        let of = bad.entry(*place).or_default();
        for (_, check) in checks {
            of.add(now(check));
        }
    }
    for gets_worse in [true, false] {
        let mut left: BTreeSet<&str> = aliases.keys().copied().collect();
        while let Some(of) = left.pop_first() {
            #[cfg(test)]
            crate::local::tests::ROUNDS.set(crate::local::tests::ROUNDS.get() + 1);
            let is_there = local.service(of).is_some();
            for (key, check) in aliases.get(of).into_iter().flatten() {
                let old = status.get(key).copied().unwrap_or(check.status());
                let home = place(&local.own, check);
                let bad_of = |place| bad.get(&place).copied().unwrap_or_default();
                let mut counts = bad_of(Some(of)).and(bad_of(NODE));
                if home.is_some() {
                    counts = counts.and(bad_of(None));
                }
                if home == Some(of) {
                    counts.take(old);
                }
                let new = if is_there {
                    counts.worst()
                } else {
                    Status::Critical
                };
                if new == old || (new > old) != gets_worse {
                    continue;
                }
                status.insert(key, new);
                let of_home = bad.entry(home).or_default();
                let before = of_home.view();
                of_home.take(old);
                of_home.add(new);
                if of_home.view() != before {
                    look_again(&mut left, aliases, home);
                }
            }
        }
    }
    status
}

/// The aliases that see `place` have to look again.
fn look_again<'a>(left: &mut BTreeSet<&'a str>, aliases: &Aliases<'a>, place: Place<'a>) {
    match place {
        None => left.extend(aliases.keys()),
        Some(of) if aliases.contains_key(of) => {
            left.insert(of);
        }
        Some(_) => {}
    }
}

/// Which of `aliases` are critical by something that was found, with what [`settled`] says: a service that is
/// not there, or a check with a result, be it behind other aliases.
fn found<'a>(
    local: &Local,
    aliases: &Aliases<'a>,
    seen: &HashMap<Place<'a>, Vec<(&'a str, &'a Check)>>,
    status: &HashMap<&str, Status>,
) -> HashSet<&'a str> {
    let counts = |(key, c): &(&str, &Check)| {
        !status.contains_key(key) && c.status() == Status::Critical && was_found(c)
    };
    let places = seen.iter().filter(|(_, checks)| checks.iter().any(counts));
    let mut places: HashSet<Place<'_>> = places.map(|(place, _)| *place).collect();
    let mut found = HashSet::new();
    let mut left: BTreeSet<&str> = aliases.keys().copied().collect();
    while let Some(of) = left.pop_first() {
        let is_there = local.service(of).is_some();
        for (key, check) in aliases.get(of).into_iter().flatten() {
            if found.contains(key) || status.get(key) != Some(&Status::Critical) {
                continue;
            }
            let home = place(&local.own, check);
            let has = |place| places.contains(&place);
            if !is_there || has(Some(of)) || has(NODE) || home.is_some() && has(None) {
                found.insert(*key);
                if places.insert(home) {
                    look_again(&mut left, aliases, home);
                }
            }
        }
    }
    found
}

/// What the servers say of the node of some aliases.
pub(crate) struct Node {
    /// Its name as the first of these aliases has it.
    pub(crate) name: String,
    /// Its checks by ID.
    pub(crate) checks: Vec<HealthCheck>,
    /// Its services, if one of the aliases [`lacks`] its checks.
    pub(crate) services: Option<IndexedNodeServices>,
}

/// Whether the services of `node` are needed to tell what the alias `check` of it shows: without `checks` of
/// its service the service can be gone, and without any the node.
pub(crate) fn lacks(local: &Local, node: &str, check: &Check, checks: &[HealthCheck]) -> bool {
    let of = &check.def.alias_service;
    let mut checks = checks.iter().filter(|c| counts(local, node, c));
    !checks.any(|c| of.is_empty() || folds_equal(&c.service_id, of))
}

/// Whether `check` of `node` in the catalog counts: not if it is an alias of this agent that [`is_new`].
fn counts(local: &Local, node: &str, check: &HealthCheck) -> bool {
    node != local.own || !local.check(&check.check_id).is_some_and(is_new)
}

/// What each alias of `local` shows that is one of `node`, by [`fold`]ed ID, or why nobody knows.
pub(crate) fn states_on(
    local: &Local,
    node: &str,
    seen: &Result<Node, String>,
) -> Vec<(String, Look)> {
    let aliases = local.aliases_on(node);
    let seen = match seen {
        Ok(seen) => seen,
        Err(why) => {
            let text = format!("Failure checking aliased node or service: {why}");
            return aliases
                .map(|(key, _)| {
                    let state = critical(text.clone());
                    let found = false;
                    (key.clone(), Look { state, found })
                })
                .collect();
        }
    };
    let mut firsts = Firsts::default();
    let is_own = node == local.own;
    for check in seen.checks.iter().filter(|c| counts(local, node, c)) {
        // Of another agent nobody can tell.
        let here = local.check(&check.check_id).filter(|_| is_own);
        // One of a file has no type. Its output tells.
        let is_alias = check.r#type == "alias"
            || check.r#type.is_empty() && check.output.starts_with("Aliased check ");
        let of = Seen {
            name: &check.name,
            status: Status::parse(&check.status).unwrap_or(Status::Critical),
            output: &check.output,
            is_alias,
        };
        let service = fold(&check.service_id);
        let place = match here {
            Some(check) => place(node, check),
            None => Some(&*service).filter(|s| !s.is_empty() || !is_alias),
        };
        firsts.add(place, &check.check_id, of, here.is_none_or(was_found));
    }
    let services = seen.services.as_ref();
    let services = services.map(|s| s.node_services.as_ref().map(|s| &s.services));
    let services = services.map(|s| {
        s.map(|s| {
            let ids = s.iter().flatten().map(|(id, _)| fold(id));
            ids.collect::<HashSet<_>>()
        })
    });
    let state = |(key, check): (&String, &Check)| {
        let of = fold(&check.def.alias_service);
        let but = is_own.then_some(&**key);
        let found = || firsts.state(&of, but, is_own && check.service.is_none());
        let state = if of.is_empty() && !seen.checks.is_empty()
            || firsts.of.contains_key(&Some(of.clone()))
        {
            found()
        } else {
            match &services {
                // The alias came after the question, and is asked about anew.
                None => return None,
                // ruling: M11-Q15
                Some(None) => missing(format!("Node {} could not be found", seen.name)),
                Some(Some(ids)) if of.is_empty() || ids.contains(&of) => found(),
                Some(Some(_)) => no_service(&check.def.alias_service, &seen.name),
            }
        };
        Some((key.clone(), state))
    };
    aliases.filter_map(state).collect()
}

fn no_service(id: &str, node: &str) -> Look {
    missing(format!("Service {id} could not be found on node {node}"))
}

fn missing(output: String) -> Look {
    let (state, found) = (critical(output), true);
    Look { state, found }
}

fn critical(output: String) -> State {
    State {
        status: Status::Critical,
        output,
    }
}

#[cfg(test)]
mod tests;
