//! What the aliases of an agent show (`checks.md` §8; rulings M11-Q3 and M11-Q15).

use std::collections::{BTreeSet, HashMap, HashSet};

use unsu_checks::{State, Status, alias, alias::Seen};
use unsu_state::{fold, folds_equal};
use unsu_structs::{HealthCheck, IndexedNodeServices};

use crate::Local;
use crate::local::{Check, Kind};

/// Of each service, and of the node under `""`, the checks that can matter to an alias: for each status
/// the first two, as one of them can be the alias itself.
#[derive(Default)]
struct Firsts<'a>(HashMap<String, Vec<(&'a str, Seen<'a>)>>);

impl<'a> Firsts<'a> {
    /// Adds the check `id` of `service`. They have to come in the order of their IDs.
    fn add(&mut self, service: &str, id: &'a str, seen: Seen<'a>) {
        if !self.0.contains_key(service) {
            self.0.insert(service.to_owned(), Vec::new());
        }
        if let Some(of) = self.0.get_mut(service)
            && of.iter().filter(|(_, s)| s.status == seen.status).count() < 2
        {
            of.push((id, seen));
        }
    }

    /// What an alias of `service` shows, or of the node, if it is the check `but`.
    fn state(&self, service: &str, but: Option<&str>) -> State {
        let of = |service| self.0.get(service).into_iter().flatten();
        let own = of(service).filter(|_| !service.is_empty());
        let mut all: Vec<_> = own.chain(of("")).collect();
        all.retain(|(id, _)| but != Some(&*fold(id)));
        all.sort_by_key(|(id, _)| *id);
        alias::state(all.into_iter().map(|(_, seen)| *seen))
    }
}

/// The node that `check` asks the servers about, if it is such an alias.
pub(crate) fn node_of(check: &Check) -> Option<&str> {
    let is_one = matches!(check.kind, Kind::Alias(_)) && !check.def.alias_node.is_empty();
    is_one.then_some(&*check.def.alias_node)
}

fn is_alias(check: &Check) -> bool {
    matches!(check.kind, Kind::Alias(_))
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
pub(crate) fn states(local: &Local) -> Vec<(String, State)> {
    // The service of each alias, and the aliases of each service.
    let own = local.aliases().filter(|(_, c)| node_of(c).is_none());
    let own: Vec<_> = own
        .map(|(key, c)| (key, c, fold(&c.def.alias_service)))
        .collect();
    let mut aliases: HashMap<&str, Vec<(&str, &Check)>> = HashMap::from([("", Vec::new())]);
    for (key, check, of) in &own {
        aliases.entry(of).or_default().push((key, check));
    }
    let mut seen: HashMap<&str, Vec<(&str, &Check)>> = HashMap::new();
    let mut bad: HashMap<&str, Bad> = HashMap::new();
    #[cfg(test)]
    crate::local::tests::SCANS.set(crate::local::tests::SCANS.get() + 1);
    for (key, check) in local.checks() {
        let of = check.service.as_deref().unwrap_or_default();
        if aliases.contains_key(of) {
            seen.entry(of).or_default().push((key, check));
            bad.entry(of).or_default().add(check.status());
        }
    }
    let status = settled(local, &aliases, bad);

    let mut firsts = Firsts::default();
    for (of, checks) in seen {
        for (key, check) in checks {
            let seen = Seen {
                name: &check.name,
                status: status.get(key).copied().unwrap_or(check.status()),
                output: check.output(),
                is_alias: is_alias(check),
            };
            firsts.add(of, key, seen);
        }
    }
    let state = |(key, check, of): (&String, &Check, String)| {
        let state = if local.service(&of).is_some() {
            firsts.state(&of, Some(key))
        } else {
            no_service(&check.def.alias_service, "")
        };
        (key.clone(), state)
    };
    own.into_iter().map(state).collect()
}

/// The status of each of `aliases`, which can see each other: first those that get worse, until none
/// does, and then those that get better. So each changes four times at most, and two that see each other
/// hold each other up, as in Consul (ruling M11-Q3). `bad` are the checks of each service that an alias
/// sees.
fn settled<'a>(
    local: &Local,
    aliases: &HashMap<&'a str, Vec<(&'a str, &'a Check)>>,
    mut bad: HashMap<&'a str, Bad>,
) -> HashMap<&'a str, Status> {
    let all = aliases.values().flatten();
    let mut status: HashMap<&str, Status> = all.map(|(key, c)| (*key, c.status())).collect();
    for gets_worse in [true, false] {
        let mut left: BTreeSet<&str> = aliases.keys().copied().collect();
        while let Some(of) = left.pop_first() {
            let is_there = local.service(of).is_some();
            for (key, check) in aliases.get(of).into_iter().flatten() {
                let old = status.get(key).copied().unwrap_or(check.status());
                let home = check.service.as_deref().unwrap_or_default();
                let [own, node] = [of, ""].map(|s| bad.get(s).copied().unwrap_or_default());
                let mut sees = own.and(node);
                if home == of || home.is_empty() {
                    sees.take(old);
                }
                let new = if is_there {
                    sees.worst()
                } else {
                    Status::Critical
                };
                if new == old || (new > old) != gets_worse {
                    continue;
                }
                status.insert(key, new);
                if let Some(home) = bad.get_mut(home) {
                    home.take(old);
                    home.add(new);
                }
                if home.is_empty() {
                    left.extend(aliases.keys());
                } else if let Some((home, _)) = aliases.get_key_value(home) {
                    left.insert(home);
                }
            }
        }
    }
    status
}

/// What the servers say of the node of some aliases.
pub(crate) struct Node {
    /// Its name as the first of these aliases has it.
    pub(crate) name: String,
    /// Whether it is that of this agent.
    pub(crate) is_own: bool,
    /// Its checks by ID.
    pub(crate) checks: Vec<HealthCheck>,
    /// Its services, if one of the aliases [`lacks`] its checks.
    pub(crate) services: Option<IndexedNodeServices>,
}

/// Whether the services of its node are needed to tell what the alias `check` shows: without `checks` of
/// its service the service can be gone, and without any the node.
pub(crate) fn lacks(check: &Check, checks: &[HealthCheck]) -> bool {
    let of = &check.def.alias_service;
    let mut checks = checks.iter();
    !checks.any(|c| of.is_empty() || folds_equal(&c.service_id, of))
}

/// What each alias of `local` shows that is one of `node`, by [`fold`]ed ID, or why nobody knows.
pub(crate) fn states_on(
    local: &Local,
    node: &str,
    seen: &Result<Node, String>,
) -> Vec<(String, State)> {
    let aliases = local.aliases_on(node);
    let seen = match seen {
        Ok(seen) => seen,
        Err(why) => {
            let text = format!("Failure checking aliased node or service: {why}");
            return aliases
                .map(|(key, _)| (key.clone(), critical(text.clone())))
                .collect();
        }
    };
    let mut firsts = Firsts::default();
    for check in &seen.checks {
        // One of a file has no type. Its output tells.
        let is_alias = check.r#type == "alias"
            || check.r#type.is_empty() && check.output.starts_with("Aliased check ");
        let of = Seen {
            name: &check.name,
            status: Status::parse(&check.status).unwrap_or(Status::Critical),
            output: &check.output,
            is_alias,
        };
        firsts.add(&fold(&check.service_id), &check.check_id, of);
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
        let but = seen.is_own.then_some(&**key);
        let found = || firsts.state(&of, but);
        let state = if of.is_empty() && !seen.checks.is_empty() || firsts.0.contains_key(&of) {
            found()
        } else {
            match &services {
                // The alias came after the question, and is asked about anew.
                None => return None,
                // ruling: M11-Q15
                Some(None) => critical(format!("Node {} could not be found", seen.name)),
                Some(Some(ids)) if of.is_empty() || ids.contains(&of) => found(),
                Some(Some(_)) => no_service(&check.def.alias_service, &seen.name),
            }
        };
        Some((key.clone(), state))
    };
    aliases.filter_map(state).collect()
}

fn no_service(id: &str, node: &str) -> State {
    critical(format!("Service {id} could not be found on node {node}"))
}

fn critical(output: String) -> State {
    State {
        status: Status::Critical,
        output,
    }
}

#[cfg(test)]
mod tests;
