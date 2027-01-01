//! The services and checks of new config files in the place of those of the old ones, while the agent runs (rulings
//! M13-Q1, Q1a and Q2).

use super::{
    Arc, Change, Check, Copies, Critical, Kind, Local, Now, Refusal, Run, SIZE_MAX, Scripts,
    Service, Source, Ttl, fits,
};
use crate::{InFile, files};

impl Local {
    /// Has the services and checks that a start with `defs` would have, and the warnings of that. What came
    /// over the API stays, and so does every entry that is as it was, with its time and its runner; such a
    /// one is not in the change. A check that is another one keeps its status and its output.
    ///
    /// # Errors
    /// An agent would not start with them, and nothing changed.
    pub(crate) fn replace_files(
        &mut self,
        defs: Vec<InFile>,
        scripts: Scripts,
        now: Now,
    ) -> Result<(Change, Vec<String>), Refusal> {
        let (wanted, warnings) = self.as_started(defs, scripts, now)?;
        let mut next = self.clone();
        next.generation = wanted.generation;
        let (mut change, mut copies) = (Change::default(), Copies::default());
        // Without those that go, so that the sizes of the services count for what stays.
        let gone = |key: &&String| !wanted.checks.contains_key(*key);
        for key in self.checks.keys().filter(gone) {
            next.put_check(&mut change, &mut copies, key.clone(), None);
        }
        let counts = next.check_counts();
        let count = |key: &String| counts.get(key).copied().unwrap_or_default();
        for key in self.services.keys() {
            if !wanted.services.contains_key(key) {
                next.replace_service(&mut change, key.clone(), None, count(key));
            }
        }
        for (key, new) in &wanted.services {
            let old = self.services.get(key);
            let new = carried_tags(old, new);
            if old.is_none_or(|old| !is_same_service(old, &new)) {
                next.replace_service(&mut change, key.clone(), Some(new), count(key));
            }
        }
        // They are others now.
        let mut copies = Copies::default();
        for (key, new) in &wanted.checks {
            let old = self.checks.get(key);
            if old.is_some_and(|old| is_same_check(old, new)) {
                continue;
            }
            let new = old.map_or_else(|| Check::clone(new), |old| carried(old, new, now));
            next.put_check(&mut change, &mut copies, key.clone(), Some(new));
        }
        // Outputs and tags that stay were not in it.
        fits(next.size, SIZE_MAX.max(self.size))?;
        *self = next;
        Ok((change, warnings))
    }

    /// What a start with `defs` makes of what came over the API, and its warnings.
    fn as_started(
        &self,
        defs: Vec<InFile>,
        scripts: Scripts,
        now: Now,
    ) -> Result<(Self, Vec<String>), Refusal> {
        let mut local = Self {
            own: self.own.clone(),
            generation: self.generation,
            ..Self::default()
        };
        let (mut change, mut copies) = (Change::default(), Copies::default());
        let services = self
            .services
            .iter()
            .filter(|(_, s)| s.source == Source::Api);
        for (key, s) in services {
            // No check is there yet.
            local.replace_service(&mut change, key.clone(), Some(Service::clone(s)), 0);
        }
        for (key, c) in self.checks.iter().filter(|(_, c)| c.source == Source::Api) {
            local.put_check(&mut change, &mut copies, key.clone(), Some(Check::clone(c)));
        }
        let (_, warnings) = files::register(&mut local, defs, scripts, now, true)?;
        local.settle();
        Ok((local, warnings))
    }
}

/// `new` with the tags of `old` if those are of the catalog, which has the say (`agent.md` §3).
fn carried_tags(old: Option<&Arc<Service>>, new: &Service) -> Service {
    let mut new = Service::clone(new);
    if let Some(old) = old
        && old.service.enable_tag_override
        && new.service.enable_tag_override
    {
        new.service.tags.clone_from(&old.service.tags);
    }
    new
}

fn is_same_service(old: &Service, new: &Service) -> bool {
    old.source == new.source
        && old.token.expose() == new.token.expose()
        && old.service == new.service
}

/// Whether the two have the same definition, whatever their states are.
fn is_same_check(old: &Check, new: &Check) -> bool {
    old.source == new.source
        && old.alone == new.alone
        && old.service == new.service
        && old.token.expose() == new.token.expose()
        && [&old.id, &old.name, &old.notes] == [&new.id, &new.name, &new.notes]
        && old.def == new.def
}

/// `new` with what `old`, which has its ID, has seen so far (ruling M13-Q2).
fn carried(old: &Check, new: &Check, now: Now) -> Check {
    let mut new = new.clone();
    let Some(state) = old.state().cloned() else {
        return new;
    };
    let counts = |c: &Check| {
        let (d, failures) = (&c.def, c.def.failures_before_critical);
        [
            d.success_before_passing,
            d.failures_before_warning,
            failures,
        ]
    };
    let counts_alike = counts(old) == counts(&new);
    // Else what is critical is not what this check has found, and no time of its service runs.
    let mut goes_on = old.service == new.service;
    new.kind = match (&old.kind, new.kind) {
        (Kind::Ttl(beaten), Kind::Ttl(next)) => {
            let ms = |ttl: &Ttl| i64::try_from(ttl.ttl().as_millis()).unwrap_or(i64::MAX);
            let last_beat = old.expires.saturating_sub(ms(beaten));
            new.expires = last_beat.saturating_add(ms(&next));
            Kind::Ttl(beaten.clone().retimed(next.ttl()))
        }
        // Nor does a run, of another service (ruling M11-Q22).
        (Kind::Run(run), Kind::Run(next)) if run.plan == next.plan && goes_on => {
            let counter = if counts_alike { run } else { &next };
            Kind::Run(Run {
                counter: counter.counter.clone(),
                ..run.clone()
            })
        }
        (_, kind) => {
            goes_on = false;
            match kind {
                Kind::Ttl(ttl) => Kind::Ttl(Ttl::new(ttl.ttl(), state, now.monotonic)),
                Kind::Run(run) => Kind::Run(Run { state, ..run }),
                Kind::Alias(..) => Kind::Alias(state, true),
                Kind::Maintenance => Kind::Maintenance,
            }
        }
    };
    new.critical = if goes_on {
        old.critical
    } else {
        Critical::default()
    };
    new
}

#[cfg(test)]
mod tests;
