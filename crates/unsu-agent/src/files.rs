//! The services and checks of the config files (AE-002, `agent.md` §6, ruling M9-Q12).

use std::collections::HashSet;
use std::time::Duration;

use indexmap::IndexMap;
use unsu_config::{Definition, InFile};
use unsu_state::fold;

use crate::local::{NEVER_DROPPED, never_dropped};
use crate::{Change, Local, Now, Refusal, Scripts, Source};

/// Checks `defs` as the start of an agent with these `scripts` does, and gives its warnings. A check may
/// be for a service that only a running agent knows, which is a warning here.
///
/// # Errors
/// An agent would not start with them.
pub fn check_files(defs: Vec<InFile>, scripts: Scripts) -> Result<Vec<String>, Refusal> {
    let now = Now {
        monotonic: Duration::ZERO,
        wall: 0,
    };
    let without = defs.iter().filter(|new| never_dropped(&new.def) > 0);
    let without: Vec<_> = without
        .map(|new| format!("{new}: {NEVER_DROPPED}"))
        .collect();
    // It logs the same.
    let quiet = tracing::subscriber::NoSubscriber::default();
    let done = tracing::subscriber::with_default(quiet, || {
        register(&mut Local::default(), defs, scripts, now, false)
    });
    let (_, mut warnings) = done?;
    warnings.extend(without);
    Ok(warnings)
}

/// Registers `defs` in `local`, which has what was stored, and gives the warnings. Of two with the same
/// ID the last one counts. `stored` tells that `local` has all there is.
pub(crate) fn register(
    local: &mut Local,
    defs: Vec<InFile>,
    scripts: Scripts,
    now: Now,
    stored: bool,
) -> Result<(Change, Vec<String>), Refusal> {
    let (mut change, mut warnings) = (Change::default(), Vec::new());
    let mut last = IndexMap::new();
    for new in defs {
        if let Definition::Service(s) = &new.def {
            let mut ids = HashSet::new();
            let named = s.checks.iter().flatten().map(|c| &c.check_id);
            for id in named.filter(|id| !id.is_empty() && !ids.insert(fold(id))) {
                // unsu text
                let text = "of which the last one counts";
                warnings.push(format!("{new} has two checks with the ID {id:?}, {text}"));
            }
        }
        let key = (matches!(new.def, Definition::Check(_)), fold(new.def.id()));
        if let Some(old) = last.shift_remove(&key) {
            // unsu text
            warnings.push(format!("{old} does not count: {new} has the same ID"));
        }
        last.insert(key, new);
    }
    // The services first: a check can be for one of a later file, and counts before one of a service.
    last.sort_by(|a, _, b, _| a.0.cmp(&b.0));
    for ((_, key), new) in last {
        let (name, before) = (new.to_string(), local.clone());
        let mut def = new.def;
        let mut more = local.register(def.clone(), false, Source::File, scripts, now);
        if let (false, Err(Refusal::Unknown(why)), Definition::Check(check)) =
            (stored, &more, &mut def)
        {
            // unsu text
            warnings.push(format!(
                "{name}: {why} in these files: the agent only starts if it was registered over its API"
            ));
            // An unknown service hides what is refused after it, which stops the start all the same.
            check.service_id.clear();
            more = local.register(def, false, Source::File, scripts, now);
        }
        let more = more.map_err(|why| Refusal::Invalid(format!("{name}: {why}")))?;
        let api = |source| source == Source::Api;
        if more.services.contains_key(&key) && before.service(&key).is_some_and(|s| api(s.source)) {
            // unsu text
            warnings.push(format!(
                "{name} counts, and the one with this ID that was registered over the API is dropped"
            ));
        } else {
            for (id, _) in more.checks.iter().filter(|(_, new)| new.is_some()) {
                let Some(old) = before.check(id) else {
                    continue;
                };
                let of = old.service.as_ref().and_then(|id| before.service(id));
                let of = of.map_or("", |s| &s.service.id);
                // unsu texts
                let why = if api(old.source) {
                    "that was registered over the API is dropped".to_owned()
                } else {
                    format!("of the service {of:?} does not")
                };
                warnings.push(format!("{name} counts, and the check {:?} {why}", old.id));
            }
        }
        change.merge(more);
    }
    Ok((change, warnings))
}

#[cfg(test)]
mod tests;
