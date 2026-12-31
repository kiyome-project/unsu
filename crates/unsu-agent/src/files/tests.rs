use serde_json::json;
use unsu_checks::Status;

use super::*;
use crate::Target;
use crate::local::tests::{at, check, def_of, own, put, service};
use crate::{Saved, Service};

fn file(name: &str, def: impl Into<Definition>) -> InFile {
    InFile {
        file: name.to_owned(),
        def: def.into(),
    }
}

fn ids(local: &Local) -> String {
    let services = local.services().map(|(_, s)| &*s.service.id);
    let checks = local.checks().map(|(_, c)| &*c.id);
    services.chain(checks).collect::<Vec<_>>().join(" ")
}

/// What a restart after `at(5)` finds of `local`.
fn restarted(local: &Local) -> Local {
    let api = |source| source == Source::Api;
    let services = local.services().map(|(_, s)| Service::clone(s));
    let checks = local.checks().map(|(_, c)| c.clone());
    Local::restore(Saved {
        services: services.filter(|s| api(s.source)).collect(),
        checks: checks.filter(|c| api(c.source)).collect(),
        ..Saved::default()
    })
}

// req: AE-002 (ruling M9-Q12, agent.md §6)
#[test]
fn of_two_with_the_same_id_the_last_counts() {
    let mut local = Local::default();
    let mut second = service("WEB", "b", &["k", "b-c"]);
    second.port = 2;
    let defs = vec![
        // For a service of a later file.
        file("a", check("own", "web")),
        file("a", check("k", "")),
        file("a", service("web", "a", &["a-c"])),
        file("b", second),
        file("b", check("K", "")),
    ];
    let (change, warnings) = register(&mut local, defs, Scripts::default(), at(0), true).unwrap();
    assert_eq!(
        warnings,
        [
            "a: service \"web\" does not count: b: service \"WEB\" has the same ID",
            "a: check \"k\" does not count: b: check \"K\" has the same ID",
            "b: check \"K\" counts, and the check \"k\" of the service \"WEB\" does not",
        ]
    );
    assert_eq!(ids(&local), "WEB b-c K own");
    assert_eq!(local.service("web").unwrap().service.port, 2);
    // A check of its own counts before that of a service.
    assert!(local.check("k").unwrap().service.is_none());
    assert_eq!((change.services.len(), change.checks.len()), (1, 3));
}

// req: AE-002 (ruling M9-Q12)
#[test]
fn a_file_counts_before_what_the_api_registered() {
    let mut local = Local::default();
    put(&mut local, service("web", "stored", &["c", "gone"])).unwrap();
    put(&mut local, check("alone", "web")).unwrap();
    put(&mut local, check("node", "")).unwrap();
    put(&mut local, service("", "other", &["o"])).unwrap();
    local
        .maintenance(Target::Service("web"), None, true)
        .unwrap();
    for id in ["c", "node"] {
        local.set_status(id, Status::Passing, "ok", at(1)).unwrap();
    }
    let mut local = restarted(&local);
    let defs = vec![
        file("a", service("web", "filed", &["c"])),
        file("a", check("node", "")),
    ];
    let (change, warnings) = register(&mut local, defs, Scripts::default(), at(5), true).unwrap();
    assert_eq!(
        warnings,
        [
            "a: service \"web\" counts, and the one with this ID that was registered over the API is \
             dropped",
            "a: check \"node\" counts, and the check \"node\" that was registered over the API is \
             dropped",
        ]
    );
    assert_eq!(
        ids(&local),
        "other web _service_maintenance:web alone c node o"
    );
    let web = local.service("web").unwrap();
    assert_eq!((&*web.service.service, web.source), ("filed", Source::File));
    // Both go on (ruling M11-Q6).
    let status = |id: &str| local.check(id).unwrap().status();
    assert_eq!(
        (status("c"), status("node")),
        (Status::Passing, Status::Passing)
    );
    assert!(change.checks["gone"].is_none());
}

// req: AE-002 (ruling M9-Q21)
#[test]
fn a_check_id_of_two_services_is_said() {
    let defs = vec![
        file("a", service("", "a", &["x", "y"])),
        file("b", service("", "b", &["X", "", "", "z", "Z"])),
    ];
    let mut local = Local::default();
    let (_, warnings) =
        register(&mut local, defs.clone(), Scripts::default(), at(0), true).unwrap();
    let texts = [
        "b: service \"b\" has two checks with the ID \"Z\", of which the last one counts",
        "b: service \"b\" counts, and the check \"x\" of the service \"a\" does not",
    ];
    assert_eq!(warnings, texts);
    assert_eq!(ids(&local), "a b service:b:2 service:b:3 X y Z");
    assert_eq!(check_files(defs, Scripts::default()).unwrap(), texts);
}

// req: AE-002, CHK-001 (ruling M9-Q21)
#[test]
fn what_has_no_effect_is_said_without_an_agent() {
    let mut web = service("", "web", &["a", "b"]);
    web.checks.as_mut().unwrap()[1].deregister_critical_service_after = 1;
    let mut alone = check("c", "");
    if let Definition::Check(own) = &mut alone {
        own.check.deregister_critical_service_after = 1;
    }
    let warnings = check_files(
        vec![file("a", web), file("b", alone), file("b", check("d", ""))],
        Scripts::default(),
    );
    let text = "DeregisterCriticalServiceAfter has no effect in unsu yet: the service stays";
    let of = |what: &str| format!("{what}: {text}");
    assert_eq!(
        warnings.unwrap(),
        [of("a: service \"web\""), of("b: check \"c\"")]
    );
}

// req: AE-002, CHK-001
#[test]
fn a_definition_that_is_refused_names_its_file() {
    let script = || own("k", "", json!({"ScriptArgs": ["a"], "Interval": "1s"}));
    let refused = |def| {
        check_files(vec![file("a", def)], Scripts::default())
            .unwrap_err()
            .to_string()
    };
    // checks.md §6.4, §7
    let why = "Scripts are disabled on this agent; to enable, configure 'enable_script_checks' or \
               'enable_local_script_checks' to true";
    assert_eq!(refused(script()), format!("a: check \"k\": {why}"));
    // Wherever it is: also for a service that these files do not have, and in one.
    let args = json!({"ScriptArgs": ["a"], "Interval": "1s"});
    let elsewhere = || own("k", "api", args.clone());
    assert_eq!(refused(elsewhere()), format!("a: check \"k\": {why}"));
    let mut web = service("", "web", &["c"]);
    web.checks.as_mut().unwrap().push(def_of(args.clone()));
    assert_eq!(refused(web.into()), format!("a: service \"web\": {why}"));
    let scripts = Scripts {
        local: true,
        ..Scripts::default()
    };
    assert!(check_files(vec![file("a", script())], scripts).is_ok());
    let warnings = check_files(vec![file("a", elsewhere())], scripts).unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("ServiceID \"api\" does not exist"));
    let os = own("o", "", json!({"OSService": "x", "Interval": "1s"}));
    assert_eq!(refused(os), "a: check \"o\": not implemented");
    let mut web = service("", "web", &[]);
    web.check = def_of(json!({"HTTP": "http://x"}));
    let text = "a: service \"web\": Invalid check: Interval must be > 0";
    assert!(refused(web.into()).starts_with(text));
    assert_eq!(
        refused(service("", "", &[]).into()),
        "a: service \"\": Missing service name"
    );
}

// req: AE-002
#[test]
fn a_check_for_a_service_that_is_not_in_the_files() {
    let defs = || vec![file("a", check("k", "web")), file("a", check("l", ""))];
    let why = "a: check \"k\": ServiceID \"web\" does not exist";
    let refused = register(
        &mut Local::default(),
        defs(),
        Scripts::default(),
        at(0),
        true,
    )
    .err();
    assert_eq!(refused, Some(Refusal::Invalid(why.to_owned())));
    let warnings = check_files(defs(), Scripts::default()).unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].starts_with(why), "{warnings:?}");
    let mut local = Local::default();
    put(&mut local, service("", "web", &[])).unwrap();
    let mut local = restarted(&local);
    let done = register(&mut local, defs(), Scripts::default(), at(0), true).unwrap();
    assert_eq!((done.1.len(), &*ids(&local)), (0, "web k l"));
}
