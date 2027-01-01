use proptest::prelude::*;
use serde_json::json;
use unsu_checks::{State, Status};

use super::super::tests::{ALL, at, check, own, service};
use super::*;
use crate::{Definition, Ended, Saved, Target};

fn files(defs: Vec<Definition>) -> Vec<InFile> {
    let of = |def| InFile {
        file: "a".to_owned(),
        def,
    };
    defs.into_iter().map(of).collect()
}

/// An agent that was started with `defs` at `at(0)`.
fn started(defs: Vec<Definition>) -> Local {
    started_from(Saved::default(), defs)
}

fn started_from(saved: Saved, defs: Vec<Definition>) -> Local {
    let mut l = Local::restore(saved);
    files::register(&mut l, files(defs), ALL, at(0), true).unwrap();
    l.settle();
    l
}

fn reload(l: &mut Local, secs: i64, defs: Vec<Definition>) -> Change {
    l.replace_files(files(defs), ALL, at(secs)).unwrap().0
}

fn api(l: &mut Local, def: Definition) {
    l.register(def, false, Source::Api, ALL, at(0)).unwrap();
}

fn says(l: &mut Local, id: &str, status: Status, output: &str, secs: i64) {
    let state = State {
        status,
        output: output.to_owned(),
    };
    let c = l.check(id).unwrap();
    if let Kind::Run(run) = &c.kind {
        let (key, generation) = (id.to_owned(), run.generation);
        let ended = Ended {
            key,
            generation,
            state,
        };
        l.apply(vec![ended], at(secs));
    } else {
        l.set_status(id, status, output, at(secs)).unwrap();
    }
}

fn shown(l: &Local, id: &str) -> (Status, String) {
    let c = l.check(id).unwrap();
    (c.status(), c.output().to_owned())
}

fn generation(l: &Local, id: &str) -> u64 {
    match &l.check(id).unwrap().kind {
        Kind::Run(run) => run.generation,
        _ => panic!("nothing runs {id}"),
    }
}

fn noted(def: Definition, notes: &str) -> Definition {
    let Definition::Check(mut def) = def else {
        panic!("a service");
    };
    def.check.notes = notes.to_owned();
    Definition::Check(def)
}

/// A TTL check of its own.
fn beaten(id: &str, secs: i64) -> Definition {
    own(id, "", json!({"TTL": format!("{secs}s")}))
}

fn http(id: &str, service: &str, url: &str, interval: &str) -> Definition {
    own(id, service, json!({"HTTP": url, "Interval": interval}))
}

/// All but the states of the checks.
fn rest(l: &Local) -> Vec<String> {
    let services = l.services().map(|(key, s)| {
        let shown = serde_json::to_string(&s.service).unwrap();
        let more = (s.token.expose(), s.source, l.content_hash(key));
        format!("{key} {shown} {more:?}")
    });
    let checks = l.checks().map(|(key, c)| {
        let texts = (&c.id, &c.name, &c.notes, &c.service, c.token.expose());
        let more = (c.source, c.alone, c.shown(), c.ttl());
        format!("{key} {texts:?} {more:?} {:?}", c.def)
    });
    services.chain(checks).collect()
}

/// What is counted besides the entries is as if each had been put there anew.
fn is_sound(l: &Local) {
    let (mut all, mut change) = (Local::default(), Change::default());
    for (key, s) in l.services() {
        all.put_service(&mut change, key.clone(), Some(s.clone()));
    }
    for (key, c) in l.checks() {
        let new = Some(c.clone());
        all.put_check(&mut change, &mut Copies::default(), key.clone(), new);
    }
    assert_eq!((l.size, l.runs), (all.size, all.runs));
    assert_eq!((&l.ends, &l.aliases), (&all.ends, &all.aliases));
}

// req: ARC-6, AE-002 (ruling M13-Q2)
#[test]
fn the_same_file_touches_nothing() {
    let defs = || {
        let mut web = service("web", "web", &["c"]);
        web.enable_tag_override = true;
        let script = json!({"ScriptArgs": ["a"], "Interval": "4s"});
        vec![
            web.into(),
            http("h", "", "http://h", "4s"),
            own("s", "web", script),
            own("alias", "", json!({"AliasService": "web"})),
            beaten("t", 15),
            check("own", "web"),
        ]
    };
    let mut l = started(defs());
    api(&mut l, service("other", "other", &["o"]).into());
    l.maintenance(Target::Node, Some("why"), true).unwrap();
    says(&mut l, "h", Status::Passing, "ok", 1);
    says(&mut l, "t", Status::Warning, "so", 2);
    let (before, generation) = (l.clone(), generation(&l, "h"));
    let change = reload(&mut l, 5, defs());
    assert!(change.is_empty() && !change.urgent);
    let same = |a: &Local, b: &Local| {
        let mut services = a.services.iter().zip(&b.services);
        let mut checks = a.checks.iter().zip(&b.checks);
        services.all(|((_, a), (_, b))| Arc::ptr_eq(a, b))
            && checks.all(|((_, a), (_, b))| Arc::ptr_eq(a, b))
    };
    assert!(same(&before, &l));
    // Its runner goes on, and the numbers of others stay apart.
    assert_eq!(super::tests::generation(&l, "h"), generation);
    assert!(l.generation > before.generation);
    is_sound(&l);

    // The tags of the catalog are no difference.
    let key = "web".to_owned();
    let mut web = l.service("web").unwrap().clone();
    web.service.tags = Some(vec!["theirs".to_owned()]);
    l.put_service(&mut Change::default(), key, Some(web));
    assert!(reload(&mut l, 6, defs()).is_empty());
    is_sound(&l);
}

// req: ARC-6, CHK-001 (ruling M13-Q2)
#[test]
fn a_reload_is_no_beat() {
    // With the same file, with others notes each time, and with a longer TTL.
    for (first, notes, ttl, ends) in [(15, "", 15, 16), (15, "x", 15, 16), (15, "", 40, 41)] {
        let mut l = started(vec![beaten("t", first)]);
        says(&mut l, "t", Status::Passing, "ok", 1);
        for secs in (3..ends).step_by(3) {
            let notes = if notes.is_empty() {
                String::new()
            } else {
                format!("{notes}{secs}")
            };
            reload(&mut l, secs, vec![noted(beaten("t", ttl), &notes)]);
            assert!(l.expire(at(secs)).is_empty());
        }
        let text = "TTL expired (last output before timeout follows): ok";
        let c = l.check("t").unwrap();
        assert_eq!(c.expires, at(ends).wall);
        assert!(l.expire(at(ends - 1)).is_empty());
        l.expire(at(ends));
        assert_eq!(shown(&l, "t"), (Status::Critical, text.to_owned()));
        // That stays, and no reload brings its time back.
        reload(&mut l, ends, vec![noted(beaten("t", 100), "y")]);
        assert_eq!(shown(&l, "t"), (Status::Critical, text.to_owned()));
        assert_eq!(l.next_expiry(), None);
    }
    // A shorter one can be over at once.
    let mut l = started(vec![beaten("t", 15)]);
    says(&mut l, "t", Status::Passing, "ok", 1);
    reload(&mut l, 9, vec![beaten("t", 5)]);
    assert_eq!(l.next_expiry(), Some(at(6).monotonic));
    l.expire(at(9));
    assert_eq!(shown(&l, "t").0, Status::Critical);
    // Without a beat it counts from the start.
    let mut l = started(vec![beaten("t", 15)]);
    reload(&mut l, 9, vec![beaten("t", 20)]);
    assert_eq!(l.next_expiry(), Some(at(20).monotonic));
}

// req: ARC-6, CHK-001 (agent-operations.md §13, ruling M13-Q2)
#[test]
#[expect(clippy::too_many_lines, reason = "one row per recorded reload")]
fn the_recorded_reloads() {
    let web = |port, tags: &[&str]| {
        let mut web = service("web", "web", &["c"]);
        web.port = port;
        web.tags = Some(tags.iter().map(|t| (*t).to_owned()).collect());
        Definition::from(web)
    };
    let all = |more: Vec<Definition>| {
        let mut all = vec![web(1, &["a"]), service("db", "db", &[]).into()];
        all.extend(more);
        all
    };
    let url = || http("h", "web", "http://h", "4s");
    let mut first = started(all(vec![url(), beaten("t", 15)]));
    first.maintenance(Target::Node, Some("n"), true).unwrap();
    let of = Target::Service("web");
    first.maintenance(of, Some("s"), true).unwrap();
    for id in ["h", "t", "c"] {
        says(&mut first, id, Status::Passing, id, 1);
    }
    let passing = |id: &str| (Status::Passing, id.to_owned());
    // What is in the change of a reload, and whether the catalog has it at once.
    let cases: [(&str, Vec<Definition>, &[&str], bool); 8] = [
        ("the same file", vec![url(), beaten("t", 15)], &[], false),
        (
            "other notes",
            vec![url(), noted(beaten("t", 15), "x")],
            &["t"],
            true,
        ),
        // ruling M13-Q2: in Consul the catalog keeps the old interval.
        (
            "another interval",
            vec![http("h", "web", "http://h", "5s"), beaten("t", 15)],
            &["h"],
            true,
        ),
        (
            "another URL",
            vec![http("h", "web", "http://i", "4s"), beaten("t", 15)],
            &["h"],
            false,
        ),
        (
            "a TTL check that becomes an HTTP check",
            vec![url(), http("t", "", "http://t", "4s")],
            &["t"],
            true,
        ),
        (
            "and back",
            vec![own("h", "web", json!({"TTL": "9s"})), beaten("t", 15)],
            &["h"],
            true,
        ),
        (
            "in another service",
            vec![http("h", "db", "http://h", "4s"), beaten("t", 15)],
            &["h"],
            true,
        ),
        (
            "`status` for one that is there",
            vec![
                url(),
                own("t", "", json!({"TTL": "15s", "Status": "critical"})),
            ],
            &["t"],
            false,
        ),
    ];
    for (what, defs, changed, urgent) in cases {
        let mut l = first.clone();
        let change = reload(&mut l, 5, all(defs));
        let keys: Vec<_> = change.checks.keys().map(String::as_str).collect();
        assert_eq!(keys, changed, "{what}");
        assert!(change.services.is_empty(), "{what}");
        assert_eq!(change.urgent, urgent, "{what}");
        for id in ["h", "t", "c"] {
            assert_eq!(shown(&l, id), passing(id), "{what}");
        }
        // Another plan is another runner, which waits for a random part of its interval.
        if ["another interval", "another URL", "in another service"].contains(&what) {
            assert!(generation(&l, "h") > first.generation, "{what}");
        }
        let notes = |id: &str| l.check(id).unwrap().notes.clone();
        let why = ["_node_maintenance", "_service_maintenance:web"].map(notes);
        assert_eq!(why, ["n", "s"], "{what}");
        is_sound(&l);
    }

    // Another port and other tags: one registration with the checks.
    let mut l = first.clone();
    let mut defs = all(vec![url(), beaten("t", 15)]);
    defs[0] = web(2, &["b"]);
    let change = reload(&mut l, 5, defs);
    assert!(change.urgent && change.checks.is_empty());
    assert_eq!(l.service("web").unwrap().service.port, 2);
    assert_eq!(shown(&l, "c"), passing("c"));
    is_sound(&l);

    // A check that was away is a new one: Consul brings back the status of one of the node.
    let mut l = first.clone();
    let change = reload(&mut l, 5, all(vec![]));
    assert!(change.checks["h"].is_none() && change.checks["t"].is_none());
    reload(&mut l, 6, all(vec![url(), beaten("t", 15)]));
    for id in ["h", "t"] {
        assert_eq!(shown(&l, id), (Status::Critical, String::new()));
    }
    is_sound(&l);
}

// req: ARC-6, AE-002 (agent-operations.md §13.1, ruling M13-Q2)
#[test]
fn one_id_in_a_file_and_over_the_api() {
    let filed = || {
        let mut web = service("web", "web", &["c"]);
        web.port = 2;
        vec![Definition::from(web)]
    };
    let port = |l: &Local| l.service("web").unwrap().service.port;
    // Over the API and then in a file, which wins. So nothing is left when it goes.
    let mut l = started(vec![]);
    api(&mut l, service("web", "web", &["c", "gone"]).into());
    says(&mut l, "c", Status::Passing, "ok", 1);
    let (change, warnings) = l.replace_files(files(filed()), ALL, at(2)).unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let is_filed = change.services["web"].as_ref().unwrap().source == Source::File;
    assert!(is_filed && change.checks["gone"].is_none());
    assert_eq!((port(&l), shown(&l, "c").0), (2, Status::Passing));
    let change = reload(&mut l, 3, vec![]);
    assert!(change.services["web"].is_none() && change.checks["c"].is_none());

    // In a file and then over the API: what came last holds until the next reload.
    let mut l = started(filed());
    api(&mut l, service("web", "web", &[]).into());
    assert_eq!((port(&l), l.check("c").is_some()), (0, true));
    reload(&mut l, 2, filed());
    assert_eq!(port(&l), 2);

    // In a file and deregistered: it comes back as a new one.
    says(&mut l, "c", Status::Passing, "ok", 3);
    l.deregister("web").unwrap();
    reload(&mut l, 4, filed());
    assert_eq!((port(&l), shown(&l, "c").0), (2, Status::Critical));
}

// req: ARC-6, AE-001 (agent.md §3)
#[test]
fn tags_of_the_catalog_stay() {
    let web = |tag: &str, by_catalog| {
        let mut web = service("web", "web", &[]);
        web.tags = Some(vec![tag.to_owned()]);
        web.enable_tag_override = by_catalog;
        vec![Definition::from(web)]
    };
    for (by_catalog, tag) in [(true, "a"), (false, "b")] {
        let mut l = started(web("a", by_catalog));
        let change = reload(&mut l, 1, web("b", by_catalog));
        assert_eq!(change.services.is_empty(), by_catalog);
        let tags = &l.service("web").unwrap().service.tags;
        assert_eq!(tags.as_deref(), Some(&[tag.to_owned()][..]));
    }
}

// req: CHK-001 (checks.md §9, §10; ruling M13-Q2)
#[test]
fn counts_and_times_go_on() {
    let def = |notes: &str, url: &str, failures: i64| {
        let after = "1m";
        let check = json!({
            "HTTP": url, "Interval": "4s", "FailuresBeforeCritical": failures,
            "DeregisterCriticalServiceAfter": after
        });
        let all = vec![service("web", "web", &[]).into()];
        let more = noted(own("h", "web", check), notes);
        all.into_iter().chain([more]).collect::<Vec<_>>()
    };
    let bad = |l: &mut Local, secs| says(l, "h", Status::Critical, "bad", secs);
    let status = |l: &Local| shown(l, "h").0;
    let mut first = started(def("", "u", 3));
    says(&mut first, "h", Status::Passing, "ok", 1);
    bad(&mut first, 2);
    for (new, after) in [
        (def("x", "u", 3), Status::Passing),
        // Counted anew, and then the first result counts (checks.md §9).
        (def("", "u", 4), Status::Critical),
        (def("", "v", 3), Status::Critical),
    ] {
        let mut l = first.clone();
        reload(&mut l, 4, new);
        assert_eq!(status(&l), Status::Passing);
        bad(&mut l, 5);
        assert_eq!(status(&l), after);
    }
    bad(&mut first, 3);
    bad(&mut first, 4);
    // The time of a service goes on, unless the check is another one now, which has found nothing yet.
    bad(&mut first, 5);
    let due = |l: &Local| l.overdue(at(65)).count();
    assert_eq!(due(&first), 1);
    for (new, count) in [(def("x", "u", 3), 1), (def("", "v", 3), 0)] {
        let mut l = first.clone();
        reload(&mut l, 6, new);
        assert_eq!((status(&l), due(&l)), (Status::Critical, count));
    }
}

// req: ARC-6, AE-002 (agent-operations.md §7.2, rulings M13-Q1, Q1a)
#[test]
fn a_faulty_reload_changes_nothing() {
    let script = || own("k", "", json!({"ScriptArgs": ["a"], "Interval": "4s"}));
    let refused: [(&str, Vec<Definition>); 6] = [
        ("Missing service name", vec![service("x", "", &[]).into()]),
        ("TTL must be > 0", vec![own("k", "", json!({}))]),
        (
            "ServiceID \"nosvc\" does not exist",
            vec![check("k", "nosvc")],
        ),
        ("Scripts are disabled", vec![script()]),
        (
            "that of the servers",
            vec![service("consul", "consul", &[]).into()],
        ),
        ("Invalid Service Meta", {
            let mut web = service("web", "web", &[]);
            let pair = ("a b".to_owned(), String::new());
            web.meta = Some([pair].into_iter().collect());
            vec![web.into()]
        }),
    ];
    let mut l = started(vec![
        service("web", "web", &["c"]).into(),
        http("h", "web", "http://h", "4s"),
    ]);
    says(&mut l, "h", Status::Passing, "ok", 1);
    let before = l.clone();
    for (why, mut defs) in refused {
        // What is before it in the files is not done either.
        defs.insert(0, service("new", "new", &["n"]).into());
        let e = l.replace_files(files(defs), Scripts::default(), at(5));
        let Err(e) = e else { panic!("{why}") };
        assert!(e.to_string().contains(why), "{e}");
        assert!(e.to_string().starts_with("a: "), "{e}");
        assert_eq!(rest(&l), rest(&before));
        assert_eq!(l.generation, before.generation);
        assert!(
            l.checks
                .iter()
                .zip(&before.checks)
                .all(|(a, b)| Arc::ptr_eq(a.1, b.1))
        );
    }
    // Two with one ID are taken as at the start.
    let defs = vec![check("k", ""), noted(check("K", ""), "last")];
    let (_, warnings) = l.replace_files(files(defs), ALL, at(6)).unwrap();
    assert!(warnings[0].contains("has the same ID"), "{warnings:?}");
    assert_eq!(l.check("k").unwrap().notes, "last");
}

/// The definitions of a file or of requests, from a few IDs so that they meet.
fn defs() -> impl Strategy<Value = Vec<Definition>> {
    let id = || prop::sample::select(vec!["a", "b", "c", "A"]);
    let svc = (
        id(),
        0..3_i64,
        any::<bool>(),
        prop::collection::vec(id(), 0..3),
    )
        .prop_map(|(id, port, r#override, checks)| {
            let mut s = service(id, &format!("name-{port}"), &checks);
            s.port = port;
            s.enable_tag_override = r#override;
            // The catalog has the say on those with an override: a reload leaves that to the next sync.
            let tag = if r#override { 1 } else { port };
            s.tags = Some(vec!["t".repeat(usize::try_from(tag).unwrap())]);
            Definition::from(s)
        });
    let chk = (id(), prop::sample::select(vec!["", "a", "b"]), 0..5_u8).prop_map(
        |(id, service, kind)| match kind {
            0 => own(id, service, json!({"TTL": "15s"})),
            1 => own(id, service, json!({"TTL": "20s", "Notes": "n"})),
            2 => http(id, service, "http://u", "4s"),
            3 => own(id, service, json!({"AliasService": "b"})),
            _ => own(id, service, json!({"ScriptArgs": ["x"], "Interval": "9s"})),
        },
    );
    prop::collection::vec(prop_oneof![svc, chk], 0..7)
}

proptest! {
    // req: ARC-6, AE-002 (rulings M13-Q1, Q1a, Q2)
    #[test]
    fn reload_is_start(first in defs(), over_api in defs(), new in defs()) {
        // A check of a service that is not there stops a start.
        let mut l = Local::default();
        for def in first {
            let _ = files::register(&mut l, files(vec![def]), ALL, at(0), true);
        }
        for def in over_api {
            let _ = l.register(def, false, Source::Api, ALL, at(0));
        }
        let ids: Vec<_> = l.checks().filter(|(_, c)| c.ttl().is_some()).map(|(id, _)| id.clone()).collect();
        for id in &ids {
            l.set_status(id, Status::Passing, id, at(1)).unwrap();
        }
        let saved = Saved {
            services: l.services().filter(|(_, s)| s.source == Source::Api).map(|(_, s)| s.clone()).collect(),
            checks: l.checks().filter(|(_, c)| c.source == Source::Api).map(|(_, c)| c.clone()).collect(),
            ..Saved::default()
        };
        let mut restarted = Local::restore(saved);
        let started = files::register(&mut restarted, files(new.clone()), ALL, at(5), true);
        let before = l.clone();
        match (started, l.replace_files(files(new.clone()), ALL, at(5))) {
            (Ok((_, warnings)), Ok((change, same))) => {
                restarted.settle();
                prop_assert_eq!(warnings, same);
                prop_assert_eq!(rest(&l), rest(&restarted));
                is_sound(&l);
                // The change is all that differs, and the same once more is nothing.
                for (key, c) in l.checks() {
                    let old = before.checks.get(key).is_some_and(|old| std::ptr::eq(Arc::as_ptr(old), c));
                    prop_assert_eq!(old, !change.checks.contains_key(key));
                }
                let (again, _) = l.replace_files(files(new), ALL, at(6)).unwrap();
                prop_assert!(again.is_empty());
            }
            (Err(a), Err(b)) => {
                prop_assert_eq!(a, b);
                prop_assert_eq!(rest(&l), rest(&before));
            }
            (a, b) => prop_assert!(false, "{} {}", a.is_ok(), b.is_ok()),
        }
    }
}
