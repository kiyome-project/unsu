use serde_json::{Value, json};
use unsu_structs::{ServiceConnect, Weights};

use super::*;

const TTL: Duration = Duration::from_secs(30);

thread_local! {
    /// How often the tags of a service were counted, which is long work with many of them.
    pub(crate) static COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How often all checks were gone through to count those of a service.
    pub(crate) static SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How often `work` counts the tags of a service.
pub(crate) fn copies(work: impl FnOnce()) -> usize {
    let before = COPIES.get();
    work();
    COPIES.get() - before
}

/// `secs` after the start; the wall clock is somewhere else.
pub(crate) fn at(secs: i64) -> Now {
    Now {
        monotonic: Duration::from_secs(secs.unsigned_abs()),
        wall: 1_798_625_000_000 + secs * 1000,
    }
}

pub(crate) fn ttl(id: &str) -> CheckType {
    CheckType {
        check_id: id.to_owned(),
        ttl: 30_000_000_000,
        ..CheckType::default()
    }
}

pub(crate) fn service(id: &str, name: &str, checks: &[&str]) -> ServiceDefinition {
    ServiceDefinition {
        id: id.to_owned(),
        name: name.to_owned(),
        checks: Some(checks.iter().map(|c| ttl(c)).collect()),
        ..ServiceDefinition::default()
    }
}

pub(crate) fn check(id: &str, service: &str) -> Definition {
    Definition::Check(Box::new(CheckDefinition {
        service_id: service.to_owned(),
        token: String::new(),
        check: CheckType {
            name: id.to_owned(),
            ..ttl(id)
        },
    }))
}

/// Registers over the API.
pub(crate) fn put(l: &mut Local, def: impl Into<Definition>) -> Result<Change, Refusal> {
    l.register(def.into(), false, Source::Api, at(0))
}

/// The text of a refusal with 400.
fn refused(l: &mut Local, def: impl Into<Definition>) -> String {
    let size = l.size;
    let Err(Refusal::Invalid(text)) = put(l, def) else {
        panic!("not refused");
    };
    assert_eq!(l.size, size);
    text
}

fn ids(l: &Local) -> (Vec<&str>, Vec<&str>) {
    let services = l.services().map(|(_, s)| &*s.service.id);
    let checks = l.checks().map(|(_, c)| &*c.id);
    (services.collect(), checks.collect())
}

fn state<'a>(l: &'a Local, check: &str) -> (Status, &'a str) {
    let c = l.check(check).unwrap();
    (c.status(), c.output())
}

/// The recorded answer to the step `name` of the scenario `agent`.
fn recorded(name: &str) -> Value {
    let all = include_str!("../../../../fixtures/api/recorded/agent.json");
    let all: Value = serde_json::from_str(all).unwrap();
    let steps = all["steps"].as_array().unwrap();
    let step = steps.iter().find(|s| s["name"] == name).unwrap();
    step["response"]["body"].clone()
}

/// The two services of the scenario.
fn scenario() -> Local {
    let mut l = Local::default();
    let web = ServiceDefinition {
        tags: Some(vec!["a".into(), "b".into()]),
        port: 8080,
        meta: Some([("v".to_owned(), "1".to_owned())].into_iter().collect()),
        check: CheckType {
            name: "web ttl".into(),
            ..ttl("web1-ttl")
        },
        ..service("web1", "web", &[])
    };
    put(&mut l, web).unwrap();
    let db = ServiceDefinition {
        address: "192.0.2.10".into(),
        port: 5432,
        weights: Some(Box::new(Weights {
            passing: 5,
            warning: 2,
        })),
        enable_tag_override: true,
        ..service("", "db", &[])
    };
    put(&mut l, db).unwrap();
    l
}

// req: API-001, AE-002
#[test]
fn services_and_checks_are_shown_as_recorded() {
    let mut l = scenario();
    let services: Vec<_> = l.services().map(|(key, _)| key.clone()).collect();
    let shown = services.iter().map(|key| {
        let s = l.shown_service(key, "unsu-ref").unwrap();
        (key.clone(), serde_json::to_value(s).unwrap())
    });
    assert_eq!(Value::Object(shown.collect()), recorded("services"));

    let shown = |l: &Local| {
        let checks = l.checks().map(|(key, _)| {
            let c = l.shown_check(key, "client-1").unwrap();
            (c.check_id.clone(), serde_json::to_value(c).unwrap())
        });
        Value::Object(checks.collect())
    };
    assert_eq!(shown(&l), recorded("checks-critical"));

    l.set_status("web1-ttl", Status::Passing, "", at(1))
        .unwrap();
    let mut node = ttl("node-ttl");
    node.name = "node ttl".into();
    node.notes = "standalone".into();
    let node = CheckDefinition {
        service_id: String::new(),
        token: String::new(),
        check: node,
    };
    l.maintenance(Target::Service("web1"), Some("planned"), true)
        .unwrap();
    put(&mut l, Definition::Check(Box::new(node))).unwrap();
    assert_eq!(shown(&l), recorded("checks"));
    l.maintenance(Target::Node, None, true).unwrap();
    assert_eq!(shown(&l), recorded("checks-in-maintenance"));
}

// req: AE-002
#[test]
fn defaults_of_a_service_and_its_checks() {
    let mut l = Local::default();
    let def = ServiceDefinition {
        weights: Some(Box::new(Weights {
            passing: 3,
            warning: 0,
        })),
        address: "2001:db8::1".into(),
        port: 7,
        tagged_addresses: Some(IndexMap::from([(
            "wan_ipv6".to_owned(),
            ServiceAddress {
                address: "2001:db8::2".into(),
                port: 8,
            },
        )])),
        check: ttl(""),
        ..service("web/1", "web", &[])
    };
    put(&mut l, def).unwrap();
    let s = l.sent_service("web/1").unwrap();
    // http-api.md §9.20
    let weights = s.weights.unwrap();
    assert_eq!((weights.passing, weights.warning), (3, 0));
    let tagged = s.tagged_addresses.unwrap();
    assert_eq!(tagged["lan_ipv6"].address, "2001:db8::1");
    assert_eq!(tagged["wan_ipv6"].port, 8);
    assert_eq!(tagged.len(), 2);
    // agent.md §5.1
    let c = l.sent_check("service:web/1", "c1").unwrap();
    assert_eq!((&*c.name, &*c.service_id), ("Service 'web' check", "web/1"));
    assert_eq!((&*c.interval, &*c.r#type), ("", "ttl"));

    let mut l = Local::default();
    put(&mut l, service("", "a", &["", ""])).unwrap();
    assert_eq!(ids(&l), (vec!["a"], vec!["service:a:1", "service:a:2"]));
    let plain = l.sent_service("a").unwrap();
    assert_eq!(plain.tagged_addresses, Some(IndexMap::new()));
    assert_eq!(plain.tags, None);
    let shown = serde_json::to_value(l.shown_service("a", "dc1").unwrap()).unwrap();
    assert!(shown.get("TaggedAddresses").is_none() && shown.get("Proxy").is_none());
    assert_eq!(shown["Tags"], json!([]));
}

// req: AE-002
#[test]
fn the_rare_fields_of_a_service_are_kept() {
    let mut l = Local::default();
    let mut def = service("", "web", &[]);
    def.kind = "api-gateway".into();
    def.socket_path = "/run/web".into();
    def.connect.get_or_insert_default().native = true;
    def.locality.get_or_insert_default().region = "r1".into();
    put(&mut l, def).unwrap();
    let sent = l.sent_service("web").unwrap();
    let shown = l.shown_service("web", "dc1").unwrap();
    assert!(sent.connect.native && shown.connect.unwrap().native);
    assert_eq!(sent.locality.as_ref().unwrap().region, "r1");
    assert_eq!(shown.locality, sent.locality);
    assert_eq!((&*sent.kind, &*shown.kind), ("api-gateway", "api-gateway"));
    assert_eq!(
        (&*sent.socket_path, &*shown.socket_path),
        ("/run/web", "/run/web")
    );
}

// req: AE-002
#[test]
fn ports_are_shown_with_a_port_and_sent_without() {
    let port = |name: &str, port, default| ServicePort {
        name: name.into(),
        port,
        default,
    };
    let mut l = Local::default();
    let def = ServiceDefinition {
        ports: Some(vec![port("a", 70, false), port("b", 80, true)]),
        ..service("", "web", &[])
    };
    put(&mut l, def).unwrap();
    // http-api.md §9.20 [w16]
    let sent = l.sent_service("web").unwrap();
    assert_eq!(sent.port, 0);
    assert_eq!(ports(&sent).unwrap().len(), 2);
    let shown = l.shown_service("web", "dc1").unwrap();
    assert_eq!((shown.port, shown.ports.unwrap().len()), (80, 2));
    let def = ServiceDefinition {
        port: 70,
        ports: Some(vec![]),
        ..service("", "web", &[])
    };
    put(&mut l, def).unwrap();
    assert_eq!(l.sent_service("web").unwrap().port, 70);
    assert_eq!(l.shown_service("web", "dc1").unwrap().ports, None);
}

// req: AE-002
#[test]
#[allow(clippy::too_many_lines, reason = "a table")]
fn what_is_refused_changes_nothing() {
    let mut l = Local::default();
    put(&mut l, service("", "web", &["c"])).unwrap();
    let web = || service("", "web", &["other"]);
    let one = "Validation failed: 1 error occurred:\n\t* ";
    let port = |name: &str, port, default| ServicePort {
        name: name.into(),
        port,
        default,
    };
    // http-api.md §3.7, §4.3.1, §9.20
    assert_eq!(
        refused(&mut l, service("x", "", &[])),
        "Missing service name"
    );
    let def = ServiceDefinition {
        meta: Some([("a.b".to_owned(), "v".to_owned())].into_iter().collect()),
        ..web()
    };
    assert_eq!(
        refused(&mut l, def),
        "Invalid Service Meta: Couldn't load metadata pair ('a.b', 'v'): Key contains invalid \
         characters"
    );
    let ports = [
        (
            vec![port("a", 80, false)],
            "One of the Ports must be marked as Default",
        ),
        (vec![port("", 80, true)], "Ports.Name cannot be empty"),
        (
            vec![port("a", 0, true)],
            "Ports.Port must be greater than zero",
        ),
        (
            vec![port("a", 1, true), port("b", 2, true)],
            "Only one port can be marked as default",
        ),
        (
            vec![port("a", 1, true), port("a", 2, false)],
            "Ports.Name \"a\" has to be unique",
        ),
    ];
    for (ports, text) in ports {
        let def = ServiceDefinition {
            ports: Some(ports),
            ..web()
        };
        assert_eq!(refused(&mut l, def), format!("{one}{text}\n\n"));
    }
    let def = ServiceDefinition {
        port: 80,
        ports: Some(vec![port("a", 80, true)]),
        ..web()
    };
    assert_eq!(
        refused(&mut l, def),
        format!("{one}Cannot set both Port and Ports\n\n")
    );
    let mut def = ServiceDefinition {
        kind: "connect-proxy".into(),
        ..web()
    };
    def.proxy.get_or_insert_default().destination_service_name = "db".into();
    let text = "Port or SocketPath must be set for a connect-proxy";
    assert_eq!(refused(&mut l, def), format!("{one}{text}\n\n"));
    let mut def = web();
    def.ai = Opaque::Bool(true);
    let text = "ai is ent only feature";
    assert_eq!(refused(&mut l, def), format!("{one}{text}\n\n"));
    // unsu text
    let mut def = web();
    let connect: &mut ServiceConnect = def.connect.get_or_insert_default();
    connect.sidecar_service = Some(Box::default());
    assert!(refused(&mut l, def).contains("SidecarService"));
    assert!(refused(&mut l, service("Consul", "web", &[])).contains("consul"));
    assert!(refused(&mut l, check("SerfHealth", "")).contains("serfHealth"));
    // agent.md §4.2
    assert_eq!(refused(&mut l, check("", "")), "Missing check name");
    for address in ["0.0.0.0", "[::]"] {
        let address = address.to_owned();
        let def = ServiceDefinition { address, ..web() };
        assert_eq!(refused(&mut l, def), "Invalid service address");
    }
    let range = "Invalid Weights: DNS Weight must be between 0 and 65535";
    for (passing, warning, text) in [
        (0, 0, "Invalid Weights: Passing must be greater than 0"),
        (0, 1, "Invalid Weights: Passing must be greater than 0"),
        (-1, 1, "Invalid Weights: Passing must be greater than 0"),
        (1, -1, range),
        (65_536, 1, range),
        (1, 65_536, range),
    ] {
        let mut def = web();
        def.weights = Some(Box::new(Weights { passing, warning }));
        assert_eq!(refused(&mut l, def), text);
    }
    // agent.md §6
    for (address, passing, warning, taken) in [("0.0.0.0", 0, 0, true), ("", 0, 1, false)] {
        let def = ServiceDefinition {
            address: address.to_owned(),
            weights: Some(Box::new(Weights { passing, warning })),
            ..web()
        };
        let mut l = Local::default();
        let done = l.register(def.into(), false, Source::File, at(0));
        assert_eq!(done.is_ok(), taken);
    }
    let mut def = check("d", "");
    if let Definition::Check(def) = &mut def {
        def.check.status = "good".into();
    }
    assert_eq!(refused(&mut l, def), "Bad check status");
    for id in ["_Node_maintenance", "_service_Maintenance:web"] {
        assert!(refused(&mut l, check(id, "")).contains("maintenance"));
        assert!(refused(&mut l, service("", "web", &[id])).contains("maintenance"));
        let file = l.register(check(id, ""), false, Source::File, at(0));
        assert!(matches!(file, Err(Refusal::Invalid(_))));
    }
    assert_eq!(
        put(&mut l, check("d", "web/1")).err(),
        Some(Refusal::Unknown(
            "ServiceID \"web/1\" does not exist".into()
        ))
    );
    assert_eq!(ids(&l), (vec!["web"], vec!["c"]));
}

// req: CHK-001
#[test]
fn a_check_of_another_type_or_status_is_refused() {
    type Set = fn(&mut CheckType);
    let set: [(&str, Set); 13] = [
        ("Docker", |c| {
            c.docker_container_id = "x".into();
            c.script_args = Some(vec!["a".into()]);
        }),
        ("script", |c| c.script_args = Some(vec!["a".into()])),
        ("HTTP", |c| c.http = "x".into()),
        ("H2PING", |c| c.h2_ping = "x".into()),
        ("TCP", |c| c.tcp = "x".into()),
        ("UDP", |c| c.udp = "x".into()),
        ("gRPC", |c| c.grpc = "x".into()),
        ("OSService", |c| c.os_service = "x".into()),
        ("alias", |c| c.alias_node = "x".into()),
        ("alias", |c| c.alias_service = "x".into()),
        // agent.md §4.2
        (
            "Status for checks must 'passing', 'warning', 'critical'",
            |c| c.status = "well".into(),
        ),
        ("Invalid check: Interval and TTL cannot both be", |c| {
            c.interval = 1;
        }),
        ("Invalid check: MaxOutputMaxSize must be positive", |c| {
            c.output_max_size = -1;
        }),
    ];
    let mut l = Local::default();
    for (text, set) in set {
        let mut def = service("", "web", &[]);
        def.check = ttl("c");
        set(&mut def.check);
        let refusal = refused(&mut l, def);
        assert!(refusal.contains(text), "{refusal}");
    }
    for no_ttl in [0, -1] {
        let mut def = service("", "web", &["good", "bad"]);
        def.checks.as_mut().unwrap()[1].ttl = no_ttl;
        let text = "Invalid check: TTL must be > 0 for TTL checks";
        assert_eq!(refused(&mut l, def), text);
    }
    assert!(l.services().next().is_none() && l.checks().next().is_none());
}

// req: AE-002, AGT-003
#[test]
fn sent_again_a_check_that_stays_keeps_its_status() {
    let mut l = Local::default();
    put(&mut l, service("", "web", &["stays", "goes"])).unwrap();
    put(&mut l, service("", "db", &[])).unwrap();
    l.set_status("stays", Status::Passing, "fine", at(0))
        .unwrap();
    l.maintenance(Target::Service("web"), None, true).unwrap();
    put(&mut l, check("other", "")).unwrap();

    let mut def = service("", "web", &["Stays", "new"]);
    def.checks.as_mut().unwrap()[0].status = "critical".into();
    def.checks.as_mut().unwrap()[1].status = "warning".into();
    let again = || Definition::from(def.clone());
    l.register(again(), false, Source::Api, at(20)).unwrap();
    assert_eq!(state(&l, "stays"), (Status::Passing, "fine"));
    assert_eq!(state(&l, "new"), (Status::Warning, ""));
    assert!(l.check("goes").is_some());
    // Its time begins anew.
    assert!(l.expire(at(49)).checks.contains_key("goes"));
    assert_eq!(state(&l, "stays").0, Status::Passing);
    assert_eq!(l.next_expiry(), Some(at(50).monotonic));

    let change = l.register(again(), true, Source::Api, at(20)).unwrap();
    assert!(change.checks["goes"].is_none() && change.urgent);
    let left = ["_service_maintenance:web", "new", "other", "Stays"];
    assert_eq!(ids(&l).1, left);

    // For another service it is another check.
    put(&mut l, check("stays", "db")).unwrap();
    assert_eq!(state(&l, "stays"), (Status::Critical, ""));
}

// req: AE-002
#[test]
fn ids_do_not_differ_by_case() {
    let mut l = Local::default();
    put(&mut l, service("web", "web", &["c"])).unwrap();
    put(&mut l, service("WEB", "web", &[])).unwrap();
    assert_eq!(ids(&l), (vec!["WEB"], vec!["c"]));
    // A check names its service in the spelling of the catalog (server.md §5.6).
    assert_eq!(l.sent_check("C", "n").unwrap().service_id, "WEB");
    l.set_status("C", Status::Passing, "", at(0)).unwrap();
    l.deregister("Web").unwrap();
    assert_eq!(ids(&l), (vec![], vec![]));
    assert_eq!(l.size, 0);
}

// req: AE-002
#[test]
fn a_service_takes_its_checks_along() {
    let mut l = scenario();
    put(&mut l, check("on-web", "web1")).unwrap();
    put(&mut l, check("of-node", "")).unwrap();
    l.maintenance(Target::Service("web1"), None, true).unwrap();
    let change = l.deregister("web1").unwrap();
    assert!(change.services["web1"].is_none());
    let gone: Vec<_> = change.checks.keys().map(String::as_str).collect();
    assert_eq!(gone, ["_service_maintenance:web1", "on-web", "web1-ttl"]);
    assert!(change.checks.values().all(Option::is_none));
    assert_eq!(ids(&l), (vec!["db"], vec!["of-node"]));
    l.deregister_check("of-node").unwrap();
    l.deregister("db").unwrap();
    assert_eq!(l.size, 0);
}

// req: AE-002
#[test]
fn an_unknown_id_has_the_recorded_text() {
    let mut l = scenario();
    let text = |r: Result<Change, Refusal>| match r {
        Err(Refusal::Unknown(text)) => json!({ "text": text }),
        _ => panic!("not refused as unknown"),
    };
    let nope = Target::Service("nope");
    let unknown = recorded("service-maintenance-unknown");
    for on in [true, false] {
        assert_eq!(text(l.maintenance(nope, None, on)), unknown);
    }
    assert_eq!(text(l.deregister("nope")), recorded("deregister-unknown"));
    let gone = l.deregister_check("nope");
    assert_eq!(text(gone), recorded("check-deregister-unknown"));
    let beat = l.set_status("nope", Status::Passing, "", at(0));
    assert_eq!(text(beat), recorded("check-pass-unknown"));
}

// req: AE-002
#[test]
fn maintenance_goes_on_and_off_twice() {
    let mut l = Local::default();
    put(&mut l, service("Web", "web", &[])).unwrap();
    for (of, id) in [
        (Target::Node, "_node_maintenance"),
        (Target::Service("web"), "_service_maintenance:Web"),
    ] {
        assert!(l.maintenance(of, Some("first"), true).unwrap().urgent);
        // agent.md §4.4: the first reason stays.
        assert!(l.maintenance(of, Some("second"), true).unwrap().is_empty());
        let c = l.sent_check(id, "n").unwrap();
        assert_eq!((&*c.notes, &*c.status), ("first", "critical"));
        // It has no TTL.
        let text = format!("CheckID \"{id}\" does not have associated TTL");
        let beat = l.set_status(id, Status::Passing, "", at(0));
        assert_eq!(beat.err(), Some(Refusal::Failed(text)));
        assert!(l.expire(at(9999)).is_empty());
        assert!(!l.maintenance(of, None, false).unwrap().is_empty());
        assert!(l.maintenance(of, None, false).unwrap().is_empty());
        assert!(l.check(id).is_none());
    }
}

// req: CHK-001
#[test]
fn only_a_new_status_is_urgent() {
    let mut l = Local::default();
    put(&mut l, service("", "web", &["a", "b"])).unwrap();
    let mut beat = |status, output| {
        let change = l.set_status("a", status, output, at(10)).unwrap();
        // Also without anything new it has a new time to store.
        assert_eq!(change.checks.len(), 1);
        change.urgent
    };
    assert!(beat(Status::Passing, "x"));
    assert!(!beat(Status::Passing, "y"));
    assert!(!beat(Status::Passing, "y"));
    assert_eq!(l.check("a").unwrap().expires, at(40).wall);
    assert!(l.expire(at(29)).is_empty());
    // "b" was critical before.
    let change = l.expire(at(30));
    assert!(!change.urgent && change.checks.contains_key("b"));
    let change = l.expire(at(40));
    assert!(change.urgent && change.checks.contains_key("a"));
    assert_eq!(l.next_expiry(), None);
}

// req: AE-001
#[test]
fn all_of_it_has_a_limit() {
    let mut l = Local::default();
    let mut big = service("", "big", &["c"]);
    let tag = |len| Some(vec!["t".repeat(len)]);
    // The check has a copy of the tags.
    big.tags = tag(SIZE_MAX / 2 + 1);
    let text = refused(&mut l, big.clone());
    assert!(text.contains(&SIZE_MAX.to_string()), "{text}");
    // One byte below the limit, exactly at it, and one more.
    let mut exact = service("", "exact", &[]);
    exact.tags = tag(SIZE_MAX - 4_000);
    put(&mut l, exact.clone()).unwrap();
    exact.tags = tag(SIZE_MAX - 4_000 + SIZE_MAX - l.size);
    put(&mut l, exact.clone()).unwrap();
    assert_eq!(l.size, SIZE_MAX);
    exact.tags.as_mut().unwrap()[0].push('t');
    refused(&mut l, exact);
    l.deregister("exact").unwrap();
    big.tags = tag(SIZE_MAX / 2 - 3_500);
    put(&mut l, big.clone()).unwrap();
    // Once more takes no more room.
    put(&mut l, big).unwrap();
    let real = {
        let service = kiyome_codec::to_vec(&l.sent_service("big").unwrap()).unwrap();
        let check = kiyome_codec::to_vec(&l.sent_check("c", "n").unwrap()).unwrap();
        service.len() + check.len()
    };
    assert!(l.size.abs_diff(real) < 4_000, "{} {real}", l.size);
    // By hand: 700 for the keys, the ID and name of the check, those of the service, its tags.
    let mut c = Check::clone(l.check("c").unwrap());
    "note".clone_into(&mut c.notes);
    let own = "c".len() + c.name.len() + "note".len();
    // Each of the three texts of the service is one more in memory (ruling M9-Q20).
    let copies = 2 * "big".len() + (SIZE_MAX / 2 - 3_500) + 3 * 48;
    assert_eq!(l.check_size(&c), 700 + own + copies);
    // A beat counts all the same.
    let output = "o".repeat(4_000);
    l.set_status("c", Status::Passing, &output, at(0)).unwrap();
    assert_eq!(state(&l, "c"), (Status::Passing, ""));
    l.set_status("c", Status::Passing, "o", at(0)).unwrap();
    assert_eq!(state(&l, "c"), (Status::Passing, "o"));
    assert_eq!(l.sent_check("c", "n").unwrap().output, "o");
    c = Check::clone(l.check("c").unwrap());
    assert_eq!(
        l.check_size(&c),
        700 + own - "note".len() + "o".len() + copies
    );
    l.deregister("big").unwrap();
    assert_eq!(l.size, 0);
}

/// How many checks `l` has when it refuses `def`.
fn built(l: &Local, def: ServiceDefinition, replace: bool) -> usize {
    let mut next = l.clone();
    let refused = next.add_service(def, replace, Source::Api, at(0), SIZE_MAX);
    assert!(matches!(refused, Err(Refusal::Invalid(_))));
    next.checks.len()
}

fn many(count: usize) -> Vec<CheckType> {
    vec![ttl(""); count]
}

// req: AE-002 (ruling M9-Q18)
#[test]
fn a_registration_stops_at_the_limit_not_behind_it() {
    let tags = || Some(vec!["a".to_owned(); 32_000]);
    let empty = Local::default();
    // A body of 388 KB with 20 000 checks, each of which has a copy of the tags.
    let mut def = service("", "web", &[]);
    (def.tags, def.checks) = (tags(), Some(many(20_000)));
    let work = copies(|| assert!((1..100).contains(&built(&empty, def, false))));
    assert!(work < 500, "{work}");
    // One of 129 KB, whose checks would take their IDs and names from it: 2.5 GB.
    let long = service("", &"n".repeat(64_000), &vec![""; 5_000]);
    assert_eq!(built(&empty, long, false), 0);
    // The token goes to each check too.
    let mut token = service("", "web", &[]);
    (token.token, token.checks) = ("t".repeat(60_000), Some(many(20_000)));
    assert!((1..600).contains(&built(&empty, token, false)));
    // More than can fit, whatever they are.
    let mut count = service("", "web", &[]);
    count.checks = Some(many(SIZE_MAX / 700 + 1));
    assert_eq!(built(&empty, count, false), 0);

    // The tags come to checks that are there.
    let mut l = Local::default();
    let mut web = service("", "web", &[]);
    web.checks = Some(many(20_000));
    put(&mut l, web.clone()).unwrap();
    let before = ids(&l).1.len();
    let mut more = service("", "web", &[]);
    more.tags = tags();
    let work = copies(|| assert_eq!(built(&l, more.clone(), false), before));
    assert!(work < 10, "{work}");
    assert!(refused(&mut l, more.clone()).contains(&SIZE_MAX.to_string()));
    // Without these checks the same tags fit, and as many other checks in their place.
    let mut other = web.clone();
    for (i, check) in other.checks.as_mut().unwrap().iter_mut().enumerate() {
        check.check_id = format!("other-{i}");
        check.notes = "n".repeat(300);
    }
    let mut done = l.clone();
    done.register(other.into(), true, Source::Api, at(0))
        .unwrap();
    assert_eq!(done.checks.len(), 20_000);
    assert!(done.check("other-7").is_some());
    done.register(more.into(), true, Source::Api, at(0))
        .unwrap();
    assert_eq!(done.checks.len(), 0);
    // And all of them once more, with their states.
    l.set_status("service:web:7", Status::Passing, "", at(0))
        .unwrap();
    let size = l.size;
    put(&mut l, web).unwrap();
    assert_eq!(
        (l.size, state(&l, "service:web:7").0),
        (size, Status::Passing)
    );
}

// req: CHK-001 (ruling M9-Q18)
#[test]
fn what_is_not_built_yet_is_one_line_for_a_registration() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let to = file.reopen().unwrap();
    let log = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(to))
        .finish();
    let mut def = service("", "web", &["a", "b", "c"]);
    for check in def.checks.as_mut().unwrap() {
        check.deregister_critical_service_after = 1;
    }
    let mut wrong = def.clone();
    wrong.checks.as_mut().unwrap()[2].ttl = 0;
    tracing::subscriber::with_default(log, || {
        let mut l = Local::default();
        refused(&mut l, wrong);
        put(&mut l, def).unwrap();
        // The longest ID that a check may have.
        let mut own = check(&"i".repeat(4_096), "");
        if let Definition::Check(own) = &mut own {
            own.check.deregister_critical_service_after = 1;
        }
        put(&mut l, own).unwrap();
    });
    let log = std::fs::read_to_string(file.path()).unwrap();
    let lines: Vec<_> = log.lines().collect();
    assert_eq!(lines.len(), 2, "{log}");
    assert!(lines[0].ends_with("of=\"web\" checks=3"), "{log}");
    assert!(lines[1].len() < 800, "{log}");
}

// req: AE-001, AE-002 (ruling M9-Q18)
#[test]
fn the_tags_are_not_counted_for_each_check() {
    const MANY: usize = 5_000;
    let mut web = service("", "web", &[]);
    web.tags = Some(vec!["a".to_owned(); 32_000]);
    // Each takes the place of the one before, so nothing grows: one ID, and two that are one.
    for ids in [["k", "k"], ["k", "K"]] {
        let mut def = web.clone();
        let mut checks = many(MANY);
        for (i, check) in checks.iter_mut().enumerate() {
            check.check_id = ids[i % 2].to_owned();
            check.notes = i.to_string();
        }
        def.checks = Some(checks);
        let mut l = Local::default();
        for replace in [false, true] {
            let def = def.clone();
            let work = copies(|| {
                l.register(def.into(), replace, Source::Api, at(0)).unwrap();
            });
            assert!(work < 10, "{work}");
            // http-api.md §4.2: the last one counts.
            assert_eq!(l.checks.len(), 1);
            assert_eq!(l.check("k").unwrap().notes, (MANY - 1).to_string());
        }
    }

    // All else that goes through the checks of a service.
    web.tags = Some(vec!["a".to_owned(); 100]);
    web.checks = Some(many(MANY));
    let mut l = Local::default();
    put(&mut l, web.clone()).unwrap();
    let saved = |with: bool| Saved {
        services: l
            .services()
            .filter(|_| with)
            .map(|(_, s)| s.clone())
            .collect(),
        checks: l.checks().map(|(_, c)| c.clone()).collect(),
        ..Saved::default()
    };
    let work = copies(|| assert_eq!(Local::restore(saved(true)).size, l.size));
    assert!(work < 10, "{work}");
    let mut orphans = Local::restore(saved(false));
    let work = copies(|| assert_eq!(orphans.settle().checks.len(), MANY));
    assert!(work < 10, "{work}");
    web.checks = None;
    let mut next = l.clone();
    let work = copies(|| {
        next.register(web.into(), true, Source::Api, at(0)).unwrap();
    });
    assert!(work < 10 && next.checks.is_empty(), "{work}");
    for id in 1..=MANY {
        l.set_status(&format!("service:web:{id}"), Status::Passing, "", at(0))
            .unwrap();
    }
    let work = copies(|| assert_eq!(l.expire(at(60)).checks.len(), MANY));
    assert!(work < 10, "{work}");
    let work = copies(|| assert_eq!(l.deregister("web").unwrap().checks.len(), MANY));
    assert!(work < 10 && l.size == 0, "{work}");
}

// req: AE-001, AE-002 (ruling M9-Q20)
#[test]
fn a_short_body_does_not_take_hundreds_of_megabytes() {
    // 125 KB, of which 180 checks would have 5.4 million copies of a tag.
    let mut web = service("", "web", &[]);
    (web.tags, web.checks) = (Some(vec!["a".to_owned(); 30_000]), Some(many(180)));
    let mut l = Local::default();
    assert!(refused(&mut l, web.clone()).contains(&SIZE_MAX.to_string()));
    web.checks = Some(many(20));
    put(&mut l, web).unwrap();
    // What nobody notices: 1 000 services with 10 tags and 2 checks each.
    let mut l = Local::default();
    for i in 0..1_000 {
        let mut def = service("", &format!("service-{i}"), &[]);
        def.tags = Some((0..10).map(|t| format!("some-tag-{t}")).collect());
        def.checks = Some(many(2));
        put(&mut l, def).unwrap();
    }
    assert!(l.size < SIZE_MAX / 4, "{}", l.size);
}

// req: AE-001, AE-002 (ruling M9-Q21)
#[test]
fn many_short_elements_count_as_they_are_in_memory() {
    let proxy = |text: String| {
        let proxy = format!(r#"{{"DestinationServiceName": "x", {text}}}"#);
        (r#""Kind": "connect-proxy", "Port": 1, "Proxy""#, proxy)
    };
    let many = |count: usize, one: &str| vec![one; count].join(",");
    let ports = (1..=3_000).map(|i| format!(r#"{{"DestinationName": "d", "LocalBindPort": {i}}}"#));
    let ports: Vec<_> = ports.collect();
    let keys: Vec<_> = (0..30_000).map(|i| format!(r#""{i:x}": 1"#)).collect();
    for (key, value) in [
        (r#""Tags""#, format!("[{}]", many(32_000, r#""a""#))),
        proxy(format!(r#""Config": {{{}}}"#, keys.join(","))),
        proxy(format!(r#""Config": {{"a": [{}]}}"#, many(60_000, "1"))),
        proxy(format!(r#""Config": {{"a": [{}]}}"#, many(20_000, "{}"))),
        proxy(format!(r#""Upstreams": [{}]"#, ports.join(","))),
    ] {
        let mut l = Local::default();
        // When only their bytes counted, 261 of the first fitted and took 460 MB.
        let taken = (0..100).take_while(|i| {
            let body = format!(r#"{{"Name": "s{i}", {key}: {value}}}"#);
            let def: ServiceDefinition = serde_json::from_str(&body).unwrap();
            put(&mut l, def).is_ok()
        });
        let taken = taken.count();
        assert!((5..40).contains(&taken), "{taken} of {key} {value:.60}");
    }
    // By hand: two texts in a list, and a map with one entry.
    let mut web = service("", "web", &[]);
    let before = l_of(&web).size;
    web.tags = Some(vec!["a".to_owned(), "b".to_owned()]);
    web.meta = Some([("k".to_owned(), "v".to_owned())].into_iter().collect());
    let bytes = r#"["a","b"]"#.len() + r#"{"k":"v"}"#.len() - 2 * "null".len();
    assert!((l_of(&web).size - before).abs_diff(bytes + 5 * 48) < 5);
}

fn l_of(def: &ServiceDefinition) -> Local {
    let mut l = Local::default();
    put(&mut l, def.clone()).unwrap();
    l
}

// req: AE-002 (ruling M9-Q20)
#[test]
fn a_service_with_more_values_than_a_write_takes_is_refused() {
    let web = |tags| {
        let mut web = service("", "web", &["c"]);
        web.tags = Some(vec!["a".to_owned(); tags]);
        web
    };
    let fits = |tags| {
        let done = put(&mut Local::default(), web(tags));
        if let Err(why) = &done {
            assert!(why.to_string().contains("65024 values"), "{why}");
        }
        done.is_ok()
    };
    let most = (0..65_536)
        .collect::<Vec<_>>()
        .partition_point(|n| fits(*n))
        - 1;
    assert!(most > 32_000, "{most}");
    // With the largest node, the catalog takes it.
    let taken = |l: &Local| {
        let map = |n: usize| (0..n).map(|i| (i.to_string(), i.to_string())).collect();
        let request = unsu_structs::RegisterRequest {
            node: "n".to_owned(),
            node_meta: Some(map(64)),
            tagged_addresses: Some(map(6)),
            service: l.sent_service("web").map(Box::new),
            check: l.sent_check("c", "n").map(Box::new),
            ..Default::default()
        };
        let body = kiyome_codec::to_vec(&request).unwrap();
        unsu_rpc::decode_body::<unsu_structs::RegisterRequest>(&body).is_ok()
    };
    let mut l = Local::default();
    put(&mut l, web(most)).unwrap();
    assert!(taken(&l));
    // A check can come later, and be that of maintenance.
    let mut alone = web(most + 1);
    alone.checks = None;
    for source in [Source::Api, Source::File] {
        let refused = l.register(alone.clone().into(), false, source, at(0));
        assert!(matches!(refused, Err(Refusal::Invalid(_))));
    }
    // One in the store is left out, as it would be tried for ever.
    let mut stored = Service::clone(l.service("web").unwrap());
    stored.service.tags = Some(vec!["a".to_owned(); 40_000]);
    let l = Local::restore(Saved {
        services: vec![stored],
        ..Saved::default()
    });
    assert_eq!(ids(&l).0, [""; 0]);
}

// req: AE-002 (ruling M9-Q18)
#[test]
fn what_leaves_makes_room_for_what_comes() {
    let mut l = Local::default();
    let mut def = service("", "web", &["a", "b"]);
    for check in def.checks.as_mut().unwrap() {
        check.notes = "n".repeat(SIZE_MAX / 2 - 3_500);
    }
    put(&mut l, def.clone()).unwrap();
    // Neither the new tags nor the new check fit beside the old notes.
    def.tags = Some(vec!["t".repeat(SIZE_MAX / 8)]);
    for check in def.checks.as_mut().unwrap() {
        check.notes = "m".repeat(SIZE_MAX / 4);
    }
    put(&mut l, def.clone()).unwrap();
    // The size that is kept is the one that is counted anew.
    let checks: usize = l.checks().map(|(_, c)| l.check_size(c)).sum();
    assert_eq!(l.size, service_size(l.service("web").unwrap()) + checks);
}

// req: AE-002 (rulings M5-Q67 and M9-Q18)
#[test]
fn names_have_the_limits_of_the_catalog() {
    let name = |len| "n".repeat(len);
    let mut l = Local::default();
    for source in [Source::Api, Source::File] {
        for (def, what, most) in [
            (
                Definition::from(service(&name(513), "a", &[])),
                "ID of the service",
                512,
            ),
            (
                service("", &name(513), &[]).into(),
                "name of the service",
                512,
            ),
            (
                service("", "a", &[&name(4_097)]).into(),
                "ID of the check",
                4_096,
            ),
            (check(&name(4_097), ""), "ID of the check", 4_096),
        ] {
            let refused = l.register(def, false, source, at(0)).err();
            let why = format!(
                "the {what} has {} bytes, at most {most} are allowed",
                most + 1
            );
            assert_eq!(refused, Some(Refusal::Invalid(why)));
        }
        let mut def = check("c", "");
        if let Definition::Check(def) = &mut def {
            def.check.name = name(4_097);
        }
        let refused = l.register(def, false, source, at(0)).err().unwrap();
        assert!(
            refused
                .to_string()
                .starts_with("the name of the check has 4097 bytes")
        );
    }
    assert_eq!(ids(&l).0, [""; 0]);
    // The longest ones, with what a check takes from them.
    put(&mut l, service(&name(512), &name(512), &[""])).unwrap();
    assert_eq!(l.checks().count(), 1);
}

// req: AGT-003 (ruling M9-Q18)
#[test]
fn a_stored_name_that_is_too_long_is_left_out() {
    let mut l = Local::default();
    put(&mut l, service("", "a", &["a"])).unwrap();
    put(&mut l, service("", "b", &["b"])).unwrap();
    let mut services: Vec<_> = l.services().map(|(_, s)| s.clone()).collect();
    let mut checks: Vec<_> = l.checks().map(|(_, c)| c.clone()).collect();
    services[0].service.id = "a".repeat(513);
    checks[1].name = "b".repeat(4_097);
    let mut l = Local::restore(Saved {
        services,
        checks,
        ..Saved::default()
    });
    assert!(l.settle().checks.contains_key("a"));
    assert_eq!(ids(&l), (vec!["b"], vec![]));
}

// req: AE-001, AE-002
#[test]
fn maintenance_goes_on_whatever_room_there_is() {
    let mut l = Local::default();
    let mut web = service("", "web", &[]);
    web.tags = Some(vec!["t".repeat(SIZE_MAX / 2 - 10_000)]);
    put(&mut l, web).unwrap();
    let web = Target::Service("web");
    // Two bytes each, so the limit can fall into the middle of one.
    let reason = "ä".repeat(SIZE_MAX);
    for reason in [reason.clone(), format!("a{reason}")] {
        l.maintenance(web, Some(&reason), true).unwrap();
        let notes = l.sent_check("_service_maintenance:web", "n").unwrap().notes;
        assert!(!notes.is_empty() && reason.starts_with(&notes));
        assert!((SIZE_MAX - 1..=SIZE_MAX).contains(&l.size), "{}", l.size);
        // No room at all: without a reason.
        l.maintenance(Target::Node, Some("why"), true).unwrap();
        assert_eq!(l.sent_check("_node_maintenance", "n").unwrap().notes, "");
        l.maintenance(Target::Node, None, false).unwrap();
        l.maintenance(web, None, false).unwrap();
    }
}

// req: CHK-001
#[test]
fn a_long_output_is_cut() {
    let mut l = Local::default();
    put(&mut l, service("", "web", &["c"])).unwrap();
    let mut beat = |output: &str| {
        l.set_status("c", Status::Passing, output, at(0)).unwrap();
        l.check("c").unwrap().output().to_owned()
    };
    let most = "o".repeat(4096);
    assert_eq!(beat(&most), most);
    // agent.md §4.3
    let cut = format!("{most} ... (captured 4096 of 5000 bytes)");
    assert_eq!(beat(&"o".repeat(5000)), cut);
    let cut = format!("a{} ... (captured 4095 of 6001 bytes)", "ä".repeat(2047));
    assert_eq!(beat(&format!("a{}", "ä".repeat(3000))), cut);
}

// req: AGT-003
#[test]
fn a_restart_judges_a_check_by_the_time_it_ran_out() {
    let stored = |down: i64, status| {
        let state = State {
            status,
            output: "last".into(),
        };
        let last = Last {
            state,
            expires: at(30).wall,
        };
        // The monotonic clock begins anew.
        let now = Now {
            monotonic: Duration::from_secs(1),
            wall: at(down).wall,
        };
        let c = Check {
            id: "c".into(),
            name: "c".into(),
            notes: String::new(),
            service: None,
            token: Secret::new("t"),
            source: Source::Api,
            expires: last.expires,
            alone: true,
            kind: Kind::after_restart(Some(TTL), last, now),
        };
        Local::restore(Saved {
            checks: vec![c],
            ..Saved::default()
        })
    };
    // agent.md §5.2, ruling M9-Q7
    for status in [Status::Passing, Status::Warning, Status::Critical] {
        let l = stored(29, status);
        assert_eq!(state(&l, "c"), (status, "last"));
        // Its full time, whatever the wall clock says.
        assert_eq!(l.next_expiry(), Some(Duration::from_secs(31)));
        assert_eq!(state(&stored(30, status), "c"), (Status::Critical, ""));
    }
    let mut l = stored(-100_000, Status::Passing);
    assert_eq!(l.next_expiry(), Some(Duration::from_secs(31)));
    l.expire(Now {
        monotonic: Duration::from_secs(31),
        wall: 0,
    });
    assert_eq!(state(&l, "c"), (Status::Critical, "TTL expired"));
}

// req: AGT-003, AE-002
#[test]
fn checks_of_files_take_their_last_state_and_the_rest_is_dropped() {
    let last = |expires| Last {
        state: State {
            status: Status::Warning,
            output: "w".into(),
        },
        expires,
    };
    let mut old = Local::default();
    put(&mut old, service("gone", "gone", &["orphan"])).unwrap();
    let orphan = old.check("orphan").unwrap().clone();
    let last = [
        ("runs".to_owned(), last(at(30).wall)),
        ("ran-out".to_owned(), last(at(4).wall)),
        ("no-more".to_owned(), last(at(30).wall)),
        ("of-web".to_owned(), last(at(30).wall)),
    ];
    let mut l = Local::restore(Saved {
        checks: vec![orphan],
        last: last.into(),
        ..Saved::default()
    });
    for id in ["Runs", "ran-out", "new"] {
        let mut def = check(id, "");
        if let Definition::Check(def) = &mut def {
            def.check.status = "passing".into();
        }
        l.register(def, false, Source::File, at(5)).unwrap();
    }
    // agent.md §6: one of a service is as its definition has it.
    let mut def = service("", "web", &["of-web"]);
    def.checks.as_mut().unwrap()[0].status = "passing".into();
    l.register(def.into(), false, Source::File, at(5)).unwrap();
    assert_eq!(state(&l, "of-web"), (Status::Passing, ""));
    assert_eq!(state(&l, "runs"), (Status::Warning, "w"));
    assert_eq!(state(&l, "ran-out"), (Status::Critical, ""));
    assert_eq!(state(&l, "new"), (Status::Passing, ""));
    let change = l.settle();
    let gone: Vec<_> = change.checks.keys().map(String::as_str).collect();
    assert_eq!(gone, ["no-more", "orphan"]);
    assert!(change.checks.values().all(Option::is_none));
    assert_eq!(ids(&l).1, ["new", "of-web", "ran-out", "Runs"]);
    assert!(l.settle().is_empty());
}

// req: AE-001
#[test]
fn changes_add_up_to_the_last_one() {
    let mut l = Local::default();
    let mut all = Change::default();
    assert!(all.is_empty());
    all.merge(
        l.set_status("c", Status::Passing, "", at(0))
            .unwrap_or_default(),
    );
    assert!(all.is_empty() && !all.urgent);
    all.merge(put(&mut l, service("", "web", &["c"])).unwrap());
    all.merge(l.set_status("c", Status::Critical, "x", at(0)).unwrap());
    assert!(all.urgent);
    assert_eq!(all.checks["c"].as_ref().unwrap().output(), "x");
    all.merge(l.deregister_check("c").unwrap());
    assert!(all.checks["c"].is_none() && all.services["web"].is_some());
}

// req: AE-001
#[test]
fn what_comes_and_goes_is_urgent() {
    let mut l = Local::default();
    let mut urgent = vec![
        put(&mut l, service("", "web", &[])),
        put(&mut l, check("c", "")),
    ];
    // agent.md §2.1: the same once more sends nothing.
    let same = [
        put(&mut l, service("", "web", &[])),
        put(&mut l, check("c", "")),
    ];
    assert!(same.into_iter().all(|c| !c.unwrap().urgent));
    urgent.push(l.deregister_check("c"));
    urgent.push(l.deregister("web"));
    assert!(urgent.into_iter().all(|c| c.unwrap().urgent));
}
