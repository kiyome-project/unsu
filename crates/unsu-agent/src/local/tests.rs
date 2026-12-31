use serde_json::{Value, json};
use unsu_structs::{ServiceConnect, Weights};

use super::*;

const TTL: Duration = Duration::from_secs(30);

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

impl From<ServiceDefinition> for Definition {
    fn from(def: ServiceDefinition) -> Self {
        Self::Service(Box::new(def))
    }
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
    exact.tags = tag(SIZE_MAX - 1000);
    put(&mut l, exact.clone()).unwrap();
    exact.tags = tag(SIZE_MAX - 1000 + SIZE_MAX - l.size);
    put(&mut l, exact.clone()).unwrap();
    assert_eq!(l.size, SIZE_MAX);
    exact.tags.as_mut().unwrap()[0].push('t');
    refused(&mut l, exact);
    l.deregister("exact").unwrap();
    big.tags = tag(SIZE_MAX / 2 - 1_500);
    put(&mut l, big.clone()).unwrap();
    // Once more takes no more room.
    put(&mut l, big).unwrap();
    let real = {
        let service = kiyome_codec::to_vec(&l.sent_service("big").unwrap()).unwrap();
        let check = kiyome_codec::to_vec(&l.sent_check("c", "n").unwrap()).unwrap();
        service.len() + check.len()
    };
    assert!(l.size.abs_diff(real) < 1000, "{} {real}", l.size);
    // By hand: 700 for the keys, the ID and name of the check, those of the service, its tags.
    let mut c = Check::clone(l.check("c").unwrap());
    "note".clone_into(&mut c.notes);
    let own = "c".len() + c.name.len() + "note".len();
    let copies = 2 * "big".len() + (SIZE_MAX / 2 - 1_500) + 5;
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
