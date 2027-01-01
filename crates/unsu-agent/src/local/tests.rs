use serde_json::{Value, json};
use unsu_structs::go::duration::parse_go_signed;
use unsu_structs::{ServiceConnect, Weights};

use super::*;

thread_local! {
    /// How often the tags of a service were counted, which is long work with many of them.
    pub(crate) static COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many services [`crate::alias`] had its aliases look at.
    pub(crate) static ROUNDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How often all checks were gone through to count those of a service.
    pub(crate) static SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How often the hash of a service was made.
    pub(crate) static HASHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

thread_local! {
    /// How many checks were looked at for their time or their result.
    pub(crate) static LOOKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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

/// A check by its JSON, as `CheckType` has it, but durations are texts too.
pub(crate) fn def_of(mut json: Value) -> CheckType {
    for value in json.as_object_mut().unwrap().values_mut() {
        if let Some(Ok(nanos)) = value.as_str().map(parse_go_signed) {
            *value = nanos.into();
        }
    }
    serde_json::from_value(json).unwrap()
}

/// A check of its own that is called `id`.
pub(crate) fn own(id: &str, service: &str, json: Value) -> Definition {
    let mut def = check(id, service);
    if let Definition::Check(def) = &mut def {
        let check = def_of(json);
        def.check = CheckType {
            check_id: id.to_owned(),
            name: id.to_owned(),
            ..check
        };
    }
    def
}

/// One of each type that is no TTL check, as it is called.
pub(crate) fn types() -> [(&'static str, Value); 8] {
    let args = json!(["a", ""]);
    [
        (
            "http",
            json!({"HTTP": "http://h", "Interval": "5s", "Header": {"X": ["a", "b"]}}),
        ),
        (
            "tcp",
            json!({"TCP": "h:1", "Interval": "5s", "TCPUseTLS": true}),
        ),
        ("udp", json!({"UDP": "h:1", "Interval": "5s"})),
        (
            "grpc",
            json!({"GRPC": "h:1", "Interval": "5s", "TLSServerName": "n"}),
        ),
        (
            "h2ping",
            json!({"H2PING": "h:1", "Interval": "5s", "H2PingUseTLS": true}),
        ),
        ("script", json!({"ScriptArgs": args, "Interval": "5s"})),
        (
            "docker",
            json!({"DockerContainerID": "c", "ScriptArgs": args, "Interval": "5s"}),
        ),
        ("alias", json!({"AliasService": "s"})),
    ]
}

/// Every key for scripts.
pub(crate) const ALL: Scripts = Scripts {
    remote: true,
    local: true,
};

fn run<'a>(l: &'a Local, check: &str) -> &'a Run {
    match &l.check(check).unwrap().kind {
        Kind::Run(run) => run,
        _ => panic!("nothing runs {check}"),
    }
}

/// Registers over the API.
pub(crate) fn put(l: &mut Local, def: impl Into<Definition>) -> Result<Change, Refusal> {
    l.register(def.into(), false, Source::Api, Scripts::default(), at(0))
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
        let done = l.register(def.into(), false, Source::File, Scripts::default(), at(0));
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
        let file = l.register(
            check(id, ""),
            false,
            Source::File,
            Scripts::default(),
            at(0),
        );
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
fn refusals_of_checks_in_their_order() {
    let interval = "Invalid check: Interval must be > 0 for Script, HTTP, H2PING, TCP, UDP or \
                    OSService checks";
    let both = "Invalid check: Interval and TTL cannot both be specified";
    let no_ttl = "Invalid check: TTL must be > 0 for TTL checks";
    let alias = "Invalid check: TTL must be not be set for Alias checks";
    let counts = "Invalid check: FailuresBeforeWarning can't be higher than \
                  FailuresBeforeCritical";
    let most = "Invalid check: MaxOutputMaxSize must be positive";
    let status = "Bad check status";
    let mut l = Local::default();
    for (def, text) in [
        // agent.md §4.2
        (json!({"TTL": 0}), no_ttl),
        (json!({"TTL": -1}), no_ttl),
        (json!({"TTL": "5s", "Interval": "1s"}), both),
        (json!({"HTTP": "x"}), interval),
        (json!({"HTTP": "x", "TTL": "5s"}), interval),
        (json!({"HTTP": "x", "Interval": "-1s"}), interval),
        (json!({"OSService": "x"}), interval),
        (json!({"HTTP": "x", "TTL": "5s", "Interval": "1s"}), both),
        (json!({"TTL": "5s", "Status": "good"}), status),
        (
            json!({"HTTP": "x", "Interval": "1s", "Status": "good"}),
            status,
        ),
        (json!({"HTTP": "x", "OutputMaxSize": -1}), most),
        (json!({"TTL": "5s", "OutputMaxSize": -1}), most),
        // checks.md §7, §8, §9
        (json!({"DockerContainerID": "x", "Interval": "1s"}), no_ttl),
        (json!({"ScriptArgs": [], "Interval": "1s"}), no_ttl),
        (json!({"AliasService": "x", "TTL": "5s"}), alias),
        (json!({"AliasNode": "x", "TTL": "5s"}), alias),
        (
            json!({"TCP": "x", "Interval": "1s", "FailuresBeforeWarning": 1}),
            counts,
        ),
        (
            json!({"TCP": "x", "Interval": "1s", "FailuresBeforeWarning": 3, "FailuresBeforeCritical": 2}),
            counts,
        ),
        (
            json!({"TCP": "x", "Interval": "1s", "FailuresBeforeCritical": -1}),
            counts,
        ),
    ] {
        // Before the unknown service, and before the scripts that are not allowed.
        for (service, args) in [("", false), ("nope", false), ("nope", true)] {
            let mut def = def.clone();
            if args && def.get("HTTP").is_some() {
                def["ScriptArgs"] = json!(["x"]);
                def.as_object_mut().unwrap().remove("HTTP");
            }
            assert_eq!(refused(&mut l, own("c", service, def)), text);
        }
    }
    // checks.md §7
    let os = own("c", "", json!({"OSService": "x", "Interval": "1s"}));
    for source in [Source::Api, Source::File] {
        let done = l.register(os.clone(), false, source, ALL, at(0));
        assert_eq!(done.err(), Some(Refusal::Failed("not implemented".into())));
    }
    // One in a service has another text.
    let mut def = service("", "web", &["good", "bad"]);
    def.checks.as_mut().unwrap()[1].status = "well".into();
    let text = "Status for checks must 'passing', 'warning', 'critical'";
    assert_eq!(refused(&mut l, def), text);
    assert!(l.services().next().is_none() && l.checks().next().is_none());

    // What is taken: thresholds that hold, and any of a TTL check.
    for def in [
        json!({"TCP": "x", "Interval": "1s", "FailuresBeforeWarning": 2, "FailuresBeforeCritical": 2}),
        json!({"TCP": "x", "Interval": "1s", "FailuresBeforeWarning": -3, "SuccessBeforePassing": -1}),
        json!({"TTL": "5s", "FailuresBeforeWarning": 1}),
        json!({"AliasService": "x", "Interval": "1s"}),
    ] {
        put(&mut l, own("c", "", def)).unwrap();
    }
}

/// The definition that `body` registers, by the words that the logs have.
fn of_body(body: &str) -> Definition {
    let check = |v: &Value| {
        let mut v = v.clone();
        let map = v.as_object_mut().unwrap();
        for (from, to) in [("Args", "ScriptArgs"), ("ID", "CheckID")] {
            if let Some(value) = map.remove(from) {
                map.insert(to.to_owned(), value);
            }
        }
        map.remove("ServiceID");
        def_of(v)
    };
    let body: Value = serde_json::from_str(body).unwrap();
    let name = body["Name"].as_str().unwrap();
    if body.get("Check").is_none() && body.get("Checks").is_none() {
        let service = body["ServiceID"].as_str().unwrap_or_default();
        return Definition::Check(Box::new(CheckDefinition {
            service_id: service.to_owned(),
            token: String::new(),
            check: check(&body),
        }));
    }
    let one = body.get("Check").into_iter();
    let all = one.chain(body["Checks"].as_array().into_iter().flatten());
    let mut def = service("", name, &[]);
    def.checks = Some(all.map(check).collect());
    def.into()
}

// req: SEC-005
#[test]
fn each_key_allows_its_scripts() {
    for (remote, local) in [(false, false), (true, false), (false, true)] {
        let hcl = format!("enable_script_checks = {remote}\nenable_local_script_checks = {local}");
        let loaded = unsu_config::load(&unsu_config::Sources {
            sources: vec![unsu_config::Source::Hcl(hcl)],
            flags: unsu_config::Flags {
                data_dir: Some("/tmp".to_owned()),
                bind: Some("127.0.0.1".to_owned()),
                ..unsu_config::Flags::default()
            },
            ..unsu_config::Sources::default()
        });
        let scripts = Scripts::from(&loaded.unwrap().config);
        assert_eq!((scripts.remote, scripts.local), (remote, local));
    }
}

// req: CHK-001, SEC-005 (ruling M11-Q10)
#[test]
fn no_way_to_a_script_without_its_key() {
    let log = include_str!("../../../../fixtures/server/m11/logs/c2off-1.txt");
    let in_file = "Scripts are disabled on this agent; to enable, configure \
                   'enable_script_checks' or 'enable_local_script_checks' to true";
    // checks.md §6.4: the last ones of the log.
    assert!(log.contains(in_file));
    let (mut scripts, mut settings, mut rows) = (Scripts::default(), BTreeSet::new(), 0);
    for line in log.lines() {
        if let Some((_, head)) = line.split_once(" ## ") {
            scripts = Scripts {
                remote: head.contains(r#""enable_script_checks": true"#)
                    || head.contains("-enable-script-checks")
                        && !head.contains("-enable-script-checks=false"),
                local: head.contains(r#""enable_local_script_checks": true"#)
                    || head.contains("-enable-local-script-checks"),
            };
        }
        let Some((left, answer)) = line.split_once(" -> ") else {
            continue;
        };
        let Some(at_body) = left.find('{') else {
            continue;
        };
        rows += 1;
        settings.insert((scripts.remote, scripts.local));
        let def = || of_body(&left[at_body..]);
        let mut l = Local::default();
        let done = l.register(def(), false, Source::Api, scripts, at(0));
        let got = match &done {
            Ok(_) => "200".to_owned(),
            Err(Refusal::Invalid(why)) => format!("400 {why}"),
            Err(Refusal::Unknown(why)) => format!("404 {why}"),
            Err(Refusal::Failed(why)) => format!("500 {why}"),
        };
        assert_eq!(got, answer.trim(), "{line}");
        if done.is_err() {
            assert!(l.services().next().is_none() && l.checks().next().is_none());
        }
        // The same in a file.
        let mut l = Local::default();
        let done = l.register(def(), false, Source::File, scripts, at(0));
        let is_script = answer.contains("Scripts are disabled")
            || answer.starts_with("200") && left.to_lowercase().contains("args");
        if is_script && !scripts.remote && !scripts.local {
            assert_eq!(done.err(), Some(Refusal::Failed(in_file.into())), "{line}");
        } else {
            assert_eq!(
                done.is_ok(),
                is_script || answer.starts_with("200"),
                "{line}"
            );
        }
    }
    assert_eq!((settings.len(), rows > 60), (4, true), "{rows}");

    // In the place of a check that is there.
    let script = || own("c", "", json!({"ScriptArgs": ["true"], "Interval": "1s"}));
    for (scripts, api, file) in [
        (Scripts::default(), false, false),
        (
            Scripts {
                local: true,
                ..Scripts::default()
            },
            false,
            true,
        ),
        (
            Scripts {
                remote: true,
                ..Scripts::default()
            },
            true,
            true,
        ),
        (ALL, true, true),
    ] {
        for (source, allowed) in [(Source::Api, api), (Source::File, file)] {
            assert_eq!(scripts.allows(source), allowed);
            let mut l = Local::default();
            put(&mut l, check("c", "")).unwrap();
            let done = l.register(script(), false, source, scripts, at(0));
            assert_eq!(done.is_ok(), allowed);
            assert_eq!(l.check("c").unwrap().ttl().is_none(), allowed);
        }
    }
}

// req: CHK-001 (rulings M11-Q2 and M11-Q9)
#[test]
fn a_check_keeps_its_state_when_it_changes() {
    let http = || json!({"HTTP": "http://h", "Interval": "5s", "Status": "passing"});
    let mut l = Local::default();
    put(&mut l, check("c", "")).unwrap();
    l.set_status("c", Status::Warning, "slow", at(0)).unwrap();
    let change = put(&mut l, own("c", "", http())).unwrap();
    assert!(change.urgent);
    let kept = (Status::Warning, "slow");
    assert_eq!(state(&l, "c"), kept);
    assert_eq!(
        (l.next_expiry(), l.check("c").unwrap().expires),
        (None, NEVER)
    );
    let first = run(&l, "c").generation;

    // The definition again, with other thresholds: the same runner, and they begin anew.
    let failed = |l: &mut Local| {
        let mut c = Check::clone(&l.checks["c"]);
        c.critical = Critical::default().step(Status::Critical, at(0).monotonic);
        let Kind::Run(run) = &mut c.kind else {
            panic!();
        };
        let result = State {
            status: Status::Critical,
            output: String::new(),
        };
        (run.counter, _) = run.counter.step(result);
        l.checks.insert("c".to_owned(), Arc::new(c));
    };
    // Whether one success counts at once, and whether it is not critical yet.
    let is_new = |l: &Local| {
        let result = State {
            status: Status::Passing,
            output: String::new(),
        };
        let since = l.check("c").unwrap().critical;
        let counts = run(l, "c").counter.step(result).1.is_some();
        (counts, !since.is_over(Duration::ZERO, at(9).monotonic))
    };
    let mut strict = http();
    strict["SuccessBeforePassing"] = json!(3);
    put(&mut l, own("c", "", strict.clone())).unwrap();
    assert_eq!(run(&l, "c").generation, first);
    failed(&mut l);
    assert_eq!(is_new(&l), (false, false));
    let change = put(&mut l, own("c", "", strict)).unwrap();
    assert_eq!((is_new(&l), change.urgent), ((true, true), false));
    assert_eq!((run(&l, "c").generation, state(&l, "c")), (first, kept));

    // Each change of what it does is another runner.
    let mut before = first;
    for (key, value) in [
        ("HTTP", json!("http://h/2")),
        ("Interval", json!("6s")),
        ("Timeout", json!("1s")),
        ("OutputMaxSize", json!(10)),
        ("TLSSkipVerify", json!(true)),
        ("DisableRedirects", json!(true)),
    ] {
        let mut def = http();
        def[key] = value;
        put(&mut l, own("c", "", def)).unwrap();
        assert!(run(&l, "c").generation > before, "{key}");
        before = run(&l, "c").generation;
        assert_eq!(state(&l, "c"), kept);
    }
    let tcp = json!({"TCP": "h:1", "Interval": "5s"});
    put(&mut l, own("c", "", tcp.clone())).unwrap();
    assert!(run(&l, "c").generation > before);
    assert_eq!((state(&l, "c"), is_new(&l)), (kept, (true, true)));
    // Taken away and registered again it is another check.
    before = run(&l, "c").generation;
    l.deregister_check("c").unwrap();
    put(&mut l, own("c", "", tcp)).unwrap();
    assert!(run(&l, "c").generation > before);
    assert_eq!(state(&l, "c"), (Status::Critical, ""));
    // To an alias and back to a TTL, which has its full time.
    put(
        &mut l,
        own("c", "", json!({"AliasService": "s", "Status": "passing"})),
    )
    .unwrap();
    assert_eq!(state(&l, "c"), (Status::Critical, ""));
    put(&mut l, check("c", "")).unwrap();
    assert_eq!(l.next_expiry(), Some(at(30).monotonic));
    assert_eq!(l.check("c").unwrap().expires, at(30).wall);
}

// req: CHK-001 (checks.md §2 and §9)
#[test]
fn a_plan_is_what_the_definition_says() {
    let plan = |json: Value| {
        let Ok(Asked::Run(plan, _)) = kind_of(&def_of(json)) else {
            panic!("no plan");
        };
        plan
    };
    let p = plan(json!({
        "HTTP": "u", "TCP": "x", "Method": "PUT", "Body": "b", "Header": {"H": ["1", "2"]},
        "DisableRedirects": true, "TLSServerName": "n", "TLSSkipVerify": true, "Interval": "2s",
        "Timeout": "3s", "OutputMaxSize": 7
    }));
    let Probe::Http {
        url,
        method,
        header,
        body,
        redirects,
        tls,
    } = p.probe
    else {
        panic!();
    };
    assert_eq!(
        (&*url, &*method, &*body, redirects),
        ("u", "PUT", "b", false)
    );
    assert_eq!(
        header,
        [("H".to_owned(), vec!["1".to_owned(), "2".to_owned()])]
    );
    assert_eq!((&*tls.name, tls.skip_verify), ("n", true));
    assert_eq!(
        (p.interval.as_secs(), p.timeout.as_secs(), p.output_max),
        (2, 3, 7)
    );
    // A negative timeout is none.
    let p = plan(json!({"ScriptArgs": ["a"], "Interval": "1ns", "Timeout": "-1s"}));
    assert_eq!((p.interval.as_secs(), p.timeout.as_secs()), (1, 30));
    // Of two kinds the first counts; and TLS as it is asked for.
    for (json, want) in [
        (
            json!({"TCP": "t", "GRPC": "g", "UDP": "u"}),
            Probe::Tcp {
                addr: "t".into(),
                tls: None,
            },
        ),
        (
            json!({"UDP": "u", "GRPC": "g"}),
            Probe::Udp { addr: "u".into() },
        ),
        (
            json!({"GRPC": "g", "H2PING": "h"}),
            Probe::Grpc {
                addr: "g".into(),
                tls: None,
            },
        ),
        (
            json!({"H2PING": "h", "ScriptArgs": ["a"]}),
            Probe::H2Ping {
                addr: "h".into(),
                tls: None,
            },
        ),
        (
            json!({"ScriptArgs": ["a"], "AliasService": "s"}),
            Probe::Script {
                args: vec!["a".into()],
            },
        ),
        (
            json!({"ScriptArgs": ["a"], "DockerContainerID": "c"}),
            Probe::Docker {
                container: "c".into(),
                args: vec!["a".into()],
            },
        ),
    ] {
        let mut json = json;
        json["Interval"] = json!("1s");
        assert!(plan(json.clone()).probe == want, "{json}");
    }
    for (json, key) in [
        (json!({"TCP": "a"}), "TCPUseTLS"),
        (json!({"GRPC": "a"}), "GRPCUseTLS"),
        (json!({"H2PING": "a"}), "H2PingUseTLS"),
    ] {
        let mut json = json;
        json["Interval"] = json!("1s");
        json[key] = json!(true);
        let tls = match plan(json).probe {
            Probe::Tcp { tls, .. } | Probe::Grpc { tls, .. } | Probe::H2Ping { tls, .. } => tls,
            _ => None,
        };
        assert!(tls.is_some(), "{key}");
    }
}

// req: CHK-001 (checks.md §9)
#[test]
fn thresholds_reach_their_places() {
    use Status::{Critical as C, Passing as P, Warning as W};
    let steps = |json: Value, results: &[Status]| {
        let mut json = json;
        json["TCP"] = json!("t");
        json["Interval"] = json!("1s");
        let Ok(Asked::Run(_, mut counter)) = kind_of(&def_of(json)) else {
            panic!();
        };
        let step = |status: &Status| {
            let (next, said) = counter.step(State {
                status: *status,
                output: String::new(),
            });
            counter = next;
            said.map(|s| s.status)
        };
        results.iter().map(step).collect::<Vec<_>>()
    };
    let def =
        json!({"SuccessBeforePassing": 2, "FailuresBeforeWarning": 2, "FailuresBeforeCritical": 3});
    let want = [Some(P), None, Some(W), Some(C), None, Some(P)];
    assert_eq!(steps(def, &[P, C, C, C, P, P]), want);
    // Below 0, as recorded.
    let def = json!({"FailuresBeforeWarning": -5, "FailuresBeforeCritical": 3, "SuccessBeforePassing": -2});
    assert_eq!(
        steps(def, &[P, C, C, C]),
        [Some(P), Some(W), Some(W), Some(C)]
    );
    // Without a threshold for the warning there is none.
    let def = json!({"FailuresBeforeCritical": 3});
    assert_eq!(steps(def, &[P, C, C, C]), [Some(P), None, None, Some(C)]);
}

// req: AE-002, CHK-001 (ruling M11-Q13)
#[test]
fn definitions_count_in_the_size() {
    let size = |json: Value| {
        let mut l = Local::default();
        l.register(own("c", "", json), false, Source::Api, ALL, at(0))
            .unwrap();
        l.size
    };
    let long = || "x".repeat(1_000);
    // Twice, as the plan has a copy.
    for (key, plain) in [
        ("HTTP", json!({"HTTP": "h"})),
        ("Body", json!({"HTTP": "h", "Body": "h"})),
        ("Method", json!({"HTTP": "h", "Method": "h"})),
        ("TCP", json!({"TCP": "h"})),
        (
            "DockerContainerID",
            json!({"ScriptArgs": ["a"], "DockerContainerID": "h"}),
        ),
    ] {
        let mut plain = plain;
        plain["Interval"] = json!("1s");
        let mut def = plain.clone();
        def[key] = json!(long());
        assert_eq!(size(def) - size(plain), 2 * 999, "{key}");
    }
    let args = |n: usize| size(json!({"ScriptArgs": vec!["a"; n], "Interval": "1s"}));
    assert_eq!(args(1_001) - args(1), 2 * 1_000 * 49);
    let header = |json: Value| size(json!({"HTTP": "h", "Header": json, "Interval": "1s"}));
    let one = json!({"ab": ["c", "d"]});
    assert_eq!(header(one) - header(json!({})), 2 * (96 + 2 + 2 * 49));
    // Every text, whatever the type makes of it: it is in memory and in the store.
    let all = serde_json::to_value(CheckType::default()).unwrap();
    let ttl = size(json!({"TTL": "5s"}));
    let texts = all
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, v)| v.is_string());
    let mut seen = 0;
    for (key, _) in texts.filter(|(key, _)| !["CheckID", "Name", "Status"].contains(&&***key)) {
        let mut def = json!({"TTL": "5s"});
        if ["HTTP", "TCP", "UDP", "GRPC", "H2PING", "OSService"].contains(&&**key) {
            continue;
        }
        if key.starts_with("Alias") {
            def = json!({});
        }
        def[key] = json!(long());
        assert_eq!(size(def), ttl + 1_000, "{key}");
        seen += 1;
    }
    assert_eq!(seen, 10);

    // One body: 1600 checks of 20 KB each stop at the first that is too much.
    let mut def = service("", "web", &[]);
    let one = def_of(json!({"HTTP": "h", "Body": "b".repeat(20_000), "Interval": "1s"}));
    def.checks = Some(vec![one; 1_600]);
    let built = built(&Local::default(), def, false);
    assert!((750..850).contains(&built), "{built}");
}

// req: CHK-001 (ruling M11-Q13)
#[test]
fn an_agent_runs_only_so_many_checks() {
    let udp = |i: usize| CheckType {
        check_id: format!("c{i}"),
        ..def_of(json!({"UDP": "h:1", "Interval": "1s"}))
    };
    let mut def = service("", "web", &[]);
    def.checks = Some((0..RUNS_MAX).map(udp).collect());
    let mut l = Local::default();
    put(&mut l, def.clone()).unwrap();
    // All of them again.
    put(&mut l, def.clone()).unwrap();
    assert_eq!((l.runs, l.checks.len()), (RUNS_MAX, RUNS_MAX));
    for more in [
        json!({"UDP": "h:1", "Interval": "1s"}),
        json!({"AliasService": "web"}),
    ] {
        let refusal = refused(&mut l, own("more", "", more));
        assert!(
            refusal.contains("more than 8192 checks to run"),
            "{refusal}"
        );
    }
    let file = own("more", "", json!({"TCP": "h:1", "Interval": "1s"}));
    let file = l.register(file, false, Source::File, ALL, at(0));
    assert!(matches!(file, Err(Refusal::Invalid(_))));
    // One of a TTL has room, and one that takes the place of another, and one after another went.
    put(&mut l, check("ttl", "")).unwrap();
    l.maintenance(Target::Node, None, true).unwrap();
    put(
        &mut l,
        own("c7", "web", json!({"TCP": "h:1", "Interval": "1s"})),
    )
    .unwrap();
    put(&mut l, own("c8", "web", json!({"TTL": "5s"}))).unwrap();
    put(&mut l, own("more", "", json!({"AliasService": "web"}))).unwrap();
    assert_eq!(l.runs, RUNS_MAX);
    // One in and one out, in this order.
    let checks = def.checks.as_mut().unwrap();
    checks[0] = udp(9_999);
    checks.truncate(1);
    checks.push(CheckType {
        check_id: "c0".into(),
        ..def_of(json!({"TTL": "5s"}))
    });
    put(&mut l, def).unwrap();
    assert_eq!(l.runs, RUNS_MAX);
    l.deregister("web").unwrap();
    assert_eq!(l.runs, 1);
}

// req: CHK-001, API-001 (checks.md §2)
#[test]
fn shown_as_recorded() {
    let mut l = Local::default();
    put(&mut l, service("", "web", &[])).unwrap();
    let mut shown = |json: &Value, service: &str, source| {
        l.register(own("c", service, json.clone()), false, source, ALL, at(0))
            .unwrap();
        let c = l.shown_check("c", "n").unwrap();
        assert_eq!(
            l.sent_check("c", "n").unwrap().definition,
            HealthCheck::default().definition
        );
        l.deregister_check("c").unwrap();
        (c.r#type, c.interval, c.timeout)
    };
    let is = |a: &str, b: &str, c: &str| (a.to_owned(), b.to_owned(), c.to_owned());
    for (name, json) in types() {
        let interval = if name == "alias" { "0s" } else { "5s" };
        for service in ["", "web"] {
            assert_eq!(shown(&json, service, Source::Api), is(name, interval, "0s"));
        }
        // Of the node, from a file.
        assert_eq!(shown(&json, "", Source::File), is("", interval, "0s"));
        assert_eq!(shown(&json, "web", Source::File).0, name);
    }
    // logs c1-1.txt and c1time-1.txt
    let two = json!({"TCP": "h:1", "GRPC": "h:2", "Interval": "100ms", "Timeout": "30s"});
    assert_eq!(shown(&two, "", Source::Api), is("grpc", "100ms", "30s"));
    let two = json!({"HTTP": "h", "ScriptArgs": ["a"], "Interval": "1001ms", "Timeout": "1ns"});
    assert_eq!(shown(&two, "", Source::Api), is("http", "1.001s", "1ns"));
    let ttl = json!({"TTL": "5s"});
    assert_eq!(shown(&ttl, "", Source::Api), is("ttl", "0s", "0s"));

    // One that came with its service (c1alias-1.txt, `al-interval`; c1time-1.txt, `svc-first`).
    for (json, want) in [
        (json!({"AliasService": "s"}), is("alias", "", "")),
        (
            json!({"AliasService": "s", "Interval": "5s", "Timeout": "2s"}),
            is("alias", "5s", "2s"),
        ),
        (
            json!({"HTTP": "h", "Interval": "10s"}),
            is("http", "10s", ""),
        ),
    ] {
        let mut def = service("", "web", &[]);
        def.check = def_of(json);
        let mut l = Local::default();
        put(&mut l, def).unwrap();
        let c = l.shown_check("service:web", "n").unwrap();
        assert_eq!((c.r#type, c.interval, c.timeout), want);
    }
    // A new interval alone goes to the catalog.
    let mut l = Local::default();
    for (interval, urgent) in [("5s", true), ("5s", false), ("6s", true)] {
        let def = own("c", "", json!({"UDP": "h:1", "Interval": interval}));
        assert_eq!(put(&mut l, def).unwrap().urgent, urgent);
    }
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
    l.register(again(), false, Source::Api, Scripts::default(), at(20))
        .unwrap();
    assert_eq!(state(&l, "stays"), (Status::Passing, "fine"));
    assert_eq!(state(&l, "new"), (Status::Warning, ""));
    assert!(l.check("goes").is_some());
    // Its time begins anew.
    assert!(l.expire(at(49)).checks.contains_key("goes"));
    assert_eq!(state(&l, "stays").0, Status::Passing);
    assert_eq!(l.next_expiry(), Some(at(50).monotonic));

    let change = l
        .register(again(), true, Source::Api, Scripts::default(), at(20))
        .unwrap();
    assert!(change.checks["goes"].is_none() && change.urgent);
    let left = ["_service_maintenance:web", "new", "other", "Stays"];
    assert_eq!(ids(&l).1, left);

    // Also for another service (ruling M11-Q22).
    put(&mut l, check("stays", "db")).unwrap();
    assert_eq!(state(&l, "stays"), (Status::Passing, "fine"));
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
        for same in [None, Some(""), Some("first")] {
            assert!(l.maintenance(of, same, true).unwrap().is_empty());
        }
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

// req: AE-002 (ruling M13-Q12)
#[test]
fn a_second_reason_replaces_the_first() {
    let mut l = Local::default();
    put(&mut l, service("Web", "web", &[])).unwrap();
    let empty = l.size;
    for (of, id) in [
        (Target::Node, "_node_maintenance"),
        (Target::Service("web"), "_service_maintenance:Web"),
    ] {
        l.maintenance(of, None, true).unwrap();
        for reason in ["first", "a much longer one", "x"] {
            let change = l.maintenance(of, Some(reason), true).unwrap();
            assert!(change.urgent && change.checks.len() == 1);
            let c = l.sent_check(id, "n").unwrap();
            assert_eq!((&*c.notes, &*c.status), (reason, "critical"));
        }
        // One that does not fit is cut, as the first one is: the room of the old one counts.
        let long = "x".repeat(SIZE_MAX);
        for _ in 0..2 {
            l.maintenance(of, Some(&long), true).unwrap();
            let c = l.sent_check(id, "n").unwrap();
            assert!(
                c.notes.len() > SIZE_MAX / 2 && l.size <= SIZE_MAX,
                "{}",
                c.notes.len()
            );
        }
        l.maintenance(of, None, false).unwrap();
        assert_eq!(l.size, empty);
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
    // By hand: 1100 for itself, the ID and name of the check, those of the service, its tags.
    let mut c = Check::clone(l.check("c").unwrap());
    "note".clone_into(&mut c.notes);
    let own = "c".len() + c.name.len() + "note".len();
    // Each of the three texts of the service is one more in memory (ruling M9-Q20).
    let copies = 2 * "big".len() + (SIZE_MAX / 2 - 3_500) + 3 * 48;
    assert_eq!(l.check_size(&c), 1100 + own + copies);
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
        1100 + own - "note".len() + "o".len() + copies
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
    count.checks = Some(many(SIZE_MAX / 1100 + 1));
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
    done.register(other.into(), true, Source::Api, Scripts::default(), at(0))
        .unwrap();
    assert_eq!(done.checks.len(), 20_000);
    assert!(done.check("other-7").is_some());
    done.register(more.into(), true, Source::Api, Scripts::default(), at(0))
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
fn a_short_time_to_deregister_is_one_line_for_a_registration() {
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
    assert!(lines[0].contains(" check=\"a\" others=2 "), "{log}");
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
                l.register(def.into(), replace, Source::Api, Scripts::default(), at(0))
                    .unwrap();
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
        next.register(web.into(), true, Source::Api, Scripts::default(), at(0))
            .unwrap();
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
        let refused = l.register(
            alone.clone().into(),
            false,
            source,
            Scripts::default(),
            at(0),
        );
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
            let refused = l
                .register(def, false, source, Scripts::default(), at(0))
                .err();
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
        let refused = l
            .register(def, false, source, Scripts::default(), at(0))
            .err()
            .unwrap();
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

    // agent-operations.md §14: of the agent and the check the smaller number counts.
    for (agent, of_check, kept) in [
        (8000, 0, 8000),
        (8000, 10, 10),
        (8000, 9000, 8000),
        (5, 0, 5),
    ] {
        let mut l = Local {
            output_max: OutputMax(agent),
            ..Local::default()
        };
        let def = json!({"TTL": "10m", "OutputMaxSize": of_check});
        put(&mut l, own("c", "", def)).unwrap();
        l.set_status("c", Status::Passing, &"o".repeat(12_500), at(0))
            .unwrap();
        let want = format!("{} ... (captured {kept} of 12500 bytes)", "o".repeat(kept));
        assert_eq!(l.check("c").unwrap().output(), want);
    }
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
            service: None,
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
            kind: Kind::after_restart(&ttl("c"), last, now).unwrap(),
            def: Arc::new(ttl("c")),
            critical: Critical::default(),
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

// req: AGT-003, AE-002 (ruling M11-Q6)
#[test]
fn checks_of_files_take_their_last_state_and_the_rest_is_dropped() {
    let last = |expires, service: &str| Last {
        state: State {
            status: Status::Warning,
            output: "w".into(),
        },
        expires,
        service: (!service.is_empty()).then(|| service.to_owned()),
    };
    let mut old = Local::default();
    put(&mut old, service("gone", "gone", &["orphan"])).unwrap();
    let orphan = old.check("orphan").unwrap().clone();
    let last = [
        ("runs", last(at(30).wall, "")),
        ("ran-out", last(at(4).wall, "")),
        ("no-more", last(at(30).wall, "")),
        ("of-web", last(at(20).wall, "web")),
        ("of-web-out", last(at(4).wall, "web")),
        // Another service, or none, or another type since.
        ("moved", last(at(30).wall, "db")),
        ("was-of-node", last(at(30).wall, "")),
        ("now-http", last(at(30).wall, "web")),
        ("now-ttl", last(NEVER, "web")),
    ];
    let last = last.map(|(id, last)| (id.to_owned(), last));
    let mut l = Local::restore(Saved {
        checks: vec![orphan],
        last: last.into(),
        ..Saved::default()
    });
    let mut file = |def: Definition| {
        l.register(def, false, Source::File, Scripts::default(), at(5))
            .unwrap();
    };
    for id in ["Runs", "ran-out", "new"] {
        file(own(id, "", json!({"TTL": "30s", "Status": "passing"})));
    }
    let of_web = [
        "Of-web",
        "of-web-out",
        "moved",
        "was-of-node",
        "now-http",
        "now-ttl",
    ];
    let mut def = service("", "web", &of_web);
    for check in def.checks.as_mut().unwrap() {
        check.status = "passing".into();
        if check.check_id == "now-http" {
            (check.ttl, check.interval, check.http) = (0, 1, "h".into());
        }
    }
    file(def.into());
    let kept = (Status::Warning, "w");
    let new = (Status::Passing, "");
    let over = (Status::Critical, "");
    for (id, want) in [
        ("runs", kept),
        ("ran-out", over),
        ("new", new),
        ("of-web", kept),
        ("of-web-out", over),
        ("moved", new),
        ("was-of-node", new),
        ("now-http", kept),
        ("now-ttl", kept),
    ] {
        assert_eq!(state(&l, id), want, "{id}");
    }
    // Until its time is over by the last beat; one that had no time has it from now on.
    let expires = |id: &str| l.check(id).unwrap().expires;
    let got = ["of-web", "now-ttl", "now-http", "moved"].map(expires);
    assert_eq!(got, [at(20).wall, at(35).wall, NEVER, at(35).wall]);
    let change = l.settle();
    let gone: Vec<_> = change.checks.keys().map(String::as_str).collect();
    assert_eq!(gone, ["no-more", "orphan"]);
    assert!(change.checks.values().all(Option::is_none));
    assert_eq!(l.checks.len(), 9);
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

/// The check `id` of `l` after a result of the runner `generation`, and what came of it.
fn after(l: &mut Local, generation: u64, status: Status, output: &str) -> (Change, Change) {
    let state = State {
        status,
        output: output.to_owned(),
    };
    let ended = Ended {
        key: "c".to_owned(),
        generation,
        state,
    };
    l.apply(vec![ended], at(1))
}

type Next = fn(&mut Local, Value);

// req: CHK-001 (ruling M11-Q5)
#[test]
fn a_late_result_belongs_to_nobody() {
    let udp = |to: &str| json!({"UDP": to, "Interval": "5s"});
    let again = |l: &mut Local, def| {
        l.register(def, false, Source::Api, ALL, at(0)).unwrap();
    };
    let cases: [(&str, Next); 6] = [
        ("the same type", |l, _| {
            let def = own("c", "", json!({"UDP": "other", "Interval": "5s"}));
            l.register(def, false, Source::Api, ALL, at(0)).unwrap();
        }),
        ("another type", |l, _| {
            let def = own("c", "", json!({"TCP": "x", "Interval": "5s"}));
            l.register(def, false, Source::Api, ALL, at(0)).unwrap();
        }),
        ("a TTL", |l, _| {
            put(l, check("c", "")).unwrap();
        }),
        ("gone", |l, _| {
            l.deregister_check("c").unwrap();
        }),
        ("gone and back", |l, same| {
            l.deregister_check("c").unwrap();
            let def = own("c", "", same);
            l.register(def, false, Source::Api, ALL, at(0)).unwrap();
        }),
        ("another service", |l, same| {
            let def = own("c", "web", same);
            l.register(def, false, Source::Api, ALL, at(0)).unwrap();
        }),
    ];
    for (name, next) in cases {
        for is_late in [false, true] {
            let mut l = Local::default();
            put(&mut l, service("", "web", &[])).unwrap();
            again(&mut l, own("c", "", udp("x")));
            let old = run(&l, "c").generation;
            if is_late {
                next(&mut l, udp("x"));
            }
            let before = l.check("c").map(|c| (c.status(), c.output().to_owned()));
            let (statuses, outputs) = after(&mut l, old, Status::Passing, "late");
            assert!(outputs.is_empty());
            assert_eq!(statuses.is_empty(), is_late, "{name}");
            let now = l.check("c").map(|c| (c.status(), c.output().to_owned()));
            assert_eq!(now == before, is_late, "{name}");
        }
    }
}

// req: CHK-001 (checks.md §9, §10)
#[test]
fn a_result_goes_through_the_thresholds() {
    let mut l = Local::default();
    let def = json!({"UDP": "x", "Interval": "5s", "FailuresBeforeCritical": 2});
    l.register(own("c", "", def), false, Source::Api, ALL, at(0))
        .unwrap();
    let id = run(&l, "c").generation;
    let is_over = |l: &Local| {
        let since = l.check("c").unwrap().critical;
        since.is_over(Duration::ZERO, at(1).monotonic)
    };
    let (statuses, outputs) = after(&mut l, id, Status::Passing, "a");
    assert!(statuses.urgent && statuses.checks.len() == 1 && outputs.is_empty());
    let (statuses, outputs) = after(&mut l, id, Status::Passing, "b");
    assert!(statuses.is_empty() && outputs.checks.len() == 1 && !outputs.urgent);
    // The first failure is held back, but it counts.
    let (statuses, outputs) = after(&mut l, id, Status::Critical, "x");
    assert!(statuses.is_empty() && outputs.is_empty() && !is_over(&l));
    assert_eq!(state(&l, "c"), (Status::Passing, "b"));
    let (statuses, _) = after(&mut l, id, Status::Critical, "x");
    assert!(statuses.urgent && is_over(&l));
    assert_eq!(state(&l, "c"), (Status::Critical, "x"));
    // Of one batch: an output and then a status are a new status.
    let ended = |status, output: &str| Ended {
        key: "c".to_owned(),
        generation: id,
        state: State {
            status,
            output: output.to_owned(),
        },
    };
    let batch = vec![
        ended(Status::Critical, "y"),
        ended(Status::Passing, "z"),
        ended(Status::Passing, "z"),
    ];
    let (statuses, outputs) = l.apply(batch, at(2));
    assert_eq!((statuses.checks.len(), outputs.checks.len()), (1, 0));
    assert!(!is_over(&l));
    // Without room the status counts all the same.
    l.size = SIZE_MAX;
    after(&mut l, id, Status::Critical, "x");
    after(&mut l, id, Status::Critical, "x");
    // It is as long as the one before.
    assert_eq!(state(&l, "c"), (Status::Critical, "x"));
    after(&mut l, id, Status::Critical, "long");
    assert_eq!(state(&l, "c"), (Status::Critical, ""));
    assert_eq!(l.size, SIZE_MAX - 1);
}

// req: CHK-001
#[test]
fn steps_do_not_grow_with_the_checks() {
    let mut l = Local::default();
    for i in 0..1_000 {
        put(&mut l, check(&format!("t{i}"), "")).unwrap();
    }
    let def = own("c", "", json!({"UDP": "x", "Interval": "5s"}));
    l.register(def, false, Source::Api, ALL, at(0)).unwrap();
    l.set_status("t7", Status::Passing, "", at(5)).unwrap();
    let looks = LOOKS.get();
    let id = run(&l, "c").generation;
    let counted = copies(|| {
        after(&mut l, id, Status::Passing, "");
        assert!(l.expire(at(29)).is_empty());
    });
    assert_eq!((LOOKS.get() - looks, counted), (1, 0));
    assert_eq!(l.next_expiry(), Some(at(30).monotonic));
    assert_eq!(l.expire(at(30)).checks.len(), 999);
    assert_eq!(l.next_expiry(), Some(at(35).monotonic));
    assert_eq!(l.expire(at(35)).checks.len(), 1);
    assert_eq!((l.next_expiry(), LOOKS.get() - looks), (None, 1_001));
    // One that looks the same afterwards is over too, or the agent would look again and again.
    put(&mut l, check("t0", "")).unwrap();
    assert_eq!(l.next_expiry(), Some(at(30).monotonic));
    assert!(l.expire(at(30)).is_empty());
    assert_eq!(l.next_expiry(), None);
    l.deregister_check("t1").unwrap();
}
