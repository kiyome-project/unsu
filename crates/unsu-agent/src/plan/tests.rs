use std::collections::BTreeSet;

use proptest::prelude::*;
use unsu_checks::Status;
use unsu_structs::{NodeServiceList, ServiceAddress, ServiceDefinition, ServicePort};

use super::*;
use crate::local::tests::{SCANS, at, check, copies, put, service, ttl};
use crate::{Scripts, Source, Target};

const ID: &str = "00000000-0000-4000-8000-0000000000aa";

fn own() -> Own {
    let map = |k: &str, v: &str| IndexMap::from([(k.to_owned(), v.to_owned())]);
    Own {
        name: "n1".into(),
        id: ID.into(),
        address: "10.0.0.1".into(),
        meta: map("consul-version", "2.1.1"),
        tagged_addresses: map("lan", "10.0.0.1"),
    }
}

/// Two services, one with `EnableTagOverride`, three checks.
fn local() -> Local {
    let mut l = Local::default();
    let web = ServiceDefinition {
        tags: Some(vec!["a".into(), "b".into()]),
        port: 80,
        address: "192.0.2.1".into(),
        meta: Some([("k".to_owned(), "v".to_owned())].into_iter().collect()),
        ..service("web", "web", &["web-1", "web-2"])
    };
    put(&mut l, web).unwrap();
    let over = ServiceDefinition {
        tags: Some(vec!["own".into()]),
        enable_tag_override: true,
        ..service("over", "over", &[])
    };
    put(&mut l, over).unwrap();
    put(&mut l, check("of-node", "")).unwrap();
    l
}

/// What the leader writes for a server.
fn of_leader(r: &mut Remote) {
    r.services.push(NodeService {
        id: CONSUL.into(),
        service: CONSUL.into(),
        port: 8300,
        ..NodeService::default()
    });
    r.checks.push(HealthCheck {
        check_id: SERF_HEALTH.into(),
        name: "Serf Health Status".into(),
        node: "n1".into(),
        status: "passing".into(),
        ..HealthCheck::default()
    });
}

fn nothing() -> Remote {
    Remote {
        node: None,
        services: vec![],
        checks: vec![],
    }
}

/// A leader's catalog after `op` (rpc.md §5.1, server.md §5.6).
fn apply(r: &mut Remote, op: &Op, local: &Local, own: &Own) {
    match op {
        Op::Node => {
            r.node = Some(Node {
                node: own.name.clone(),
                id: own.id.clone(),
                meta: Some(own.meta.clone()),
                tagged_addresses: Some(own.tagged_addresses.clone()),
                modify_index: 7,
                ..Node::default()
            });
        }
        Op::Put { service, checks } => {
            assert!(service.is_some() || checks.len() == 1);
            if let Some(id) = service {
                let mut s = local.sent_service(id).unwrap();
                s.modify_index = 7;
                if let Some(ports) = ports(&s) {
                    assert_eq!(s.port, 0);
                    s.port = ports.iter().find(|p| p.default).unwrap().port;
                }
                r.services.retain(|o| !folds_equal(&o.id, id));
                r.services.push(s);
            }
            for id in checks {
                let mut c = local.sent_check(id, "N1").unwrap();
                c.create_index = 7;
                if !c.service_id.is_empty() {
                    let s = r.services.iter().find(|s| s.id == c.service_id);
                    let s = s.expect("the catalog knows the service in this spelling");
                    c.service_name.clone_from(&s.service);
                    c.service_tags.clone_from(&s.tags);
                }
                r.checks.retain(|o| !folds_equal(&o.check_id, id));
                r.checks.push(c);
            }
        }
        Op::DropService(id) => {
            r.services.retain(|s| !folds_equal(&s.id, id));
            r.checks.retain(|c| !folds_equal(&c.service_id, id));
        }
        Op::DropCheck(id) => {
            let before = r.checks.len();
            r.checks.retain(|c| !folds_equal(&c.check_id, id));
            assert!(r.checks.len() < before, "{id} is there");
        }
    }
}

/// The catalog that agrees with [`local`], with what the leader writes.
fn synced(l: &Local) -> Remote {
    let mut r = nothing();
    of_leader(&mut r);
    r.node = Some(Node::default());
    for op in plan(l, &r, &own()) {
        apply(&mut r, &op, l, &own());
    }
    r
}

fn put_op(service: Option<&str>, checks: &[&str]) -> Op {
    Op::Put {
        service: service.map(ToOwned::to_owned),
        checks: checks.iter().map(|c| (*c).to_owned()).collect(),
    }
}

/// The plan while no output waits.
fn plan(local: &Local, remote: &Remote, own: &Own) -> Vec<Op> {
    super::plan(local, remote, own, &BTreeSet::new())
}

// req: CHK-001, AE-003
#[test]
fn an_output_that_waits_is_not_sent() {
    let l = local();
    let mut r = synced(&l);
    let waits = BTreeSet::from(["web-1".to_owned()]);
    one(&mut r).output = "old".into();
    assert_eq!(super::plan(&l, &r, &own(), &waits), []);
    // Any other difference sends the check, with its new output.
    one(&mut r).notes = "x".into();
    let ops = super::plan(&l, &r, &own(), &waits);
    assert_eq!(ops, [put_op(None, &["web-1"])]);
}

// req: AE-003
#[test]
fn a_new_node_gets_all_and_then_nothing() {
    let l = local();
    let mut r = nothing();
    let ops = plan(&l, &r, &own());
    let expected = [
        Op::Node,
        put_op(Some("over"), &[]),
        put_op(Some("web"), &["web-1", "web-2"]),
        put_op(None, &["of-node"]),
    ];
    assert_eq!(ops, expected);
    for op in &ops {
        apply(&mut r, op, &l, &own());
    }
    assert_eq!(plan(&l, &r, &own()), []);
    of_leader(&mut r);
    assert_eq!(plan(&l, &r, &own()), []);
}

type Of<T> = fn(&mut T);
type Row = (&'static str, Of<Remote>, Vec<Op>);

fn web(r: &mut Remote) -> &mut NodeService {
    r.services.iter_mut().find(|s| s.id == "web").unwrap()
}

fn one(r: &mut Remote) -> &mut HealthCheck {
    r.checks.iter_mut().find(|c| c.check_id == "web-1").unwrap()
}

fn foreign(id: &str, name: &str) -> NodeService {
    NodeService {
        id: id.into(),
        service: name.into(),
        ..NodeService::default()
    }
}

fn foreign_check(id: &str, service: &str) -> HealthCheck {
    HealthCheck {
        check_id: id.into(),
        node: "n1".into(),
        service_id: service.into(),
        ..HealthCheck::default()
    }
}

// req: AE-001, AE-003
#[test]
#[allow(clippy::too_many_lines, reason = "a table")]
fn each_difference_has_its_request() {
    let service = || vec![put_op(Some("web"), &[])];
    let check = || vec![put_op(None, &["web-1"])];
    let none = Vec::new;
    // agent.md §3 (A2), in its order; ruling: M9-Q9
    let rows: Vec<Row> = vec![
        (
            "a foreign service with a check",
            |r| {
                r.services.push(foreign("Foreign", "f"));
                r.checks.push(foreign_check("f", "foreign"));
            },
            vec![Op::DropService("Foreign".into())],
        ),
        (
            "a foreign check of the node, one on an own service",
            |r| {
                r.checks.push(foreign_check("F", ""));
                r.checks.push(foreign_check("g", "web"));
            },
            vec![Op::DropCheck("F".into()), Op::DropCheck("g".into())],
        ),
        (
            "a service gone, with its checks",
            |r| {
                r.services.retain(|s| s.id != "web");
                r.checks.retain(|c| c.service_id != "web");
            },
            vec![put_op(Some("web"), &["web-1", "web-2"])],
        ),
        (
            "a check gone",
            |r| r.checks.retain(|c| c.check_id != "web-1"),
            check(),
        ),
        (
            "tags",
            |r| web(r).tags = Some(vec!["b".into(), "a".into()]),
            service(),
        ),
        ("port", |r| web(r).port = 9, service()),
        ("meta", |r| web(r).meta = None, service()),
        ("address", |r| web(r).address = String::new(), service()),
        ("name", |r| web(r).service = "Web".into(), service()),
        ("weights", |r| web(r).weights = None, service()),
        (
            "tagged addresses",
            |r| web(r).tagged_addresses = None,
            service(),
        ),
        ("override", |r| web(r).enable_tag_override = true, service()),
        ("spelling", |r| web(r).id = "WEB".into(), service()),
        (
            "tags of a service with EnableTagOverride",
            |r| r.services.iter_mut().find(|s| s.id == "over").unwrap().tags = None,
            none(),
        ),
        ("status", |r| one(r).status = "passing".into(), check()),
        ("output", |r| one(r).output = "x".into(), check()),
        ("notes", |r| one(r).notes = "x".into(), check()),
        ("name of a check", |r| one(r).name = "x".into(), check()),
        ("tags of a check", |r| one(r).service_tags = None, check()),
        (
            "spelling of the node",
            |r| one(r).node = "N1".into(),
            none(),
        ),
        (
            "node meta",
            |r| {
                let meta = &mut r.node.as_mut().unwrap().meta;
                meta.as_mut()
                    .unwrap()
                    .insert("foreign".into(), "yes".into());
            },
            vec![Op::Node],
        ),
        (
            "tagged addresses of the node",
            |r| r.node.as_mut().unwrap().tagged_addresses = None,
            vec![Op::Node],
        ),
        (
            "no node ID",
            |r| r.node.as_mut().unwrap().id = String::new(),
            vec![Op::Node],
        ),
        (
            "a node ID in capitals",
            |r| r.node.as_mut().unwrap().id = ID.to_uppercase(),
            none(),
        ),
        (
            "address of the node",
            |r| r.node.as_mut().unwrap().address = "x".into(),
            none(),
        ),
        (
            "the service `consul` and serfHealth, changed or in other case",
            |r| {
                r.services.retain(|s| s.id != CONSUL);
                r.checks.retain(|c| c.check_id != SERF_HEALTH);
                r.services.push(foreign("Consul", "other"));
                r.checks.push(foreign_check("SERFHEALTH", ""));
            },
            none(),
        ),
        (
            "a check on `consul`, and another ID with that name",
            |r| {
                r.checks.push(foreign_check("c", CONSUL));
                r.services.push(foreign("consul-2", CONSUL));
            },
            vec![
                Op::DropService("consul-2".into()),
                Op::DropCheck("c".into()),
            ],
        ),
        (
            "an own check on a foreign service",
            |r| {
                r.services.push(foreign("f", "f"));
                one(r).service_id = "f".into();
            },
            vec![put_op(None, &["web-1"]), Op::DropService("f".into())],
        ),
        (
            "the address of the mesh",
            |r| {
                let address = ServiceAddress {
                    address: "240.0.0.1".into(),
                    port: 80,
                };
                let tagged = web(r).tagged_addresses.as_mut().unwrap();
                tagged.insert("consul-virtual".into(), address);
            },
            none(),
        ),
    ];
    let l = local();
    for (what, change, expected) in rows {
        let mut r = synced(&l);
        assert_eq!(plan(&l, &r, &own()), [], "{what}");
        change(&mut r);
        let ops = plan(&l, &r, &own());
        assert_eq!(ops, expected, "{what}");
        for op in &ops {
            apply(&mut r, op, &l, &own());
        }
        assert_eq!(plan(&l, &r, &own()), [], "{what}, after it");
    }
}

// req: AE-003
#[test]
fn another_agent_with_this_name_loses_nothing() {
    let l = local();
    let mut r = synced(&l);
    r.services.push(foreign("theirs", "theirs"));
    r.node.as_mut().unwrap().id = "00000000-0000-4000-8000-0000000000bb".into();
    assert_eq!(plan(&l, &r, &own()), [Op::Node]);
    assert_eq!(plan(&Local::default(), &r, &own()), [Op::Node]);
}

// req: AE-003
#[test]
fn a_check_without_its_service_is_left_as_it_is() {
    let l = local();
    let mut r = synced(&l);
    let orphan = l.check("web-1").unwrap().clone();
    // Before the files are read.
    let l = Local::restore(crate::Saved {
        checks: vec![orphan],
        ..crate::Saved::default()
    });
    r.services.retain(|s| s.id == CONSUL);
    r.checks.retain(|c| c.check_id == "web-1");
    assert_eq!(plan(&l, &r, &own()), []);
}

// req: AE-002
#[test]
fn tags_of_the_catalog_are_taken_over() {
    let mut l = local();
    let mut r = synced(&l);
    for s in &mut r.services {
        s.tags = Some(vec!["theirs".into()]);
        if s.id == "over" {
            s.port = 9;
        }
    }
    let other = Own {
        id: "00000000-0000-4000-8000-0000000000bb".into(),
        ..own()
    };
    assert!(l.adopt_tags(&r, &other).is_empty());
    let change = l.adopt_tags(&r, &own());
    assert!(!change.urgent);
    let changed: Vec<_> = change.services.keys().collect();
    assert_eq!(changed, ["over"]);
    // agent.md §3: the agent's port and the catalog's tags.
    let sent = l.sent_service("over").unwrap();
    assert_eq!((sent.port, sent.tags), (0, Some(vec!["theirs".into()])));
    assert!(l.adopt_tags(&r, &own()).is_empty());
    let ops = plan(&l, &r, &own());
    assert_eq!(ops, [put_op(Some("over"), &[]), put_op(Some("web"), &[])]);
}

// req: AE-001
#[test]
fn what_is_removed_is_named_as_the_catalog_has_it() {
    let mut r = nothing();
    for id in ["a", "b"] {
        r.services.push(NodeService {
            id: id.into(),
            service: format!("service-{id}"),
            ..NodeService::default()
        });
        r.checks.push(HealthCheck {
            check_id: id.into(),
            name: format!("check-{id}"),
            ..HealthCheck::default()
        });
    }
    assert_eq!(r.name_of(&Op::DropService("b".into())), "service-b");
    assert_eq!(r.name_of(&Op::DropCheck("b".into())), "check-b");
    assert_eq!(r.name_of(&Op::DropCheck("c".into())), "");
}

// req: AE-001, AE-002
#[test]
fn tags_that_find_no_room_are_not_taken_over() {
    let mut l = Local::default();
    for id in ["a", "b", "c"] {
        let mut def = service(id, id, &[]);
        def.enable_tag_override = true;
        put(&mut l, def).unwrap();
    }
    let mut r = synced(&l);
    let tag = |len| Some(vec!["t".repeat(len)]);
    for (id, len) in [
        ("a", crate::SIZE_MAX / 2),
        ("b", crate::SIZE_MAX / 2),
        ("c", 1),
    ] {
        let s = r.services.iter_mut().find(|s| s.id == id).unwrap();
        s.tags = tag(len);
    }
    // With only one subscriber, `tracing` asks the thread that logs first, which can be that of
    // another test, whether anybody wants the line, and keeps the answer.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let file = tempfile::NamedTempFile::new().unwrap();
    let log = tracing_subscriber::fmt()
        .with_writer(file.reopen().unwrap())
        .finish();
    let lines = || {
        let log = std::fs::read_to_string(file.path()).unwrap();
        log.matches("tags of the catalog").count()
    };
    let change = tracing::subscriber::with_default(log, || {
        let change = l.adopt_tags(&r, &own());
        assert_eq!(lines(), 1);
        assert!(l.adopt_tags(&r, &own()).is_empty());
        assert_eq!(lines(), 1);
        change
    });
    let changed: Vec<_> = change.services.keys().collect();
    assert_eq!(changed, ["a", "c"]);
    assert_eq!(l.sent_service("b").unwrap().tags, None);
    // The catalog keeps them.
    assert_eq!(plan(&l, &r, &own()), []);
}

// req: AE-001, AE-002
#[test]
fn tags_are_taken_over_up_to_the_limit() {
    let mut l = Local::default();
    let mut def = service("a", "a", &[]);
    def.enable_tag_override = true;
    put(&mut l, def).unwrap();
    let mut r = synced(&l);
    let mut adopt = |l: &mut Local, len| {
        let a = r.services.iter_mut().find(|s| s.id == "a").unwrap();
        a.tags = Some(vec!["t".repeat(len)]);
        !l.adopt_tags(&r, &own()).is_empty()
    };
    assert!(adopt(&mut l, 100_000));
    let most = 100_000 + crate::SIZE_MAX - l.size;
    assert!(!adopt(&mut l, most + 1));
    assert!(adopt(&mut l, most));
    assert_eq!(l.size, crate::SIZE_MAX);
}

// req: AE-001, AE-002 (ruling M9-Q18)
#[test]
fn many_tags_of_the_catalog_for_many_checks_are_little_work() {
    let mut l = Local::default();
    let mut def = service("web", "web", &[]);
    def.enable_tag_override = true;
    def.checks = Some(vec![ttl(""); 5_000]);
    put(&mut l, def).unwrap();
    let mut r = synced(&l);
    let web = r.services.iter_mut().find(|s| s.id == "web").unwrap();
    web.tags = Some(vec!["a".to_owned(); 32_000]);
    let work = copies(|| assert!(l.adopt_tags(&r, &own()).is_empty()));
    assert!(work < 10, "{work}");
}

// req: AE-001, AE-002 (ruling M9-Q20)
#[test]
fn tags_without_room_are_tried_again_after_a_change_only() {
    let mut l = Local::default();
    for id in ["a", "b"] {
        let mut def = service(id, id, &[]);
        def.enable_tag_override = true;
        put(&mut l, def).unwrap();
    }
    let mut full = service("full", "full", &[]);
    full.tags = Some(vec!["t".repeat(crate::SIZE_MAX - 100_000)]);
    put(&mut l, full).unwrap();
    put(&mut l, check("c", "")).unwrap();
    let mut r = synced(&l);
    let tag = |r: &mut Remote, id: &str, len| {
        let s = r.services.iter_mut().find(|s| s.id == id).unwrap();
        s.tags = Some(vec!["t".repeat(len)]);
    };
    // Those of `a` are taken over, and leave less room.
    tag(&mut r, "a", 10);
    tag(&mut r, "b", 200_000);
    assert!(!l.adopt_tags(&r, &own()).is_empty());
    assert_eq!(copies(|| drop(l.adopt_tags(&r, &own()))), 2);
    let again = |l: &mut Local, r: &Remote| copies(|| assert!(l.adopt_tags(r, &own()).is_empty()));
    assert_eq!(again(&mut l, &r), 0);
    // A beat without news is no change, a longer output is one; so are other tags.
    let beat = |l: &mut Local, output| {
        l.set_status("c", Status::Passing, output, at(0)).unwrap();
    };
    beat(&mut l, "one");
    assert_eq!((again(&mut l, &r), again(&mut l, &r)), (2, 0));
    beat(&mut l, "two");
    assert_eq!(again(&mut l, &r), 0);
    tag(&mut r, "b", 200_001);
    assert_eq!((again(&mut l, &r), again(&mut l, &r)), (2, 0));
    // Nor are they lost when there is room.
    l.deregister("full").unwrap();
    assert!(!l.adopt_tags(&r, &own()).is_empty());
    assert_eq!(l.sent_service("b").unwrap().tags.unwrap()[0].len(), 200_001);
}

// req: AE-002 (ruling M9-Q20)
#[test]
fn more_tags_than_a_write_takes_are_not_taken_over() {
    let mut l = Local::default();
    let mut def = service("a", "a", &[]);
    def.enable_tag_override = true;
    put(&mut l, def).unwrap();
    let mut r = synced(&l);
    let there = r.services.iter_mut().find(|s| s.id == "a").unwrap();
    there.tags = Some(vec!["a".to_owned(); 40_000]);
    assert!(l.adopt_tags(&r, &own()).is_empty());
    assert_eq!(plan(&l, &r, &own()), []);
}

// req: AE-002 (ruling M9-Q20)
#[test]
fn the_checks_are_gone_through_once_for_the_tags() {
    // 2 000 services with other tags beside 2 000 checks.
    const MANY: usize = 2_000;
    let mut l = Local::default();
    let mut def = service("web", "web", &[]);
    def.checks = Some(vec![ttl(""); MANY]);
    put(&mut l, def).unwrap();
    for i in 0..MANY {
        let mut def = service(&i.to_string(), "s", &[]);
        def.enable_tag_override = true;
        put(&mut l, def).unwrap();
    }
    let mut r = synced(&l);
    for s in &mut r.services {
        s.tags = Some(vec!["theirs".into()]);
    }
    let before = SCANS.get();
    assert_eq!(l.adopt_tags(&r, &own()).services.len(), MANY);
    assert_eq!(SCANS.get() - before, 1);
}

// req: AE-003
#[test]
fn ports_are_not_sent_again_and_again() {
    let mut l = Local::default();
    let port = |name: &str, port, default| ServicePort {
        name: name.into(),
        port,
        default,
    };
    let def = |ports| ServiceDefinition {
        ports: Some(ports),
        ..service("web", "web", &[])
    };
    put(&mut l, def(vec![port("a", 80, true)])).unwrap();
    let r = synced(&l);
    assert_eq!(web(&mut synced(&l)).port, 80);
    assert_eq!(plan(&l, &r, &own()), []);
    put(&mut l, def(vec![port("a", 81, true)])).unwrap();
    assert_eq!(plan(&l, &r, &own()), [put_op(Some("web"), &[])]);
    put(&mut l, def(vec![])).unwrap();
    assert_eq!(plan(&l, &r, &own()), [put_op(Some("web"), &[])]);
    let r = synced(&l);
    assert_eq!(plan(&l, &r, &own()), []);
}

// req: AE-003
#[test]
fn only_whole_answers_are_read() {
    let node = |name: &str| {
        Some(Box::new(Node {
            node: name.into(),
            ..Node::default()
        }))
    };
    let services = || IndexedNodeServiceList {
        known_leader: true,
        node_services: NodeServiceList {
            node: node("N1"),
            services: Some(vec![foreign("a", "a")]),
        },
        ..IndexedNodeServiceList::default()
    };
    let checks = || IndexedHealthChecks {
        known_leader: true,
        health_checks: Some(vec![foreign_check("c", "")]),
        ..IndexedHealthChecks::default()
    };
    let read = |s, c| Remote::read("n1", s, c).err();
    assert_eq!(read(services(), checks()), None);

    let of_services: [(Of<IndexedNodeServiceList>, Unread); 5] = [
        (|s| s.known_leader = false, Unread::NoLeader),
        (|s| s.results_filtered_by_ac_ls = true, Unread::Filtered),
        (|s| s.not_modified = true, Unread::NotModified),
        (
            |s| s.node_services.node.as_mut().unwrap().node = "n2".into(),
            Unread::Mixed,
        ),
        (|s| s.node_services.node = None, Unread::Mixed),
    ];
    for (change, why) in of_services {
        let mut s = services();
        change(&mut s);
        assert_eq!(read(s, checks()), Some(why));
    }
    let of_checks: [(Of<IndexedHealthChecks>, Unread); 4] = [
        (|c| c.known_leader = false, Unread::NoLeader),
        (|c| c.results_filtered_by_ac_ls = true, Unread::Filtered),
        (|c| c.not_modified = true, Unread::NotModified),
        (
            |c| c.health_checks.as_mut().unwrap()[0].node = "n2".into(),
            Unread::Mixed,
        ),
    ];
    for (change, why) in of_checks {
        let mut c = checks();
        change(&mut c);
        assert_eq!(read(services(), c), Some(why));
    }
    // A node that is not there.
    let empty = IndexedNodeServiceList {
        known_leader: true,
        ..IndexedNodeServiceList::default()
    };
    let empty_checks = IndexedHealthChecks {
        known_leader: true,
        ..IndexedHealthChecks::default()
    };
    assert_eq!(read(empty.clone(), empty_checks), None);
    assert_eq!(read(empty, checks()), Some(Unread::Mixed));
}

/// A service or check of a small world: names that meet, and differ in case.
#[derive(Clone, Debug)]
enum Entry {
    Service {
        id: usize,
        tags: u8,
        port: i64,
        over: bool,
    },
    Check {
        id: usize,
        service: usize,
        passing: bool,
    },
    Maintenance {
        service: usize,
    },
}

const SERVICES: [&str; 6] = ["a", "A", "b", "c", "consul", "Consul"];
const CHECKS: [&str; 5] = ["x", "X", "y", "serfHealth", "service:a"];

fn entry() -> impl Strategy<Value = Entry> {
    prop_oneof![
        (0..6_usize, 0..3_u8, 0..3_i64, any::<bool>()).prop_map(|(id, tags, port, over)| {
            Entry::Service {
                id,
                tags,
                port,
                over,
            }
        }),
        (0..5_usize, 0..7_usize, any::<bool>()).prop_map(|(id, service, passing)| Entry::Check {
            id,
            service,
            passing
        }),
        (0..7_usize).prop_map(|service| Entry::Maintenance { service }),
    ]
}

/// What an agent makes of `entries`; what it refuses is not there.
fn agent(entries: &[Entry]) -> Local {
    let mut l = Local::default();
    for e in entries {
        match e {
            Entry::Service {
                id,
                tags,
                port,
                over,
            } => {
                let def = ServiceDefinition {
                    tags: Some((0..*tags).map(|t| t.to_string()).collect()),
                    port: *port,
                    enable_tag_override: *over,
                    ..service(SERVICES[*id], "name", &[])
                };
                let _ = l.register(def.into(), false, Source::Api, Scripts::default(), at(0));
            }
            Entry::Check {
                id,
                service,
                passing,
            } => {
                let of = SERVICES.get(*service).unwrap_or(&"");
                let _ = put(&mut l, check(CHECKS[*id], of));
                if *passing {
                    let _ = l.set_status(CHECKS[*id], Status::Passing, "ok", at(1));
                }
            }
            Entry::Maintenance { service } => {
                let of = SERVICES.get(*service);
                let of = of.map_or(Target::Node, |s| Target::Service(s));
                let _ = l.maintenance(of, None, true);
            }
        }
    }
    l
}

/// What somebody wrote to the catalog: any of it, also what an agent refuses.
fn catalog(entries: &[Entry]) -> Remote {
    let mut r = nothing();
    for e in entries {
        match e {
            Entry::Service {
                id,
                tags,
                port,
                over,
            } => {
                let s = NodeService {
                    tags: Some((0..*tags).map(|t| t.to_string()).collect()),
                    port: *port,
                    enable_tag_override: *over,
                    ..foreign(SERVICES[*id], "name")
                };
                r.services.retain(|o| !folds_equal(&o.id, &s.id));
                r.services.push(s);
            }
            Entry::Check { id, service, .. } => {
                let of = SERVICES.get(*service).unwrap_or(&"");
                let there = |s: &NodeService| s.id == *of;
                if of.is_empty() || r.services.iter().any(there) {
                    r.checks.retain(|o| !folds_equal(&o.check_id, CHECKS[*id]));
                    r.checks.push(foreign_check(CHECKS[*id], of));
                }
            }
            Entry::Maintenance { service } => {
                r.node = (*service > 1).then(Node::default);
            }
        }
    }
    if r.node.is_none() {
        return nothing();
    }
    r
}

fn of_servers(r: &Remote) -> (Vec<NodeService>, Vec<HealthCheck>) {
    let services = r.services.iter().filter(|s| fold(&s.id) == CONSUL);
    let checks = r.checks.iter();
    let checks = checks.filter(|c| folds_equal(&c.check_id, SERF_HEALTH));
    (services.cloned().collect(), checks.cloned().collect())
}

proptest! {
    // req: AE-003
    #[test]
    fn after_its_operations_there_is_nothing_to_do(
        mine in proptest::collection::vec(entry(), 0..12),
        theirs in proptest::collection::vec(entry(), 0..12),
    ) {
        let mut local = agent(&mine);
        let mut remote = catalog(&theirs);
        let servers = of_servers(&remote);
        local.adopt_tags(&remote, &own());
        let ops = plan(&local, &remote, &own());
        for op in &ops {
            apply(&mut remote, op, &local, &own());
        }
        prop_assert_eq!(plan(&local, &remote, &own()), []);
        // serfHealth can hang on a foreign service, and goes with it.
        let after = of_servers(&remote);
        prop_assert_eq!(&after.0, &servers.0);
        let of_node = |all: &[HealthCheck]| -> Vec<_> {
            all.iter().filter(|c| c.service_id.is_empty()).cloned().collect()
        };
        prop_assert_eq!(of_node(&after.1), of_node(&servers.1));
        // Nothing of its own is ever removed.
        for op in &ops {
            match op {
                Op::DropService(id) => prop_assert!(local.service(id).is_none()),
                Op::DropCheck(id) => prop_assert!(local.check(id).is_none()),
                _ => {}
            }
        }
    }
}
