use std::collections::BTreeMap;

use serde_json::{Value, json};
use unsu_checks::Status::{Critical, Passing, Warning};
use unsu_structs::{NodeService, NodeServices};

use super::*;
use crate::local::tests::{ALL, ROUNDS, SCANS, at, check, def_of, own, service};
use crate::local::{Last, Saved, Service};
use crate::{Change, Definition, Ended, Scripts, Source};

const NONE: &str = "No checks found.";
const WELL: &str = "All checks passing.";

/// Registers `def` at `secs` as the agent does.
fn put(l: &mut Local, def: impl Into<Definition>, secs: i64) -> Change {
    let mut change = l
        .register(def.into(), false, Source::Api, ALL, at(secs))
        .unwrap();
    l.follow_aliases(&mut change, at(secs));
    change
}

fn beat(l: &mut Local, check: &str, status: Status, output: &str, secs: i64) -> Change {
    let mut change = l.set_status(check, status, output, at(secs)).unwrap();
    l.follow_aliases(&mut change, at(secs));
    change
}

fn shows(l: &Local, check: &str) -> (Status, String) {
    let check = l.check(check).unwrap();
    (check.status(), check.output().to_owned())
}

/// What the alias of a check with `name` shows, which says `output`.
fn fails(name: &str, output: &str) -> String {
    format!("Aliased check {name:?} failing: {output}")
}

/// A service `name` of its own with the alias `id`.
fn holder(name: &str, id: &str, alias: Value) -> Definition {
    let mut def = service("", name, &[]);
    let mut alias = def_of(alias);
    (alias.check_id, alias.name) = (id.to_owned(), id.to_owned());
    def.checks = Some(vec![alias]);
    def.into()
}

// req: CHK-001 (checks.md §8)
#[test]
fn aliases_of_services_as_recorded() {
    let log = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/server/m11/logs/c1alias-1.txt"
    );
    let log = std::fs::read_to_string(log).unwrap();
    let mut l = Local::default();
    for line in log.lines() {
        let line = line.trim_start().split_once(' ').unwrap().1.trim_start();
        let sent = line.strip_prefix("a1: PUT /v1/agent/service/register ");
        if let Some((body, "200")) = sent.and_then(|s| s.rsplit_once(" -> ")) {
            let mut body: Value = serde_json::from_str(body).unwrap();
            let text = |key: &str| body[key].as_str().unwrap_or_default().to_owned();
            let mut def = service(&text("ID"), &text("Name"), &[]);
            let mut checks = body["Checks"]
                .take()
                .as_array()
                .cloned()
                .unwrap_or_default();
            if body["Check"].is_object() {
                checks.push(body["Check"].take());
            }
            def.checks = Some(checks.into_iter().map(def_of).collect());
            put(&mut l, def, 0);
        }
        if line.starts_with("=== w1 warning") {
            break;
        }
    }
    // The first round of what the agent shows, but for those of a node.
    let mut rows = 0;
    for line in log
        .lines()
        .filter(|l| l.contains(" 34.164    a1, check al-"))
    {
        let line = line.split_once("check ").unwrap().1;
        let (id, rest) = line.split_once(": ").unwrap();
        let (status, rest) = rest.split_once(" '").unwrap();
        let output = rest.split_once("' type").unwrap().0;
        if node_of(l.check(id).unwrap()).is_some() {
            continue;
        }
        rows += 1;
        let want = if id == "al-own" {
            // It does not see itself (ruling M11-Q3).
            (Passing, NONE.to_owned())
        } else {
            (Status::parse(status).unwrap(), output.to_owned())
        };
        assert!(shows(&l, id) == want, "{id}: {:?}", shows(&l, id));
    }
    assert_eq!(rows, 8);
    // What follows there.
    let al_web = |l: &Local| shows(l, "al-web");
    let change = beat(&mut l, "w1", Warning, "", 1);
    assert!(change.urgent && change.checks.contains_key("al-web"));
    assert_eq!(al_web(&l), (Warning, fails("first", "")));
    beat(&mut l, "w2", Critical, "bad", 1);
    assert_eq!(al_web(&l), (Critical, fails("second", "bad")));
    // Without the output of the other alias (ruling M11-Q3).
    assert_eq!(shows(&l, "al-of-alias"), (Critical, fails("al-web", "")));
    beat(&mut l, "w1", Critical, "", 1);
    assert_eq!(al_web(&l), (Critical, fails("first", "")));
    beat(&mut l, "w1", Passing, "", 1);
    // A new note alone does nothing.
    let change = beat(&mut l, "w2", Critical, "worse", 1);
    assert_eq!(change.checks.len(), 1);
    assert_eq!(al_web(&l), (Critical, fails("second", "bad")));
    beat(&mut l, "w2", Passing, "", 1);
    assert_eq!(al_web(&l), (Passing, WELL.to_owned()));
    // A check of the node counts at once, and is gone at once (ruling M11-Q15).
    let of_node = own("n1", "", json!({"TTL": "300s", "Name": "of the node"}));
    put(&mut l, of_node, 1);
    assert_eq!(al_web(&l), (Critical, fails("n1", "")));
    let mut gone = l.deregister_check("n1").unwrap();
    l.follow_aliases(&mut gone, at(1));
    assert_eq!(al_web(&l), (Passing, WELL.to_owned()));
    let mut gone = l.deregister("web1").unwrap();
    l.follow_aliases(&mut gone, at(1));
    let none = "Service web1 could not be found on node ".to_owned();
    assert_eq!(al_web(&l), (Critical, none));
}

fn of_node(name: &str, service: &str, status: &str, kind: &str) -> HealthCheck {
    HealthCheck {
        check_id: name.to_owned(),
        name: name.to_owned(),
        service_id: service.to_owned(),
        status: status.to_owned(),
        output: "why".to_owned(),
        r#type: kind.to_owned(),
        ..HealthCheck::default()
    }
}

// req: CHK-001 (checks.md §8; rulings M11-Q3 and M11-Q15)
#[test]
fn aliases_of_nodes() {
    let mut l = Local::default();
    for (id, alias) in [
        ("node", json!({"AliasNode": "A2"})),
        ("far", json!({"AliasNode": "a2", "AliasService": "Far"})),
        ("none", json!({"AliasNode": "a2", "AliasService": "nope"})),
        ("other", json!({"AliasNode": "a3"})),
        ("here", json!({"AliasService": "far"})),
    ] {
        put(&mut l, own(id, "", alias), 0);
    }
    assert_eq!(
        l.alias_nodes().into_keys().collect::<Vec<_>>(),
        ["a2", "a3"]
    );
    let mut see = |checks: Vec<HealthCheck>, services: Option<Option<&[&str]>>, is_own| {
        let services = services.map(|ids| IndexedNodeServices {
            node_services: ids.map(|ids| {
                let all = ids.iter().map(|id| ((*id).to_owned(), None::<NodeService>));
                Box::new(NodeServices {
                    services: Some(all.collect()),
                    ..NodeServices::default()
                })
            }),
            ..IndexedNodeServices::default()
        });
        let node = Node {
            name: "a2".to_owned(),
            checks,
            services,
        };
        l.own = if is_own { "a2" } else { "a1" }.to_owned();
        l.see_node("a2", &Ok(node), at(1));
        ["node", "far", "none"].map(|id| shows(&l, id))
    };
    let well = (Passing, WELL.to_owned());
    let none = (
        Critical,
        "Service nope could not be found on node a2".to_owned(),
    );
    let (serf, far) = (of_node("serfHealth", "", "passing", ""), |status| {
        of_node("f1", "far", status, "ttl")
    });
    let there = Some(Some(&["far"][..]));
    let all = vec![far("passing"), serf.clone()];
    let got = see(all.clone(), there, false);
    assert_eq!(got, [well.clone(), well.clone(), none.clone()]);
    // Nobody asked for the services: nothing is known of the one without checks.
    let got = see(all, None, false);
    assert_eq!(got[2], none);
    // It is not needed for one with checks.
    let far_warns = (Warning, fails("f1", "why"));
    let got = see(vec![far("warning"), serf.clone()], None, false);
    assert_eq!(got[..2], [well.clone(), far_warns]);
    let got = see(vec![far("warning"), serf.clone()], there, false);
    assert_eq!(got[..2], [well.clone(), (Warning, fails("f1", "why"))]);
    let dead = of_node("serfHealth", "", "critical", "");
    let dead = see(vec![far("warning"), dead], there, false);
    let fail = (Critical, fails("serfHealth", "why"));
    assert_eq!(dead[..2], [fail.clone(), fail]);
    // It has the service, which has no check.
    let got = see(vec![serf.clone()], there, false);
    assert_eq!(got[1], well);
    let got = see(vec![], there, false);
    assert_eq!(
        got[..2],
        [(Passing, NONE.to_owned()), (Passing, NONE.to_owned())]
    );
    let gone = (Critical, "Node a2 could not be found".to_owned());
    assert_eq!(
        see(vec![], Some(None), false),
        [gone.clone(), gone.clone(), gone]
    );
    // On its own node a check of the node sees no alias that is one too, and so not itself either (ruling M11-Q20).
    let mine = |kind| {
        let mut far = of_node("far", "", "critical", kind);
        far.output = fails("x", "y");
        vec![of_node("Node", "", "critical", "alias"), far]
    };
    for kind in ["alias", ""] {
        let got = see(mine(kind), there, true);
        assert_eq!(got[0], (Passing, NONE.to_owned()));
        assert_eq!(got[1], (Passing, NONE.to_owned()));
    }
    let got = see(
        vec![of_node("node", "", "critical", "alias"), serf],
        there,
        true,
    );
    assert_eq!(got[0], well);

    let (statuses, outputs) = l.see_node("a2", &Err("No cluster leader".to_owned()), at(2));
    let text = "Failure checking aliased node or service: No cluster leader".to_owned();
    assert_eq!(shows(&l, "node"), (Critical, text));
    assert_eq!((statuses.checks.len(), outputs.checks.len()), (2, 1));
    assert!(statuses.urgent && !outputs.urgent);
    let needs = |id, checks: &[HealthCheck]| lacks(&l, "a2", l.check(id).unwrap(), checks);
    let some = [far("passing")];
    let who = ["node", "far", "none"];
    assert_eq!(who.map(|id| needs(id, &some)), [false, false, true]);
    assert_eq!(who.map(|id| needs(id, &[])), [true; 3]);
    // The others are not of this node.
    assert_eq!(shows(&l, "other"), (Critical, String::new()));
}

// req: CHK-001 (checks.md §8)
#[test]
fn aliases_of_another_agent_count_where_they_are_checks() {
    let mut l = Local::default();
    for (id, service) in [("node", ""), ("far", "far")] {
        let alias = json!({"AliasNode": "a2", "AliasService": service});
        put(&mut l, own(id, "", alias), 0);
    }
    let mut see = |of| {
        let node = Node {
            name: "a2".to_owned(),
            checks: vec![
                of_node("f1", "far", "passing", "ttl"),
                of_node("serfHealth", "", "passing", ""),
                of_node("al", of, "critical", "alias"),
            ],
            services: None,
        };
        l.see_node("a2", &Ok(node), at(1));
        ["node", "far"].map(|id| shows(&l, id).0)
    };
    assert_eq!(see("x"), [Passing; 2]);
    assert_eq!(see(""), [Critical; 2]);
}

// req: CHK-001 (ruling M11-Q3)
#[test]
fn an_alias_does_not_see_itself() {
    let mut l = Local::default();
    put(&mut l, service("", "web", &["w"]), 0);
    beat(&mut l, "w", Passing, "", 0);
    put(
        &mut l,
        own("on-own", "web", json!({"AliasService": "web"})),
        0,
    );
    assert_eq!(shows(&l, "on-own"), (Passing, WELL.to_owned()));
    put(
        &mut l,
        own("on-node", "", json!({"AliasService": "WEB"})),
        0,
    );
    for _ in 0..3 {
        beat(&mut l, "w", Critical, "bad", 1);
        // Of two that are critical the first by ID.
        assert_eq!(shows(&l, "on-own"), (Critical, fails("on-node", "")));
        assert_eq!(shows(&l, "on-node"), (Critical, fails("on-own", "")));
        // These two see each other, and would stay so without the first that goes.
        l.deregister_check("on-node").unwrap();
        beat(&mut l, "w", Passing, "", 1);
        assert_eq!(shows(&l, "on-own"), (Passing, WELL.to_owned()));
        put(
            &mut l,
            own(
                "on-node",
                "",
                json!({"AliasService": "WEB", "Status": "passing"}),
            ),
            1,
        );
    }
}

// req: CHK-001 (checks.md §8)
#[test]
fn one_that_fails_is_seen_behind_many_that_pass() {
    let mut l = Local::default();
    put(&mut l, service("", "web", &["a", "b", "c", "d"]), 0);
    for id in ["a", "b", "c"] {
        beat(&mut l, id, Passing, "", 0);
    }
    put(&mut l, own("z", "", json!({"AliasService": "web"})), 0);
    beat(&mut l, "d", Critical, "", 1);
    assert_eq!(shows(&l, "z").0, Critical);
    beat(&mut l, "d", Warning, "", 1);
    assert_eq!(shows(&l, "z").0, Warning);
    // And one of the node, also if the service has as many.
    put(&mut l, check("n", ""), 2);
    beat(&mut l, "n", Warning, "", 2);
    beat(&mut l, "d", Passing, "", 2);
    assert_eq!(shows(&l, "z"), (Warning, fails("n", "")));
    beat(&mut l, "d", Warning, "", 2);
    assert_eq!(shows(&l, "z").0, Warning);
}

// req: CHK-001 (ruling M11-Q3)
#[test]
fn an_alias_that_recovers_takes_those_that_see_it_along() {
    for home in ["web", ""] {
        let mut l = Local::default();
        put(&mut l, service("", "web", &["w"]), 0);
        put(&mut l, own("in", home, json!({"AliasService": "web"})), 0);
        put(
            &mut l,
            holder("more", "out", json!({"AliasService": "web"})),
            0,
        );
        for status in [Critical, Warning, Passing] {
            beat(&mut l, "w", status, "", 1);
            for alias in ["in", "out"] {
                assert_eq!(shows(&l, alias).0, status, "{home:?} {alias}");
            }
        }
    }
}

// req: CHK-001 (ruling M11-Q3)
#[test]
fn aliases_in_a_ring_come_to_rest() {
    for count in [2, 3, 100] {
        let mut l = Local::default();
        for i in 0..count {
            let of = format!("s{}", (i + 1) % count);
            let alias = json!({"AliasService": of, "Status": "passing"});
            put(&mut l, holder(&format!("s{i}"), &format!("a{i}"), alias), 0);
        }
        let all = |l: &Local| -> Vec<Status> {
            (0..count).map(|i| shows(l, &format!("a{i}")).0).collect()
        };
        // The first one saw no service for a moment, and now each holds the next one.
        assert!(all(&l).iter().all(|s| *s == Critical));
        // A way out: one of them goes, and all go back, whatever their order.
        l.deregister_check("a1").unwrap();
        put(&mut l, check("ttl", "s0"), 0);
        beat(&mut l, "ttl", Passing, "", 0);
        let well = (0..count).filter(|i| *i != 1);
        for i in well.clone() {
            assert_eq!(shows(&l, &format!("a{i}")).0, Passing, "{count} {i}");
        }
        // And a failure goes round as far as it reaches, in one step.
        let change = beat(&mut l, "ttl", Warning, "", 0);
        let reached = well.filter(|i| shows(&l, &format!("a{i}")).0 == Warning);
        assert_eq!(reached.count(), if count == 2 { 0 } else { count - 2 });
        assert!(change.checks.len() < count.max(2));
        for (_, check) in l.checks() {
            assert!(check.output().len() < 100);
        }
    }
}

// req: CHK-001 (ruling M11-Q20)
#[test]
fn a_new_alias_is_no_failure_for_others() {
    for [one, other] in [["a", "b"], ["b", "a"]] {
        let mut l = Local::default();
        for name in [one, other] {
            put(&mut l, service("", name, &[]), 0);
        }
        put(&mut l, own("first", one, json!({"AliasService": other})), 0);
        let second = json!({"AliasService": one});
        put(&mut l, own("second", other, second), 0);
        let both = |l: &Local| ["first", "second"].map(|id| shows(l, id).0);
        assert_eq!(both(&l), [Passing; 2], "{one}");
        // Nor is one that the servers have not been asked about yet, but what they say counts.
        put(&mut l, own("far", one, json!({"AliasNode": "a2"})), 0);
        assert_eq!(shows(&l, "far").0, Critical);
        let any = json!({"TTL": "10h", "Status": "passing"});
        put(&mut l, own("any", "", any), 0);
        assert_eq!(both(&l), [Passing; 2], "{one}");
        l.see_node("a2", &Err("x".to_owned()), at(1));
        l.follow_aliases(&mut Change::default(), at(1));
        assert_eq!(both(&l), [Critical; 2], "{one}");
        // The two hold each other from then on, as in Consul.
        l.deregister_check("far").unwrap();
        beat(&mut l, "any", Warning, "", 2);
        assert_eq!(both(&l), [Critical; 2], "{one}");
    }
}

// req: CHK-001 (ruling M11-Q20)
#[test]
fn a_new_alias_leaves_the_others_their_first_look() {
    let mut l = Local::default();
    l.own = "a1".to_owned();
    let of = |name: &str| json!({"AliasNode": "a1", "AliasService": name});
    put(&mut l, service("", "one", &[]), 0);
    put(&mut l, service("", "two", &[]), 0);
    put(&mut l, own("first", "one", of("two")), 0);
    put(&mut l, own("second", "two", of("one")), 0);
    let checks = || {
        let all = [("first", "one"), ("second", "two")];
        let all = all.map(|(id, service)| of_node(id, service, "critical", "alias"));
        all.to_vec()
    };
    // What the servers have of each is no result, so it is not enough.
    for id in ["first", "second"] {
        assert!(lacks(&l, "a1", l.check(id).unwrap(), &checks()), "{id}");
    }
    let ids = ["one", "two"].map(|id| (id.to_owned(), None::<NodeService>));
    let node = Node {
        name: "a1".to_owned(),
        checks: checks(),
        services: Some(IndexedNodeServices {
            node_services: Some(Box::new(NodeServices {
                services: Some(ids.into_iter().collect()),
                ..NodeServices::default()
            })),
            ..IndexedNodeServices::default()
        }),
    };
    l.see_node("a1", &Ok(node), at(1));
    for id in ["first", "second"] {
        assert_eq!(shows(&l, id), (Passing, NONE.to_owned()));
    }
}

// req: CHK-001, AGT-003 (ruling M11-Q20)
#[test]
fn a_restart_makes_no_result_of_a_new_alias() {
    let restarted = |l: &Local| {
        let check = |(_, c): (&String, &Check)| {
            let last = Last {
                state: State {
                    status: c.status(),
                    output: c.output().to_owned(),
                },
                expires: c.expires,
                service: c.service.clone(),
            };
            Check {
                kind: Kind::after_restart(&c.def, last, at(0)).unwrap(),
                ..c.clone()
            }
        };
        let saved = Saved {
            services: l.services().map(|(_, s)| Service::clone(s)).collect(),
            checks: l.checks().map(check).collect(),
            last: BTreeMap::new(),
        };
        let mut l = Local::restore(saved);
        let mut change = Change {
            urgent: true,
            ..Change::default()
        };
        l.follow_aliases(&mut change, at(0));
        l
    };
    let mut l = Local::default();
    for name in ["web", "front"] {
        put(&mut l, service("", name, &[]), 0);
    }
    put(&mut l, own("far", "web", json!({"AliasNode": "a2"})), 0);
    put(
        &mut l,
        own("near", "front", json!({"AliasService": "web"})),
        0,
    );
    let mut l = restarted(&l);
    assert_eq!(
        ["far", "near"].map(|id| shows(&l, id).0),
        [Critical, Passing]
    );
    l.see_node("a2", &Err("x".to_owned()), at(1));
    l.follow_aliases(&mut Change::default(), at(1));
    assert_eq!(shows(&l, "near").0, Critical);
    // What it saw is one.
    assert_eq!(shows(&restarted(&l), "near").0, Critical);
}

// req: CHK-001 (ruling M11-Q20)
#[test]
fn aliases_of_the_node_do_not_see_each_other() {
    let mut l = Local::default();
    for name in ["web", "db"] {
        put(&mut l, service("", name, &[name]), 0);
        beat(&mut l, name, Passing, "", 0);
    }
    put(&mut l, own("a", "", json!({"AliasService": "web"})), 0);
    put(&mut l, own("b", "", json!({"AliasService": "db"})), 0);
    // One in a service sees them.
    let front = json!({"AliasService": "db"});
    put(&mut l, holder("front", "f", front), 0);
    let all = |l: &Local| ["a", "b", "f"].map(|id| shows(l, id).0);
    assert_eq!(all(&l), [Passing; 3]);
    for status in [Critical, Warning] {
        beat(&mut l, "web", status, "", 1);
        assert_eq!(all(&l), [status, Passing, status]);
        assert_eq!(shows(&l, "f").1, fails("a", ""));
        beat(&mut l, "web", Passing, "", 2);
        assert_eq!(all(&l), [Passing; 3]);
    }
    // One of another node says what no other check does, but one of this node by its name does not.
    l.own = "n1".to_owned();
    for (id, node, want) in [("same", "N1", Passing), ("other", "n2", Critical)] {
        put(&mut l, own(id, "", json!({"AliasNode": node})), 3);
        l.see_node(&fold(node), &Err("x".to_owned()), at(3));
        l.follow_aliases(&mut Change::default(), at(3));
        assert_eq!(["a", "b"].map(|id| shows(&l, id).0), [want; 2], "{id}");
        l.deregister_check(id).unwrap();
        l.follow_aliases(&mut Change::default(), at(3));
    }
    // But one of the node and one in the service that it points at hold each other.
    put(&mut l, own("n", "", json!({"AliasService": "front"})), 3);
    assert_eq!(shows(&l, "n").0, Passing);
    beat(&mut l, "web", Critical, "", 4);
    beat(&mut l, "web", Passing, "", 5);
    assert_eq!(["f", "n"].map(|id| shows(&l, id).0), [Critical; 2]);
}

// req: CHK-001 (ruling M11-Q20)
#[test]
fn many_aliases_of_the_node() {
    const N: usize = 1_000;
    let mut l = Local::default();
    put(&mut l, check("n", ""), 0);
    beat(&mut l, "n", Passing, "", 0);
    for i in 0..N {
        put(&mut l, service("", &format!("s{i}"), &[]), 0);
        put(&mut l, service("", &format!("h{i}"), &[]), 0);
    }
    for i in 0..N {
        let of = || json!({"AliasService": format!("s{i}"), "Status": "passing"});
        l.register(
            own(&format!("a{i}"), "", of()),
            false,
            Source::Api,
            ALL,
            at(0),
        )
        .unwrap();
        // And one in a service, which sees those too.
        let home = format!("h{i}");
        l.register(
            own(&format!("b{i}"), &home, of()),
            false,
            Source::Api,
            ALL,
            at(0),
        )
        .unwrap();
    }
    l.follow_aliases(&mut Change::default(), at(0));
    for status in [Warning, Critical, Passing] {
        let rounds = ROUNDS.get();
        let change = beat(&mut l, "n", status, "", 1);
        assert_eq!(change.checks.len(), 2 * N + 1);
        let rounds = ROUNDS.get() - rounds;
        assert!(rounds <= 12 * N, "{rounds}");
    }
}

// req: CHK-001
#[test]
fn many_aliases_of_many_checks() {
    let mut l = Local::default();
    let ids: Vec<_> = (0..4_000).map(|i| format!("c{i}")).collect();
    let ids: Vec<_> = ids.iter().map(String::as_str).collect();
    put(&mut l, service("", "web", &ids), 0);
    let mut many = service("", "many", &[]);
    let alias = |i| {
        let mut alias = def_of(json!({"AliasService": "web"}));
        alias.check_id = format!("a{i}");
        alias
    };
    many.checks = Some((0..4_000).map(alias).collect());
    put(&mut l, many, 0);
    let scans = SCANS.get();
    let change = beat(&mut l, "c7", Passing, "", 0);
    assert_eq!((change.checks.len(), SCANS.get() - scans), (1, 1));
    assert_eq!(
        shows(&l, "a5"),
        (Critical, fails("Service 'web' check", ""))
    );
    // Without an alias nothing is gone through.
    l.deregister("many").unwrap();
    let scans = SCANS.get();
    beat(&mut l, "c7", Critical, "", 0);
    assert_eq!(SCANS.get(), scans);
}

// req: CHK-001 (ruling M11-Q15)
#[test]
fn aliases_are_of_so_many_nodes() {
    let mut l = Local::default();
    for i in 0..128 {
        put(
            &mut l,
            own(&format!("a{i}"), "", json!({"AliasNode": format!("n{i}")})),
            0,
        );
    }
    let more = || own("more", "", json!({"AliasNode": "n128"}));
    let no = l
        .register(more(), false, Source::Api, ALL, at(0))
        .err()
        .unwrap();
    assert!(no.to_string().contains("more than 128 nodes"), "{no}");
    put(&mut l, own("same", "", json!({"AliasNode": "N7"})), 0);
    l.deregister_check("a3").unwrap();
    put(&mut l, more(), 0);
}

fn dropped(id: &str, service: &str, mut json: Value, after: &str) -> Definition {
    json["DeregisterCriticalServiceAfter"] = after.into();
    own(id, service, json)
}

/// The services that are removed at `secs`, with their checks and times.
fn reaped(l: &Local, secs: i64) -> Vec<(String, String, i64)> {
    let (change, reaped) = l.clone().reap(at(secs));
    assert_eq!(change.services.len(), reaped.len());
    let all = reaped.into_iter().map(|r| (r.service, r.check, r.after));
    all.collect()
}

// req: CHK-001 (checks.md §10)
#[test]
fn critical_for_too_long() {
    const MIN: i64 = 60_000_000_000;
    let ttl = || json!({"TTL": "5s"});
    let run = || json!({"UDP": "x", "Interval": "1s", "FailuresBeforeCritical": 2});
    let web = |after: &str, json: Value| {
        let mut l = Local::default();
        put(&mut l, service("", "web", &["well"]), 0);
        put(&mut l, dropped("c", "web", json, after), 0);
        l
    };
    let gone = |after| vec![("web".to_owned(), "c".to_owned(), after)];
    // A beat; less than a minute is a minute.
    for (after, secs) in [("1s", 60), ("1m", 60), ("90s", 90)] {
        let mut l = web(after, ttl());
        // Without a result nothing counts.
        assert_eq!(reaped(&l, 1_000), []);
        beat(&mut l, "c", Critical, "", 10);
        beat(&mut l, "c", Critical, "new", 40);
        assert_eq!(reaped(&l, 9 + secs), []);
        assert_eq!(reaped(&l, 10 + secs), gone(secs * MIN / 60));
        let (change, _) = l.clone().reap(at(1_000));
        assert!(change.urgent && change.checks.len() == 2);
        // Another status ends it, and a registration begins it anew.
        let mut other = l.clone();
        beat(&mut other, "c", Warning, "", 50);
        beat(&mut other, "c", Critical, "", 51);
        assert_eq!(reaped(&other, 50 + secs), []);
        assert_eq!(reaped(&other, 51 + secs).len(), 1);
        let mut moved = l.clone();
        put(&mut l, dropped("c", "web", ttl(), after), 60);
        assert_eq!(reaped(&l, 1_000), []);
        // Another service has the old status, but not what was found for the old one (ruling M11-Q22).
        put(&mut moved, service("", "db", &[]), 60);
        put(&mut moved, dropped("c", "db", ttl(), after), 60);
        assert_eq!(shows(&moved, "c"), (Critical, "new".to_owned()));
        assert_eq!(reaped(&moved, 1_000), []);
        beat(&mut moved, "c", Critical, "", 70);
        assert_eq!(reaped(&moved, 69 + secs), []);
        assert_eq!(reaped(&moved, 70 + secs)[0].0, "db");
    }
    for never in ["0s", "-1m"] {
        let mut l = web(never, ttl());
        beat(&mut l, "c", Critical, "", 10);
        assert_eq!(reaped(&l, 1_000), []);
    }
    // One that ran out, also if it looks the same.
    let mut l = web("1m", ttl());
    assert_eq!(l.expire(at(5)).checks.len(), 1);
    assert_eq!((reaped(&l, 64), reaped(&l, 65)), (vec![], gone(MIN)));
    // A run, whose first failure is held back.
    let mut l = web("1m", run());
    let result = |status, l: &Local| {
        let Kind::Run(run) = &l.check("c").unwrap().kind else {
            panic!();
        };
        Ended {
            key: "c".to_owned(),
            generation: run.generation,
            state: State {
                status,
                output: String::new(),
            },
        }
    };
    for (status, secs) in [(Passing, 1), (Critical, 2), (Critical, 4)] {
        let ended = result(status, &l);
        l.apply(vec![ended], at(secs));
    }
    assert_eq!((reaped(&l, 63), reaped(&l, 64)), (vec![], gone(MIN)));
    put(&mut l, service("", "db", &[]), 50);
    put(&mut l, dropped("c", "db", run(), "1m"), 50);
    assert_eq!(shows(&l, "c").0, Critical);
    assert_eq!(reaped(&l, 1_000), []);
    // An alias; the look at the registration is its first result.
    let mut l = web("1m", json!({"AliasService": "nope"}));
    assert_eq!((reaped(&l, 59), reaped(&l, 60)), (vec![], gone(MIN)));
    // Registered again it looks the same, but its time begins anew.
    let again = json!({"AliasService": "nope"});
    put(&mut l, dropped("c", "web", again, "1m"), 20);
    assert_eq!((reaped(&l, 79), reaped(&l, 80)), (vec![], gone(MIN)));
    put(&mut l, service("", "nope", &[]), 70);
    assert_eq!(reaped(&l, 1_000), []);
    // One of a node: what is not there counts, no answer does not (ruling M11-Q21).
    let mut l = web("1m", json!({"AliasNode": "a2"}));
    assert_eq!(reaped(&l, 1_000), []);
    let no_node = || {
        Ok(Node {
            name: "a2".to_owned(),
            checks: vec![],
            services: Some(IndexedNodeServices::default()),
        })
    };
    for secs in [5, 20] {
        l.see_node("a2", &no_node(), at(secs));
    }
    assert_eq!((reaped(&l, 64), reaped(&l, 65)), (vec![], gone(MIN)));
    l.see_node("a2", &Err("x".to_owned()), at(50));
    assert_eq!(reaped(&l, 1_000), []);
    l.see_node("a2", &no_node(), at(51));
    assert_eq!((reaped(&l, 110), reaped(&l, 111)), (vec![], gone(MIN)));
    // A script that is held did not fail: a key that was taken away removes no service.
    let mut l = web("1m", json!({"ScriptArgs": ["x"], "Interval": "1s"}));
    let (held, count) = l.hold_scripts(Scripts::default());
    assert_eq!((held.checks.len(), count), (1, 1));
    l.follow_aliases(&mut Change::default(), at(1));
    assert_eq!(shows(&l, "c").0, Critical);
    assert_eq!(reaped(&l, 1_000), []);
    // A check of the node is of no service.
    let mut l = Local::default();
    put(&mut l, dropped("c", "", ttl(), "1m"), 0);
    beat(&mut l, "c", Critical, "", 0);
    assert_eq!(reaped(&l, 1_000), []);
}

/// An alias of `web` in `front`, which drops it after a minute, with the check `c` of `web`.
fn in_front(c: Value, more: Value) -> Local {
    let mut l = Local::default();
    put(&mut l, service("", "web", &[]), 0);
    put(&mut l, own("c", "web", c), 0);
    put(&mut l, service("", "front", &[]), 0);
    let mut alias = more;
    alias["AliasService"] = "web".into();
    put(&mut l, dropped("alias", "front", alias, "1m"), 0);
    l
}

// req: CHK-001 (ruling M11-Q21)
#[test]
fn what_nobody_found_removes_nothing() {
    for alias in [json!({}), json!({"AliasNode": "A1"})] {
        let of_servers = alias != json!({});
        // The servers have the checks as they are here.
        let look = |l: &mut Local, secs| {
            let of = |(_, c): (&String, &Check)| HealthCheck {
                check_id: c.id.clone(),
                name: c.name.clone(),
                service_id: c.service.clone().unwrap_or_default(),
                status: c.status().as_str().to_owned(),
                r#type: if is_alias(c) { "alias" } else { "ttl" }.to_owned(),
                ..HealthCheck::default()
            };
            let node = Node {
                name: "a1".to_owned(),
                checks: l.checks().map(of).collect(),
                services: None,
            };
            l.own = "a1".to_owned();
            l.see_node("a1", &Ok(node), at(secs));
            l.follow_aliases(&mut Change::default(), at(secs));
        };
        // No result yet: the time begins with the first that is critical, though the status stays.
        let mut l = in_front(json!({"TTL": "1h"}), alias.clone());
        look(&mut l, 1);
        assert_eq!(shows(&l, "alias").0, Critical);
        assert_eq!(reaped(&l, 1_000), []);
        beat(&mut l, "c", Critical, "", 10);
        look(&mut l, 10);
        let gone = |check: &str| vec![("front".to_owned(), check.to_owned(), 60_000_000_000)];
        assert_eq!((reaped(&l, 69), reaped(&l, 70)), (vec![], gone("alias")));
        // A new registration of the other takes its result away.
        put(&mut l, own("c", "web", json!({"TTL": "2h"})), 20);
        look(&mut l, 20);
        assert_eq!(shows(&l, "alias").0, Critical);
        assert_eq!(reaped(&l, 1_000), []);
        // Nor does it take its own critical state for one that was found.
        let of_node = json!({"AliasNode": "a1", "AliasService": "web"});
        put(&mut l, dropped("same", "web", of_node, "1m"), 20);
        look(&mut l, 20);
        look(&mut l, 21);
        assert_eq!(reaped(&l, 1_000), []);
        l.deregister_check("same").unwrap();
        // A maintenance mode was found, be it of the node or behind another alias.
        put(&mut l, service("", "more", &[]), 20);
        let far = json!({"AliasService": "more"});
        put(&mut l, own("far", "web", far), 20);
        look(&mut l, 20);
        assert_eq!(reaped(&l, 1_000), []);
        let mut change = l
            .maintenance(crate::Target::Service("more"), None, true)
            .unwrap();
        l.follow_aliases(&mut change, at(30));
        look(&mut l, 30);
        assert_eq!((reaped(&l, 89), reaped(&l, 90)), (vec![], gone("alias")));

        // A script that does not run.
        let script = json!({"ScriptArgs": ["x"], "Interval": "1s"});
        let mut l = in_front(script, alias);
        look(&mut l, 1);
        l.hold_scripts(Scripts::default());
        l.follow_aliases(&mut Change::default(), at(1));
        look(&mut l, 1);
        assert_eq!(shows(&l, "alias").0, Critical, "{of_servers}");
        assert_eq!(reaped(&l, 1_000), []);
    }
}

// req: CHK-001 (ruling M11-Q21)
#[test]
fn what_nobody_found_is_not_found_behind_an_alias_either() {
    let ttl = |ttl: &str| json!({"TTL": ttl});
    let mut l = in_front(ttl("1h"), json!({}));
    put(&mut l, own("well", "web", ttl("1h")), 0);
    beat(&mut l, "well", Passing, "", 0);
    put(&mut l, service("", "outer", &[]), 0);
    let far = json!({"AliasService": "front"});
    put(&mut l, dropped("far", "outer", far, "1m"), 0);
    // `c` has no result yet.
    assert_eq!(shows(&l, "far").0, Critical);
    assert_eq!(reaped(&l, 1_000), []);
    beat(&mut l, "c", Critical, "", 10);
    assert_eq!((reaped(&l, 69).len(), reaped(&l, 70).len()), (0, 2));
    // Its result is gone: that the alias was critical by it does not count.
    put(&mut l, own("c", "web", ttl("2h")), 20);
    assert_eq!(shows(&l, "far").0, Critical);
    assert_eq!(reaped(&l, 1_000), []);
    // A service that is not there was found.
    l.deregister("web").unwrap();
    l.follow_aliases(&mut Change::default(), at(30));
    assert_eq!((reaped(&l, 89).len(), reaped(&l, 90).len()), (0, 2));
}
