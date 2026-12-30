//! Prepared queries: CRUD, validation with the recorded texts, name
//! templates and the session binding (PQ-001; `http-api.md` §7.2).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use kiyome_state::WatchSet;
use proptest::prelude::*;
use unsu_state::{
    EXPANSION_GROWTH_MAX, Restore, Snapshot, StateError, Store, Table, TableIndexFor, WatchKey,
    Write, write,
};
use unsu_structs::{
    PreparedQuery, PreparedQueryRequest, QueryFailoverOptions, QueryTemplateOptions,
    RegisterRequest, ServiceQuery, Session, SessionRequest,
};

fn apply<T>(
    store: &mut Store,
    index: u64,
    f: impl FnOnce(&mut Write<'_>) -> Result<T, StateError>,
) -> Result<(T, Snapshot), StateError> {
    let mut w = write(store, index).unwrap();
    let out = f(&mut w)?;
    Ok((out, w.commit()))
}

/// A 36-character query ID.
fn id(n: u8) -> String {
    format!("00000000-0000-0000-0000-{n:012}")
}

fn query(n: u8, name: &str, service: &str) -> PreparedQuery {
    PreparedQuery {
        id: id(n),
        name: name.into(),
        service: ServiceQuery {
            service: service.into(),
            ..ServiceQuery::default()
        },
        ..PreparedQuery::default()
    }
}

fn template(mut q: PreparedQuery, regexp: &str) -> PreparedQuery {
    q.template = QueryTemplateOptions {
        r#type: "name_prefix_match".into(),
        regexp: regexp.into(),
        ..QueryTemplateOptions::default()
    };
    q
}

fn req(op: &str, q: PreparedQuery) -> PreparedQueryRequest {
    PreparedQueryRequest {
        op: op.into(),
        query: Some(Box::new(q)),
        ..PreparedQueryRequest::default()
    }
}

fn run(store: &mut Store, index: u64, op: &str, q: PreparedQuery) -> Result<Snapshot, StateError> {
    apply(store, index, |w| w.prepared_query_apply(&req(op, q))).map(|(_, s)| s)
}

fn err(store: &mut Store, index: u64, op: &str, q: PreparedQuery) -> String {
    run(store, index, op, q).unwrap_err().to_string()
}

/// A node `n1` with a session `s1` on it.
fn session(store: &mut Store, index: u64) {
    apply(store, index, |w| {
        w.ensure_registration(&RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.51".into(),
            ..RegisterRequest::default()
        })?;
        w.session_apply(&SessionRequest {
            op: "create".into(),
            session: Session {
                id: "s1".into(),
                node: "n1".into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        })
    })
    .unwrap();
}

// req: PQ-001
#[test]
fn query_create_get_update_delete() {
    let mut store = Store::new();
    let (got, snap) = apply(&mut store, 5, |w| {
        w.prepared_query_apply(&req("create", query(1, "web", "web")))
    })
    .unwrap();
    assert_eq!(got, id(1));
    let q = snap.prepared_query(&id(1)).unwrap();
    assert_eq!((q.create_index, q.modify_index), (5, 5));
    assert_eq!(snap.table_index_for(&[Table::PreparedQueries]), 5);
    // By ID, and by exact name.
    assert_eq!(snap.prepared_query("web").unwrap().id, id(1));
    assert!(snap.prepared_query("nope").is_none());

    let mut watch = WatchSet::new();
    watch.key(&WatchKey::Query(id(1)));

    // An update replaces the query and keeps CreateIndex.
    let mut upd = query(1, "web2", "web");
    upd.service.only_passing = true;
    upd.create_index = 99; // ignored: the stored one stays
    let snap = run(&mut store, 6, "update", upd).unwrap();
    let q = snap.prepared_query(&id(1)).unwrap();
    assert_eq!(
        (q.create_index, q.modify_index, q.name.as_str()),
        (5, 6, "web2")
    );
    assert!(q.service.only_passing);
    assert!(snap.prepared_query("web").is_none());
    assert_eq!(snap.prepared_query("web2").unwrap().id, id(1));
    assert!(watch.changed_after(&snap, 5));
    assert_eq!(snap.prepared_queries().count(), 1);

    // An identical update changes nothing.
    let same = snap.prepared_query(&id(1)).unwrap().as_ref().clone();
    let snap = run(&mut store, 7, "update", same).unwrap();
    assert_eq!(snap.table_index_for(&[Table::PreparedQueries]), 6);

    // A delete carries the ID and nothing else.
    let del = PreparedQuery {
        id: id(1),
        ..PreparedQuery::default()
    };
    let (got, snap) = apply(&mut store, 8, |w| {
        w.prepared_query_apply(&req("delete", del))
    })
    .unwrap();
    assert_eq!(got, "");
    assert!(snap.prepared_query(&id(1)).is_none());
    assert!(snap.prepared_query("web2").is_none());
    assert_eq!(snap.prepared_queries().count(), 0);
    assert_eq!(snap.table_index_for(&[Table::PreparedQueries]), 8);

    assert_eq!(
        err(&mut store, 9, "frobnicate", query(1, "x", "web")),
        "unknown prepared query operation: frobnicate"
    );
    // A request without a Query is an empty one.
    let none = PreparedQueryRequest {
        op: "create".into(),
        ..PreparedQueryRequest::default()
    };
    let e = apply(&mut store, 9, |w| w.prepared_query_apply(&none)).unwrap_err();
    assert_eq!(
        e.to_string(),
        "Invalid prepared query: Must be bound to a session"
    );
}

// req: PQ-001
#[test]
fn query_name_must_be_unique() {
    let mut store = Store::new();
    run(&mut store, 1, "create", query(1, "all", "web")).unwrap();
    assert_eq!(
        err(&mut store, 2, "create", query(2, "all", "db")),
        "name 'all' aliases an existing query name"
    );
    // Also on update, and a query keeps its own name.
    run(&mut store, 2, "create", query(2, "other", "db")).unwrap();
    assert_eq!(
        err(&mut store, 3, "update", query(2, "all", "db")),
        "name 'all' aliases an existing query name"
    );
    run(&mut store, 3, "update", query(1, "all", "cache")).unwrap();
    // A name may not be another query's ID.
    assert_eq!(
        err(&mut store, 4, "create", query(3, &id(1), "db")),
        format!("name '{}' aliases an existing query name", id(1))
    );
    // Queries without a name do not collide.
    let mut a = query(4, "", "db");
    a.session = "s1".into();
    session(&mut store, 4);
    run(&mut store, 5, "create", a.clone()).unwrap();
    a.id = id(5);
    run(&mut store, 6, "create", a).unwrap();
    // A failed write leaves the state as it was.
    assert_eq!(store.snapshot().prepared_queries().count(), 4);
    assert_eq!(
        store.snapshot().table_index_for(&[Table::PreparedQueries]),
        6
    );
}

// req: PQ-001
#[test]
fn query_validation_texts() {
    let mut store = Store::new();
    session(&mut store, 1);
    let bare = PreparedQuery {
        id: id(1),
        ..PreparedQuery::default()
    };
    assert_eq!(
        err(&mut store, 2, "create", bare.clone()),
        "Invalid prepared query: Must be bound to a session"
    );
    let named = PreparedQuery {
        name: "n".into(),
        ..bare.clone()
    };
    assert_eq!(
        err(&mut store, 2, "create", named),
        "Invalid prepared query: Must provide a Service name to query"
    );
    let mut q = query(1, "n", "web");
    q.service.failover = QueryFailoverOptions {
        nearest_n: -1,
        ..QueryFailoverOptions::default()
    };
    assert_eq!(
        err(&mut store, 2, "create", q),
        "Invalid prepared query: Bad NearestN '-1', must be >= 0"
    );
    let mut q = query(1, "n", "web");
    q.session = "nosuch".into();
    assert_eq!(
        err(&mut store, 2, "create", q),
        "invalid session \"nosuch\""
    );

    let mut q = template(query(1, "bad", "web"), "");
    q.template.r#type = "x".into();
    assert_eq!(
        err(&mut store, 2, "create", q),
        "failed compiling template: Bad Template.Type 'x'"
    );
    assert_eq!(
        err(
            &mut store,
            2,
            "create",
            template(query(1, "bad", "web"), "(")
        ),
        "failed compiling template: Bad Regexp: error parsing regexp: missing closing ): `(`"
    );
    assert_eq!(
        err(
            &mut store,
            2,
            "create",
            template(query(1, "bad", "web"), ")")
        ),
        "failed compiling template: Bad Regexp: error parsing regexp: unopened group: `)`"
    );
    let e = err(
        &mut store,
        2,
        "create",
        template(query(1, "bad", "web"), "a{2,1}"),
    );
    assert!(
        e.starts_with("failed compiling template: Bad Regexp: error parsing regexp: "),
        "{e}"
    );
    // A valid regexp and a bound session pass.
    let mut q = template(query(1, "geo-", "${name.suffix}"), "^geo-(.*)$");
    q.session = "s1".into();
    run(&mut store, 2, "create", q).unwrap();

    // One template without a name.
    run(&mut store, 3, "create", template(query(2, "", "x"), "")).unwrap();
    assert_eq!(
        err(&mut store, 4, "create", template(query(3, "", "y"), "")),
        "a query template with an empty name already exists"
    );
    // A create needs a fresh ID.
    assert_eq!(
        err(&mut store, 4, "create", query(1, "z", "web")),
        format!("invalid prepared query ID '{}'", id(1))
    );
    let mut q = query(1, "z", "web");
    q.id = String::new();
    assert_eq!(
        err(&mut store, 4, "create", q),
        "invalid prepared query ID ''"
    );
}

// req: PQ-001
#[test]
fn query_update_and_delete_need_an_existing_id() {
    let mut store = Store::new();
    let gone = format!("Cannot modify non-existent prepared query: '{}'", id(7));
    assert_eq!(err(&mut store, 1, "update", query(7, "a", "web")), gone);
    assert_eq!(err(&mut store, 1, "delete", query(7, "", "")), gone);
    let name = err(
        &mut store,
        1,
        "update",
        query(1, "a", "web").tap(|q| q.id = "q1".into()),
    );
    assert_eq!(
        name,
        "Prepared Query lookup failed: failed prepared query lookup: index error: UUID must be 36 characters"
    );
}

trait Tap: Sized {
    fn tap(mut self, f: impl FnOnce(&mut Self)) -> Self {
        f(&mut self);
        self
    }
}
impl Tap for PreparedQuery {}

// req: PQ-001
#[test]
fn template_lookup_by_prefix() {
    let mut store = Store::new();
    for (n, name) in [(1, "geo-"), (2, "geo-db-"), (3, ""), (4, "plain")] {
        let q = if name == "plain" {
            query(n, name, "web")
        } else {
            template(query(n, name, "web"), "")
        };
        run(&mut store, u64::from(n), "create", q).unwrap();
    }
    let snap = store.snapshot();
    let t = |name: &str| snap.query_template_for(name).map(|q| q.name.clone());
    // Longest prefix wins; the empty name is the catch-all, last.
    assert_eq!(t("geo-db-1").as_deref(), Some("geo-db-"));
    assert_eq!(t("geo-web").as_deref(), Some("geo-"));
    assert_eq!(t("geo-").as_deref(), Some("geo-"));
    assert_eq!(t("geo").as_deref(), Some(""));
    assert_eq!(t("anything").as_deref(), Some(""));
    // A static query is not a template, though its name is a prefix.
    assert_eq!(t("plain-x").as_deref(), Some(""));

    run(&mut store, 5, "delete", query(3, "", "")).unwrap();
    let snap = store.snapshot();
    assert_eq!(snap.query_template_for("anything"), None);
    assert!(snap.query_template_for("geo-x").is_some());
}

// req: PQ-001
#[test]
fn session_end_deletes_bound_queries() {
    let mut store = Store::new();
    session(&mut store, 1);
    let mut bound = query(1, "b", "web");
    bound.session = "s1".into();
    run(&mut store, 2, "create", bound).unwrap();
    run(&mut store, 3, "create", query(2, "free", "web")).unwrap();
    let mut watch = WatchSet::new();
    watch.key(&WatchKey::Query(id(1)));

    let ((), snap) = apply(&mut store, 4, |w| {
        w.invalidate_session("s1");
        Ok(())
    })
    .unwrap();
    assert!(snap.prepared_query(&id(1)).is_none());
    assert!(snap.prepared_query("b").is_none());
    assert!(snap.prepared_query(&id(2)).is_some());
    assert_eq!(snap.table_index_for(&[Table::PreparedQueries]), 4);
    assert!(watch.changed_after(&snap, 3));

    // Rebinding by update moves the binding; destroy through the session op.
    session_again(&mut store, 5);
    let mut q = query(2, "free", "web");
    q.session = "s1".into();
    run(&mut store, 6, "update", q).unwrap();
    let snap = store.snapshot();
    assert_eq!(snap.prepared_query(&id(2)).unwrap().session, "s1");
    let destroy = SessionRequest {
        op: "destroy".into(),
        session: Session {
            id: "s1".into(),
            ..Session::default()
        },
        ..SessionRequest::default()
    };
    let (_, snap) = apply(&mut store, 7, |w| w.session_apply(&destroy)).unwrap();
    assert_eq!(snap.prepared_queries().count(), 0);

    // An update that unbinds leaves the query when the session goes.
    session_again(&mut store, 8);
    let mut q = query(3, "again", "web");
    q.session = "s1".into();
    run(&mut store, 9, "create", q).unwrap();
    run(&mut store, 10, "update", query(3, "again", "web")).unwrap();
    let ((), snap) = apply(&mut store, 11, |w| {
        w.invalidate_session("s1");
        Ok(())
    })
    .unwrap();
    assert_eq!(snap.prepared_queries().count(), 1);

    // Deleting a bound query clears the binding index (no stale entry kills a later one).
    session_again(&mut store, 12);
    let mut q = query(4, "x", "web");
    q.session = "s1".into();
    run(&mut store, 13, "create", q).unwrap();
    run(&mut store, 14, "delete", query(4, "", "")).unwrap();
    let ((), snap) = apply(&mut store, 15, |w| {
        w.invalidate_session("s1");
        Ok(())
    })
    .unwrap();
    assert_eq!(snap.table_index_for(&[Table::PreparedQueries]), 14);
}

/// A session `s1` on the existing node `n1`.
fn session_again(store: &mut Store, index: u64) {
    apply(store, index, |w| {
        w.session_apply(&SessionRequest {
            op: "create".into(),
            session: Session {
                id: "s1".into(),
                node: "n1".into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        })
    })
    .unwrap();
}

/// unsu text; ruling M5-Q69.
const TOO_LARGE: &str =
    "failed compiling template: Bad Regexp: pattern compiles to more than 69632 bytes";

// req: PQ-001, ARC-6
#[test]
fn template_regexps_are_limited() {
    // The whole match and one group of `regexp` for `name`.
    let expanded = |regexp: &str, name: &str| {
        let q = template(query(1, "", "${match(0)}|${match(1)}"), regexp);
        unsu_state::expand_query(&q, name).unwrap().service.service
    };
    let create = |regexp: &str| {
        let q = template(query(1, "t", "web"), regexp);
        run(&mut Store::new(), 1, "create", q).map(drop)
    };
    let fifty = |name: &str| (0..50).map(|i| format!("{name}-{i}")).collect::<Vec<_>>();
    let fifty = fifty("a-service-name").join("|");
    for (regexp, name, want) in [
        (r"^geo-db-(.*?)-([^\-]+?)$", "geo-db-eu-1", "geo-db-eu-1|eu"),
        (r"^(\w+)-(\w+)-(\w+)-(\w+)$", "a-b_1-c-d", "a-b_1-c-d|a"),
        (r"(?i)^(\pL+)-(.*)$", "Éa-x", "Éa-x|Éa"),
        (
            &format!("(?i)^({fifty})$"),
            "A-SERVICE-NAME-49",
            "A-SERVICE-NAME-49|A-SERVICE-NAME-49",
        ),
        (
            &format!("^({fifty})$"),
            "a-service-name-7",
            "a-service-name-7|a-service-name-7",
        ),
        (&"(a?)".repeat(32), "a", "a|a"),
        // http-api.md §9.25: Go's `\w`, `\d`, `\s` and `\b` know ASCII only, also in brackets.
        (r"^(\w*)", "aé", "a|a"),
        (r"([\d.]+)$", "٣5.1", "5.1|5.1"),
        (r"^[^\W]([\W])", "aé", "aé|é"),
        (r"(\S+)\s", "a\u{a0}b c", "a\u{a0}b |a\u{a0}b"),
        (r"(\ba)", "éa", "a|a"),
        (r"^(a\B)", "aé", "|"),
        (r"^(\\w)", "a", "|"),
    ] {
        assert_eq!(create(regexp), Ok(()), "{regexp}");
        assert_eq!(expanded(regexp, name), want, "{regexp}");
    }
    // Each matches its name, but not here: only a restore can bring one.
    let groups = "failed compiling template: Bad Regexp: pattern has more than 32 groups";
    for (regexp, want) in [
        ("(a?)".repeat(33), groups),
        ("(a*)".repeat(1000), TOO_LARGE),
        (format!("^(?:{}){{4}}$", "(a*)".repeat(1000)), TOO_LARGE),
        (format!("^(?:{}){{160}}$", "(a*)".repeat(32)), TOO_LARGE),
    ] {
        assert!(regexp.len() <= 4096);
        assert_eq!(create(&regexp).unwrap_err().to_string(), want);
        assert_eq!(expanded(&regexp, &"a".repeat(200)), "|", "{want}");
    }
}

// req: PQ-001, ARC-6
#[test]
fn wide_classes_of_a_template_regexp_are_counted() {
    let create = |regexp: &str| {
        assert!(regexp.len() <= 4096, "{regexp}");
        let q = template(query(1, "t", "web"), regexp);
        let created = run(&mut Store::new(), 1, "create", q);
        created.map(drop).map_err(|e| e.to_string())
    };
    let refused = Err(
        // unsu text; ruling M5-Q69.
        "failed compiling template: Bad Regexp: pattern has too many wide character classes"
            .to_owned(),
    );
    // Each took 0.08 s to 2.4 s to compile, and all but one fitted the other limits.
    let any = |n: usize| r"\p{Any}".repeat(n);
    let ranges = r"[!-\u{FFFF}!-\u{FFFF}!-\u{FFFF}!-\u{FFFF}]".repeat(90);
    for regexp in [
        format!("(?i)[{}]", any(584)),
        format!("(?i)[{}]", format!("[{}]", any(5)).repeat(100)),
        format!("(?i)[{ranges}]"),
        format!("(?i)^([{}])*$", any(100)),
        format!("(?i)^([{}])*$", any(20)),
        format!("(?i){}", any(584)),
        // One class, and a set around it that is folded again and again.
        format!(r"(?i){}\p{{Any}}{}", "[a".repeat(100), "]".repeat(100)),
        format!("(?i){}[^a]{}", "[b".repeat(100), "]".repeat(100)),
        // Wherever they stand.
        format!("a{{0}}(?:(?i:({}))){{0}}", any(5)),
        format!("(?xi) {} # \n", any(5)),
    ] {
        assert_eq!(create(&regexp), refused, "{regexp:.60}");
    }
    // As many as there can be, and one more.
    for (class, most) in [
        (r"\p{Any}", 4),
        (r"\P{Any}", 4),
        (r"[\p{Any}]", 2),
        (r"[^\p{Any}a]", 2),
        (r"[!-\x{10FFFF}]", 4),
        (r"[^!-\x{10FFFF}]", 4),
        (r"[!-\u{1FFF}]{0}", 160),
        (r"[[^a]]", 4),
        (r"[\W]", 4),
        (r"[[:^alpha:]]", 4),
        (r"[a-z&&[^aeiou]]", 2),
        (r"[a-z--[^aeiou]]", 2),
        (r"[a-z~~[^aeiou]]", 2),
    ] {
        for flags in ["", "(?i)", "(?s)", "(?x)"] {
            let regexp = |n: usize| format!("{flags}{}", class.repeat(n));
            assert_eq!(create(&regexp(most)), Ok(()), "{flags}{class}");
            assert_eq!(create(&regexp(most + 1)), refused, "{flags}{class}");
        }
    }
    for regexp in [
        r"(?i)^([^.]+)\.([^.]+)\.([^.]+)\.([^.]+)\.([^.]+)\.([^.]+)$",
        r"(?i)^([a-zà-ÿ]+)-([a-zà-ÿ]+)-([a-zà-ÿ]+)-([a-zà-ÿ]+)-([a-zà-ÿ]+)$",
        r"(?i)^([а-яё]+)-([\w.-]+)-([^\s]+)-(\W)-(\D)-(\S)$",
        r"(?i)^(\pL+)-(.*)$",
        r"(?i)^([\pL.-]+)$",
        r"(?i)^([\p{Greek}.-]+)-([\p{Greek}.-]+)$",
        r"(?is)^(.)(.)(.)(.)(.)(.)$",
    ] {
        assert_eq!(create(regexp), Ok(()), "{regexp}");
    }
}

// req: PQ-001, ARC-6
#[test]
fn a_regexp_takes_short_names_only() {
    let with = |regexp: &str| template(query(1, "", "${name.full}"), regexp);
    let expand = |regexp: &str, len: usize| {
        let name = "a".repeat(len);
        let got = unsu_state::expand_query(&with(regexp), &name);
        got.map(|q| q.service.service.len())
    };
    // ruling: M5-Q69
    assert_eq!(expand("^(a*)$", 253), Ok(253));
    assert_eq!(
        expand("^(a*)$", 254).unwrap_err().to_string(),
        "a prepared query template with a Regexp takes names of up to 253 bytes"
    );
    assert_eq!(expand("", 1024), Ok(1024));
}

// req: PQ-001
#[test]
fn oversized_template_regexp_is_rejected() {
    let mut store = Store::new();
    let long = "a".repeat(4097);
    assert_eq!(
        err(
            &mut store,
            1,
            "create",
            template(query(1, "t", "web"), &long)
        ),
        "failed compiling template: Bad Regexp: pattern longer than 4096 bytes"
    );
    // At the cap it is judged by the compiled size.
    let big = "(a{100}){100}".to_owned() + &"b?".repeat(100);
    let big = format!("(({big}){{100}}){{100}}");
    assert!(big.len() <= 4096);
    let e = err(
        &mut store,
        1,
        "create",
        template(query(1, "t", "web"), &big),
    );
    assert_eq!(e, TOO_LARGE);
    // Deep nesting is refused too.
    let deep = format!("{}a{}", "(".repeat(300), ")".repeat(300));
    let e = err(
        &mut store,
        1,
        "create",
        template(query(1, "t", "web"), &deep),
    );
    assert!(
        e.starts_with("failed compiling template: Bad Regexp: "),
        "{e}"
    );
    assert_eq!(store.snapshot().prepared_queries().count(), 0);
}

fn bound(store: &mut Store, index: u64, session: &str) {
    let mut q = query(1, "b", "web");
    q.session = session.into();
    run(store, index, "create", q).unwrap();
}

/// Sessions `s1` (on `serfHealth`) and a bound query exist at index 3.
fn with_check_session(store: &mut Store) {
    let r = RegisterRequest {
        node: "n1".into(),
        address: "192.0.2.51".into(),
        check: Some(Box::new(unsu_structs::HealthCheck {
            check_id: "serfHealth".into(),
            status: "passing".into(),
            ..unsu_structs::HealthCheck::default()
        })),
        ..RegisterRequest::default()
    };
    apply(store, 1, |w| w.ensure_registration(&r)).unwrap();
    apply(store, 2, |w| {
        w.session_apply(&SessionRequest {
            op: "create".into(),
            session: Session {
                id: "s1".into(),
                node: "n1".into(),
                node_checks: Some(vec!["serfHealth".into()]),
                ..Session::default()
            },
            ..SessionRequest::default()
        })
    })
    .unwrap();
    bound(store, 3, "s1");
}

fn gone_at(snap: &Snapshot, index: u64) {
    assert!(snap.prepared_query(&id(1)).is_none());
    assert_eq!(snap.table_index_for(&[Table::PreparedQueries]), index);
}

// req: PQ-001, CAT-001
#[test]
fn node_delete_check_delete_and_critical_check_delete_bound_queries() {
    let mut store = Store::new();
    with_check_session(&mut store);
    let ((), snap) = apply(&mut store, 4, |w| {
        w.delete_node("n1");
        Ok(())
    })
    .unwrap();
    gone_at(&snap, 4);

    let mut store = Store::new();
    with_check_session(&mut store);
    let ((), snap) = apply(&mut store, 4, |w| {
        w.delete_check("n1", "serfHealth");
        Ok(())
    })
    .unwrap();
    gone_at(&snap, 4);

    let mut store = Store::new();
    with_check_session(&mut store);
    let r = RegisterRequest {
        node: "n1".into(),
        skip_node_update: true,
        check: Some(Box::new(unsu_structs::HealthCheck {
            check_id: "serfHealth".into(),
            status: "critical".into(),
            ..unsu_structs::HealthCheck::default()
        })),
        ..RegisterRequest::default()
    };
    let ((), snap) = apply(&mut store, 4, |w| w.ensure_registration(&r)).unwrap();
    gone_at(&snap, 4);
}

// req: PQ-001
#[test]
fn names_have_no_case_as_recorded() {
    // `f18.jsonl`; the queries and services as `probe.py` makes them.
    let file = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/dns/m6/recorded/f18.jsonl"
    );
    let mut store = Store::new();
    let (mut index, mut read) = (0, 0);
    for line in std::fs::read_to_string(file).unwrap().lines() {
        let line: serde_json::Value = serde_json::from_str(line).unwrap();
        let text = |key: &str| line[key].as_str().unwrap_or_default().to_owned();
        let reply = &line["reply"];
        match line["case"].as_str().unwrap() {
            "create" => {
                index += 1;
                let n = u8::try_from(index).unwrap();
                let q = query(n, &text("name"), &text("service"));
                match run(&mut store, index, "create", q) {
                    Ok(_) => assert_eq!(reply, "created", "{line}"),
                    Err(e) => assert_eq!(reply, &format!("raft apply failed: {e}"), "{line}"),
                }
            }
            "update" => {
                index += 1;
                let note = text("note");
                let (_, to) = note.rsplit_once(' ').unwrap();
                let got = run(&mut store, index, "update", query(2, to, "web"));
                match got {
                    Ok(_) => assert!(reply.is_null(), "{line}"),
                    Err(e) => assert_eq!(reply, &format!("raft apply failed: {e}"), "{line}"),
                }
            }
            "list" => {
                let snap = store.snapshot();
                let names: Vec<_> = snap.prepared_queries().map(|q| q.name.clone()).collect();
                assert_eq!(line["names"], serde_json::json!(names));
            }
            case @ ("execute" | "explain") => {
                let q = store.snapshot().resolve_query(&text("name")).unwrap();
                let q = q.unwrap();
                if case == "execute" {
                    assert_eq!(reply, &q.service.service, "{line}");
                } else {
                    assert_eq!(reply["Name"], q.name, "{line}");
                    assert_eq!(reply["Service"], q.service.service, "{line}");
                }
            }
            _ => continue,
        }
        read += 1;
    }
    assert!(read >= 30, "{read}");
}

// req: PQ-001
#[test]
fn of_two_names_in_a_snapshot_the_first_by_id_is_found() {
    // ruling: M6-Q37: a snapshot from before can hold two names that differ in case.
    for order in [[1, 2], [2, 1]] {
        let mut r = Restore::new();
        for n in order {
            r.prepared_query(query(n, if n == 1 { "Dup" } else { "duP" }, "a"));
        }
        for n in order {
            r.prepared_query(template(query(n + 2, &format!("t{n}-"), "a"), ""));
        }
        for n in order {
            r.prepared_query(template(
                query(n + 4, if n == 1 { "x-" } else { "X-" }, "a"),
                "",
            ));
        }
        let mut store = Store::new();
        r.install(&mut store, 10).unwrap();
        let snap = store.snapshot();
        assert_eq!(snap.prepared_query("dup").unwrap().id, id(1));
        assert_eq!(snap.resolve_query("DUP").unwrap().unwrap().id, id(1));
        assert_eq!(snap.query_template_for("x-1").unwrap().id, id(5));
        // Neither can keep its name in an update, and once one is gone the other is found.
        assert_eq!(
            err(&mut store, 11, "update", query(1, "dUp", "b")),
            "name 'dUp' aliases an existing query name"
        );
        let snap = run(&mut store, 11, "delete", query(1, "", "")).unwrap();
        assert_eq!(snap.prepared_query("dup").unwrap().id, id(2));
        let snap = run(&mut store, 12, "delete", query(2, "", "")).unwrap();
        assert!(snap.prepared_query("dup").is_none());
    }
}

// req: PQ-001
#[test]
fn a_name_with_capitals_is_free_once_it_is_gone() {
    // ruling: M6-Q37
    let mut store = Store::new();
    run(&mut store, 1, "create", query(1, "My-Q", "a")).unwrap();
    let snap = run(&mut store, 2, "update", query(1, "Other", "a")).unwrap();
    assert!(snap.prepared_query("my-q").is_none());
    assert_eq!(snap.prepared_query("OTHER").unwrap().id, id(1));
    run(&mut store, 3, "create", query(2, "MY-Q", "a")).unwrap();
    run(&mut store, 4, "delete", query(2, "", "")).unwrap();
    let snap = run(&mut store, 5, "create", query(3, "my-Q", "a")).unwrap();
    assert_eq!(snap.prepared_query("My-Q").unwrap().id, id(3));
}

// req: PQ-001
#[test]
fn a_template_is_found_in_any_case() {
    // dns.md §27: `mix-1` and `MIX-1` go to `Mix-`.
    let mut store = Store::new();
    let q = template(
        query(1, "Mix-", "${name.suffix}|${name.full}|${name.prefix}"),
        "",
    );
    let snap = run(&mut store, 1, "create", q).unwrap();
    for name in ["mix-Ab", "MIX-Ab"] {
        let got = snap.resolve_query(name).unwrap().unwrap();
        assert_eq!(got.service.service, format!("Ab|{name}|Mix-"));
    }
    // No panic within a character.
    assert_eq!(snap.resolve_query("mix\u{e9}"), Ok(None));
}

/// The template for `name`, by a look at every query.
fn by_walk(snap: &Snapshot, name: &str) -> Option<String> {
    let begins = |q: &&std::sync::Arc<PreparedQuery>| {
        let start = name.as_bytes().get(..q.name.len());
        start.is_some_and(|start| start.eq_ignore_ascii_case(q.name.as_bytes()))
    };
    let templates = snap
        .prepared_queries()
        .filter(|q| !q.template.r#type.is_empty());
    // Of names of one length the first by ID.
    let longest = templates.filter(begins).min_by_key(|q| {
        let len = q.name.len();
        (std::cmp::Reverse(len), q.id.clone())
    });
    longest.map(|q| q.id.clone())
}

proptest! {
    // req: PQ-001
    #[test]
    fn a_template_is_found_as_by_a_look_at_every_query(
        // As from a snapshot of before: names twice, in two cases, and without a name.
        stored in proptest::collection::vec(("[aAbé-]{0,3}", any::<bool>()), 0..12),
        // Those that a write replaces and deletes.
        renamed in proptest::collection::vec((0..12u8, "[aAbé-]{0,3}", any::<bool>()), 0..4),
        deleted in proptest::collection::vec(0..12u8, 0..3),
        names in proptest::collection::vec("[aAbBé-]{0,6}", 1..8),
    ) {
        let of = |n: u8, name: &str, is_template: bool| {
            let q = query(n, name, "web");
            if is_template { template(q, "") } else { q }
        };
        let mut r = Restore::new();
        for (n, (name, is_template)) in (0..).zip(&stored) {
            r.prepared_query(of(n, name, *is_template));
        }
        let mut store = Store::new();
        r.install(&mut store, 1).unwrap();
        // One that is refused changes nothing.
        let writes = renamed
            .iter()
            .map(|(n, name, is_template)| ("update", of(*n, name, *is_template)))
            .chain(deleted.iter().map(|n| ("delete", query(*n, "", ""))));
        for (index, (op, q)) in (2..).zip(writes) {
            let _ = run(&mut store, index, op, q);
        }
        let snap = store.snapshot();
        for name in &names {
            let found = snap.query_template_for(name).map(|q| q.id.clone());
            prop_assert_eq!(found, by_walk(&snap, name), "{}", name);
        }
        // The name of no query, not even of a template without one.
        prop_assert!(snap.prepared_query("").is_none());
    }
}

fn strs(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

/// `geo-` of the `query` scenario: `Service` `${match(1)}`, `Tags` [`${match(2)}`], `Near`
/// `ext-3`.
fn geo(n: u8) -> PreparedQuery {
    let mut q = template(query(n, "geo-", "${match(1)}"), "^geo-(.*?)-(.*)$");
    q.service.tags = Some(strs(&["${match(2)}"]));
    q.service.near = "ext-3".into();
    q
}

// req: PQ-001
#[test]
fn expand_query_follows_http_api_7_2() {
    // http-api.md §7.2, `create-template-vars`: the five tags, `RemoveEmptyTags` true.
    let mut vars = template(query(1, "var-", "web"), "^var-(.*)$");
    vars.template.remove_empty_tags = true;
    vars.service.tags = Some(recorded_template_tags());
    let tags = |q: PreparedQuery| q.service.tags.unwrap();
    let got = unsu_state::expand_query(&vars, "var-abc").unwrap();
    assert_eq!(
        (got.id.as_str(), got.name.as_str()),
        (id(1).as_str(), "var-")
    );
    assert_eq!(got.service.service, "web");
    assert_eq!(tags(got), ["abc", "var-abc", "var-", "abc", "var-abc"]);
    assert_eq!(
        tags(unsu_state::expand_query(&vars, "var-").unwrap()),
        ["var-"; 3]
    );

    // `explain-template-geo`, `-nomatch` and `-prefix`: no match gives empty captures.
    let geo = geo(2);
    let got = unsu_state::expand_query(&geo, "geo-web-v1").unwrap();
    assert_eq!(
        (got.service.service.as_str(), got.service.near.as_str()),
        ("web", "ext-3")
    );
    assert_eq!(tags(got), ["v1"]);
    for name in ["geo-web", "geo-"] {
        let got = unsu_state::expand_query(&geo, name).unwrap();
        assert_eq!(got.service.service, "", "{name}");
        assert_eq!(tags(got), [""], "{name}");
    }

    // The name variables, in every string of `Service`; ruling: M4c-Q135: anything else stays.
    let mut all = template(
        query(3, "pre-", "${name.full}|${name.prefix}|${name.suffix}"),
        "",
    );
    let s = &mut all.service;
    s.near = "${name.suffix}".into();
    s.peer = "${nope}${match(+1)}${match( 1)}${match(1)}".into();
    s.sameness_group = "${name.full".into();
    s.ignore_check_i_ds = Some(strs(&["c-${name.suffix}"]));
    s.failover.datacenters = Some(strs(&["${match(1)}dc"]));
    s.node_meta = Some([("${name.suffix}".to_owned(), "${name.suffix}".to_owned())].into());
    s.service_meta = Some([("k".to_owned(), "${name.prefix}".to_owned())].into());
    let got = unsu_state::expand_query(&all, "pre-x").unwrap().service;
    assert_eq!(got.service, "pre-x|pre-|x");
    assert_eq!(
        (
            got.near.as_str(),
            got.peer.as_str(),
            got.sameness_group.as_str()
        ),
        ("x", "${nope}${match(+1)}${match( 1)}", "${name.full")
    );
    assert_eq!(got.ignore_check_i_ds.unwrap(), ["c-x"]);
    assert_eq!(got.failover.datacenters.unwrap(), ["dc"]);
    // The keys of the meta maps stay as written.
    let node_meta: Vec<_> = got.node_meta.unwrap().into_iter().collect();
    assert_eq!(node_meta, [("${name.suffix}".to_owned(), "x".to_owned())]);
    assert_eq!(got.service_meta.unwrap()["k"], "pre-");
    // Not a template: itself.
    let plain = query(4, "plain", "${name.full}");
    assert_eq!(unsu_state::expand_query(&plain, "plain").unwrap(), plain);
}

// req: PQ-001
#[test]
fn resolve_query_tries_id_then_static_name_then_template() {
    let mut store = Store::new();
    run(&mut store, 1, "create", geo(1)).unwrap();
    run(&mut store, 2, "create", query(2, "geo-web-v1", "api")).unwrap();
    let snap = store.snapshot();
    // http-api.md §7.2 `explain-static-over-template`.
    let q = snap.resolve_query("geo-web-v1").unwrap().unwrap();
    assert_eq!((q.id, q.service.service), (id(2), "api".to_owned()));
    let q = snap.resolve_query("geo-db-v2").unwrap().unwrap();
    assert_eq!((q.id, q.service.service), (id(1), "db".to_owned()));
    // ruling: M4c-Q134: a template is expanded even for its own name.
    assert_eq!(
        snap.resolve_query("geo-").unwrap().unwrap().service.service,
        ""
    );
    // By ID, as stored; a template only by name (ruling M8-Q29).
    assert_eq!(
        snap.resolve_query(&id(2)).unwrap().unwrap(),
        **snap.prepared_query(&id(2)).unwrap()
    );
    assert_eq!(
        snap.resolve_query(&id(1)).unwrap_err().to_string(),
        "prepared query templates can only be resolved up by name, not by ID"
    );
    assert_eq!(snap.resolve_query("nope"), Ok(None));

    // An empty-named template answers any name.
    let all = template(query(3, "", "${name.full}"), "");
    let snap = run(&mut store, 3, "create", all).unwrap();
    assert_eq!(
        snap.resolve_query("nope").unwrap().unwrap().service.service,
        "nope"
    );
    assert_eq!(snap.resolve_query("geo-x-y").unwrap().unwrap().id, id(1));

    // ruling: M5-Q69: only an expansion compiles a regexp.
    let by_regexp = |snap: &Snapshot, name: &str| snap.query_for(name).is_some_and(|(_, by)| by);
    for (name, compiles) in [
        ("geo-db-v2", true),
        ("geo-", true),
        ("geo-web-v1", false),
        ("nope", false),
    ] {
        assert_eq!(by_regexp(&snap, name), compiles, "{name}");
    }
    let all = template(query(3, "", "${match(1)}"), "^(.*)$");
    let snap = run(&mut store, 4, "update", all).unwrap();
    assert!(by_regexp(&snap, "nope") && !by_regexp(&snap, &id(1)));
}

// req: PQ-001
#[test]
fn check_prepared_query_refuses_what_the_apply_refuses() {
    let mut store = Store::new();
    session(&mut store, 1);
    run(&mut store, 2, "create", query(1, "a", "web")).unwrap();
    let snap = store.snapshot();
    let cases = [
        ("create", query(2, "", "web")),
        ("create", query(2, "b", "")),
        ("create", query(1, "b", "web")),
        (
            "create",
            PreparedQuery {
                session: "nope".into(),
                ..query(2, "b", "web")
            },
        ),
        ("update", query(9, "a", "web")),
        (
            "update",
            PreparedQuery {
                id: "q1".into(),
                ..query(1, "a", "web")
            },
        ),
        ("delete", query(9, "", "")),
        ("frob", query(2, "b", "web")),
    ];
    for (op, q) in cases {
        // A refused write commits nothing, so every case runs at index 3.
        let want = run(&mut store, 3, op, q.clone()).map(drop);
        assert!(want.is_err(), "{op}");
        assert_eq!(snap.check_prepared_query(&req(op, q)), want, "{op}");
    }
}

// req: PQ-001, ARC-6
#[test]
fn expansion_growth_is_bounded() {
    // ruling: M4c-Q144: each `${name.full}` (12 bytes) of a 1 KiB name adds 1012 bytes, so 64
    // fit in 64 KiB and 65 do not.
    let name = "n".repeat(1024);
    let with = |n: usize| {
        let mut q = template(query(1, "", "web"), "");
        q.service.tags = Some(vec!["${name.full}".repeat(n)]);
        q
    };
    let got = unsu_state::expand_query(&with(64), &name).unwrap();
    assert_eq!(got.service.tags.unwrap()[0].len(), 64 * 1024);
    let e = unsu_state::expand_query(&with(65), &name).unwrap_err();
    assert_eq!(e, StateError::QueryExpansionTooLarge(EXPANSION_GROWTH_MAX));
    assert_eq!(
        e.to_string(),
        "prepared query template expansion would add more than 65536 bytes"
    );
    // The budget is the whole query's, across fields; a shorter value gives bytes back.
    let mut q = with(40);
    q.service.near = "${name.full}".repeat(25);
    assert!(unsu_state::expand_query(&q, &name).is_err());
    // `near` (expanded first) adds 64 × 1012 = 64 768 bytes and leaves 768,
    // less than one `${name.full}`; `tags` then give 14 000 bytes back before the last tag
    // needs 1012, so only the give-back lets it fit.
    let mut q = template(query(1, "", "web"), "");
    q.service.near = "${name.full}".repeat(64);
    q.service.tags = Some(vec!["${name.prefix}".repeat(1000), "${name.full}".into()]);
    assert!(unsu_state::expand_query(&q, &name).is_ok());
    // resolve_query passes the refusal through.
    let mut store = Store::new();
    let snap = run(&mut store, 1, "create", with(65)).unwrap();
    assert_eq!(
        snap.resolve_query(&name),
        Err(StateError::QueryExpansionTooLarge(EXPANSION_GROWTH_MAX))
    );
    // ruling: M4c-Q144: a restored regexp over the apply's cap matches nothing.
    // Compiled, it would match "geo-x" whole.
    let regexp = format!("^geo-x{}", "(?:b)?".repeat(700));
    assert!(regexp.len() > 4096);
    let long = template(query(2, "geo-", "${match(0)}"), &regexp);
    let got = unsu_state::expand_query(&long, "geo-x").unwrap();
    assert_eq!(got.service.service, "");
}

/// The five template tags of the recorded `create-template-vars` step (`http-api.md` §7.2),
/// read from the recording itself.
fn recorded_template_tags() -> Vec<String> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/api/recorded/query.json");
    let rec: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let step = rec["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "create-template-vars")
        .unwrap();
    step["request"]["body"]["Service"]["Tags"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t.as_str().unwrap().to_owned())
        .collect()
}
