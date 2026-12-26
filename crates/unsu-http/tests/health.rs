//! The health reads (http-api.md §4.4, §9.4).
#![allow(clippy::unwrap_used, clippy::panic)] // test-only crate

mod common;

use common::support::{archive_of, enc, raw};
use common::{Host, blocked, get, on_host, register, register_recorded};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::{Value, json};
use unsu_fsm::Fsm;
use unsu_structs::RegisterRequest;

async fn with_checks(host: &Host) {
    register_recorded(&host.server, "health", &["register-ext1", "register-ext2"]).await;
}

// req: API-004, CAT-002
#[test]
fn passing_reads_its_value() {
    on_host("", async |host| {
        with_checks(&host).await;
        let ok =
            json!({ "Node": "ext-3", "Address": "192.0.2.53", "Service": { "Service": "web" } });
        register(&host.server, ok).await;
        let web =
            async |query: &str| get(&host.app, &format!("/v1/health/service/web?{query}")).await;
        // http-api.md §9.10.
        for (query, want) in [
            ("passing", 1),
            ("passing=true", 1),
            ("passing=false", 3),
            ("", 3),
        ] {
            let services = web(query).await.json();
            assert_eq!(services.as_array().unwrap().len(), want, "{query}");
        }
        let a = web("passing=x").await;
        assert_eq!(
            (a.status.as_u16(), a.text()),
            (400, "Invalid value for ?passing")
        );
    });
}

// req: API-002
#[test]
fn a_definition_shows_its_durations_as_text() {
    on_host("", async |host| {
        // http-api.md §9.4. What the write route will do: durations that arrive as text, and the
        // `CheckID` and `Type` it fills in.
        let body = json!({
            "Node": "d1", "Address": "192.0.2.1",
            "Check": {
                "CheckID": "c", "Name": "c", "Status": "passing", "Type": "http",
                "Definition": {
                    "Interval": 10_000_000_000_i64, "Timeout": 1_000_000_000, "HTTP": "http://x",
                },
            },
        });
        register(&host.server, body).await;
        let a = get(&host.app, "/v1/health/node/d1").await;
        let index = a.index();
        let want = json!([{
            "Node": "d1", "CheckID": "c", "Name": "c", "Status": "passing", "Notes": "",
            "Output": "", "ServiceID": "", "ServiceName": "", "ServiceTags": [], "Type": "http",
            "Interval": "", "Timeout": "", "ExposedPort": 0,
            "Definition": { "Interval": "10s", "Timeout": "1s", "HTTP": "http://x" },
            "CreateIndex": index, "ModifyIndex": index,
        }]);
        assert_eq!(a.json(), want);
    });
}

// req: API-005, CAT-003
#[test]
fn a_definition_cannot_be_filtered_on() {
    on_host("", async |host| {
        with_checks(&host).await;
        // http-api.md §9.17.
        for (path, field) in [
            ("/v1/health/node/ext-1", "Definition"),
            ("/v1/health/service/web", "Checks.Definition"),
        ] {
            let a = get(&host.app, &format!("{path}?filter={field}.Interval==a")).await;
            let want = format!(
                "Failed to create boolean expression evaluator: Selector \"{field}\" is not valid"
            );
            assert_eq!((a.status.as_u16(), a.text()), (500, &*want), "{path}");
        }
    });
}

// req: API-005, CAT-003
#[test]
fn regular_expressions_know_ascii_classes() {
    on_host("", async |host| {
        let outputs = ["a", "5", " ", "\u{e9}", "\u{663}", "\u{a0}", "\u{e9}a"];
        let checks = outputs.map(|o| json!({ "Name": o, "CheckID": o, "Output": o }));
        let body = json!({ "Node": "n", "Address": "192.0.2.1", "Checks": checks });
        register(&host.server, body).await;
        // http-api.md §9.25.
        for (pattern, want) in [
            ("^\\w$", &["a", "5"][..]),
            ("^\\d$", &["5"]),
            ("^\\s$", &[" "]),
            ("\\ba", &["a", "\u{e9}a"]),
            ("^\\pL$", &["a", "\u{e9}"]),
        ] {
            let filter = format!("Output matches `{pattern}`");
            let filter = utf8_percent_encode(&filter, NON_ALPHANUMERIC);
            let a = get(&host.app, &format!("/v1/health/node/n?filter={filter}")).await;
            let found = a.json();
            let found = found.as_array().unwrap().iter();
            let mut found: Vec<_> = found.map(|c| c["Output"].as_str().unwrap()).collect();
            found.sort_unstable();
            let mut want = want.to_vec();
            want.sort_unstable();
            assert_eq!(found, want, "{pattern}");
        }
    });
}

/// A registration of the node `n` with an instance of `web` and the node checks `ids`, each with
/// `output`.
fn with_node_checks(ids: std::ops::Range<usize>, output: &str) -> Value {
    let check = |i| {
        let id = format!("c{i:04}");
        json!({ "Node": "n", "CheckID": id, "Name": id, "Status": "passing", "Output": output })
    };
    json!({
        "Node": "n", "Address": "192.0.2.1", "Service": { "ID": "web", "Service": "web" },
        "Checks": ids.map(check).collect::<Vec<_>>(),
    })
}

// req: API-003, CAT-003, WIRE-004
#[test]
fn a_restore_answers_a_blocked_read_of_many_rows_from_the_new_state() {
    // The instance is a row too. http-api.md §3.4.3 run R: the old body and the old index;
    // ruling: M5-Q74: not from 1000 rows on.
    for (checks, new) in [(998, false), (999, true)] {
        on_host("", async move |host| {
            register(&host.server, with_node_checks(0..checks, "old")).await;
            let path = "/v1/health/service/web";
            let before = get(&host.app, path).await;
            let mut fsm = Fsm::new();
            let restored: RegisterRequest =
                serde_json::from_value(with_node_checks(0..1, "restored")).unwrap();
            fsm.apply(1, 0, &raw(0, &enc(&restored))).unwrap();
            assert!(before.index() > 1);

            let path = format!("{path}?index={}&wait=30s", before.index());
            let read = blocked(&host.app, &path, &host.server).await;
            host.server.restore(archive_of(1, &fsm)).await.unwrap();
            let a = read.await.unwrap();
            if new {
                let body = a.json();
                let checks = body[0]["Checks"].as_array().unwrap();
                let got = (checks.len(), checks[0]["Output"].as_str(), a.index());
                assert_eq!(got, (1, Some("restored"), 1));
            } else {
                assert!(a.body == before.body, "{}", a.text());
                assert_eq!(a.index(), before.index());
            }
        });
    }
}

// req: API-002, CAT-003
#[test]
fn a_list_of_999_rows_and_one_of_1000_have_the_same_form() {
    // From 1000 rows on a list is made in another way (ruling M5-Q74).
    on_host("", async |host| {
        let list = async || get(&host.app, "/v1/health/node/n").await;
        register(&host.server, with_node_checks(0..999, "")).await;
        let few = list().await;
        register(&host.server, with_node_checks(999..1000, "")).await;
        let many = list().await;
        assert_eq!(few.json().as_array().unwrap().len(), 999);
        assert_eq!(many.json().as_array().unwrap().len(), 1000);
        let first = few.text().strip_suffix(']').unwrap();
        let added = many.text().strip_prefix(first).unwrap();
        assert!(added.starts_with(",{") && added.ends_with("}]"), "{added}");
    });
}
