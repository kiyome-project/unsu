//! The session reads (http-api.md §4.6, §9.3).
#![allow(clippy::unwrap_used)] // test-only crate

mod common;

use common::{assert_answer, assert_steps, call, get, on_host, on_server, recorded, register};
use serde_json::json;
use unsu_rpc::Request;
use unsu_structs::{Session, SessionRequest};

// req: API-001, API-002, API-004
#[test]
fn recorded_session_reads_match() {
    on_host("", async |host| {
        assert_steps(&host.app, "session", &["list-empty"]).await;
        let node = json!({
            "Node": "client-1",
            "Address": "192.0.2.51",
            "Check": { "CheckID": "serfHealth", "Name": "Serf Health Status", "Status": "passing" },
        });
        register(&host.server, node).await;
        // The fields of the step `create-full`.
        let request = SessionRequest {
            datacenter: "unsu-ref".into(),
            op: "create".into(),
            session: Session {
                name: "full".into(),
                node: "client-1".into(),
                behavior: "delete".into(),
                ttl: "60s".into(),
                lock_delay: 5_000_000_000,
                node_checks: Some(vec!["serfHealth".into()]),
                ..Session::default()
            },
            ..SessionRequest::default()
        };
        let id: String = call(&host.server, Request::SessionApply(Box::new(request))).await;
        let info = recorded("session", "info-full").with("s2", &id);
        assert_answer(&host.app, &info).await;
        let steps = ["info-unknown", "list-full", "node-full", "node-unknown"];
        assert_steps(&host.app, "session", &steps).await;
    });
}

// req: API-003
#[test]
fn an_empty_parameter_is_400() {
    on_server("", async |app| {
        // http-api.md §9.3.
        for (path, want) in [
            ("/v1/session/info/", "Missing session"),
            ("/v1/session/node/", "Missing node name"),
        ] {
            let a = get(&app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (400, want), "{path}");
            assert_eq!(a.header("x-consul-index"), None, "{path}");
        }
    });
}
