//! `/v1/internal/*` (http-api.md §8, §9.14, §9.16, §9.26).
#![allow(clippy::unwrap_used)] // test-only crate

mod common;

use common::{on_server, request, send, send_body};

const PATH: &str = "/v1/internal/service-virtual-ip";

// req: API-010
#[test]
fn no_service_has_a_virtual_ip() {
    on_server("", async |app| {
        let none = r#"{"Found":false,"UnassignedFrom":null}"#;
        let refused = |text: &str| format!("Request decode failed: {text}");
        let list = "json: cannot unmarshal string into Go struct field \
            AssignServiceManualVIPsRequest.ManualVIPs of type []string";
        let object = "json: cannot unmarshal array into Go value of type \
            structs.AssignServiceManualVIPsRequest";
        // http-api.md §9.16; `fixtures/api/server-agent/logs/f15-1.txt`
        for (query, body, status, text) in [
            ("", "{}", 200, none.to_owned()),
            ("", "null", 200, none.to_owned()),
            (
                "",
                r#"{"Service":"none","ManualVIPs":["240.9.9.9"]}"#,
                200,
                none.to_owned(),
            ),
            (
                "",
                r#"{"Service":"none","ManualVIPs":null}"#,
                200,
                none.to_owned(),
            ),
            ("", r#"{"service":"none"}"#, 200, none.to_owned()),
            ("", r#"{"Service":"none"} x"#, 200, none.to_owned()),
            ("", r#"{"ManualVIPs":"x"}"#, 400, refused(list)),
            ("", "[]", 400, refused(object)),
            (
                "",
                r#"{"Nope":1}"#,
                400,
                refused("json: unknown field \"Nope\""),
            ),
            ("", "", 400, refused("EOF")),
            ("", "  ", 400, refused("EOF")),
            // http-api.md §9.14: the body's counts, not the query's.
            (
                "",
                r#"{"Datacenter":"nope"}"#,
                500,
                "No path to datacenter".to_owned(),
            ),
            ("", r#"{"Datacenter":"unsu-ref"}"#, 200, none.to_owned()),
            ("?dc=nope", "{}", 200, none.to_owned()),
            // http-api.md §9.26
            ("?ns=&partition=&index=abc", "{}", 200, none.to_owned()),
            (
                "?ns=x",
                "{}",
                400,
                "Invalid query parameter: \"ns\" - Namespaces are a Consul Enterprise feature"
                    .to_owned(),
            ),
            (
                "?partition=x",
                "{}",
                400,
                "Invalid query parameter: \"partition\" - Partitions are a Consul Enterprise feature"
                    .to_owned(),
            ),
        ] {
            let a = send_body(&app, "PUT", &format!("{PATH}{query}"), body).await;
            assert_eq!((a.status.as_u16(), a.text()), (status, &*text), "{query} {body}");
            let kind = if status == 200 {
                "application/json"
            } else {
                "text/plain; charset=utf-8"
            };
            assert_eq!(a.header("content-type"), Some(kind));
        }
        let a = send_body(&app, "PUT", PATH, vec![b' '; 524_289]).await;
        let text = "Request body too large, max size: 524288 bytes";
        assert_eq!((a.status.as_u16(), a.text()), (413, text));
    });
}

// req: API-010
#[test]
fn nothing_else_is_there() {
    on_server("", async |app| {
        for method in ["GET", "POST"] {
            let a = send(&app, request(method, PATH)).await;
            assert_eq!(a.status, 405);
            assert_eq!(a.header("allow"), Some("OPTIONS,PUT"));
        }
        // http-api.md §8.3
        for path in ["/v1/internal/rpc/methods", "/v1/internal/nope"] {
            let a = send(&app, request("GET", path)).await;
            assert_eq!(a.status, 404, "{path}");
        }
    });
}
