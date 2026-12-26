//! The coordinate routes (http-api.md §7.1; server.md §5.6); what their write shares with those of
//! the catalog is in `catalog.rs`.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate

mod common;

use common::{
    Host, assert_steps, get, on_host, on_server, recorded, register, register_recorded, send_body,
    support,
};
use serde_json::{Value, json};
use unsu_structs::Coordinate;

/// Writes the coordinate of the step `update-ext1` for `node`, as the leader's flush does.
async fn update(host: &Host, node: &str) {
    update_in(host, node, "").await;
}

/// As [`update`], in `segment`.
async fn update_in(host: &Host, node: &str, segment: &str) {
    let body = recorded("coordinate", "update-ext1").body;
    let coordinate = Coordinate {
        coord: serde_json::from_value(body["Coord"].clone()).unwrap(),
        node: node.into(),
        segment: segment.into(),
        ..Coordinate::default()
    };
    // As `support::coordinate_batch`, with a segment.
    let entry = support::raw(0x86, &support::enc(&[coordinate]));
    host.server.propose(entry).await.unwrap();
}

// req: API-001, API-002, API-003, API-004, CAT-003
#[test]
fn recorded_coordinate_reads_match() {
    on_host("", async |host| {
        register_recorded(&host.server, "coordinate", &["register-ext1"]).await;
        assert_steps(&host.app, "coordinate", &["node-before-update"]).await;
        update(&host, "ext-1").await;
        let steps = [
            "node-ext1",
            "node-ghost",
            "node-unknown",
            "node-dc-unknown",
            "node-put",
            "nodes-put",
            "datacenters-put",
        ];
        assert_steps(&host.app, "coordinate", &steps).await;
    });
}

// req: API-001, API-002, API-003, CAT-003
#[test]
fn coordinate_writes_answer_as_recorded() {
    on_host("", async |host| {
        let steps = [
            "register-ext1",
            "update-ext1",
            "update-ghost",
            "node-ext1",
            "update-ext1-again",
            "node-ext1-replaced",
            "node-ghost",
            "update-short-vec",
            "update-bad-json",
            "update-bad-type",
            "update-empty-body",
            "update-dc-unknown",
            "update-post",
            "node-ext1-stale",
        ];
        assert_steps(&host.app, "coordinate", &steps).await;
        // http-api.md §7.1
        let a = get(&host.app, "/v1/coordinate/update").await;
        assert_eq!(
            (a.status.as_u16(), a.header("allow")),
            (405, Some("OPTIONS,PUT"))
        );
    });
}

// req: API-003
#[test]
fn the_query_names_the_datacenter_before_the_body() {
    on_server("", async |app| {
        let update = async |query: &str, dc: &str| {
            let mut body = recorded("coordinate", "update-ghost").body;
            body["Datacenter"] = dc.into();
            let path = format!("/v1/coordinate/update{query}");
            let a = send_body(&app, "PUT", &path, body.to_string()).await;
            (a.status.as_u16(), a.text().to_owned())
        };
        // http-api.md §9.14
        for (query, dc, status) in [
            ("?dc=nope", "", 500),
            ("?dc=nope", "unsu-ref", 500),
            ("", "nope", 500),
            ("?dc=", "nope", 500),
            ("?dc=unsu-ref", "nope", 200),
            ("", "unsu-ref", 200),
        ] {
            let text = if status == 200 {
                ""
            } else {
                "No path to datacenter"
            };
            assert_eq!(
                update(query, dc).await,
                (status, text.into()),
                "{query} {dc}"
            );
        }
    });
}

// req: API-001, API-002, API-004
#[test]
fn nodes_lists_the_segment_asked_for() {
    on_host("", async |host| {
        let nodes = async |query: &str| {
            let a = get(&host.app, &format!("/v1/coordinate/nodes?{query}")).await;
            assert_eq!(a.status, 200, "{query}");
            assert!(a.header("x-consul-index").is_some(), "{query}");
            a.json()
        };
        assert_eq!(nodes("").await, json!([]));
        for node in ["b", "a"] {
            register(
                &host.server,
                json!({ "Node": node, "Address": "192.0.2.51" }),
            )
            .await;
            update(&host, node).await;
        }
        let names = async |query: &str| -> Vec<String> {
            let list = nodes(query).await;
            let list = list.as_array().unwrap().iter();
            list.map(|n| n["Node"].as_str().unwrap().into()).collect()
        };
        // http-api.md §7.1; `coordinate-cluster`, steps `nodes-filter-ignored` and
        // `nodes-segment-unknown`.
        for query in ["", "segment=", "filter=Node==a"] {
            assert_eq!(names(query).await, ["a", "b"], "{query}");
        }
        assert_eq!(nodes("segment=seg1").await, json!([]));
        update_in(&host, "b", "seg1").await;
        assert_eq!(names("segment=seg1").await, ["b"]);
        assert_eq!(nodes("segment=seg1").await[0]["Segment"], "seg1");
        assert_eq!(nodes("segment=seg2").await, json!([]));
        // That an empty one leaves `b` in `seg1` out is unsu's choice.
        assert_eq!(names("segment=").await, ["a", "b"]);
        assert_eq!(names("").await, ["a", "b", "b"]);
    });
}

// req: API-001, API-002, API-004
#[test]
fn datacenters_has_no_index_headers() {
    on_server("", async |app| {
        // `coordinate-cluster`, step `datacenters`. `dc` changes nothing: the probe `f3-headers`
        // of http-api.md §9.6 lists every answer to `?dc=nope` but a 200, and not this one.
        for query in ["", "dc=nope", "filter=Nope"] {
            let a = get(&app, &format!("/v1/coordinate/datacenters?{query}")).await;
            // A server without gossip pools knows no coordinates.
            let want =
                json!([{ "Datacenter": "unsu-ref", "AreaID": "wan", "Coordinates": Value::Null }]);
            assert_eq!((a.status.as_u16(), a.json()), (200, want), "{query}");
            for header in ["index", "knownleader", "lastcontact", "query-backend"] {
                assert_eq!(a.header(&format!("x-consul-{header}")), None, "{query}");
            }
        }
    });
}

// req: API-002, CAT-003
#[test]
fn coordinate_shows_the_requests_spelling() {
    on_host("", async |host| {
        let node = json!({ "Node": "Web-1", "Address": "192.0.2.51" });
        register(&host.server, node).await;
        update(&host, "Web-1").await;
        // server.md §5.6.
        for name in ["web-1", "WEB-1", "Web-1"] {
            let a = get(&host.app, &format!("/v1/coordinate/node/{name}")).await;
            assert_eq!(a.json()[0]["Node"], name);
        }
        let list = get(&host.app, "/v1/coordinate/nodes").await.json();
        assert_eq!(list[0]["Node"], "Web-1");
    });
}

// req: API-003
#[test]
fn an_empty_parameter_is_400() {
    on_server("", async |app| {
        // http-api.md §9.3.
        let a = get(&app, "/v1/coordinate/node/").await;
        assert_eq!((a.status.as_u16(), a.text()), (400, "Missing node name"));
    });
}
