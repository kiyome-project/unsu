//! The catalog reads (http-api.md §4.3, §7.7, §9.4).
#![allow(clippy::unwrap_used, clippy::panic)] // test-only crate

mod common;

use common::{
    Host, assert_steps, get, on_host, on_server, recorded, register, register_recorded, support,
};
use serde_json::{Value, json};
use unsu_structs::CoordinateCoordinate;

/// The three registrations of `catalog`.
async fn with_catalog(host: &Host) {
    let steps = [
        "register-ext1",
        "register-ext1-second-service",
        "register-ext2",
    ];
    register_recorded(&host.server, "catalog", &steps).await;
}

// req: API-001, API-002, API-005, CAT-001
#[test]
fn recorded_catalog_reads_match() {
    on_host("", async |host| {
        with_catalog(&host).await;
        let steps = [
            "nodes",
            "nodes-node-meta",
            "nodes-node-meta-r2",
            "services-node-meta",
            "service-web",
            "service-web-tag",
            "service-web-filter",
            "service-unknown",
            "node-ext1",
            "node-unknown",
            "node-services-ext1",
            "datacenters",
            "nodes-bad-filter",
        ];
        assert_steps(&host.app, "catalog", &steps).await;
    });
}

// req: API-001, API-002, API-004, CAT-003
#[test]
fn near_and_node_meta_match() {
    on_host("", async |host| {
        let nodes = ["ext1", "ext2", "ext3"];
        let register = nodes.map(|n| format!("register-{n}"));
        register_recorded(
            &host.server,
            "near-node-meta",
            &register.each_ref().map(|s| &**s),
        )
        .await;
        let coords = nodes.map(|n| {
            let body = recorded("near-node-meta", &format!("coord-{n}")).body;
            let coord: CoordinateCoordinate =
                serde_json::from_value(body["Coord"].clone()).unwrap();
            (body["Node"].as_str().unwrap().to_owned(), coord)
        });
        let batch = coords.each_ref().map(|(node, c)| (&**node, c.clone()));
        let entry = support::coordinate_batch(&batch);
        host.server.propose(entry).await.unwrap();
        let steps = [
            "nodes-near-ext3",
            "nodes-near-ext2",
            "service-near-ext3",
            "service-near-ext2",
            "health-service-near-ext3",
            "health-checks-near-ext3",
            "health-state-near-ext3",
            "health-service-near-ext3-passing",
            "service-near-ext3-stale",
            "health-node-near",
            "health-service-node-meta-r1",
            "health-service-node-meta-two",
            "health-service-node-meta-none",
            "health-service-node-meta-malformed",
            "health-checks-node-meta-r2",
            "health-state-node-meta-r2",
            "health-node-node-meta-ignored",
            "service-node-meta-near",
            "nodes-node-meta-malformed",
        ];
        assert_steps(&host.app, "near-node-meta", &steps).await;
    });
}

// req: API-001, API-002
#[test]
fn services_lists_names_and_tags() {
    on_host("", async |host| {
        let services = "/v1/catalog/services";
        // http-api.md §9.4: an empty list is no `null`.
        assert_eq!(get(&host.app, services).await.text(), "{}");
        with_catalog(&host).await;
        // As recorded, without the service `consul` of the reference's own servers.
        let want = json!({ "api": [], "web": ["v1", "primary", "v2"] });
        assert_eq!(get(&host.app, services).await.json(), want);
    });
}

// req: API-004
#[test]
fn index_headers_follow_the_rows() {
    on_host("", async |host| {
        let check = async || {
            let a = get(&host.app, "/v1/catalog/nodes").await;
            let nodes = a.json();
            let indexes = nodes.as_array().unwrap().iter();
            let highest = indexes.map(|n| n["ModifyIndex"].as_u64().unwrap()).max();
            assert_eq!(Some(a.index()), highest);
            a.index()
        };
        with_catalog(&host).await;
        let before = check().await;
        let body = json!({ "Node": "ext-3", "Address": "192.0.2.53" });
        register(&host.server, body).await;
        assert!(check().await > before);
    });
}

// req: API-002
#[test]
fn absent_fields_are_shown_as_recorded() {
    on_host("", async |host| {
        for path in ["/v1/catalog/nodes", "/v1/catalog/service/web"] {
            assert_eq!(get(&host.app, path).await.text(), "[]", "{path}");
        }
        let node = json!({ "Node": "bare", "Address": "192.0.2.1" });
        register(&host.server, node.clone()).await;
        let body = async |path: &str| get(&host.app, path).await.json();
        // http-api.md §9.4: a node without services.
        assert_eq!(body("/v1/catalog/node/bare").await["Services"], json!({}));
        let list = "/v1/catalog/node-services/bare";
        assert_eq!(body(list).await["Services"], Value::Null);
        let unknown = body("/v1/catalog/node-services/nope").await;
        assert_eq!(unknown, json!({ "Node": null, "Services": null }));

        let mut with_service = node;
        with_service["Service"] = json!({ "Service": "web" });
        register(&host.server, with_service.clone()).await;
        // `fixtures/api/recorded/index-tables.json`, step `service-health-service`.
        let health = body("/v1/health/service/web").await[0].clone();
        assert_eq!(health["Checks"], json!([]));

        with_service["Check"] = json!({ "CheckID": "c", "Name": "c", "ServiceID": "web" });
        register(&host.server, with_service).await;
        // http-api.md §9.4, the last table.
        let on_node = body("/v1/catalog/node/bare").await["Services"]["web"].clone();
        let in_list = body(list).await["Services"][0].clone();
        let health = body("/v1/health/service/web").await[0].clone();
        for service in [&on_node, &in_list, &health["Service"]] {
            assert_eq!(
                (&service["Tags"], &service["Meta"]),
                (&json!([]), &Value::Null)
            );
            assert_eq!(service["Weights"], json!({ "Passing": 1, "Warning": 1 }));
            let service = service.as_object().unwrap();
            assert!(!service.contains_key("TaggedAddresses") && !service.contains_key("Port"));
        }
        let service = body("/v1/catalog/service/web").await[0].clone();
        assert_eq!(service["ServiceTags"], json!([]));
        assert_eq!(service["ServiceMeta"], json!({}));
        assert_eq!(
            (&service["ServicePort"], &service["NodeMeta"]),
            (&json!(0), &Value::Null)
        );
        for path in ["node/bare", "checks/web", "state/any"] {
            let check = body(&format!("/v1/health/{path}")).await[0].clone();
            assert_eq!(check["ServiceTags"], json!([]), "{path}");
        }
        assert_eq!(health["Checks"][0]["ServiceTags"], json!([]));
        assert_eq!(health["Node"]["Meta"], Value::Null);
    });
}

// req: API-004
#[test]
fn every_tag_must_match() {
    on_host("", async |host| {
        with_catalog(&host).await;
        for route in ["/v1/catalog/service/web", "/v1/health/service/web"] {
            // http-api.md §9.10.
            for (query, want) in [
                ("tag=v1", 1),
                ("tag=v1&tag=primary", 1),
                ("tag=v1&tag=v2", 0),
                ("tag=", 0),
                ("tag=v1&tag=", 0),
                ("", 2),
            ] {
                let a = get(&host.app, &format!("{route}?{query}")).await;
                assert_eq!(a.json().as_array().unwrap().len(), want, "{route}?{query}");
            }
        }
    });
}

// req: API-003
#[test]
fn an_empty_parameter_is_400() {
    on_server("", async |app| {
        // http-api.md §9.3; the text for a state is unsu's.
        for (path, want) in [
            ("/v1/catalog/node/", "Missing node name"),
            ("/v1/catalog/node-services/", "Missing node name"),
            ("/v1/catalog/service/", "Missing service name"),
            ("/v1/health/node/", "Missing node name"),
            ("/v1/health/checks/", "Missing service name"),
            ("/v1/health/service/", "Missing service name"),
            ("/v1/health/state/", "Missing check state"),
        ] {
            let a = get(&app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (400, want), "{path}");
            assert_eq!(a.header("x-consul-index"), None, "{path}");
        }
        for path in [
            "/v1/catalog/node/%2E%2E",
            "/v1/catalog/node/a%2Fb",
            "/v1/catalog/node/a/b",
        ] {
            let a = get(&app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (200, "null"), "{path}");
        }
        assert_eq!(get(&app, "/v1/health/service/a/b").await.text(), "[]");
    });
}

// req: API-001, API-003
#[test]
fn datacenters_ignores_the_datacenter() {
    on_server("", async |app| {
        let datacenters =
            async |query: &str| get(&app, &format!("/v1/catalog/datacenters?{query}")).await;
        // http-api.md §9.5, §9.6.
        for query in ["dc=nope", "dc=unsu-ref", "filter=Nope==1"] {
            let a = datacenters(query).await;
            assert_eq!((a.status.as_u16(), a.text()), (200, "[\"unsu-ref\"]"));
        }
        // ruling: M5-Q37: Consul ignores these too.
        for query in ["index=abc", "ns=x"] {
            assert_eq!(datacenters(query).await.status, 400, "{query}");
        }
    });
}
