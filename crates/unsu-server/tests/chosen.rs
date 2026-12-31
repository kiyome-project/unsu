//! What an agent makes of a stream is what `Health.ServiceNodes` answers (CACHE-002, BQ-4; ruling
//! M12-Q8): the encoder of M10, then `Instance::read` and `chosen`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/grpc.rs"]
mod client;
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use client::{Stream, connect, service, up};
use kiyome_core::Rng as _;
use kiyome_testkit::SeededRng;
use serde_json::{Value as Json, json};
use support::{Cluster, Opts, addr, enc, rpc};
use unsu_rpc::subscribe::Payload;
use unsu_server::chosen;
use unsu_structs::{
    CheckServiceNode, IndexedCheckServiceNodes, RegisterRequest, ServiceSpecificRequest,
};

/// A registration with every field that a stream can carry. Not in it, as no stream has it
/// (`agent.md` §11.1): `Connect.SidecarService`, `Proxy.MutualTLSMode`, `IngressHosts` of an
/// upstream, `LocallyRegisteredAsSidecar`; and what a server refuses: `AI`, `PeerName`, `Partition`.
fn whole() -> Json {
    let config = json!({
        "a": 1.5, "b": -3.0, "c": "text", "d": true, "e": null,
        "f": {"g": [1.0, "x", {"h": false}], "i": {}}, "j": [[], [null]],
    });
    let port = |name: &str, default| json!({"Name": name, "Port": 7000, "Default": default});
    let check = |id: &str, service: &str, status: &str| {
        json!({
            "Node": "n", "CheckID": id, "Name": "of it", "Status": status, "Notes": "notes",
            "Output": "out\nput", "ServiceID": service, "ServiceName": "web",
            "ServiceTags": ["v1", ""], "Type": "http", "Interval": "10s", "Timeout": "1.5s",
            "ExposedPort": 21500,
            "Definition": {
                "HTTP": "http://x", "TLSSkipVerify": true, "Header": {"A": ["1", "2"], "B": ["3"]},
                "Method": "PUT", "TCP": "x:1", "Interval": 10_000_000_001_u64,
                "Timeout": 1_500_000_000_u64, "DeregisterCriticalServiceAfter": 60_000_000_000_u64,
                "OutputMaxSize": 4096, "ScriptArgs": ["a", "b"], "DockerContainerID": "c",
                "Shell": "sh", "GRPC": "x:2", "GRPCUseTLS": true, "AliasNode": "n2",
                "AliasService": "s2", "TTL": -1_500_000_000_i64, "Body": "{}",
                "TLSServerName": "name", "H2PING": "x:3", "H2PingUseTLS": true,
                "DisableRedirects": true, "UDP": "x:4", "OSService": "svc", "TCPUseTLS": true,
                "SessionName": "session",
            },
        })
    };
    let proxy = json!({
        "DestinationServiceName": "db", "DestinationServiceID": "db1",
        "LocalServiceAddress": "127.0.0.1", "LocalServicePort": 8080,
        "LocalServiceSocketPath": "/run/l", "Mode": "transparent", "Config": config,
        "LocalServicePorts": [port("main", true)],
        "MeshGateway": {"Mode": "local"},
        "TransparentProxy": {"OutboundListenerPort": 15001, "DialedDirectly": true},
        "Expose": {"Checks": true, "Paths": [{"ListenerPort": 1, "Path": "/p",
            "LocalPathPort": 2, "Protocol": "http2", "ParsedFromCheck": true}]},
        "AccessLogs": {"Enabled": true, "DisableListenerLogs": true, "Type": "file",
            "Path": "/log", "JSONFormat": "{}", "TextFormat": "%X"},
        "EnvoyExtensions": [{"Name": "lua", "Required": true, "Arguments": config,
            "ConsulVersion": ">1", "EnvoyVersion": ">2"}],
        "Upstreams": [{
            "DestinationType": "service", "DestinationNamespace": "ns",
            "DestinationName": "up", "Datacenter": "dc2", "LocalBindAddress": "127.0.0.2",
            "LocalBindPort": 9000, "Config": config, "MeshGateway": {"Mode": "remote"},
            "CentrallyConfigured": true, "LocalBindSocketPath": "/run/u",
            "LocalBindSocketMode": "0600", "DestinationPartition": "part",
            "DestinationPeer": "peer", "DestinationPort": "main",
        }],
    });
    json!({
        "ID": "00000000-0000-4000-8000-000000000001", "Node": "n", "Address": "192.0.2.1",
        "Datacenter": "dc1", "TaggedAddresses": {"lan": "192.0.2.1", "wan": "198.51.100.1"},
        "NodeMeta": {"rack": "r1", "b": "", "a": "x"}, "Locality": {"Region": "r", "Zone": "z"},
        "Service": {
            "Kind": "ingress-gateway", "ID": "web", "Service": "web",
            "Tags": ["v1", "", "v2"], "Address": "192.0.2.9", "Meta": {"z": "1", "y": ""},
            "Port": 80, "SocketPath": "/run/s", "EnableTagOverride": true,
            "Weights": {"Passing": 7, "Warning": 3}, "Locality": {"Region": "r2", "Zone": "z2"},
            "TaggedAddresses": {"lan": {"Address": "192.0.2.9", "Port": 81},
                "wan": {"Address": "198.51.100.9", "Port": 82}},
            "Ports": [port("main", true), port("other", false)],
            "Connect": {"Native": true,
                "PeerMeta": {"SNI": ["s"], "SpiffeID": ["i", "j"], "Protocol": "http"}},
            "Proxy": proxy,
        },
        "Checks": [check("up", "", "passing"), check("Own", "web", "warning")],
    })
}

/// Drops each member and each element with a chance of 1 in 5, but for what names a thing.
fn prune(rng: &SeededRng, value: &mut Json) {
    let goes = |rng: &SeededRng| rng.next_u64().is_multiple_of(5);
    match value {
        Json::Object(members) => {
            members.retain(|k, _| {
                let named = [
                    "Node",
                    "Service",
                    "CheckID",
                    "ID",
                    "ServiceID",
                    "Name",
                    "Port",
                    "Default",
                ];
                named.contains(&k.as_str()) || !goes(rng)
            });
            members.values_mut().for_each(|v| prune(rng, v));
        }
        Json::Array(all) => {
            all.retain(|_| !goes(rng));
            for v in all {
                prune(rng, v);
            }
        }
        _ => {}
    }
}

/// Without what a stream does not tell apart: what is empty is absent.
fn told(value: Json) -> Json {
    match value {
        Json::Object(members) => {
            let members = members.into_iter().map(|(k, v)| (k, told(v)));
            // An empty value within a list or a `Config` stays there.
            let mut members: serde_json::Map<_, _> = members.collect();
            // Absent ones are not in the answer at all.
            members.retain(|k, v| k != "Ports" || *v != json!([]));
            for (key, value) in &mut members {
                let empty = value.as_array().is_some_and(Vec::is_empty)
                    || value.as_object().is_some_and(serde_json::Map::is_empty);
                if empty && !key.starts_with(|c: char| c.is_ascii_lowercase()) {
                    *value = Json::Null;
                }
            }
            members.into()
        }
        Json::Array(all) => all.into_iter().map(told).collect(),
        other => other,
    }
}

/// Where `a` and `b` differ first, and how.
fn difference(a: &Json, b: &Json) -> Option<String> {
    let within = |at: String, a: &Json, b: &Json| Some(format!("{at}/{}", difference(a, b)?));
    match (a, b) {
        (Json::Object(a), Json::Object(b)) if a.keys().eq(b.keys()) => {
            let mut both = a.iter().zip(b.values());
            both.find_map(|((key, a), b)| within(key.clone(), a, b))
        }
        (Json::Array(a), Json::Array(b)) if a.len() == b.len() => {
            let mut both = a.iter().zip(b).enumerate();
            both.find_map(|(i, (a, b))| within(i.to_string(), a, b))
        }
        _ => (a != b).then(|| format!(" {a}\nand\n{b}")),
    }
}

fn all_told(nodes: &[CheckServiceNode]) -> Json {
    let json = |node| told(serde_json::to_value(node).unwrap());
    nodes.iter().map(json).collect()
}

// req: CACHE-002, BQ-4 (ruling M12-Q8)
#[test]
fn the_registration_has_every_field() {
    let RegisterRequest {
        service,
        checks,
        locality,
        node_meta,
        tagged_addresses,
        ..
    } = serde_json::from_value(whole()).unwrap();
    let shown = format!("{service:?} {checks:?} {locality:?} {node_meta:?} {tagged_addresses:?}");
    // A field that is new in the structs shows up here.
    let empty = [": \"\"", ": 0", ": false", ": None", ": Nil"];
    let mut found: Vec<_> = shown
        .split(", ")
        .map(|field| field.rsplit("{ ").next().unwrap())
        .map(|field| field.trim_end_matches([' ', '}', ')', ']']))
        // A key of a map.
        .filter(|field| !field.contains("\": "))
        .filter(|field| empty.iter().any(|e| field.ends_with(e)))
        // The indexes, the check of the node, a port that is not the default one.
        .filter(|f| {
            !["index: 0", "service_id: \"\""]
                .iter()
                .any(|e| f.ends_with(e))
        })
        .collect();
    found.sort_unstable();
    found.dedup();
    assert_eq!(
        found,
        [
            "ai: Nil",
            "ingress_hosts: None",
            "locally_registered_as_sidecar: false",
            "mutual_tls_mode: \"\"",
            "peer_name: \"\"",
            "sidecar_service: None",
        ],
        "{shown}"
    );
}

/// The `i`th registration: some of [`whole`], the first all of it.
fn registration(rng: &SeededRng, i: usize) -> RegisterRequest {
    let mut request = whole();
    if i > 0 {
        prune(rng, &mut request);
    }
    // The case of the letters counts in no order.
    let n = i % 16;
    let name = format!("{}{n}", ["n", "N"][n % 2]);
    request["ID"] = format!("00000000-0000-4000-8000-0000000000{n:02}").into();
    request["Node"] = name.clone().into();
    request["Address"] = "192.0.2.1".into();
    if request["Service"]["Ports"].is_array() {
        // Its default one becomes the port; both are refused.
        request["Service"]["Port"] = 0.into();
    }
    let id = ["web", "Alpha", "beta"][i % 3];
    request["Service"]["ID"] = id.into();
    for check in request["Checks"].as_array_mut().into_iter().flatten() {
        check["Node"] = name.clone().into();
        if check["ServiceID"] != "" {
            check["ServiceID"] = id.into();
        }
        let status = ["passing", "passing", "warning", "critical"];
        check["Status"] = status[pick(rng, 4)].into();
    }
    serde_json::from_value(request).unwrap()
}

fn pick(rng: &SeededRng, of: usize) -> usize {
    usize::try_from(rng.next_u64()).unwrap() % of
}

/// The instances of `web` as a stream has them.
async fn streamed() -> support::Result<BTreeMap<(String, String), Arc<CheckServiceNode>>> {
    let mut stream = Stream::open(&mut connect(1).await?, &service("WEB"))
        .await?
        .map_err(|end| format!("{end:?}"))?;
    let mut rows = BTreeMap::new();
    loop {
        match stream.next().await?.unwrap().payload.unwrap() {
            Payload::Health(health) => {
                let row = health.instance.unwrap().read()?;
                let name = row.node.as_ref().unwrap().node.to_lowercase();
                let id = row.service.as_ref().unwrap().id.to_lowercase();
                assert!(rows.insert((name, id), Arc::new(row)).is_none());
            }
            Payload::EndOfSnapshot(true) => return Ok(rows),
            other => panic!("{other:?}"),
        }
    }
}

// req: CACHE-002, BQ-4 (ruling M12-Q8)
#[test]
fn a_view_answers_as_the_server() {
    const FILTERS: [&str; 9] = [
        "",
        "",
        "Service.Port == 80",
        "v1 in Service.Tags and Node.Meta.rack == r1",
        "Checks.Status != passing",
        "Service.Meta is empty or Checks is empty",
        "Service.Proxy.Config is not empty",
        "Service.Connect.Native == true",
        "Node.Node matches \"^[Nn]2\"",
    ];
    let mut sim = support::sim(200);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let rng = SeededRng::new(12);
        let mut taken = 0;
        for i in 0..90 {
            let request = registration(&rng, i);
            let done = rpc(&addr(1), "Catalog.Register", &enc(&request)).await;
            taken += u64::from(done.is_ok());
            assert!(i > 0 || done.is_ok(), "{done:?}");
        }
        assert!(taken > 50, "{taken} registered");

        let rows = streamed().await?;
        assert!(rows.len() > 20, "{}", rows.len());

        let mut kept = 0;
        for _ in 0..400 {
            let pick = |of| pick(&rng, of);
            let tags = [
                vec![],
                vec!["v1"],
                vec!["v1", "v2", "v1"],
                vec!["V1"],
                vec![""],
            ];
            let meta = [
                None,
                None,
                Some(("rack", "r1")),
                Some(("b", "")),
                Some(("no", "")),
            ];
            let request = ServiceSpecificRequest {
                service_name: "Web".into(),
                filter: FILTERS[pick(FILTERS.len())].into(),
                health_filter_type: [0, 0, 1, 2, 3][pick(5)],
                tag_filter: pick(2) == 0,
                service_tag: ["", "v2"][pick(2)].into(),
                service_tags: Some(tags[pick(5)].iter().map(ToString::to_string).collect()),
                node_meta_filters: meta[pick(5)]
                    .map(|(k, v)| [(k.to_owned(), v.to_owned())].into_iter().collect()),
                connect: pick(30) == 0,
                ..ServiceSpecificRequest::default()
            };
            let reply = rpc(&addr(1), "Health.ServiceNodes", &enc(&request)).await?;
            let reply: IndexedCheckServiceNodes = kiyome_codec::from_slice(&reply)?;
            let (own, permit) = chosen(&request, rows.values().cloned()).await?;
            assert!(!request.filter.is_empty() || permit.is_long() || own.len() < 100);
            kept += own.len();
            let theirs = reply.nodes.unwrap_or_default();
            let differ = difference(&all_told(&own), &all_told(&theirs));
            assert_eq!(differ, None, "{request:?}");
        }
        assert!(kept > 1000, "{kept} rows");

        for filter in ["Nope == 1", "==", "Checks.Definition.HTTP == x"] {
            let request = ServiceSpecificRequest {
                service_name: "web".into(),
                filter: filter.into(),
                ..ServiceSpecificRequest::default()
            };
            let own = chosen(&request, rows.values().cloned()).await;
            let theirs = rpc(&addr(1), "Health.ServiceNodes", &enc(&request)).await;
            let theirs = theirs.unwrap_err().to_string();
            let own = own.map(|_| ()).unwrap_err();
            assert!(theirs.ends_with(&own), "{own} {theirs}");
        }
        Ok(())
    });
    sim.run().unwrap();
}
