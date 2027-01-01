//! What `Txn.Apply` does with the objects of the catalog before its proposal (`http-api.md` §9.14,
//! §9.21; rulings M5-Q53, Q55).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::needless_pass_by_value
)] // test-only crate

mod support;

use kiyome_rpc::CallError;
use serde_json::{Value, json};
use support::{Cluster, Opts, Result, addr, enc, kv_set, rpc, sim, w17, wait_until};
use unsu_rpc::Request;
use unsu_server::raft::MAX_ENTRY;
use unsu_server::{REQUEST_TOO_LARGE, Server};
use unsu_structs::{
    HealthCheck, Node, NodeService, TxnReadResponse, TxnRequest, TxnResponse, Weights,
};

/// Runs `test` on the one server of the datacenter `unsu-ref`.
fn on_reference<T: Future<Output = Result> + 'static>(test: impl FnOnce(Server) -> T + 'static) {
    let mut sim = sim(60);
    let opts = Opts {
        hcl: "datacenter = \"unsu-ref\"".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        test(c.server(1).unwrap()).await
    });
    sim.run().unwrap();
}

fn node(node: Value) -> Value {
    json!({"Node": {"Verb": "set", "Node": node}})
}

/// `service` on the node `n`.
fn service(service: Value) -> Value {
    json!({"Service": {"Verb": "set", "Node": "n", "Service": service}})
}

fn check(check: Value) -> Value {
    json!({"Check": {"Verb": "set", "Check": check}})
}

/// The answer of server `i` to a transaction of `ops`.
async fn txn(i: usize, ops: &[Value]) -> TxnResponse {
    let reply = rpc(&addr(i), "Txn.Apply", &enc(&json!({"Ops": ops}))).await;
    kiyome_codec::from_slice(&reply.unwrap()).unwrap()
}

/// As [`txn`] on server 1; it must succeed.
async fn done(ops: &[Value]) {
    let answer = txn(1, ops).await;
    assert_eq!(answer.errors, None, "{ops:?}");
}

fn stored_node(s: &Server, name: &str) -> Node {
    (**s.reader().snapshot().node(name).unwrap()).clone()
}

fn stored_service(s: &Server, id: &str) -> Option<NodeService> {
    let snap = s.reader().snapshot();
    snap.node_service("n", id).map(|s| (**s).clone())
}

fn stored_check(s: &Server, id: &str) -> HealthCheck {
    let snap = s.reader().snapshot();
    let check = snap.node_checks("n").find(|c| c.check_id == id);
    (**check.unwrap()).clone()
}

// req: TXN-001, CAT-001
#[test]
fn a_txn_stores_the_defaults_of_a_registration() {
    on_reference(async |s| {
        // http-api.md §9.14, §9.21; ruling M5-Q53
        done(&[
            node(json!({"Node": "n"})),
            node(json!({"Node": "far", "Datacenter": "nope"})),
            service(json!({"Service": "web", "Tags": ["a"]})),
            service(json!({
                "Service": "zero", "Weights": {}, "Proxy": {"LocalServicePorts": []}
            })),
            check(json!({"Node": "n", "Name": "c", "Definition": {"TTL": 10}})),
            check(json!({"Node": "n", "CheckID": "id", "Status": "passing",
                "ServiceName": "x", "ServiceTags": ["t"], "Type": "x"})),
        ])
        .await;
        assert_eq!(stored_node(&s, "n").datacenter, "unsu-ref");
        assert_eq!(stored_node(&s, "far").datacenter, "nope");
        for id in ["web", "zero"] {
            let got = stored_service(&s, id).unwrap();
            let want = NodeService {
                id: id.into(),
                service: id.into(),
                tags: got.tags.clone(),
                weights: Some(Box::new(Weights {
                    passing: 1,
                    warning: 1,
                })),
                create_index: got.create_index,
                modify_index: got.modify_index,
                ..NodeService::default()
            };
            assert_eq!(got, want);
        }
        let c = stored_check(&s, "c");
        assert_eq!((&*c.name, &*c.status, &*c.r#type), ("c", "critical", ""));
        let id = stored_check(&s, "id");
        assert_eq!((&*id.name, &*id.status, &*id.r#type), ("", "passing", "x"));
        assert_eq!(id.service_name, "x");
        assert_eq!(id.service_tags, Some(vec!["t".to_owned()]));

        // Those of its service replace them. A `cas` is a write as well.
        let mut bound = check(json!({"Node": "n", "Name": "b", "ServiceID": "web",
            "ServiceName": "x", "ServiceTags": ["t"]}));
        bound["Check"]["Verb"] = json!("cas");
        done(&[bound]).await;
        let b = stored_check(&s, "b");
        assert_eq!((&*b.service_name, &*b.status), ("web", "critical"));
        assert_eq!(b.service_tags, Some(vec!["a".to_owned()]));

        // Not for the other verbs: `get` and `delete` need the `CheckID`.
        let mut unnamed = check(json!({"Node": "n", "Name": "c"}));
        for (verb, refused) in [("get", true), ("delete", false)] {
            unnamed["Check"]["Verb"] = json!(verb);
            let answer = txn(1, std::slice::from_ref(&unnamed)).await;
            assert_eq!(answer.errors.is_some(), refused, "{verb}");
        }
        assert_eq!(stored_check(&s, "c"), c);
        Ok(())
    });
}

/// Asserts that `sent` sets every field of the object `T` but those in `but`.
fn sets_every_field<T: Default + serde::Serialize>(sent: &T, but: &[&str]) {
    let [sent, unset] = [sent, &T::default()].map(|o| serde_json::to_value(o).unwrap());
    for (key, value) in unset.as_object().unwrap() {
        assert_eq!(sent[key] == *value, but.contains(&&**key), "{key}");
    }
}

// req: TXN-001, CAT-001
#[test]
fn a_txn_keeps_every_field() {
    on_reference(async |s| {
        // ruling: M5-Q55. A real server loses some of them over HTTP (http-api.md §9.21).
        let port = json!([{"Name": "a", "Port": 80, "Default": true}]);
        let full = json!({
            "ID": "s1", "Service": "s", "Kind": "k", "Address": "192.0.2.7", "Tags": ["t"],
            "Meta": {"m": "v"}, "SocketPath": "/s", "Ports": port, "EnableTagOverride": true,
            "Weights": {"Passing": 3, "Warning": 2}, "LocallyRegisteredAsSidecar": true,
            "Locality": {"Region": "r", "Zone": "z"},
            "TaggedAddresses": {"lan": {"Address": "192.0.2.8", "Port": 8}},
            "Connect": {"Native": true, "SidecarService": {"Port": 9},
                "PeerMeta": {"SNI": ["x"], "Protocol": "tcp"}},
            "Proxy": {
                "AccessLogs": {"Enabled": true, "Type": "file", "Path": "/l"},
                "Config": {"a": 1}, "DestinationServiceID": "d1", "DestinationServiceName": "d",
                "EnvoyExtensions": [{"Name": "e", "Required": true}],
                "Expose": {"Checks": true, "Paths": [{"Path": "/p", "ListenerPort": 1}]},
                "LocalServiceAddress": "127.0.0.1", "LocalServicePort": 5,
                "LocalServicePorts": ["a"], "LocalServiceSocketPath": "/x",
                "MeshGateway": {"Mode": "local"}, "Mode": "direct", "MutualTLSMode": "strict",
                "TransparentProxy": {"OutboundListenerPort": 6, "DialedDirectly": true},
                "Upstreams": [{"DestinationName": "u", "LocalBindPort": 4}]
            }
        });
        let mut want: NodeService = serde_json::from_value(full.clone())?;
        // A service has `Port` or `Ports`, and one with a peer or an `AI` is refused.
        let but = ["AI", "CreateIndex", "ModifyIndex", "PeerName", "Port"];
        sets_every_field(&want, &but);
        sets_every_field(&want.proxy, &[]);
        let locality = json!({"Region": "r", "Zone": "z"});
        done(&[
            node(json!({"Node": "n", "Locality": locality})),
            service(full),
            check(json!({"Node": "n", "CheckID": "c", "Definition": {"UDP": "u"}})),
        ])
        .await;
        let got = stored_service(&s, "s1").unwrap();
        (want.create_index, want.modify_index) = (got.create_index, got.modify_index);
        // The port of the default entry (§9.20).
        want.port = 80;
        assert_eq!(got, want);
        let got = serde_json::to_value(stored_node(&s, "n").locality)?;
        assert_eq!(got, locality);
        assert_eq!(stored_check(&s, "c").definition.udp, "u");
        Ok(())
    });
}

// req: TXN-001, CAT-001
#[test]
fn a_txn_checks_a_service_as_a_registration_does() {
    on_reference(async |s| {
        done(&[node(json!({"Node": "n"}))]).await;
        // http-api.md §9.21; 4 of the 26 services are good
        let log = w17("\n== 3. ", "\n== 4. ");
        let (mut refusals, mut good, mut more) = (0, 0, "");
        for line in log.lines().skip(1) {
            if let Some(line) = line.strip_prefix("  ").filter(|l| l.starts_with('"')) {
                more = line;
            }
            let Some(answer) = line.strip_prefix("    0x04 txn: Error \"\", Errors ") else {
                continue;
            };
            let sent: Value = serde_json::from_str(&format!(r#"{{"Service":"s",{more}}}"#))?;
            let (errors, result) = answer.rsplit_once("; ").unwrap();
            let errors: Value = serde_json::from_str(errors)?;
            let index = s.reader().snapshot().index();
            let got = txn(1, &[service(sent.clone())]).await;
            if errors.is_null() {
                assert_eq!(got.errors, None, "{sent}");
                let want: Value = serde_json::from_str(result.strip_prefix("stored ").unwrap())?;
                let got = stored_service(&s, "s").unwrap();
                assert_eq!(got.port, want["Port"], "{sent}");
                assert_eq!(serde_json::to_value(&got.ports)?, want["Ports"]);
                let sidecar = got.connect.sidecar_service.is_some();
                assert_eq!(sidecar, !want["SidecarService"].is_null(), "{sent}");
                let mut gone = service(json!({"ID": "s", "Service": "s"}));
                gone["Service"]["Verb"] = json!("delete");
                done(&[gone]).await;
                good += 1;
            } else {
                assert_eq!(result, "not stored");
                assert_eq!(serde_json::to_value(&got.errors)?, errors, "{sent}");
                assert_eq!(got.results, None);
                assert_eq!(stored_service(&s, "s"), None);
                assert_eq!(s.reader().snapshot().index(), index);
                refusals += 1;
            }
        }
        assert_eq!((refusals, good), (22, 4));
        // The index of the operation, and each one that is refused.
        let bad = service(json!({"Service": "s", "AI": {}}));
        let ops = [service(json!({"Service": "s"})), bad.clone(), bad];
        let errors = txn(1, &ops).await.errors.unwrap();
        assert_eq!(
            errors.iter().map(|e| e.op_index).collect::<Vec<_>>(),
            [1, 2]
        );
        assert_eq!(stored_service(&s, "s"), None);
        Ok(())
    });
}

// req: TXN-001, WIRE-004
#[test]
fn a_txn_that_would_grow_too_large_is_refused() {
    on_reference(async |s| {
        // ruling: M5-Q50
        done(&[node(json!({"Node": "n"}))]).await;
        let index = s.reader().snapshot().index();
        let request = |notes: usize| -> TxnRequest {
            let check = check(json!({"Node": "n", "Name": "c", "Notes": "x".repeat(notes)}));
            serde_json::from_value(json!({"Ops": [check]})).unwrap()
        };
        let head = enc(&request(3 << 20)).len() - (3 << 20);
        // The type byte, and the `CheckID` and `Status` that are filled in.
        let fits = MAX_ENTRY - 1 - head - "ccritical".len();
        let refused = request(fits + 1);
        let body = enc(&refused);
        assert!(body.len() + 1 < MAX_ENTRY);
        let Err(CallError::Remote(got)) = rpc(&addr(1), "Txn.Apply", &body).await else {
            panic!("not refused");
        };
        assert_eq!(got, REQUEST_TOO_LARGE);
        let client = "192.0.2.9:40000".parse()?;
        let got = s.call(Request::TxnApply(Box::new(refused)), client).await;
        assert_eq!(got.err().as_deref(), Some(REQUEST_TOO_LARGE));
        assert_eq!(s.reader().snapshot().index(), index);
        rpc(&addr(1), "Txn.Apply", &enc(&request(fits))).await?;
        assert_eq!(stored_check(&s, "c").notes.len(), fits);
        Ok(())
    });
}

// req: TXN-001, ARC-6
#[test]
fn the_results_of_a_txn_are_limited() {
    // ruling: M5-Q64
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        for i in 0..32 {
            let set = kv_set(&format!("k/{i:02}"), vec![b'v'; 1 << 20]);
            c.propose(&c.all(), set).await?;
        }
        wait_until("every server to know the leader", || {
            let known = |i: &usize| c.server(*i).and_then(|s| s.leader_addr());
            c.all().iter().all(|i| known(i) == Some(addr(leader)))
        })
        .await?;
        let index = c.converged(&c.all()).await?.index();
        let kv = |verb: &str, key: &str| json!({"KV": {"Verb": verb, "DirEnt": {"Key": key}}});
        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        for i in [leader, follower] {
            let answer = txn(i, &[kv("set", "new"), kv("get-tree", "k/")]).await;
            let text = "the answer to the transaction would take more than 33554432 bytes, \
                        ask for less at once";
            let errors = answer.errors.unwrap();
            let got: Vec<_> = errors.iter().map(|e| (e.op_index, &*e.what)).collect();
            assert_eq!((got, answer.results), (vec![(1, text)], None), "s{i}");
            assert_eq!(c.server(leader).unwrap().reader().snapshot().index(), index);
        }
        c.propose(&c.all(), kv_set("k/31", b"v".to_vec())).await?;
        for i in [leader, follower] {
            let answer = txn(i, &[kv("get-tree", "k/")]).await;
            assert_eq!(answer.errors, None, "s{i}");
            assert_eq!(answer.results.unwrap().len(), 32, "s{i}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// The answer of server `i` to `Txn.Read` with `request`.
async fn read(i: usize, request: Value) -> std::result::Result<TxnReadResponse, String> {
    let reply = rpc(&addr(i), "Txn.Read", &enc(&request)).await;
    let reply = reply.map_err(|e| e.to_string())?;
    Ok(kiyome_codec::from_slice(&reply).unwrap())
}

fn kv(verb: &str, key: &str) -> Value {
    json!({"KV": {"Verb": verb, "DirEnt": {"Key": key}}})
}

// req: WIRE-001, TXN-001
#[test]
fn a_transaction_that_reads_is_answered_from_the_state() {
    on_reference(async |s| {
        done(&[kv("set", "t/a")]).await;
        done(&[
            node(json!({"Node": "n"})),
            service(json!({"Service": "web"})),
        ])
        .await;
        let index = || s.reader().snapshot().index();
        let before = index();
        let ops = [
            kv("get", "t/a"),
            kv("get-tree", "t/"),
            kv("get-or-empty", "t/none"),
            kv("check-not-exists", "t/none"),
            json!({"Node": {"Verb": "get", "Node": {"Node": "n"}}}),
            json!({"Service": {"Verb": "get", "Node": "n", "Service": {"ID": "web"}}}),
        ];
        // rpc.md §9.22: never blocking, `Index` 1.
        let request = json!({"Ops": ops, "MinQueryIndex": 1, "MaxQueryTime": 50_000_000_000_i64});
        let asked = tokio::time::Instant::now();
        let got = read(1, request).await?;
        assert!(asked.elapsed().as_secs() < 5);
        assert_eq!((got.index, got.known_leader, &got.errors), (1, true, &None));
        // The same results as those of `Txn.Apply`.
        assert_eq!(index(), before);
        assert_eq!(got.results, txn(1, &ops).await.results);
        assert_eq!(got.results.unwrap().len(), 5);

        // An empty transaction has the empty list.
        assert_eq!(read(1, json!({})).await?.results, Some(vec![]));

        // Refused by the state; and before it, with no query meta.
        let got = read(1, json!({"Ops": [kv("get", "t/a"), kv("get", "t/none")]})).await?;
        let what = |r: &TxnReadResponse| {
            let errors = r.errors.iter().flatten();
            errors
                .map(|e| (e.op_index, e.what.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(what(&got), [(1, "key \"t/none\" doesn't exist".to_owned())]);
        assert_eq!((got.index, got.known_leader, got.results), (1, true, None));
        let ops = [
            kv("get", "t/a"),
            kv("frobnicate", "t/a"),
            kv("get", "t/none"),
        ];
        let got = read(1, json!({"Ops": ops})).await?;
        assert_eq!(
            what(&got),
            [(1, "unknown KV operation: frobnicate".to_owned())]
        );
        assert_eq!((got.index, got.known_leader, got.results), (0, false, None));

        // A write is refused and changes nothing.
        let before = index();
        let got = read(
            1,
            json!({"Ops": [kv("set", "t/b"), node(json!({"Node": "x"}))]}),
        )
        .await?;
        assert_eq!(what(&got).len(), 2);
        assert_eq!(index(), before);
        let ops = vec![kv("get", "t/a"); 129];
        assert!(read(1, json!({"Ops": ops})).await.is_err());
        let other = read(1, json!({"Datacenter": "other"})).await;
        assert!(other.unwrap_err().contains("No path to datacenter"));
        Ok(())
    });
}

// req: WIRE-001, TXN-001
#[test]
fn a_transaction_that_reads_needs_a_leader_unless_it_is_stale() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1, 2, 3]).await?;
        done(&[kv("set", "t/a")]).await;
        let fresh = json!({"Ops": [kv("get", "t/a")]});
        for i in 1..=3 {
            assert_eq!(read(i, fresh.clone()).await?.results.unwrap().len(), 1);
        }
        for i in 2..=3 {
            c.server(i).unwrap().shutdown().await;
        }
        wait_until("the leader to be gone", || c.leader(&[1]).is_none()).await?;
        assert!(
            read(1, fresh.clone())
                .await
                .unwrap_err()
                .contains("No cluster leader")
        );
        let mut stale = fresh;
        stale["AllowStale"] = json!(true);
        let got = read(1, stale).await?;
        assert_eq!((got.known_leader, got.results.unwrap().len()), (false, 1));
        Ok(())
    });
    sim.run().unwrap();
}
