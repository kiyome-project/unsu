//! The scenarios recorded from a Consul 2.1.1 server that leads (`fixtures/api/recorded-server/`),
//! replayed against `unsu agent -dev` (ruling M5-Q59). `compat-api` (`fixtures/api/compat.sh`)
//! replays all twenty against three servers and a client agent. Not among those here, as they need
//! that cluster or differ in a known step: `agent`, `agent-node`, `agent-self`, `conventions`,
//! `coordinate-cluster`, `status` and the three of `operator`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
mod support;

use std::collections::BTreeMap;
use std::path::Path;

use agent::{Agent, BOUND, wait_until};
use kiyome_xtask::fixtures::{self, HttpTransport, Scenario, Transport as _};
use serde_json::Value;

/// The other node of the recorded cluster that a scenario names, with what its agent registers.
const CLIENT: &str = r#"{"Node": "client-1", "Address": "10.89.240.31", "Check":
    {"CheckID": "serfHealth", "Name": "Serf Health Status", "Status": "passing"}}"#;

/// Whether `node` has a passing `serfHealth`.
fn healthy(http: &HttpTransport, url: &str, node: &str) -> bool {
    let url = format!("{url}/v1/health/node/{node}");
    let answer = http.send("GET", &url, &BTreeMap::new(), None).unwrap();
    let checks: Value = serde_json::from_slice(&answer.body).unwrap_or_default();
    let mut checks = checks.as_array().into_iter().flatten();
    checks.any(|c| c["CheckID"] == "serfHealth" && c["Status"] == "passing")
}

/// Replays scenario `name` against a server of its own. Nothing may differ from the recording.
fn replay(name: &str) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let dir = root.join("fixtures/api");
    let mut scenario = Scenario::load(&dir.join(format!("scenarios/{name}.toml"))).unwrap();
    scenario.root = root;
    let recorded = fixtures::read(&dir.join(format!("recorded-server/{name}.json"))).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let args = ["-dev", "-node=server-1", "-datacenter=unsu-ref"];
    let agent = Agent::start(&args, tmp.path());
    let (http, url) = (HttpTransport::default(), agent.http_addr());
    let url = format!("http://{url}");
    wait_until("the server's check", BOUND, || {
        healthy(&http, &url, "server-1")
    });
    let register = format!("{url}/v1/catalog/register");
    let body = Some(CLIENT.as_bytes());
    let answer = http.send("PUT", &register, &BTreeMap::new(), body).unwrap();
    assert_eq!(answer.status, 200);

    let replayed = fixtures::record(&scenario, &url, &http).unwrap();
    // The leader takes a node that is no member out of the catalog after 60 s (server.md §10).
    // The restore of `snapshot` takes it out too.
    let is_there = name == "snapshot" || healthy(&http, &url, "client-1");
    assert!(is_there, "the replay took too long");
    let mut differences = fixtures::compare(&recorded, &replayed, &scenario.normalize);
    // `/steps/3/…` with the name of the step
    for (i, step) in scenario.steps.iter().enumerate() {
        let (number, named) = (format!("/steps/{i}/"), format!("{}: /", step.name));
        for d in &mut differences {
            *d = d.replacen(&number, &named, 1);
        }
    }
    assert!(differences.is_empty(), "{differences:#?}");
}

macro_rules! scenarios_replay_as_recorded {
    ($($test:ident)*) => {$(
        // req: API-001, API-002, API-003
        #[test]
        fn $test() {
            replay(&stringify!($test).replace('_', "-"));
        }
    )*};
}
scenarios_replay_as_recorded! {
    catalog coordinate health index_tables kv kv_smoke near_node_meta query session snapshot txn
}
