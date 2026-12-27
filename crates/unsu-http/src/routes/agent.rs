//! `/v1/agent/self`, `members` and `host` (http-api.md §7.6, §9.13, §9.26). Of the parameters of a
//! read these take only what is named here (ruling M5-Q81).

use std::collections::BTreeMap;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use serde_json::json;
use tokio::sync::Semaphore;
use unsu_server::{BUILD_VERSION, LARGE, Permit};

use super::{Args, GET};
use crate::Api;
use crate::budget::Charge;
use crate::conventions::{json, route, text};
use crate::debug_config::debug_config;

/// About what a member and a CPU take in an answer, to tell a large one (unsu values).
const MEMBER: usize = 512;
const CPU: usize = 2_048;

/// One look at the machine at a time (unsu value): it holds a thread that Raft's files need too.
static LOOKS: Semaphore = Semaphore::const_new(1);

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/agent/self", GET, get(own)))
        .merge(route("/v1/agent/members", GET, get(members)))
        .merge(route("/v1/agent/host", GET, get(host)))
}

fn failed(problem: String) -> Response {
    text(StatusCode::INTERNAL_SERVER_ERROR, problem)
}

// ruling: M5-Q82
async fn own((State(api), ..): Args) -> Result<Response, Response> {
    let config = &*api.config;
    let members = api.gossip.members(false, "").await.map_err(failed)?;
    let mut members = members.into_iter().flatten();
    let member = members.find(|m| m.name == config.node_name);
    let tags = member.as_ref().and_then(|m| m.tags.as_ref());
    let tag = |name| tags.and_then(|tags| tags.get(name)).map_or("", |v| v);
    let id = tag("id");
    let (_, revision) = tag("build").split_once(':').unwrap_or_default();

    let mut debug = debug_config(config);
    debug.insert("NodeID".to_owned(), json!(id));

    let zero = |names: [&'static str; 4]| BTreeMap::from(names.map(|n| (n, "0".to_owned())));
    let cpus = std::thread::available_parallelism().map_or(0, usize::from);
    let arch = match std::env::consts::ARCH {
        // Go's names.
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    };
    let mut stats = api.server.stats();
    stats.extend([
        (
            "agent",
            // Services and checks of the agent itself come with Phase 2 (ruling M5-Q4).
            zero(["check_monitors", "check_ttls", "checks", "services"]),
        ),
        (
            "build",
            BTreeMap::from([
                ("prerelease", String::new()),
                ("revision", revision.to_owned()),
                ("version", BUILD_VERSION.to_owned()),
                ("version_metadata", String::new()),
            ]),
        ),
        (
            "runtime",
            BTreeMap::from([
                ("arch", arch.to_owned()),
                ("cpu_count", cpus.to_string()),
                ("goroutines", "0".to_owned()),
                ("max_procs", cpus.to_string()),
                ("os", std::env::consts::OS.to_owned()),
                // Go's, which there is none of.
                ("version", String::new()),
            ]),
        ),
    ]);
    for (name, wan) in [("serf_lan", false), ("serf_wan", true)] {
        stats.extend(api.gossip.stats(wan).map(|group| (name, group)));
    }

    let body = json!({
        "Config": {
            "BindAddr": config.bind_addr,
            // unsu builds are reproducible.
            "BuildDate": "0001-01-01T00:00:00Z",
            "Datacenter": config.datacenter,
            "NodeID": id,
            "NodeName": config.node_name,
            "PrimaryDatacenter": config.datacenter,
            "Revision": revision,
            "Server": true,
            "Version": BUILD_VERSION,
            "unsu": env!("CARGO_PKG_VERSION"),
        },
        "Coord": api.gossip.coordinate(),
        "DebugConfig": debug,
        "Member": member,
        "Meta": { "consul-network-segment": "", "consul-version": BUILD_VERSION },
        "Stats": stats,
        // There is none yet.
        "xDS": {
            "Port": -1,
            "Ports": { "Plaintext": -1, "TLS": -1 },
            "SupportedProxies": {},
        },
    });
    Ok(json(body, Charge::new(0)?))
}

/// `?wan` counts with a value only, whatever that is (http-api.md §9.26).
// ruling: M5-Q85
async fn members((State(api), _, Extension(query), ..): Args) -> Result<Response, Response> {
    let value = |name| query.get(name).unwrap_or_default();
    let wan = !value("wan").is_empty();
    if !matches!(value("segment"), "" | "_all") {
        return Err(if wan {
            let problem = "Cannot provide a segment with wan=true";
            text(StatusCode::BAD_REQUEST, problem)
        } else {
            let problem = "Network segments are not supported in this version of Consul";
            text(StatusCode::INTERNAL_SERVER_ERROR, problem)
        });
    }
    let members = api.gossip.members(wan, value("filter")).await;
    let members = members.map_err(failed)?;
    let count = members.as_ref().map_or(0, Vec::len);
    let mut charge = Charge::new(0)?;
    charge.permit = Permit::acquire(count > LARGE / MEMBER).await;
    Ok(json(members, charge))
}

// ruling: M5-Q84
async fn host((State(api), ..): Args) -> Result<Response, Response> {
    let disk = api.config.data_dir.clone().unwrap_or_default();
    // Never closed.
    let look = LOOKS.acquire().await.ok();
    // It goes on when its client is gone, and keeps its place for as long.
    let host = tokio::task::spawn_blocking(move || {
        let _look = look;
        unsu_sys::host(&disk)
    });
    // Only a job that panics fails.
    let host = host.await;
    let host = host.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    let mut charge = Charge::new(0)?;
    charge.permit = Permit::acquire(host.cpu.len() > LARGE / CPU).await;
    Ok(json(host, charge))
}
