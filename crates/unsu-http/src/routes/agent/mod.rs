//! `/v1/agent/*`. In this file `self`, `members` and `host` (http-api.md §7.6, §9.13, §9.26). Of the
//! parameters of a read these take only what is named here (ruling M5-Q81).

mod check;
mod health;
mod maintenance;
mod metrics;
mod operate;
mod service;

use std::collections::BTreeMap;
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::timeout;
use unsu_agent::{Agent, ChangeError, Refusal};
use unsu_server::{BUILD_VERSION, LARGE, Permit, filtered};

use super::{Args, GET, PUT, WriteArgs};
use crate::Api;
use crate::budget::Charge;
use crate::conventions::{json, no_content, route, text};
use crate::debug_config::debug_config;
use crate::params::Query;

/// About what a CPU takes in an answer, to tell a large one (unsu value).
const CPU: usize = 2_048;

/// One look at the machine at a time (unsu value): it holds a thread that Raft's files need too.
static LOOKS: Semaphore = Semaphore::const_new(1);

/// The longest wait for a look (unsu value): a file system that hangs would hold every connection
/// that asks.
const LOOK_MAX: Duration = Duration::from_secs(7);

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/agent/self", GET, get(own)))
        .merge(route("/v1/agent/members", GET, get(members)))
        .merge(route("/v1/agent/host", GET, get(host)))
        .merge(service::router())
        .merge(check::router())
        .merge(health::router())
        .merge(maintenance::router())
        .merge(metrics::router())
        .merge(operate::router())
}

/// The services and checks of this agent.
pub(super) fn services(api: &Api) -> Result<&Agent, Response> {
    // unsu text
    let none = || failed("unsu: this API has no agent of its own".to_owned());
    api.own.as_ref().ok_or_else(none)
}

/// The answer to a change of them (agent.md §4).
fn changed(done: Result<(), ChangeError>) -> Result<Response, Response> {
    done.map(|()| no_content()).map_err(|e| {
        let status = match &e {
            ChangeError::Refused(Refusal::Unknown(_)) => StatusCode::NOT_FOUND,
            ChangeError::Refused(Refusal::Invalid(_)) => StatusCode::BAD_REQUEST,
            ChangeError::Refused(Refusal::Failed(_)) | ChangeError::Store(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        text(status, e.to_string())
    })
}

/// 200 with those of `all` that pass `?filter=`, by ID. `size` is about what all of them take.
async fn by_id<T: DeserializeOwned + Serialize, I: Iterator<Item = T>>(
    query: &Query,
    size: usize,
    id: fn(&T) -> &str,
    all: impl FnOnce() -> I,
) -> Result<Response, Response> {
    let mut charge = Charge::new(size)?;
    let filter = query.get("filter").unwrap_or_default();
    let (kept, permit) = filtered(filter, size > LARGE, || Some(all()))
        .await
        .map_err(failed)?;
    charge.permit = permit;
    let kept = kept.into_iter().flatten();
    let kept: BTreeMap<String, T> = kept.map(|item| (id(&item).to_owned(), item)).collect();
    Ok(json(kept, charge))
}

pub(super) fn failed(problem: String) -> Response {
    text(StatusCode::INTERNAL_SERVER_ERROR, problem)
}

// ruling: M5-Q82
async fn own((State(api), ..): Args) -> Result<Response, Response> {
    let config = &*api.live.now();
    let mut charge = Charge::new(0)?;
    let (pools, permit) = api.gossip.own().await;
    charge.permit = permit;
    let tags = pools.member.as_ref().and_then(|m| m.tags.as_ref());
    let tag = |name| tags.and_then(|tags| tags.get(name)).map_or("", |v| v);
    let id = tag("id");
    let (_, revision) = tag("build").split_once(':').unwrap_or_default();

    let mut debug = debug_config(config);
    debug.insert("NodeID".to_owned(), json!(id));

    let cpus = std::thread::available_parallelism().map_or(0, usize::from);
    let arch = match std::env::consts::ARCH {
        // Go's names.
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    };
    let mut stats = api.agent.stats();
    stats.extend([
        (
            "agent",
            api.own.as_ref().map(Agent::counts).unwrap_or_default(),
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
    stats.extend(pools.serf_lan.map(|group| ("serf_lan", group)));
    stats.extend(pools.serf_wan.map(|group| ("serf_wan", group)));

    // fixtures/server/m13/logs/e2slow-1.txt: with that of the config
    let mut meta = config.node_meta.clone();
    meta.insert("consul-network-segment".to_owned(), String::new());
    meta.insert("consul-version".to_owned(), BUILD_VERSION.to_owned());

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
            "Server": config.server,
            "Version": BUILD_VERSION,
            "unsu": env!("CARGO_PKG_VERSION"),
        },
        "Coord": pools.coordinate,
        "DebugConfig": debug,
        "Member": pools.member,
        "Meta": meta,
        "Stats": stats,
        // There is none yet.
        "xDS": {
            "Port": -1,
            "Ports": { "Plaintext": -1, "TLS": -1 },
            "SupportedProxies": {},
        },
    });
    Ok(json(body, charge))
}

/// `?wan` counts with a value only, whatever that is (http-api.md §9.26).
// ruling: M5-Q85
async fn members((State(api), _, Extension(query), ..): Args) -> Result<Response, Response> {
    let value = |name| query.get(name).unwrap_or_default();
    let wan = !value("wan").is_empty();
    // `_all` with `wan` is not recorded: that it is the usual WAN list is unsu's choice.
    if !matches!(value("segment"), "" | "_all") {
        return Err(if wan {
            let problem = "Cannot provide a segment with wan=true";
            text(StatusCode::BAD_REQUEST, problem)
        } else {
            let problem = "Network segments are not supported in this version of Consul";
            text(StatusCode::INTERNAL_SERVER_ERROR, problem)
        });
    }
    let mut charge = Charge::new(0)?;
    let members = api.gossip.members(wan, value("filter")).await;
    let (members, permit) = members.map_err(failed)?;
    charge.permit = permit;
    Ok(json(members, charge))
}

/// `work` in the one place for looks, and the place, which the caller keeps until its answer is
/// made.
///
/// # Errors
/// The 503 when that takes longer than [`LOOK_MAX`].
async fn look<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<(T, Option<SemaphorePermit<'static>>), Response> {
    let done = timeout(LOOK_MAX, async {
        // Never closed.
        let place = LOOKS.acquire().await.ok();
        // It goes on when nobody waits for it any more, and keeps its place for as long.
        tokio::task::spawn_blocking(move || (work(), place)).await
    });
    match done.await {
        // Only a job that panics fails.
        Ok(done) => done.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        // unsu text
        Err(_) => Err(text(
            StatusCode::SERVICE_UNAVAILABLE,
            "unsu: the facts of the machine take too long; try again",
        )),
    }
}

// ruling: M5-Q84
async fn host((State(api), ..): Args) -> Result<Response, Response> {
    let mut charge = Charge::new(0)?;
    let disk = api.config.data_dir.clone().unwrap_or_default();
    let (host, place) = look(move || unsu_sys::host(&disk)).await?;
    charge.place = place;
    charge.permit = Permit::acquire(host.cpu.len() > LARGE / CPU).await;
    Ok(json(host, charge))
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-009, ARC-6
    #[tokio::test(start_paused = true)]
    async fn a_look_that_hangs_keeps_nobody_waiting() {
        let (go, wait) = std::sync::mpsc::channel::<()>();
        // In this order: both wait before the clock goes on.
        let (hangs, next, ()) = tokio::join!(
            look(move || wait.recv().is_ok()),
            look(|| true),
            tokio::time::advance(LOOK_MAX)
        );
        for refusal in [hangs.err(), next.err()] {
            assert_eq!(refusal.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        // The job still has its place.
        assert_eq!(LOOKS.available_permits(), 0);
        drop(go);
        drop(LOOKS.acquire().await.unwrap());
        let (done, place) = look(|| true).await.unwrap_or_else(|_| panic!());
        assert!(done);
        // Until the answer is made.
        assert_eq!(LOOKS.available_permits(), 0);
        drop(place);
        assert_eq!(LOOKS.available_permits(), 1);
    }
}
