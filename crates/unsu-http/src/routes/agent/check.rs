//! `/v1/agent/checks` and `/v1/agent/check/*` (agent.md §4; http-api.md §4.2).

use axum::extract::State;
use axum::http::{StatusCode, Uri};
use axum::response::Response;
use axum::routing::{get, put};
use axum::{Extension, Router};
use serde::Deserialize;
use unsu_agent::{CheckDefinition, Definition};
use unsu_checks::Status;
use unsu_structs::HealthCheck;

use super::{Args, GET, PUT, WriteArgs, by_id, changed, services};
use crate::Api;
use crate::body::{Cap, bytes};
use crate::conventions::{rest, route, route_below, text};
use crate::decode::{OWN_CHECK, Shape, decode, from_node, node, service_id};
use crate::params::{Query, token};

const DEREGISTER: &str = "/v1/agent/check/deregister/";
const PASS: &str = "/v1/agent/check/pass/";
const WARN: &str = "/v1/agent/check/warn/";
const FAIL: &str = "/v1/agent/check/fail/";
const UPDATE: &str = "/v1/agent/check/update/";

/// The body of `check/update`. How Consul names its type is not recorded.
#[derive(Default, Deserialize)]
#[serde(default, rename = "CheckUpdate", rename_all = "PascalCase")]
struct Update {
    status: String,
    output: String,
}
const UPDATED: Shape = Shape::new("structs.CheckUpdate");

pub(super) fn router() -> Router<Api> {
    let beat = |path: &'static str, status| {
        let handler = move |args: Args| beat(args, path, status);
        route_below(path, PUT, put(handler))
    };
    Router::new()
        .merge(route("/v1/agent/checks", GET, get(list)))
        .merge(route("/v1/agent/check/register", PUT, put(register)))
        .merge(route_below(DEREGISTER, PUT, put(deregister)))
        .merge(beat(PASS, Status::Passing))
        .merge(beat(WARN, Status::Warning))
        .merge(beat(FAIL, Status::Critical))
        .merge(route_below(UPDATE, PUT, put(update)))
}

async fn list((State(api), _, Extension(query), ..): Args) -> Result<Response, Response> {
    let local = services(&api)?.local();
    let node = &api.config.node_name;
    let all = || {
        let ids = local.checks();
        ids.filter_map(|(id, _)| local.shown_check(id, node))
    };
    by_id(&query, local.size(), |c: &HealthCheck| &c.check_id, all).await
}

async fn register(
    (State(api), _, Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let node = node(&body, &OWN_CHECK)?;
    let service_id = service_id(&node);
    let def = Definition::Check(Box::new(CheckDefinition {
        service_id,
        // agent.md §4.5: that of the body is taken, and goes nowhere. ruling: M9-Q14
        token: token(&query, &headers),
        check: from_node(node, &OWN_CHECK)?,
    }));
    changed(services(&api)?.register(def, false).await)
}

async fn deregister((State(api), _, _, _, uri): Args) -> Result<Response, Response> {
    let id = rest(&uri, DEREGISTER)?;
    changed(services(&api)?.deregister_check(&id).await)
}

/// A body is ignored (agent.md §4.3).
async fn beat(
    (State(api), _, Extension(query), _, uri): Args,
    path: &str,
    status: Status,
) -> Result<Response, Response> {
    set(&api, &uri, path, status, note(&query)).await
}

fn note(query: &Query) -> &str {
    query.get("note").unwrap_or_default()
}

async fn update((State(api), _, _, _, uri, body): WriteArgs) -> Result<Response, Response> {
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let update: Update = decode(&body, &UPDATED)?;
    let Some(status) = Status::parse(&update.status) else {
        // Before the check is looked for (agent.md §4.3).
        let problem = format!(
            "Invalid check status: '{}'",
            crate::decode::cut(update.status)
        );
        return Err(text(StatusCode::BAD_REQUEST, problem));
    };
    set(&api, &uri, UPDATE, status, &update.output).await
}

async fn set(
    api: &Api,
    uri: &Uri,
    path: &str,
    status: Status,
    output: &str,
) -> Result<Response, Response> {
    let id = rest(uri, path)?;
    changed(services(api)?.update_check(&id, status, output).await)
}
