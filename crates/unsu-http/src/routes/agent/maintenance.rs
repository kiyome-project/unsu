//! `/v1/agent/maintenance` and `/v1/agent/service/maintenance/:id` (agent.md §4.4).

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::put;
use axum::{Extension, Router};
use kiyome_gotypes::quote;

use super::{Args, PUT, changed, services};
use crate::Api;
use crate::conventions::{param, route, route_below, text};
use crate::decode::cut;
use crate::params::{Query, parse_bool};

const SERVICE: &str = "/v1/agent/service/maintenance/";

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/agent/maintenance", PUT, put(node)))
        .merge(route_below(SERVICE, PUT, put(service)))
}

async fn node((State(api), _, Extension(query), ..): Args) -> Result<Response, Response> {
    set(&api, &query, None).await
}

async fn service((State(api), _, Extension(query), _, uri): Args) -> Result<Response, Response> {
    let id = param(&uri, SERVICE, "Missing service ID")?;
    set(&api, &query, Some(&id)).await
}

async fn set(api: &Api, query: &Query, service: Option<&str>) -> Result<Response, Response> {
    let refused = |problem: String| text(StatusCode::BAD_REQUEST, problem);
    let enable = query.get("enable");
    let enable = enable.ok_or_else(|| refused("Missing value for enable".to_owned()))?;
    let on = parse_bool(enable).ok_or_else(|| {
        let sent = quote(&cut(enable.to_owned()));
        refused(format!("Invalid value for enable: {sent}"))
    })?;
    let agent = services(api)?;
    changed(agent.maintenance(service, query.get("reason"), on).await)
}
