//! `/v1/session/*` (http-api.md §4.6).

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use unsu_rpc::Request;
use unsu_structs::IndexedSessions;

use super::{Args, GET};
use crate::Api;
use crate::budget::Charge;
use crate::conventions::{json, param, route, route_below};
use crate::params::ReadParams;
use crate::read::{Kind, query_options, read};

const INFO: &str = "/v1/session/info/";
const NODE: &str = "/v1/session/node/";

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route_below(INFO, GET, get(info)))
        .merge(route("/v1/session/list", GET, get(list)))
        .merge(route_below(NODE, GET, get(node)))
}

async fn info(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let id = param(&uri, INFO, "Missing session")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Plain, |p| {
        let request = query_options!(SessionSpecificRequest, p, { session_id: id.clone() });
        Request::SessionGet(Box::new(request))
    });
    Ok(answer(read.await?).await)
}

async fn list(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Plain, |p| {
        Request::SessionList(Box::new(query_options!(SessionSpecificRequest, p, {})))
    });
    Ok(answer(read.await?).await)
}

async fn node(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, NODE, "Missing node name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Plain, |p| {
        let request = query_options!(NodeSpecificRequest, p, { node: name.clone() });
        Request::SessionNodeSessions(Box::new(request))
    });
    Ok(answer(read.await?).await)
}

async fn answer((headers, reply, charge): (HeaderMap, IndexedSessions, Charge)) -> Response {
    (
        headers,
        json(reply.sessions.unwrap_or_default(), charge).await,
    )
        .into_response()
}
