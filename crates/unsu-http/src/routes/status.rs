//! `/v1/status/*` (http-api.md §4.1).

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::Response;
use axum::routing::get;
use axum::{Extension, Router};
use serde::Serialize;
use serde::de::DeserializeOwned;
use unsu_rpc::Request;
use unsu_structs::DCSpecificRequest;

use super::GET;
use crate::conventions::{json, route};
use crate::params::{Query, ReadParams};
use crate::{Api, ConnInfo};

pub(crate) fn router() -> Router<Api> {
    route("/v1/status/leader", GET, get(leader)).merge(route("/v1/status/peers", GET, get(peers)))
}

async fn leader(
    State(api): State<Api>,
    Extension(conn): Extension<ConnInfo>,
    Extension(query): Extension<Query>,
    headers: HeaderMap,
) -> Result<Response, Response> {
    answer::<String>(&api, conn, &query, &headers, Request::StatusLeader).await
}

async fn peers(
    State(api): State<Api>,
    Extension(conn): Extension<ConnInfo>,
    Extension(query): Extension<Query>,
    headers: HeaderMap,
) -> Result<Response, Response> {
    answer::<Vec<String>>(&api, conn, &query, &headers, Request::StatusPeers).await
}

/// Of the parameters only `dc` counts, but all are checked (http-api.md §9.10).
async fn answer<T: Serialize + DeserializeOwned>(
    api: &Api,
    conn: ConnInfo,
    query: &Query,
    headers: &HeaderMap,
    request: fn(Box<DCSpecificRequest>) -> Request,
) -> Result<Response, Response> {
    let p = ReadParams::parse(query, headers, &api.config.node_name)?;
    let request = request(Box::new(DCSpecificRequest {
        datacenter: p.dc,
        ..DCSpecificRequest::default()
    }));
    let (answer, charge) = api.call::<T>(request, conn).await?;
    Ok(json(answer, charge).await)
}
