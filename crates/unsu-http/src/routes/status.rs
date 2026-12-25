//! `/v1/status/*` (http-api.md §4.1).

use axum::extract::State;
use axum::response::Response;
use axum::routing::get;
use axum::{Extension, Router};
use serde::Serialize;
use serde::de::DeserializeOwned;
use unsu_rpc::Request;
use unsu_structs::DCSpecificRequest;

use super::{Args, GET};
use crate::Api;
use crate::conventions::{json, route};
use crate::params::ReadParams;

pub(super) fn router() -> Router<Api> {
    route("/v1/status/leader", GET, get(leader)).merge(route("/v1/status/peers", GET, get(peers)))
}

async fn leader(args: Args) -> Result<Response, Response> {
    answer::<String>(args, Request::StatusLeader).await
}

async fn peers(args: Args) -> Result<Response, Response> {
    answer::<Vec<String>>(args, Request::StatusPeers).await
}

/// Of the parameters only `dc` counts, but all are checked (http-api.md §9.10).
async fn answer<T: Serialize + DeserializeOwned>(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
    request: fn(Box<DCSpecificRequest>) -> Request,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let request = request(Box::new(DCSpecificRequest {
        datacenter: p.dc,
        ..DCSpecificRequest::default()
    }));
    let (answer, charge) = api.call::<T>(request, conn).await?;
    Ok(json(answer, charge).await)
}
