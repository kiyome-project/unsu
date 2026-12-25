//! `/v1/coordinate/*` (http-api.md §7.1).

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use unsu_rpc::{EmptyRequest, Request};
use unsu_structs::{DatacenterMap, IndexedCoordinates};

use super::{Args, GET};
use crate::Api;
use crate::conventions::{json, param, route, route_below};
use crate::params::ReadParams;
use crate::read::{Kind, query_options, read};

const NODE: &str = "/v1/coordinate/node/";

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/coordinate/datacenters", GET, get(datacenters)))
        .merge(route("/v1/coordinate/nodes", GET, get(nodes)))
        .merge(route_below(NODE, GET, get(node)))
}

/// Without index headers. Its request has no options (rpc.md §5.1), so `?dc=` changes nothing.
// ruling: M5-Q37: as on `catalog/datacenters`, the parameters that are 400 elsewhere are 400 here.
async fn datacenters(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let request = Request::CoordinateListDatacenters(Box::new(EmptyRequest {}));
    let (maps, charge) = api.call::<Vec<DatacenterMap>>(request, conn).await?;
    Ok(json(maps, charge).await)
}

/// With `?segment=` those of that segment alone; `?filter=` has no effect.
async fn nodes(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read::<IndexedCoordinates>(&api, conn, &p, Kind::Plain, |p| {
        Request::CoordinateListNodes(Box::new(query_options!(DCSpecificRequest, p, {})))
    });
    let (headers, reply, charge) = read.await?;
    let mut nodes = reply.coordinates.unwrap_or_default();
    if let Some(segment) = query.get("segment") {
        nodes.retain(|c| c.segment == segment);
    }
    Ok((headers, json(nodes, charge).await).into_response())
}

async fn node(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, NODE, "Missing node name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read::<IndexedCoordinates>(&api, conn, &p, Kind::Plain, |p| {
        let request = query_options!(NodeSpecificRequest, p, { node: name.clone() });
        Request::CoordinateNode(Box::new(request))
    });
    let (headers, reply, charge) = read.await?;
    let mut nodes = reply.coordinates.unwrap_or_default();
    if nodes.is_empty() {
        // Without the index headers: `fixtures/api/recorded-server/coordinate.json`.
        return Err(StatusCode::NOT_FOUND.into_response());
    }
    for node in &mut nodes {
        // server.md §5.6: the request's spelling, whatever is stored.
        node.node.clone_from(&name);
    }
    Ok((headers, json(nodes, charge).await).into_response())
}
