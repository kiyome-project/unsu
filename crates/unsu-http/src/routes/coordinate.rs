//! `/v1/coordinate/*` (http-api.md §7.1).

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::routing::{get, put};
use axum::{Extension, Router};
use serde::de::IgnoredAny;
use unsu_rpc::{EmptyRequest, Request};
use unsu_structs::{CoordinateUpdateRequest, DatacenterMap, IndexedCoordinates};

use super::{Args, GET, PUT, WriteArgs, overrule};
use crate::Api;
use crate::body::{Cap, bytes};
use crate::conventions::{json, no_content, param, route, route_below};
use crate::decode::{Shape, decode};
use crate::params::{ReadParams, dc, token};
use crate::read::{Kind, query_options, read};

const NODE: &str = "/v1/coordinate/node/";

const UPDATE: Shape = Shape::new("structs.CoordinateUpdateRequest");

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/coordinate/update", PUT, put(update)))
        .merge(route("/v1/coordinate/datacenters", GET, get(datacenters)))
        .merge(route("/v1/coordinate/nodes", GET, get(nodes)))
        .merge(route_below(NODE, GET, get(node)))
}

/// `?dc=` counts before the datacenter of the body (http-api.md §9.14).
async fn update(
    (State(api), Extension(conn), Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let mut r: CoordinateUpdateRequest = decode(&body, &UPDATE)?;
    overrule(&mut r.datacenter, dc(&query));
    overrule(&mut r.token, token(&query, &headers));
    let request = Request::CoordinateUpdate(Box::new(r));
    api.call::<IgnoredAny>(request, conn).await?;
    Ok(no_content())
}

/// Without index headers. Its request has no options (rpc.md §5.1), so `?dc=` changes nothing.
// ruling: M5-Q37: as on `catalog/datacenters`, the parameters that are 400 elsewhere are 400 here.
async fn datacenters(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let request = Request::CoordinateListDatacenters(Box::new(EmptyRequest {}));
    let (maps, charge) = api.call::<Vec<DatacenterMap>>(request, conn).await?;
    Ok(json(maps, charge))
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
    Ok((headers, json(nodes, charge)).into_response())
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
    Ok((headers, json(nodes, charge)).into_response())
}
