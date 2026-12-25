//! `/v1/health/*` (http-api.md §4.4, §9.4).

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use unsu_rpc::Request;
use unsu_structs::{HealthCheck, IndexedCheckServiceNodes, IndexedHealthChecks};

use super::{Args, GET, add_cache_header, service_request, source};
use crate::Api;
use crate::budget::Charge;
use crate::conventions::{json, param, route_below};
use crate::params::ReadParams;
use crate::read::{Kind, query_options, read};

const NODE: &str = "/v1/health/node/";
const CHECKS: &str = "/v1/health/checks/";
const SERVICE: &str = "/v1/health/service/";
const STATE: &str = "/v1/health/state/";

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route_below(NODE, GET, get(node)))
        .merge(route_below(CHECKS, GET, get(checks)))
        .merge(route_below(SERVICE, GET, get(service)))
        .merge(route_below(STATE, GET, get(state)))
}

/// `?node-meta=` has no effect here (http-api.md §7.7).
async fn node(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, NODE, "Missing node name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Catalog, |p| {
        let request = query_options!(NodeSpecificRequest, p, { node: name.clone() });
        Request::HealthNodeChecks(Box::new(request))
    });
    Ok(answer(read.await?).await)
}

async fn checks(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, CHECKS, "Missing service name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Catalog, |p| {
        Request::HealthServiceChecks(Box::new(query_options!(ServiceSpecificRequest, p, {
            source: source(&api.config, conn, p),
            node_meta_filters: p.node_meta.clone(),
            service_name: name.clone(),
        })))
    });
    Ok(answer(read.await?).await)
}

async fn state(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    // unsu text
    let state = param(&uri, STATE, "Missing check state")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Catalog, |p| {
        Request::HealthChecksInState(Box::new(query_options!(ChecksInStateRequest, p, {
            source: source(&api.config, conn, p),
            node_meta_filters: p.node_meta.clone(),
            state: state.clone(),
        })))
    });
    Ok(answer(read.await?).await)
}

async fn service(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, SERVICE, "Missing service name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    // rpc.md §9.17 t: 2 keeps the instances whose checks all pass.
    let health_filter_type = if query.passing()? { 2 } else { 0 };
    let read = read::<IndexedCheckServiceNodes>(&api, conn, &p, Kind::Service, |p| {
        let mut request = service_request(&api.config, conn, &query, p, &name);
        request.health_filter_type = health_filter_type;
        Request::HealthServiceNodes(Box::new(request))
    });
    let (mut headers, reply, charge) = read.await?;
    add_cache_header(&mut headers, &p);
    let mut nodes = reply.nodes.unwrap_or_default();
    for node in &mut nodes {
        if let Some(service) = &mut node.service {
            service.tags.get_or_insert_default();
        }
        // `fixtures/api/recorded/index-tables.json`, step `service-health-service`.
        fill_tags(node.checks.get_or_insert_default());
    }
    Ok((headers, json(nodes, charge).await).into_response())
}

async fn answer((headers, reply, charge): (HeaderMap, IndexedHealthChecks, Charge)) -> Response {
    let mut checks = reply.health_checks.unwrap_or_default();
    fill_tags(&mut checks);
    (headers, json(checks, charge).await).into_response()
}

/// Absent tags are `[]` (http-api.md §9.4).
fn fill_tags(checks: &mut [HealthCheck]) {
    for check in checks {
        check.service_tags.get_or_insert_default();
    }
}
