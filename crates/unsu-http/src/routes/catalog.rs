//! `/v1/catalog/*` (http-api.md §4.3). What is absent in the store is shown as the last table of
//! §9.4 says: tags are never `null`.

use axum::extract::State;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use unsu_rpc::Request;
use unsu_structs::{
    DatacentersRequest, IndexedNodeServiceList, IndexedNodeServices, IndexedNodes,
    IndexedServiceNodes, IndexedServices,
};

use super::{Args, GET, add_cache_header, service_request, source};
use crate::Api;
use crate::conventions::{json, param, route, route_below};
use crate::params::ReadParams;
use crate::read::{Kind, query_options, read};

const SERVICE: &str = "/v1/catalog/service/";
const NODE: &str = "/v1/catalog/node/";
const NODE_SERVICES: &str = "/v1/catalog/node-services/";

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/catalog/datacenters", GET, get(datacenters)))
        .merge(route("/v1/catalog/nodes", GET, get(nodes)))
        .merge(route("/v1/catalog/services", GET, get(services)))
        .merge(route_below(SERVICE, GET, get(service)))
        .merge(route_below(NODE, GET, get(node)))
        .merge(route_below(NODE_SERVICES, GET, get(node_services)))
}

/// Without index headers (http-api.md §4.3). Every datacenter in `?dc=` gets the same list (§9.6),
/// and a filter is ignored (§9.5).
// ruling: M5-Q37: the parameters that are 400 elsewhere are 400 here too.
async fn datacenters(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let request = Request::CatalogListDatacenters(Box::new(DatacentersRequest {
        token: p.token.clone(),
        ..DatacentersRequest::default()
    }));
    let (names, charge) = api.call::<Vec<String>>(request, conn).await?;
    let mut res = json(names, charge).await;
    add_cache_header(res.headers_mut(), &p);
    Ok(res)
}

async fn nodes(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let (headers, reply, charge) = read::<IndexedNodes>(&api, conn, &p, Kind::Catalog, |p| {
        Request::CatalogListNodes(Box::new(query_options!(DCSpecificRequest, p, {
            source: source(&api.config, conn, p),
            node_meta_filters: p.node_meta.clone(),
        })))
    })
    .await?;
    Ok((headers, json(reply.nodes.unwrap_or_default(), charge).await).into_response())
}

async fn services(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let (mut headers, reply, charge) =
        read::<IndexedServices>(&api, conn, &p, Kind::Catalog, |p| {
            Request::CatalogListServices(Box::new(query_options!(DCSpecificRequest, p, {
                node_meta_filters: p.node_meta.clone(),
            })))
        })
        .await?;
    add_cache_header(&mut headers, &p);
    Ok((
        headers,
        json(reply.services.unwrap_or_default(), charge).await,
    )
        .into_response())
}

async fn service(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, SERVICE, "Missing service name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let (mut headers, reply, charge) =
        read::<IndexedServiceNodes>(&api, conn, &p, Kind::Catalog, |p| {
            let request = service_request(&api.config, conn, &query, p, &name);
            Request::CatalogServiceNodes(Box::new(request))
        })
        .await?;
    add_cache_header(&mut headers, &p);
    let mut nodes = reply.service_nodes.unwrap_or_default();
    for node in &mut nodes {
        node.service_tags.get_or_insert_default();
        // On this route alone (http-api.md §9.4).
        node.service_meta.get_or_insert_default();
    }
    Ok((headers, json(nodes, charge).await).into_response())
}

/// `null` for an unknown node (http-api.md §4.3).
async fn node(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, NODE, "Missing node name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let (headers, mut reply, charge) =
        read::<IndexedNodeServices>(&api, conn, &p, Kind::Catalog, |p| {
            let request = query_options!(NodeSpecificRequest, p, { node: name.clone() });
            Request::CatalogNodeServices(Box::new(request))
        })
        .await?;
    if let Some(node) = &mut reply.node_services {
        // `{}` without services, where `node-services` has `null` (http-api.md §9.4).
        let services = node.services.get_or_insert_default();
        for service in services.values_mut().flatten() {
            service.tags.get_or_insert_default();
        }
    }
    Ok((headers, json(reply.node_services, charge).await).into_response())
}

async fn node_services(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, NODE_SERVICES, "Missing node name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read::<IndexedNodeServiceList>(&api, conn, &p, Kind::Catalog, |p| {
        let request = query_options!(NodeSpecificRequest, p, { node: name.clone() });
        Request::CatalogNodeServiceList(Box::new(request))
    });
    let (headers, mut reply, charge) = read.await?;
    for service in reply.node_services.services.iter_mut().flatten() {
        service.tags.get_or_insert_default();
    }
    Ok((headers, json(reply.node_services, charge).await).into_response())
}
