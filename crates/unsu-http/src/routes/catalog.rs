//! `/v1/catalog/*` (http-api.md §4.3). What is absent in the store is shown as the last table of
//! §9.4 says: tags are never `null` (on `service` by the RPC method, §9.14).

use axum::extract::State;
use axum::response::{IntoResponse as _, Response};
use axum::routing::{get, put};
use axum::{Extension, Router};
use serde::de::IgnoredAny;
use unsu_rpc::Request;
use unsu_structs::{
    DatacentersRequest, DeregisterRequest, HealthCheckDefinition, IndexedNodeServiceList,
    IndexedNodeServices, IndexedNodes, IndexedServiceNodes, IndexedServices, RegisterRequest,
};

use super::{Args, GET, PUT, WriteArgs, add_cache_header, overrule, service_request, source};
use crate::Api;
use crate::body::{Cap, bytes};
use crate::conventions::{json, param, route, route_below};
use crate::decode::{Shape, decode};
use crate::params::{ReadParams, token};
use crate::read::{Kind, query_options, read};

const SERVICE: &str = "/v1/catalog/service/";
const NODE: &str = "/v1/catalog/node/";
const NODE_SERVICES: &str = "/v1/catalog/node-services/";

const REGISTER: Shape = Shape {
    explains_namespace: true,
    ..Shape::new("structs.RegisterRequest")
};
const DEREGISTER: Shape = Shape {
    is_alias: true,
    ignored: &[("DeregisterRequest", "Address")],
    explains_namespace: true,
    ..Shape::new("struct { Address string; *structs.Alias }")
};

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/catalog/register", PUT, put(register)))
        .merge(route("/v1/catalog/deregister", PUT, put(deregister)))
        .merge(route("/v1/catalog/datacenters", GET, get(datacenters)))
        .merge(route("/v1/catalog/nodes", GET, get(nodes)))
        .merge(route("/v1/catalog/services", GET, get(services)))
        .merge(route_below(SERVICE, GET, get(service)))
        .merge(route_below(NODE, GET, get(node)))
        .merge(route_below(NODE_SERVICES, GET, get(node_services)))
}

/// The `Type` of a check that says none (http-api.md §9.4). Recorded of two kinds in one definition:
/// `grpc` before `http`, `http` before `tcp` and `ttl`, `tcp` before `udp`; the rest of the order is
/// unsu's choice.
fn check_type(d: &HealthCheckDefinition) -> &'static str {
    let polled = [
        (&d.grpc, "grpc"),
        (&d.http, "http"),
        (&d.tcp, "tcp"),
        (&d.udp, "udp"),
        (&d.h2_ping, "h2ping"),
        (&d.os_service, "os_service"),
    ];
    let mut polled = polled.into_iter().filter(|(to, _)| !to.is_empty());
    if let Some((_, kind)) = polled.next().filter(|_| d.interval != 0) {
        kind
    } else if d.ttl != 0 {
        "ttl"
    } else if !d.alias_node.is_empty() || !d.alias_service.is_empty() {
        "alias"
    } else if d.script_args.as_ref().is_some_and(|args| !args.is_empty()) {
        "script"
    } else {
        ""
    }
}

/// The datacenter is that of the body (http-api.md §9.14).
async fn register(
    (State(api), Extension(conn), Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let mut r: RegisterRequest = decode(&body, &REGISTER)?;
    let one = r.check.as_deref_mut().into_iter();
    for check in one.chain(r.checks.iter_mut().flatten()) {
        if check.r#type.is_empty() {
            check_type(&check.definition).clone_into(&mut check.r#type);
        }
    }
    overrule(&mut r.token, token(&query, &headers));
    let request = Request::CatalogRegister(Box::new(r));
    let (_, charge) = api.call::<IgnoredAny>(request, conn).await?;
    Ok(json(true, charge))
}

/// As [`register`].
async fn deregister(
    (State(api), Extension(conn), Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let mut r: DeregisterRequest = decode(&body, &DEREGISTER)?;
    overrule(&mut r.token, token(&query, &headers));
    let request = Request::CatalogDeregister(Box::new(r));
    let (_, charge) = api.call::<IgnoredAny>(request, conn).await?;
    Ok(json(true, charge))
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
    let mut res = json(names, charge);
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
    Ok((headers, json(reply.nodes.unwrap_or_default(), charge)).into_response())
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
    Ok((headers, json(reply.services.unwrap_or_default(), charge)).into_response())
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
    let nodes = reply.service_nodes.unwrap_or_default();
    Ok((headers, json(nodes, charge)).into_response())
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
    Ok((headers, json(reply.node_services, charge)).into_response())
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
    Ok((headers, json(reply.node_services, charge)).into_response())
}
