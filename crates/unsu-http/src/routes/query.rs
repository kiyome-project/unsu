//! `/v1/query` and what is below it (http-api.md §7.2, §9.14, §9.18, §9.24).

use std::num::IntErrorKind;

use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use kiyome_gotypes::quote;
use unsu_rpc::Request;
use unsu_structs::{
    IndexedPreparedQueries, PreparedQuery, PreparedQueryExecuteRequest,
    PreparedQueryExecuteResponse, PreparedQueryExplainResponse, PreparedQueryRequest, QuerySource,
};

use super::{Args, GET, WriteArgs, add_cache_header, source};
use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, no_content, rest, route, route_by, text};
use crate::decode::{Shape, decode};
use crate::params::{Query, ReadParams, dc, parse_bool, token};
use crate::read::{EFFECTIVE_CONSISTENCY, Kind, query_options, read};
use crate::{Api, ConnInfo};

const BELOW: &str = "/v1/query/";

const QUERY: Shape = Shape::new("structs.PreparedQuery");

/// What a path below `/v1/query/` names.
#[derive(Debug, PartialEq)]
enum Below<'a> {
    Id(&'a str),
    Execute(&'a str),
    Explain(&'a str),
}

pub(super) fn router() -> Router<Api> {
    let one = get(read_below).put(update).delete(delete);
    Router::new()
        .merge(route(
            "/v1/query",
            &[Method::GET, Method::POST],
            get(list).post(create),
        ))
        .merge(route_by(BELOW, methods, one.clone()))
        .merge(route_by(&format!("{BELOW}{{*rest}}"), methods, one))
}

/// By the end of the decoded `rest`, which may hold slashes, and an empty name (http-api.md
/// §9.24).
fn below(rest: &str) -> Below<'_> {
    let named = |action| match rest.strip_suffix(action)? {
        "" => Some(""),
        name => name.strip_suffix('/'),
    };
    if let Some(name) = named("execute") {
        Below::Execute(name)
    } else if let Some(name) = named("explain") {
        Below::Explain(name)
    } else {
        Below::Id(rest)
    }
}

fn methods(uri: &Uri) -> &'static [Method] {
    // A path that is not UTF-8 is refused by the handler.
    match below(&rest(uri, BELOW).unwrap_or_default()) {
        Below::Id(_) => &[Method::GET, Method::PUT, Method::DELETE],
        Below::Execute(_) | Below::Explain(_) => GET,
    }
}

async fn list(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Query, |p| {
        Request::PreparedQueryList(Box::new(query_options!(DCSpecificRequest, p, {})))
    });
    Ok(answer(read.await?))
}

fn answer((headers, reply, charge): (HeaderMap, IndexedPreparedQueries, Charge)) -> Response {
    (headers, json(reply.queries.unwrap_or_default(), charge)).into_response()
}

async fn read_below(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let rest = rest(&uri, BELOW)?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    match below(&rest) {
        Below::Id(id) => {
            let read = read(&api, conn, &p, Kind::Query, |p| {
                let request = query_options!(PreparedQuerySpecificRequest, p, {
                    query_id: id.to_owned(),
                });
                Request::PreparedQueryGet(Box::new(request))
            });
            Ok(answer(read.await?))
        }
        Below::Execute(name) => execute(&api, conn, &query, &p, name).await,
        Below::Explain(name) => explain(&api, conn, &p, name).await,
    }
}

/// The request of both actions.
fn by_name(api: &Api, conn: ConnInfo, p: &ReadParams, name: &str) -> PreparedQueryExecuteRequest {
    query_options!(PreparedQueryExecuteRequest, p, {
        // `fixtures/wire/rpc/consul-2.1.1-phase1/conns/000.c2s`
        agent: QuerySource {
            datacenter: api.config.datacenter.clone(),
            node: api.config.node_name.clone(),
            ..QuerySource::default()
        },
        source: source(&api.config, conn, p),
        query_id_or_name: name.to_owned(),
    })
}

/// `ConsistencyLevel` of the answer, which says the same as the header (http-api.md §7.2). The
/// server leaves it empty.
fn consistency_level(headers: &HeaderMap) -> String {
    let level = headers.get(EFFECTIVE_CONSISTENCY);
    let level = level.and_then(|v| v.to_str().ok());
    level.unwrap_or_default().to_owned()
}

async fn execute(
    api: &Api,
    conn: ConnInfo,
    query: &Query,
    p: &ReadParams,
    name: &str,
) -> Result<Response, Response> {
    let limit = limit(query)?;
    let connect = connect(query)?;
    let read = read::<PreparedQueryExecuteResponse>(api, conn, p, Kind::Query, |p| {
        let request = PreparedQueryExecuteRequest {
            limit,
            connect,
            ..by_name(api, conn, p, name)
        };
        Request::PreparedQueryExecute(Box::new(request))
    });
    let (mut headers, mut reply, charge) = read.await?;
    reply.consistency_level = consistency_level(&headers);
    add_cache_header(&mut headers, p);
    for node in reply.nodes.get_or_insert_default() {
        // As on the other reads (http-api.md §9.4), but absent checks stay `null` (§7.2).
        if let Some(service) = &mut node.service {
            service.tags.get_or_insert_default();
        }
        for check in node.checks.iter_mut().flatten() {
            check.service_tags.get_or_insert_default();
        }
    }
    Ok((headers, json(reply, charge)).into_response())
}

async fn explain(
    api: &Api,
    conn: ConnInfo,
    p: &ReadParams,
    name: &str,
) -> Result<Response, Response> {
    let read = read::<PreparedQueryExplainResponse>(api, conn, p, Kind::Query, |p| {
        Request::PreparedQueryExplain(Box::new(by_name(api, conn, p, name)))
    });
    let (headers, mut reply, charge) = read.await?;
    reply.consistency_level = consistency_level(&headers);
    Ok((headers, json(reply, charge)).into_response())
}

/// `?limit=`; 0 and below for none (http-api.md §9.24).
fn limit(query: &Query) -> Result<i64, Response> {
    let Some(sent) = query.get("limit").filter(|v| !v.is_empty()) else {
        return Ok(0);
    };
    sent.parse().map_err(|e: std::num::ParseIntError| {
        let reason = match e.kind() {
            IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => "value out of range",
            _ => "invalid syntax",
        };
        let problem = format!("Bad limit: strconv.Atoi: parsing {}: {reason}", quote(sent));
        text(StatusCode::INTERNAL_SERVER_ERROR, problem)
    })
}

/// `?connect=`, whose value counts (http-api.md §9.24).
fn connect(query: &Query) -> Result<bool, Response> {
    let Some(sent) = query.get("connect").filter(|v| !v.is_empty()) else {
        return Ok(false);
    };
    parse_bool(sent).ok_or_else(|| {
        let reason = format!("strconv.ParseBool: parsing {}: invalid syntax", quote(sent));
        let problem = format!("Error parsing 'connect' value: {reason}");
        text(StatusCode::INTERNAL_SERVER_ERROR, problem)
    })
}

async fn create(
    (State(api), Extension(conn), Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    // Kept to the end, see [`WriteArgs`].
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let prepared = decode(&body, &QUERY)?;
    let (id, charge) = apply(&api, conn, &query, &headers, "create", prepared).await?;
    Ok(json(serde_json::json!({ "ID": id }), charge))
}

/// The path names the query, not the body (http-api.md §7.2).
async fn update(
    (State(api), Extension(conn), Extension(query), headers, uri, body): WriteArgs,
) -> Result<Response, Response> {
    let id = rest(&uri, BELOW)?;
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    // http-api.md §9.14: a body of no bytes is no fault here.
    let prepared = if body.is_empty() {
        PreparedQuery::default()
    } else {
        decode(&body, &QUERY)?
    };
    let prepared = PreparedQuery { id, ..prepared };
    apply(&api, conn, &query, &headers, "update", prepared).await?;
    Ok(no_content())
}

/// Does not read a body.
async fn delete(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let prepared = PreparedQuery {
        id: rest(&uri, BELOW)?,
        ..PreparedQuery::default()
    };
    apply(&api, conn, &query, &headers, "delete", prepared).await?;
    Ok(no_content())
}

/// The ID that a create gives. Of the parameters `dc` and `token` alone count (http-api.md §9.18).
async fn apply(
    api: &Api,
    conn: ConnInfo,
    query: &Query,
    headers: &HeaderMap,
    op: &str,
    prepared: PreparedQuery,
) -> Result<(String, Charge), Response> {
    let request = Request::PreparedQueryApply(Box::new(PreparedQueryRequest {
        datacenter: dc(query),
        op: op.to_owned(),
        query: Some(Box::new(prepared)),
        token: token(query, headers),
    }));
    api.call(request, conn).await
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-001
    #[test]
    fn the_end_of_the_path_names_the_action() {
        // http-api.md §9.24
        for (rest, want) in [
            ("", Below::Id("")),
            ("a/b", Below::Id("a/b")),
            ("a/", Below::Id("a/")),
            ("a/execute/", Below::Id("a/execute/")),
            ("aexecute", Below::Id("aexecute")),
            ("execute", Below::Execute("")),
            ("a/execute", Below::Execute("a")),
            ("a/b/execute", Below::Execute("a/b")),
            ("explain/execute", Below::Execute("explain")),
            ("explain", Below::Explain("")),
            ("a/b/explain", Below::Explain("a/b")),
        ] {
            assert_eq!(below(rest), want, "{rest}");
        }
    }
}
