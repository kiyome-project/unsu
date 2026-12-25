//! The routes, one file for each group.

mod catalog;
mod health;
mod status;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Uri};
use axum::{Extension, Router};
use unsu_structs::{QuerySource, ServiceSpecificRequest};

use crate::params::{Query, ReadParams};
use crate::read::query_options;
use crate::{Api, ConnInfo};

const GET: &[Method] = &[Method::GET];

/// What the handler of a read takes, as its one argument.
type Args = (
    State<Api>,
    Extension<ConnInfo>,
    Extension<Query>,
    HeaderMap,
    Uri,
);

pub(crate) fn router() -> Router<Api> {
    Router::new()
        .merge(status::router())
        .merge(catalog::router())
        .merge(health::router())
}

/// `X-Cache` for `?cached`, on the routes that send it (http-api.md §9.5).
fn add_cache_header(headers: &mut HeaderMap, p: &ReadParams) {
    if p.cached {
        // ruling: M5-Q8: there is no cache, so each read is a miss.
        let name = HeaderName::from_static("x-cache");
        headers.insert(name, HeaderValue::from_static("MISS"));
    }
}

/// `Source` for `?near=` (rpc.md §5.1).
fn source(api: &Api, conn: ConnInfo, p: &ReadParams) -> QuerySource {
    QuerySource {
        datacenter: api.config.datacenter.clone(),
        node: p.near.clone(),
        ip: conn.client().ip().to_string(),
        ..QuerySource::default()
    }
}

/// The request for the instances of `service` that have every `?tag=` (http-api.md §9.10,
/// rpc.md §9.17 t).
fn service_request(
    api: &Api,
    conn: ConnInfo,
    query: &Query,
    p: &ReadParams,
    service: &str,
) -> ServiceSpecificRequest {
    let tags: Vec<String> = query.all("tag").map(str::to_owned).collect();
    query_options!(ServiceSpecificRequest, p, {
        source: source(api, conn, p),
        node_meta_filters: p.node_meta.clone(),
        service_name: service.to_owned(),
        service_tag: tags.first().cloned().unwrap_or_default(),
        tag_filter: !tags.is_empty(),
        service_tags: Some(tags).filter(|t| !t.is_empty()),
    })
}
