//! The routes, one file for each group.

mod agent;
mod catalog;
mod coordinate;
mod health;
mod internal;
mod kv;
pub(crate) mod operator;
mod query;
mod session;
mod snapshot;
mod status;
pub(crate) mod txn;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Uri};
use axum::{Extension, Router};
use unsu_config::Config;
use unsu_structs::{QuerySource, ServiceSpecificRequest};

use crate::params::{Query, ReadParams};
use crate::read::query_options;
use crate::{Api, ConnInfo};

const GET: &[Method] = &[Method::GET];
const PUT: &[Method] = &[Method::PUT];

/// What the handler of a read takes, as its one argument.
type Args = (
    State<Api>,
    Extension<ConnInfo>,
    Extension<Query>,
    HeaderMap,
    Uri,
);

/// What the handler of a write takes, as its one argument. It keeps the bytes of its body until the
/// call has returned: what it decoded from them is as large, and only they are charged (ruling
/// M5-Q60).
pub(super) type WriteArgs = (
    State<Api>,
    Extension<ConnInfo>,
    Extension<Query>,
    HeaderMap,
    Uri,
    Body,
);

pub(crate) fn router() -> Router<Api> {
    Router::new()
        .merge(status::router())
        .merge(catalog::router())
        .merge(health::router())
        .merge(kv::router())
        .merge(session::router())
        .merge(coordinate::router())
        .merge(txn::router())
        .merge(query::router())
        .merge(operator::router())
        .merge(snapshot::router())
        .merge(internal::router())
        .merge(agent::router())
}

/// Puts `given`, from beside the body, in place of what the body says, unless it is empty.
fn overrule(field: &mut String, given: String) {
    if !given.is_empty() {
        *field = given;
    }
}

/// `X-Cache` for `?cached`, on the routes that send it; an error has none (http-api.md §9.5).
fn add_cache_header(headers: &mut HeaderMap, p: &ReadParams) {
    if p.cached {
        // ruling: M5-Q8: there is no cache, so each read is a miss.
        let name = HeaderName::from_static("x-cache");
        headers.insert(name, HeaderValue::from_static("MISS"));
    }
}

/// `Source` for `?near=` (rpc.md §5.1).
fn source(config: &Config, conn: ConnInfo, p: &ReadParams) -> QuerySource {
    QuerySource {
        datacenter: config.datacenter.clone(),
        node: p.near.clone(),
        ip: conn.client().ip().to_string(),
        ..QuerySource::default()
    }
}

/// The request for the instances of `service` that have every `?tag=` (http-api.md §9.10,
/// rpc.md §9.17 t).
fn service_request(
    config: &Config,
    conn: ConnInfo,
    query: &Query,
    p: &ReadParams,
    service: &str,
) -> ServiceSpecificRequest {
    let tags: Vec<String> = query.all("tag").map(str::to_owned).collect();
    query_options!(ServiceSpecificRequest, p, {
        source: source(config, conn, p),
        node_meta_filters: p.node_meta.clone(),
        service_name: service.to_owned(),
        service_tag: tags.first().cloned().unwrap_or_default(),
        tag_filter: !tags.is_empty(),
        service_tags: Some(tags).filter(|t| !t.is_empty()),
    })
}

#[cfg(test)]
mod tests {
    use unsu_config::{Source, Sources, load};

    use super::*;

    // req: API-004
    #[test]
    fn the_source_reaches_the_request() {
        let mut sources = Sources::default();
        let hcl = "datacenter = \"own\"\ndata_dir = \"/x\"\nbind_addr = \"192.0.2.1\"\n";
        sources.sources.push(Source::Hcl(hcl.into()));
        let config = load(&sources).unwrap().config;
        let conn = ConnInfo::new(
            "[::ffff:192.0.2.9]:4000".parse().unwrap(),
            "192.0.2.1:8500".parse().unwrap(),
        );
        let query = Query::parse(Some("dc=other&near=n1")).unwrap();
        let p = ReadParams::parse(&query, &HeaderMap::new(), "node-1").unwrap();
        // rpc.md §5.1.
        let want = QuerySource {
            datacenter: "own".into(),
            node: "n1".into(),
            ip: "192.0.2.9".into(),
            ..QuerySource::default()
        };
        assert_eq!(
            service_request(&config, conn, &query, &p, "web").source,
            want
        );
    }

    // req: API-003
    #[test]
    fn a_token_of_the_request_overrules_that_of_the_body() {
        for (given, want) in [("given", "given"), ("", "sent")] {
            let mut token = "sent".to_owned();
            overrule(&mut token, given.to_owned());
            assert_eq!(token, want);
        }
    }
}
