//! `/v1/agent/services` and `/v1/agent/service/*` (agent.md §4; http-api.md §4.2, §9.19, §9.20).

use axum::extract::State;
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::{get, put};
use axum::{Extension, Router};
use sha2::{Digest as _, Sha256};
use unsu_agent::Definition;
use unsu_structs::{AgentService, ServiceDefinition};

use super::{Args, GET, PUT, WriteArgs, by_id, changed, services};
use crate::Api;
use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, rest, route, route_below, text};
use crate::decode::{SERVICE, Shape, decode};
use crate::params::{Query, token};

const ONE: &str = "/v1/agent/service/";
const DEREGISTER: &str = "/v1/agent/service/deregister/";

const DEFINITION: Shape = Shape {
    is_alias: true,
    ..Shape::new(SERVICE)
};

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/agent/services", GET, get(list)))
        .merge(route("/v1/agent/service/register", PUT, put(register)))
        .merge(route_below(DEREGISTER, PUT, put(deregister)))
        .merge(route_below(ONE, GET, get(one)))
}

async fn list((State(api), _, Extension(query), ..): Args) -> Result<Response, Response> {
    let local = services(&api)?.local();
    let datacenter = &api.config.datacenter;
    let all = || {
        let ids = local.services();
        ids.filter_map(|(id, _)| local.shown_service(id, datacenter))
    };
    by_id(&query, local.size(), |s: &AgentService| &s.id, all).await
}

/// `?hash=` answers at once.
// ruling: M9-Q10
async fn one((State(api), _, _, _, uri): Args) -> Result<Response, Response> {
    let id = rest(&uri, ONE)?;
    let found = services(&api)?
        .local()
        .shown_service(&id, &api.config.datacenter);
    let Some(mut service) = found else {
        let problem = format!("unknown service ID: {id}");
        return Err(text(StatusCode::NOT_FOUND, problem));
    };
    service.content_hash = content_hash(&service);
    let hash = HeaderValue::from_str(&service.content_hash);
    let mut res = json(service, Charge::new(0)?);
    if let Ok(hash) = hash {
        let name = HeaderName::from_static("x-consul-contenthash");
        res.headers_mut().insert(name, hash);
    }
    Ok(res)
}

/// The first 16 digits of the SHA-256 over the JSON with sorted keys. Consul's is another one, of
/// the same form.
// ruling: M9-Q10
fn content_hash(service: &AgentService) -> String {
    // A `Value` sorts them.
    let sorted = serde_json::to_value(service).unwrap_or_default();
    let sum = Sha256::digest(sorted.to_string());
    let first = sum.first_chunk().copied().unwrap_or_default();
    format!("{:016x}", u64::from_be_bytes(first))
}

/// Whether `?replace-existing-checks` counts (agent.md §4.1).
fn replaces(query: &Query) -> bool {
    matches!(query.get("replace-existing-checks"), Some("" | "true"))
}

async fn register(
    (State(api), _, Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let mut def: ServiceDefinition = decode(&body, &DEFINITION)?;
    // agent.md §4.5: that of the body is taken, and goes nowhere. ruling: M9-Q14
    def.token = token(&query, &headers);
    let def = Definition::Service(Box::new(def));
    let done = services(&api)?.register(def, replaces(&query)).await;
    changed(done)
}

async fn deregister((State(api), _, _, _, uri): Args) -> Result<Response, Response> {
    let id = rest(&uri, DEREGISTER)?;
    changed(services(&api)?.deregister(&id).await)
}
