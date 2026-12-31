//! `/v1/agent/services` and `/v1/agent/service/*` (agent.md §4; http-api.md §4.2, §9.19, §9.20).

use axum::extract::State;
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::{get, put};
use axum::{Extension, Router};
use unsu_agent::Definition;
use unsu_structs::{AgentService, ServiceDefinition};

use super::{Args, GET, PUT, WriteArgs, by_id, changed, services};
use crate::Api;
use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, rest, route, route_below, text};
use crate::decode::{SERVICE, Shape, decode};
use crate::params::{Query, index_and_wait, token};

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

/// With `?hash=` once the service has another `ContentHash` than that, or the wait is over (cache.md
/// §7.1).
async fn one((State(api), _, Extension(query), _, uri): Args) -> Result<Response, Response> {
    let id = rest(&uri, ONE)?;
    let agent = services(&api)?;
    let (_, wait) = index_and_wait(&query)?;
    // 16 digits, zeros in front too. ruling: M9-Q10
    let digits = |hash: u64| format!("{hash:016x}");
    // Apart: in the head of the `if` the whole state would live as long as the wait.
    let now = agent.local().content_hash(&id);
    if let Some(now) = now
        && query.get("hash") == Some(&*digits(now))
    {
        tokio::select! {
            () = agent.changes_from(&id, now, wait) => {}
            // As a blocked read (ruling M5-Q15).
            () = api.stopping.cancelled() => {}
        }
    }
    let local = agent.local();
    let found = local.shown_service(&id, &api.config.datacenter);
    let Some((mut service, hash)) = found.zip(local.content_hash(&id)) else {
        let problem = format!("unknown service ID: {id}");
        return Err(text(StatusCode::NOT_FOUND, problem));
    };
    service.content_hash = digits(hash);
    let hash = HeaderValue::from_str(&service.content_hash);
    let mut res = json(service, Charge::new(0)?);
    if let Ok(hash) = hash {
        let name = HeaderName::from_static("x-consul-contenthash");
        res.headers_mut().insert(name, hash);
    }
    Ok(res)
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
