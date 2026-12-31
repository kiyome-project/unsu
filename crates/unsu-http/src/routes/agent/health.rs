//! `/v1/agent/health/service/id/:id` and `name/:name` (agent.md §4.4; http-api.md §4.2).

use std::collections::HashMap;

use axum::extract::State;
use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use serde::Serialize;
use unsu_agent::{Check, Local};
use unsu_checks::Status;
use unsu_server::{LARGE, Permit};
use unsu_structs::{AgentService, ApiHealthCheck, ApiHealthCheckDefinition, HealthCheck};

use super::{Args, GET, failed, services};
use crate::Api;
use crate::budget::Charge;
use crate::conventions::{json, rest, route_below};
use crate::params::Query;

const BY_ID: &str = "/v1/agent/health/service/id/";
const BY_NAME: &str = "/v1/agent/health/service/name/";

/// The most bytes of an answer, about (unsu value): each instance of a name shows all checks of the
/// node.
const MOST: usize = 64 << 20;

/// `AggregatedStatus`; a later one counts more.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Health {
    Passing,
    Warning,
    Critical,
    Maintenance,
}

impl Health {
    fn of(check: &Check) -> Self {
        match check.status() {
            _ if check.ttl().is_none() => Self::Maintenance,
            Status::Passing => Self::Passing,
            Status::Warning => Self::Warning,
            Status::Critical => Self::Critical,
        }
    }

    fn worst<'a>(checks: impl IntoIterator<Item = &'a Check>) -> Self {
        let all = checks.into_iter().map(Self::of);
        all.max().unwrap_or(Self::Passing)
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Passing => "passing",
            Self::Warning => "warning",
            Self::Critical => "critical",
            Self::Maintenance => "maintenance",
        }
    }

    fn code(self) -> StatusCode {
        match self {
            Self::Passing => StatusCode::OK,
            Self::Warning => StatusCode::TOO_MANY_REQUESTS,
            Self::Critical | Self::Maintenance => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
}

/// Go's `AgentServiceChecksInfo`, whose struct would hold the checks of the node once for each
/// service.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Info<'a> {
    aggregated_status: &'static str,
    service: Option<&'a AgentService>,
    checks: Option<Vec<&'a ApiHealthCheck>>,
}

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route_below(BY_ID, GET, get(id)))
        .merge(route_below(BY_NAME, GET, get(name)))
}

async fn id((State(api), _, Extension(query), _, uri): Args) -> Result<Response, Response> {
    let id = rest(&uri, BY_ID)?;
    if id.is_empty() {
        return Err(failed("Missing serviceID".to_owned()));
    }
    let local = services(&api)?.local();
    if let Some((key, _)) = local.entry(&id) {
        return found(&api, &query, &local, &[key], true).await;
    }
    let none = Info {
        aggregated_status: Health::Critical.as_str(),
        service: None,
        checks: None,
    };
    unknown(&query, &format!("ServiceId {id} not found"), none)
}

async fn name((State(api), _, Extension(query), _, uri): Args) -> Result<Response, Response> {
    let name = rest(&uri, BY_NAME)?;
    if name.is_empty() {
        return Err(failed("Missing service Name".to_owned()));
    }
    let local = services(&api)?.local();
    let named = local.services().filter(|(_, s)| s.service.service == name);
    let keys: Vec<&String> = named.map(|(key, _)| key).collect();
    if keys.is_empty() {
        return unknown(&query, &format!("ServiceName {name} Not Found"), [(); 0]);
    }
    found(&api, &query, &local, &keys, false).await
}

fn unknown(query: &Query, reason: &str, body: impl Serialize) -> Result<Response, Response> {
    let res = if is_text(query) {
        plain(reason)
    } else {
        json(body, Charge::new(0)?)
    };
    Ok(with_reason(res, StatusCode::NOT_FOUND, reason))
}

/// The answer for the services with these keys of `local`: an object for `one`, else a list.
async fn found(
    api: &Api,
    query: &Query,
    local: &Local,
    keys: &[&String],
    one: bool,
) -> Result<Response, Response> {
    let mut of_node = Vec::new();
    let mut of_service: HashMap<&str, Vec<&Check>> = HashMap::new();
    for (_, check) in local.checks() {
        match &check.service {
            None => of_node.push(check),
            Some(service) => of_service.entry(service).or_default().push(check),
        }
    }
    let own = |key: &String| of_service.get(key.as_str()).into_iter().flatten().copied();
    let node = Health::worst(of_node.iter().copied());
    let health = |key: &String| Health::worst(own(key)).max(node);
    let worst = keys.iter().map(|key| health(key)).max();
    let worst = worst.unwrap_or(Health::Passing);
    if is_text(query) {
        return Ok(with_reason(
            plain(worst.as_str()),
            worst.code(),
            worst.as_str(),
        ));
    }

    // Besides the texts, the keys of a check and of its `Definition`.
    let size = |c: &&Check| 700 + c.id.len() + c.name.len() + c.notes.len() + c.output().len();
    let size = local.size() + of_node.iter().map(size).sum::<usize>() * keys.len();
    if size > MOST {
        // unsu text
        return Err(failed(format!(
            "unsu: the answer would take about {size} bytes, the most is {MOST}: each service shows \
             all checks of the node; ask by the ID, or with ?format=text"
        )));
    }
    let mut charge = Charge::new(size)?;
    charge.permit = Permit::acquire(size > LARGE).await;
    let show = |c: &Check| {
        let sent = local.sent_check(&c.id, &api.config.node_name);
        sent.map(shown)
    };
    let (all, of_node) = charge.permit.run(|| {
        let all = keys.iter().filter_map(|key| {
            let service = local.shown_service(key, &api.config.datacenter)?;
            let checks: Vec<_> = own(key).filter_map(show).collect();
            Some((service, checks, health(key).as_str()))
        });
        let all: Vec<_> = all.collect();
        let of_node: Vec<_> = of_node.into_iter().filter_map(show).collect();
        (all, of_node)
    });
    let infos = all.iter().map(|(service, checks, health)| Info {
        aggregated_status: health,
        service: Some(service),
        checks: Some(of_node.iter().chain(checks).collect()),
    });
    let mut infos: Vec<_> = infos.collect();
    let res = if one {
        json(infos.pop(), charge)
    } else {
        json(infos, charge)
    };
    Ok(with_reason(res, worst.code(), worst.as_str()))
}

/// The check of a sync as these routes show it: without its type, and with a whole `Definition`.
fn shown(c: HealthCheck) -> ApiHealthCheck {
    let none = || "0s".to_owned();
    ApiHealthCheck {
        check_id: c.check_id,
        definition: ApiHealthCheckDefinition {
            deregister_critical_service_after: none(),
            interval: none(),
            timeout: none(),
            ..ApiHealthCheckDefinition::default()
        },
        name: c.name,
        node: c.node,
        notes: c.notes,
        output: c.output,
        service_id: c.service_id,
        service_name: c.service_name,
        service_tags: c.service_tags,
        status: c.status,
        ..ApiHealthCheck::default()
    }
}

/// Every other `format` is JSON (agent.md §4.4).
fn is_text(query: &Query) -> bool {
    query.get("format") == Some("text")
}

/// `word` as it is recorded, without a charset.
fn plain(word: &str) -> Response {
    ([(header::CONTENT_TYPE, "text/plain")], word.to_owned()).into_response()
}

fn with_reason(mut res: Response, status: StatusCode, reason: &str) -> Response {
    // Else the answer could not be made.
    if res.status() == StatusCode::OK {
        *res.status_mut() = status;
        if let Ok(reason) = HeaderValue::from_bytes(reason.as_bytes()) {
            let name = HeaderName::from_static("x-consul-reason");
            res.headers_mut().insert(name, reason);
        }
    }
    res
}
