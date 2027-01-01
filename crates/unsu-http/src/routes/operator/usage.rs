//! `/v1/operator/usage` and `/v1/operator/utilization` (`agent-operations.md` §11.1;
//! `fixtures/server/m13/logs/e2routes-1.txt`).

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use indexmap::IndexMap;
use serde::Serialize;
use unsu_rpc::Request;
use unsu_structs::{ServiceUsage, UsageResponse};

use crate::Api;
use crate::conventions::{json, route, text};
use crate::params::ReadParams;
use crate::read::{EFFECTIVE_CONSISTENCY, Kind, query_options, read};
use crate::routes::{Args, GET};

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/operator/usage", GET, get(usage)))
        .merge(route("/v1/operator/utilization", GET, get(utilization)))
}

/// The answer, its fields in the order of the recorded one.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
#[expect(clippy::struct_field_names, reason = "the JSON is so")]
struct Usage {
    usage: IndexMap<String, Counted>,
    index: u64,
    last_contact: i64,
    known_leader: bool,
    consistency_level: String,
    not_modified: bool,
    backend: i64,
    #[serde(rename = "ResultsFilteredByACLs")]
    results_filtered_by_acls: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Counted {
    services: i64,
    service_instances: i64,
    connect_service_instances: IndexMap<String, i64>,
    billable_service_instances: i64,
    nodes: i64,
}

impl From<ServiceUsage> for Counted {
    fn from(u: ServiceUsage) -> Self {
        let mut kinds = u.connect_service_instances.unwrap_or_default();
        // Between agents they have no order.
        kinds.sort_keys();
        Self {
            services: u.services,
            service_instances: u.service_instances,
            connect_service_instances: kinds,
            billable_service_instances: u.billable_service_instances,
            nodes: u.nodes,
        }
    }
}

async fn usage(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read::<UsageResponse>(&api, conn, &p, Kind::Query, |p| {
        let request = query_options!(UsageRequest, p, { global: query.flag("global") });
        Request::OperatorUsage(Box::new(request))
    });
    let (headers, reply, charge) = read.await?;
    let level = headers.get(EFFECTIVE_CONSISTENCY);
    let level = level.and_then(|level| level.to_str().ok());
    let usage = reply.usage.unwrap_or_default().into_iter();
    let body = Usage {
        usage: usage.map(|(dc, u)| (dc, u.into())).collect(),
        index: reply.index,
        last_contact: reply.last_contact,
        known_leader: reply.known_leader,
        consistency_level: level.unwrap_or_default().to_owned(),
        not_modified: reply.not_modified,
        backend: reply.backend,
        results_filtered_by_acls: reply.results_filtered_by_ac_ls,
    };
    Ok((headers, json(body, charge)).into_response())
}

async fn utilization() -> Response {
    let problem = "operator utilization requires Consul Enterprise";
    text(StatusCode::NOT_FOUND, problem)
}
