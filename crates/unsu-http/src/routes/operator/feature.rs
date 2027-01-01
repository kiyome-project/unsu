//! `/v1/operator/features` and `/v1/operator/feature/:name` (`agent-operations.md` §11.2;
//! `fixtures/server/m13/logs/e2routes-1.txt`).

use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use kiyome_http::gojson::parse_uint;
use serde::{Deserialize, Serialize};
use unsu_rpc::{FORWARDED, GATES_NEED_ONE_VERSION, Request};
use unsu_structs::{
    FeatureGate, FeatureGateGetResponse, FeatureGateSetRequest, FeatureGateSetResponse,
};

use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, param, route, route_below, text};
use crate::decode::{Shape, decode};
use crate::params::{ReadParams, dc, token};
use crate::read::{Kind, is_unknown_gate, query_options, read};
use crate::routes::{Args, GET, WriteArgs};
use crate::{Api, ConnInfo, refused};

const SETTING: Shape = Shape {
    prefix: "error parsing feature gate setting: ",
    ..Shape::new("structs.FeatureGateSetRequest")
};
const GATE: &str = "/v1/operator/feature/";
const METHODS: &[Method] = &[Method::GET, Method::PUT];
const NO_NAME: &str = "feature gate name is required";

pub(super) fn router() -> Router<Api> {
    let gate = get(show).put(set);
    Router::new()
        .merge(route("/v1/operator/features", GET, get(list)))
        .merge(route("/v1/operator/feature", METHODS, gate.clone()))
        .merge(route_below(GATE, METHODS, gate))
}

/// A gate, its fields in the order of the recorded one.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
#[expect(clippy::struct_excessive_bools, reason = "the JSON is so")]
struct Gate {
    name: String,
    stage: String,
    min_version: String,
    default_enabled: bool,
    before_minimum_version: String,
    description: String,
    owner: String,
    desired_enabled: bool,
    effective_enabled: bool,
    eligible: bool,
    source: String,
    reason: String,
    policy_index: u64,
    status_index: u64,
}

impl From<FeatureGate> for Gate {
    fn from(g: FeatureGate) -> Self {
        Self {
            name: g.name,
            stage: g.stage,
            min_version: g.min_version,
            default_enabled: g.default_enabled,
            before_minimum_version: g.before_minimum_version,
            description: g.description,
            owner: g.owner,
            desired_enabled: g.desired_enabled,
            effective_enabled: g.effective_enabled,
            eligible: g.eligible,
            source: g.source,
            reason: g.reason,
            policy_index: g.policy_index,
            status_index: g.status_index,
        }
    }
}

async fn gates(
    api: &Api,
    conn: ConnInfo,
    p: &ReadParams,
    name: &str,
) -> Result<(HeaderMap, Vec<Gate>, Charge), Response> {
    let read = read::<FeatureGateGetResponse>(api, conn, p, Kind::Feature, |p| {
        let request = query_options!(FeatureGateGetRequest, p, { name: name.to_owned() });
        Request::OperatorFeatureGateGet(Box::new(request))
    });
    let (headers, reply, charge) = read.await?;
    let gates = reply.features.unwrap_or_default().into_iter();
    Ok((headers, gates.map(Gate::from).collect(), charge))
}

async fn list(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let (headers, gates, charge) = gates(&api, conn, &p, "").await?;
    Ok((headers, json(gates, charge)).into_response())
}

async fn show(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, GATE, NO_NAME)?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let (headers, gates, charge) = gates(&api, conn, &p, &name).await?;
    let gate = gates.into_iter().find(|g| g.name == name).ok_or_else(|| {
        // Of a server of Consul's that leads for the first time (agent-operations.md §11.4).
        let problem = "feature-gate policy is not yet initialized; retry after the leader has \
                       committed the first policy generation";
        text(StatusCode::SERVICE_UNAVAILABLE, problem)
    })?;
    Ok((headers, json(gate, charge)).into_response())
}

/// What a `PUT` takes; the error texts name the struct.
#[derive(Default, Deserialize)]
#[serde(default, rename = "FeatureGateSetRequest", rename_all = "PascalCase")]
struct Setting {
    enabled: bool,
}

/// What a `PUT` answers.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Set {
    applied: bool,
    feature: Gate,
}

/// The body is looked at before `cas`, as recorded.
async fn set(
    (State(api), Extension(conn), Extension(query), headers, uri, body): WriteArgs,
) -> Result<Response, Response> {
    let name = param(&uri, GATE, NO_NAME)?;
    // Kept to the end, see [`WriteArgs`].
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let setting: Setting = decode(&body, &SETTING)?;
    let cas = query.get("cas").map(parse_uint).transpose();
    let cas = cas.map_err(|problem| {
        let problem = format!("error parsing cas value: {problem}");
        text(StatusCode::BAD_REQUEST, problem)
    })?;
    let request = FeatureGateSetRequest {
        datacenter: dc(&query),
        enabled: setting.enabled,
        // agent-operations.md §11.2: 0 is like none.
        expected_policy_index: cas.unwrap_or_default(),
        name,
        token: token(&query, &headers),
    };
    let request = Request::OperatorFeatureGateSet(Box::new(request));
    let reply = api.ask::<FeatureGateSetResponse>(request, conn, failed);
    let (reply, charge) = reply.await?;
    let answer = Set {
        applied: reply.applied,
        feature: reply.feature.into(),
    };
    Ok(json(answer, charge))
}

fn failed(problem: String) -> Response {
    let status = match problem.trim_start_matches(FORWARDED) {
        // ruling: M13-Q16
        GATES_NEED_ONE_VERSION => StatusCode::SERVICE_UNAVAILABLE,
        bare if is_unknown_gate(bare) => StatusCode::NOT_FOUND,
        _ => return refused(problem),
    };
    text(status, problem)
}
