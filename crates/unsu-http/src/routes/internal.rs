//! `/v1/internal/*`: the one route that tools of others call (http-api.md §8, §9.16).

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::put;
use serde::{Deserialize, Serialize};
use unsu_rpc::NO_PATH;

use super::{PUT, WriteArgs};
use crate::Api;
use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, route, text};
use crate::decode::{Shape, decode};

const ASSIGN: Shape = Shape::new("structs.AssignServiceManualVIPsRequest");

#[derive(Default, Deserialize)]
#[serde(
    default,
    rename = "AssignServiceManualVIPsRequest",
    rename_all = "PascalCase"
)]
struct Assign {
    #[serde(rename = "Service")]
    _service: String,
    #[serde(rename = "ManualVIPs")]
    _manual_vips: Vec<String>,
    datacenter: String,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Assigned {
    found: bool,
    unassigned_from: Option<()>,
}

pub(super) fn router() -> Router<Api> {
    route("/v1/internal/service-virtual-ip", PUT, put(assign))
}

/// `?dc=` changes nothing, the datacenter of the body counts (http-api.md §9.14).
// ruling: M5-Q25: `false` also for a service of the mesh, where Consul stores the addresses and
// says `true`: unsu has no virtual IPs yet, and `true` would tell the caller that they are stored.
async fn assign((State(api), _, _, _, _, body): WriteArgs) -> Result<Response, Response> {
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let r: Assign = decode(&body, &ASSIGN)?;
    if !r.datacenter.is_empty() && r.datacenter != api.config.datacenter {
        return Err(text(StatusCode::INTERNAL_SERVER_ERROR, NO_PATH));
    }
    let none = Assigned {
        found: false,
        unassigned_from: None,
    };
    Ok(json(none, Charge::new(0)?))
}
