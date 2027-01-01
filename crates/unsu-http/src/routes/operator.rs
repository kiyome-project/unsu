//! `/v1/operator/*` (http-api.md §7.3, §7.4, §9.14, §9.18, §9.26). None of the answers here has
//! index headers.

mod feature;
mod keyring;
mod usage;

use axum::extract::State;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::{Extension, Router};
use indexmap::IndexMap;
use kiyome_gotypes::GoTime;
use kiyome_gotypes::duration::format_go_signed;
use kiyome_http::gojson::parse_uint;
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Serialize, Serializer};
use unsu_agent::NO_ADDRESSES;
use unsu_rpc::Request;
use unsu_server::autopilot_defaults;
use unsu_structs::{
    AutopilotConfig, AutopilotHealthReply, AutopilotServerHealth, AutopilotSetConfigRequest,
    AutopilotStateReply, AutopilotStateServer, DCSpecificRequest, RaftConfigurationResponse,
    RaftRemovePeerRequest,
};

use super::{Args, GET, WriteArgs};
use crate::Api;
use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, no_content, route, text};
use crate::decode::{Package, Shape, decode};
use crate::params::{ReadParams, dc, token};
use crate::read::query_options;

const CONFIGURATION: Shape = Shape {
    prefix: "Error parsing autopilot config: ",
    package: Package::Api,
    ..Shape::new("api.AutopilotConfiguration")
};

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route(
            "/v1/operator/raft/configuration",
            GET,
            get(raft_configuration),
        ))
        .merge(route(
            "/v1/operator/raft/peer",
            &[Method::DELETE],
            delete(remove_peer),
        ))
        .merge(route(
            "/v1/operator/raft/transfer-leader",
            &[Method::POST],
            post(transfer_leader),
        ))
        .merge(route(
            "/v1/operator/autopilot/configuration",
            &[Method::GET, Method::PUT],
            get(configuration).put(configure),
        ))
        .merge(route("/v1/operator/autopilot/health", GET, get(health)))
        .merge(route("/v1/operator/autopilot/state", GET, get(state)))
        .merge(feature::router())
        .merge(keyring::router())
        .merge(usage::router())
}

/// The reply to a read, which checks the parameters of every read (http-api.md §9.18).
async fn ask<T: DeserializeOwned>(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
    request: fn(Box<DCSpecificRequest>) -> Request,
) -> Result<(T, Charge), Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let request = request(Box::new(query_options!(DCSpecificRequest, p, {})));
    api.call(request, conn).await
}

async fn raft_configuration(args: Args) -> Result<Response, Response> {
    let reply = ask::<RaftConfigurationResponse>(args, Request::OperatorRaftGetConfiguration);
    let (reply, charge) = reply.await?;
    Ok(json(reply, charge))
}

/// An empty `id` or `address` is one too (http-api.md §9.26). Of the other parameters `dc` and
/// `token` alone count (ruling M5-Q81).
async fn remove_peer(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let request = RaftRemovePeerRequest {
        datacenter: dc(&query),
        token: token(&query, &headers),
        ..RaftRemovePeerRequest::default()
    };
    let request = match (query.get("id"), query.get("address")) {
        (Some(id), None) => Request::OperatorRaftRemovePeerById(Box::new(RaftRemovePeerRequest {
            id: id.to_owned(),
            ..request
        })),
        (None, Some(address)) => {
            Request::OperatorRaftRemovePeerByAddress(Box::new(RaftRemovePeerRequest {
                address: address.to_owned(),
                ..request
            }))
        }
        // http-api.md §7.3
        (None, None) => {
            let problem = "Must specify either ?id with the server's ID or ?address with IP:port \
                           of peer to remove";
            return Err(text(StatusCode::BAD_REQUEST, problem));
        }
        (Some(_), Some(_)) => {
            let problem = "Must specify only one of ?id or ?address";
            return Err(text(StatusCode::BAD_REQUEST, problem));
        }
    };
    api.call::<IgnoredAny>(request, conn).await?;
    Ok(no_content())
}

/// Reads no parameter but `id`; an empty one is none (http-api.md §9.26).
async fn transfer_leader(
    (State(api), _, Extension(query), ..): Args,
) -> Result<Response, Response> {
    let moved = api.agent.transfer_leadership(query.get("id")).await;
    moved.map_err(|problem| {
        // agent.md §7.1
        let status = if problem == NO_ADDRESSES {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        };
        text(status, problem)
    })?;
    Ok(json(
        serde_json::json!({ "Success": true }),
        Charge::new(0)?,
    ))
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "what serde calls it with"
)]
fn go_duration<S: Serializer>(nanos: &i64, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&format_go_signed(*nanos))
}

/// What a `GET` answers and a `PUT` takes, where a field that is left out has its default
/// (http-api.md §7.4).
#[derive(Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct AutopilotConfiguration {
    cleanup_dead_servers: bool,
    #[serde(serialize_with = "go_duration")]
    last_contact_threshold: i64,
    max_trailing_logs: u64,
    min_quorum: u64,
    #[serde(serialize_with = "go_duration")]
    server_stabilization_time: i64,
    redundancy_zone_tag: String,
    disable_upgrade_migration: bool,
    upgrade_version_tag: String,
    create_index: u64,
    modify_index: u64,
}

impl Default for AutopilotConfiguration {
    fn default() -> Self {
        autopilot_defaults().into()
    }
}

impl From<AutopilotConfig> for AutopilotConfiguration {
    fn from(c: AutopilotConfig) -> Self {
        Self {
            cleanup_dead_servers: c.cleanup_dead_servers,
            last_contact_threshold: c.last_contact_threshold,
            max_trailing_logs: c.max_trailing_logs,
            min_quorum: c.min_quorum,
            server_stabilization_time: c.server_stabilization_time,
            redundancy_zone_tag: c.redundancy_zone_tag,
            disable_upgrade_migration: c.disable_upgrade_migration,
            upgrade_version_tag: c.upgrade_version_tag,
            create_index: c.create_index,
            modify_index: c.modify_index,
        }
    }
}

/// Reads `body` as autopilot's configuration, for the fuzzer.
#[cfg(any(fuzzing, test))]
pub(crate) fn fuzz(body: &[u8]) {
    drop(decode::<AutopilotConfiguration>(body, &CONFIGURATION));
}

async fn configuration(args: Args) -> Result<Response, Response> {
    let reply = ask::<AutopilotConfig>(args, Request::OperatorAutopilotGetConfiguration);
    let (config, charge) = reply.await?;
    Ok(json(AutopilotConfiguration::from(config), charge))
}

/// The order of the checks is that of http-api.md §9.26.
async fn configure(
    (State(api), Extension(conn), Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    // Kept to the end, see [`WriteArgs`].
    let body = bytes(&api.config.limits, body, Cap::Autopilot).await?;
    let sent: AutopilotConfiguration = decode(&body, &CONFIGURATION)?;
    let cas = query.get("cas").map(parse_uint).transpose();
    let cas = cas.map_err(|problem| {
        let problem = format!("Error parsing cas value: {problem}");
        text(StatusCode::BAD_REQUEST, problem)
    })?;
    let request = AutopilotSetConfigRequest {
        cas: cas.is_some(),
        config: AutopilotConfig {
            cleanup_dead_servers: sent.cleanup_dead_servers,
            last_contact_threshold: sent.last_contact_threshold,
            max_trailing_logs: sent.max_trailing_logs,
            min_quorum: sent.min_quorum,
            server_stabilization_time: sent.server_stabilization_time,
            redundancy_zone_tag: sent.redundancy_zone_tag,
            disable_upgrade_migration: sent.disable_upgrade_migration,
            upgrade_version_tag: sent.upgrade_version_tag,
            // Those of the body count for nothing (http-api.md §9.26).
            create_index: 0,
            modify_index: cas.unwrap_or_default(),
        },
        datacenter: dc(&query),
        token: token(&query, &headers),
    };
    let request = Request::OperatorAutopilotSetConfiguration(Box::new(request));
    let (is_written, charge) = api.call::<bool>(request, conn).await?;
    // The reply to a write without `cas` is `false` (rpc.md §9.17 q).
    Ok(json(is_written || cas.is_none(), charge))
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Health {
    healthy: bool,
    failure_tolerance: i64,
    servers: Vec<HealthServer>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct HealthServer {
    #[serde(rename = "ID")]
    id: String,
    name: String,
    address: String,
    serf_status: &'static str,
    version: String,
    leader: bool,
    #[serde(serialize_with = "go_duration")]
    last_contact: i64,
    last_term: u64,
    last_index: u64,
    healthy: bool,
    voter: bool,
    stable_since: GoTime,
}

impl From<AutopilotServerHealth> for HealthServer {
    fn from(s: AutopilotServerHealth) -> Self {
        Self {
            id: s.id,
            name: s.name,
            address: s.address,
            // gossip.md §13.1
            serf_status: match s.serf_status {
                1 => "alive",
                2 => "leaving",
                3 => "left",
                4 => "failed",
                _ => "none",
            },
            version: s.version,
            leader: s.leader,
            last_contact: s.last_contact,
            last_term: s.last_term,
            last_index: s.last_index,
            healthy: s.healthy,
            voter: s.voter,
            // Whole seconds here, but not in the state (http-api.md §7.4).
            stable_since: GoTime {
                nsec: 0,
                ..s.stable_since
            },
        }
    }
}

/// 429 when not healthy (http-api.md §7.4).
async fn health(args: Args) -> Result<Response, Response> {
    let reply = ask::<AutopilotHealthReply>(args, Request::OperatorServerHealth);
    let (reply, charge) = reply.await?;
    let status = if reply.healthy {
        StatusCode::OK
    } else {
        StatusCode::TOO_MANY_REQUESTS
    };
    let servers = reply.servers.unwrap_or_default().into_iter();
    let health = Health {
        healthy: reply.healthy,
        failure_tolerance: reply.failure_tolerance,
        servers: servers.map(HealthServer::from).collect(),
    };
    let mut res = json(health, charge);
    *res.status_mut() = status;
    Ok(res)
}

/// Without the keys that only an enterprise server has (http-api.md §7.4).
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct AutopilotState {
    healthy: bool,
    failure_tolerance: i64,
    optimistic_failure_tolerance: i64,
    servers: IndexMap<String, StateServer>,
    leader: String,
    voters: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct StateServer {
    #[serde(rename = "ID")]
    id: String,
    name: String,
    address: String,
    node_status: String,
    version: String,
    #[serde(serialize_with = "go_duration")]
    last_contact: i64,
    last_term: u64,
    last_index: u64,
    healthy: bool,
    stable_since: GoTime,
    read_replica: bool,
    status: String,
    meta: Option<IndexMap<String, String>>,
    node_type: String,
}

impl From<AutopilotStateServer> for StateServer {
    fn from(s: AutopilotStateServer) -> Self {
        Self {
            id: s.server.id,
            name: s.server.name,
            address: s.server.address,
            node_status: s.server.node_status,
            version: s.server.version,
            last_contact: s.stats.last_contact,
            last_term: s.stats.last_term,
            last_index: s.stats.last_index,
            healthy: s.health.healthy,
            stable_since: s.health.stable_since,
            read_replica: false,
            status: s.state,
            meta: s.server.meta,
            node_type: s.server.node_type,
        }
    }
}

async fn state(args: Args) -> Result<Response, Response> {
    let reply = ask::<AutopilotStateReply>(args, Request::OperatorAutopilotState);
    let (reply, charge) = reply.await?;
    let servers = reply.servers.unwrap_or_default().into_iter();
    let state = AutopilotState {
        healthy: reply.healthy,
        failure_tolerance: reply.failure_tolerance,
        // ruling: M5-Q81
        optimistic_failure_tolerance: reply.failure_tolerance,
        servers: servers.map(|(id, s)| (id, s.into())).collect(),
        leader: reply.leader,
        voters: reply.voters.unwrap_or_default(),
    };
    Ok(json(state, charge))
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-001
    #[test]
    fn a_servers_health_has_words_and_whole_seconds() {
        // http-api.md §7.4, gossip.md §13.1
        for (serf_status, word) in ["none", "alive", "leaving", "left", "failed"]
            .into_iter()
            .enumerate()
        {
            let server = HealthServer::from(AutopilotServerHealth {
                serf_status: i64::try_from(serf_status).unwrap(),
                last_contact: 73_649_875,
                stable_since: GoTime::from_unix(1_798_000_000, 235_885_903),
                ..AutopilotServerHealth::default()
            });
            let shown = serde_json::to_value(server).unwrap();
            assert_eq!(shown["SerfStatus"], word);
            assert_eq!(shown["LastContact"], "73.649875ms");
            assert_eq!(shown["StableSince"], "2026-12-23T04:26:40Z");
        }
    }

    // req: API-001
    #[test]
    fn the_state_keeps_the_fraction() {
        let server = AutopilotStateServer {
            state: "non-voter".into(),
            health: unsu_structs::AutopilotStateServerHealth {
                stable_since: GoTime::from_unix(1_798_000_000, 235_885_903),
                ..Default::default()
            },
            ..AutopilotStateServer::default()
        };
        let shown = serde_json::to_value(StateServer::from(server)).unwrap();
        assert_eq!(shown["StableSince"], "2026-12-23T04:26:40.235885903Z");
        assert_eq!(shown["Status"], "non-voter");
    }
}
