//! `/v1/operator` (`http-api.md` §7.3 and §7.4).

use std::collections::BTreeMap;

use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use unsu_structs::{RaftConfigurationResponse, TransferLeaderResponse};

use crate::client::{ANSWER, Body, dc, or_empty};
use crate::{Client, Error, Query};

/// The configuration of autopilot. The type in `unsu-structs` is that of the RPC, where a duration is
/// a number. An answer without one of the fields that a write sets is an error: the write would set it
/// to 0.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct AutopilotConfig {
    /// Dead servers are removed when a new one comes.
    pub cleanup_dead_servers: bool,
    /// In nanoseconds; text such as `200ms` in the JSON.
    #[serde(with = "duration")]
    pub last_contact_threshold: i64,
    /// How far a healthy server may trail.
    pub max_trailing_logs: u64,
    /// Fewer servers than this are never left.
    pub min_quorum: u64,
    /// In nanoseconds, as `last_contact_threshold`.
    #[serde(with = "duration")]
    pub server_stabilization_time: i64,
    /// Enterprise.
    #[serde(default)]
    pub redundancy_zone_tag: String,
    /// Enterprise.
    #[serde(default)]
    pub disable_upgrade_migration: bool,
    /// Enterprise.
    #[serde(default)]
    pub upgrade_version_tag: String,
    /// When it was written first.
    #[serde(default)]
    pub create_index: u64,
    /// When it was written last: the `cas` of the next write.
    pub modify_index: u64,
    /// What a newer server has beside these. A write that left it out would reset it.
    #[serde(flatten)]
    pub rest: Map<String, Value>,
}

/// A duration as Go writes it.
mod duration {
    use kiyome_gotypes::duration::{format_go_signed, parse_go_signed};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    #[expect(clippy::trivially_copy_pass_by_ref, reason = "serde calls it so")]
    pub fn serialize<S: Serializer>(nanos: &i64, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format_go_signed(*nanos))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        parse_go_signed(&String::deserialize(d)?).map_err(D::Error::custom)
    }
}

/// The state of autopilot, its fields in the order of the server's JSON.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct AutopilotState {
    /// Whether all servers are healthy.
    pub healthy: bool,
    /// How many servers may fail.
    pub failure_tolerance: i64,
    /// The same with the servers that could be made voters.
    pub optimistic_failure_tolerance: i64,
    /// By ID.
    #[serde(deserialize_with = "or_empty")]
    pub servers: BTreeMap<String, AutopilotServer>,
    /// The ID of the leader.
    pub leader: String,
    /// The IDs of the voters.
    pub voters: Option<Vec<String>>,
}

/// A server in [`AutopilotState`].
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
#[expect(missing_docs, reason = "the names of the JSON say it all")]
pub struct AutopilotServer {
    #[serde(rename = "ID")]
    pub id: String,
    pub name: String,
    pub address: String,
    pub node_status: String,
    pub version: String,
    /// Such as `0s`.
    pub last_contact: String,
    pub last_term: u64,
    pub last_index: u64,
    pub healthy: bool,
    /// RFC 3339.
    pub stable_since: String,
    pub read_replica: bool,
    pub status: String,
    pub meta: Option<BTreeMap<String, String>>,
    pub node_type: String,
}

/// How a server is named that is to leave the Raft configuration.
#[derive(Clone, Copy, Debug)]
pub enum RaftPeer<'a> {
    /// By its ID.
    Id(&'a str),
    /// By IP and port.
    Address(&'a str),
}

const CONFIGURATION: &str = "/v1/operator/autopilot/configuration";

impl Client {
    /// The configuration of autopilot.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn autopilot_configuration(&self, query: &Query) -> Result<AutopilotConfig, Error> {
        let answer = self.get(CONFIGURATION, Vec::new(), query);
        answer.await?.json().await
    }

    /// Writes all of `config`. `false`: somebody else wrote since `cas`.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn autopilot_set_configuration(
        &self,
        config: &AutopilotConfig,
        cas: Option<u64>,
        datacenter: Option<&str>,
    ) -> Result<bool, Error> {
        let mut query = dc(datacenter);
        query.extend(cas.map(|v| ("cas", v.to_string())));
        let answer = self.put(CONFIGURATION, query, Body::json(config)?);
        answer.await?.json().await
    }

    /// The state of autopilot.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn autopilot_state(&self, query: &Query) -> Result<AutopilotState, Error> {
        let answer = self.get("/v1/operator/autopilot/state", Vec::new(), query);
        answer.await?.json().await
    }

    /// The servers in the Raft configuration.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn raft_configuration(
        &self,
        query: &Query,
    ) -> Result<RaftConfigurationResponse, Error> {
        let answer = self.get("/v1/operator/raft/configuration", Vec::new(), query);
        answer.await?.json().await
    }

    /// Removes a server from the Raft configuration.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn raft_remove_peer(
        &self,
        peer: RaftPeer<'_>,
        datacenter: Option<&str>,
    ) -> Result<(), Error> {
        let mut query = dc(datacenter);
        query.push(match peer {
            RaftPeer::Id(id) => ("id", id.to_owned()),
            RaftPeer::Address(address) => ("address", address.to_owned()),
        });
        let path = "/v1/operator/raft/peer";
        let answer = self.call(Method::DELETE, path, query, Body::None, Some(ANSWER));
        answer.await?.empty().await
    }

    /// Makes another server the leader: the one with this ID, or any. Gives the server's `Success`.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn raft_transfer_leader(
        &self,
        id: Option<&str>,
        datacenter: Option<&str>,
    ) -> Result<bool, Error> {
        let mut query = dc(datacenter);
        query.extend(id.map(|id| ("id", id.to_owned())));
        let path = "/v1/operator/raft/transfer-leader";
        let answer = self.call(Method::POST, path, query, Body::None, Some(ANSWER));
        let done: TransferLeaderResponse = answer.await?.json().await?;
        Ok(done.success)
    }
}
