//! `/v1/operator` (`http-api.md` §7.3 and §7.4).

use std::collections::BTreeMap;

use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use unsu_structs::{RaftConfigurationResponse, TransferLeaderResponse};

use crate::client::{ANSWER, Body, Pairs, dc, or_empty, segment};
use crate::{Client, Error, Query, Secret};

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

/// A feature gate, its fields in the order of the server's JSON.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
#[expect(
    missing_docs,
    clippy::struct_excessive_bools,
    reason = "the names of the JSON say it all"
)]
pub struct FeatureGate {
    pub name: String,
    pub stage: String,
    pub min_version: String,
    pub default_enabled: bool,
    pub before_minimum_version: String,
    pub description: String,
    pub owner: String,
    /// What an operator has set.
    pub desired_enabled: bool,
    /// What counts.
    pub effective_enabled: bool,
    pub eligible: bool,
    pub source: String,
    pub reason: String,
    /// The `cas` of the next write; the same for all gates.
    pub policy_index: u64,
    pub status_index: u64,
}

const KEYRING: &str = "/v1/operator/keyring";

fn relay_factor(relay: u8) -> Pairs {
    let relay = (relay > 0).then(|| ("relay-factor", relay.to_string()));
    relay.into_iter().collect()
}

/// A change of the gossip keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyChange {
    /// Adds a key.
    Install,
    /// Encrypts with a key that is installed.
    Use,
    /// Takes away a key that nobody encrypts with.
    Remove,
}

/// The gossip keys of a pool, in base64. Not `Debug` (SEC-004).
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct KeyRing {
    /// The WAN pool, else the LAN pool of `datacenter`.
    #[serde(rename = "WAN")]
    pub wan: bool,
    /// The datacenter.
    pub datacenter: String,
    /// How many nodes have each key.
    #[serde(deserialize_with = "or_empty")]
    pub keys: BTreeMap<String, u64>,
    /// How many nodes encrypt with each key.
    #[serde(deserialize_with = "or_empty")]
    pub primary_keys: BTreeMap<String, u64>,
    /// How many nodes were asked.
    pub num_nodes: u64,
    /// What went wrong.
    #[serde(default)]
    pub errors: Vec<String>,
    /// The nodes that did not answer.
    #[serde(default)]
    pub silent: Vec<String>,
}

/// What a write to a feature gate did.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct FeatureGateSet {
    /// `false`: somebody else wrote since `cas`.
    pub applied: bool,
    /// The gate as it stands now.
    pub feature: FeatureGate,
}

/// What is registered in one datacenter, counted.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
#[expect(missing_docs, reason = "the names of the JSON say it all")]
pub struct ServiceUsage {
    pub services: i64,
    pub service_instances: i64,
    /// By kind.
    #[serde(deserialize_with = "or_empty")]
    pub connect_service_instances: BTreeMap<String, i64>,
    pub billable_service_instances: i64,
    pub nodes: i64,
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

    /// What is registered in the datacenter of the agent, or with `global` in each, by its name.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn operator_usage(
        &self,
        global: bool,
        query: &Query,
    ) -> Result<BTreeMap<String, ServiceUsage>, Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Usage {
            #[serde(deserialize_with = "or_empty")]
            usage: BTreeMap<String, ServiceUsage>,
        }
        let global = global.then(|| ("global", String::new()));
        let answer = self.get("/v1/operator/usage", global.into_iter().collect(), query);
        let usage: Usage = answer.await?.json().await?;
        Ok(usage.usage)
    }

    /// The feature gates.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn feature_gates(&self, query: &Query) -> Result<Vec<FeatureGate>, Error> {
        let answer = self.get("/v1/operator/features", Vec::new(), query);
        answer.await?.json().await
    }

    /// The feature gate `name`.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn feature_gate(&self, name: &str, query: &Query) -> Result<FeatureGate, Error> {
        let path = format!("/v1/operator/feature/{}", segment(name)?);
        let answer = self.get(&path, Vec::new(), query);
        answer.await?.json().await
    }

    /// Sets the feature gate `name`, if its policy index is still `cas`; 0 is for any.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn feature_gate_set(
        &self,
        name: &str,
        enabled: bool,
        cas: u64,
        datacenter: Option<&str>,
    ) -> Result<FeatureGateSet, Error> {
        let path = format!("/v1/operator/feature/{}", segment(name)?);
        let mut query = dc(datacenter);
        query.extend((cas > 0).then(|| ("cas", cas.to_string())));
        let body = Body::json(&serde_json::json!({ "Enabled": enabled }))?;
        self.put(&path, query, body).await?.json().await
    }

    /// The gossip keys of the WAN pool and of each datacenter, or with `local_only` of the LAN pool of the agent
    /// alone; `relay` members pass on each answer as well. An agent of unsu gives those it knows also if something
    /// went wrong, and then says so in [`KeyRing::errors`]; of another one it is an error.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn keyring(&self, local_only: bool, relay: u8) -> Result<Vec<KeyRing>, Error> {
        let mut query = relay_factor(relay);
        query.extend(local_only.then(|| ("local-only", "true".to_owned())));
        query.push(("partial", String::new()));
        let answer = self.call(Method::GET, KEYRING, query, Body::None, Some(ANSWER));
        answer.await?.json().await
    }

    /// Changes the gossip keys of all nodes.
    ///
    /// # Errors
    /// Any of [`Error`]: also if some nodes have made the change.
    pub async fn keyring_change(
        &self,
        change: KeyChange,
        key: &Secret,
        relay: u8,
    ) -> Result<(), Error> {
        let method = match change {
            KeyChange::Install => Method::POST,
            KeyChange::Use => Method::PUT,
            KeyChange::Remove => Method::DELETE,
        };
        let body = Body::json(&serde_json::json!({ "Key": key.expose() }))?;
        let answer = self.call(method, KEYRING, relay_factor(relay), body, Some(ANSWER));
        answer.await?.empty().await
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
