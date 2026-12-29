//! `/v1/agent` (`http-api.md` §4.2 and §7.6).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use unsu_structs::AgentMember;

use crate::client::{Body, dc, or_empty, segment};
use crate::{Client, Error, Query};

/// What the commands need of `/v1/agent/self`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct AgentSelf {
    /// The agent itself.
    #[serde(deserialize_with = "or_empty")]
    pub config: AgentConfig,
    /// Its figures, by section and name.
    #[serde(deserialize_with = "or_empty")]
    pub stats: BTreeMap<String, BTreeMap<String, String>>,
}

/// `Config` of [`AgentSelf`].
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct AgentConfig {
    /// Its datacenter.
    pub datacenter: String,
    /// The version of the agent.
    pub version: String,
}

impl Client {
    /// The agent that answers.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn agent_self(&self) -> Result<AgentSelf, Error> {
        let query = Query::default();
        let answer = self.get("/v1/agent/self", Vec::new(), &query);
        answer.await?.json().await
    }

    /// The members that the agent knows, of the datacenter or, with `wan`, of all.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn agent_members(
        &self,
        wan: bool,
        segment: Option<&str>,
        filter: Option<&str>,
    ) -> Result<Vec<AgentMember>, Error> {
        // Without a value `?wan` has no effect (`http-api.md` §9.26).
        let mut own: Vec<_> = wan.then(|| ("wan", "1".to_owned())).into_iter().collect();
        own.extend(segment.map(|v| ("segment", v.to_owned())));
        own.extend(filter.map(|v| ("filter", v.to_owned())));
        let query = Query::default();
        let answer = self.get("/v1/agent/members", own, &query);
        // A client agent answers `null` for the WAN (`http-api.md` §4.2).
        let all: Option<_> = answer.await?.json().await?;
        Ok(all.unwrap_or_default())
    }

    /// Registers a service definition with the agent.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn service_register(
        &self,
        service: &impl Serialize,
        datacenter: Option<&str>,
    ) -> Result<(), Error> {
        let path = "/v1/agent/service/register";
        self.put(path, dc(datacenter), Body::json(service)?).await?;
        Ok(())
    }

    /// Takes the service with this ID from the agent.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn service_deregister(
        &self,
        id: &str,
        datacenter: Option<&str>,
    ) -> Result<(), Error> {
        let path = format!("/v1/agent/service/deregister/{}", segment(id)?);
        self.put(&path, dc(datacenter), Body::None).await?;
        Ok(())
    }
}
