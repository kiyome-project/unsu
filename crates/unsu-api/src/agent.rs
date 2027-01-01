//! `/v1/agent` (`http-api.md` §4.2 and §7.6).

use std::collections::BTreeMap;

use reqwest::Method;
use serde::{Deserialize, Serialize};
use unsu_structs::{AgentMember, HealthCheck};

use crate::client::{Answer, Body, Pairs, dc, or_empty, segment};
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
    /// Its name.
    pub node_name: String,
    /// The version of the agent.
    pub version: String,
}

/// Whether [`Client::service_deregister`] would send a request for `id`.
///
/// # Errors
/// [`Error::Settings`] if not.
pub fn check_service_id(id: &str) -> Result<(), Error> {
    segment(id).map(drop)
}

/// `?partition=`, which an agent without Enterprise refuses by itself.
fn partition(name: Option<&str>) -> Pairs {
    let name = name.filter(|name| !name.is_empty());
    let pair = name.map(|name| ("partition", name.to_owned()));
    pair.into_iter().collect()
}

/// What `debug` keeps as the agent sends it.
#[derive(Clone, Copy, Debug)]
pub enum AgentPage {
    /// Its machine.
    Host,
    /// The members of all datacenters.
    Members,
    /// Its metrics, an object each time an interval ends, without end.
    Metrics,
    /// The agent itself.
    Own,
}

/// An answer of an agent as it comes, see [`Client::agent_monitor`] and [`Client::agent_page`].
pub struct Monitor<'a>(Answer<'a>);

impl Monitor<'_> {
    /// The next piece, which may end within a line; `None` after the last.
    ///
    /// # Errors
    /// [`Error::Lost`] if the connection breaks.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.0.chunk().await?.map(Into::into))
    }
}

impl Client {
    /// The address of the leader; empty if there is none.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn leader(&self) -> Result<String, Error> {
        let query = Query::default();
        let answer = self.get("/v1/status/leader", Vec::new(), &query);
        answer.await?.json().await
    }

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
        let answer = self.put(path, dc(datacenter), Body::json(service)?);
        answer.await?.empty().await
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
        let answer = self.put(&path, dc(datacenter), Body::None);
        answer.await?.empty().await
    }

    /// The checks that are registered with the agent, by ID.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn agent_checks(&self) -> Result<BTreeMap<String, HealthCheck>, Error> {
        let query = Query::default();
        let answer = self.get("/v1/agent/checks", Vec::new(), &query);
        let all: Option<_> = answer.await?.json().await?;
        Ok(all.unwrap_or_default())
    }

    /// Begins the maintenance of the agent's node, or of its `service` by ID, for `reason`; ends it
    /// without one.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn agent_maintenance(
        &self,
        service: Option<&str>,
        reason: Option<&str>,
    ) -> Result<(), Error> {
        let path = match service {
            Some(id) => format!("/v1/agent/service/maintenance/{}", segment(id)?),
            None => "/v1/agent/maintenance".to_owned(),
        };
        let mut query = vec![("enable", reason.is_some().to_string())];
        query.extend(reason.map(|why| ("reason", why.to_owned())));
        self.put(&path, query, Body::None).await?.empty().await
    }

    /// Lets the agent join the cluster of the one at `address`, with `wan` in the WAN pool.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn agent_join(
        &self,
        address: &str,
        wan: bool,
        of: Option<&str>,
    ) -> Result<(), Error> {
        let path = format!("/v1/agent/join/{}", segment(address)?);
        let mut query = partition(of);
        query.extend(wan.then(|| ("wan", "1".to_owned())));
        self.put(&path, query, Body::None).await?.empty().await
    }

    /// Lets the agent leave its cluster and end.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn agent_leave(&self) -> Result<(), Error> {
        let answer = self.put("/v1/agent/leave", Vec::new(), Body::None);
        answer.await?.empty().await
    }

    /// Has the agent read its config files again.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn agent_reload(&self) -> Result<(), Error> {
        let answer = self.put("/v1/agent/reload", Vec::new(), Body::None);
        answer.await?.empty().await
    }

    /// Takes the failed member `node` for one that left, with `wan` in the WAN pool only; with `prune` it
    /// goes from the list of the members too.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn agent_force_leave(
        &self,
        node: &str,
        wan: bool,
        prune: bool,
        of: Option<&str>,
    ) -> Result<(), Error> {
        let path = format!("/v1/agent/force-leave/{}", segment(node)?);
        let mut query = partition(of);
        for (name, given) in [("prune", prune), ("wan", wan)] {
            query.extend(given.then(|| (name, "1".to_owned())));
        }
        self.put(&path, query, Body::None).await?.empty().await
    }

    /// The JSON of `page`, unread.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn agent_page(&self, page: AgentPage) -> Result<Monitor<'_>, Error> {
        let (path, own) = match page {
            AgentPage::Host => ("/v1/agent/host", Vec::new()),
            // agent-operations.md §6
            AgentPage::Members => ("/v1/agent/members", vec![("wan", "1".to_owned())]),
            AgentPage::Metrics => ("/v1/agent/metrics/stream", Vec::new()),
            AgentPage::Own => ("/v1/agent/self", Vec::new()),
        };
        self.get(path, own, &Query::default()).await.map(Monitor)
    }

    /// What the agent logs from now on at `level`, as text or `json`.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn agent_monitor(&self, level: &str, json: bool) -> Result<Monitor<'_>, Error> {
        // agent-operations.md §4: any value of `logjson` means yes to Consul.
        let mut query = vec![("loglevel", level.to_owned())];
        query.extend(json.then(|| ("logjson", "true".to_owned())));
        let path = "/v1/agent/monitor";
        let limit = Some(Query::default().limit());
        let answer = self.call(Method::GET, path, query, Body::None, limit);
        answer.await.map(Monitor)
    }
}
