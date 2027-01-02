//! `/v1/event` (`events.md` §2).

use serde::Deserialize;

use crate::client::{Body, dc, segment};
use crate::{Client, Error};

/// Which agents an event is for: patterns, each empty for all.
#[derive(Clone, Debug, Default)]
pub struct EventFilters {
    /// For the names of the nodes.
    pub node: String,
    /// For the IDs of their services.
    pub service: String,
    /// For the tags of these services; not without `service`.
    pub tag: String,
    /// The datacenter; that of the agent if there is none.
    pub dc: Option<String>,
}

impl Client {
    /// Sends an event to the agents of the datacenter; gives its ID. Nobody says who got it.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn event_fire(
        &self,
        name: &str,
        payload: Vec<u8>,
        to: EventFilters,
    ) -> Result<String, Error> {
        #[derive(Deserialize)]
        struct Fired {
            #[serde(rename = "ID")]
            id: String,
        }
        let path = format!("/v1/event/fire/{}", segment(name)?);
        let filters = [("node", to.node), ("service", to.service), ("tag", to.tag)];
        let mut query = dc(to.dc.as_deref());
        query.extend(filters.into_iter().filter(|(_, v)| !v.is_empty()));
        let answer = self.put(&path, query, Body::Bytes(payload)).await?;
        Ok(answer.json::<Fired>().await?.id)
    }
}
