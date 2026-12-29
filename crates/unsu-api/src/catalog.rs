//! `/v1/catalog` (`http-api.md` §4.3).

use unsu_structs::{Node, NodeServices, ServiceNode, Services};

use crate::client::segment;
use crate::{Client, Error, Query};

impl Client {
    /// The names of all datacenters.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn catalog_datacenters(&self, query: &Query) -> Result<Vec<String>, Error> {
        let path = "/v1/catalog/datacenters";
        let all: Option<_> = self.get(path, Vec::new(), query).await?.json().await?;
        Ok(all.unwrap_or_default())
    }

    /// All nodes, or those that `query` lets through.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn catalog_nodes(&self, query: &Query) -> Result<Vec<Node>, Error> {
        let path = "/v1/catalog/nodes";
        let all: Option<_> = self.get(path, Vec::new(), query).await?.json().await?;
        Ok(all.unwrap_or_default())
    }

    /// The instances of a service, each with its node.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn catalog_service(
        &self,
        service: &str,
        query: &Query,
    ) -> Result<Vec<ServiceNode>, Error> {
        let path = format!("/v1/catalog/service/{}", segment(service)?);
        let all: Option<_> = self.get(&path, Vec::new(), query).await?.json().await?;
        Ok(all.unwrap_or_default())
    }

    /// The names of all services with their tags.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn catalog_services(&self, query: &Query) -> Result<Services, Error> {
        let path = "/v1/catalog/services";
        self.get(path, Vec::new(), query).await?.json().await
    }

    /// A node with its services; `None` if there is no such node.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn catalog_node(
        &self,
        node: &str,
        query: &Query,
    ) -> Result<Option<NodeServices>, Error> {
        let path = format!("/v1/catalog/node/{}", segment(node)?);
        self.get(&path, Vec::new(), query).await?.json().await
    }
}
