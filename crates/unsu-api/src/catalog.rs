//! `/v1/catalog` and `/v1/coordinate` (`http-api.md` §4.3 and §7.1).

use unsu_structs::{Coordinate, DatacenterMap, Node, NodeServices, ServiceNode, Services};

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

    /// The coordinates of the nodes in the LAN pool.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn coordinate_nodes(&self, query: &Query) -> Result<Vec<Coordinate>, Error> {
        let path = "/v1/coordinate/nodes";
        let all: Option<_> = self.get(path, Vec::new(), query).await?.json().await?;
        Ok(all.unwrap_or_default())
    }

    /// The coordinates of the servers in the WAN pool, by datacenter.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn coordinate_datacenters(&self) -> Result<Vec<DatacenterMap>, Error> {
        let path = "/v1/coordinate/datacenters";
        let query = Query::default();
        let answer = self.get(path, Vec::new(), &query);
        let all: Option<_> = answer.await?.json().await?;
        Ok(all.unwrap_or_default())
    }
}
