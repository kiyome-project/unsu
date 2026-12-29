//! `/v1/session` (`http-api.md` §4.6; the requests: cli.md §6.5).

use serde::{Deserialize, Serialize};
use unsu_structs::Session;

use crate::client::{Body, dc, segment};
use crate::{Client, Error, Query};

/// A session to create. What it does not name is the server's default.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct NewSession {
    /// `release` or `delete`: what becomes of the keys that it holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub behavior: Option<String>,
    /// A name for people. Everybody who may list sessions reads it.
    pub name: String,
    /// Such as `15s`: it ends if it is not renewed.
    #[serde(rename = "TTL")]
    pub ttl: String,
}

#[derive(Deserialize)]
struct Created {
    #[serde(rename = "ID")]
    id: String,
}

impl Client {
    /// Creates a session on the node of the agent and gives its ID.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn session_create(
        &self,
        session: &NewSession,
        datacenter: Option<&str>,
    ) -> Result<String, Error> {
        let body = Body::json(session)?;
        let answer = self.put("/v1/session/create", dc(datacenter), body);
        let created: Created = answer.await?.json().await?;
        Ok(created.id)
    }

    /// Starts the TTL of a session anew; `None` if the session is gone.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn session_renew(
        &self,
        id: &str,
        datacenter: Option<&str>,
    ) -> Result<Option<Session>, Error> {
        let path = format!("/v1/session/renew/{}", segment(id)?);
        let answer = match self.put(&path, dc(datacenter), Body::None).await {
            // `http-api.md` §3.7: `Session id '…' not found`. A proxy without a route says 404 too.
            Err(Error::Status { code: 404, body }) if body.contains(id) => return Ok(None),
            answer => answer?,
        };
        let all: Vec<Session> = answer.json().await?;
        Ok(all.into_iter().next())
    }

    /// Ends a session. One that is not there is a success.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn session_destroy(&self, id: &str, datacenter: Option<&str>) -> Result<(), Error> {
        let path = format!("/v1/session/destroy/{}", segment(id)?);
        self.put(&path, dc(datacenter), Body::None).await?;
        Ok(())
    }

    /// A session; `None` if there is no such session.
    ///
    /// # Errors
    /// Any of [`Error`].
    pub async fn session_info(&self, id: &str, query: &Query) -> Result<Option<Session>, Error> {
        let path = format!("/v1/session/info/{}", segment(id)?);
        let all: Option<Vec<Session>> = self.get(&path, Vec::new(), query).await?.json().await?;
        Ok(all.unwrap_or_default().into_iter().next())
    }
}
