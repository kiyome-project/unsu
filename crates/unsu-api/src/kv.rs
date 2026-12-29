//! `/v1/kv` (`http-api.md` §4.5; the requests: cli.md §6.4 and §6.5.3).

use reqwest::Method;
use serde::de::DeserializeOwned;
use unsu_structs::DirEntry;

use crate::client::{ANSWER, Body, Pairs, dc, key_path};
use crate::{Client, Error, Query};

/// How to write a key.
#[derive(Clone, Debug, Default)]
pub struct KvPut {
    /// A number that is stored beside the value.
    pub flags: u64,
    /// Only if the key still has this `ModifyIndex`; 0: only if there is none.
    pub cas: Option<u64>,
    /// Take the lock of the key for this session.
    pub acquire: Option<String>,
    /// Give it back.
    pub release: Option<String>,
    /// The datacenter; that of the agent if there is none.
    pub dc: Option<String>,
}

/// How to delete a key.
#[derive(Clone, Debug, Default)]
pub struct KvDelete {
    /// Everything that begins with the key; with an empty one everything.
    pub recurse: bool,
    /// Only if the key still has this `ModifyIndex`.
    pub cas: Option<u64>,
    /// The datacenter; that of the agent if there is none.
    pub dc: Option<String>,
}

/// `get`, `delete` and `export` cut one slash in front (ruling M7-Q18).
fn cut(key: &str) -> &str {
    key.strip_prefix('/').unwrap_or(key)
}

/// Whether [`Client::kv_put`] would send a write of `key`.
///
/// # Errors
/// [`Error::Settings`] if not.
pub fn check_key(key: &str) -> Result<(), Error> {
    key_path(key).map(drop)
}

impl Client {
    async fn kv_read<T: DeserializeOwned>(
        &self,
        key: &str,
        own: Pairs,
        query: &Query,
    ) -> Result<Option<(u64, Vec<T>)>, Error> {
        let answer = match self.get(&key_path(cut(key))?, own, query).await {
            // `http-api.md` §3.1. Without an index it is not the KV that answers.
            Err(Error::Status {
                code: 404,
                index: Some(_),
                ..
            }) => return Ok(None),
            answer => answer?,
        };
        let index = match answer.index() {
            Some(index) => index,
            None if query.wait.is_none() => 0,
            // Whoever waits goes on from the index: without one he would ask without a pause.
            None => {
                let what = answer.what();
                return Err(Error::Decode(format!("{what}: no X-Consul-Index")));
            }
        };
        let found: Option<Vec<T>> = answer.json().await?;
        Ok(Some((index, found.unwrap_or_default())))
    }

    /// The entry of `key` and the index; `None` if there is none.
    ///
    /// # Errors
    /// Any of [`Error`]; [`Error::Settings`] for a key that the server would take for another one.
    pub async fn kv_get(&self, key: &str, query: &Query) -> Result<Option<(u64, DirEntry)>, Error> {
        let found = self.kv_read(key, Vec::new(), query).await?;
        Ok(found.and_then(|(index, all)| Some((index, all.into_iter().next()?))))
    }

    /// The entries whose key begins with `prefix`, and the index; `None` if there are none.
    ///
    /// # Errors
    /// As [`Client::kv_get`].
    pub async fn kv_list(
        &self,
        prefix: &str,
        query: &Query,
    ) -> Result<Option<(u64, Vec<DirEntry>)>, Error> {
        let own = vec![("recurse", String::new())];
        self.kv_read(prefix, own, query).await
    }

    /// The keys that begin with `prefix`, each cut behind the first `separator` after it, and the
    /// index; `None` if there are none. An empty separator cuts nothing.
    ///
    /// # Errors
    /// As [`Client::kv_get`].
    pub async fn kv_keys(
        &self,
        prefix: &str,
        separator: &str,
        query: &Query,
    ) -> Result<Option<(u64, Vec<String>)>, Error> {
        let mut own = vec![("keys", String::new())];
        // `fixtures/cli/more/f9-get.txt`
        own.extend((!separator.is_empty()).then(|| ("separator", separator.to_owned())));
        self.kv_read(prefix, own, query).await
    }

    /// Writes `value`. `false`: the server refused because of `cas`, `acquire` or `release`.
    ///
    /// # Errors
    /// As [`Client::kv_get`]; look at [`Error::may_have_been_done`].
    pub async fn kv_put(&self, key: &str, value: Vec<u8>, how: KvPut) -> Result<bool, Error> {
        let mut query = dc(how.dc.as_deref());
        query.extend((how.flags != 0).then(|| ("flags", how.flags.to_string())));
        query.extend(how.cas.map(|v| ("cas", v.to_string())));
        query.extend(how.acquire.map(|v| ("acquire", v)));
        query.extend(how.release.map(|v| ("release", v)));
        let answer = self.put(&key_path(key)?, query, Body::Bytes(value)).await?;
        // Consul's client takes any answer but `false` for a success (cli.md §4.1).
        answer.json().await
    }

    /// Deletes `key`, or all that begins with it. `false`: the server refused because of `cas`.
    /// A key that is not there is a success.
    ///
    /// # Errors
    /// As [`Client::kv_put`].
    pub async fn kv_delete(&self, key: &str, how: KvDelete) -> Result<bool, Error> {
        let mut query = dc(how.dc.as_deref());
        query.extend(how.recurse.then(|| ("recurse", String::new())));
        query.extend(how.cas.map(|v| ("cas", v.to_string())));
        let path = key_path(cut(key))?;
        let limit = Some(ANSWER);
        let answer = self
            .call(Method::DELETE, &path, query, Body::None, limit)
            .await?;
        answer.json().await
    }
}
