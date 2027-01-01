//! One request, one answer.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use hyper::body::Bytes;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{
    AUTHORIZATION, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderMap, HeaderValue,
};
use reqwest::{Method, Proxy, Url};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use tokio::time::timeout;

use crate::error::{BODY, chain, escape, printable, why};
use crate::proxy::proxy;
use crate::settings::Address;
use crate::{Error, Secret, Settings};

/// Until a connection stands, with the handshake of TLS (this and the next two: ruling M7-Q14).
const CONNECT: Duration = Duration::from_secs(10);
/// Until the header of an ordinary answer is here, and then until its next bytes are.
pub(crate) const ANSWER: Duration = Duration::from_secs(60);
/// What a blocking read may take beyond its wait.
pub(crate) const BEYOND_WAIT: Duration = Duration::from_secs(30);

pub(crate) const SNAPSHOT: &str = "/v1/snapshot";

/// Ruling M7-Q18: every other byte becomes `%XX`.
pub(crate) const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'~')
    .remove(b'.');
pub(crate) const KEY: &AsciiSet = &SEGMENT.remove(b'/');

/// What a read asks for. A route ignores what it does not know.
#[derive(Clone, Debug, Default)]
pub struct Query {
    /// The datacenter to ask; that of the agent if there is none.
    pub dc: Option<String>,
    /// Any server may answer, not only the leader.
    pub stale: bool,
    /// The leader makes sure that it still leads.
    pub consistent: bool,
    /// Sort by the distance from this node.
    pub near: Option<String>,
    /// Only nodes with these metadata.
    pub node_meta: Vec<(String, String)>,
    /// An expression that the agent evaluates.
    pub filter: Option<String>,
    /// Answer when the index is beyond this one, or after this time. Index 0 only bounds the time.
    pub wait: Option<(u64, Duration)>,
}

pub(crate) type Pairs = Vec<(&'static str, String)>;

impl Query {
    pub(crate) fn pairs(&self) -> Pairs {
        let mut all = dc(self.dc.as_deref());
        // `?stale=` and `?consistent=`: cli.md §3.3 and §6.5.3
        all.extend(self.stale.then(|| ("stale", String::new())));
        all.extend(self.consistent.then(|| ("consistent", String::new())));
        all.extend(self.near.clone().map(|v| ("near", v)));
        let meta = self.node_meta.iter();
        all.extend(meta.map(|(k, v)| ("node-meta", format!("{k}:{v}"))));
        all.extend(self.filter.clone().map(|v| ("filter", v)));
        if let Some((index, wait)) = self.wait {
            // cli.md §6.5.3
            all.extend((index > 0).then(|| ("index", index.to_string())));
            // 0 is the server's default, some minutes (`http-api.md` §3.4.1).
            all.push(("wait", format!("{}ms", wait.as_millis().max(1))));
        }
        all
    }

    pub(crate) fn limit(&self) -> Duration {
        // The server adds up to a sixteenth of the wait (`http-api.md` §3.4.1).
        let wait = |wait: Duration| wait.saturating_add(wait / 16 + BEYOND_WAIT);
        self.wait.map_or(ANSWER, |(_, time)| wait(time))
    }
}

/// Reads `null` as empty: Go writes an empty list or map so.
pub(crate) fn or_empty<'de, D, T>(from: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Option::deserialize(from).map(Option::unwrap_or_default)
}

/// `?dc=`, if one is given.
pub(crate) fn dc(dc: Option<&str>) -> Pairs {
    let dc = dc.filter(|dc| !dc.is_empty());
    dc.map(|dc| ("dc", dc.to_owned())).into_iter().collect()
}

/// `id` as one segment of a path.
pub(crate) fn segment(id: &str) -> Result<String, Error> {
    // A URL cannot hold the last two: they mean another path, `%2E` too.
    if matches!(id, "" | "." | "..") {
        return Err(Error::Settings(format!("{id:?} cannot be used as a name")));
    }
    Ok(utf8_percent_encode(id, SEGMENT).to_string())
}

/// The path of a KV key or prefix (cli.md §6.4). One that the server would clean into another key is
/// refused (ruling M7-Q18).
pub(crate) fn key_path(key: &str) -> Result<String, Error> {
    if key.starts_with('/') {
        // cli.md §6.4
        return Err(Error::Settings(format!(
            "Invalid key. Key must not begin with a '/': {}",
            escape(key)
        )));
    }
    // One slash at the end is part of the key.
    let parts = key.strip_suffix('/').unwrap_or(key).split('/');
    if !key.is_empty() && parts.into_iter().any(|p| matches!(p, "" | "." | "..")) {
        return Err(Error::Settings(format!(
            "Invalid key. The server would take another key for one with `//`, `.` or `..`: {}",
            escape(key)
        )));
    }
    Ok(format!("/v1/kv/{}", utf8_percent_encode(key, KEY)))
}

/// What a request carries.
pub(crate) enum Body {
    None,
    Json(Vec<u8>),
    Bytes(Vec<u8>),
    /// Of this length.
    Stream(reqwest::Body, u64),
}

impl Body {
    pub(crate) fn json(value: &impl Serialize) -> Result<Self, Error> {
        serde_json::to_vec(value)
            .map(Self::Json)
            .map_err(|e| Error::Settings(format!("the body cannot be written: {e}")))
    }
}

/// An HTTP client for one agent. It sends each request once and follows no redirect.
pub struct Client {
    http: reqwest::Client,
    /// The address, as errors show it.
    base: Url,
    /// The address with the host that the certificate must name.
    named: Option<Url>,
    /// What stands before the reason of a connection that failed (cli.md §4.1), and its host.
    peer: String,
    host: String,
    auth: Option<HeaderValue>,
    /// What no text may show, although a server or a proxy sends it back.
    secrets: Vec<Secret>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let base = self.base.as_str();
        f.debug_struct("Client")
            .field("address", &base)
            .finish_non_exhaustive()
    }
}

/// Finds the address of the agent, whatever name the certificate must have.
struct Agent(String, u16);

impl Resolve for Agent {
    fn resolve(&self, _: Name) -> Resolving {
        let at = (self.0.clone(), self.1);
        Box::pin(async move {
            let found: Vec<_> = tokio::net::lookup_host(at).await?.collect();
            Ok(Box::new(found.into_iter()) as Addrs)
        })
    }
}

fn host_port(url: &Url) -> String {
    let port = url.port_or_known_default().unwrap_or_default();
    format!("{}:{port}", url.host_str().unwrap_or_default())
}

/// The address with this path and these parameters. `path` may have a query of its own, encoded.
fn at(base: &Url, path: &str, query: &Pairs) -> Url {
    let mut url = base.clone();
    let (path, own) = path
        .split_once('?')
        .map_or((path, None), |(p, q)| (p, Some(q)));
    url.set_query(own);
    // A slash at the end of the address counts for nothing; Consul would ask for another path then
    // (cli.md §3.3), which no agent has.
    url.set_path(&format!("{}{path}", base.path().trim_end_matches('/')));
    if !query.is_empty() {
        url.query_pairs_mut().extend_pairs(query);
    }
    url
}

impl Client {
    /// Reads the files of `s` and the proxy variables of the process. Connects to nothing.
    ///
    /// # Errors
    /// [`Error::Settings`] for an address, a file, a token or a proxy that cannot be used.
    pub fn new(s: Settings) -> Result<Self, Error> {
        let Address { url: base, unix } = s.address()?;
        let mut builder = reqwest::Client::builder()
            .connect_timeout(CONNECT)
            // ruling: M7-Q13
            .redirect(reqwest::redirect::Policy::none())
            // ruling: M7-Q12
            .retry(reqwest::retry::never())
            // Each request has its own connection. On one that is used again a write can meet the
            // server closing it, and then nobody knows whether it was done.
            .pool_max_idle_per_host(0)
            // `proxy` looks at the variables.
            .no_proxy();
        let mut dialed = base.clone();
        let mut peer = "dial tcp ";
        let mut through_proxy = false;
        let mut secrets = Vec::new();
        if let Some(path) = &unix {
            builder = builder.unix_socket(path.as_path());
        } else if let Some(proxy) = proxy(&base, &|name| std::env::var_os(name))? {
            secrets = proxy.secrets;
            let used = Proxy::all(proxy.url.clone());
            builder = builder.proxy(used.map_err(|e| Error::Settings(chain(&e)))?);
            // cli.md §3.5: `fixtures/cli/more/f5-proxies.txt`
            peer = "proxyconnect tcp: dial tcp ";
            dialed = proxy.url;
            through_proxy = true;
        }
        let tls = base.scheme() == "https" || dialed.scheme() == "https";
        builder = s.tls(builder, tls)?;

        let mut headers = HeaderMap::new();
        // So the server closes first, and a long import does not use up the ports of this side.
        headers.insert(CONNECTION, HeaderValue::from_static("close"));
        let given = |s: Option<Secret>| s.filter(|s| !s.expose().is_empty());
        if let Some(token) = given(s.token) {
            let mut value = HeaderValue::from_bytes(token.expose().as_bytes()).map_err(|_| {
                Error::Settings("the token holds a character that cannot be sent".to_owned())
            })?;
            value.set_sensitive(true);
            headers.insert("X-Consul-Token", value);
            secrets.push(token);
        }

        // The certificate is checked against the host of the URL. So the URL names the server, and
        // `Agent` finds the address.
        let mut named = None;
        if let Some(name) = s.server_name.filter(|n| !n.is_empty())
            && base.scheme() == "https"
        {
            if !through_proxy {
                let mut url = base.clone();
                if url.set_host(Some(&name)).is_err() || url.domain().is_none() {
                    return Err(Error::Settings(format!(
                        "the TLS server name must be a host name: {}",
                        escape(&name)
                    )));
                }
                let host = base.host_str().unwrap_or_default().trim_matches(['[', ']']);
                let port = base.port_or_known_default().unwrap_or_default();
                builder = builder.dns_resolver(Arc::new(Agent(host.to_owned(), port)));
                named = Some(url);
            } else if s.verify {
                // shortcut: the proxy would be asked for the name in place of the address. If
                // somebody needs both, a certificate verifier of our own has to check the name.
                return Err(Error::Settings(
                    "a TLS server name cannot be used through a proxy: set NO_PROXY".to_owned(),
                ));
            }
        }
        let http = builder
            .default_headers(headers)
            .build()
            .map_err(|e| Error::Settings(format!("TLS cannot be set up: {}", chain(&e))))?;
        let mut auth = None;
        if let Some(given) = given(s.auth) {
            // cli.md §3.3: the first colon divides; `user` alone has an empty password.
            let (user, password) = given
                .expose()
                .split_once(':')
                .unwrap_or((given.expose(), ""));
            let sample = http.get(base.clone()).basic_auth(user, Some(password));
            let sample = sample.build().map_err(|e| Error::Settings(chain(&e)))?;
            auth = sample.headers().get(AUTHORIZATION).cloned();
            let encoded = auth.as_ref().and_then(|v| v.to_str().ok());
            let encoded = encoded.and_then(|v| v.strip_prefix("Basic "));
            secrets.extend(encoded.map(Secret::new));
            secrets.extend((!password.is_empty()).then(|| Secret::new(password)));
        }
        // One can be a part of another.
        secrets.sort_by_key(|s| std::cmp::Reverse(s.expose().len()));
        Ok(Self {
            http,
            base,
            named,
            peer: match unix {
                Some(path) => format!("dial unix {}", path.display()),
                None => format!("{peer}{}", host_port(&dialed)),
            },
            host: dialed.host_str().unwrap_or_default().to_owned(),
            auth,
            secrets,
        })
    }

    /// The host that is asked, an IPv6 address in brackets.
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Sends a request, once. `path` begins with `/v1` and is encoded already. `limit` is the time
    /// until the header of the answer; without one the caller has to look at the time.
    pub(crate) async fn call(
        &self,
        method: Method,
        path: &str,
        mut query: Pairs,
        body: Body,
        limit: Option<Duration>,
    ) -> Result<Answer<'_>, Error> {
        query.sort_by_key(|(name, _)| *name);
        let url = at(&self.base, path, &query);
        let mut request = match &self.named {
            Some(named) => {
                let host = match self.base.port() {
                    Some(_) => host_port(&self.base),
                    None => self.base.host_str().unwrap_or_default().to_owned(),
                };
                let url = at(named, path, &query);
                self.http.request(method.clone(), url).header(HOST, host)
            }
            None => self.http.request(method.clone(), url.clone()),
        };
        if let Some(auth) = &self.auth {
            request = request.header(AUTHORIZATION, auth.clone());
        }
        request = match body {
            // RFC 9110 §8.6; hyper sends none for an empty body.
            Body::None if method == Method::PUT || method == Method::POST => {
                request.header(CONTENT_LENGTH, 0)
            }
            Body::None => request,
            Body::Bytes(bytes) if bytes.is_empty() => request
                .header(CONTENT_TYPE, "application/octet-stream")
                .header(CONTENT_LENGTH, 0),
            Body::Json(json) => request.header(CONTENT_TYPE, "application/json").body(json),
            Body::Bytes(bytes) => request
                .header(CONTENT_TYPE, "application/octet-stream")
                .body(bytes),
            Body::Stream(body, len) => request
                .header(CONTENT_TYPE, "application/octet-stream")
                .header(CONTENT_LENGTH, len)
                .body(body),
        };
        // cli.md §4.1: `Get "http://…"`
        let method = match method {
            Method::GET => "Get",
            Method::DELETE => "Delete",
            Method::POST => "Post",
            _ => "Put",
        };
        let what = format!("{method} \"{url}\"");
        let sent = request.send();
        let sent = match limit {
            Some(limit) => match timeout(limit, sent).await {
                Ok(sent) => sent,
                Err(_) => return Err(Error::Lost(format!("{what}: no answer in time"))),
            },
            None => sent.await,
        };
        match sent {
            Ok(response) => {
                let answer = Answer {
                    client: self,
                    what,
                    response,
                };
                if answer.response.status().is_success() {
                    Ok(answer)
                } else {
                    Err(answer.refused().await)
                }
            }
            Err(e) => Err(self.failed(&what, &e, false)),
        }
    }

    pub(crate) async fn get(
        &self,
        path: &str,
        own: Pairs,
        query: &Query,
    ) -> Result<Answer<'_>, Error> {
        let mut pairs = query.pairs();
        pairs.extend(own);
        let limit = Some(query.limit());
        self.call(Method::GET, path, pairs, Body::None, limit).await
    }

    pub(crate) async fn put(
        &self,
        path: &str,
        query: Pairs,
        body: Body,
    ) -> Result<Answer<'_>, Error> {
        self.call(Method::PUT, path, query, body, Some(ANSWER))
            .await
    }

    /// The error of a transfer of a snapshot in which nothing moves.
    pub(crate) fn silent(&self, method: &str) -> Error {
        let url = at(&self.base, SNAPSHOT, &Vec::new());
        Error::Lost(format!("{method} \"{url}\": no byte for 900 s"))
    }

    fn failed(&self, what: &str, e: &reqwest::Error, reading: bool) -> Error {
        let (unsent, why) = why(e, &self.peer, &self.host, reading);
        let text = format!("{what}: {why}");
        if unsent {
            Error::Connect(text)
        } else {
            Error::Lost(text)
        }
    }

    /// Text of a server or a proxy, fit for an error.
    fn foreign(&self, text: &str) -> String {
        let mut text = text.to_owned();
        for secret in &self.secrets {
            text = text.replace(secret.expose(), "<redacted>");
        }
        let text = text.trim_end();
        printable(
            text.get(..text.floor_char_boundary(BODY))
                .unwrap_or_default(),
        )
    }
}

/// An answer whose header is here.
pub(crate) struct Answer<'a> {
    client: &'a Client,
    /// The method and the URL.
    what: String,
    response: reqwest::Response,
}

impl Answer<'_> {
    /// The error of an answer that is no success.
    async fn refused(mut self) -> Error {
        let code = self.response.status().as_u16();
        let index = self.index();
        let to = self.response.headers().get("Location");
        if let Some(to) = to.filter(|_| (300..400).contains(&code)) {
            // ruling: M7-Q13
            let to = String::from_utf8_lossy(to.as_bytes()).into_owned();
            let to = match self.response.url().join(&to) {
                Ok(mut url) => {
                    let _ = url.set_username("");
                    let _ = url.set_password(None);
                    url.to_string()
                }
                Err(_) => "somewhere else".to_owned(),
            };
            let body = format!("a redirect to {}, not followed", self.client.foreign(&to));
            return Error::Status {
                code,
                body,
                index: None,
            };
        }
        let mut body = Vec::new();
        // What is here counts if the rest does not come.
        let _ = timeout(ANSWER, async {
            // Twice the length: a secret at the cut must be found whole.
            while body.len() < 2 * BODY
                && let Ok(Some(chunk)) = self.response.chunk().await
            {
                body.extend_from_slice(&chunk);
            }
        })
        .await;
        Error::Status {
            code,
            body: self.client.foreign(&String::from_utf8_lossy(&body)),
            index,
        }
    }

    /// `X-Consul-Index` (`http-api.md` §3.1).
    pub(crate) fn index(&self) -> Option<u64> {
        let value = self.response.headers().get("X-Consul-Index")?;
        value.to_str().ok()?.parse().ok()
    }

    /// `X-Consul-ContentHash` (`http-api.md` §3.4.1).
    pub(crate) fn hash(&self) -> Option<String> {
        let value = self.response.headers().get("X-Consul-ContentHash")?;
        value.to_str().ok().map(str::to_owned)
    }

    /// The next piece of the body; `None` after the last.
    pub(crate) async fn chunk(&mut self) -> Result<Option<Bytes>, Error> {
        let next = self.response.chunk().await;
        next.map_err(|e| self.client.failed(&self.what, &e, true))
    }

    pub(crate) fn what(&self) -> &str {
        &self.what
    }

    async fn body(&mut self) -> Result<Vec<u8>, Error> {
        // shortcut: a body without an end fills the memory, as the CLI trusts its agent. If the
        // client is to ask others, it needs a limit.
        let mut body = Vec::new();
        loop {
            match timeout(ANSWER, self.chunk()).await {
                Ok(Ok(Some(bytes))) => body.extend_from_slice(&bytes),
                Ok(Ok(None)) => break,
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err(Error::Lost(format!("{}: no byte for 60 s", self.what))),
            }
        }
        Ok(body)
    }

    /// The end of a write whose answer is empty: with another one somebody else has answered, such as
    /// a gateway.
    pub(crate) async fn empty(mut self) -> Result<(), Error> {
        if self.body().await?.is_empty() {
            return Ok(());
        }
        let why = "this is not the answer of an agent, which is empty";
        Err(Error::Decode(format!("{}: {why}", self.what)))
    }

    pub(crate) async fn json<T: DeserializeOwned>(mut self) -> Result<T, Error> {
        let body = self.body().await?;
        serde_json::from_slice(&body).map_err(|e| {
            let text = e.to_string();
            let missing = text.strip_prefix("missing field `");
            if let Some(name) = missing.and_then(|t| t.split('`').next()) {
                return Error::Decode(format!("{}: the answer has no {name}", self.what));
            }
            // Not that text: it shows what it found, and that may be a value.
            Error::Decode(format!(
                "{}: the answer is not the JSON expected here (line {}, column {})",
                self.what,
                e.line(),
                e.column()
            ))
        })
    }
}
