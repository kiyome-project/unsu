//! The API as the agent itself asks it, for its watches (ruling M14-Q3).

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, header};
use tower::ServiceExt as _;
use unsu_api::Secret;
use unsu_api::watch::{ANSWER_MAX, Answer, Asked, Asks};
use unsu_config::Config;

use crate::{Api, ConnInfo, front};

/// Asks the routes in memory, without a port. `block_endpoints` and what keeps web pages away are for others: that a
/// request comes from here is known by its router, not by anything in it.
pub struct Itself(Router);

impl Itself {
    /// The routes of `api`.
    #[must_use]
    pub fn new(api: Api) -> Self {
        let mut config = Config::clone(&api.config);
        config.http_config.block_endpoints.clear();
        Self(front(api, Arc::new(config), true))
    }

    async fn ask(&self, path: String, token: &Secret) -> Result<Answer, String> {
        let here = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let mut request = Request::get(path)
            .header(header::HOST, "localhost")
            .extension(ConnInfo::new(here, here));
        if !token.is_empty() {
            request = request.header("x-consul-token", token.expose());
        }
        let request = request.body(Body::empty());
        // unsu text; it does not show what is wrong, as that can be the token.
        let request = request.map_err(|_| "the request cannot be written".to_owned())?;
        let Ok(answer) = self.0.clone().oneshot(request).await;
        let status = answer.status();
        let index = field(answer.headers(), "x-consul-index").and_then(|v| v.parse().ok());
        let hash = field(answer.headers(), "x-consul-contenthash").map(str::to_owned);
        // `http-api.md` §3.1: only that of the KV has an index.
        if let (StatusCode::NOT_FOUND, Some(index)) = (status, index) {
            return Ok(Answer {
                body: None,
                index,
                hash: None,
            });
        }
        let body = to_bytes(answer.into_body(), ANSWER_MAX).await;
        // unsu text
        let body = body.map_err(|_| format!("the answer is longer than {ANSWER_MAX} bytes"))?;
        if !status.is_success() {
            let (code, text) = (status.as_u16(), String::from_utf8_lossy(&body));
            return Err(format!("Unexpected response code: {code} ({text})"));
        }
        Ok(Answer {
            body: Some(body),
            index: index.unwrap_or(0),
            hash,
        })
    }
}

fn field<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

impl Asks for Itself {
    fn get<'a>(&'a self, path: String, token: &'a Secret) -> Asked<'a> {
        Box::pin(self.ask(path, token))
    }
}
