//! HTTP /v1 API; see `docs/spec/03-architecture.md` section 2.
//!
//! [`router`] serves the routes of an [`Api`]. The listener puts a [`ConnInfo`] into the
//! extensions of each request.

mod conventions;
mod params;
mod routes;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::HeaderMap;
use axum::response::Response;
use tower::ServiceExt as _;
use unsu_config::Config;
use unsu_server::Server;

/// What the routes work with.
#[derive(Clone)]
pub struct Api {
    server: Server,
    config: Arc<Config>,
}

impl Api {
    /// The API of `server`, which runs with `config`.
    #[must_use]
    pub fn new(server: Server, config: Arc<Config>) -> Self {
        Self { server, config }
    }
}

/// The two ends of a request's connection; a request extension set by the listener. Canonical: an
/// IPv4-mapped address is held as IPv4.
#[derive(Debug, Clone, Copy)]
pub struct ConnInfo {
    client: SocketAddr,
    #[allow(dead_code, reason = "the guard")]
    local: SocketAddr,
}

impl ConnInfo {
    /// The connection from `client` to `local`.
    #[must_use]
    pub fn new(client: SocketAddr, local: SocketAddr) -> Self {
        let canonical = |a: SocketAddr| SocketAddr::new(a.ip().to_canonical(), a.port());
        Self {
            client: canonical(client),
            local: canonical(local),
        }
    }

    pub(crate) fn client(&self) -> SocketAddr {
        self.client
    }

    #[allow(dead_code, reason = "the guard")]
    pub(crate) fn local(&self) -> SocketAddr {
        self.local
    }
}

/// What every request goes through before it reaches a route.
#[derive(Clone)]
struct Front {
    own_headers: Arc<HeaderMap>,
    routes: Router,
}

/// The routes over `api`.
pub fn router(api: Api) -> Router {
    let front = Front {
        own_headers: Arc::new(conventions::own_headers(&api.config.http_config)),
        routes: routes::router()
            .fallback(conventions::unknown_path)
            .with_state(api),
    };
    // Not a layer of `routes`: axum adds an `Allow` of its own to what such a layer answers.
    Router::new().fallback(answer).with_state(front)
}

async fn answer(State(front): State<Front>, request: Request) -> Response {
    // Outside `response_headers` (ruling M5-Q19).
    if let Err(refusal) = conventions::check_host(&request) {
        return refusal;
    }
    let Ok(mut answer) = front.routes.oneshot(request).await;
    conventions::add_own_headers(answer.headers_mut(), &front.own_headers);
    answer
}
