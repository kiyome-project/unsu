//! HTTP /v1 API; see `docs/spec/03-architecture.md` section 2.
//!
//! [`router`] serves the routes of an [`Api`]. The listener puts a [`ConnInfo`] into the
//! extensions of each request.

mod conventions;
mod guard;
mod params;
mod read;
mod routes;
mod serve;

pub use serve::{HttpServer, Listener};

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::de::DeserializeOwned;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;
use unsu_config::Config;
use unsu_server::Server;

/// What the routes work with.
#[derive(Clone)]
pub struct Api {
    server: Server,
    config: Arc<Config>,
    stopping: CancellationToken,
}

impl Api {
    /// The API of `server`, which runs with `config`.
    #[must_use]
    pub fn new(server: Server, config: Arc<Config>) -> Self {
        Self {
            server,
            config,
            stopping: CancellationToken::new(),
        }
    }

    /// Asks the server; gives its answer and the size of the reply. `failed` makes the answer to a
    /// text of the server's.
    async fn ask<T: DeserializeOwned>(
        &self,
        request: unsu_rpc::Request,
        conn: ConnInfo,
        failed: impl Fn(String) -> Response,
    ) -> Result<(T, usize), Response> {
        let reply = self.server.call(request, conn.client()).await;
        let reply = reply.map_err(&failed)?;
        let size = reply.len();
        Ok((reply.decode().await.map_err(failed)?, size))
    }

    /// [`Api::ask`] for what sends no index headers: a text of the server's is a 500 (ruling
    /// M5-Q17). Other reads go through `read::read`.
    async fn call<T: DeserializeOwned>(
        &self,
        request: unsu_rpc::Request,
        conn: ConnInfo,
    ) -> Result<(T, usize), Response> {
        let failed = |e| conventions::text(StatusCode::INTERNAL_SERVER_ERROR, e);
        self.ask(request, conn, failed).await
    }

    /// Cancelled when the API stops: blocked reads then answer at once, with what they have
    /// (ruling M5-Q15).
    #[must_use]
    pub fn stopping(&self) -> &CancellationToken {
        &self.stopping
    }
}

/// The two ends of a request's connection; a request extension set by the listener. Canonical: an
/// IPv4-mapped address is held as IPv4.
#[derive(Debug, Clone, Copy)]
pub struct ConnInfo {
    client: SocketAddr,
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

    pub(crate) fn local(&self) -> SocketAddr {
        self.local
    }
}

/// What every request goes through before it reaches a route.
#[derive(Clone)]
struct Front {
    config: Arc<Config>,
    own_headers: Arc<HeaderMap>,
    routes: Router,
}

/// The routes over `api`.
pub fn router(api: Api) -> Router {
    let front = Front {
        config: Arc::clone(&api.config),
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
    let checked = conventions::check_host(&request)
        .and_then(|()| conventions::check_path(&front.config, &request));
    if let Err(refusal) = checked {
        return refusal;
    }
    let mut answer = if let Err(refusal) = guard::check(&front.config, &front.own_headers, &request)
    {
        refusal
    } else {
        let Ok(answer) = front.routes.oneshot(request).await;
        answer
    };
    conventions::add_own_headers(answer.headers_mut(), &front.own_headers);
    answer
}
