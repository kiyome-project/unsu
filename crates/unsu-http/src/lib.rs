//! HTTP /v1 API; see `docs/spec/03-architecture.md` section 2.
//!
//! [`router`] serves the routes of an [`Api`]. The listener puts a [`ConnInfo`] into the
//! extensions of each request.

mod budget;
mod conventions;
mod guard;
mod params;
mod read;
mod routes;
mod serve;
#[cfg(test)]
#[path = "../../unsu-server/tests/support/mod.rs"]
mod support;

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

use crate::budget::Charge;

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

    /// Asks the server; gives its answer and what that holds of the budget for large ones, or a 503
    /// (ruling M5-Q43). `failed` makes the answer to a text of the server's.
    async fn ask<T: DeserializeOwned>(
        &self,
        request: unsu_rpc::Request,
        conn: ConnInfo,
        failed: impl Fn(String) -> Response,
    ) -> Result<(T, Charge), Response> {
        let reply = self.server.call(request, conn.client()).await;
        let reply = reply.map_err(&failed)?;
        // Before it waits for its decoding: replies that wait are held too.
        let charge = Charge::new(reply.len())?;
        Ok((reply.decode().await.map_err(failed)?, charge))
    }

    /// [`Api::ask`] for what sends no index headers: a text of the server's is a 500 (ruling
    /// M5-Q17). Other reads go through `read::read`.
    async fn call<T: DeserializeOwned>(
        &self,
        request: unsu_rpc::Request,
        conn: ConnInfo,
    ) -> Result<(T, Charge), Response> {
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

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use unsu_structs::go::Bytes;
    use unsu_structs::{DirEntry, KVSRequest};

    use super::*;
    use crate::budget::{ALL, room};
    use crate::support::{Cluster, Opts, config, sim};

    // req: ARC-6, SEC-003
    #[test]
    fn a_large_reply_without_room_is_a_503() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let server = c.server(1).unwrap();
            for key in ["a", "b"] {
                let set = KVSRequest {
                    op: "set".into(),
                    dir_ent: DirEntry {
                        key: key.into(),
                        value: Some(Bytes(vec![b'v'; 60 << 10])),
                        ..DirEntry::default()
                    },
                    ..KVSRequest::default()
                };
                let set = unsu_rpc::Request::KvsApply(Box::new(set));
                server.call(set, "127.0.0.1:40000".parse()?).await?;
            }
            let app = router(Api::new(server, config(&c.dir(1), "", "")));
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            let get = async |path: &str| {
                let request = Request::builder().uri(path).extension(conn);
                let request = request.header("host", "localhost");
                app.clone()
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap()
            };
            // ruling: M5-Q43: the reply has 120 KiB, its JSON 160.
            let recurse = "/v1/kv/?recurse";
            for (free, status) in [(100, 503), (150, 503), (170, 200)] {
                let held = budget::Charge::new((ALL - free) << 10).unwrap_or_else(|_| panic!());
                let res = get(recurse).await;
                assert_eq!(res.status().as_u16(), status, "{free}");
                assert_eq!(room() < free, status == 200, "{free}");
                // What is small needs no room.
                assert_eq!(get("/v1/kv/a?raw").await.status(), StatusCode::OK);
                assert_eq!(get("/v1/status/leader").await.status(), StatusCode::OK);
                drop((res, held));
                assert_eq!(room(), ALL);
            }
            Ok(())
        });
        sim.run().unwrap();
    }
}
