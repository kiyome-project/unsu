//! HTTP /v1 API; see `docs/spec/03-architecture.md` section 2.
//!
//! [`router`] serves the routes of an [`Api`]. The listener puts a [`ConnInfo`] into the
//! extensions of each request.

mod body;
mod budget;
mod conventions;
mod decode;
mod guard;
mod params;
mod read;
mod routes;
mod serve;
#[cfg(test)]
#[path = "../../unsu-server/tests/support/mod.rs"]
mod support;

#[cfg(fuzzing)]
pub use decode::fuzzing;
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
use unsu_server::{REQUEST_TOO_LARGE, Server};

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
    /// (ruling M5-Q43). A large one holds a permit for long work, so its caller makes the answer
    /// without a wait, or drops both first. `failed` makes the answer to a text of the server's.
    async fn ask<T: DeserializeOwned>(
        &self,
        request: unsu_rpc::Request,
        conn: ConnInfo,
        failed: impl Fn(String) -> Response,
    ) -> Result<(T, Charge), Response> {
        let reply = self.server.call(request, conn.client()).await;
        let reply = reply.map_err(&failed)?;
        // Before it waits for its permit: replies that wait are held too.
        let mut charge = Charge::new(reply.len())?;
        charge.permit = reply.permit().await;
        Ok((reply.decode(&charge.permit).map_err(failed)?, charge))
    }

    /// [`Api::ask`] for what sends no index headers: a text of the server's is a 500 (ruling
    /// M5-Q17), but for [`REQUEST_TOO_LARGE`]. Other reads go through `read::read`.
    async fn call<T: DeserializeOwned>(
        &self,
        request: unsu_rpc::Request,
        conn: ConnInfo,
    ) -> Result<(T, Charge), Response> {
        self.ask(request, conn, refused).await
    }

    /// Cancelled when the API stops: blocked reads then answer at once, with what they have
    /// (ruling M5-Q15).
    #[must_use]
    pub fn stopping(&self) -> &CancellationToken {
        &self.stopping
    }
}

/// The answer to a text of the server's.
fn refused(problem: String) -> Response {
    // ruling: M5-Q50
    if problem == REQUEST_TOO_LARGE {
        return conventions::too_large(problem);
    }
    conventions::text(StatusCode::INTERNAL_SERVER_ERROR, problem)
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
    use crate::budget::{ALL, body_room, room};
    use crate::support::{Cluster, Opts, config, sim};

    // req: API-003, WIRE-004
    #[tokio::test]
    async fn a_request_too_large_for_servers_is_a_413() {
        // ruling: M5-Q50; every other text is a 500 (M5-Q17).
        for (problem, status) in [
            (REQUEST_TOO_LARGE, 413),
            ("No cluster leader", 500),
            (&format!("rpc error making call: {REQUEST_TOO_LARGE}"), 500),
        ] {
            let res = refused(problem.to_owned());
            assert_eq!(res.status().as_u16(), status);
            let body = axum::body::to_bytes(res.into_body(), 1_024).await.unwrap();
            assert_eq!(body, problem);
        }
    }

    // req: ARC-6, SEC-003
    #[test]
    fn a_large_reply_without_room_is_a_503() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let server = c.server(1).unwrap();
            for (key, kib) in [("a", 60), ("b", 60), ("ab", 80)] {
                let set = KVSRequest {
                    op: "set".into(),
                    dir_ent: DirEntry {
                        key: key.into(),
                        value: Some(Bytes(vec![b'v'; kib << 10])),
                        ..DirEntry::default()
                    },
                    ..KVSRequest::default()
                };
                let set = unsu_rpc::Request::KvsApply(Box::new(set));
                server.call(set, "127.0.0.1:40000".parse()?).await?;
            }
            let api = Api::new(server, config(&c.dir(1), "", ""));
            let app = router(api.clone());
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            let get = async |path: &str| {
                let request = Request::builder().uri(path).extension(conn);
                let request = request.header("host", "localhost");
                app.clone()
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap()
            };
            // ruling: M5-Q43: the reply has 200 KiB, its JSON 267.
            let recurse = "/v1/kv/?recurse";
            for (free, status) in [(150, 503), (230, 503), (270, 200)] {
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
            // While a reply waits for its permit it is charged, and nothing small waits.
            let mut permits = Vec::new();
            for _ in 0..4 {
                permits.push(unsu_server::Permit::acquire(true).await);
            }
            let large = get("/v1/kv/ab?raw");
            tokio::pin!(large);
            let second = std::time::Duration::from_secs(1);
            assert!(tokio::time::timeout(second, &mut large).await.is_err());
            assert!((80..100).contains(&(ALL - room())), "{}", room());
            assert_eq!(get("/v1/kv/a?raw").await.status(), StatusCode::OK);
            permits.pop();
            assert_eq!(large.await.status(), StatusCode::OK);
            drop(permits);
            // The decoded reply comes with its permit.
            for (key, long) in [("ab", true), ("a", false)] {
                let get = unsu_structs::KeyRequest {
                    key: key.into(),
                    ..unsu_structs::KeyRequest::default()
                };
                let get = unsu_rpc::Request::KvsGet(Box::new(get));
                let answer = api.call::<unsu_structs::IndexedDirEntries>(get, conn).await;
                let (_reply, charge) = answer.unwrap_or_else(|_| panic!());
                assert_eq!(charge.permit.is_long(), long, "{key}");
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-6, SEC-003
    #[test]
    fn a_write_holds_its_charge_until_the_call_returns() {
        let mut sim = sim(90);
        let opts = Opts {
            no_bootstrap: true,
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 1, &opts);
        sim.client("test", async move {
            c.started().await?;
            let app = router(Api::new(c.server(1).unwrap(), config(&c.dir(1), "", "")));
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            let free = body_room();
            for path in [
                "/v1/catalog/register",
                "/v1/catalog/deregister",
                "/v1/coordinate/update",
                "/v1/kv/a",
                "/v1/query",
                "/v1/query/x",
                "/v1/session/create",
                "/v1/session/destroy/x",
                "/v1/session/renew/x",
                "/v1/txn",
            ] {
                let mut body = format!(r#"{{"Node":"{}"}}"#, "n".repeat(200 << 10));
                if path == "/v1/txn" {
                    body = format!(
                        r#"[{{"KV":{{"Verb":"set","Key":"{}"}}}}]"#,
                        "n".repeat(200 << 10)
                    );
                }
                let method = if path == "/v1/query" { "POST" } else { "PUT" };
                if path.starts_with("/v1/query") {
                    body = body.replace("Node", "Name");
                }
                let request = Request::builder()
                    .method(method)
                    .uri(path)
                    .extension(conn)
                    .header("host", "localhost");
                let answer = app.clone().oneshot(request.body(Body::from(body)).unwrap());
                tokio::pin!(answer);
                // It waits for a leader. ruling: M5-Q60
                let second = std::time::Duration::from_secs(1);
                let waited = tokio::time::timeout(second, &mut answer).await;
                assert!(waited.is_err(), "{path}");
                assert_eq!(free - body_room(), 201, "{path}");
                let res = answer.await.unwrap();
                assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
                let text = axum::body::to_bytes(res.into_body(), 1_024).await?;
                assert_eq!(text, "No cluster leader", "{path}");
                assert_eq!(body_room(), free, "{path}");
            }
            Ok(())
        });
        sim.run().unwrap();
    }
}
