//! HTTP /v1 API; see `docs/spec/03-architecture.md` section 2.
//!
//! [`router`] serves the routes of an [`Api`]. The listener puts a [`ConnInfo`] into the
//! extensions of each request.

mod body;
mod budget;
mod conventions;
mod debug_config;
mod decode;
mod guard;
mod operate;
mod own;
mod params;
mod read;
mod routes;
mod serve;
#[cfg(test)]
#[path = "../../unsu-server/tests/support/mod.rs"]
mod support;

#[cfg(fuzzing)]
pub use decode::fuzzing;
pub use operate::{Feed, Operate, Refused};
pub use own::Itself;
pub use serve::{HttpServer, Listener};

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use kiyome_http::gojson::ERR_VALUES;
use serde::de::DeserializeOwned;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;
use unsu_agent::{Ask, Cache, Health, Hit, Upstream};
use unsu_config::{Config, Live};
use unsu_server::{Gossip, REQUEST_TOO_LARGE, RawReply, TOO_MANY_VALUES};
use unsu_structs::{IndexedCheckServiceNodes, ServiceSpecificRequest};

use crate::budget::Charge;

/// What the routes work with.
#[derive(Clone)]
pub struct Api {
    agent: Upstream,
    own: Option<unsu_agent::Agent>,
    cache: Option<Cache>,
    /// As it was at the start, for what a reload does not change.
    config: Arc<Config>,
    /// What is in effect.
    live: Live<Config>,
    gossip: Gossip,
    operate: Option<Arc<dyn Operate>>,
    stopping: CancellationToken,
}

impl Api {
    /// The API of `agent`, which runs with `config`, and of its `gossip` pools.
    #[must_use]
    pub fn new(
        agent: impl Into<Upstream>,
        config: impl Into<Live<Config>>,
        gossip: Gossip,
    ) -> Self {
        let live = config.into();
        Self {
            agent: agent.into(),
            own: None,
            cache: None,
            config: live.now(),
            live,
            gossip,
            operate: None,
            stopping: CancellationToken::new(),
        }
    }

    /// With the services and checks of the agent itself; without them their routes are a 500.
    #[must_use]
    pub fn with_own(self, own: unsu_agent::Agent) -> Self {
        Self {
            own: Some(own),
            ..self
        }
    }

    /// With what the process of the agent does; without it the routes for that are a 500.
    #[must_use]
    pub fn with_operate(self, operate: Arc<dyn Operate>) -> Self {
        Self {
            operate: Some(operate),
            ..self
        }
    }

    /// With what the agent keeps of its servers' answers, for `?cached`; without it each such read asks
    /// a server.
    #[must_use]
    pub fn with_cache(self, cache: Cache) -> Self {
        Self {
            cache: Some(cache),
            ..self
        }
    }

    /// Asks a server; gives its answer and what that holds of the budget for large ones, or a 503
    /// (ruling M5-Q43). A large one holds a permit for long work, so its caller makes the answer
    /// without a wait, or drops both first. `failed` makes the answer to a text of the server's.
    async fn ask<T: DeserializeOwned>(
        &self,
        request: unsu_rpc::Request,
        conn: ConnInfo,
        failed: impl Fn(String) -> Response,
    ) -> Result<(T, Charge), Response> {
        let reply = self.agent.call(request, conn.client()).await;
        Self::taken(reply.map_err(&failed)?, failed).await
    }

    /// As [`Api::ask`]. With `cached` for `?cached`, on the routes that have it (cache.md §2), the answer can come
    /// from the cache; `Some` says so for `X-Cache`.
    async fn read<T: DeserializeOwned>(
        &self,
        request: unsu_rpc::Request,
        cached: Option<Ask>,
        conn: ConnInfo,
        failed: impl Fn(String) -> Response,
    ) -> Result<(T, Charge, Option<Hit>), Response> {
        use unsu_rpc::Request as R;
        let has_cache = matches!(
            request,
            R::CatalogListDatacenters(_)
                | R::CatalogListServices(_)
                | R::CatalogServiceNodes(_)
                | R::HealthServiceNodes(_)
                | R::PreparedQueryExecute(_)
        );
        let cached = cached.filter(|_| has_cache && self.config.http_config.use_cache);
        let Some(cache) = self.cache.as_ref().filter(|_| has_cache) else {
            let (reply, charge) = self.ask(request, conn, failed).await?;
            return Ok((reply, charge, cached.map(|_| Hit::Miss)));
        };
        let Some(ask) = cached else {
            // A refusal counts for what is kept too (ruling M12-Q19).
            let reply = cache.past(request, conn.client()).await;
            let reply = reply.map_err(|e| failed(e.into()))?;
            let (reply, charge) = Self::taken(reply, failed).await?;
            return Ok((reply, charge, None));
        };
        // Boxed: most reads do not come here, and all would have its size.
        let answer = Box::pin(cache.read(request, ask, conn.client())).await;
        let (reply, hit) = answer.map_err(&failed)?;
        let (reply, charge) = Self::taken(reply, failed).await?;
        Ok((reply, charge, Some(hit)))
    }

    /// A read of `health/service` that waits or, with `aged`, takes `?cached`: from the view of its service
    /// at a client agent. `true` at the end if a stream answers, or would at a server of Consul's.
    async fn health(
        &self,
        request: ServiceSpecificRequest,
        ask: Ask,
        aged: bool,
        conn: ConnInfo,
        failed: impl Fn(String) -> Response,
    ) -> Result<(IndexedCheckServiceNodes, Charge, Option<Hit>, bool), Response> {
        let is_server = self.agent.server().is_some();
        let Some(cache) = &self.cache else {
            let request = unsu_rpc::Request::HealthServiceNodes(Box::new(request));
            let (reply, charge) = self.ask(request, conn, failed).await?;
            return Ok((reply, charge, aged.then_some(Hit::Miss), is_server));
        };
        // Boxed: most reads do not come here, and all would have its size.
        let answer = Box::pin(cache.health(request, ask, aged, conn.client())).await;
        let (health, hit) = answer.map_err(&failed)?;
        let seen = match health {
            Health::View(seen) => seen,
            Health::Server(reply) => {
                let (reply, charge) = Self::taken(reply, failed).await?;
                return Ok((reply, charge, aged.then_some(hit), is_server));
            }
        };
        let mut charge = Charge::new(seen.size)?;
        charge.permit = seen.permit;
        let age = match hit {
            Hit::Hit { age } => i64::try_from(age.as_nanos()).unwrap_or(i64::MAX),
            Hit::Miss => 0,
        };
        let reply = IndexedCheckServiceNodes {
            index: seen.index,
            nodes: Some(seen.nodes),
            known_leader: age == 0,
            last_contact: age,
            ..IndexedCheckServiceNodes::default()
        };
        Ok((reply, charge, aged.then_some(hit), seen.streamed))
    }

    async fn taken<T: DeserializeOwned>(
        reply: RawReply,
        failed: impl Fn(String) -> Response,
    ) -> Result<(T, Charge), Response> {
        // Before it waits for its permit: replies that wait are held too.
        let mut charge = Charge::new(reply.len())?;
        charge.permit = reply.permit().await;
        Ok((reply.decode(&charge.permit).map_err(failed)?, charge))
    }

    /// [`Api::ask`] for what sends no index headers: a text of the server's is a 500 (ruling
    /// M5-Q17), but for those of [`refused`]. Other reads go through `read::read`.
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
    // ruling: M5-Q51: what the server adds to a body can be more than the decoder let pass.
    if problem == TOO_MANY_VALUES {
        return conventions::text(StatusCode::BAD_REQUEST, ERR_VALUES.to_owned());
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
    /// Only the agent itself asks here, so no fence for others counts (ruling M14-Q3).
    is_own: bool,
    own_headers: Arc<HeaderMap>,
    routes: Router,
}

/// The routes over `api`. What is not in `routes::router()`, as the answer to an unknown path, is
/// outside `allow_write_http_from` and `block_endpoints`.
pub fn router(api: Api) -> Router {
    let config = Arc::clone(&api.config);
    front(api, config, false)
}

fn front(api: Api, config: Arc<Config>, is_own: bool) -> Router {
    let front = Front {
        config,
        is_own,
        own_headers: Arc::new(conventions::own_headers(&api.config.http_config)),
        routes: routes::router()
            .fallback(conventions::unknown_path)
            .with_state(api),
    };
    // Not a layer of `routes`: axum adds an `Allow` of its own to what such a layer answers.
    Router::new().fallback(answer).with_state(front)
}

async fn answer(State(front): State<Front>, mut request: Request) -> Response {
    // Outside `response_headers` (ruling M5-Q19).
    let checked = conventions::check_host(&request)
        .and_then(|()| conventions::check_path(&front.config, &request));
    if let Err(refusal) = checked {
        return refusal;
    }
    let guarded = if front.is_own {
        Ok(())
    } else {
        guard::check(&front.config, &front.own_headers, &request)
    };
    let mut answer = if let Err(refusal) = guarded {
        refusal
    } else {
        // For `conventions::admit`.
        request.extensions_mut().insert(Arc::clone(&front.config));
        let Ok(answer) = front.routes.oneshot(request).await;
        answer
    };
    conventions::add_own_headers(answer.headers_mut(), &front.own_headers);
    answer
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use kiyome_rpc::TurmoilNet;
    use serde_json::{Value, json};
    use unsu_state::KvRead as _;
    use unsu_structs::go::Bytes;
    use unsu_structs::{DirEntry, KVSRequest};

    use super::*;
    use crate::budget::{ALL, body_room, room};
    use crate::support::{Cluster, Opts, addr, config, env, sim};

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

    // req: ARC-6, CACHE-002
    #[test]
    fn what_a_view_gives_is_charged_before_it_is_encoded() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            for (node, kib) in [("large", 100), ("small", 1)] {
                let body = json!({ "Node": node, "Address": "192.0.2.1",
                    "Service": { "Service": "web", "Tags": [node] },
                    "Check": { "Node": node, "CheckID": "c", "Output": "x".repeat(kib << 10) } });
                let set = unsu_rpc::Request::CatalogRegister(serde_json::from_value(body)?);
                let server = c.server(1).unwrap();
                server.call(set, "127.0.0.1:40000".parse()?).await?;
            }
            let config = config(&c.dir(1), "", "");
            let servers = vec![addr(1)];
            let client = unsu_agent::Client::of(TurmoilNet, Arc::clone(&config), servers);
            let cache = Cache::new(client.clone(), Arc::clone(&config), env(1));
            let api = Api::new(client, config, Gossip::default()).with_cache(cache);
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            // The answer is charged once more when it is encoded, so not over HTTP.
            let get = async |tag: &str| {
                let request = ServiceSpecificRequest {
                    service_name: "web".into(),
                    tag_filter: !tag.is_empty(),
                    service_tags: Some(vec![tag.into()]),
                    ..ServiceSpecificRequest::default()
                };
                api.health(request, Ask::default(), true, conn, refused)
                    .await
            };
            for (free, has_room) in [(ALL, true), (90, false), (150, true)] {
                let held = budget::Charge::new((ALL - free) << 10).unwrap_or_else(|_| panic!());
                let all = get("").await;
                match &all {
                    Ok((reply, .., is_streamed)) => {
                        assert_eq!((has_room, *is_streamed), (true, true));
                        assert_eq!(reply.nodes.as_ref().unwrap().len(), 2);
                        assert!((100..110).contains(&(free - room())), "{}", room());
                    }
                    Err(e) => assert_eq!((has_room, e.status().as_u16()), (false, 503)),
                }
                // Only what goes out counts.
                let left = room();
                let small = get("small").await;
                assert_eq!(small.unwrap_or_else(|_| panic!()).0.nodes.unwrap().len(), 1);
                assert_eq!(room(), left);
                drop((all, held));
                assert_eq!(room(), ALL);
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-6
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
            let api = Api::new(server, config(&c.dir(1), "", ""), Gossip::default());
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

    // req: ARC-6, TXN-001
    #[test]
    #[expect(clippy::too_many_lines, reason = "each case needs the same server")]
    fn an_applied_txn_without_room_says_so() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let server = c.server(1).unwrap();
            let app = router(Api::new(
                server.clone(),
                config(&c.dir(1), "", ""),
                Gossip::default(),
            ));
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            // With `free` KiB of room; gives the status and the text.
            let txn = async |query: &str, ops: &Value, free: usize| {
                let _held = budget::Charge::new((ALL - free) << 10).unwrap_or_else(|_| panic!());
                let request = Request::put(format!("/v1/txn{query}")).extension(conn);
                let request = request.header("host", "localhost");
                let body = Body::from(ops.to_string());
                let res = app.clone().oneshot(request.body(body).unwrap()).await;
                let (parts, body) = res.unwrap().into_parts();
                let kind = parts.headers["content-type"].to_str().unwrap().to_owned();
                let body = axum::body::to_bytes(body, usize::MAX).await.unwrap();
                (
                    parts.status.as_u16(),
                    kind,
                    String::from_utf8(body.into()).unwrap(),
                )
            };
            let is_stored = |key: &str| server.reader().snapshot().kv_get(key).0.is_some();
            let get = json!({ "KV": { "Verb": "get", "Key": "big" } });
            let value = "dmFs".repeat((100 << 10) / 3);
            let set = json!([{ "KV": { "Verb": "set", "Key": "big", "Value": value } }]);
            assert_eq!(txn("", &set, 0).await.0, 200);

            // ruling: M5-Q68: the reply has 100 KiB, its JSON 134.
            for (key, free, status) in [("a", 50, 500), ("b", 120, 500), ("c", 150, 200)] {
                let cas = json!({ "KV": { "Verb": "cas", "Key": key, "Value": "dg==" } });
                let (got, kind, text) = txn("", &json!([cas, get]), free).await;
                assert_eq!(got, status, "{key}: {text}");
                assert!(is_stored(key), "{key}");
                if status == 500 {
                    assert_eq!(kind, "text/plain; charset=utf-8");
                    assert!(
                        text.starts_with("unsu: the transaction was applied"),
                        "{text}"
                    );
                    assert!(!text.contains("try again"), "{text}");
                    // One that only reads may be sent again.
                    assert_eq!(txn("", &json!([get]), free).await.0, 503);
                }
            }

            // Nor does it hold the reply until a permit is free: all four are taken again as soon
            // as the server has made it, by those that waited longer.
            let acquire = || unsu_server::Permit::acquire(true);
            let held = [
                acquire().await,
                acquire().await,
                acquire().await,
                acquire().await,
            ];
            let cas = json!({ "KV": { "Verb": "cas", "Key": "d", "Value": "dg==" } });
            let ops = json!([cas, get]);
            let answer = txn("", &ops, 50);
            tokio::pin!(answer);
            let second = std::time::Duration::from_secs(1);
            assert!(tokio::time::timeout(second, &mut answer).await.is_err());
            assert!(is_stored("d"));
            let others = [(); 4].map(|()| tokio::spawn(acquire()));
            assert!(tokio::time::timeout(second, &mut answer).await.is_err());
            drop(held);
            let (status, _, text) = tokio::time::timeout(second, answer).await?;
            assert_eq!(status, 500);
            assert!(
                text.starts_with("unsu: the transaction was applied"),
                "{text}"
            );
            for other in others {
                assert!(other.await?.is_long());
            }

            // Without a `get`, and where `?pretty` alone needs more.
            let services = |name: &str| {
                let service = |i| {
                    // Short ones: between servers they take less than in JSON.
                    let tags = vec!["t"; 300];
                    let service = json!({ "Service": format!("{name}{i}"), "Tags": tags });
                    json!({ "Service": { "Verb": "set", "Node": "n", "Service": service } })
                };
                json!((0..127).map(service).collect::<Vec<_>>())
            };
            let node = json!({ "Node": "n", "Address": "192.0.2.1" });
            let node = json!([{ "Node": { "Verb": "set", "Node": node } }]);
            assert_eq!(txn("", &node, 0).await.0, 200);
            let (status, _, plain) = txn("", &services("x"), ALL).await;
            assert_eq!(status, 200);
            let free = plain.len().div_ceil(1_024) + 2;
            assert_eq!(txn("", &services("y"), free).await.0, 200);
            for (name, query, free) in [("z", "?pretty", free), ("w", "", 60)] {
                let (status, _, text) = txn(query, &services(name), free).await;
                assert_eq!(status, 500, "{name}: {text}");
                assert!(
                    text.starts_with("unsu: the transaction was applied"),
                    "{text}"
                );
                let last = format!("{name}126");
                assert!(
                    server
                        .reader()
                        .snapshot()
                        .node_service("n", &last)
                        .is_some()
                );
            }

            // Refused: the reply names the key, and its JSON is twice as long.
            let key = "\"".repeat(100 << 10);
            let ops = json!([
                { "KV": { "Verb": "set", "Key": "never" } },
                { "KV": { "Verb": "cas", "Key": key, "Index": 5 } },
            ]);
            assert_eq!(txn("", &ops, ALL).await.0, 409);
            for free in [70, 250] {
                assert_eq!(txn("", &ops, free).await.0, 503, "{free}");
            }
            assert!(!is_stored("never"));
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: API-008, SEC-005
    #[test]
    fn every_route_is_behind_the_rules() {
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            // axum prints the paths of the router, however they came into it.
            let routes = format!("{:?}", routes::router());
            let is_route =
                |s: &&str| s.starts_with('/') && *s != "/" && !s.contains("__private__axum");
            let paths: Vec<_> = routes.split('"').filter(is_route).collect();
            for known in [
                "/v1/agent/force-leave/{*rest}",
                "/v1/agent/host",
                "/v1/agent/join/{*rest}",
                "/v1/agent/leave",
                "/v1/agent/members",
                "/v1/agent/reload",
                "/v1/agent/self",
                "/v1/internal/service-virtual-ip",
                "/v1/kv/{*rest}",
                "/v1/operator/raft/peer",
                "/v1/operator/raft/transfer-leader",
                "/v1/query",
                "/v1/snapshot",
                "/v1/status/peers",
                "/v1/txn",
            ] {
                assert!(paths.contains(&known), "{known}: {routes}");
            }
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            let ask = async |hcl: &str, method: &str, path: &str| {
                let config = config(&c.dir(1), "", &format!("http_config {{ {hcl} }}"));
                let request = Request::builder().method(method).uri(path).extension(conn);
                let request = request.header("host", "localhost").body(Body::empty());
                let api = Api::new(c.server(1).unwrap(), config, Gossip::default());
                // An answer without an end has one then.
                api.stopping().cancel();
                let app = router(api);
                let (parts, body) = app.oneshot(request.unwrap()).await.unwrap().into_parts();
                let body = axum::body::to_bytes(body, usize::MAX).await.unwrap();
                // An archive is no text.
                let text = String::from_utf8_lossy(&body).into_owned();
                let allow = parts
                    .headers
                    .get("allow")
                    .map(|a| a.to_str().unwrap().to_owned());
                (parts.status.as_u16(), text, allow)
            };
            let block = r#"block_endpoints = ["/v1/"]"#;
            let restrict = r#"allow_write_http_from = ["10.0.0.0/8"]"#;
            let methods = ["GET", "HEAD", "PUT", "POST", "DELETE", "PATCH"];
            for path in paths {
                let path = path.replace("{*rest}", "x");
                assert!(!path.contains('{'), "{path}");
                // Only the way to a route, which is asked itself.
                if ["/v1/agent/force-leave", "/v1/agent/join"].contains(&&*path) {
                    assert_eq!(ask("", "PUT", &path).await.0, 307, "{path}");
                    continue;
                }
                let (status, _, allow) = ask(restrict, "OPTIONS", &path).await;
                assert_eq!(status, 200, "{path}");
                let allow = allow.unwrap();
                for method in methods {
                    let (status, text, _) = ask(restrict, method, &path).await;
                    let what = format!("{method} {path}: {status} {text}");
                    if !allow.split(',').any(|m| m == method) {
                        assert_eq!(status, 405, "{what}");
                    } else if method == "GET" && path != "/v1/operator/keyring" {
                        // ruling: M13-Q5: the keys are as a write.
                        assert_ne!(status, 403, "{what}");
                    } else {
                        assert_eq!((status, &*text), (403, "Access is restricted"), "{what}");
                    }
                }
                for method in methods.into_iter().chain(["OPTIONS"]) {
                    let (status, text, _) = ask(block, method, &path).await;
                    assert_eq!(status, 403, "{method} {path}: {text}");
                    let is_blocked = text == "Endpoint is blocked by agent configuration";
                    assert!(is_blocked || method == "HEAD", "{method} {path}: {text}");
                }
            }
            for method in methods {
                for hcl in [block, restrict] {
                    assert_eq!(ask(hcl, method, "/v1/nope").await.0, 404, "{method}");
                }
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-6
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
            let app = router(Api::new(
                c.server(1).unwrap(),
                config(&c.dir(1), "", ""),
                Gossip::default(),
            ));
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            let free = body_room();
            // Not `/v1/snapshot`: its body is in no charge, there is one at a time on a server. Nor
            // `/v1/internal/service-virtual-ip`, which calls nothing.
            for path in [
                "/v1/catalog/register",
                "/v1/catalog/deregister",
                "/v1/coordinate/update",
                "/v1/kv/a",
                "/v1/operator/autopilot/configuration",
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
                if path.starts_with("/v1/operator") {
                    body = body.replace("Node", "UpgradeVersionTag");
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
