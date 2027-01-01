//! For the route tests: a server on turmoil, requests to its router, and the comparison of an
//! answer with a recorded step (`fixtures/api/recorded-server/`).
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // each test crate uses a different part

use std::convert::Infallible;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, HttpBody as _, to_bytes};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Request, StatusCode, header};
use http_body_util::{BodyExt as _, Full};
use kiyome_core::Env;
use kiyome_rpc::TurmoilNet;
use kiyome_testkit::{SeededRng, SeqIdGen};
use kiyome_xtask::fixtures::Scenario;
use regex::Regex;
use serde::de::{DeserializeOwned, IgnoredAny};
use serde_json::Value;
use tokio::task::JoinHandle;
use tower::ServiceExt as _;
use unsu_agent::{Agent, Cache, Client, Own, RedbStore, Upstream};
use unsu_checks::{Fixed, Places, Runs};
use unsu_http::{Api, ConnInfo, router};
use unsu_server::{Gossip, Server};
use unsu_structs::go::Bytes as GoBytes;
use unsu_structs::{DirEntry, KVSRequest, RegisterRequest, Session, SessionRequest};

#[path = "../../../unsu-server/tests/support/mod.rs"]
pub mod support;

pub const DC: &str = "datacenter = \"unsu-ref\"\nnode_name = \"node-1\"\n";

/// A server and its API.
#[derive(Clone)]
pub struct Host {
    pub server: Server,
    pub api: Api,
    pub app: Router,
}

impl Host {
    /// Host `i` of `c`, which runs with `hcl`.
    pub fn new(c: &support::Cluster, i: usize, hcl: &str) -> Self {
        let server = c.server(i).unwrap();
        let gossip = c.node(i).map(|node| node.gossip()).unwrap_or_default();
        let api = Api::new(server.clone(), support::config(&c.dir(i), "", hcl), gossip);
        let app = router(api.clone());
        Self { server, api, app }
    }

    /// As [`Host::new`], with a cache.
    pub fn with_cache(c: &support::Cluster, i: usize, hcl: &str) -> Self {
        let host = Self::new(c, i, hcl);
        let agent = host.server.clone().into();
        Self::over(c, i, hcl, host.server, agent)
    }

    /// A client agent of `servers` with a cache, on the host of the test; its `server` is host `i`.
    pub fn client(c: &support::Cluster, i: usize, servers: &[usize], hcl: &str) -> Self {
        let addrs = servers.iter().map(|i| support::addr(*i)).collect();
        let cfg = support::config(&c.dir(i), "", hcl);
        let agent = Client::of(TurmoilNet, cfg, addrs).into();
        Self::over(c, i, hcl, c.server(i).unwrap(), agent)
    }

    fn over(c: &support::Cluster, i: usize, hcl: &str, server: Server, agent: Upstream) -> Self {
        let cfg = support::config(&c.dir(i), "", hcl);
        let cache = Cache::new(agent.clone(), Arc::clone(&cfg), env());
        let api = Api::new(agent, cfg, Gossip::default()).with_cache(cache);
        let app = router(api.clone());
        Self { server, api, app }
    }
}

/// Three servers that all know their leader.
pub struct Three {
    pub cluster: support::Cluster,
    pub leader: Host,
    pub follower: Host,
    /// Their host numbers, and the third's.
    pub numbers: [usize; 3],
}

impl Three {
    /// Waits until both have applied the same.
    pub async fn converged(&self) {
        let [leader, follower, _] = self.numbers;
        self.cluster.converged(&[leader, follower]).await.unwrap();
    }
}

pub fn cluster(sim: &mut turmoil::Sim<'_>, n: usize, hcl: &str) -> support::Cluster {
    let opts = support::Opts {
        hcl: hcl.into(),
        ..support::Opts::default()
    };
    support::Cluster::start(sim, n, &opts)
}

/// Runs `test` with the router of a single server that leads, with [`DC`] and `hcl`.
pub fn on_server<T: Future<Output = ()> + 'static>(
    hcl: &str,
    test: impl FnOnce(Router) -> T + 'static,
) {
    on_host(hcl, |host| test(host.app));
}

/// As [`on_server`], for tests that also write.
pub fn on_host<T: Future<Output = ()> + 'static>(
    hcl: &str,
    test: impl FnOnce(Host) -> T + 'static,
) {
    let hcl = format!("{DC}{hcl}");
    let mut sim = support::sim(60);
    let c = cluster(&mut sim, 1, &hcl);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        test(Host::new(&c, 1, &hcl)).await;
        Ok(())
    });
    sim.run().unwrap();
}

fn env() -> Env {
    Env::new(
        Arc::new(support::SimClock::new(0)),
        Arc::new(SeededRng::new(9)),
        Arc::new(SeqIdGen::default()),
    )
}

/// Checks whose runs never end.
pub fn endless(env: &Env) -> (Arc<dyn Runs>, Places) {
    let runs = Fixed::new(env.clone(), |_| unsu_checks::Answer::Never);
    (Arc::new(runs), Places::new(1))
}

/// The services and checks of host `i` of `c`, a server which runs with `hcl`.
pub async fn own(c: &support::Cluster, i: usize, hcl: &str) -> Agent {
    let dir = c.dir(i);
    let cfg = support::config(&dir, "", hcl);
    let own = Own::new(&cfg, support::node_uuid(i).as_u128());
    let env = env();
    let gossip = c.node(i).map(|node| node.gossip()).unwrap_or_default();
    let store = Arc::new(RedbStore::open(&dir).unwrap());
    let server = c.server(i).unwrap().into();
    let checks = endless(&env);
    let started = Agent::start(server, store, Vec::new(), (cfg, own), gossip, checks, env);
    started.await.unwrap()
}

/// Runs `test` with the router of the server `server-1` that leads and has services and checks of
/// its own, and with these.
pub fn on_agent<T: Future<Output = ()> + 'static>(
    hcl: &str,
    test: impl FnOnce(Router, Agent) -> T + 'static,
) {
    let hcl = format!("datacenter = \"unsu-ref\"\nnode_name = \"server-1\"\n{hcl}");
    let mut sim = support::sim(60);
    let c = cluster(&mut sim, 1, &hcl);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let agent = own(&c, 1, &hcl).await;
        let api = Host::new(&c, 1, &hcl).api.with_own(agent.clone());
        test(router(api), agent).await;
        Ok(())
    });
    sim.run().unwrap();
}

/// Runs `test` with three servers of [`DC`] and `hcl`; it may crash them.
pub fn on_three<T: Future<Output = ()> + 'static>(
    hcl: &str,
    test: impl FnOnce(Three) -> T + 'static,
) {
    let hcl = format!("{DC}{hcl}");
    let mut sim = support::sim(120);
    let c = cluster(&mut sim, 3, &hcl);
    let driver = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let to = support::addr(leader);
        let knows = |i: &usize| c.server(*i).and_then(|s| s.leader_addr()) == Some(to.clone());
        support::wait_until("every server to know the leader", || {
            c.all().iter().all(knows)
        })
        .await?;
        let mut others = c.all().into_iter().filter(|i| *i != leader);
        let numbers = [leader, others.next().unwrap(), others.next().unwrap()];
        test(Three {
            leader: Host::new(&c, leader, &hcl),
            follower: Host::new(&c, numbers[1], &hcl),
            cluster: c,
            numbers,
        })
        .await;
        Ok(())
    });
    driver.run(&mut sim);
}

/// Registers `body`, a request of `PUT /v1/catalog/register`, without that route.
pub async fn register(server: &Server, body: Value) {
    let mut r: RegisterRequest = serde_json::from_value(body).unwrap();
    r.datacenter = "unsu-ref".into();
    let request = unsu_rpc::Request::CatalogRegister(Box::new(r));
    call::<IgnoredAny>(server, request).await;
}

/// The server's answer to `request`.
pub async fn call<T: DeserializeOwned>(server: &Server, request: unsu_rpc::Request) -> T {
    let client = "127.0.0.1:40000".parse().unwrap();
    let reply = server.call(request, client).await.unwrap();
    let permit = reply.permit().await;
    reply.decode(&permit).unwrap()
}

/// Sets `key`; an empty value is stored as nil (snapshot.md §8.3, type 2).
pub async fn put(server: &Server, key: &str, flags: u64, value: &[u8]) {
    let dir_ent = DirEntry {
        key: key.into(),
        flags,
        value: (!value.is_empty()).then(|| GoBytes(value.to_vec())),
        ..DirEntry::default()
    };
    let request = unsu_rpc::Request::KvsApply(Box::new(KVSRequest {
        datacenter: "unsu-ref".into(),
        op: "set".into(),
        dir_ent,
        ..KVSRequest::default()
    }));
    call::<bool>(server, request).await;
}

/// Makes a session of `node` without a lock delay; gives its ID.
pub async fn create_session(server: &Server, node: &str) -> String {
    let request = SessionRequest {
        datacenter: "unsu-ref".into(),
        op: "create".into(),
        session: Session {
            node: node.into(),
            ..Session::default()
        },
        ..SessionRequest::default()
    };
    call(server, unsu_rpc::Request::SessionApply(Box::new(request))).await
}

/// Registers the bodies of these steps of `scenario`.
pub async fn register_recorded(server: &Server, scenario: &str, steps: &[&str]) {
    for step in steps {
        register(server, recorded(scenario, step).body).await;
    }
}

/// An HTTP/1.1 request to `127.0.0.1:8500`, from there.
pub fn request(method: &str, path: &str) -> Request<Body> {
    let local = "127.0.0.1:8500".parse().unwrap();
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "127.0.0.1:8500")
        .extension(ConnInfo::new("127.0.0.1:40000".parse().unwrap(), local))
        .body(Body::empty())
        .unwrap()
}

#[derive(Debug)]
pub struct Answer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Answer {
    pub fn text(&self) -> &str {
        std::str::from_utf8(&self.body).unwrap()
    }

    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }

    /// `X-Consul-Index`.
    pub fn index(&self) -> u64 {
        self.header("x-consul-index").unwrap().parse().unwrap()
    }

    /// The header's only value; `None` without the header.
    pub fn header(&self, name: &str) -> Option<&str> {
        let mut values = self.headers.get_all(name).iter();
        let value = values.next().map(|v| v.to_str().unwrap());
        assert_eq!(values.next(), None, "{name}");
        value
    }
}

pub async fn send(app: &Router, request: Request<Body>) -> Answer {
    let (parts, body) = app.clone().oneshot(request).await.unwrap().into_parts();
    Answer {
        status: parts.status,
        headers: parts.headers,
        body: to_bytes(body, usize::MAX).await.unwrap(),
    }
}

pub async fn get(app: &Router, path: &str) -> Answer {
    send(app, request("GET", path)).await
}

/// `r` with `body` and its `Content-Length`.
pub fn with_body(mut r: Request<Body>, body: impl Into<Body>) -> Request<Body> {
    *r.body_mut() = body.into();
    if let Some(length) = r.body().size_hint().exact() {
        r.headers_mut()
            .insert(header::CONTENT_LENGTH, length.into());
    }
    r
}

/// `sent`, and then an error, as when the connection breaks.
pub fn cut(sent: impl Into<Bytes>) -> Body {
    let sent = Full::new(sent.into()).map_err(|e: Infallible| -> io::Error { match e {} });
    let end = async { Some(Err(io::ErrorKind::UnexpectedEof.into())) };
    Body::new(sent.with_trailers(end))
}

pub async fn send_body(app: &Router, method: &str, path: &str, body: impl Into<Body>) -> Answer {
    send(app, with_body(request(method, path), body)).await
}

/// Sends a read of `path` that blocks on `server`, and waits until it does.
pub async fn blocked(app: &Router, path: &str, server: &Server) -> JoinHandle<Answer> {
    let (app, path) = (app.clone(), path.to_owned());
    let before = server.blocking_reads();
    let read = tokio::spawn(async move { get(&app, &path).await });
    support::within(Duration::from_secs(1), "the read to block", || {
        server.blocking_reads() > before
    })
    .await
    .unwrap();
    read
}

/// One step of a scenario against a server that leads (http-api.md §9.13).
pub struct Step {
    pub name: String,
    method: String,
    path: String,
    headers: HeaderMap,
    /// The body of the request, `null` without one; `<uuid:n>` is a fixed UUID.
    pub body: Value,
    /// The body as the scenario has it, which [`Step::request`] sends.
    sent: Option<String>,
    /// The headers the scenario records.
    recorded: Vec<String>,
    response: Value,
}

impl Step {
    /// With the captured `value` for `${name}` in the path and the body sent.
    #[must_use]
    pub fn with(mut self, name: &str, value: &str) -> Self {
        let name = format!("${{{name}}}");
        self.path = self.path.replace(&name, value);
        self.sent = self.sent.map(|body| body.replace(&name, value));
        self
    }

    /// The recorded body of the answer.
    pub fn body_of_answer(&self) -> Value {
        self.response["body"].clone()
    }

    pub fn request(&self) -> Request<Body> {
        let mut r = request(&self.method, &self.path);
        r.headers_mut().extend(self.headers.clone());
        match &self.sent {
            Some(body) => with_body(r, body.clone()),
            None => r,
        }
    }
}

pub fn recorded(scenario: &str, step: &str) -> Step {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/api");
    let toml = Scenario::load(&dir.join(format!("scenarios/{scenario}.toml"))).unwrap();
    let json = std::fs::read(dir.join(format!("recorded-server/{scenario}.json"))).unwrap();
    let json: Value = serde_json::from_slice(&json).unwrap();
    let sent = toml.steps.into_iter().find(|s| s.name == step).unwrap();
    let steps = json["steps"].as_array().unwrap();
    let got = steps.iter().find(|s| s["name"] == step).unwrap();
    let header = |(k, v): (String, String)| {
        let name = HeaderName::from_bytes(k.as_bytes()).unwrap();
        (name, HeaderValue::from_str(&v).unwrap())
    };
    let uuid = Regex::new(r"<uuid:(\d)>").unwrap();
    let body = got["request"]["body"].to_string();
    let body = uuid.replace_all(&body, "${1}0000000-0000-4000-8000-000000000000");
    Step {
        name: format!("{scenario} {step}"),
        body: serde_json::from_str(&body).unwrap(),
        sent: sent.body,
        method: sent.method,
        path: sent.path,
        headers: sent.headers.into_iter().map(header).collect(),
        recorded: toml.normalize.headers,
        response: got["response"].clone(),
    }
}

/// Whether `got` is the recorded `want`, whose masks stand for what varies.
fn fits(want: &str, got: &str) -> bool {
    let mut re = regex::escape(want);
    for (mask, any) in [
        (r"<index:\d+>", r"[1-9]\d*"),
        (r"<uuid:\d+>", "[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"),
        ("<volatile>|<addr>", ".*"),
        // `ContentHash`: another hash of the same form. ruling: M9-Q10
        ("^[0-9a-f]{16}$", "[0-9a-f]{16}"),
    ] {
        re = Regex::new(mask).unwrap().replace_all(&re, any).into_owned();
    }
    Regex::new(&format!("(?s)^{re}$")).unwrap().is_match(got)
}

/// Whether the JSON `got` is the recorded `want`.
pub fn same(want: &Value, got: &Value) -> bool {
    match (want, got) {
        (Value::String(w), _) if w == "<volatile>" => true,
        // No recording has an index in a string.
        (Value::String(w), g) if w.starts_with("<index:") => {
            g.is_number() && fits(w, &g.to_string())
        }
        (Value::String(w), Value::String(g)) => fits(w, g),
        (Value::Array(w), Value::Array(g)) => {
            w.len() == g.len() && w.iter().zip(g).all(|(w, g)| same(w, g))
        }
        (Value::Object(w), Value::Object(g)) => {
            w.len() == g.len() && w.iter().all(|(k, w)| g.get(k).is_some_and(|g| same(w, g)))
        }
        _ => want == got,
    }
}

/// Whether `body` is the recorded one.
pub fn same_body(step: &Step, body: &[u8]) -> bool {
    let want = &step.response["body"];
    let text = want.get("raw").or_else(|| want.get("text"));
    match text.and_then(Value::as_str) {
        Some(text) => fits(text, &String::from_utf8_lossy(body)),
        // The recorder writes `null` for an empty body and for the text `null`.
        None if want.is_null() => {
            let json = step.response["headers"]["content-type"] == "application/json";
            body == if json { &b"null"[..] } else { b"" }
        }
        None => serde_json::from_slice(body).is_ok_and(|got| same(want, &got)),
    }
}

/// The status, every header the scenario records and the body are as recorded.
pub fn assert_step(step: &Step, status: StatusCode, headers: &HeaderMap, body: &[u8]) {
    let (name, want) = (&step.name, &step.response);
    let shown = String::from_utf8_lossy(body);
    assert_eq!(want["status"], status.as_u16(), "{name}: {shown}");
    for header in &step.recorded {
        let want = want["headers"].get(header).map(|v| v.as_str().unwrap());
        let got = headers.get(header).map(|v| v.to_str().unwrap());
        let same = match (want, got) {
            (Some(w), Some(g)) => fits(w, g),
            _ => want == got,
        };
        assert!(same, "{name}: {header}: want {want:?}, got {got:?}");
    }
    let want = &want["body"];
    assert!(same_body(step, body), "{name}: want {want}, got {shown}");
}

/// Sends each step of `scenario` named in `steps` and compares its answer.
pub async fn assert_steps(app: &Router, scenario: &str, steps: &[&str]) {
    for step in steps {
        assert_answer(app, &recorded(scenario, step)).await;
    }
}

/// Sends `step` and compares its answer.
pub async fn assert_answer(app: &Router, step: &Step) {
    let a = send(app, step.request()).await;
    assert_step(step, a.status, &a.headers, &a.body);
}
