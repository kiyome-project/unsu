//! For the tests of lookups: servers on turmoil, the data of the recordings, and queries.
#![allow(dead_code, clippy::unwrap_used, clippy::panic)] // each test crate uses a different part

pub mod recording;
pub mod recursor;
#[path = "../../../unsu-server/tests/support/mod.rs"]
pub mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use hickory_proto::op::{Message, Query, ResponseCode};
use hickory_proto::rr::{Name, RecordType};
use kiyome_core::Env;
use kiyome_rpc::{TokioNet, TurmoilNet};
use kiyome_testkit::SeqIdGen;
use regex::Regex;
use serde::de::IgnoredAny;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use unsu_agent::{Cache, Client};
use unsu_dns::Dns;
use unsu_rpc::Request;
use unsu_server::{Bootstrap, Server, ServerOptions};
use unsu_structs::{
    CoordinateUpdateRequest, DeregisterRequest, PreparedQueryRequest, RegisterRequest,
};

pub const DC: &str = "datacenter = \"unsu-ref\"\nnode_name = \"node-1\"\n";

/// The same with the datacenter of `fixtures/dns/m6/run.sh`.
const M6: &str = "datacenter = \"m6\"\nnode_name = \"node-1\"\n";

/// The DNS of `server`, with `hcl` in its config.
pub fn dns(server: &Server, hcl: &str) -> Dns {
    dns_with(server, &format!("{DC}{hcl}"))
}

/// The same for the server of [`on_m6`].
pub fn dns_m6(server: &Server, hcl: &str) -> Dns {
    dns_with(server, &format!("{M6}{hcl}"))
}

/// The DNS of a client agent of the server at `addr`.
pub fn dns_of_client(addr: String, hcl: &str) -> Dns {
    let config = support::config(Path::new("/unused"), "", &format!("{DC}{hcl}"));
    let client = Client::of(TurmoilNet, Arc::clone(&config), vec![addr]);
    Dns::new(client, config, support::env(1)).unwrap()
}

/// As [`dns_of_client`], with the cache of the agent.
pub fn dns_and_cache(addr: String, hcl: &str) -> (Dns, Cache) {
    let config = support::config(Path::new("/unused"), "", &format!("{DC}{hcl}"));
    let client = Client::of(TurmoilNet, Arc::clone(&config), vec![addr]);
    let cache = Cache::new(client.clone(), Arc::clone(&config), support::env(2));
    let dns = Dns::new(client, config, support::env(1)).unwrap();
    (dns.with_cache(cache.clone()), cache)
}

fn dns_with(server: &Server, hcl: &str) -> Dns {
    let config = support::config(Path::new("/unused"), "", hcl);
    Dns::new(server.clone(), config, support::env(1)).unwrap()
}

/// `n` servers with this config; runs `test` once they have a leader that all know.
fn on<T: Future<Output = ()> + 'static>(
    n: usize,
    hcl: &str,
    test: impl FnOnce(support::Cluster, usize) -> T + 'static,
) {
    let opts = support::Opts {
        // So that `Cluster::purge` is quick.
        hcl: format!("{hcl}raft_snapshot_threshold = 10\nraft_trailing_logs = 0\n"),
        ..support::Opts::default()
    };
    let mut sim = support::sim(120);
    let c = support::Cluster::start(&mut sim, n, &opts);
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
        let caught_up = |i: &usize| c.server(*i).is_some_and(|s| s.caught_up());
        support::wait_until("every server to catch up", || c.all().iter().all(caught_up)).await?;
        test(c, leader).await;
        Ok(())
    });
    driver.run(&mut sim);
}

pub fn on_server<T: Future<Output = ()> + 'static>(test: impl FnOnce(Server) -> T + 'static) {
    on(1, DC, |c, _| test(c.server(1).unwrap()));
}

/// A server for the recordings of `fixtures/dns/m6/`.
pub fn on_m6<T: Future<Output = ()> + 'static>(test: impl FnOnce(Server) -> T + 'static) {
    on(1, M6, |c, _| test(c.server(1).unwrap()));
}

/// A single server on real sockets, as `unsu-http/tests/serve.rs` has it; its data goes with the
/// directory. If it does not lead, nobody ever does.
pub async fn on_loopback(leads: bool) -> (Server, TempDir) {
    on_loopback_with(DC, leads).await
}

/// The same for the recordings of `fixtures/dns/m6/`; it leads.
pub async fn on_loopback_m6() -> (Server, TempDir) {
    on_loopback_with(M6, true).await
}

async fn on_loopback_with(of: &str, leads: bool) -> (Server, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let rpc = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = rpc.local_addr().unwrap().port();
    let hcl = format!("{of}bind_addr = \"127.0.0.1\"\nports {{ server = {port} }}");
    let config = support::config(dir.path(), "", &hcl);
    let mut opts = ServerOptions::from_config(config, &SeqIdGen::default()).unwrap();
    if leads {
        opts.bootstrap = Bootstrap::Single;
    }
    let env = Env::system().unwrap();
    let server = Server::start(TokioNet, rpc, opts, env).await.unwrap();
    if leads {
        let mut leader = server.leadership();
        leader.wait_for(Option::is_some).await.unwrap();
    }
    (server, dir)
}

/// Three servers.
pub struct Three {
    pub cluster: support::Cluster,
    pub leader: Server,
    pub follower: Server,
    /// Their host numbers, and the third's.
    pub numbers: [usize; 3],
}

impl Three {
    pub async fn converged(&self) {
        self.cluster.converged(&self.numbers).await.unwrap();
    }

    /// Nothing passes between the follower and the others. What DNS forwards leaves from the host
    /// of the test.
    pub fn cut_off(&self) {
        let [leader, follower, third] = self.numbers;
        support::isolate(follower, &[leader, third]);
        for i in [leader, third] {
            turmoil::partition("test", support::host(i));
        }
    }

    pub fn heal(&self) {
        let [leader, follower, third] = self.numbers;
        support::heal(follower, &[leader, third]);
        for i in [leader, third] {
            turmoil::repair("test", support::host(i));
        }
    }
}

pub fn on_three<T: Future<Output = ()> + 'static>(test: impl FnOnce(Three) -> T + 'static) {
    on_three_with(DC, test);
}

/// The same for the recordings of `fixtures/dns/m6/`.
pub fn on_three_m6<T: Future<Output = ()> + 'static>(test: impl FnOnce(Three) -> T + 'static) {
    on_three_with(M6, test);
}

fn on_three_with<T: Future<Output = ()> + 'static>(
    hcl: &str,
    test: impl FnOnce(Three) -> T + 'static,
) {
    on(3, hcl, |c, leader| {
        let mut others = c.all().into_iter().filter(|i| *i != leader);
        let numbers = [leader, others.next().unwrap(), others.next().unwrap()];
        test(Three {
            leader: c.server(leader).unwrap(),
            follower: c.server(numbers[1]).unwrap(),
            cluster: c,
            numbers,
        })
    });
}

async fn call(server: &Server, request: Request) {
    let reply = server.call(request, client()).await.unwrap();
    let permit = reply.permit().await;
    reply.decode::<IgnoredAny>(&permit).unwrap();
}

/// Registers the body of a `PUT /v1/catalog/register`.
pub async fn register(server: &Server, body: Value) {
    let r: RegisterRequest = serde_json::from_value(body).unwrap();
    call(server, Request::CatalogRegister(Box::new(r))).await;
}

/// Takes a node out of the catalog.
pub async fn deregister(server: &Server, node: &str) {
    let r: DeregisterRequest = serde_json::from_value(json!({"Node": node})).unwrap();
    call(server, Request::CatalogDeregister(Box::new(r))).await;
}

/// The body of a `PUT /v1/coordinate/update`.
pub async fn coordinate(server: &Server, body: Value) {
    let r: CoordinateUpdateRequest = serde_json::from_value(body).unwrap();
    call(server, Request::CoordinateUpdate(Box::new(r))).await;
}

/// Creates the prepared query of a `POST /v1/query`.
pub async fn create_query(server: &Server, body: Value) {
    apply_query(server, "create", body).await;
}

/// Its ID.
pub async fn apply_query(server: &Server, op: &str, body: Value) -> String {
    let r = PreparedQueryRequest {
        op: op.into(),
        query: Some(serde_json::from_value(body).unwrap()),
        ..PreparedQueryRequest::default()
    };
    let request = Request::PreparedQueryApply(Box::new(r));
    let reply = server.call(request, client()).await.unwrap();
    let permit = reply.permit().await;
    reply.decode(&permit).unwrap()
}

/// What the recordings were made with (dns.md §4): `fixtures/dns/setup.sh`, and the client agent.
pub async fn register_setup(server: &Server) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/dns/setup.sh");
    let script = std::fs::read_to_string(path).unwrap();
    let calls = Regex::new(r"(?ms)^(reg|pq) '(.*?)'$").unwrap();
    let mut counts = (0, 0);
    for call in calls.captures_iter(&script) {
        let body = serde_json::from_str(&call[2]).unwrap();
        if &call[1] == "reg" {
            register(server, body).await;
            counts.0 += 1;
        } else {
            create_query(server, body).await;
            counts.1 += 1;
        }
    }
    assert_eq!(counts, (13, 7));
    for i in 1..=20 {
        let name = format!("big-{i}");
        let service = json!({"ID": name, "Service": "big", "Port": 6000 + i});
        let body = json!({"Node": name, "Address": format!("10.9.2.{i}"), "Service": service});
        register(server, body).await;
    }
    let meta = json!({"consul-network-segment": "", "consul-version": "2.1.1"});
    let agent = json!({"Node": "client-1", "Address": "10.89.240.31", "NodeMeta": meta});
    register(server, agent).await;
}

pub fn client() -> SocketAddr {
    "127.0.0.1:40000".parse().unwrap()
}

/// The bytes of a query of `kind`, the same each time; its labels may be any text.
pub fn query(name: &str, kind: RecordType) -> Vec<u8> {
    let mut name = Name::from_labels(name.split('.').map(str::as_bytes)).unwrap();
    name.set_fqdn(true);
    let mut m = Message::query();
    m.metadata.id = 0x1234;
    m.add_query(Query::query(name, kind));
    m.to_vec().unwrap()
}

/// The answer over TCP to a query of `kind`; its labels may be any text.
pub async fn ask(dns: &Dns, name: &str, kind: RecordType) -> Message {
    ask_as(client(), dns, name, kind).await
}

/// [`ask`] of another client.
pub async fn ask_as(client: SocketAddr, dns: &Dns, name: &str, kind: RecordType) -> Message {
    let reply = dns.answer(&query(name, kind), client, true).await;
    Message::from_vec(&reply.unwrap()).unwrap()
}

/// The code of the answer, and the data of its records, sorted.
pub async fn data(dns: &Dns, name: &str, kind: RecordType) -> (ResponseCode, Vec<String>) {
    let m = ask(dns, name, kind).await;
    let mut data: Vec<_> = m.answers.iter().map(|r| r.data.to_string()).collect();
    data.sort();
    (m.metadata.response_code, data)
}
