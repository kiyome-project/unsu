use std::io;
use std::sync::Mutex as StdMutex;

use kiyome_rpc::{Net, Router, SessionConfig, serve_session};
use kiyome_testkit::{SeededRng, SeqIdGen};
use tokio::io::{AsyncReadExt as _, DuplexStream};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;
use unsu_checks::{Answer, Fixed, Plan};
use unsu_config::{Source as From, Sources, load};
use unsu_rpc::FORWARDED;
use unsu_structs::{
    IndexedHealthChecks, IndexedNodeServiceList, Node, NodeService, NodeServiceList,
    ServiceDefinition,
};

use super::*;
use crate::Saved;
use crate::client::Client;
use crate::local::tests::{ALL, HASHES, at, check, own, service};
use crate::servers::Servers;

mod crash;

const S: Duration = Duration::from_secs(1);
/// Longer than any time between two full syncs.
const FULL: Duration = Duration::from_secs(125);

const NODE_READ: &str = "Catalog.NodeServiceList";
const CHECK_READ: &str = "Health.NodeChecks";

/// Follows the paused clock of tokio.
#[derive(Debug)]
pub(crate) struct TestClock(pub(crate) Instant);

impl kiyome_core::Clock for TestClock {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::constant(1_798_625_000, 0) + self.monotonic()
    }

    fn monotonic(&self) -> Duration {
        self.0.elapsed()
    }

    fn sleep(&self, d: Duration) -> kiyome_core::Sleep {
        Box::pin(sleep(d))
    }
}

type Reply = Result<Vec<u8>, String>;

/// What a server does with a call, instead of what it should.
type Fault = Box<dyn FnMut(&str, &[u8]) -> Option<Reply> + Send>;

/// The catalog of the node `n1`, and the server that has it.
#[derive(Default)]
struct Catalog {
    node: Option<Node>,
    services: BTreeMap<String, NodeService>,
    checks: BTreeMap<String, HealthCheck>,
    fault: Option<Fault>,
    /// Whether a write that fails by it is done all the same.
    is_done: bool,
    /// The writes that were tried: what they are about.
    writes: Vec<String>,
    /// The reads: whether they were stale.
    reads: Vec<bool>,
    /// The checks of other nodes, and their index.
    others: BTreeMap<String, (u64, Vec<HealthCheck>)>,
    /// The questions about them: the node, or the node and the index from which it waits.
    asked: Vec<(String, Option<u64>)>,
    /// How long each call takes.
    takes: Duration,
}

impl Catalog {
    fn call(&mut self, method: &str, body: &[u8]) -> Reply {
        let text = match method {
            NODE_READ => {
                let read: NodeSpecificRequest = kiyome_codec::from_slice(body).unwrap();
                self.reads.push(read.allow_stale);
                assert_eq!(read.allow_stale, read.max_stale_duration == 2_000_000_000);
                None
            }
            CHECK_READ => None,
            "Catalog.Register" => {
                let r: RegisterRequest = kiyome_codec::from_slice(body).unwrap();
                let checks = r.checks.iter().flatten().chain(r.check.as_deref());
                let checks: Vec<_> = checks.map(|c| c.check_id.clone()).collect();
                let service = r.service.as_ref().map_or("-", |s| &s.id);
                let token = if r.token.is_empty() {
                    String::new()
                } else {
                    format!(" with {}", r.token)
                };
                let node = if r.skip_node_update { "" } else { " node" };
                Some(format!("put {service} {checks:?}{token}{node}"))
            }
            "Catalog.Deregister" => {
                let r: DeregisterRequest = kiyome_codec::from_slice(body).unwrap();
                Some(format!("drop {:?} {:?}", r.service_id, r.check_id))
            }
            _ => panic!("{method}"),
        };
        self.writes.extend(text);
        if let Some(fault) = &mut self.fault
            && let Some(reply) = fault(method, body)
        {
            if self.is_done && !matches!(method, NODE_READ | CHECK_READ) {
                self.does(method, body);
            }
            return reply;
        }
        Ok(self.does(method, body))
    }

    fn does(&mut self, method: &str, body: &[u8]) -> Vec<u8> {
        match method {
            NODE_READ => {
                let services = self.services.values().cloned().collect();
                let list = IndexedNodeServiceList {
                    known_leader: true,
                    node_services: NodeServiceList {
                        node: self.node.clone().map(Box::new),
                        services: Some(services),
                    },
                    ..IndexedNodeServiceList::default()
                };
                kiyome_codec::to_vec(&list).unwrap()
            }
            CHECK_READ => {
                let checks = IndexedHealthChecks {
                    known_leader: true,
                    health_checks: Some(self.checks.values().cloned().collect()),
                    ..IndexedHealthChecks::default()
                };
                kiyome_codec::to_vec(&checks).unwrap()
            }
            "Catalog.Register" => {
                self.register(kiyome_codec::from_slice(body).unwrap());
                vec![0xc0]
            }
            _ => {
                let r: DeregisterRequest = kiyome_codec::from_slice(body).unwrap();
                if r.service_id.is_empty() {
                    self.checks.remove(&r.check_id);
                } else {
                    self.services.remove(&r.service_id);
                    self.checks.retain(|_, c| c.service_id != r.service_id);
                }
                vec![0xc0]
            }
        }
    }

    fn register(&mut self, r: RegisterRequest) {
        if self.node.is_none() || !r.skip_node_update {
            self.node = Some(Node {
                id: r.id,
                node: r.node,
                address: r.address,
                meta: r.node_meta,
                tagged_addresses: r.tagged_addresses,
                ..Node::default()
            });
        }
        if let Some(s) = r.service {
            self.services.insert(s.id.clone(), *s);
        }
        let checks = r.checks.into_iter().flatten();
        for c in checks.chain(r.check.map(|c| *c)) {
            self.checks.insert(c.check_id.clone(), c);
        }
    }

    fn ids(&self) -> Vec<&str> {
        let services = self.services.keys().map(String::as_str);
        services
            .chain(self.checks.keys().map(String::as_str))
            .collect()
    }
}

/// A server with a [`Catalog`], and the network to it.
#[derive(Clone, Default)]
struct Stub(Arc<StdMutex<Catalog>>);

impl Stub {
    fn at<T>(&self, look: impl FnOnce(&mut Catalog) -> T) -> T {
        look(&mut self.0.lock().unwrap())
    }

    fn writes(&self) -> Vec<String> {
        self.at(|c| std::mem::take(&mut c.writes))
    }

    /// Has the server fail by `fault`.
    fn fails(&self, fault: impl FnMut(&str, &[u8]) -> Option<Reply> + Send + 'static) {
        self.at(|c| c.fault = Some(Box::new(fault)));
    }

    fn heals(&self) {
        self.at(|c| c.fault = None);
    }

    /// The service `id` and the check `<id>-c` of somebody else on this node.
    fn foreign(&self, id: &str) {
        self.at(|c| {
            let s = NodeService {
                id: id.into(),
                service: id.into(),
                ..NodeService::default()
            };
            c.services.insert(id.into(), s);
            let check = format!("{id}-c");
            let h = HealthCheck {
                node: "n1".into(),
                check_id: check.clone(),
                service_id: id.into(),
                ..HealthCheck::default()
            };
            c.checks.insert(check, h);
        });
    }
}

impl Stub {
    /// The answer for another node, which waits for a new index if it has to.
    async fn other(&self, method: &str, r: NodeSpecificRequest) -> Reply {
        assert!(r.allow_stale && r.max_stale_duration == 15_000_000_000);
        assert_eq!(r.datacenter, "dc1");
        let services = method != CHECK_READ;
        let index = (!services).then_some(r.min_query_index);
        self.at(|c| c.asked.push((r.node.clone(), index)));
        let end = Instant::now() + Duration::from_nanos(r.max_query_time.unsigned_abs());
        loop {
            if self.at(|c| c.fault.is_some()) {
                return Err("No cluster leader".to_owned());
            }
            let found = self.at(|c| c.others.get(&r.node).cloned());
            let is_there = found.is_some();
            let (index, checks) = found.unwrap_or((1, Vec::new()));
            if services {
                let all = unsu_structs::IndexedNodeServices {
                    node_services: is_there.then(Box::default),
                    ..unsu_structs::IndexedNodeServices::default()
                };
                return Ok(kiyome_codec::to_vec(&all).unwrap());
            }
            if index != r.min_query_index || Instant::now() >= end {
                let checks = IndexedHealthChecks {
                    known_leader: true,
                    index,
                    health_checks: Some(checks),
                    ..IndexedHealthChecks::default()
                };
                return Ok(kiyome_codec::to_vec(&checks).unwrap());
            }
            sleep(S / 20).await;
        }
    }

    /// Another node with one check of its own.
    fn node_is(&self, node: &str, index: u64, status: &str) {
        let check = HealthCheck {
            check_id: "serfHealth".to_owned(),
            name: "serf".to_owned(),
            status: status.to_owned(),
            ..HealthCheck::default()
        };
        self.at(|c| c.others.insert(node.to_owned(), (index, vec![check])));
    }
}

impl Router for Stub {
    async fn call(&self, method: String, body: Vec<u8>, _: SocketAddr) -> kiyome_rpc::Reply {
        sleep(self.at(|c| c.takes)).await;
        if matches!(&*method, CHECK_READ | "Catalog.NodeServices") {
            let r: NodeSpecificRequest = kiyome_codec::from_slice(&body).unwrap();
            if r.node != "n1" {
                return self.other(&method, r).await.map_err(Into::into);
            }
        }
        self.at(|c| c.call(&method, &body)).map_err(Into::into)
    }
}

impl Net for Stub {
    type Stream = DuplexStream;
    type Listener = ();

    async fn accept(&self, (): &()) -> io::Result<(DuplexStream, SocketAddr)> {
        std::future::pending().await
    }

    async fn connect(&self, _: &str) -> io::Result<DuplexStream> {
        tokio::task::yield_now().await;
        let (near, mut far) = tokio::io::duplex(1 << 20);
        let stub = self.clone();
        tokio::spawn(async move {
            let peer = SocketAddr::from(([10, 0, 0, 1], 1));
            // rpc.md §1
            assert_eq!(far.read_u8().await.unwrap(), 0x04);
            let _ = serve_session(Box::new(far), peer, stub, SessionConfig::default()).await;
        });
        Ok(near)
    }
}

/// A store in memory: the check of each commit that was made, by ID, or why there is none.
#[derive(Default)]
struct Memory {
    commits: StdMutex<Vec<(Vec<String>, bool)>>,
    full: std::sync::atomic::AtomicBool,
    /// The checks that it has at the start.
    saved: StdMutex<Vec<Check>>,
}

impl Store for Memory {
    fn load(&self, _: Now) -> Result<Saved, StoreError> {
        Ok(Saved {
            checks: std::mem::take(&mut self.saved.lock().unwrap()),
            ..Saved::default()
        })
    }

    fn commit(&self, change: &Change, synced: bool) -> Result<(), StoreError> {
        if self.full.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(StoreError::Stopped);
        }
        let ids = change.services.keys().chain(change.checks.keys());
        let mut commits = self.commits.lock().unwrap();
        commits.push((ids.cloned().collect(), synced));
        Ok(())
    }
}

impl Memory {
    fn took(&self) -> Vec<(Vec<String>, bool)> {
        std::mem::take(&mut self.commits.lock().unwrap())
    }
}

fn config(hcl: &str) -> Arc<Config> {
    let mut sources = Sources::default();
    sources.sources.push(From::Hcl(format!(
        "data_dir = \"/unused\"\nbind_addr = \"10.0.0.1\"\nnode_name = \"n1\"\n{hcl}"
    )));
    Arc::new(load(&sources).unwrap().config)
}

struct Set<S = Memory> {
    agent: Agent,
    stub: Stub,
    servers: Arc<Servers>,
    store: Arc<S>,
    runs: Arc<Fixed>,
}

/// A client agent of a server with `stub`.
async fn agent_of(stub: Stub, hcl: &str) -> Set {
    agent_with(stub, hcl, Vec::new()).await.unwrap()
}

/// The same with `definitions` of its files.
async fn agent_with(
    stub: Stub,
    hcl: &str,
    definitions: Vec<Definition>,
) -> Result<Set, ChangeError> {
    let store = Memory::default();
    start(stub, store, hcl, definitions, |_| Answer::Never).await
}

/// An agent with `checks` in its store, whose runs answer as `script` says.
async fn agent_that_runs(
    checks: Vec<Check>,
    hcl: &str,
    script: impl FnMut(&Plan) -> Answer + Send + 'static,
) -> Set {
    let store = Memory {
        saved: StdMutex::new(checks),
        ..Memory::default()
    };
    let set = start(Stub::default(), store, hcl, Vec::new(), script);
    set.await.unwrap()
}

async fn start<S: Store + 'static>(
    stub: Stub,
    store: S,
    hcl: &str,
    definitions: Vec<Definition>,
    script: impl FnMut(&Plan) -> Answer + Send + 'static,
) -> Result<Set<S>, ChangeError> {
    let cfg = config(hcl);
    let servers = Arc::new(Servers::fixed(vec!["a".to_owned()]));
    let client = Client::new(stub.clone(), Arc::clone(&cfg), None, Arc::clone(&servers));
    let env = Env::new(
        Arc::new(TestClock(Instant::now())),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    let own = Own::new(&cfg, 0xaa);
    let store = Arc::new(store);
    let runs = Arc::new(Fixed::new(env.clone(), script));
    let agent = Agent::start(
        client.into(),
        Arc::clone(&store) as Arc<dyn Store>,
        definitions
            .into_iter()
            .map(|def| InFile {
                file: "a".to_owned(),
                def,
            })
            .collect(),
        (cfg, own),
        Gossip::default(),
        (Arc::clone(&runs) as Arc<dyn Runs>, Places::new(1024)),
        env,
    );
    Ok(Set {
        agent: agent.await?,
        stub,
        servers,
        store,
        runs,
    })
}

/// The same, once its node is in the catalog.
async fn agent(hcl: &str) -> Set {
    let set = agent_of(Stub::default(), hcl).await;
    sleep(S).await;
    assert_eq!(set.stub.writes(), ["put - [] node"]);
    set
}

impl<S> Set<S> {
    async fn put(&self, def: ServiceDefinition) {
        self.agent.register(def.into(), false).await.unwrap();
    }

    async fn beat(&self, check: &str, status: Status, output: &str) {
        let beat = self.agent.update_check(check, status, output);
        beat.await.unwrap();
    }
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_change_is_in_the_catalog_at_once() {
    let set = agent("").await;
    set.put(service("web", "web", &["c1", "c2"])).await;
    set.agent.register(check("own", ""), false).await.unwrap();
    // One request for a service with its checks (agent.md §2.1).
    sleep(S).await;
    assert_eq!(
        set.stub.writes(),
        [r#"put web ["c1", "c2"]"#, r#"put - ["own"]"#]
    );
    set.beat("c1", Status::Passing, "ok").await;
    sleep(S).await;
    assert_eq!(set.stub.writes(), [r#"put web ["c1"]"#]);
    assert_eq!(set.stub.at(|c| c.checks["c1"].status.clone()), "passing");
    set.agent
        .maintenance(Some("web"), None, true)
        .await
        .unwrap();
    set.agent.deregister_check("own").await.unwrap();
    sleep(S).await;
    let ids = ["web", "_service_maintenance:web", "c1", "c2"];
    assert_eq!(set.stub.at(|c| c.ids().join(" ")), ids.join(" "));
    set.agent.deregister("web").await.unwrap();
    sleep(S).await;
    assert!(set.stub.at(|c| c.ids().is_empty()));
    let counts = set.agent.counts();
    assert_eq!(counts["services"], "0");
    set.agent.shutdown().await;
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn changes_during_a_sync_wait_for_one_more() {
    let set = agent("").await;
    set.stub.at(|c| c.takes = S);
    set.stub.at(|c| c.reads.clear());
    set.put(service("s0", "web", &[])).await;
    sleep(S / 2).await;
    for i in 1..20 {
        set.put(service(&format!("s{i}"), "web", &[])).await;
    }
    sleep(S * 30).await;
    assert_eq!(set.stub.at(|c| c.services.len()), 20);
    // The third is for the last of them, if a write was under way as it came.
    assert!(set.stub.at(|c| c.reads.len()) <= 3);
    assert_eq!(set.stub.writes().len(), 20);
}

// req: AE-001, AE-003
#[tokio::test(start_paused = true)]
async fn the_full_sync_brings_back_and_clears_away() {
    let set = agent("").await;
    set.put(service("web", "web", &["c1"])).await;
    sleep(S).await;
    set.stub.writes();
    set.stub.at(|c| {
        c.services.clear();
        c.checks.clear();
    });
    set.stub.foreign("other");
    // The servers have these (agent.md §3).
    set.stub.foreign("consul");
    set.stub.at(|c| {
        let mut health = c.checks.remove("consul-c").unwrap();
        (health.check_id, health.service_id) = ("serfHealth".into(), String::new());
        c.checks.insert("serfHealth".into(), health);
        c.reads.clear();
    });
    sleep(FULL).await;
    let ids = set.stub.at(|c| c.ids().join(" "));
    assert_eq!(ids, "consul web c1 serfHealth");
    // Long after the last write any server may answer, but for a removal the leader has to.
    assert_eq!(
        set.stub.at(|c| std::mem::take(&mut c.reads))[..2],
        [true, false]
    );
    // As it has to soon after a write (LAGS).
    set.put(service("web2", "web", &[])).await;
    sleep(S).await;
    set.stub.at(|c| c.reads.clear());
    set.agent.deregister("web2").await.unwrap();
    sleep(S).await;
    assert!(set.stub.at(|c| c.reads.iter().all(|stale| !stale)));
}

/// A reply of `method` that is `body`.
fn only(method: &'static str, body: Reply) -> impl FnMut(&str, &[u8]) -> Option<Reply> {
    move |m, _| (m == method).then(|| body.clone())
}

// req: AE-003
#[tokio::test(start_paused = true)]
async fn an_unread_catalog_removes_nothing() {
    let empty = |known_leader| {
        let list = IndexedNodeServiceList {
            known_leader,
            ..IndexedNodeServiceList::default()
        };
        kiyome_codec::to_vec(&list).unwrap()
    };
    let checks = |known_leader| {
        let list = IndexedHealthChecks {
            known_leader,
            ..IndexedHealthChecks::default()
        };
        kiyome_codec::to_vec(&list).unwrap()
    };
    let cut = |mut body: Vec<u8>| {
        body.truncate(body.len() / 2);
        body
    };
    for (method, reply) in [
        (NODE_READ, Err("no".to_owned())),
        (CHECK_READ, Err("no".to_owned())),
        (NODE_READ, Err(NO_LEADER.to_owned())),
        (CHECK_READ, Err(NO_LEADER.to_owned())),
        // A server that has just started.
        (NODE_READ, Ok(empty(false))),
        (CHECK_READ, Ok(checks(false))),
        // The checks of a node that is not there: it came in between.
        (NODE_READ, Ok(empty(true))),
        (NODE_READ, Ok(cut(empty(true)))),
        (CHECK_READ, Ok(cut(checks(true)))),
        // A text of 4 GiB, more than a reply may have.
        (NODE_READ, Ok(vec![0xdb, 0xff, 0xff, 0xff, 0xff])),
        (CHECK_READ, Ok(vec![0xdb, 0xff, 0xff, 0xff, 0xff])),
        (NODE_READ, Ok(vec![0x80])),
        (CHECK_READ, Ok(vec![0x80])),
    ] {
        let stub = Stub::default();
        stub.foreign("other");
        let node = Node {
            node: "n1".into(),
            ..Node::default()
        };
        stub.at(|c| c.node = Some(node));
        let what = format!("{method} {:.40}", format!("{reply:?}"));
        stub.fails(only(method, reply));
        let set = agent_of(stub, "").await;
        set.put(service("web", "web", &[])).await;
        sleep(FULL).await;
        assert_eq!(set.stub.writes(), Vec::<String>::new(), "{what}");
        assert_eq!(set.stub.at(|c| c.ids().join(" ")), "other other-c");
        // At most 30 s after it can be read.
        set.stub.heals();
        sleep(S * 31).await;
        assert_eq!(set.stub.at(|c| c.ids().join(" ")), "web", "{what}");
    }
}

/// The answer to [`NODE_READ`] for a node that is not there.
fn no_node() -> Vec<u8> {
    let list = IndexedNodeServiceList {
        known_leader: true,
        ..IndexedNodeServiceList::default()
    };
    kiyome_codec::to_vec(&list).unwrap()
}

/// The leader registers the node, without its meta, between the answers of the first sync, as it does
/// with a server that has just joined (`agent.md` §13.2).
// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_node_that_comes_between_two_answers() {
    let stub = Stub::default();
    stub.foreign("other");
    let node = Node {
        node: "n1".into(),
        ..Node::default()
    };
    stub.at(|c| c.node = Some(node));
    let mut first = Some(Ok(no_node()));
    stub.fails(move |m, _| if m == NODE_READ { first.take() } else { None });
    let set = agent_of(stub, "node_meta { rack = \"r1\" }").await;
    sleep(S).await;
    let meta = set.stub.at(|c| c.node.clone().unwrap().meta.unwrap());
    assert_eq!(meta["rack"], "r1");
    assert_eq!(set.stub.at(|c| c.ids().join(" ")), "");
}

/// Then the sync has failed, and nothing was written.
// req: AE-001, AE-003
#[tokio::test(start_paused = true)]
async fn answers_that_never_fit_are_asked_for_three_times() {
    let stub = Stub::default();
    stub.foreign("other");
    stub.fails(only(NODE_READ, Ok(no_node())));
    let set = agent_of(stub, "").await;
    let asked = || set.stub.at(|c| c.reads.len());
    // 200 ms apart.
    sleep(S / 10).await;
    assert_eq!(asked(), 1);
    sleep(S).await;
    assert_eq!(asked(), 3);
    // agent.md §8.3: 15 to 30 s.
    sleep(S * 13).await;
    assert_eq!(asked(), 3);
    sleep(S * 17).await;
    assert_eq!(asked(), 6);
    assert_eq!(set.stub.writes(), Vec::<String>::new());
    // Another reason asks once.
    set.stub.fails(only(NODE_READ, Err("no".to_owned())));
    sleep(S * 31).await;
    assert!(asked() <= 8, "{}", asked());
}

// req: AE-002, AE-003
#[tokio::test(start_paused = true)]
async fn nothing_is_removed_before_the_files_are_read() {
    let stub = Stub::default();
    stub.foreign("web");
    let bad = service("", "", &[]);
    let set = agent_with(stub.clone(), "", vec![bad.into()]).await;
    assert!(matches!(set.err(), Some(ChangeError::Refused(_))));
    sleep(FULL).await;
    assert!(stub.at(|c| c.reads.is_empty()));
    let web = service("web", "web", &["web-c"]);
    let set = agent_with(stub, "", vec![web.into()]).await.unwrap();
    sleep(FULL).await;
    let writes = set.stub.writes();
    assert!(!writes.iter().any(|w| w.starts_with("drop")), "{writes:?}");
    assert_eq!(set.stub.at(|c| c.ids().join(" ")), "web web-c");
}

// req: AE-003
#[tokio::test(start_paused = true)]
async fn what_was_registered_since_the_look_stays() {
    let set = agent("").await;
    set.stub.foreign("a");
    set.stub.foreign("b");
    // The removal of `a` waits, and meanwhile this agent gets `b`.
    let agent = set.agent.clone();
    let mut first = true;
    set.stub.fails(move |method, _| {
        if method == "Catalog.Deregister" && std::mem::take(&mut first) {
            let agent = agent.clone();
            tokio::spawn(async move {
                let b = service("b", "b", &[]);
                agent.register(b.into(), false).await.unwrap();
            });
        }
        None
    });
    set.stub.at(|c| c.takes = S / 10);
    set.put(service("web", "web", &[])).await;
    sleep(S * 3).await;
    let writes = set.stub.writes();
    assert!(!writes.contains(&r#"drop "b" """#.to_owned()), "{writes:?}");
    assert!(writes.contains(&r#"drop "a" """#.to_owned()), "{writes:?}");
    assert_eq!(set.stub.at(|c| c.ids().join(" ")), "b web");
}

// req: AE-003, AGT-004
#[tokio::test(start_paused = true)]
async fn an_old_look_removes_nothing_from_the_next_owner_of_the_name() {
    let set = agent("").await;
    set.put(service("web", "web", &[])).await;
    sleep(S).await;
    set.stub.foreign("a");
    set.stub.foreign("b");
    set.stub.writes();
    let stub = set.stub.clone();
    // The first removal takes long, and then the node is another agent's.
    set.stub.at(|c| c.takes = LOOK_LASTS + S);
    set.stub.fails(move |method, _| {
        if method == "Catalog.Deregister" {
            let stub = stub.clone();
            tokio::spawn(async move {
                stub.at(|c| c.node.as_mut().unwrap().id = "bb".into());
            });
        }
        None
    });
    set.put(service("web2", "web", &[])).await;
    sleep(S * 60).await;
    let writes = set.stub.writes();
    let drops = writes.iter().filter(|w| w.starts_with("drop"));
    assert_eq!(drops.count(), 1, "{writes:?}");
    assert!(set.stub.at(|c| c.services.contains_key("b")));
}

// req: AE-003, AGT-004
#[tokio::test(start_paused = true)]
async fn a_node_of_another_agent_keeps_its_entries() {
    let stub = Stub::default();
    stub.foreign("other");
    let node = Node {
        id: "bb".into(),
        node: "n1".into(),
        ..Node::default()
    };
    stub.at(|c| c.node = Some(node));
    // server.md §5.6: the leader refuses as long as the other one is alive.
    stub.fails(only(
        "Catalog.Register",
        Err("node name n1 is reserved".into()),
    ));
    let set = agent_of(stub, "").await;
    set.put(service("web", "web", &[])).await;
    sleep(S * 300).await;
    let writes = set.stub.writes();
    assert!(writes.iter().all(|w| w == "put - [] node"), "{writes:?}");
    // agent.md §8.3: every 15 to 30 s, and at each change
    assert!((10..=22).contains(&writes.len()), "{}", writes.len());
    assert_eq!(set.stub.at(|c| c.ids().join(" ")), "other other-c");
    // Once the name is free, all is there soon.
    set.stub.heals();
    sleep(S * 31).await;
    assert_eq!(set.stub.at(|c| c.ids().join(" ")), "web");
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_refused_entry_waits_alone() {
    let set = agent("").await;
    set.stub.fails(|method, body| {
        let of = |r: RegisterRequest| r.service.is_some_and(|s| s.id == "bad");
        let bad = method == "Catalog.Register" && of(kiyome_codec::from_slice(body).unwrap());
        bad.then(|| Err("no".to_owned()))
    });
    set.put(service("bad", "web", &[])).await;
    set.put(service("good", "web", &[])).await;
    sleep(S).await;
    assert_eq!(set.stub.at(|c| c.ids().join(" ")), "good");
    set.stub.writes();
    // The next changes are no reason to ask again.
    for i in 0..10 {
        set.put(service(&format!("s{i}"), "web", &[])).await;
        sleep(S).await;
    }
    let bad = "put bad []".to_owned();
    assert!(!set.stub.writes().contains(&bad));
    // agent.md §8.3
    sleep(S * 300).await;
    let tries = set.stub.writes();
    assert!((10..=20).contains(&tries.len()), "{tries:?}");
    assert!(tries.iter().all(|w| *w == bad), "{tries:?}");
    // But a new definition of it is one.
    let other = ServiceDefinition {
        port: 80,
        ..service("bad", "web", &[])
    };
    set.put(other).await;
    sleep(S / 10).await;
    assert_eq!(set.stub.writes(), [bad]);
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_refused_service_waits_though_its_check_flaps() {
    let set = agent("").await;
    // Once the service is there without its last port, its check is in some of the tries only.
    for is_there in [false, true] {
        set.stub.heals();
        if is_there {
            sleep(S * 31).await;
            set.stub
                .fails(only("Catalog.Register", Err("no".to_owned())));
            let other = ServiceDefinition {
                port: 80,
                ..service("bad", "web", &["c"])
            };
            set.put(other).await;
        } else {
            set.stub
                .fails(only("Catalog.Register", Err("no".to_owned())));
            set.put(service("bad", "web", &["c"])).await;
        }
        sleep(S).await;
        set.stub.writes();
        for i in 0..120 {
            let status = [Status::Passing, Status::Critical][i % 2];
            set.beat("c", status, "").await;
            sleep(S).await;
        }
        // agent.md §8.3
        let tries = set.stub.writes();
        assert!((3..=8).contains(&tries.len()), "{tries:?}");
    }
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_refused_check_waits_though_it_flaps() {
    let set = agent("").await;
    set.put(service("web", "web", &["c"])).await;
    sleep(S).await;
    set.stub
        .fails(only("Catalog.Register", Err("no".to_owned())));
    set.stub.writes();
    // At each second beat nothing differs from the catalog.
    for i in 0..120 {
        let status = [Status::Passing, Status::Critical][i % 2];
        set.beat("c", status, "").await;
        sleep(S).await;
    }
    // agent.md §8.3
    let tries = set.stub.writes();
    assert!((3..=8).contains(&tries.len()), "{tries:?}");
    set.stub.heals();
    set.beat("c", Status::Passing, "").await;
    // Before its TTL is over.
    sleep(S * 59 / 2).await;
    assert_eq!(set.stub.writes(), ["put web [\"c\"]"]);
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_new_token_is_tried_at_once() {
    let set = agent("").await;
    set.stub.fails(|method, body| {
        let read = kiyome_codec::from_slice::<RegisterRequest>;
        let wrong = method == "Catalog.Register" && read(body).unwrap().token != "right";
        wrong.then(|| Err("no".to_owned()))
    });
    for token in ["wrong", "right"] {
        let web = ServiceDefinition {
            token: token.into(),
            ..service("web", "web", &[])
        };
        set.put(web).await;
        let mut own = check("own", "");
        if let Definition::Check(own) = &mut own {
            own.token = token.into();
        }
        set.agent.register(own, false).await.unwrap();
        sleep(S / 10).await;
        let ids = set.stub.at(|c| c.ids().join(" "));
        assert_eq!(ids, if token == "right" { "web own" } else { "" });
    }
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_server_that_lags_does_not_bring_old_tags_back() {
    let tagged = |tag: &str| Some(vec![tag.to_owned()]);
    // Whether the agent has seen the new tags already.
    for is_known in [false, true] {
        let set = agent("").await;
        let web = ServiceDefinition {
            tags: tagged("old"),
            enable_tag_override: true,
            ..service("web", "web", &["c"])
        };
        set.put(web).await;
        sleep(S).await;
        let lags = set.stub.at(|c| IndexedNodeServiceList {
            known_leader: true,
            node_services: NodeServiceList {
                node: c.node.clone().map(Box::new),
                services: Some(c.services.values().cloned().collect()),
            },
            ..IndexedNodeServiceList::default()
        });
        let lags = kiyome_codec::to_vec(&lags).unwrap();
        set.stub
            .at(|c| c.services.get_mut("web").unwrap().tags = tagged("operator"));
        sleep(if is_known { FULL } else { LAGS + S }).await;
        set.stub.fails(move |method, body| {
            let read = kiyome_codec::from_slice::<NodeSpecificRequest>;
            let stale = method == NODE_READ && read(body).unwrap().allow_stale;
            stale.then(|| Ok(lags.clone()))
        });
        set.beat("c", Status::Passing, "").await;
        sleep(S).await;
        let there =
            |c: &mut Catalog| (c.services["web"].tags.clone(), c.checks["c"].status.clone());
        assert_eq!(set.stub.at(there), (tagged("operator"), "passing".into()));
        // Nor does the agent show them.
        sleep(FULL).await;
        let local = set.agent.local();
        assert_eq!(
            local.service("web").unwrap().service.tags,
            tagged("operator")
        );
        assert_eq!(set.stub.at(there).0, tagged("operator"));
    }
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_refused_node_holds_up_the_other_refusals() {
    let set = agent("").await;
    set.stub
        .fails(only("Catalog.Register", Err("no".to_owned())));
    set.put(service("bad", "web", &[])).await;
    sleep(S).await;
    // Now the node itself is due, and the server takes nothing.
    set.stub.at(|c| c.node.as_mut().unwrap().meta = None);
    set.stub.at(|c| c.reads.clear());
    sleep(S * 60).await;
    let reads = set.stub.at(|c| c.reads.len());
    assert!((2..=5).contains(&reads), "{reads}");
    // agent.md §8.3
    let writes = set.stub.writes();
    let node = writes.iter().filter(|w| w.ends_with(" node")).count();
    assert_eq!(node + 1, writes.len(), "{writes:?}");
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn ten_minutes_without_a_server() {
    let set = agent("").await;
    set.stub.at(|c| c.reads.clear());
    set.servers.set(Vec::new(), None, &SeededRng::new(1));
    for i in 0..3 {
        set.put(service(&format!("s{i}"), "web", &["c"])).await;
        sleep(S * 200).await;
    }
    assert_eq!(set.stub.writes(), Vec::<String>::new());
    assert!(set.stub.at(|c| c.reads.is_empty()));
    set.servers
        .set(vec!["a".to_owned()], None, &SeededRng::new(1));
    // agent.md §2.3: not all agents in the same moment.
    sleep(S * 9 / 10).await;
    assert_eq!(set.stub.at(|c| c.services.len()), 0);
    sleep(S * 32 / 10).await;
    assert_eq!(set.stub.at(|c| c.services.len()), 3);
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn no_leader_ends_the_sync() {
    for error in [NO_LEADER, NO_COMMIT] {
        let set = agent("").await;
        let error = format!("{FORWARDED}{error}");
        let refused = move |method: &str, _: &[u8]| {
            (method == "Catalog.Register").then(|| Err(error.clone()))
        };
        set.stub.fails(refused);
        for i in 0..5 {
            set.put(service(&format!("s{i}"), "web", &[])).await;
        }
        sleep(S).await;
        set.stub.writes();
        // agent.md §8.3: the next sync comes after 15 to 30 s, and one entry says it for all.
        sleep(S * 30).await;
        let tries = set.stub.writes();
        assert!((1..=2).contains(&tries.len()), "{tries:?}");
        set.stub.heals();
        sleep(S * 31).await;
        assert_eq!(set.stub.at(|c| c.services.len()), 5);
    }
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn an_output_waits_and_a_status_does_not() {
    for (hcl, most) in [
        ("check_update_interval = \"60s\"", 10),
        ("check_update_interval = \"0s\"", 300),
    ] {
        let set = agent(hcl).await;
        set.put(service("web", "web", &["c"])).await;
        set.beat("c", Status::Passing, "0").await;
        sleep(S).await;
        set.stub.writes();
        for i in 1..=300 {
            set.beat("c", Status::Passing, &i.to_string()).await;
            sleep(S).await;
        }
        let writes = set.stub.writes().len();
        // agent.md §2.2: each waits half the interval to one and a half.
        assert!(writes <= most && writes >= most / 3, "{hcl}: {writes}");
        set.beat("c", Status::Critical, "down").await;
        sleep(S / 2).await;
        let there = |c: &mut Catalog| (c.checks["c"].status.clone(), c.checks["c"].output.clone());
        assert_eq!(set.stub.at(there), ("critical".into(), "down".into()));
    }
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn too_large_a_registration_is_split() {
    let set = agent("").await;
    set.stub.fails(|method, body| {
        let many = |r: RegisterRequest| r.checks.is_some_and(|c| c.len() > 3);
        let many = method == "Catalog.Register" && many(kiyome_codec::from_slice(body).unwrap());
        many.then(|| Err(format!("x: {TOO_MANY_VALUES}")))
    });
    let ids: Vec<String> = (0..10).map(|i| format!("c{i}")).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    set.put(service("web", "web", &ids)).await;
    sleep(S).await;
    assert_eq!(set.stub.at(|c| c.checks.len()), 10);
}

// req: AE-001 (ruling M9-Q14)
#[tokio::test(start_paused = true)]
async fn each_entry_goes_with_its_token() {
    let set = agent("").await;
    let web = ServiceDefinition {
        token: "t-web".into(),
        ..service("web", "web", &["c1"])
    };
    set.put(web).await;
    let mut own = check("c2", "web");
    if let Definition::Check(own) = &mut own {
        own.token = "t-check".into();
    }
    set.agent.register(own, false).await.unwrap();
    // The catalog loses both, so that they are due together.
    sleep(S).await;
    set.stub.at(|c| c.services.clear());
    set.stub.at(|c| c.checks.clear());
    set.stub.writes();
    sleep(FULL).await;
    assert_eq!(
        set.stub.writes(),
        [
            r#"put web ["c2"] with t-check"#,
            r#"put web ["c1"] with t-web"#
        ]
    );
}

// req: AGT-003 (ruling M9-Q7)
#[tokio::test(start_paused = true)]
async fn states_of_checks_are_stored_now_and_then() {
    let set = agent("").await;
    set.put(service("web", "web", &["c"])).await;
    let of = |ids: &[&str], synced| (ids.iter().map(|s| (*s).to_owned()).collect(), synced);
    assert_eq!(set.store.took(), [of(&["web", "c"], true)]);
    set.beat("c", Status::Passing, "ok").await;
    sleep(S * 2).await;
    assert_eq!(set.store.took(), [of(&["c"], false)]);
    // Without news each quarter of the 30 s is enough.
    for _ in 0..60 {
        set.beat("c", Status::Passing, "ok").await;
        sleep(S).await;
    }
    let took = set.store.took();
    assert!((5..=9).contains(&took.len()), "{}", took.len());
    // With news at most each second.
    for i in 0..100 {
        set.beat("c", Status::Passing, &i.to_string()).await;
        sleep(S / 10).await;
    }
    let took = set.store.took().len();
    assert!((9..=12).contains(&took), "{took}");
    // A clean end stores the last beat.
    sleep(S * 2).await;
    set.beat("c", Status::Passing, "99").await;
    set.store.took();
    set.agent.shutdown().await;
    assert_eq!(set.store.took(), [of(&["c"], false)]);
    let late = set.agent.update_check("c", Status::Passing, "").await;
    assert!(matches!(late, Err(ChangeError::Store(StoreError::Stopped))));
    let late = set.agent.deregister("web").await;
    assert!(matches!(late, Err(ChangeError::Store(StoreError::Stopped))));
}

// req: AGT-003
#[tokio::test(start_paused = true)]
async fn a_full_disk_costs_the_change_and_nothing_else() {
    use std::sync::atomic::Ordering::SeqCst;

    let set = agent("").await;
    set.put(service("web", "web", &["c"])).await;
    sleep(S).await;
    set.store.full.store(true, SeqCst);
    let refused = set.agent.register(service("x", "x", &[]).into(), false);
    assert!(refused.await.is_err());
    set.beat("c", Status::Passing, "ok").await;
    sleep(S * 5).await;
    assert!(set.stub.at(|c| c.ids() == ["web", "c"]));
    assert_eq!(set.stub.at(|c| c.checks["c"].status.clone()), "passing");
    set.store.took();
    set.store.full.store(false, SeqCst);
    sleep(S * 2).await;
    // `x` too: the disk may have it, though its commit failed.
    let (ids, synced) = set.store.took().remove(0);
    assert_eq!((ids, synced), (vec!["x".to_owned(), "c".to_owned()], true));
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn a_check_runs_out() {
    let set = agent("").await;
    set.put(service("web", "web", &["c"])).await;
    set.beat("c", Status::Passing, "ok").await;
    sleep(S * 29).await;
    let status = |c: &mut Catalog| c.checks["c"].status.clone();
    assert_eq!(set.stub.at(status), "passing");
    sleep(S * 2).await;
    assert_eq!(set.stub.at(status), "critical");
}

// req: AE-001
#[test]
fn a_larger_pool_syncs_less_often() {
    // agent.md §2.3
    for (alive, want) in [(0, 1), (1, 1), (128, 1), (129, 2), (256, 2), (257, 3)] {
        assert_eq!(spread(alive), want, "{alive}");
    }
}

// req: AE-001
#[tokio::test(start_paused = true)]
async fn an_unknown_entry_is_refused() {
    let set = agent("").await;
    assert!(set.agent.deregister("x").await.is_err());
    assert!(set.agent.deregister_check("x").await.is_err());
    let beat = set.agent.update_check("x", Status::Passing, "");
    assert!(beat.await.is_err());
    set.agent
        .maintenance(None, Some("why"), true)
        .await
        .unwrap();
    sleep(S).await;
    assert_eq!(set.stub.writes(), [r#"put - ["_node_maintenance"]"#]);
}

/// A check that asks something every second.
fn asks(id: &str) -> Definition {
    own(id, "", serde_json::json!({"UDP": "x", "Interval": "1s"}))
}

fn says(status: Status, output: &str) -> Answer {
    let output = output.to_owned();
    Answer::After(Duration::ZERO, unsu_checks::State { status, output })
}

// req: CHK-001 (ruling M11-Q4)
#[tokio::test(start_paused = true)]
async fn no_registration_waits_for_a_run() {
    let set = agent("").await;
    for i in 0..100 {
        let done = set.agent.register(asks(&i.to_string()), false);
        done.await.unwrap();
    }
    set.agent.register(check("ttl", ""), false).await.unwrap();
    sleep(S * 5).await;
    assert_eq!(set.runs.runs().len(), 100);
    assert_eq!(set.agent.counts()["check_monitors"], "100");
    let began = Instant::now();
    set.agent.register(asks("0"), false).await.unwrap();
    set.beat("ttl", Status::Passing, "").await;
    set.agent.deregister_check("1").await.unwrap();
    let beat = set.agent.update_check("2", Status::Passing, "").await;
    // agent.md §4.3
    let text = "CheckID \"2\" does not have associated TTL";
    assert_eq!(beat.unwrap_err().to_string(), text);
    set.agent.shutdown().await;
    assert_eq!(began.elapsed(), Duration::ZERO);
    sleep(S).await;
    let ended = |r: &unsu_checks::Ran| matches!(r.end, unsu_checks::End::Dropped(_));
    assert!(set.runs.runs().iter().all(ended));
}

// req: AGT-003 (ruling M11-Q14)
#[tokio::test(start_paused = true)]
async fn outputs_alone_are_not_stored() {
    let mut n = 0;
    let set = agent_that_runs(Vec::new(), "", move |_| {
        n += 1;
        says(Status::Passing, &n.to_string())
    });
    let set = set.await;
    set.agent.register(asks("c"), false).await.unwrap();
    sleep(S * 3).await;
    let of = |synced| (vec!["c".to_owned()], synced);
    assert_eq!(set.store.took(), [of(true), of(false)]);
    sleep(S * 1000).await;
    // Each waits 2.5 to 7.5 minutes for the catalog.
    let took = set.store.took().len();
    assert!((1..=7).contains(&took), "{took}");
    let output = set.stub.at(|c| c.checks["c"].output.clone());
    assert!(output.parse::<u32>().unwrap() > 100, "{output}");
    // A clean end stores the last.
    sleep(S * 2).await;
    set.store.took();
    set.agent.shutdown().await;
    assert_eq!(set.store.took(), [of(false)]);
}

// req: AE-001 (ruling M11-Q14)
#[tokio::test(start_paused = true)]
async fn the_catalog_follows_without_a_storm() {
    let (ends, mut n) = (Instant::now() + S * 61, 0);
    let set = agent_that_runs(Vec::new(), "", move |_| {
        n += 1;
        let is_up = Instant::now() < ends && n % 2 == 0;
        says(
            if is_up {
                Status::Passing
            } else {
                Status::Critical
            },
            "",
        )
    });
    let set = set.await;
    // An odd number, so that each has another status each time.
    for i in 0..301 {
        let done = set.agent.register(asks(&i.to_string()), false);
        done.await.unwrap();
    }
    sleep(S).await;
    set.stub.at(|c| c.reads.clear());
    sleep(S * 60).await;
    // One read for each sync, as the last write was just now.
    let reads = set.stub.at(|c| c.reads.len());
    assert!((55..=61).contains(&reads), "{reads}");
    sleep(S * 2).await;
    let critical = |c: &mut Catalog| c.checks.values().all(|c| c.status == "critical");
    assert!(set.stub.at(critical));
    // The first change after a rest is there at once.
    set.agent.register(check("ttl", ""), false).await.unwrap();
    sleep(S * 5).await;
    set.beat("ttl", Status::Passing, "").await;
    sleep(S / 20).await;
    assert_eq!(set.stub.at(|c| c.checks["ttl"].status.clone()), "passing");
}

// req: AE-001 (ruling M11-Q14)
#[tokio::test(start_paused = true)]
async fn new_outputs_alone_make_no_storm_either() {
    let mut n = 0;
    let set = agent_that_runs(Vec::new(), "check_update_interval = \"30s\"", move |_| {
        n += 1;
        says(Status::Passing, &n.to_string())
    });
    let set = set.await;
    for i in 0..600 {
        let done = set.agent.register(asks(&i.to_string()), false);
        done.await.unwrap();
    }
    // Each waits 15 to 45 s, so from here on some come due all the time.
    sleep(S * 60).await;
    set.stub.at(|c| c.reads.clear());
    sleep(S * 60).await;
    let reads = set.stub.at(|c| c.reads.len());
    assert!((55..=61).contains(&reads), "{reads}");
}

// req: CHK-001, SEC-005 (rulings M11-Q10 and M11-Q17)
#[tokio::test(start_paused = true)]
async fn an_agent_without_the_key_runs_no_stored_script() {
    let mut old = Local::default();
    let def = serde_json::json!({"ScriptArgs": ["s"], "Interval": "1s", "Status": "passing"});
    let done = old.register(own("s", "", def), false, Source::Api, ALL, at(0));
    done.unwrap();
    let stored = old.check("s").unwrap();
    assert_eq!(stored.status(), Status::Passing);
    for (hcl, runs) in [
        ("", false),
        ("enable_local_script_checks = true", false),
        ("enable_script_checks = true", true),
    ] {
        let stored = vec![stored.clone()];
        let file = tempfile::NamedTempFile::new().unwrap();
        let to = StdMutex::new(file.reopen().unwrap());
        let log = tracing_subscriber::fmt().with_writer(to).finish();
        let log = tracing::subscriber::set_default(log);
        let set = agent_that_runs(stored, hcl, |_| says(Status::Passing, "")).await;
        drop(log);
        let log = std::fs::read_to_string(file.path()).unwrap();
        assert_eq!(
            log.contains("stored checks that are scripts do not run"),
            !runs
        );
        // Never passing, not even at the start.
        let is_passing = set.agent.local().check("s").unwrap().status() == Status::Passing;
        assert_eq!(is_passing, runs);
        sleep(S * 5).await;
        assert_eq!(set.runs.runs().is_empty(), !runs);
        let monitors = usize::from(runs).to_string();
        assert_eq!(set.agent.counts()["check_monitors"], monitors);
        let shown = |c: &mut Catalog| (c.checks["s"].status.clone(), c.checks["s"].output.clone());
        let (status, output) = set.stub.at(shown);
        assert_eq!(status, if runs { "passing" } else { "critical" });
        assert_eq!(output.contains("'enable_script_checks'"), !runs);
        assert_eq!(set.store.took().is_empty(), runs);
    }
}

// req: BQ-3 (ruling: M12-Q7)
#[tokio::test(start_paused = true)]
async fn a_beat_costs_a_waiter_nothing() {
    let set = agent("").await;
    let mut web = service("web", "web", &["c1"]);
    web.tags = Some((0..5000).map(|i| format!("{i:0100}")).collect());
    let before = HASHES.get();
    set.put(web.clone()).await;
    assert_eq!(HASHES.get() - before, 1);
    let hash = set.agent.local().content_hash("Web").unwrap();
    let mut waiters = tokio::task::JoinSet::new();
    for _ in 0..1000 {
        let agent = set.agent.clone();
        waiters.spawn(async move {
            agent.changes_from("Web", hash, 0).await;
            Instant::now()
        });
    }
    for i in 0..1000 {
        set.beat("c1", Status::Passing, &i.to_string()).await;
        tokio::task::yield_now().await;
    }
    // It goes and comes back between two looks.
    let back = Definition::from(web);
    let change = set.agent.change(move |local, now| {
        let mut change = local.deregister("web")?;
        let scripts = Scripts::default();
        change.merge(local.register(back, true, Source::Api, scripts, now)?);
        Ok(change)
    });
    change.await.unwrap();
    sleep(S).await;
    assert!(waiters.try_join_next().is_none());
    assert_eq!(HASHES.get() - before, 2);
    let start = Instant::now();
    set.agent.deregister("web").await.unwrap();
    let woken = waiters.join_all().await;
    assert_eq!(woken.len(), 1000);
    assert!(woken.iter().all(|at| *at == start));
}

fn alias_of(id: &str, node: &str) -> Definition {
    own(
        id,
        "",
        serde_json::json!({"AliasNode": node, "Status": "passing"}),
    )
}

fn shown(set: &Set, id: &str) -> (Status, String) {
    let local = set.agent.local();
    let check = local.check(id).unwrap();
    (check.status(), check.output().to_owned())
}

// req: CHK-001 (ruling M11-Q15)
#[tokio::test(start_paused = true)]
async fn one_question_for_a_node() {
    let set = agent("").await;
    set.stub.node_is("far", 7, "passing");
    let asked = || set.stub.at(|c| std::mem::take(&mut c.asked));
    for i in 0..100 {
        let alias = alias_of(&format!("a{i}"), if i % 2 == 0 { "far" } else { "FAR" });
        set.agent.register(alias, false).await.unwrap();
    }
    sleep(S).await;
    let all = |want: (Status, &str)| {
        let want = (want.0, want.1.to_owned());
        (0..100).all(|i| shown(&set, &format!("a{i}")) == want)
    };
    assert!(all((Status::Passing, "All checks passing.")));
    // Once for the first, and once more for those that came while it waited.
    let first = asked();
    assert!((2..20).contains(&first.len()), "{first:?}");
    assert_eq!(first.last().unwrap(), &("far".to_owned(), Some(7)));
    // At rest it is one a minute.
    sleep(S * 600).await;
    assert!((9..=10).contains(&asked().len()));
    set.stub.node_is("far", 8, "critical");
    sleep(S / 5).await;
    let fails = "Aliased check \"serf\" failing: ";
    assert!(all((Status::Critical, fails)));
    assert_eq!(asked(), [("far".to_owned(), Some(8))]);
    // The state went back to an older one: what waits for a newer index would wait for long.
    set.stub.node_is("far", 3, "passing");
    sleep(S).await;
    assert!(all((Status::Passing, "All checks passing.")));

    set.stub.fails(|_, _| None);
    sleep(S * 30).await;
    let (status, output) = shown(&set, "a3");
    assert_eq!(status, Status::Critical);
    let why = "Failure checking aliased node or service: ";
    assert!(
        output.starts_with(why) && output.ends_with("No cluster leader"),
        "{output}"
    );
    assert!(asked().len() <= 31);
    set.stub.heals();
    sleep(S * 3).await;
    assert!(all((Status::Passing, "All checks passing.")));

    // The question ends with the last of them.
    for i in 0..100 {
        set.agent.deregister_check(&format!("a{i}")).await.unwrap();
    }
    asked();
    sleep(S * 200).await;
    assert_eq!(asked(), []);
}

// req: CHK-001 (ruling M11-Q15)
#[tokio::test(start_paused = true)]
async fn a_node_that_is_not_there_is_critical() {
    let set = agent("").await;
    set.agent
        .register(alias_of("a", "nope"), false)
        .await
        .unwrap();
    sleep(S).await;
    let gone = (Status::Critical, "Node nope could not be found".to_owned());
    assert_eq!(shown(&set, "a"), gone);
    assert_eq!(set.stub.at(|c| c.checks["a"].status.clone()), "critical");
    set.stub.node_is("nope", 5, "passing");
    sleep(S / 5).await;
    let well = (Status::Passing, "All checks passing.".to_owned());
    assert_eq!(shown(&set, "a"), well);
    // To another node, whose answer it gets at once.
    set.stub.node_is("other", 5, "warning");
    set.agent
        .register(alias_of("a", "other"), false)
        .await
        .unwrap();
    sleep(S / 5).await;
    assert_eq!(shown(&set, "a").0, Status::Warning);
    set.agent.shutdown().await;
    set.stub.at(|c| c.asked.clear());
    sleep(S * 100).await;
    assert_eq!(set.stub.at(|c| c.asked.len()), 0);
}

// req: CHK-001
#[tokio::test(start_paused = true)]
async fn a_stored_alias_looks_at_the_start() {
    let mut old = Local::default();
    let alias = own("a", "", serde_json::json!({"AliasService": "nope"}));
    let done = old.register(alias, false, Source::Api, ALL, at(0));
    done.unwrap();
    let stored = vec![old.check("a").unwrap().clone()];
    let set = agent_that_runs(stored, "", |_| says(Status::Passing, "")).await;
    let none = "Service nope could not be found on node ".to_owned();
    assert_eq!(shown(&set, "a"), (Status::Critical, none));
}

/// The service `web` with a TTL check, which drops it after a minute.
fn dropped() -> ServiceDefinition {
    let mut web = service("", "Web", &["c"]);
    web.checks.as_mut().unwrap()[0].deregister_critical_service_after = 1;
    web
}

// req: CHK-001, AGT-003 (checks.md §10)
#[tokio::test(start_paused = true)]
async fn a_removal_is_a_deregistration() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let to = StdMutex::new(file.reopen().unwrap());
    let log = tracing_subscriber::fmt().with_ansi(false).with_writer(to);
    let _log = tracing::subscriber::set_default(log.finish());
    let set = agent("").await;
    set.put(dropped()).await;
    let alias = own("alias", "", serde_json::json!({"AliasService": "web"}));
    set.agent.register(alias, false).await.unwrap();
    sleep(S).await;
    set.beat("c", Status::Critical, "").await;
    set.store.took();
    sleep(S * 59).await;
    assert!(set.agent.local().service("web").is_some());
    sleep(S * 32).await;
    assert!(set.agent.local().service("web").is_none());
    assert_eq!(set.stub.at(|c| c.services.len()), 0);
    assert_eq!(
        set.stub.at(|c| c.checks["alias"].status.clone()),
        "critical"
    );
    let ids = ["web", "alias", "c"].map(str::to_owned).to_vec();
    assert!(set.store.took().contains(&(ids, true)));
    let log = std::fs::read_to_string(file.path()).unwrap();
    let text = "deregistered service with critical health due to exceeding health check's \
                'deregister_critical_service_after' timeout service=\"Web\" check=\"c\" \
                timeout=1m0s";
    assert_eq!(log.matches(text).count(), 1, "{log}");
    let text = "check has deregister interval below minimum";
    assert_eq!(log.matches(text).count(), 1, "{log}");
}

// req: CHK-001, AGT-003 (ruling M11-Q21)
#[tokio::test(start_paused = true)]
async fn an_outage_of_the_servers_removes_nothing() {
    let set = agent("").await;
    set.stub.node_is("far", 7, "passing");
    set.put(service("", "web", &[])).await;
    let json = serde_json::json!({"AliasNode": "far", "DeregisterCriticalServiceAfter": "1m"});
    set.agent
        .register(own("a", "web", json), false)
        .await
        .unwrap();
    sleep(S * 200).await;
    set.stub.fails(|_, _| Some(Err(NO_LEADER.to_owned())));
    sleep(S * 200).await;
    assert_eq!(shown(&set, "a").0, Status::Critical);
    assert!(set.agent.local().service("web").is_some());
    // The time begins with the first answer that has something wrong.
    set.stub.node_is("far", 8, "critical");
    set.stub.heals();
    sleep(S * 55).await;
    assert!(set.agent.local().service("web").is_some());
    assert!(shown(&set, "a").1.starts_with("Aliased check"));
    sleep(S * 40).await;
    assert!(set.agent.local().service("web").is_none());
}

// req: CHK-001 (ruling M11-Q15)
#[tokio::test(start_paused = true)]
async fn an_alias_of_a_node_waits_for_the_first_server() {
    let set = agent("").await;
    set.stub.node_is("far", 7, "passing");
    let passing = serde_json::json!({"AliasNode": "far", "Status": "passing"});
    let none = || set.servers.set(Vec::new(), None, &SeededRng::new(1));
    let one = || {
        let servers = vec!["a".to_owned()];
        set.servers.set(servers, None, &SeededRng::new(1));
    };
    none();
    set.agent
        .register(own("a", "", passing), false)
        .await
        .unwrap();
    for _ in 0..2 {
        sleep(S * 6).await;
        let now = shown(&set, "a");
        assert_eq!(now.0, Status::Passing, "{}", now.1);
        one();
        sleep(S * 3).await;
        assert_eq!(shown(&set, "a").1, "All checks passing.");
        // The question that waits ends with its server; the next one finds none.
        none();
    }
    // `rpc_hold_timeout`, and the pause after the try before.
    sleep(S * 10).await;
    let (status, output) = shown(&set, "a");
    assert_eq!(status, Status::Critical);
    assert!(output.ends_with(unsu_rpc::NO_SERVERS), "{output}");
}

// req: CHK-001
#[tokio::test(start_paused = true)]
async fn a_look_that_removes_nothing_wakes_nobody() {
    let set = agent("").await;
    set.put(service("", "web", &[])).await;
    let json = serde_json::json!({"TTL": "10h", "DeregisterCriticalServiceAfter": "1h"});
    set.agent
        .register(own("c", "web", json), false)
        .await
        .unwrap();
    set.beat("c", Status::Critical, "").await;
    sleep(S * 5).await;
    let mut seen = set.agent.0.seen.subscribe();
    seen.mark_unchanged();
    sleep(S * 100).await;
    assert!(!seen.has_changed().unwrap());
}

// req: CHK-001
#[tokio::test(start_paused = true)]
async fn a_new_registration_beats_the_removal() {
    let set = agent("").await;
    let began = Instant::now() - S;
    for seed in 0..1_000_u64 {
        set.put(dropped()).await;
        set.beat("c", Status::Critical, "").await;
        // To the look that removes it: the first one that is a minute later or more.
        let look = began.elapsed().as_secs() / 30 * 30 + 90;
        tokio::time::sleep_until(began + Duration::from_secs(look)).await;
        for _ in 0..seed % 8 {
            tokio::task::yield_now().await;
        }
        set.put(dropped()).await;
        assert!(set.agent.local().service("web").is_some());
        sleep(S * 31).await;
        assert!(set.agent.local().service("web").is_some(), "{seed}");
    }
}

/// Nobody can tell whether a write was done that had no commit in time, or whose connection broke. The
/// next sync looks: what was done is not sent again, and what was not is not forgotten.
// req: AE-001, CHK-001 (rulings M11-Q9, M11-Q15)
#[tokio::test(start_paused = true)]
async fn a_write_that_may_have_been_done() {
    use serde_json::json;
    // The second is that of the client agent.
    for error in [NO_COMMIT, "EOF; the write may have been done"] {
        for is_done in [false, true] {
            let fails = |_: &Plan| says(Status::Critical, "");
            let set = agent_that_runs(Vec::new(), "", fails).await;
            let register = async |def| set.agent.register(def, false).await.unwrap();
            set.put(service("old", "old", &[])).await;
            set.put(service("db", "db", &[])).await;
            let critical = json!({
                "TCP": "h:1", "Interval": "5s", "DeregisterCriticalServiceAfter": "1m"
            });
            register(own("bad", "old", critical)).await;
            register(own("ttl", "db", json!({"TTL": "10h"}))).await;
            set.beat("ttl", Status::Passing, "").await;
            register(own("alias", "", json!({"AliasService": "db"}))).await;
            sleep(S * 20).await;
            let status = || set.stub.at(|c| c.checks["alias"].status.clone());
            assert_eq!(status(), "passing");

            set.stub.at(|c| c.is_done = is_done);
            let error = format!("{FORWARDED}{error}");
            set.stub
                .fails(move |m, _| (!m.contains("Node")).then(|| Err(error.clone())));
            set.stub.writes();
            set.beat("ttl", Status::Warning, "").await;
            // The removal comes meanwhile. Without a commit a sync ends with its first write.
            sleep(S * 200).await;
            assert!(set.agent.local().service("old").is_none());
            let writes = || {
                let mut writes = set.stub.writes();
                writes.sort();
                writes
            };
            let all = [
                r#"drop "old" """#,
                r#"put - ["alias"]"#,
                r#"put db ["ttl"]"#,
            ];
            let tried = writes();
            assert!(
                if is_done {
                    tried == all
                } else {
                    tried.len() > 3
                },
                "{tried:?}"
            );

            set.stub.heals();
            sleep(S * 31).await;
            let left = if is_done { &[][..] } else { &all };
            assert_eq!(writes(), left, "{is_done}");
            assert_eq!(status(), "warning");
            assert_eq!(set.stub.at(|c| c.ids().join(" ")), "db alias ttl");
        }
    }
}

fn in_a_file(defs: Vec<Definition>) -> Vec<InFile> {
    let of = |def| InFile {
        file: "a".to_owned(),
        def,
    };
    defs.into_iter().map(of).collect()
}

impl Set {
    async fn reload(&self, defs: Vec<Definition>) -> Result<(), ChangeError> {
        let own = Own::clone(&self.agent.0.own.now());
        self.agent.replace_files(in_a_file(defs), own, false).await
    }
}

// req: ARC-6, AE-001, AGT-003 (ruling M13-Q2)
#[tokio::test(start_paused = true)]
async fn the_same_files_cost_nothing() {
    let defs = || vec![service("web", "web", &["c"]).into(), asks("h")];
    let script = |_: &Plan| says(Status::Passing, "ok");
    let set = start(Stub::default(), Memory::default(), "", defs(), script);
    let set = set.await.unwrap();
    set.agent
        .register(check("own", "web"), false)
        .await
        .unwrap();
    sleep(S * 5).await;
    set.stub.writes();
    set.store.took();
    let reads = set.stub.at(|c| c.reads.len());
    let mut seen = set.agent.0.seen.subscribe();
    seen.mark_unchanged();
    for _ in 0..50 {
        set.reload(defs()).await.unwrap();
        sleep(S / 10).await;
    }
    assert_eq!(set.stub.writes(), <[String; 0]>::default());
    assert_eq!(set.store.took(), []);
    assert_eq!(set.stub.at(|c| c.reads.len()), reads);
    // Whoever waits for a change goes on waiting, and the check has run each second.
    let began: Vec<_> = set.runs.runs().iter().map(|r| r.began).collect();
    assert!(began.windows(2).all(|w| w[1] == w[0] + S), "{began:?}");
    assert!(began.len() >= 9, "{began:?}");

    // The node is another one: the catalog has it at once.
    let mut own = Own::clone(&set.agent.0.own.now());
    own.meta.insert("rack".to_owned(), "7".to_owned());
    let done = set.agent.replace_files(in_a_file(defs()), own, false).await;
    done.unwrap();
    sleep(S).await;
    assert_eq!(set.stub.writes(), ["put - [] node"]);
    let meta = set.stub.at(|c| c.node.clone().unwrap().meta.unwrap());
    assert_eq!(meta["rack"], "7");
    assert_eq!(set.store.took(), []);
}

// req: ARC-6, CHK-001 (ruling M13-Q2, M11-Q5)
#[tokio::test(start_paused = true)]
async fn a_changed_check_runs_anew_and_its_old_runner_ends() {
    let asks = |addr: &str| own("h", "", serde_json::json!({"UDP": addr, "Interval": "10s"}));
    let of = |plan: &Plan| match &plan.probe {
        unsu_checks::Probe::Udp { addr } => addr.clone(),
        _ => panic!("another probe"),
    };
    // The old one never ends by itself.
    let script = move |plan: &Plan| match &*of(plan) {
        "old" => Answer::Never,
        _ => says(Status::Passing, "new"),
    };
    let set = start(
        Stub::default(),
        Memory::default(),
        "",
        vec![asks("old")],
        script,
    );
    let set = set.await.unwrap();
    sleep(S * 11).await;
    set.reload(vec![asks("new")]).await.unwrap();
    let at_reload = set.agent.now().monotonic;
    sleep(S * 11).await;
    let runs = set.runs.runs();
    assert!(matches!(runs[0].end, unsu_checks::End::Dropped(at) if at == at_reload));
    assert!(runs[1..].iter().all(|r| of(&r.plan) == "new"));
    assert!(runs[1].began > at_reload && runs[1].began <= at_reload + S * 10);
    assert_eq!(shown(&set, "h"), (Status::Passing, "new".to_owned()));
    // And it ends with its file.
    set.reload(Vec::new()).await.unwrap();
    let count = set.runs.runs().len();
    sleep(S * 30).await;
    assert_eq!(set.runs.runs().len(), count);
    assert_eq!(set.stub.at(|c| c.ids().join(" ")), "");
}

// req: ARC-6, AGT-003 (ruling M13-Q2)
#[tokio::test(start_paused = true)]
async fn a_registration_beside_a_reload_stays() {
    let set = agent("").await;
    let file = |i: usize| vec![service(&format!("f{}", i % 2), "f", &["k"]).into()];
    for i in 0..50 {
        let id = format!("r{i}");
        let register = set.agent.register(service(&id, "r", &[]).into(), false);
        let (a, b) = tokio::join!(set.reload(file(i)), register);
        a.unwrap();
        b.unwrap();
        set.agent.deregister(&format!("f{}", i % 2)).await.unwrap();
    }
    let local = set.agent.local();
    assert_eq!(local.services().count(), 50);
    // A full disk costs the reload and nothing else.
    set.store
        .full
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(set.reload(file(0)).await.is_err());
    assert_eq!(set.agent.local().services().count(), 50);
    set.store
        .full
        .store(false, std::sync::atomic::Ordering::SeqCst);
    set.reload(file(0)).await.unwrap();
    assert_eq!(set.agent.local().services().count(), 51);
}

// req: ARC-6, API-001 (ruling M13-Q2)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_api_never_shows_less() {
    let defs = |n: i64| {
        let of = |i| {
            let mut s = service(&format!("s{i}"), "s", &[&format!("c{i}")]);
            s.port = n;
            Definition::from(s)
        };
        (0..20).map(of).collect::<Vec<_>>()
    };
    let set = agent_with(Stub::default(), "", defs(0)).await.unwrap();
    let (agent, done) = (set.agent.clone(), CancellationToken::new());
    let ended = done.clone();
    let look = tokio::task::spawn_blocking(move || {
        let mut looks = 0;
        while !ended.is_cancelled() {
            let local = agent.local();
            let ports: BTreeSet<_> = local.services().map(|(_, s)| s.service.port).collect();
            let counts = (local.services().count(), local.checks().count());
            assert_eq!((counts, ports.len()), ((20, 20), 1));
            looks += 1;
        }
        looks
    });
    for n in 1..=100 {
        set.reload(defs(n)).await.unwrap();
    }
    done.cancel();
    assert!(look.await.unwrap() > 100);
}
