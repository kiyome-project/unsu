//! What a query asks the server for, and what its failures become.
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]

mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::support::{self, EPOCH, wait_until};
use common::{
    Three, apply_query, ask, ask_as, client, create_query, data, dns, dns_and_cache, dns_of_client,
    on_server, on_three, register,
};
use hickory_proto::op::ResponseCode;
use hickory_proto::op::ResponseCode::{NXDomain, NoError, Refused, ServFail};
use hickory_proto::rr::{RData, RecordType};
use kiyome_rpc::{SessionConfig, serve_session};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt as _;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};
use unsu_agent::Cache;
use unsu_dns::{BadDomain, Dns};
use unsu_fsm::Fsm;
use unsu_rpc::{Request, decode_request, parse_method};
use unsu_server::{Permit, Server};
use unsu_structs::{
    IndexedCheckServiceNodes, IndexedNodeServices, IndexedNodes, IndexedServiceNodes,
    RegisterRequest, ServiceSpecificRequest,
};

use RecordType::{A, AAAA, NS, PTR, SOA, SRV};

/// An instance of `service` on `node`.
fn instance(node: &str, address: &str, service: &str, tags: &[&str]) -> Value {
    let service = json!({"ID": service, "Service": service, "Port": 1, "Tags": tags});
    json!({"Node": node, "Address": address, "Service": service})
}

async fn with_web(server: &Server) {
    register(server, instance("n1", "10.0.0.1", "web", &["v1"])).await;
    let query = json!({"Name": "q", "Service": {"Service": "web"}});
    create_query(server, query).await;
}

/// What [`with_web`] lets find.
const FOUND: [(&str, RecordType, &str); 4] = [
    ("n1.node.consul", A, "10.0.0.1"),
    ("web.service.consul", A, "10.0.0.1"),
    ("q.query.consul", A, "10.0.0.1"),
    ("1.0.0.10.in-addr.arpa", PTR, "n1.node.unsu-ref.consul."),
];

async fn assert_found(dns: &Dns) {
    for (name, kind, want) in FOUND {
        assert_eq!(
            data(dns, name, kind).await,
            (NoError, vec![want.into()]),
            "{name}"
        );
    }
}

fn empty<T: serde::Serialize + Default>() -> Vec<u8> {
    kiyome_codec::to_vec(&T::default()).unwrap()
}

/// A server that has just started: to a stale read it answers that there is nothing if it is `behind`,
/// else what the leader has. A read that is not stale the leader answers, if there is one.
#[derive(Clone)]
struct Fresh {
    leader: Option<Server>,
    behind: bool,
    /// All that it says, if there is something.
    says: Arc<Mutex<Option<&'static str>>>,
    /// How many reads were stale, and how many were not.
    asked: Arc<Mutex<[usize; 2]>>,
}

impl kiyome_rpc::Router for Fresh {
    async fn call(&self, method: String, body: Vec<u8>, peer: SocketAddr) -> kiyome_rpc::Reply {
        let request = decode_request(parse_method(&method)?, &body)?;
        let stale = match &request {
            Request::PreparedQueryExecute(r) => r.allow_stale,
            Request::CatalogListNodes(r) => r.allow_stale,
            other => other.read_options().unwrap().allow_stale,
        };
        self.asked.lock().unwrap()[usize::from(!stale)] += 1;
        if let Some(error) = *self.says.lock().unwrap() {
            return Err(error.into());
        }
        match &self.leader {
            _ if stale && self.behind => Ok(match request {
                Request::PreparedQueryExecute(_) => return Err("Query not found".into()),
                Request::CatalogNodeServices(_) => empty::<IndexedNodeServices>(),
                Request::CatalogListNodes(_) => empty::<IndexedNodes>(),
                Request::CatalogServiceNodes(_) => empty::<IndexedServiceNodes>(),
                Request::HealthServiceNodes(_) => empty::<IndexedCheckServiceNodes>(),
                other => panic!("{other:?}"),
            }),
            Some(leader) => match leader.call(request, peer).await {
                Ok(reply) => Ok(reply.bytes().to_vec()),
                Err(e) => Err(e.into()),
            },
            None => Err("No cluster leader".into()),
        }
    }
}

impl Fresh {
    /// Serves this on a port of the test's host; the DNS of a client agent of it.
    async fn serve(self, port: u16) -> Dns {
        self.listen(port).await;
        dns_of_client(format!("{}:{port}", turmoil::lookup("test")), "")
    }

    async fn listen(self, port: u16) {
        let listener = turmoil::net::TcpListener::bind(("0.0.0.0", port))
            .await
            .unwrap();
        tokio::spawn(async move {
            loop {
                let (mut io, peer) = listener.accept().await.unwrap();
                let router = self.clone();
                tokio::spawn(async move {
                    // rpc.md §1. It has no subscriptions.
                    if io.read_u8().await.unwrap() != 0x04 {
                        return;
                    }
                    let session = SessionConfig::default();
                    let _ = serve_session(Box::new(io), peer, router, session).await;
                });
            }
        });
    }
}

// req: DNS-001, AGT-004
#[test]
fn a_client_agent_denies_only_what_the_leader_lacks() {
    // ruling: M9-Q16
    on_server(async |server| {
        with_web(&server).await;
        let of_service = json!({"Service": "db", "Address": "10.0.1.1"});
        let db = json!({"Node": "n2", "Address": "10.0.0.2", "Service": of_service});
        register(&server, db).await;
        let asked = Arc::<Mutex<[usize; 2]>>::default();
        let fresh = |leader, behind| Fresh {
            leader,
            behind,
            says: Arc::default(),
            asked: Arc::clone(&asked),
        };
        let took = || std::mem::take(&mut *asked.lock().unwrap());
        let service = ("1.1.0.10.in-addr.arpa", PTR, "db.service.unsu-ref.consul.");
        let tagged = ("v1.web.service.consul", A, "10.0.0.1");

        let behind = fresh(Some(server.clone()), true).serve(9001).await;
        for (name, kind, want) in FOUND.into_iter().chain([service, tagged]) {
            let found = data(&behind, name, kind).await;
            assert_eq!(found, (NoError, vec![want.into()]), "{name}");
            let [stale, not] = took();
            assert!(stale > 0 && not > 0, "{name}");
        }
        assert_eq!(data(&behind, "none.node.consul", A).await.0, NXDomain);
        assert_eq!(took(), [1, 1]);

        // What is found, or can be nowhere, costs the leader nothing.
        let ready = fresh(Some(server.clone()), false).serve(9002).await;
        assert_found(&ready).await;
        assert_eq!(data(&ready, "n1.node.consul", SRV).await, (NoError, vec![]));
        assert_eq!(data(&ready, "nothing.consul", A).await.0, NXDomain);
        assert_eq!(took(), [5, 0]);

        let alone = fresh(None, true).serve(9003).await;
        for (name, kind, _) in FOUND.into_iter().chain([service, tagged]) {
            assert_failed(&alone, name, kind).await;
        }
    });
}

/// The codes of the replies to these queries of the client `of`, all asked at once.
async fn codes(
    dns: &Dns,
    of: u8,
    names: impl Iterator<Item = (String, RecordType)>,
) -> Vec<ResponseCode> {
    let mut asked = JoinSet::new();
    let client = SocketAddr::from(([10, 0, 0, of], 40000));
    for (name, kind) in names {
        let dns = dns.clone();
        asked.spawn(async move {
            ask_as(client, &dns, &name, kind)
                .await
                .metadata
                .response_code
        });
    }
    asked.join_all().await
}

fn count(codes: &[ResponseCode], code: ResponseCode) -> usize {
    codes.iter().filter(|c| **c == code).count()
}

// req: DNS-001, AGT-004, SEC-007
#[test]
fn a_flood_at_a_client_agent_is_no_flood_at_the_servers() {
    // ruling: M9-Q16
    on_server(async |server| {
        const EVERY: Duration = Duration::from_secs(1);
        with_web(&server).await;
        let of_service = json!({"Service": "db", "Address": "10.0.1.1"});
        let db = json!({"Node": "n2", "Address": "10.0.0.2", "Service": of_service});
        register(&server, db).await;
        let asked = Arc::<Mutex<[usize; 2]>>::default();
        let took = || std::mem::take(&mut *asked.lock().unwrap());
        let says = Arc::<Mutex<Option<&str>>>::default();
        let fresh = |leader| Fresh {
            leader,
            behind: false,
            says: Arc::clone(&says),
            asked: Arc::clone(&asked),
        };
        let address = |i: usize| (format!("{}.{}.9.10.in-addr.arpa", i % 256, i / 256), PTR);
        let same = |name: &str, kind| {
            let name = name.to_owned();
            (0..300).map(move |_| (name.clone(), kind))
        };

        let dns = fresh(Some(server.clone())).serve(9001).await;
        // The nodes and the services, each from any server and from the leader.
        let equal = codes(&dns, 1, (0..300).map(|_| address(0))).await;
        assert_eq!((count(&equal, NXDomain), took()), (300, [2, 2]));
        let node = codes(&dns, 1, same("1.0.0.10.in-addr.arpa", PTR)).await;
        assert_eq!((count(&node, NoError), took()), (300, [0, 0]));
        sleep(EVERY).await;
        // What one of them has is not asked at the leader.
        let service = codes(&dns, 1, same("1.1.0.10.in-addr.arpa", PTR)).await;
        assert_eq!((count(&service, NoError), took()), (300, [2, 0]));
        sleep(EVERY).await;
        // 64 addresses of a client, and the nodes once.
        let different = codes(&dns, 1, (0..600).map(address)).await;
        assert_eq!(count(&different, NXDomain), 64);
        assert_eq!(count(&different, ServFail), 600 - 64);
        assert_eq!(took(), [65, 65]);
        // 512 of all.
        for of in 2..=9 {
            let first = 1000 * usize::from(of);
            let other = codes(&dns, of, (first..first + 600).map(address)).await;
            let more = if of < 9 { 64 } else { 0 };
            assert_eq!((count(&other, NXDomain), took()), (more, [more, more]));
        }
        assert_found(&dns).await;
        assert_eq!(took(), [3, 0]);
        sleep(EVERY).await;
        // There is room again.
        assert_eq!(
            codes(&dns, 1, std::iter::once(address(700))).await,
            [NXDomain]
        );
        assert_eq!(took(), [2, 2]);

        // Any server is asked each time, the leader once for a name.
        for (name, kind) in [
            ("None.node.consul", A),
            ("nonE.node.consul", A),
            ("none.service.consul", SRV),
            ("v9.web.service.consul", A),
            ("none.query.consul", A),
        ] {
            let equal = codes(&dns, 1, same(name, kind)).await;
            // In any case it is the same name.
            let leader = usize::from(name != "nonE.node.consul");
            let want = (300, [300, leader]);
            assert_eq!((count(&equal, NXDomain), took()), want, "{name}");
        }
        sleep(EVERY).await;
        let names = (0..600).map(|i| (format!("none{i}.node.consul"), A));
        let different = codes(&dns, 1, names).await;
        assert_eq!(count(&different, NXDomain), 64);
        assert_eq!(count(&different, ServFail), 600 - 64);
        assert_eq!(took(), [600, 64]);
        let other = codes(&dns, 2, std::iter::once(("other.node.consul".into(), A))).await;
        assert_eq!((other, took()), (vec![NXDomain], [1, 1]));
        assert_found(&dns).await;
        assert_eq!(took()[1], 0);

        // The nodes last read stay when they cannot be read again.
        sleep(EVERY).await;
        *says.lock().unwrap() = Some("No cluster leader");
        let node = codes(&dns, 1, same("1.0.0.10.in-addr.arpa", PTR)).await;
        assert_eq!((count(&node, NoError), took()), (300, [1, 0]));
        let unknown = codes(&dns, 1, (0..300).map(|_| address(0))).await;
        assert_eq!((count(&unknown, ServFail), took()), (300, [1, 0]));
        *says.lock().unwrap() = None;

        // A failure is asked for no more often.
        let alone = fresh(None).serve(9002).await;
        for (name, kind) in [("none.node.consul", A), ("1.0.0.10.in-addr.arpa", PTR)] {
            let equal = codes(&alone, 1, same(name, kind)).await;
            assert_eq!(count(&equal, ServFail), 300, "{name}");
            assert!(took()[1] <= 1, "{name}");
        }
    });
}

/// SERVFAIL with AA and without a record (dns.md §15).
async fn assert_failed(dns: &Dns, name: &str, kind: RecordType) {
    let m = ask(dns, name, kind).await;
    assert_eq!(m.metadata.response_code, ServFail, "{name}");
    assert!(m.metadata.authoritative, "{name}");
    assert_eq!(m.all_sections().count(), 0, "{name}");
}

// req: DNS-001, DNS-003
#[test]
fn any_case_finds_name_and_tag() {
    on_server(async |server| {
        register(&server, instance("Web-1", "10.0.0.1", "Web", &["Primary"])).await;
        register(
            &server,
            instance("web-2", "10.0.0.2", "web", &["secondary"]),
        )
        .await;
        create_query(
            &server,
            json!({"Name": "My-Q", "Service": {"Service": "web"}}),
        )
        .await;
        register(&server, instance("s", "10.0.0.3", "οδοσ", &[])).await;
        let greek = json!({"Name": "greek", "Service": {"Service": "οδοσ"}});
        create_query(&server, greek).await;
        let hcl = "dns_config { service_ttl = { \"ΟΔΟΣ\" = \"9s\" } }";
        let dns = dns(&server, hcl);
        // server.md §5.6: `Σ` is `σ`, at the end of a word too. The TTL is found as the service is.
        assert_eq!(ask(&dns, "greek.query.consul", A).await.answers[0].ttl, 9);
        // dns.md §21
        for (name, want) in [
            ("wEB-1.nODE.CONSUL", vec!["10.0.0.1"]),
            ("WeB.SeRvIcE.CONSUL", vec!["10.0.0.1", "10.0.0.2"]),
            ("pRIMARY.wEB.service.consul", vec!["10.0.0.1"]),
            ("_wEB._pRIMARY.service.consul", vec!["10.0.0.1"]),
            ("SECONDARY.web.service.consul", vec!["10.0.0.2"]),
            // dns.md §28
            ("My-Q.query.consul", vec!["10.0.0.1", "10.0.0.2"]),
            ("my-q.query.consul", vec!["10.0.0.1", "10.0.0.2"]),
            ("mY-q.query.consul", vec!["10.0.0.1", "10.0.0.2"]),
        ] {
            let want = want.into_iter().map(str::to_owned).collect();
            assert_eq!(data(&dns, name, A).await, (NoError, want), "{name}");
        }
        for name in [
            "prim.web.service.consul",
            "primary.secondary.web.service.consul",
        ] {
            assert_eq!(data(&dns, name, A).await.0, NXDomain, "{name}");
        }
    });
}

// req: DNS-003, DNSS-002
#[test]
fn answers_without_a_leader() {
    on_three(async |t| {
        with_web(&t.leader).await;
        t.converged().await;
        t.cut_off();
        no_leader(&t).await;
        // ruling: M6-Q9
        assert_found(&dns(&t.follower, "")).await;
        let strict = dns(&t.follower, "dns_config { allow_stale = false }");
        for name in ["n1.node.consul", "web.service.consul", "q.query.consul"] {
            let start = Instant::now();
            assert_failed(&strict, name, A).await;
            let took = start.elapsed();
            // config.md §5.7
            assert!(
                (7_000..7_100).contains(&took.as_millis()),
                "{name}: {took:?}"
            );
        }
        // ruling: M6-Q14
        assert_eq!(data(&strict, FOUND[3].0, PTR).await.0, NoError);
    });
}

async fn no_leader(t: &Three) {
    let none = || t.follower.leader_addr().is_none();
    wait_until("no leader", none).await.unwrap();
}

// req: DNS-003, DNSS-002
#[test]
fn max_stale_asks_the_leader() {
    on_three(async |t| {
        with_web(&t.leader).await;
        t.converged().await;
        // ruling: M6-Q9
        let bounded = dns(&t.follower, "dns_config { max_stale = \"1s\" }");
        assert_found(&bounded).await;
        t.cut_off();
        register(&t.leader, instance("n1", "10.0.0.9", "web", &["v1"])).await;
        sleep(Duration::from_secs(5)).await;
        for (name, kind, _) in &FOUND[..3] {
            assert_failed(&bounded, name, *kind).await;
        }
        // The default bound lets the old value pass, and so does one that is not reached: without a
        // leader, the age is known from the last contact.
        no_leader(&t).await;
        for hcl in ["", "dns_config { max_stale = \"1h\" }"] {
            assert_found(&dns(&t.follower, hcl)).await;
        }
        t.heal();
        wait_until("a leader again", || t.follower.leader_addr().is_some())
            .await
            .unwrap();
        for (name, kind, _) in &FOUND[..3] {
            let got = data(&bounded, name, *kind).await;
            assert_eq!(got, (NoError, vec!["10.0.0.9".into()]), "{name}");
        }
    });
}

// req: DNS-003
#[test]
fn a_follower_that_is_behind_asks_the_leader() {
    on_three(async |t| {
        with_web(&t.leader).await;
        t.converged().await;
        // The leader answers no one but the test, so the follower's state stays the old one.
        let [leader, follower, third] = t.numbers;
        support::isolate(follower, &[leader, third]);
        register(&t.leader, instance("n1", "10.0.0.9", "web", &["v1"])).await;
        for (hcl, want) in [
            ("", "10.0.0.1"),
            ("max_stale = \"1h\"", "10.0.0.1"),
            ("max_stale = \"1ns\"", "10.0.0.9"),
            ("allow_stale = false", "10.0.0.9"),
        ] {
            let dns = dns(&t.follower, &format!("dns_config {{ {hcl} }}"));
            for (name, kind, _) in &FOUND[..3] {
                let got = data(&dns, name, *kind).await;
                assert_eq!(got, (NoError, vec![want.into()]), "{hcl}: {name}");
            }
        }
    });
}

// req: DNS-003
#[test]
fn an_unknown_age_counts_only_with_a_bound() {
    on_three(async |t| {
        with_web(&t.leader).await;
        t.cluster.purge(&t.numbers).await.unwrap();
        let behind = t.numbers[1];
        t.cluster.crash(behind);
        wait_until("the stop", || t.cluster.server(behind).is_none())
            .await
            .unwrap();
        t.cut_off();
        t.cluster.restart(behind);
        wait_until("the start", || t.cluster.server(behind).is_some())
            .await
            .unwrap();
        let server = t.cluster.server(behind).unwrap();
        // ruling: M6-Q33: where Consul fails.
        assert_found(&dns(&server, "")).await;
        assert_failed(
            &dns(&server, "dns_config { max_stale = \"87599h\" }"),
            FOUND[0].0,
            A,
        )
        .await;
    });
}

/// Answers for names that are registered while `dns` belongs to a server that catches up, one round
/// after the other until all are found. The rounds in which one was SERVFAIL.
async fn while_it_catches_up(dns: &Dns, names: &[(&str, RecordType, &str)]) -> usize {
    let end = Instant::now() + Duration::from_secs(60);
    let mut failed = 0;
    loop {
        // Asked in this order, so a name that is there stays there for the next.
        let mut open = 0;
        for (name, kind, want) in names {
            match data(dns, name, *kind).await {
                (ServFail, _) => open += 1,
                got => assert_eq!(got, (NoError, vec![(*want).to_owned()]), "{name}"),
            }
        }
        if open == 0 {
            return failed;
        }
        failed += 1;
        assert!(Instant::now() < end, "{open} names are missing");
        sleep(Duration::from_millis(1)).await;
    }
}

/// Names that nobody registered: denied, once the server knows that.
const UNKNOWN: [(&str, RecordType); 4] = [
    ("nobody.node.consul", A),
    ("nobody.service.consul", A),
    ("nobody.query.consul", A),
    ("9.9.9.10.in-addr.arpa", PTR),
];

async fn assert_denied(dns: &Dns) {
    for (name, kind) in UNKNOWN {
        assert_eq!(data(dns, name, kind).await.0, NXDomain, "{name}");
    }
}

async fn assert_not_denied(dns: &Dns) {
    for (name, kind) in UNKNOWN {
        assert_failed(dns, name, kind).await;
    }
}

// req: DNS-002, DNSS-002
#[test]
fn a_joining_server_does_not_deny_names() {
    let opts = support::NodeOpts {
        n: 3,
        hcl: "datacenter = \"unsu-ref\"\nraft_snapshot_threshold = 10\nraft_trailing_logs = 0\n"
            .into(),
        start_after: [0, 0, 0, 20].map(Duration::from_secs).into(),
        // Many messages for the snapshot.
        chunk_bytes: Some(4096),
        ..support::NodeOpts::default()
    };
    let mut sim = support::sim(180);
    let c = support::Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    for i in 1..=3 {
        sim.set_link_latency(
            support::host(4),
            support::host(i),
            Duration::from_millis(20),
        );
    }
    let driver = c.clone();
    sim.client("test", async move {
        let old = [1, 2, 3];
        let leader = c.wait_leader(&old).await?;
        let leader = c.server(leader).unwrap();
        let mut fsm = Fsm::new();
        for i in 0..5000_u32 {
            let [_, _, a, b] = i.to_be_bytes();
            let (node, address) = (format!("n{i}"), format!("10.1.{a}.{b}"));
            let r = instance(&node, &address, &format!("web-{i}"), &[]);
            let r: RegisterRequest = serde_json::from_value(r)?;
            let index = u64::from(i) + 1;
            fsm.apply(index, 0, &support::raw(0, &support::enc(&r)))?;
        }
        leader.restore(support::archive_of(5000, &fsm)).await?;
        // The new server gets the restore as a snapshot, and this from the log.
        c.purge(&old).await?;
        register(&leader, instance("late", "10.0.0.7", "late", &[])).await;
        c.converged(&old).await?;
        support::within(Duration::from_secs(60), "s4", || c.server(4).is_some()).await?;
        let dns = dns(&c.server(4).unwrap(), "");
        assert_not_denied(&dns).await;
        let names = [
            ("late.node.consul", A, "10.0.0.7"),
            ("late.service.consul", A, "10.0.0.7"),
            ("7.0.0.10.in-addr.arpa", PTR, "late.node.unsu-ref.consul."),
            ("n4999.node.consul", A, "10.1.19.135"),
            ("web-0.service.consul", A, "10.1.0.0"),
        ];
        let failed = while_it_catches_up(&dns, &names).await;
        assert!(failed > 20, "{failed}");
        let server = c.server(4).unwrap();
        wait_until("the end of it", || server.caught_up()).await?;
        // The names of addresses are read once a second.
        sleep(Duration::from_secs(1)).await;
        assert_denied(&dns).await;
        Ok(())
    });
    driver.run(&mut sim);
}

// req: DNS-002, DNSS-002
#[test]
fn a_restarted_server_does_not_deny_names() {
    on_three(async |t| {
        with_web(&t.leader).await;
        t.cluster.purge(&t.numbers).await.unwrap();
        let [leader, behind, third] = t.numbers;
        for (i, by_snapshot) in [false, true].into_iter().enumerate() {
            // In its log behind the snapshot.
            register(&t.leader, instance("logged", "10.0.0.6", "logged", &[])).await;
            t.converged().await;
            t.cluster.crash(behind);
            wait_until("the stop", || t.cluster.server(behind).is_none())
                .await
                .unwrap();
            let (late, address) = (format!("late-{i}"), format!("10.0.1.{i}"));
            register(&t.leader, instance(&late, &address, &late, &[])).await;
            if by_snapshot {
                t.cluster.purge(&[leader, third]).await.unwrap();
            }
            t.cluster.restart(behind);
            wait_until("the start", || t.cluster.server(behind).is_some())
                .await
                .unwrap();
            let dns = dns(&t.cluster.server(behind).unwrap(), "");
            assert_found(&dns).await;
            let names = [
                (&*format!("{late}.node.consul"), A, &*address),
                (&*format!("{late}.service.consul"), A, &*address),
                ("logged.node.consul", A, "10.0.0.6"),
            ];
            let failed = while_it_catches_up(&dns, &names).await;
            assert!(failed > 0, "{by_snapshot}");
            t.converged().await;
        }
    });
}

// req: DNS-002, DNSS-002
#[test]
fn without_a_quorum_after_a_start() {
    on_three(async |t| {
        with_web(&t.leader).await;
        t.cluster.purge(&t.numbers).await.unwrap();
        let behind = t.numbers[1];
        t.cluster.crash(behind);
        wait_until("the stop", || t.cluster.server(behind).is_none())
            .await
            .unwrap();
        t.cut_off();
        t.cluster.restart(behind);
        wait_until("the start", || t.cluster.server(behind).is_some())
            .await
            .unwrap();
        let server = t.cluster.server(behind).unwrap();
        let dns = dns(&server, "");
        for _ in 0..2 {
            // What is there is answered, also with a type that it has no record of.
            assert_found(&dns).await;
            assert_eq!(data(&dns, FOUND[0].0, AAAA).await, (NoError, vec![]));
            assert_not_denied(&dns).await;
            // No service `consul` in this catalog.
            assert_failed(&dns, "consul", NS).await;
            // Nothing of the state is asked for these.
            for (name, kind, code) in [
                ("example.com", A, Refused),
                ("web.service.elsewhere.consul", A, NXDomain),
                ("a.b.c.consul", A, NXDomain),
                ("0a000001.addr.consul", A, NoError),
            ] {
                assert_eq!(
                    ask(&dns, name, kind).await.metadata.response_code,
                    code,
                    "{name}"
                );
            }
            sleep(Duration::from_secs(20)).await;
        }
        assert!(!server.caught_up());
        // What it misses, so it cannot be elected either.
        register(&t.leader, instance("late", "10.0.0.7", "late", &[])).await;
        t.heal();
        let has_caught_up = || {
            // It asked the leader that it remembered, and pauses before it asks again.
            t.cluster.clock(behind).advance(Duration::from_millis(10));
            server.caught_up()
        };
        wait_until("the leader's index", has_caught_up)
            .await
            .unwrap();
        let late = data(&dns, "late.node.consul", A).await;
        assert_eq!(late, (NoError, vec!["10.0.0.7".into()]));
        sleep(Duration::from_secs(1)).await;
        assert_denied(&dns).await;
        // ruling: M6-Q9: for good, also without a leader.
        t.cut_off();
        wait_until("no leader", || server.leader_addr().is_none())
            .await
            .unwrap();
        assert_found(&dns).await;
        assert_denied(&dns).await;
    });
}

// req: DNS-002, DNS-004
#[test]
fn a_failed_lookup_is_servfail() {
    on_three(async |t| {
        with_web(&t.leader).await;
        // Expanded, it takes more than the server gives it (ruling M4c-Q144).
        let tags = vec!["${name.full}".repeat(100); 20];
        let query = json!({
            "Name": "long-",
            "Template": {"Type": "name_prefix_match"},
            "Service": {"Service": "web", "Tags": tags},
        });
        create_query(&t.leader, query).await;
        t.converged().await;
        for hcl in ["", "dns_config { allow_stale = false }"] {
            let dns = dns(&t.follower, hcl);
            let name = format!("long-{}.query.consul", "x".repeat(55));
            assert_failed(&dns, &name, A).await;
            assert_found(&dns).await;
        }
        t.cut_off();
        no_leader(&t).await;
        // ruling: M6-Q33
        let strict = dns(&t.follower, "dns_config { allow_stale = false }");
        assert_failed(&strict, "consul", NS).await;
        let m = ask(&strict, "consul", SOA).await;
        assert!(m.metadata.authoritative);
        assert_eq!((m.answers.len(), m.all_sections().count()), (1, 1));
    });
}

// req: DNS-001, ARC-6
#[test]
fn a_node_too_large_to_answer_is_servfail() {
    // ruling: M8-Q10
    on_server(async |server| {
        with_web(&server).await;
        // 20 services with 3.5 MB of tags each.
        let tags = vec!["t".repeat(1000); 3500];
        for i in 0..20 {
            let service = json!({"ID": format!("s{i}"), "Service": "s", "Tags": tags});
            let body = json!({"Node": "large", "Address": "10.0.0.9", "Service": service});
            register(&server, body).await;
        }
        let dns = dns(&server, "");
        assert_failed(&dns, "large.node.consul", A).await;
        assert_found(&dns).await;
    });
}

// req: DNS-001, ARC-6
#[test]
fn a_service_too_large_to_answer_is_servfail() {
    // ruling: M8-Q24. What it takes: `unsu-server/tests/answers.rs`.
    on_server(async |server| {
        with_web(&server).await;
        // 72 MB as JSON, 12 MB between servers.
        for i in 0..24 {
            let tags = [format!("t{i}"), "\u{1}".repeat(500_000)];
            let service = json!({"ID": format!("s{i}"), "Service": "s", "Tags": tags});
            let body = json!({"Node": "one", "Address": "10.0.0.9", "Service": service});
            register(&server, body).await;
        }
        create_query(
            &server,
            json!({"Name": "large", "Service": {"Service": "s"}}),
        )
        .await;
        let dns = dns(&server, "");
        for name in [
            "s.service.consul",
            "t7.s.service.consul",
            "large.query.consul",
        ] {
            assert_failed(&dns, name, A).await;
        }
        assert_found(&dns).await;
    });
}

// req: DNS-004, SEC-007
#[test]
fn a_failure_is_logged_once_a_minute_without_its_reason() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(file.reopen().unwrap())
        .finish();
    let name = "x".repeat(60);
    let asked = format!("{name}.query.consul");
    tracing::subscriber::with_default(subscriber, || {
        on_server(async move |server| {
            let service = json!({"Service": "web", "Tags": vec!["${name.full}".repeat(100); 20]});
            let template = json!({"Type": "name_prefix_match"});
            create_query(&server, json!({"Template": template, "Service": service})).await;
            let dns = dns(&server, "");
            for wait in [0, 59, 2] {
                sleep(Duration::from_secs(wait)).await;
                assert_failed(&dns, &asked, A).await;
            }
        });
    });
    let log = std::fs::read_to_string(file.path()).unwrap();
    // The server's text is seen at debug, so it would be above.
    let reason = "expansion would add more";
    assert_eq!(log.lines().filter(|l| l.contains(reason)).count(), 3);
    let above = |l: &&str| !l.contains(" DEBUG ");
    for line in log.lines().filter(above) {
        assert!(!line.contains(reason) && !line.contains(&name), "{line}");
    }
    let failed = |l: &&str| l.contains("a DNS lookup failed; ");
    let lines: Vec<_> = log.lines().filter(above).filter(failed).collect();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[1].contains("left_out=1"), "{lines:?}");
}

// req: DNS-003, ARC-6
#[test]
fn a_large_reply_read_again_needs_no_second_permit() {
    on_three(async |t| {
        let text = "x".repeat(500);
        for i in 0..150 {
            let mut body = instance(&format!("n{i}"), &format!("10.0.0.{i}"), "large", &[]);
            body["NodeMeta"] = json!({"m": text});
            register(&t.leader, body).await;
        }
        t.converged().await;
        // ruling: M6-Q20: one permit is free, for each reply after the other.
        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(Permit::acquire(true).await);
        }
        let dns = dns(&t.follower, "dns_config { max_stale = \"1ns\" }");
        let answer = data(&dns, "large.service.consul", A);
        let answer = timeout(Duration::from_secs(5), answer).await.unwrap();
        assert_eq!((answer.0, answer.1.len()), (NoError, 150));
    });
}

// req: DNS-001, DNS-002
#[test]
fn an_unknown_query_is_nxdomain() {
    on_three(async |t| {
        // The leader's refusal comes with a prefix. ruling: M6-Q10
        for (server, hcl) in [
            (&t.leader, ""),
            (&t.follower, ""),
            (&t.follower, "dns_config { allow_stale = false }"),
        ] {
            let m = ask(&dns(server, hcl), "nosuch.query.consul", A).await;
            assert_eq!(m.metadata.response_code, NXDomain, "{hcl}");
            assert_eq!((m.authorities.len(), m.all_sections().count()), (1, 1));
        }
    });
}

// req: DNS-002
#[test]
fn soa_and_ns_ask_for_the_servers_alone() {
    on_server(async |server| {
        register(&server, instance("s1", "10.0.0.1", "consul", &[])).await;
        let mut ill = instance("s2", "10.0.0.2", "consul", &[]);
        ill["Checks"] = json!([{"CheckID": "c", "Status": "critical"}]);
        register(&server, ill).await;
        let mut warning = instance("s3", "10.0.0.3", "consul", &[]);
        warning["Checks"] = json!([{"CheckID": "c", "Status": "warning"}]);
        register(&server, warning).await;
        // ruling: M6-Q18: also with `only_passing`.
        let dns = dns(&server, "dns_config { only_passing = true }");
        let set = ["s1.node.unsu-ref.consul.", "s3.node.unsu-ref.consul."];
        for name in [
            "consul",
            "nosuch.node.consul",
            "x.nosuch.consul",
            "web.virtual.consul",
        ] {
            let want = (NoError, set.map(str::to_owned).to_vec());
            assert_eq!(data(&dns, name, NS).await, want, "{name}");
            let m = ask(&dns, name, SOA).await;
            assert_eq!((m.answers.len(), m.authorities.len()), (1, 2), "{name}");
            let RData::SOA(soa) = &m.answers[0].data else {
                panic!("{m}");
            };
            let since = i64::from(soa.serial) - EPOCH;
            assert!((0..120).contains(&since), "{since}");
        }
        // The zone of an address is none of ours.
        for kind in [SOA, NS] {
            assert_eq!(data(&dns, "in-addr.arpa", kind).await, (NXDomain, vec![]));
            assert_eq!(data(&dns, "example.com", kind).await, (Refused, vec![]));
        }
    });
}

// req: DNS-001
#[test]
fn reverse() {
    on_server(async |server| {
        let dns = dns(&server, "");
        let on = |node: &str, address: &str, own: &str| {
            let service = json!({"ID": "s", "Service": format!("of-{node}"), "Address": own});
            json!({"Node": node, "Address": address, "Service": service})
        };
        // `a` comes before `b`, and a node before a service (dns.md §24).
        register(&server, on("b", "10.0.0.1", "10.0.0.3")).await;
        register(&server, on("a", "10.0.0.1", "10.0.0.3")).await;
        register(&server, on("c", "10.0.0.2", "10.0.0.1")).await;
        register(&server, on("d", "fd00::5", "fd00::6")).await;
        register(&server, on("e", "e.example.com", "")).await;
        // Neither name can be in an answer (ruling: M6-Q36), so the next one is.
        let long = "0".repeat(64);
        register(&server, on(&long, "10.0.0.2", "10.0.0.4")).await;
        let v6 = |last: char| format!("{last}.{}d.f.ip6.arpa", "0.".repeat(29));
        let (node_v6, service_v6, no_v6) = (v6('5'), v6('6'), v6('7'));
        for (name, want) in [
            ("1.0.0.10.in-addr.arpa", Some("a.node")),
            ("2.0.0.10.in-addr.arpa", Some("c.node")),
            ("3.0.0.10.in-addr.arpa", Some("of-a.service")),
            ("4.0.0.10.in-addr.arpa", None),
            ("5.0.0.10.in-addr.arpa", None),
            (&node_v6, Some("d.node")),
            (&service_v6, Some("of-d.service")),
            (&no_v6, None),
        ] {
            let want = want.map(|name| format!("{name}.unsu-ref.consul."));
            let code = if want.is_some() { NoError } else { NXDomain };
            let want = (code, want.into_iter().collect());
            assert_eq!(data(&dns, name, PTR).await, want, "{name}");
        }
        // The address of a service alone.
        register(&server, on("d", "fd00::5", "fd00::7")).await;
        sleep(Duration::from_secs(1)).await;
        assert_eq!(data(&dns, &service_v6, PTR).await.0, NXDomain);
        assert_eq!(data(&dns, &no_v6, PTR).await.0, NoError);
        register(&server, on("a", "10.0.0.5", "10.0.0.3")).await;
        sleep(Duration::from_secs(1)).await;
        for (name, want) in [
            ("1.0.0.10.in-addr.arpa", "b"),
            ("5.0.0.10.in-addr.arpa", "a"),
        ] {
            let want = format!("{want}.node.unsu-ref.consul.");
            assert_eq!(data(&dns, name, PTR).await, (NoError, vec![want]), "{name}");
        }
    });
}

// req: DNS-001
#[test]
fn another_datacenter_asks_nobody() {
    on_three(async |t| {
        with_web(&t.leader).await;
        t.converged().await;
        t.cut_off();
        no_leader(&t).await;
        // Whoever asks the server waits for a leader. ruling: M6-Q6
        let dns = dns(&t.follower, "dns_config { allow_stale = false }");
        let start = Instant::now();
        for name in [
            "n1.node.dc1.consul",
            "web.service.dc1.consul",
            "web.service.dc1.dc.consul",
            "q.query.dc1.consul",
        ] {
            for kind in [A, AAAA, SRV] {
                assert_eq!(data(&dns, name, kind).await.0, NXDomain, "{name}");
            }
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
    });
}

// req: DNS-003, DNS-004
#[test]
fn packets() {
    on_server(async |server| {
        register(&server, instance("n1", "10.0.0.1", "web", &[])).await;
        let packet = |flags: u8| {
            let header = [0x12, 0x34, flags, 0, 0, 1, 0, 0, 0, 0, 0, 0];
            [&header[..], b"\x03web\x07service\x06consul\0\0\x21\0\x01"].concat()
        };
        let mut sizes = Vec::new();
        for hcl in ["", "dns_config { disable_compression = true }"] {
            let dns = dns(&server, hcl);
            // dns.md §14
            assert_eq!(dns.answer(&packet(0x80), client(), false).await, None);
            let refused = dns.answer(&packet(0x28), client(), false).await.unwrap();
            assert_eq!(refused[..4], [0x12, 0x34, 0xa8, 4]);
            let dns = dns.clone();
            let answer = dns.answer(&packet(1), client(), false).await.unwrap();
            sizes.push(answer.len());
        }
        assert!(sizes[0] + 20 < sizes[1], "{sizes:?}");
    });
}

/// What asks for the cache.
const CACHED: &str = "dns_config { use_cache = true }";

/// Views come from calls too, as [`Fresh`] has no subscriptions.
const CALLS: &str = "use_streaming_backend = false\n";

/// A server in front of `leader`, and the DNS of a client agent of it with the settings `hcl`.
struct Cached {
    dns: Dns,
    cache: Cache,
    says: Arc<Mutex<Option<&'static str>>>,
    asked: Arc<Mutex<[usize; 2]>>,
}

impl Cached {
    async fn start(leader: &Server, port: u16, hcl: &str) -> Self {
        let (says, asked) = (Arc::default(), Arc::default());
        let fresh = Fresh {
            leader: Some(leader.clone()),
            behind: false,
            says: Arc::clone(&says),
            asked: Arc::clone(&asked),
        };
        fresh.listen(port).await;
        let addr = format!("{}:{port}", turmoil::lookup("test"));
        let (dns, cache) = dns_and_cache(addr, hcl);
        Self {
            dns,
            cache,
            says,
            asked,
        }
    }

    /// How many reads the server got since the last look.
    fn took(&self) -> usize {
        std::mem::take(&mut *self.asked.lock().unwrap())
            .iter()
            .sum()
    }

    async fn finds(&self, name: &str, want: &str) {
        let found = data(&self.dns, name, A).await;
        assert_eq!(found, (NoError, vec![want.into()]), "{name}");
    }

    async fn fails(&self, name: &str) {
        assert_failed(&self.dns, name, A).await;
    }
}

const Q: &str = "q.query.consul";
const WEB: &str = "web.service.consul";
const N1: &str = "n1.node.consul";

/// Moves `n1`, and so what `q` finds.
async fn move_to(server: &Server, address: &str) {
    register(server, instance("n1", address, "web", &["v1"])).await;
}

// req: DNS-003, DNSS-002, PQ-001, CACHE-001 (ruling: M12-Q4)
#[test]
fn a_prepared_query_is_as_old_as_it_may_be() {
    on_server(async |server| {
        with_web(&server).await;
        let four = "dns_config { use_cache = true cache_max_age = \"4s\" }";
        let c = Cached::start(&server, 9001, four).await;
        c.finds(Q, "10.0.0.1").await;
        move_to(&server, "10.0.0.2").await;
        sleep(Duration::from_secs(3)).await;
        // dns.md §28: a name in any case, so one entry.
        c.finds("Q.query.consul", "10.0.0.1").await;
        assert_eq!((c.took(), c.cache.figures().kept), (1, 1));
        sleep(Duration::from_secs(2)).await;
        c.finds(Q, "10.0.0.2").await;
        c.finds(Q, "10.0.0.2").await;
        assert_eq!(c.took(), 1);
        // Its order can be from the address of the client.
        let other = "192.0.2.7:4000".parse().unwrap();
        ask_as(other, &c.dns, Q, A).await;
        assert_eq!((c.took(), c.cache.figures().kept), (1, 2));

        // By default each lookup asks.
        let c = Cached::start(&server, 9002, CACHED).await;
        for address in ["10.0.0.3", "10.0.0.4"] {
            move_to(&server, address).await;
            c.finds(Q, address).await;
            assert_eq!(c.took(), 1);
            sleep(Duration::from_millis(1)).await;
        }
        let answers = codes(&c.dns, 1, (0..10).map(|_| (Q.to_owned(), A))).await;
        assert_eq!((count(&answers, NoError), c.took()), (10, 1));

        // Without `use_cache` the age alone does nothing.
        let c = Cached::start(&server, 9003, "dns_config { cache_max_age = \"4s\" }").await;
        c.finds(Q, "10.0.0.4").await;
        c.finds(Q, "10.0.0.4").await;
        assert_eq!((c.took(), c.cache.figures().kept), (2, 0));

        // At a server the same, but it has the nodes itself (ruling: M12-Q15).
        let config = support::config(Path::new("/unused"), "", four);
        let cache = Cache::new(server.clone(), Arc::clone(&config), support::env(2));
        let dns = dns(&server, four).with_cache(cache.clone());
        assert_eq!(data(&dns, Q, A).await.1, ["10.0.0.4"]);
        assert_eq!(data(&dns, N1, A).await.1, ["10.0.0.4"]);
        move_to(&server, "10.0.0.5").await;
        assert_eq!(data(&dns, Q, A).await.1, ["10.0.0.4"]);
        assert_eq!(data(&dns, N1, A).await.1, ["10.0.0.5"]);
        assert_eq!((cache.figures().kept, cache.figures().following), (1, 0));
    });
}

// req: DNSS-002, PQ-001, CACHE-001 (rulings: M12-Q4, Q17)
#[test]
fn without_a_server_the_last_answer_goes_on() {
    on_server(async |server| {
        with_web(&server).await;
        for (port, more) in [(9001, ""), (9002, "allow_stale = false")] {
            let hcl =
                format!("{CALLS}dns_config {{ use_cache = true max_stale = \"20s\" {more} }}");
            let c = Cached::start(&server, port, &hcl).await;
            move_to(&server, "10.0.0.1").await;
            for name in [Q, N1, WEB] {
                c.finds(name, "10.0.0.1").await;
            }
            sleep(Duration::from_secs(5)).await;
            c.finds(Q, "10.0.0.1").await;
            *c.says.lock().unwrap() = Some("No cluster leader");
            // The call that is out is the last one with an answer.
            move_to(&server, "10.0.0.2").await;
            sleep(Duration::from_secs(10)).await;
            c.finds(Q, "10.0.0.1").await;
            c.finds(N1, "10.0.0.2").await;
            c.finds(WEB, "10.0.0.2").await;
            sleep(Duration::from_secs(15)).await;
            for name in [Q, N1, WEB] {
                c.fails(name).await;
            }
            *c.says.lock().unwrap() = None;
            for name in [Q, N1, WEB] {
                c.finds(name, "10.0.0.2").await;
            }
        }
    });
}

// req: DNSS-002, SEC-004, CACHE-001 (ruling: M12-Q18)
#[test]
fn a_refusal_is_no_reason_for_an_old_answer() {
    on_server(async |server| {
        with_web(&server).await;
        let c = Cached::start(&server, 9001, &format!("{CALLS}{CACHED}")).await;
        for name in [Q, N1, WEB] {
            c.finds(name, "10.0.0.1").await;
        }
        let (address, name) = (FOUND[3].0, FOUND[3].2);
        assert_eq!(data(&c.dns, address, PTR).await.1, [name]);
        sleep(Duration::from_secs(2)).await;
        *c.says.lock().unwrap() = Some("No cluster leader");
        assert_eq!(data(&c.dns, address, PTR).await.1, [name]);
        *c.says.lock().unwrap() = None;
        sleep(Duration::from_secs(2)).await;
        let there = c.cache.figures();
        assert_eq!((there.following, there.views), (1, 1));
        *c.says.lock().unwrap() = Some("ACL not found");
        move_to(&server, "10.0.0.2").await;
        sleep(Duration::from_secs(2)).await;
        for name in [Q, N1, WEB] {
            c.fails(name).await;
        }
        assert_failed(&c.dns, address, PTR).await;
        let left = c.cache.figures();
        assert_eq!((left.following, left.kept, left.views), (0, 0, 0));
    });
}

// req: DNSS-002, PQ-001, CACHE-001 (ruling: M12-Q4)
#[test]
fn a_deleted_query_is_gone() {
    on_server(async |server| {
        with_web(&server).await;
        let c = Cached::start(&server, 9001, CACHED).await;
        let body = json!({"Name": "q2", "Service": {"Service": "web"}});
        let id = apply_query(&server, "create", body).await;
        c.finds("q2.query.consul", "10.0.0.1").await;
        assert_eq!(c.cache.figures().kept, 1);
        apply_query(&server, "delete", json!({"ID": id})).await;
        sleep(Duration::from_secs(1)).await;
        assert_eq!(data(&c.dns, "q2.query.consul", A).await.0, NXDomain);
        assert_eq!(c.cache.figures().kept, 0);
        // One without an instance is there, and what it finds is asked for elsewhere too.
        server.call(deregistration("n1"), client()).await.unwrap();
        c.took();
        assert_eq!(data(&c.dns, Q, A).await.0, NXDomain);
        assert_eq!(c.took(), 2);
    });
}

// req: DNSS-002, CACHE-001 (rulings: M12-Q1, Q17)
#[test]
fn a_node_follows() {
    on_server(async |server| {
        with_web(&server).await;
        let c = Cached::start(&server, 9001, CACHED).await;
        c.finds(N1, "10.0.0.1").await;
        sleep(Duration::from_secs(1)).await;
        c.took();
        for i in 2..8 {
            let address = format!("10.0.0.{i}");
            move_to(&server, &address).await;
            sleep(Duration::from_secs(1)).await;
            c.finds("N1.node.consul", &address).await;
            c.finds(N1, &address).await;
        }
        // Its own calls alone.
        assert!(c.took() <= 12);
        assert_eq!(c.cache.figures().following, 1);
        // A cut.
        *c.says.lock().unwrap() = Some("No cluster leader");
        move_to(&server, "10.0.0.8").await;
        sleep(Duration::from_secs(5)).await;
        move_to(&server, "10.0.0.9").await;
        c.finds(N1, "10.0.0.8").await;
        *c.says.lock().unwrap() = None;
        sleep(Duration::from_secs(20)).await;
        c.finds(N1, "10.0.0.9").await;
        // It goes and comes back; the cache denies nothing.
        server.call(deregistration("n1"), client()).await.unwrap();
        sleep(Duration::from_secs(2)).await;
        c.took();
        assert_eq!(data(&c.dns, N1, A).await.0, NXDomain);
        assert_eq!(c.took(), 2);
        move_to(&server, "10.0.0.1").await;
        c.finds(N1, "10.0.0.1").await;
        // PTR is asked for as ever (ruling: M12-Q5).
        assert_eq!(data(&c.dns, FOUND[3].0, PTR).await.1, [FOUND[3].2]);
        assert_eq!(c.cache.figures().following, 1);
    });
}

// req: DNSS-002, SEC-007, CACHE-001 (ruling: M12-Q17)
#[test]
fn a_name_that_is_not_there_is_asked_for() {
    on_server(async |server| {
        with_web(&server).await;
        let c = Cached::start(&server, 9001, CACHED).await;
        for of in ["node", "query"] {
            for i in 0..20 {
                let name = format!("none-{i}.{of}.consul");
                assert_eq!(data(&c.dns, &name, A).await.0, NXDomain);
                // Any server, then the leader.
                assert_eq!(c.took(), 2, "{name}");
            }
        }
        let none = c.cache.figures();
        assert_eq!((none.following, none.kept, none.calls), (0, 0, 0));
        // And found once it is there.
        register(&server, instance("none-1", "10.0.0.7", "db", &[])).await;
        sleep(Duration::from_secs(2)).await;
        c.finds("none-1.node.consul", "10.0.0.7").await;
    });
}

/// An instance of `web` on `node` whose check is `status`.
fn checked(node: &str, address: &str, tag: &str, status: &str) -> Value {
    let mut body = instance(node, address, "web", &[tag]);
    body["Check"] = json!({"Node": node, "CheckID": "c", "ServiceID": "web", "Status": status});
    body
}

/// How many subscriptions `server` has.
fn streams(server: &Server) -> usize {
    server.subscriptions().streams
}

// req: DNS-003, DNSS-002, CACHE-002 (ruling: M12-Q17)
#[test]
fn use_cache_takes_the_view() {
    on_server(async |server| {
        with_web(&server).await;
        // As a leader has it, which here is without gossip.
        register(&server, instance("s1", "10.0.0.8", "consul", &[])).await;
        register(&server, checked("n2", "10.0.0.2", "V2", "warning")).await;
        register(&server, checked("n3", "10.0.0.3", "v1", "critical")).await;
        for (only_passing, all) in [
            ("", &["10.0.0.1", "10.0.0.2"][..]),
            ("only_passing = true", &["10.0.0.1"]),
        ] {
            let v2 = all.get(1..).unwrap();
            let hcl =
                format!("dns_config {{ use_cache = true max_stale = \"20s\" {only_passing} }}");
            let (dns, cache) = dns_and_cache(support::addr(1), &hcl);
            let plain = common::dns(&server, "");
            let (_, servers) = data(&plain, "consul.service.consul", A).await;
            assert_eq!(servers.len(), 1);
            let names = [
                (WEB, all),
                ("v1.web.service.consul", &["10.0.0.1"]),
                ("v2.web.service.consul", v2),
            ];
            let finds = async || {
                for (name, want) in names {
                    let want = want.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
                    let code = if want.is_empty() { NXDomain } else { NoError };
                    assert_eq!(data(&dns, name, A).await, (code, want), "{name}");
                }
                let of = data(&dns, "consul.service.consul", A).await;
                assert_eq!(of, (NoError, servers.clone()));
            };
            finds().await;
            sleep(Duration::from_secs(1)).await;
            let there = cache.figures();
            assert_eq!(
                (there.views, there.fed_by_calls, streams(&server)),
                (2, 0, 2)
            );

            // Its view alone can say this: a server is not there.
            turmoil::partition("test", support::host(1));
            sleep(Duration::from_secs(1)).await;
            for (name, want) in names.iter().filter(|(_, want)| !want.is_empty()) {
                let start = Instant::now();
                assert_eq!(data(&dns, name, A).await.1, *want, "{name}");
                assert_eq!(start.elapsed(), Duration::ZERO, "{name}");
            }
            assert_eq!(data(&dns, "consul.service.consul", A).await.1, servers);
            if !only_passing.is_empty() {
                continue;
            }
            // It says so until it is too old; what it does not have, it does not deny.
            assert_failed(&dns, "v3.web.service.consul", A).await;
            sleep(Duration::from_secs(70)).await;
            assert_failed(&dns, WEB, A).await;
            turmoil::repair("test", support::host(1));
            sleep(Duration::from_secs(10)).await;
            finds().await;
            drop((dns, cache));
            wait_until("no subscriptions", || streams(&server) == 0)
                .await
                .unwrap();
        }
    });
}

// req: DNS-001, DNSS-002, CACHE-002 (ruling: M12-Q17)
#[test]
fn dns_denies_nothing_from_the_cache() {
    on_server(async |server| {
        for more in ["", "allow_stale = false"] {
            let hcl = format!("dns_config {{ use_cache = true {more} }}");
            register(&server, checked("n1", "10.0.0.1", "v1", "passing")).await;
            let (dns, cache) = dns_and_cache(support::addr(1), &hcl);
            let finds = async |name: &str, want: &[&str]| {
                let want = want.iter().map(|s| (*s).to_owned()).collect();
                assert_eq!(data(&dns, name, A).await, (NoError, want), "{name}");
            };
            let request = ServiceSpecificRequest {
                datacenter: "unsu-ref".into(),
                service_name: "web".into(),
                health_filter_type: 1,
                allow_stale: true,
                ..ServiceSpecificRequest::default()
            };
            let has = async || {
                let seen = cache.viewed(&request, Duration::MAX).await;
                seen.map_or(0, |seen| seen.nodes.len())
            };
            finds(WEB, &["10.0.0.1"]).await;
            sleep(Duration::from_secs(1)).await;
            assert_eq!(has().await, 1);
            // The view lacks what was registered just now.
            register(&server, checked("n2", "10.0.0.2", "v2", "passing")).await;
            assert_eq!(has().await, 1);
            finds("v2.web.service.consul", &["10.0.0.2"]).await;
            sleep(Duration::from_secs(1)).await;
            assert_eq!(has().await, 2);

            // All are critical, and then none is there.
            for (node, address, tag) in [("n1", "10.0.0.1", "v1"), ("n2", "10.0.0.2", "v2")] {
                register(&server, checked(node, address, tag, "critical")).await;
            }
            sleep(Duration::from_secs(1)).await;
            for gone in [false, true] {
                if gone {
                    for node in ["n1", "n2"] {
                        let request = deregistration(node);
                        server.call(request, client()).await.unwrap();
                    }
                    sleep(Duration::from_secs(1)).await;
                }
                assert_eq!(data(&dns, WEB, A).await.0, NXDomain);
                assert_eq!((has().await, cache.figures().views), (0, 1));
                register(&server, checked("n1", "10.0.0.7", "v1", "passing")).await;
                assert_eq!(has().await, 0);
                finds(WEB, &["10.0.0.7"]).await;
                sleep(Duration::from_secs(1)).await;
                assert_eq!(has().await, 1);
            }
            assert_eq!(streams(&server), 1);
            drop((dns, cache));
            wait_until("no subscriptions", || streams(&server) == 0)
                .await
                .unwrap();
        }
    });
}

// req: DNSS-002, SEC-007, CACHE-002 (ruling: M12-Q17)
#[test]
fn random_names_open_no_stream() {
    on_server(async |server| {
        with_web(&server).await;
        let (dns, cache) = dns_and_cache(support::addr(1), CACHED);
        for of in 0..100 {
            let name = |i: u32| match i % 2 {
                0 => format!("none-{of}-{i}.service.consul"),
                _ => format!("none-{of}-{i}.web.service.consul"),
            };
            let codes = codes(&dns, of, (0..100).map(|i| (name(i), A))).await;
            assert_eq!(count(&codes, NoError), 0);
            assert_eq!((streams(&server), cache.figures().views), (0, 0));
        }
        // One that is there has one, under any tag.
        assert_eq!(data(&dns, "v1.web.service.consul", A).await.0, NoError);
        sleep(Duration::from_secs(1)).await;
        codes(&dns, 1, (0..100).map(|i| (format!("t{i}.{WEB}"), A))).await;
        assert_eq!((streams(&server), cache.figures().views), (1, 1));
    });
}

fn deregistration(node: &str) -> Request {
    let r = serde_json::from_value(json!({"Node": node})).unwrap();
    Request::CatalogDeregister(Box::new(r))
}

// req: DNS-006
#[test]
fn a_domain_that_dns_cannot_serve() {
    on_server(async |server| {
        // ruling: M6-Q26
        let config = support::config(Path::new("/unused"), "", "domain = \".\"");
        assert_eq!(Dns::check(&config), Err(BadDomain("domain")));
        let got = Dns::new(server, config, support::env(1));
        assert_eq!(got.map(|_| ()).err(), Some(BadDomain("domain")));
    });
}
