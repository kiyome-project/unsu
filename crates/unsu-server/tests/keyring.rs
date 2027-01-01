//! `Internal.KeyringOperation` over the gossip pools (agent-operations.md §8; rulings M13-Q5, Q6, Q19).

#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only crate

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kiyome_gossip::{MemberStatus, Pool, SecretKey, TurmoilTransport};
use kiyome_rpc::rustls::ClientConfig;
use kiyome_rpc::rustls::pki_types::ServerName;
use kiyome_rpc::{CallError, ClientTls, PoolConfig, Preamble, TurmoilNet};
use support::{
    Cluster, NodeOpts, Pki, Result, SERF_LAN, SERF_WAN, addr, enc, env, host, isolate, node_uuid,
    rpc, sim, wait_until,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use unsu_rpc::{KEYRING_BUSY, KEYRING_SILENT};
use unsu_server::gossip_options;
use unsu_structs::{KeyringRequest, KeyringResponse, KeyringResponses};

const METHOD: &str = "Internal.KeyringOperation";
const RECORDED: &str = include_str!("../../../fixtures/server/m13/logs/e3-1.txt");
const NOT_FOUND: &str = "requested key is not in the keyring";
const PRIMARY: &str = "removing the primary key is not allowed";

/// Key `<Kn>` of the recordings.
fn key(n: u8) -> SecretKey {
    let raw = format!("unsu-test-key-not-a-secret-0000{n}");
    SecretKey::try_from(raw.into_bytes()).unwrap()
}

fn text(n: u8) -> String {
    key(n).to_base64().to_string()
}

/// Servers that let the host of the test have the keys, which is no member (ruling M13-Q19d).
fn opts(n: usize, more: &str) -> NodeOpts {
    strict(n, &format!("compat_mode = true\n{more}"))
}

fn strict(n: usize, more: &str) -> NodeOpts {
    NodeOpts {
        n,
        hcl: format!("encrypt = \"{}\"\n{more}\n", text(1)),
        ..NodeOpts::default()
    }
}

fn request(operation: &str, key: &str) -> KeyringRequest {
    KeyringRequest {
        operation: operation.into(),
        key: key.into(),
        ..KeyringRequest::default()
    }
}

async fn send(i: usize, r: &KeyringRequest) -> std::result::Result<Vec<KeyringResponse>, String> {
    let reply = rpc(&addr(i), METHOD, &enc(r)).await.map_err(|e| match e {
        CallError::Remote(text) => text,
        e => panic!("{e}"),
    })?;
    let reply: KeyringResponses = kiyome_codec::from_slice(&reply).unwrap();
    Ok(reply.responses.unwrap())
}

async fn ask(i: usize, operation: &str, key: &str) -> Vec<KeyringResponse> {
    send(i, &request(operation, key)).await.unwrap()
}

/// `WAN`, `Error`, and the messages by node.
type Said = (bool, String, BTreeMap<String, String>);

fn said(rows: Vec<KeyringResponse>) -> Vec<Said> {
    let said = |r: KeyringResponse| (r.wan, r.error, r.messages.unwrap().into_iter().collect());
    rows.into_iter().map(said).collect()
}

fn fine() -> Vec<Said> {
    vec![
        (true, String::new(), BTreeMap::new()),
        (false, String::new(), BTreeMap::new()),
    ]
}

/// Each of `nodes` with `why`; in the WAN pool their names have the datacenter.
fn each(wan: bool, error: &str, nodes: &[usize], why: &str) -> Said {
    let end = if wan { ".dc1" } else { "" };
    let node = |i: &usize| (format!("{}{end}", host(*i)), why.to_owned());
    (wan, error.to_owned(), nodes.iter().map(node).collect())
}

/// The keys of `i` in the LAN and in the WAN pool, primary first.
fn rings(c: &Cluster, i: usize) -> [Vec<SecretKey>; 2] {
    let node = c.node(i).unwrap();
    let pools = node.membership();
    [
        pools.lan().keyring().list(),
        pools.wan().unwrap().keyring().list(),
    ]
}

async fn together(c: &Cluster) -> Result {
    c.started().await?;
    let first = format!("{}:{SERF_WAN}", turmoil::lookup(host(1)));
    for i in c.all().into_iter().skip(1) {
        let node = c.node(i).unwrap();
        let wan = node.membership().wan().unwrap();
        wan.join(std::slice::from_ref(&first)).await?;
    }
    wait_until("both pools", || {
        c.all().into_iter().all(|i| {
            let node = c.node(i).unwrap();
            let pools = node.membership();
            let n = c.all().len();
            pools.lan().members().len() == n && pools.wan().unwrap().members().len() == n
        })
    })
    .await
}

/// Runs `test` on host `test` with the servers of `opts`. In a thread of its own, as the connections of `rpc` are
/// of one thread, and of one simulation.
fn on<T: Future<Output = Result> + 'static>(
    opts: NodeOpts,
    test: impl FnOnce(Cluster) -> T + Send + 'static,
) {
    let run = move || {
        let mut sim = sim(300);
        let c = Cluster::start_nodes(&mut sim, &opts);
        sim.client("test", async move {
            together(&c).await?;
            test(c).await
        });
        sim.run().unwrap();
    };
    std::thread::spawn(run).join().unwrap();
}

/// Runs `test` with three servers that are in both pools.
fn on_three<T: Future<Output = Result> + 'static>(
    test: impl FnOnce(Cluster) -> T + Send + 'static,
) {
    on(opts(3, ""), test);
}

// req: SEC-002, WIRE-004
#[test]
fn the_recorded_bodies() {
    on(opts(1, "datacenter = \"dc2\""), async |c| {
        let bodies = |what: &str| {
            let start = format!("    RPC {what} s1 -> t1 {METHOD} ");
            let lines = RECORDED
                .lines()
                .filter_map(move |l| Some(l.split_once(&start)?.1));
            let with_keys = lines.map(|l| l.replace("<K1>", &text(1)).replace("<K2>", &text(2)));
            with_keys.take(2).collect::<Vec<_>>()
        };
        let both: Vec<_> = bodies("call").into_iter().zip(bodies("reply")).collect();
        assert_eq!(both.len(), 2);
        for ((call, reply), operation) in both.iter().zip(["list", "install"]) {
            let call: KeyringRequest = serde_json::from_str(call)?;
            assert!(call.operation == operation && call.forwarded);
            let got = rpc(&addr(1), METHOD, &enc(&call)).await.unwrap();
            let got: KeyringResponses = kiyome_codec::from_slice(&got)?;
            let want: KeyringResponses = serde_json::from_str(reply)?;
            assert!(got == want, "{operation}");
        }
        assert_eq!(rings(&c, 1), [vec![key(1), key(2)], vec![key(1)]]);
        Ok(())
    });
}

// req: SEC-002
#[test]
fn a_key_is_rotated() {
    on_three(async |_| {
        let [k1, k2] = [text(1), text(2)];
        let counted = |keys: &[&str], primary: &str| {
            let keys: BTreeMap<_, _> = keys.iter().map(|k| ((*k).to_owned(), 3)).collect();
            let primary = BTreeMap::from([(primary.to_owned(), 3)]);
            [true, false].map(|wan| (wan, 3, keys.clone(), primary.clone()))
        };
        // the_wan_pool_comes_first (agent-operations.md §8.2)
        let list = async || {
            let rows = ask(2, "list", "").await.into_iter().map(|r| {
                assert_eq!((&*r.datacenter, &*r.error), ("dc1", ""));
                let sorted = |m: Option<indexmap::IndexMap<_, _>>| m.unwrap().into_iter().collect();
                (r.wan, r.num_nodes, sorted(r.keys), sorted(r.primary_keys))
            });
            rows.collect::<Vec<_>>()
        };
        assert_eq!(list().await, counted(&[&k1], &k1));
        let refused = |why: &str| {
            let error = "3/3 nodes reported failure";
            [true, false].map(|wan| each(wan, error, &[1, 2, 3], why))
        };
        assert_eq!(said(ask(1, "use", &k2).await), refused(NOT_FOUND));
        assert_eq!(said(ask(1, "install", &k2).await), fine());
        assert_eq!(said(ask(3, "install", &k2).await), fine());
        assert_eq!(list().await, counted(&[&k1, &k2], &k1));
        assert_eq!(said(ask(1, "use", &k2).await), fine());
        assert_eq!(list().await, counted(&[&k1, &k2], &k2));
        assert_eq!(said(ask(1, "remove", &k2).await), refused(PRIMARY));
        assert_eq!(said(ask(1, "remove", &k1).await), fine());
        // An unknown one counts as removed (§8.1).
        assert_eq!(said(ask(1, "remove", &k1).await), fine());
        assert_eq!(list().await, counted(&[&k2], &k2));

        // a_bad_key_asks_nobody
        let start = Instant::now();
        let size = "key size must be 16, 24 or 32 bytes";
        for short in ["", "c2hvcnQ="] {
            assert_eq!(said(ask(1, "install", short).await), refused(size));
            assert_eq!(said(ask(1, "use", short).await), refused(NOT_FOUND));
        }
        let why = "illegal base64 data at input byte 0";
        let want = [true, false].map(|wan| (wan, why.to_owned(), BTreeMap::new()));
        assert_eq!(said(ask(1, "install", "x").await), want);
        let unknown = send(1, &request("drop", &k1)).await.unwrap_err();
        assert!(
            !unknown.contains("drop") && !unknown.contains(&k1),
            "{unknown}"
        );
        assert!(start.elapsed() < Duration::from_secs(1));

        let only_lan = KeyringRequest {
            local_only: true,
            ..request("list", "")
        };
        let rows = send(1, &only_lan).await.unwrap();
        assert_eq!(said(rows), fine()[1..]);
        Ok(())
    });
}

// req: SEC-002 (ruling M13-Q19b)
#[test]
fn a_change_that_would_part_the_pool_is_not_made() {
    on_three(async |c| {
        let ring = |i: usize| c.node(i).unwrap().membership().lan().keyring();
        ring(1).install(key(2)).await?;
        let before = [1, 2, 3].map(|i| rings(&c, i));
        let nothing = "nodes reported failure; nothing was changed";
        let want = [
            each(true, &format!("3/3 {nothing}"), &[1, 2, 3], NOT_FOUND),
            each(false, &format!("2/3 {nothing}"), &[2, 3], NOT_FOUND),
        ];
        assert_eq!(said(ask(1, "use", &text(2)).await), want);
        assert_eq!([1, 2, 3].map(|i| rings(&c, i)), before);

        assert_eq!(said(ask(1, "install", &text(2)).await), fine());
        ring(3).use_key(&key(2)).await?;
        let before = [1, 2, 3].map(|i| rings(&c, i));
        let want = [
            fine()[0].clone(),
            each(false, &format!("1/3 {nothing}"), &[3], PRIMARY),
        ];
        assert_eq!(said(ask(1, "remove", &text(2)).await), want);
        assert_eq!([1, 2, 3].map(|i| rings(&c, i)), before);
        Ok(())
    });
}

// req: SEC-002 (rulings M13-Q6, Q19b)
#[test]
fn a_silent_node_is_named_and_stops_nothing() {
    on_three(async |_| {
        assert_eq!(said(ask(1, "install", &text(2)).await), fine());
        isolate(3, &[1, 2]);
        let list = KeyringRequest {
            local_only: true,
            ..request("list", "")
        };
        let start = Instant::now();
        let mut rows = send(1, &list).await.unwrap();
        // agent-operations.md §8.1
        let waited = start.elapsed().as_millis();
        assert!((3_200..3_400).contains(&waited), "{waited}");
        let silent = each(false, "2/3 nodes reported success", &[3], KEYRING_SILENT);
        let keys = rows[0].keys.take().unwrap();
        assert_eq!((rows[0].num_nodes, keys.get(&text(1))), (3, Some(&2)));
        assert_eq!(said(rows), [silent]);
        Ok(())
    });
    on_three(async |c| {
        assert_eq!(said(ask(1, "install", &text(2)).await), fine());
        isolate(3, &[1, 2]);
        // The LAN pool is asked for the change after the WAN pool, and by then s3 is no longer asked there.
        let why = "2/3 nodes reported success";
        let silent = [true, false].map(|wan| each(wan, why, &[3], KEYRING_SILENT));
        assert_eq!(said(ask(1, "use", &text(2)).await), silent);
        let lan = c.node(1).unwrap().membership().lan().members();
        let s3 = lan.iter().find(|m| m.name == host(3)).unwrap();
        assert_ne!(s3.status, MemberStatus::Alive);
        assert!(rings(&c, 1)[0][0] == key(2) && rings(&c, 2)[0][0] == key(2));
        Ok(())
    });
}

// req: SEC-002, ARC-6
#[test]
fn one_runs_and_eight_wait() {
    on_three(async |_| {
        isolate(3, &[1, 2]);
        let all: Vec<_> = (0..10)
            .map(|_| tokio::spawn(async { send(1, &request("list", "")).await.map(drop) }))
            .collect();
        let mut refused = Vec::new();
        for one in all {
            refused.extend(one.await?.err());
        }
        // the_ninth_that_waits is refused
        assert_eq!(refused, [KEYRING_BUSY]);
        assert!(send(1, &request("list", "")).await.is_ok());
        Ok(())
    });
}

// req: SEC-002
#[test]
fn who_goes_away_stops_nothing() {
    on_three(async |c| {
        isolate(3, &[1, 2]);
        // The WAN pool waits 8 s for s3; the LAN pool comes after that.
        let (r, one) = (request("install", &text(2)), addr(1));
        let call = enc(&r);
        let call = rpc(&one, METHOD, &call);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), call)
                .await
                .is_err()
        );
        assert_eq!(rings(&c, 1)[0].len(), 1);
        wait_until("the key in the LAN pool", || {
            [1, 2].iter().all(|i| rings(&c, *i)[0].contains(&key(2)))
        })
        .await
    });
}

// req: SEC-002
#[test]
fn a_change_whose_caller_is_gone_does_not_begin() {
    on_three(async |c| {
        isolate(3, &[1, 2]);
        let first = tokio::spawn(async { send(1, &request("list", "")).await });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (r, one) = (request("install", &text(2)), addr(1));
        let call = enc(&r);
        let call = rpc(&one, METHOD, &call);
        let waits = tokio::time::timeout(Duration::from_secs(1), call).await;
        assert!(waits.is_err());
        first.await??;
        // It would take its turn before this one.
        send(1, &request("list", "")).await?;
        assert_eq!(rings(&c, 1), [vec![key(1)], vec![key(1)]]);
        Ok(())
    });
}

/// All four operations as the host of the test: each is refused, and says why without a key.
async fn refused(c: &Cluster) {
    let before = rings(c, 1);
    for (operation, n) in [("list", 1), ("install", 2), ("use", 1), ("remove", 2)] {
        let why = send(1, &request(operation, &text(n))).await.unwrap_err();
        let names_it = why.contains("tls.internal_rpc.verify_incoming");
        assert!(names_it && !why.contains(&text(n)), "{operation}: {why}");
    }
    assert_eq!(rings(c, 1), before);
}

// req: SEC-002, SEC-004 (ruling M13-Q19d)
#[test]
fn only_members_have_the_keys_over_rpc() {
    on(strict(1, ""), async |c| {
        let logs = support::capture::Logs::default();
        let _log = tracing::subscriber::set_default(logs.clone());
        refused(&c).await;
        let lines = logs.lines();
        let told = lines.iter().filter(|l| l.contains("only for members"));
        // ruling: M8-Q29: once a minute.
        assert_eq!(told.count(), 1, "{lines:?}");
        assert!(!lines.iter().any(|l| l.contains(&text(1))));

        // The same host as a member, and after it left.
        let (dir, ip) = (tempfile::tempdir()?, turmoil::lookup("test"));
        std::fs::create_dir(dir.path().join("serf"))?;
        let hcl = format!(
            "node_name = \"c1\"\nbind_addr = \"{ip}\"\nencrypt = \"{}\"",
            text(1)
        );
        let cfg = support::config(dir.path(), "", &hcl);
        let (pool, _events) = Pool::start(
            TurmoilTransport,
            turmoil::net::UdpSocket::bind(("0.0.0.0", SERF_LAN)).await?,
            turmoil::net::TcpListener::bind(("0.0.0.0", SERF_LAN)).await?,
            gossip_options(&cfg, node_uuid(9), ip)?.lan,
            env(9),
            CancellationToken::new(),
        )
        .await?;
        let first = format!("{}:{SERF_LAN}", turmoil::lookup(host(1)));
        pool.join(&[first]).await?;
        assert_eq!(said(ask(1, "list", "").await), fine());
        assert_eq!(said(ask(1, "install", &text(2)).await), fine());
        assert!(rings(&c, 1)[0].contains(&key(2)));
        pool.leave().await?;
        refused(&c).await;
        Ok(())
    });
}

// req: SEC-002 (ruling M13-Q19d)
#[test]
fn a_certificate_that_is_checked_opens_the_keys() {
    for (verify, answers) in [(true, true), (false, false)] {
        let pki = Pki::new();
        let hcl = pki.hcl(&format!("verify_incoming = {verify}"));
        on(strict(1, &hcl), async move |_| {
            let list = async |config: Arc<ClientConfig>| {
                let tls = ClientTls {
                    byte: Some(0x03),
                    config,
                    server_name: ServerName::try_from("server.dc1.consul").unwrap(),
                };
                let preamble = Preamble {
                    tls: Some(tls),
                    byte: 0x04,
                };
                let pool = kiyome_rpc::Pool::new(TurmoilNet, PoolConfig::new(preamble));
                let body = enc(&request("list", ""));
                pool.call(&addr(1), METHOD, &body).await.map(drop)
            };
            let with = list(pki.client("client.dc1.consul")).await;
            assert_eq!(with.is_ok(), answers, "{with:?}");
            assert!(list(pki.stranger()).await.is_err());
            Ok(())
        });
    }
}

// req: SEC-002
#[test]
fn an_operation_ends_with_its_server() {
    on_three(async |c| {
        isolate(3, &[1, 2]);
        let waits = tokio::spawn(async { send(1, &request("list", "")).await });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let log = c.node(1).unwrap().shutdown_log();
        c.shutdown_node(1, false).await?;
        assert!(log.lock().unwrap().contains(&"pools".to_owned()));
        // Its connection may be closed before the text goes out.
        assert!(!matches!(waits.await, Ok(Ok(_))));
        Ok(())
    });
}

/// What one server with `hcl` says.
fn alone(opts: NodeOpts, operation: &'static str, want: impl FnOnce(Vec<Said>) + Send + 'static) {
    on(opts, async move |_| {
        want(said(ask(1, operation, &text(1)).await));
        Ok(())
    });
}

// req: SEC-002 (rulings M13-Q19a, Q19c)
#[test]
fn what_is_missing_is_named() {
    for (flag, operation) in [
        ("encrypt_verify_incoming", "list"),
        ("encrypt_verify_outgoing", "use"),
    ] {
        alone(
            opts(1, &format!("{flag} = false")),
            operation,
            move |rows| {
                let why = format!("unsu: this agent asks for no keys without {flag} = true");
                let want = [true, false].map(|wan| (wan, why.clone(), BTreeMap::new()));
                assert_eq!(rows, want);
            },
        );
    }
    // fixtures/cli/agent/keyring-off-list.stderr
    for operation in ["list", "install", "remove"] {
        let no_key = NodeOpts {
            hcl: "compat_mode = true\n".to_owned(),
            ..opts(1, "")
        };
        alone(no_key, operation, |rows| {
            let why = "Keyring is empty (encryption not enabled)";
            let error = "1/1 nodes reported failure";
            assert_eq!(rows, [true, false].map(|wan| each(wan, error, &[1], why)));
        });
    }
}

// req: SEC-002, WIRE-004
#[test]
fn another_datacenter_is_named() {
    let mut sim = sim(60);
    let opts = NodeOpts {
        retry_join_to_first: true,
        host_hcl: vec![String::new(), "datacenter = \"dc2\"".into()],
        ..opts(1, "")
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    sim.client("test", async move {
        c.started().await?;
        wait_until("s2", || c.node(2).is_some()).await?;
        let first = format!("{}:{SERF_WAN}", turmoil::lookup(host(1)));
        let node = c.node(2).unwrap();
        node.membership().wan().unwrap().join(&[first]).await?;
        for (operation, key, why) in [
            (
                "list",
                "",
                "unsu: not asked, as unsu does not reach other datacenters yet; ask an agent there",
            ),
            ("install", "x", "illegal base64 data at input byte 0"),
        ] {
            let rows = ask(1, operation, key).await;
            let of = |r: &KeyringResponse| (r.wan, r.datacenter.clone(), r.num_nodes);
            let n = i64::from(operation == "list");
            let want = [
                (true, "dc1".into(), 2 * n),
                (false, "dc1".into(), n),
                (false, "dc2".into(), 0),
            ];
            assert_eq!(rows.iter().map(of).collect::<Vec<_>>(), want);
            assert_eq!(rows[2].error, why);
        }
        Ok(())
    });
    sim.run().unwrap();
}
