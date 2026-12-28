//! What port 8300 takes from one request, one stream and all clients (rulings M5-Q86 to Q88), on
//! turmoil clusters.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod support;

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use kiyome_codec::MAX_DEPTH;
use kiyome_rpc::EMPTY_MAP;
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use support::{Cluster, Opts, PORT, Raw, Result, archive_of, enc, raw, rpc, sim};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::time::Instant;
use tracing::Level;
use turmoil::net::TcpStream;
use unsu_fsm::Fsm;
use unsu_server::RestoreError;
use unsu_structs::{IndexedNodeServices, NodeSpecificRequest, SnapshotRequest};

const S: Duration = Duration::from_secs(1);

/// A msgpack map of a few short keys. By hand: the encoder's own stack would not hold the deep ones.
fn map(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = vec![0x80 | u8::try_from(entries.len()).unwrap()];
    for (key, value) in entries {
        out.extend(enc(key));
        out.extend_from_slice(value);
    }
    out
}

/// A service that is `structs` inside each other: the service, its `Connect`, the sidecar in that,
/// its `Connect`, and so on.
fn service(structs: usize) -> Vec<u8> {
    let mut inner = map(&[]);
    for level in (2..structs).rev() {
        let sidecar = level % 2 == 0;
        let key = if sidecar { "SidecarService" } else { "Connect" };
        inner = map(&[(key, &inner)]);
    }
    map(&[("Service", &enc(&"web")), ("Connect", &inner)])
}

/// A `Catalog.Register` of `structs` inside each other.
fn register(structs: usize) -> Vec<u8> {
    map(&[
        ("Node", &enc(&"n")),
        ("Address", &enc(&"192.0.2.1")),
        ("Service", &service(structs - 1)),
    ])
}

/// A `Catalog.Register` of `levels` inside each other: the lists in the `Config` of a proxy.
fn lists(levels: usize) -> Vec<u8> {
    let config = map(&[("a", &[&vec![0x91; levels - 5][..], &[0x90]].concat())]);
    let service = map(&[
        ("Service", &enc(&"deep")),
        ("Proxy", &map(&[("Config", &config)])),
    ]);
    map(&[
        ("Node", &enc(&"n")),
        ("Address", &enc(&"192.0.2.1")),
        ("Service", &service),
    ])
}

/// A `Txn.Apply` of `structs` inside each other, whose node [`register`] has made.
fn txn(structs: usize) -> Vec<u8> {
    let set = map(&[
        ("Verb", &enc(&"set")),
        ("Node", &enc(&"n")),
        ("Service", &service(structs - 3)),
    ]);
    let mut ops = vec![0x91];
    ops.extend(map(&[("Service", &set)]));
    map(&[("Ops", &ops)])
}

/// Runs `test` against a server that leads; its log lines go to `logs`.
fn on_server<T: Future<Output = Result> + 'static>(
    logs: &support::capture::Logs,
    test: impl FnOnce() -> T + 'static,
) {
    let mut sim = sim(200);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        test().await
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run()).unwrap();
}

/// Runs `test` where this process may have `files` open files, which servers read at their start.
/// Connections of the simulation take none.
fn with_files(files: u64, test: impl FnOnce()) {
    // `cargo test` runs the tests of this file in one process, which has one limit.
    static LIMIT: Mutex<()> = Mutex::new(());
    let _alone = LIMIT.lock().unwrap_or_else(PoisonError::into_inner);
    let nofile = Resource::RLIMIT_NOFILE;
    let (soft, hard) = getrlimit(nofile).unwrap();
    setrlimit(nofile, files, hard).unwrap();
    test();
    setrlimit(nofile, soft, hard).unwrap();
}

/// Whether the server closes a new connection to host `i` at once and without a byte.
async fn refused(i: usize) -> bool {
    let mut io = TcpStream::connect((support::host(i), PORT)).await.unwrap();
    let read = tokio::time::timeout(S, io.read(&mut [0; 1])).await;
    assert!(matches!(read, Err(_) | Ok(Ok(0) | Err(_))), "{read:?}");
    read.is_ok()
}

/// What the server still sends on the stream until it ends it.
async fn rest(s: &mut Raw) -> Vec<u8> {
    let mut all = Vec::new();
    s.io().read_to_end(&mut all).await.unwrap();
    all
}

/// That a call on `s` is answered.
async fn answers(s: &mut Raw) -> Result {
    let (error, _) = s.call("Status.Leader", &EMPTY_MAP).await?;
    assert_eq!(error, "");
    Ok(())
}

// req: WIRE-001, ARC-6, SEC-009
#[test]
fn nested_sidecars_are_refused() {
    // ruling: M5-Q86
    on_server(&support::capture::Logs::default(), async || {
        let s1 = support::addr(1);
        let methods = [
            ("Catalog.Register", register as fn(usize) -> Vec<u8>),
            ("Txn.Apply", txn),
        ];
        let mut raw = Raw::open(&s1).await?;
        for (method, body) in methods {
            for structs in [40, 48] {
                let (error, _) = raw.call(method, &body(structs)).await?;
                assert_eq!(error, "", "{method}, {structs}");
            }
            for structs in [49, MAX_DEPTH] {
                let mut deep = raw.stream().await?;
                let (error, reply) = deep.call(method, &body(structs)).await?;
                let text = "codec.decoder: ";
                assert!(error.starts_with(text), "{method}, {structs}: {error}");
                assert_eq!(reply, EMPTY_MAP);
                // The stream ends, the session goes on.
                assert_eq!(rest(&mut deep).await, b"");
                answers(&mut raw.stream().await?).await?;
            }
        }
        // The last one that was taken is there as it was sent.
        let node = enc(&NodeSpecificRequest {
            node: "n".into(),
            ..NodeSpecificRequest::default()
        });
        let found = rpc(&s1, "Catalog.NodeServices", &node).await?;
        let found: IndexedNodeServices = kiyome_codec::from_slice(&found)?;
        let services = found.node_services.unwrap().services.unwrap();
        let web = services.values().next().unwrap().as_ref().unwrap();
        let mut sidecars = 0;
        let mut next = web.connect.sidecar_service.as_deref();
        while let Some(sidecar) = next {
            sidecars += 1;
            next = sidecar
                .connect
                .as_deref()
                .and_then(|c| c.sidecar_service.as_deref());
        }
        // 45 structs of the service, every second a `Connect`.
        assert_eq!(sidecars, 22);
        Ok(())
    });
}

// req: WIRE-001, SNAP-002
#[test]
fn an_entry_and_an_archive_have_no_such_limit() {
    // rulings: M5-Q86, M5-Q92: they hold only what passed.
    let mut fsm = Fsm::new();
    fsm.apply(1, 0, &raw(0, &register(60))).unwrap();
    fsm.apply(2, 0, &raw(0, &lists(249))).unwrap();
    let mut restored = Fsm::new();
    restored.restore(&archive_of(2, &fsm)).unwrap();
    assert_eq!(archive_of(2, &restored), archive_of(2, &fsm));
}

// req: ARC-6, SNAP-001, SNAP-002
#[test]
fn a_restore_nests_no_deeper_than_a_request() {
    // ruling: M5-Q92: a reader of the answers ends at 256 levels, and HTTP asks such a reader.
    let mut sim = sim(200);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let s = c.server(1).unwrap();
        // What a request may hold comes back from its own backup, wherever its nesting ends.
        for body in [register(47), register(48), lists(240)] {
            rpc(&support::addr(1), "Catalog.Register", &body).await?;
            let (_, mut saved) = s.save_snapshot(SnapshotRequest::default()).await?;
            let mut archive = Vec::new();
            saved.read_to_end(&mut archive).await?;
            drop(saved);
            s.restore(archive).await?;
        }
        let before = s.metrics().borrow().last_log_index;
        for body in [register(51), lists(241), lists(256)] {
            let mut fsm = Fsm::new();
            fsm.apply(1, 0, &raw(0, &body)).unwrap();
            let e = s.restore(archive_of(1, &fsm)).await.unwrap_err();
            assert!(matches!(e, RestoreError::Refused(_)), "{e}");
            assert!(
                e.to_string().contains(" inside each other")
                    || e.to_string().contains("nesting deeper"),
                "{e}"
            );
        }
        assert_eq!(s.metrics().borrow().last_log_index, before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-6, WIRE-004
#[test]
fn all_connections_have_a_limit() {
    // ruling: M5-Q87: a quarter of the open files.
    let logs = support::capture::Logs::default();
    let seen = logs.clone();
    let test = async move || {
        let s1 = support::addr(1);
        // Those of the start have ended.
        tokio::time::sleep(6 * S).await;
        let mut open = Vec::new();
        for _ in 0..16 {
            open.push(Raw::open(&s1).await?);
        }
        for _ in 0..3 {
            assert!(refused(1).await);
        }
        let warned = || seen.count(Level::WARN, "too many open connections on the RPC port");
        assert_eq!(warned(), 1, "{:?}", seen.lines());
        // At most one line a minute, which says how many were left out.
        tokio::time::sleep(60 * S).await;
        assert!(refused(1).await && refused(1).await);
        assert_eq!(warned(), 2, "{:?}", seen.lines());
        assert_eq!(seen.count(Level::WARN, "left_out=2"), 1);
        for raw in &mut open {
            answers(raw).await?;
        }
        open.pop().unwrap().driver.abort();
        tokio::time::sleep(S).await;
        answers(&mut Raw::open(&s1).await?).await
    };
    with_files(64, || on_server(&logs, test));
}

// req: ARC-6, WIRE-004, RFT-004
#[test]
fn strangers_do_not_lock_out_the_servers() {
    // ruling: M5-Q87: each Raft request dials anew, so a follower whose port is full would hear no
    // heartbeat, win an election and get no forwarded call.
    let mut sim = sim(200);
    let opts = Opts {
        ip_addrs: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        c.converged(&c.all()).await?;
        let full = 1 + leader % 3;
        let to = support::addr(full);
        let mut strangers = Vec::new();
        while !refused(full).await {
            let mut raw = Raw::open(&to).await?;
            answers(&mut raw).await?;
            strangers.push(raw);
        }
        assert!(strangers.len() <= 20, "{}", strangers.len());
        let term = c.server(leader).unwrap().metrics().borrow().current_term;
        for i in 0..40 {
            tokio::time::sleep(S).await;
            // Through the full one, and on the leader.
            let write = support::kv_set(&format!("full/{i}"), b"v".to_vec());
            let (error, _) = strangers[0].call("KVS.Apply", &write[1..]).await?;
            assert_eq!(error, "", "{i} s");
            let write = support::kv_set(&format!("leader/{i}"), b"v".to_vec());
            rpc(&support::addr(leader), "KVS.Apply", &write[1..]).await?;
        }
        assert!(refused(full).await);
        let metrics = c.server(full).unwrap().metrics();
        assert_eq!(metrics.borrow().current_term, term);
        assert_eq!(c.wait_leader(&c.all()).await?, leader);
        c.converged(&c.all()).await?;
        Ok(())
    });
    with_files(80, || sim.run().unwrap());
}

// req: WIRE-004, ARC-6
#[test]
fn a_header_that_stalls_ends_its_stream() {
    // rpc.md §9.20, ruling: M5-Q88
    on_server(&support::capture::Logs::default(), async || {
        let mut raw = Raw::open(&support::addr(1)).await?;
        let mut idle = raw.stream().await?;
        let five = |took: Duration| {
            let bounds = 5 * S..5 * S + 10 * support::TICK;
            assert!(bounds.contains(&took), "{took:?}");
        };
        // On a new stream and on one that has answered a call.
        let mut used = raw.stream().await?;
        answers(&mut used).await?;
        for mut stalled in [raw.stream().await?, used] {
            let start = Instant::now();
            stalled.io().write_all(&[0x82]).await?;
            stalled.io().flush().await?;
            tokio::time::sleep(3 * S).await;
            answers(&mut raw).await?;
            assert_eq!(rest(&mut stalled).await, b"");
            five(start.elapsed());
        }
        // A header and half a body, as before.
        let mut body = raw.stream().await?;
        let start = Instant::now();
        body.send("Status.Leader", &[0x81]).await?;
        assert_eq!(body.reply().await?.1, "i/o deadline reached");
        five(start.elapsed());
        assert_eq!(rest(&mut body).await, b"");

        // Without a byte neither a stream nor a session ends.
        let mut silent = Raw::open(&support::addr(1)).await?;
        tokio::time::sleep(60 * S).await;
        answers(&mut idle).await?;
        answers(&mut silent).await?;
        answers(&mut raw).await
    });
}
