//! `Subscribe` on `0x08`: what its streams say, and what ends them (`agent.md` §11; rulings
//! M10-Q3 to Q17).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/grpc.rs"]
mod client;
mod support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use client::{Status, Stream, call, connect, framed, service, up};
use serde_json::{Value as Json, json};
use support::{
    Cluster, Opts, Result, TICK, addr, capture, enc, heal, host, isolate, rpc, snapshot_call,
    snapshot_header, transfer_leader, wait_until, within,
};
use tokio::time::{Instant, timeout};
use tracing::Level;
use unsu_rpc::subscribe::{
    Event, Indexes, Message as _, Named, Payload, SUBSCRIBE, ServiceHealth, SubscribeRequest,
};
use unsu_server::StreamLimits;
use unsu_structs::{DeregisterRequest, RegisterRequest, TxnRequest};
use unsu_testkit::recorded_message;

const B1: &str = include_str!("../../../fixtures/server/m9/logs/b1-1.txt");
const B6: &str = include_str!("../../../fixtures/server/m10/logs/b6-1.txt");

/// Writes `body`, as the HTTP API takes it at `path`, through host `i`.
async fn put(i: usize, path: &str, body: &Json) -> Result {
    let body = body.clone();
    let (method, request) = match path {
        "/v1/catalog/register" => {
            let request: RegisterRequest = serde_json::from_value(body)?;
            ("Catalog.Register", enc(&request))
        }
        "/v1/catalog/deregister" => {
            let request: DeregisterRequest = serde_json::from_value(body)?;
            ("Catalog.Deregister", enc(&request))
        }
        "/v1/txn" => {
            let request: TxnRequest = serde_json::from_value(json!({ "Ops": body }))?;
            ("Txn.Apply", enc(&request))
        }
        _ => panic!("{path}"),
    };
    rpc(&addr(i), method, &request).await?;
    Ok(())
}

/// An instance `id` of `name` with a port.
fn instance(node: &str, id: &str, name: &str, port: u16) -> Json {
    json!({"Node": node, "Address": "192.0.2.1",
        "Service": {"ID": id, "Service": name, "Port": port}})
}

async fn register(i: usize, request: &Json) -> Result {
    put(i, "/v1/catalog/register", request).await
}

/// The next message, which has to come within a second.
async fn next(stream: &mut Stream) -> Result<Event> {
    let next = timeout(Duration::from_secs(1), stream.next()).await;
    next.map_err(|_| "no message")??
        .map_err(|end| format!("{end:?}").into())
}

/// The end of a stream, whatever comes before.
async fn end(stream: &mut Stream) -> Result<Status> {
    loop {
        if let Err(status) = stream.next().await? {
            return Ok(status);
        }
    }
}

fn healths(event: Event) -> Vec<ServiceHealth> {
    match event.payload.unwrap() {
        Payload::Health(health) => vec![*health],
        Payload::Batch(batch) => batch.events.into_iter().flat_map(healths).collect(),
        other => panic!("{other:?}"),
    }
}

/// The messages up to the end of the snapshot, all with one index, as instances; and the index.
async fn snapshot(stream: &mut Stream) -> Result<(u64, Vec<ServiceHealth>)> {
    let mut instances = Vec::new();
    let mut index = None;
    loop {
        let event = next(stream).await?;
        assert_eq!(*index.get_or_insert(event.index), event.index);
        if event.payload == Some(Payload::EndOfSnapshot(true)) {
            return Ok((event.index, instances));
        }
        instances.extend(healths(event));
    }
}

async fn open(i: usize, request: &SubscribeRequest) -> Result<Stream> {
    let opened = Stream::open(&mut connect(i).await?, request).await?;
    opened.map_err(|end| format!("{end:?}").into())
}

/// The port of the one instance that `event` is about.
fn port(event: Event) -> i32 {
    let [health] = healths(event).try_into().unwrap();
    health.instance.unwrap().service.unwrap().port
}

/// Whether nothing comes for `time`.
async fn silent(stream: &mut Stream, time: Duration) -> bool {
    timeout(time, stream.next()).await.is_err()
}

/// Compares messages of unsu with recorded ones: what differs are the indexes, but not which of them
/// are the same.
#[derive(Default)]
struct Same(BTreeMap<u64, u64>);

impl Same {
    fn index(&mut self, recorded: u64, own: u64) {
        assert_eq!(*self.0.entry(recorded).or_insert(own), own, "{recorded}");
    }

    fn indexes(&mut self, recorded: &mut Option<Indexes>, own: &mut Option<Indexes>) {
        assert_eq!(recorded.is_some(), own.is_some());
        if let (Some(recorded), Some(own)) = (recorded.take(), own.take()) {
            for (recorded, own) in [(recorded.create, own.create), (recorded.modify, own.modify)] {
                assert_eq!(recorded == 0, own == 0);
                self.index(recorded, own);
            }
        }
    }

    fn message(&mut self, recorded: Event, own: Event) {
        self.index(recorded.index, own.index);
        let batch = |event: &Event| matches!(event.payload, Some(Payload::Batch(_)));
        assert_eq!(batch(&recorded), batch(&own), "{own:?}");
        // agent.md §11.6: the order in a batch is no fixed one.
        let sorted = |event| {
            let mut all = healths(event);
            all.sort_by_key(|health| {
                let instance = health.instance.as_ref().unwrap();
                let node = instance.node.as_ref().unwrap().name.clone();
                (node, instance.service.as_ref().unwrap().id.clone())
            });
            all
        };
        let (mut recorded, mut own) = (sorted(recorded), sorted(own));
        assert_eq!(recorded.len(), own.len());
        for (recorded, own) in recorded.iter_mut().zip(&mut own) {
            let (a, b) = (&mut recorded.instance, &mut own.instance);
            let (a, b) = (a.as_mut().unwrap(), b.as_mut().unwrap());
            let (x, y) = (a.node.as_mut().unwrap(), b.node.as_mut().unwrap());
            self.indexes(&mut x.indexes, &mut y.indexes);
            let (x, y) = (a.service.as_mut().unwrap(), b.service.as_mut().unwrap());
            self.indexes(&mut x.indexes, &mut y.indexes);
            // A virtual address, which unsu gives none yet.
            x.tagged_addresses.remove("consul-virtual");
            // Consul has those of the node first; unsu all by ID, as in its plain read.
            a.checks.sort_by(|x, y| x.check_id.cmp(&y.check_id));
            for (x, y) in a.checks.iter_mut().zip(&mut b.checks) {
                self.indexes(&mut x.indexes, &mut y.indexes);
            }
        }
        assert_eq!(recorded, own);
    }
}

/// What the log of B1 did between two of its headings, and what the stream `web` said.
fn recorded(from: &str, to: &str) -> Vec<(String, Json, Vec<Event>)> {
    let part = B1.split_once(from).unwrap().1.split_once(to).unwrap().0;
    let mut steps = Vec::new();
    for line in part.lines() {
        if let Some((_, write)) = line.split_once(" s1: PUT ") {
            let (path, body) = write.split_once(' ').unwrap();
            let mut body = serde_json::Deserializer::from_str(body).into_iter::<Json>();
            let mut body = body.next().unwrap().unwrap();
            // The HTTP API makes numbers of the durations of this one definition.
            if let Some(definition) = body.pointer_mut("/Checks/0/Definition") {
                definition["Interval"] = 11_000_000_000_u64.into();
                definition["Timeout"] = 12_000_000_000_u64.into();
                definition["DeregisterCriticalServiceAfter"] = 780_000_000_000_u64.into();
            }
            steps.push((path.to_owned(), body, Vec::new()));
        } else if let Some((_, message)) = line.split_once(" [web] message ") {
            let message = recorded_message(message).unwrap();
            let event = Event::decode(&*message).unwrap();
            steps.last_mut().unwrap().2.push(event);
        }
    }
    assert_ne!(steps.len(), 0);
    steps
}

// req: WIRE-001
#[test]
fn snapshot_end_and_events_follow_section_11_1() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        let first = recorded("=== one instance with every field", "=== a second instance");
        let [(path, body, messages)] = first.try_into().unwrap();
        put(leader, &path, &body).await?;
        c.converged(&c.all()).await?;
        let mut streams = Vec::new();
        for i in c.all() {
            let mut same = Same::default();
            let mut stream = open(i, &service("web")).await?;
            let [instance, end] = messages.clone().try_into().unwrap();
            same.message(instance, next(&mut stream).await?);
            let own = next(&mut stream).await?;
            assert_eq!(own.payload, end.payload);
            same.index(end.index, own.index);
            streams.push((stream, same));
        }
        for (path, body, messages) in recorded("=== a second instance", "=== 6 instances") {
            put(leader, &path, &body).await?;
            for (stream, same) in &mut streams {
                for recorded in messages.clone() {
                    same.message(recorded, next(stream).await?);
                }
            }
        }
        for (stream, _) in &mut streams {
            assert!(silent(stream, Duration::from_secs(5)).await);
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// The status and the text with which B1 refused the subscription `[name]`.
fn refusal(log: &str, name: &str) -> Status {
    let line = |l: &&str| l.contains(&format!("[{name}] headers ")) && l.contains("grpc-status");
    let line = log.lines().find(line).unwrap();
    let headers = line.split_once("headers ").unwrap().1;
    let headers: Json = serde_json::from_str(headers).unwrap();
    let text = |k: &str| headers[k].as_str().unwrap().to_owned();
    (text("grpc-status"), text("grpc-message"))
}

// req: WIRE-001
#[test]
fn refusals_follow_section_11_1() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let key = Some(Named { key: "web".into() });
        let ask = |topic, all, one: &Option<Named>| SubscribeRequest {
            topic,
            all,
            one: one.clone(),
            datacenter: "dc1".into(),
            ..SubscribeRequest::default()
        };
        let mut cases = vec![
            (ask(0, false, &key), refusal(B1, "topic 0")),
            (ask(19, false, &key), refusal(B1, "topic 19 with a key")),
            (ask(20, false, &key), refusal(B1, "topic 20 with a key")),
            (ask(99, false, &key), refusal(B1, "topic 99")),
            (ask(1, true, &None), refusal(B1, "all of health")),
            (ask(1, false, &None), refusal(B1, "neither")),
        ];
        // ruling: M10-Q15: as for topic 1, with its own name; an empty key is none.
        let (code, text) = refusal(B1, "all of health");
        let text = text.replace("ServiceHealth", "ServiceHealthConnect");
        cases.push((ask(2, true, &None), (code, text)));
        let empty = Some(Named::default());
        cases.push((ask(2, false, &empty), refusal(B1, "neither")));
        // ruling: M10-Q15: everything is refused with the text for one key.
        cases.push((ask(20, true, &None), refusal(B1, "topic 20 with a key")));
        for topic in [3, 7, 18] {
            // unsu text
            let text = format!("unsu serves no events of topic {topic} yet");
            cases.push((ask(topic, true, &None), ("12".into(), text)));
        }
        // ruling: M10-Q16: the text of §11.5, at once; the case of the letters counts.
        let none = "resolver error: resolver produced no addresses";
        assert!(B6.contains(none));
        for name in ["other", "DC1"] {
            let request = SubscribeRequest {
                datacenter: name.into(),
                ..service("web")
            };
            cases.push((request, ("14".into(), none.into())));
        }
        for (request, (code, text)) in cases {
            let a = call(1, SUBSCRIBE, framed(&request.encode_to_vec())).await?;
            assert!(a.data.is_empty() && a.trailers.is_none(), "{a:?}");
            assert_eq!(a.grpc(), (code, text), "{request:?}");
            assert_eq!(a.headers["content-type"], "application/grpc");
        }
        // ruling: M10-Q17: no message, a field of a wrong type, a length that is wrong.
        for body in [vec![], framed(&[0x0a, 1, b'x']), vec![0, 0, 0, 0, 9, 1]] {
            let a = call(1, SUBSCRIBE, body).await?;
            // unsu text
            a.refused("3", "malformed Subscribe request");
        }
        let long = service(&"x".repeat(4096));
        let a = call(1, SUBSCRIBE, framed(&long.encode_to_vec())).await?;
        a.refused("8", "request message larger than 4096 bytes");
        // Served: another field that nobody knows, and no datacenter.
        let request = SubscribeRequest {
            datacenter: String::new(),
            token: "t".into(),
            ..service("web")
        };
        assert_eq!(snapshot(&mut open(1, &request).await?).await?.1, []);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, BQ-4
#[test]
fn connect_answers_as_its_plain_read() {
    let mut sim = support::sim(200);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let mut native = instance("n1", "a", "web", 80);
        native["Service"]["Connect"] = json!({"Native": true});
        register(1, &native).await?;
        let mut request = service("web");
        request.topic = 2;
        let mut stream = open(1, &request).await?;
        // ruling: M10-Q15: none, and no event, as `health/connect/:name` has none.
        let (index, instances) = snapshot(&mut stream).await?;
        assert!(index > 0 && instances.is_empty());
        native["Service"]["Port"] = 81.into();
        register(1, &native).await?;
        assert!(silent(&mut stream, Duration::from_secs(60)).await);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, BQ-4
#[test]
fn an_index_is_answered_with_start_anew() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        register(1, &instance("n1", "a", "web", 80)).await?;
        let (last, _) = snapshot(&mut open(1, &service("web")).await?).await?;
        // agent.md §11.3. ruling: M10-Q13
        for index in [last, 1, 1_000_000] {
            let request = SubscribeRequest {
                index,
                ..service("web")
            };
            let mut stream = open(1, &request).await?;
            let first = next(&mut stream).await?;
            assert_eq!(first.encode_to_vec(), recorded_message("{3: 1}").unwrap());
            let (index, instances) = snapshot(&mut stream).await?;
            assert_eq!((index, instances.len()), (last, 1));
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001
#[test]
fn any_spelling_is_one_view() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        register(1, &instance("n1", "a", "web", 80)).await?;
        let mut streams = Vec::new();
        for name in ["web", "WEB"] {
            let mut stream = open(1, &service(name)).await?;
            assert_eq!(snapshot(&mut stream).await?.1.len(), 1);
            streams.push(stream);
        }
        assert_eq!(c.server(1).unwrap().subscriptions().views, 1);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, BQ-4
#[test]
fn a_change_arrives_at_once() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        register(leader, &instance("n1", "a", "web", 1)).await?;
        for i in c.all() {
            // Else the last change of the round before is an event here.
            c.converged(&c.all()).await?;
            let mut stream = open(i, &service("web")).await?;
            snapshot(&mut stream).await?;
            let server = c.server(i).unwrap();
            for port in [2, 3, 4] {
                let write = instance("n1", "a", "web", port);
                tokio::task::spawn_local(async move { register(leader, &write).await.unwrap() });
                let applied = async {
                    loop {
                        let s = server.reader().snapshot();
                        if s.service_nodes("web")
                            .any(|(_, s)| s.port == i64::from(port))
                        {
                            return Instant::now();
                        }
                        tokio::time::sleep(TICK).await;
                    }
                };
                let arrived = async {
                    let event = next(&mut stream).await.unwrap();
                    (self::port(event), Instant::now())
                };
                let (applied, (got, arrived)) = tokio::join!(applied, arrived);
                assert_eq!(got, i32::from(port));
                assert!(arrived - applied <= Duration::from_millis(50));
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// A stream of `web` that takes nothing more after its window: 16 KiB.
async fn slow_reader(i: usize) -> Result<Stream> {
    reader_of(i, &service("web"), 16 << 10).await
}

/// The stream of `request` for a client that takes `window` bytes and nothing more.
async fn reader_of(i: usize, request: &SubscribeRequest, window: u32) -> Result<Stream> {
    let mut io = turmoil::net::TcpStream::connect(addr(i)).await?;
    tokio::io::AsyncWriteExt::write_all(&mut io, &[0x08]).await?;
    let mut builder = h2::client::Builder::new();
    builder.initial_window_size(window);
    let (mut send, conn) = builder.handshake(io).await?;
    tokio::spawn(conn);
    let mut stream = Stream::open(&mut send, request).await?.unwrap();
    stream.reads = false;
    Ok(stream)
}

// req: WIRE-001, STS-5, ARC-6
#[test]
fn a_slow_reader_holds_up_nobody() {
    let mut sim = support::sim(300);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        // 20 instances of 4 KiB each, more than a small window.
        let node = |i: u16, port: u16| {
            let mut request = instance(&format!("n{i:02}"), "a", "web", port);
            request["Check"] = json!({"Node": format!("n{i:02}"), "CheckID": "c",
                "ServiceID": "a", "Output": "x".repeat(4096)});
            request
        };
        for i in 0..20 {
            register(1, &node(i, 1)).await?;
        }
        let ports = Arc::new(Mutex::new(vec![0; 98]));
        let mut send = connect(1).await?;
        for i in 0..98 {
            if i % 10 == 0 {
                send = connect(1).await?;
            }
            let mut stream = Stream::open(&mut send, &service("web")).await?.unwrap();
            let ports = Arc::clone(&ports);
            tokio::spawn(async move {
                snapshot(&mut stream).await.unwrap();
                while let Ok(event) = stream.next().await.unwrap() {
                    ports.lock().unwrap()[i] = port(event);
                }
            });
        }
        let (mut never, mut late) = (slow_reader(1).await?, slow_reader(1).await?);
        let once = c.server(1).unwrap().subscriptions().bytes;
        let start = Instant::now();
        let mut took = Vec::new();
        for i in 0..200_u16 {
            let write = Instant::now();
            register(1, &node(i % 20, i + 2)).await?;
            took.push(write.elapsed());
            let open = c.server(1).unwrap().subscriptions();
            // The version that the slow ones send with the records of its rows, and the latest.
            let held = open.bytes + open.old_bytes;
            assert!(held <= 4 * once, "{held} of {once}");
        }
        assert!(took[199] <= took[0] + TICK, "{took:?}");
        within(Duration::from_secs(1), "the last state", || {
            ports.lock().unwrap().iter().all(|port| *port == 201)
        })
        .await?;
        tokio::time::sleep_until(start + Duration::from_secs(30)).await;
        late.read_again()?;
        let (_, instances) = snapshot(&mut late).await?;
        assert_eq!(instances.len(), 20);
        let all = healths(next(&mut late).await?);
        let port_of =
            |h: &ServiceHealth| h.instance.as_ref().unwrap().service.as_ref().unwrap().port;
        let mut all: Vec<_> = all.iter().map(port_of).collect();
        all.sort_unstable();
        assert_eq!(all, (182..=201).collect::<Vec<_>>());
        // ruling: M10-Q4: 60 s, then the text of §11.3.
        let status = timeout(Duration::from_secs(40), end(&mut never)).await??;
        assert_eq!(status, client::restored());
        assert!(start.elapsed() > Duration::from_secs(59));
        // The one that reads again stays.
        register(1, &node(0, 999)).await?;
        assert_eq!(port(next(&mut late).await?), 999);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, STS-5, ARC-6
#[test]
fn the_streams_furthest_behind_make_room() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        register(1, &instance("n2", "a", "db", 1)).await?;
        let mut db = open(1, &service("db")).await?;
        assert_eq!(snapshot(&mut db).await?.1.len(), 1);
        // 100 instances of one node, 4 MiB together.
        for i in 0..100 {
            let id = format!("a{i}");
            let mut request = instance("n1", &id, "web", 1);
            request["Check"] = json!({"Node": "n1", "CheckID": id, "ServiceID": id,
                "Output": "x".repeat(40 << 10)});
            register(1, &request).await?;
        }
        // Each takes 16 KiB of another version, which costs 12 MiB: its rows, their records and its
        // step. ruling: M10-Q20: 64 MiB for all of those.
        let mut slow = Vec::new();
        for i in 0..24 {
            slow.push(slow_reader(1).await?);
            tokio::time::sleep(Duration::from_millis(50)).await;
            let address = json!({"Node": "n1", "Address": format!("192.0.2.{i}")});
            register(1, &address).await?;
            register(1, &instance("n2", "a", "db", i + 2)).await?;
            assert_eq!(port(next(&mut db).await?), i32::from(i) + 2);
        }
        // What waits for them goes after a second.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let open = c.server(1).unwrap().subscriptions();
        assert!(open.old_bytes <= 64 << 20, "{open:?}");
        assert!(open.old_bytes > 48 << 20, "{open:?}");
        let mut ended = Vec::new();
        for stream in &mut slow {
            let end = timeout(Duration::from_millis(100), end(stream)).await;
            ended.push(end.is_ok());
            if let Ok(end) = end {
                // unsu text
                let text = "this client reads too slowly: too many old states wait for it";
                assert_eq!(end?, ("14".to_owned(), text.to_owned()));
            }
        }
        let first = ended.iter().take_while(|ended| **ended).count();
        assert!((18..21).contains(&first), "{ended:?}");
        assert!(!ended[first..].contains(&true), "{ended:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, ARC-6
#[test]
fn a_dead_client_is_noticed() {
    let mut sim = support::sim(400);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    // The client that lives has a host of its own.
    sim.client("lives", async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let mut stream = open(1, &service("db")).await?;
        snapshot(&mut stream).await?;
        assert!(silent(&mut stream, Duration::from_secs(200)).await);
        Ok(())
    });
    sim.client("test", async move {
        up(&c).await?;
        let mut stream = open(1, &service("web")).await?;
        snapshot(&mut stream).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let open = || c.server(1).unwrap().subscriptions().views;
        assert_eq!(open(), 2);
        // agent.md §11.4: an agent answers PINGs. ruling: M10-Q12
        turmoil::hold("test", host(1));
        within(Duration::from_secs(61), "the end of the stream", || {
            open() == 1
        })
        .await?;
        tokio::time::sleep(Duration::from_secs(100)).await;
        assert_eq!(open(), 1);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, STS-5, ARC-6
#[test]
fn a_client_without_a_window_makes_room_too() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        for i in 0..100 {
            let id = format!("a{i}");
            let mut request = instance("n1", &id, "web", 1);
            request["Check"] = json!({"Node": "n1", "CheckID": id, "ServiceID": id,
                "Output": "x".repeat(40 << 10)});
            register(1, &request).await?;
        }
        // Each waits already with the message that it has to forget what it knows.
        let mut slow = Vec::new();
        for i in 0..12 {
            let request = SubscribeRequest {
                index: 7,
                ..service("web")
            };
            slow.push(reader_of(1, &request, 0).await?);
            tokio::time::sleep(Duration::from_millis(50)).await;
            let address = json!({"Node": "n1", "Address": format!("192.0.2.{i}")});
            register(1, &address).await?;
        }
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let open = c.server(1).unwrap().subscriptions();
        assert!(open.old_bytes <= 64 << 20, "{open:?}");
        let end = timeout(Duration::from_millis(100), end(&mut slow[0])).await?;
        assert_eq!(end?.0, "14");
        assert!(
            timeout(Duration::from_millis(100), slow[11].next())
                .await
                .is_err()
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, STS-5
#[test]
fn a_reset_stream_is_gone() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let mut send = connect(1).await?;
        let mut streams = Vec::new();
        for name in ["web", "db"] {
            let mut stream = Stream::open(&mut send, &service(name)).await?.unwrap();
            snapshot(&mut stream).await?;
            streams.push(stream);
        }
        let views = || c.server(1).unwrap().subscriptions().views;
        assert_eq!(views(), 2);
        // agent.md §11.2: code 8.
        streams[0].send.send_reset(h2::Reason::CANCEL);
        within(Duration::from_millis(50), "the end of the view", || {
            views() == 1
        })
        .await?;
        assert!(silent(&mut streams[1], Duration::from_secs(1)).await);
        drop(send);
        drop(streams);
        wait_until("the end of the connection", || views() == 0).await
    });
    sim.run().unwrap();
}

/// The ports of `web` in the snapshot of `stream`.
async fn ports(stream: &mut Stream) -> Result<Vec<i32>> {
    let (_, instances) = snapshot(stream).await?;
    let port = |h: ServiceHealth| h.instance.unwrap().service.unwrap().port;
    Ok(instances.into_iter().map(port).collect())
}

// req: WIRE-001, STS-5
#[test]
fn a_restore_ends_every_stream() {
    let mut sim = support::sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        register(leader, &instance("n1", "a", "web", 1)).await?;
        let save = snapshot_header(0, false, "");
        let (_, archive) = snapshot_call(&addr(leader), &save, None, true).await?;
        let archive = Arc::new(archive);
        // The state that comes back has a lower index each time.
        for round in 0..100_u64 {
            register(leader, &instance("n1", "a", "web", 2)).await?;
            c.converged(&c.all()).await?;
            let mut streams = Vec::new();
            for i in c.all() {
                for topic in [1, 2] {
                    let mut request = service("web");
                    request.topic = topic;
                    let mut stream = open(i, &request).await?;
                    let web = if topic == 1 { vec![2] } else { vec![] };
                    assert_eq!(ports(&mut stream).await?, web);
                    streams.push(stream);
                }
            }
            let sent = Arc::clone(&archive);
            let restore = tokio::task::spawn_local(async move {
                let header = snapshot_header(1, false, "");
                let reply = snapshot_call(&addr(leader), &header, Some(&sent), true).await;
                assert_eq!(reply.unwrap().0.error, "");
            });
            // One more at each, some time before, in or after it.
            tokio::time::sleep(Duration::from_millis(round * 7 % 23)).await;
            let mut late = Vec::new();
            for i in c.all() {
                let mut stream = open(i, &service("web")).await?;
                late.push((ports(&mut stream).await?, stream));
            }
            restore.await?;
            for stream in &mut streams {
                let end = timeout(Duration::from_secs(1), end(stream)).await??;
                assert_eq!(end, client::restored());
            }
            for (ports, stream) in &mut late {
                if *ports == [2] {
                    let end = timeout(Duration::from_secs(1), end(stream)).await??;
                    assert_eq!(end, client::restored(), "{round}");
                } else {
                    assert_eq!(*ports, [1]);
                }
            }
            for i in c.all() {
                assert_eq!(ports(&mut open(i, &service("web")).await?).await?, [1]);
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, STS-5
#[test]
fn a_new_leader_ends_nothing() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        // agent.md §11.3. ruling: M10-Q7
        let mut leader = up(&c).await?;
        register(leader, &instance("n1", "a", "web", 1)).await?;
        c.converged(&c.all()).await?;
        let mut streams = Vec::new();
        for i in c.all() {
            let mut stream = open(i, &service("web")).await?;
            assert_eq!(ports(&mut stream).await?, [1]);
            streams.push((i, stream));
        }
        for port in [2, 3] {
            let old = leader;
            if port == 2 {
                transfer_leader(old).await?;
            } else {
                c.crash(old);
                streams.retain(|(i, _)| *i != old);
            }
            wait_until("another leader", || {
                let now = c.leader(&c.running());
                leader = now.unwrap_or(old);
                leader != old && c.server(leader).unwrap().leader_addr() == Some(addr(leader))
            })
            .await?;
            register(leader, &instance("n1", "a", "web", port)).await?;
            for (_, stream) in &mut streams {
                assert_eq!(self::port(next(stream).await?), i32::from(port));
            }
        }
        assert_eq!(streams.len(), 2);
        Ok(())
    });
    cc.run(&mut sim);
}

/// Each server keeps few entries, so that one that was away gets a snapshot.
fn short_logs() -> Opts {
    Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    }
}

// req: WIRE-001, STS-5
#[test]
fn a_snapshot_from_the_leader_ends_the_streams() {
    let mut sim = support::sim(300);
    let c = Cluster::start(&mut sim, 3, &short_logs());
    sim.client("test", async move {
        let leader = up(&c).await?;
        register(leader, &instance("n1", "a", "web", 1)).await?;
        c.converged(&c.all()).await?;
        let lag = c.all().into_iter().find(|i| *i != leader).unwrap();
        let rest: Vec<_> = c.all().into_iter().filter(|i| *i != lag).collect();
        let mut stream = open(lag, &service("web")).await?;
        assert_eq!(ports(&mut stream).await?, [1]);
        isolate(lag, &rest);
        for port in 2..50 {
            register(leader, &instance("n1", "a", "web", port)).await?;
        }
        c.purged_past(&rest, lag).await?;
        // ruling: M10-Q7: without a leader it stays, and a new one gets the last state.
        wait_until("no leader", || {
            c.server(lag).unwrap().leader_addr().is_none()
        })
        .await?;
        assert!(silent(&mut stream, Duration::from_secs(5)).await);
        assert_eq!(ports(&mut open(lag, &service("web")).await?).await?, [1]);
        heal(lag, &rest);
        let end = timeout(Duration::from_secs(20), end(&mut stream)).await??;
        assert_eq!(end, client::restored());
        // The last writes can come behind the snapshot.
        c.converged(&c.all()).await?;
        assert_eq!(ports(&mut open(lag, &service("web")).await?).await?, [49]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, STS-5
#[test]
fn a_cut_off_server_goes_on() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = up(&c).await?;
        register(leader, &instance("n1", "a", "web", 1)).await?;
        c.converged(&c.all()).await?;
        // agent.md §11.4, as the follower and as the leader. ruling: M10-Q7
        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        let mut leader = leader;
        for (cut, port) in [(follower, 2), (leader, 3)] {
            let rest: Vec<_> = c.all().into_iter().filter(|i| *i != cut).collect();
            let mut stream = open(cut, &service("web")).await?;
            let before = ports(&mut stream).await?;
            isolate(cut, &rest);
            wait_until("a leader of the others", || {
                leader = c.leader(&rest).unwrap_or(leader);
                rest.contains(&leader) && c.server(cut).unwrap().leader_addr().is_none()
            })
            .await?;
            register(leader, &instance("n1", "a", "web", port)).await?;
            assert!(silent(&mut stream, Duration::from_secs(10)).await);
            assert_eq!(ports(&mut open(cut, &service("web")).await?).await?, before);
            heal(cut, &rest);
            let event = timeout(Duration::from_secs(10), stream.next()).await??;
            assert_eq!(self::port(event.unwrap()), i32::from(port));
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, STS-5
#[test]
fn a_server_that_catches_up_never_says_none() {
    let mut sim = support::sim(600);
    let c = Cluster::start(&mut sim, 3, &short_logs());
    let cc = c.clone();
    sim.client("test", async move {
        // Host 3 has an empty directory, then the state before 100 writes; each time it hears of no
        // leader for a while. ruling: M10-Q9
        let rest = [1, 2];
        let mut last = 1;
        up(&c).await?;
        for empty in [true, false] {
            c.crash(3);
            wait_until("the stop", || c.server(3).is_none()).await?;
            let leader = c.wait_leader(&rest).await?;
            if empty {
                for entry in std::fs::read_dir(c.dir(3))? {
                    let path = entry?.path();
                    if path.is_dir() {
                        std::fs::remove_dir_all(path)?;
                    } else {
                        std::fs::remove_file(path)?;
                    }
                }
            }
            for _ in 0..100 {
                last += 1;
                register(leader, &instance("n1", "a", "web", last)).await?;
            }
            c.purge(&rest).await?;
            isolate(3, &rest);
            c.restart(3);
            wait_until("the start", || c.server(3).is_some()).await?;
            let started = Instant::now();
            let (mut refused, mut served) = (0, 0);
            while served < 20 {
                // Its own clock measures the pause before it asks a leader again.
                c.clock(3).advance(Duration::from_millis(100));
                if started.elapsed() > Duration::from_secs(12) {
                    heal(3, &rest);
                }
                let asked = Instant::now();
                match Stream::open(&mut connect(3).await?, &service("web")).await? {
                    Err((code, text)) => {
                        // unsu text
                        let why = "this server has not caught up with the leader since its start";
                        assert_eq!((&*code, &*text), ("14", why));
                        refused += 1;
                    }
                    Ok(mut stream) => {
                        assert_eq!(ports(&mut stream).await?, [i32::from(last)]);
                        served += 1;
                    }
                }
                assert!(asked.elapsed() < Duration::from_millis(5_100));
            }
            assert!(refused >= 2, "{refused}");
        }
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-001, ARC-6
#[test]
fn a_stop_does_not_wait_for_streams() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let mut streams = Vec::new();
        for _ in 0..10 {
            let mut send = connect(1).await?;
            for i in 0..50 {
                let name = format!("web-{i}");
                let mut stream = Stream::open(&mut send, &service(&name)).await?.unwrap();
                snapshot(&mut stream).await?;
                streams.push(stream);
            }
        }
        let start = Instant::now();
        c.take(1).unwrap().shutdown().await;
        assert!(start.elapsed() < Duration::from_secs(1));
        // ruling: M10-Q8
        for stream in &mut streams {
            assert_eq!(end(stream).await?, client::stopped());
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, ARC-6
#[test]
fn a_connection_takes_many_streams() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let mut send = connect(1).await?;
        let mut streams = Vec::new();
        for i in 0..1000 {
            let request = service(&format!("web-{i}"));
            let mut stream = Stream::open(&mut send, &request).await?.unwrap();
            assert_eq!(ports(&mut stream).await?, [0; 0]);
            streams.push(stream);
        }
        let open = c.server(1).unwrap().subscriptions();
        assert_eq!((open.streams, open.views), (1000, 1000));
        Ok(())
    });
    sim.run().unwrap();
}

/// A server with `limits` takes three streams of different services, and refuses a fourth with status
/// 14 and `text` until one of them ends; the log has a `line` a minute at most.
fn fourth_is_refused(limits: StreamLimits, text: &'static str, line: &'static str) {
    let logs = capture::Logs::default();
    let seen = logs.clone();
    tracing::subscriber::with_default(logs, || {
        let mut sim = support::sim(200);
        let opts = Opts {
            stream_limits: Some(limits),
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 1, &opts);
        sim.client("test", async move {
            up(&c).await?;
            let mut send = connect(1).await?;
            let mut streams = Vec::new();
            for name in ["a", "b", "c"] {
                let mut stream = Stream::open(&mut send, &service(name)).await?.unwrap();
                snapshot(&mut stream).await?;
                streams.push(stream);
            }
            // ruling: M10-Q9: at once, and the connection stays.
            let refused = async |send: &mut _| {
                let start = Instant::now();
                let end = Stream::open(send, &service("d")).await.unwrap();
                assert_eq!(end.err(), Some(("14".to_owned(), text.to_owned())));
                assert!(start.elapsed() <= 10 * TICK);
            };
            for _ in 0..3 {
                refused(&mut send).await;
            }
            assert_eq!(seen.count(Level::WARN, line), 1);
            tokio::time::sleep(Duration::from_secs(61)).await;
            refused(&mut send).await;
            assert_eq!(seen.count(Level::WARN, line), 2);
            assert!(silent(&mut streams[0], Duration::from_secs(1)).await);
            streams[2].send.send_reset(h2::Reason::CANCEL);
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut stream = Stream::open(&mut send, &service("d")).await?.unwrap();
            snapshot(&mut stream).await?;
            Ok(())
        });
        sim.run().unwrap();
    });
}

// req: WIRE-001, ARC-6
#[test]
fn a_full_server_sends_agents_to_another() {
    // rulings: M10-Q9, Q11; unsu texts.
    let limits = StreamLimits::default();
    fourth_is_refused(
        StreamLimits {
            of_one: 3,
            ..limits
        },
        "this client has 3 subscriptions open at this server",
        "a client has 3 subscriptions open",
    );
    fourth_is_refused(
        StreamLimits { all: 3, ..limits },
        "this server has 3 subscriptions open",
        "3 subscriptions are open",
    );
    fourth_is_refused(
        StreamLimits {
            bytes: 3 * (4 << 10) + 1000,
            ..limits
        },
        "this server holds as many subscribed services as it may",
        "the services that agents subscribe to take more than",
    );
}

// req: WIRE-001, WIRE-007, ARC-6
#[test]
fn other_calls_keep_their_sixteen() {
    let mut sim = support::sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let mut send = connect(1).await?;
        let mut streams = Vec::new();
        for _ in 0..20 {
            streams.push(Stream::open(&mut send, &service("web")).await?.unwrap());
        }
        // agent.md §11.2 has both on one connection. The streams take no place of the calls.
        for _ in 0..20 {
            let (response, _stream) =
                client::send_call(&mut send, "s", "/x/y", framed(&[])).await?;
            let a = client::answer(response).await?;
            a.refused("12", "unknown method /x/y");
        }
        for stream in &mut streams {
            snapshot(stream).await?;
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-001, STS-5, ARC-6
#[test]
fn a_large_service_is_refused_by_name() {
    let logs = capture::Logs::default();
    let seen = logs.clone();
    tracing::subscriber::with_default(logs, || {
        let mut sim = support::sim(120);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            up(&c).await?;
            register(1, &instance("n1", "a", "web", 1)).await?;
            let mut send = connect(1).await?;
            let mut web = Stream::open(&mut send, &service("web")).await?.unwrap();
            assert_eq!(ports(&mut web).await?, [1]);
            let mut huge = Stream::open(&mut send, &service("huge")).await?.unwrap();
            assert_eq!(ports(&mut huge).await?, [0; 0]);
            // Its checks take more than 8 MiB: the largest message that an agent takes.
            register(1, &instance("n1", "h", "huge", 1)).await?;
            assert_eq!(port(next(&mut huge).await?), 1);
            for i in 0..3 {
                let check = json!({"Node": "n1", "CheckID": format!("c{i}"), "ServiceID": "h",
                    "Output": "x".repeat(3 << 20)});
                let request = json!({"Node": "n1", "Address": "192.0.2.1", "Check": check});
                register(1, &request).await?;
            }
            // ruling: M10-Q10; unsu text.
            let why = "one instance is larger than 8 MiB by itself, which no agent takes: register fewer \
                instances, or with less metadata and shorter check outputs";
            let why = ("8".to_owned(), why.to_owned());
            assert_eq!(end(&mut huge).await?, why);
            let again = Stream::open(&mut send, &service("huge")).await?;
            assert_eq!(again.err(), Some(why));
            assert_eq!(seen.count(Level::WARN, "the service \"huge\""), 1);
            // The other one goes on.
            register(1, &instance("n1", "a", "web", 2)).await?;
            assert_eq!(port(next(&mut web).await?), 2);
            Ok(())
        });
        sim.run().unwrap();
    });
}
