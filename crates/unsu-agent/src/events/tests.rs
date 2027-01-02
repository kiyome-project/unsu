use std::collections::BTreeMap;

use kiyome_gossip::internals::serf::{SerfMsg, UserEvent, decode_serf, encode_serf};
use proptest::prelude::*;
use serde_json::Value;
use tokio::time::{Instant, sleep};

use super::*;
use crate::local::tests::at;
use crate::{Scripts, Source, Target};

fn fixture(path: &str) -> String {
    std::fs::read_to_string(format!("../../fixtures/server/{path}")).unwrap()
}

fn unhex(hex: &str) -> Vec<u8> {
    let digit = |i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap();
    (0..hex.len()).step_by(2).map(digit).collect()
}

fn event(name: &str) -> Event {
    Event {
        name: name.to_owned(),
        version: 1,
        ..Event::default()
    }
}

/// An event with a list index of its own.
fn numbered(n: u64, name: &str) -> Event {
    Event {
        id: Uuid::from_u64_pair(0, n),
        ..event(name)
    }
}

/// A node with these services, each an ID, a name and tags.
fn local(services: &[(&str, &str, &[&str])]) -> Local {
    let mut local = Local::default();
    for (id, name, tags) in services {
        let def = unsu_structs::ServiceDefinition {
            id: (*id).to_owned(),
            name: (*name).to_owned(),
            tags: Some(tags.iter().map(|&t| t.to_owned()).collect()),
            ..unsu_structs::ServiceDefinition::default()
        };
        let done = local.register(def.into(), false, Source::Api, Scripts::default(), at(0));
        drop(done.unwrap());
    }
    local
}

fn mean(e: &Event, node: &str, local: &Local) -> Result<bool, Unclear> {
    Patterns::default().mean(e, node, local)
}

// req: EVT-001
#[test]
fn the_recorded_bytes() {
    // gossip.md §13.4, events.md §2.5.
    let mut bodies = Vec::new();
    for run in [1, 2] {
        // What the pool sends for `consul exec`.
        for line in fixture(&format!("m14/logs/f1exec-{run}.txt")).lines() {
            let Some((_, hex)) = line.split_once("| bytes: ") else {
                continue;
            };
            let SerfMsg::UserEvent(sent) = decode_serf(&unhex(hex.trim())).unwrap() else {
                continue;
            };
            bodies.push((sent.payload, Some((sent.name, sent.ltime))));
        }
        for line in fixture(&format!("m14/logs/f2rpc-{run}.txt")).lines() {
            if let Some((_, hex)) = line.split_once("\"v\": 1}, bytes ") {
                bodies.push((unhex(hex.trim()), None));
            }
        }
    }
    assert!(bodies.len() > 50, "{}", bodies.len());
    for (body, sent) in bodies {
        let (name, ltime) = sent.unwrap_or_else(|| (format!("{USER_EVENT}all"), 0));
        let e = decode(&name, &body, ltime).unwrap();
        assert_eq!((e.version, e.ltime), (1, ltime));
        if e.payload.len() > PAYLOAD_MAX {
            continue;
        }
        let (again, bytes) = encode(&e).unwrap();
        assert_eq!(bytes, body, "{e:?}");
        assert!(ltime == 0 || again == name, "{again}");
    }
    let all = "87a24944d92434363533343735652d626635312d343961382d323463362d646565376565666535633164a16ea3616c6ca26e66a163a170c403706179a27366a3776562a27466a27631a17601";
    let e = decode("consul:event:x", &unhex(all), 7).unwrap();
    assert_eq!((&*e.name, &*e.payload), ("all", &b"pay"[..]));
    assert_eq!((&*e.node, &*e.service, &*e.tag), ("c", "web", "v1"));
    // Its answer over HTTP (`f2rpc-1.txt`); `LTime` is that of the pool.
    let want = r#"{"ID":"4653475e-bf51-49a8-24c6-dee7eefe5c1d","Name":"all","Payload":"cGF5","NodeFilter":"c","ServiceFilter":"web","TagFilter":"v1","Version":1,"LTime":7}"#;
    assert_eq!(serde_json::to_string(&e).unwrap(), want);
    // No event of a user.
    assert_eq!(decode("consul:new-leader", b"s1", 1), None);
    assert_eq!(decode("consul:new-leader", &unhex(all), 1), None);
}

// req: EVT-001
#[test]
fn what_others_send_is_read() {
    // The raw calls of events.md §2.5: texts and payload as `da` and as `raw`.
    let raw = |rest: &[u8], fields: u8| {
        let mut all = vec![0x80 | fields];
        all.extend(b"\xa2ID\xda\x00\x2400000000-0000-4000-8000-0000000000ff");
        all.extend(rest);
        all
    };
    let read = |body: &[u8]| decode("consul:event:outer", body, 3);
    let e = read(&raw(b"\xa1n\xa4raw1\xa1p\xa1p\xa1v\x01", 4)).unwrap();
    assert_eq!((&*e.name, &*e.payload, e.version), ("raw1", &b"p"[..], 1));
    let e = read(&raw(b"\xa1n\xa5raw10\xa1p\xa1p\xa1v\x07\xa1x\x01", 5)).unwrap();
    assert_eq!((&*e.name, e.version), ("raw10", 7));
    // Not a map, nothing, a list, and an ID that is none.
    for body in [
        &b"p"[..],
        b"",
        b"\x90",
        b"\xc0",
        b"\x81\xa2ID\xa1x",
        b"\x81\xa1n\xa1x",
        b"\x84",
    ] {
        assert_eq!(read(body), None, "{body:x?}");
    }
}

// req: EVT-001
#[test]
fn the_table_of_sizes() {
    // events.md §2.4: the longest payload; `LTime` was above 255.
    for (name, filter, longest) in [
        (51, 0, 300),
        (100, 0, 212),
        (150, 0, 112),
        (200, 0, 12),
        (1, 100, 300),
        (1, 200, 208),
    ] {
        let fits = |payload: usize| {
            let e = Event {
                node: "c".repeat(filter),
                payload: vec![b'y'; payload],
                ..event(&"n".repeat(name))
            };
            let Ok((name, payload)) = encode(&e) else {
                return false;
            };
            let sent = UserEvent {
                ltime: 390,
                name,
                payload,
                cc: false,
            };
            encode_serf(&SerfMsg::UserEvent(sent)).len() <= 512
        };
        assert!(fits(longest), "{name} {filter}");
        assert!(!fits(longest + 1), "{name} {filter}");
    }
    let long = Event {
        payload: vec![0; 301],
        ..event("x")
    };
    assert!(format!("{long:?}").contains("payload: 301"));
    // From 256 bytes on, the length has two bytes.
    let medium = Event {
        payload: vec![b'y'; 256],
        ..event("x")
    };
    let bytes = encode(&medium).unwrap().1;
    assert!(bytes.windows(4).any(|w| w == [0xc5, 1, 0, b'y']));
    assert_eq!(
        encode(&long).unwrap_err().to_string(),
        "Event payload too large, received 301 bytes, max size: 300 bytes. User events should be kept small for efficient gossip propagation."
    );
}

proptest! {
    // req: EVT-001
    #[test]
    fn any_payload_is_no_panic(
        entries in prop::collection::vec((
            prop::sample::select(vec!["ID", "n", "nf", "p", "sf", "tf", "v", "x"]),
            prop_oneof![
                Just(b"\xd9\x2400000000-0000-4000-8000-0000000000ff".to_vec()),
                Just(b"\xda\x00\x01k".to_vec()),
                Just(b"\xd9\x01k".to_vec()),
                Just(b"\xc4\x02\x00\xff".to_vec()),
                Just(vec![0x01]),
                Just(vec![0xc0]),
                Just(vec![0x91, 0x81, 0xa1, b'a', 0xc3]),
                any::<Vec<u8>>(),
            ],
        ), 0..9),
        cut in any::<prop::sample::Index>(),
    ) {
        let mut body = vec![0x80 | u8::try_from(entries.len()).unwrap()];
        for (key, value) in &entries {
            write(&mut body, false, key.as_bytes());
            body.extend(value);
        }
        drop(decode("consul:event:x", &body, 1));
        drop(decode("consul:event:x", &body[..cut.index(body.len())], 1));
    }

    // req: EVT-001
    #[test]
    fn what_is_sent_is_read(
        (name, node, service, tag) in (".{0,40}", ".{0,300}", ".{0,40}", ".{0,40}"),
        payload in prop::collection::vec(any::<u8>(), 0..=PAYLOAD_MAX),
        id in any::<u128>(),
        version in any::<i64>(),
    ) {
        let id = Uuid::from_u128(id);
        let e = Event { id, name, payload, node, service, tag, version, ltime: 5 };
        let (name, body) = encode(&e).unwrap();
        prop_assert_eq!(decode(&name, &body, 5), Some(e));
    }
}

// req: EVT-001
#[test]
fn the_index_is_the_recorded_one() {
    let mut seen = 0;
    for run in [1, 2] {
        for line in fixture(&format!("m14/logs/f1events-{run}.txt")).lines() {
            // `c1: last ix0 ID, X-Consul-Index N, ...`
            let Some((id, rest)) = line.split_once(", X-Consul-Index ") else {
                continue;
            };
            let id = Uuid::parse_str(id.rsplit(' ').next().unwrap()).unwrap();
            let want = rest.split(',').next().unwrap();
            assert_eq!(index(id).to_string(), want);
            seen += 1;
        }
    }
    assert_eq!(seen, 12);
    assert_eq!(Events::default().list(None).index, 1);
}

/// What `recorded` has of the filters in a query string.
fn filtered(query: &str) -> Event {
    let mut e = event("f");
    for (key, value) in query.split('&').filter_map(|pair| pair.split_once('=')) {
        let to = match key {
            "node" => &mut e.node,
            "service" => &mut e.service,
            _ => &mut e.tag,
        };
        value.clone_into(to);
    }
    e
}

// req: EVT-001
#[test]
fn the_recorded_nodes_have_it() {
    let nodes = [
        ("s1", local(&[])),
        (
            "c1",
            local(&[
                ("web", "web", &["v1", "blue"]),
                ("db-7", "db", &["master"]),
                ("x1", "api", &[]),
            ]),
        ),
        ("c2", local(&[("webshop", "webshop", &["v2"])])),
    ];
    // An event can be lost (events.md §2.2): in run 1 `c1` lacks that for `service=e`. So either run
    // counts.
    let mut listed: BTreeMap<(String, &str), bool> = BTreeMap::new();
    for run in [1, 2] {
        let log = fixture(&format!("m14/logs/f1events-{run}.txt"));
        let (mut taken, mut refused) = (0, 0);
        for line in log.lines() {
            let Some((_, row)) = line.split_once("  '") else {
                continue;
            };
            if let Some((query, why)) = row.split_once("': 500 ") {
                assert_eq!(
                    check_filters(&filtered(query)).unwrap_err().to_string(),
                    why
                );
                refused += 1;
            } else if let Some((query, rest)) = row.split_once("' ")
                && rest.contains("NodeFilter")
            {
                let e = filtered(query);
                check_filters(&e).unwrap();
                for ((name, _), had) in nodes.iter().zip(rest.split_whitespace()) {
                    assert!([name, "--"].contains(&had), "{query}: {had}");
                    *listed.entry((query.to_owned(), name)).or_default() |= had != "--";
                }
                taken += 1;
            }
        }
        assert_eq!((taken, refused), (34, 4));
    }
    for ((query, node), had) in listed {
        let (name, local) = nodes.iter().find(|(name, _)| *name == node).unwrap();
        assert_eq!(
            mean(&filtered(&query), name, local),
            Ok(had),
            "{query} at {node}"
        );
    }
}

// req: EVT-001
#[test]
fn a_tag_of_another_service_does_not_count() {
    let node = local(&[("web", "web", &["v1"]), ("db", "db", &["v2"])]);
    for (query, want) in [
        ("service=web&tag=v1", true),
        ("service=web&tag=v2", false),
        ("service=db&tag=v2", true),
        ("service=^(web|db)$&tag=v2", true),
        ("service=.&tag=v3", false),
    ] {
        assert_eq!(mean(&filtered(query), "n", &node), Ok(want), "{query}");
    }
}

// req: EVT-001
#[test]
fn the_state_of_checks_does_not_matter() {
    let mut node = local(&[("web", "web", &["v1"])]);
    let e = filtered("service=web&tag=v1");
    let (on, off) = (mean(&e, "n", &node), Ok(true));
    assert_eq!(on, off);
    drop(
        node.maintenance(Target::Service("web"), None, true)
            .unwrap(),
    );
    drop(node.maintenance(Target::Node, None, true).unwrap());
    assert_eq!(mean(&e, "n", &node), Ok(true));
}

// req: EVT-001
#[test]
fn a_pattern_is_compiled_once() {
    let mut patterns = Patterns::default();
    let first = patterns.get("node", "a").unwrap().unwrap();
    for n in 1..PATTERNS {
        drop(patterns.get("node", &format!("b{n}")));
    }
    assert!(Arc::ptr_eq(
        &first,
        &patterns.get("node", "a").unwrap().unwrap()
    ));
    // `a` was used last, so `b1` goes first.
    drop(patterns.get("node", "["));
    assert_eq!(patterns.0.len(), PATTERNS);
    assert!(!patterns.0.iter().any(|(text, _)| text == "b1"));
    assert!(patterns.0.iter().any(|(text, _)| text == "a"));
    assert!(patterns.get("tag", "[").is_err());
}

/// The pool, and the events that an agent `n1` with the services of the cell has of it.
struct Agent {
    pool: broadcast::Sender<GossipEvent>,
    events: Events,
    services: Arc<Mutex<Local>>,
    task: tokio::task::JoinHandle<()>,
}

impl Agent {
    fn start(room: usize) -> Self {
        let pool = broadcast::Sender::new(room);
        let (events, services) = (Events::default(), Arc::new(Mutex::new(Local::default())));
        let (of, rx, all) = (events.clone(), pool.subscribe(), Arc::clone(&services));
        let task = tokio::spawn(async move {
            of.follow(rx, "n1", || all.lock().unwrap().clone()).await;
        });
        Self {
            pool,
            events,
            services,
            task,
        }
    }

    fn sent(&self, e: &Event) {
        let (name, payload) = encode(e).unwrap();
        let ltime = 9;
        self.pool
            .send(GossipEvent::User {
                name,
                payload,
                ltime,
            })
            .unwrap();
    }

    /// The names in the list, once the agent has read all.
    async fn names(&self) -> Vec<String> {
        sleep(Duration::from_millis(1)).await;
        let list = self.events.list(None);
        list.events.iter().map(|e| e.name.clone()).collect()
    }
}

// req: EVT-001
#[tokio::test(start_paused = true)]
async fn a_service_that_comes_later() {
    let agent = Agent::start(8);
    let late = filtered("service=late&tag=x");
    agent.sent(&Event {
        name: "first".into(),
        ..late.clone()
    });
    assert_eq!(agent.names().await, [""; 0]);
    *agent.services.lock().unwrap() = local(&[("late", "late", &["x"])]);
    assert_eq!(agent.names().await, [""; 0]);
    agent.sent(&Event {
        name: "second".into(),
        ..late
    });
    assert_eq!(agent.names().await, ["second"]);
    assert_eq!(agent.events.list(None).events[0].ltime, 9);
    // The pool is gone: so is the task.
    drop(agent.pool);
    agent.task.await.unwrap();
}

// req: EVT-001
#[tokio::test(start_paused = true)]
async fn in_doubt_nobody_takes_part() {
    let agent = Agent::start(64);
    *agent.services.lock().unwrap() = local(&[("web", "web", &["v1"])]);
    let mut runs = agent.events.remote_exec();
    for name in ["e", REMOTE_EXEC] {
        for query in [
            "node=[",
            "node=\\p{Foo}",
            "service=(?x)web",
            "service=web&tag=[",
            // Also where the node would not be meant anyway, or the tag does not matter.
            "node=zz&service=[",
            "service=zz&tag=[",
            "tag=v1",
        ] {
            agent.sent(&Event {
                name: name.into(),
                ..filtered(query)
            });
        }
        let (name, payload, ltime) = (format!("{USER_EVENT}{name}"), b"no map".to_vec(), 1);
        agent
            .pool
            .send(GossipEvent::User {
                name,
                payload,
                ltime,
            })
            .unwrap();
    }
    assert_eq!(agent.names().await, [""; 0]);
    assert!(runs.try_recv().is_err());
    // And those that are fine still come.
    agent.sent(&Event {
        name: REMOTE_EXEC.into(),
        ..filtered("service=web&tag=v1")
    });
    agent.sent(&event("fine"));
    assert_eq!(agent.names().await, ["fine"]);
    assert_eq!(runs.try_recv().unwrap().name, REMOTE_EXEC);
}

// req: EVT-001
#[tokio::test(start_paused = true)]
async fn rexec_is_never_shown() {
    let events = Events::default();
    // Nobody runs them: nothing is lost.
    assert!(events.add(event(REMOTE_EXEC)));
    let mut runs = events.remote_exec();
    for n in 0..REMOTE_EXEC_QUEUE {
        assert!(events.add(event(REMOTE_EXEC)), "{n}");
    }
    assert!(!events.add(event(REMOTE_EXEC)));
    assert!(events.add(event("shown")));
    assert_eq!(events.list(None).events.len(), 1);
    assert!(events.list(Some(REMOTE_EXEC)).events.is_empty());
    assert_eq!(runs.recv().await.unwrap().name, REMOTE_EXEC);
    drop(runs);
    assert!(events.add(event(REMOTE_EXEC)));
}

// req: EVT-001
#[test]
fn the_257th_pushes_the_first_out() {
    let events = Events::default();
    for n in 0..256 {
        events.add(numbered(n, "e"));
    }
    let ends = |events: &Events| {
        let list = events.list(None);
        let n = |e: &Event| e.id.as_u64_pair().1;
        (
            list.events.len(),
            n(&list.events[0]),
            n(list.events.last().unwrap()),
        )
    };
    assert_eq!(ends(&events), (256, 0, 255));
    events.add(numbered(256, "e"));
    assert_eq!(ends(&events), (256, 1, 256));
}

// req: EVT-001
#[tokio::test(start_paused = true)]
async fn lost_ones_are_counted() {
    let agent = Agent::start(4);
    for n in 0..10 {
        agent.sent(&numbered(n, "e"));
    }
    assert_eq!(agent.names().await.len(), 4);
    assert_eq!(agent.events.lost(), 6);
    let _runs = agent.events.remote_exec();
    for _ in 0..REMOTE_EXEC_QUEUE + 2 {
        agent.sent(&event(REMOTE_EXEC));
        sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(agent.events.lost(), 8);
}

// req: EVT-001
#[tokio::test(start_paused = true)]
async fn only_another_version_is_warned_of() {
    // As in `plan::tests`: else another thread can say that nobody wants the lines.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let log = tempfile::NamedTempFile::new().unwrap();
    let to = tracing_subscriber::fmt()
        .with_writer(std::sync::Mutex::new(log.reopen().unwrap()))
        .finish();
    let _guard = tracing::subscriber::set_default(to);
    let agent = Agent::start(4);
    let warned = || std::fs::read_to_string(log.path()).unwrap();
    for (version, is_warned) in [(VERSION, false), (VERSION + 1, true)] {
        agent.sent(&Event {
            version,
            ..event("e")
        });
        agent.names().await;
        let log = warned();
        assert_eq!(log.contains("unsupported features"), is_warned, "{log}");
    }
}

// req: EVT-001
#[test]
fn a_text_of_the_longest_length_is_looked_at() {
    let e = Event {
        service: "s".to_owned(),
        tag: "a".to_owned(),
        ..event("e")
    };
    for (length, want) in [(TEXT_MAX, Ok(true)), (TEXT_MAX + 1, Err(Unclear::TooLong))] {
        let tag = "a".repeat(length);
        assert_eq!(mean(&e, "n1", &local(&[("s", "s", &[&tag])])), want);
    }
}

const WAIT: Duration = Duration::from_secs(5);

// req: EVT-001, API-007
#[tokio::test(start_paused = true)]
async fn any_other_index_answers_at_once() {
    let events = Events::default();
    events.add(numbered(70, "a"));
    let start = Instant::now();
    for other in [0, 1, 69, 71, u64::MAX] {
        assert_eq!(events.changed(None, other, WAIT).await.index, 70);
    }
    assert_eq!(start.elapsed(), Duration::ZERO);
    // The current one waits, and has the same list after it.
    let list = events.changed(None, 70, WAIT).await;
    assert_eq!((list.index, list.events.len()), (70, 1));
    assert_eq!(start.elapsed(), WAIT);
}

/// When a reader of `name` with `index` is answered, if `then` comes after a second.
async fn woken(events: &Events, name: Option<&str>, index: u64, then: Event) -> (Duration, u64) {
    let start = Instant::now();
    let add = async {
        sleep(Duration::from_secs(1)).await;
        events.add(then);
    };
    let (list, ()) = tokio::join!(events.changed(name, index, WAIT), add);
    (start.elapsed(), list.index)
}

// req: EVT-001, API-007
#[tokio::test(start_paused = true)]
async fn another_name_wakes_nobody() {
    let events = Events::default();
    events.add(numbered(70, "a"));
    let second = Duration::from_secs(1);
    assert_eq!(
        woken(&events, Some("a"), 70, numbered(71, "b")).await,
        (WAIT, 70)
    );
    assert_eq!(
        woken(&events, Some("a"), 70, numbered(72, "a")).await,
        (second, 72)
    );
    assert_eq!(
        woken(&events, None, 72, numbered(73, "b")).await,
        (second, 73)
    );
}

// req: EVT-001, API-007
#[tokio::test(start_paused = true)]
async fn the_first_of_a_name_wakes_index_1() {
    let events = Events::default();
    assert_eq!(
        woken(&events, Some("never"), 1, numbered(5, "other")).await,
        (WAIT, 1)
    );
    let second = Duration::from_secs(1);
    assert_eq!(
        woken(&events, Some("never"), 1, numbered(6, "never")).await,
        (second, 6)
    );
}

// req: EVT-001
#[test]
fn a_list_is_made_once() {
    let events = Events::default();
    events.add(event("a"));
    let (one, two) = (events.list(Some("a")), events.list(Some("a")));
    assert!(Arc::ptr_eq(&one, &two));
    assert_eq!(one.json().as_ptr(), two.json().as_ptr());
    let shown: Value = serde_json::from_slice(&one.json()).unwrap();
    assert_eq!(shown[0]["Payload"], Value::Null);
    // A name without an event costs no room.
    drop(events.list(Some("b")));
    assert_eq!(events.list(Some("b")).json(), "[]");
    assert_eq!(events.kept().lists.len(), 1);
    events.add(event("a"));
    assert_eq!(events.list(Some("a")).events.len(), 2);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

    // req: EVT-001, API-007
    #[test]
    fn no_reader_misses_an_event(
        sent in prop::collection::vec((prop::sample::select(vec!["a", "b", "c"]), any::<u64>(), 0u8..3), 1..60),
        pauses in prop::array::uniform2(prop::collection::vec(0u64..4, 1..8)),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
        rt.block_on(async {
            let events = Events::default();
            let mut readers = Vec::new();
            for (name, pauses) in [None, Some("a")].into_iter().zip(pauses) {
                let events = events.clone();
                readers.push(tokio::spawn(async move {
                    let (mut index, mut had) = (0, BTreeMap::new());
                    for pause in pauses.iter().cycle() {
                        let list = events.changed(name, index, Duration::from_secs(600)).await;
                        if list.index == index {
                            break;
                        }
                        index = list.index;
                        had.extend(list.events.iter().map(|e| (e.ltime, e.name.clone())));
                        sleep(Duration::from_millis(*pause)).await;
                    }
                    had
                }));
            }
            // In any order of `LTime`, and their IDs say nothing either.
            for (n, (name, id, pause)) in (0u64..).zip(&sent) {
                events.add(Event { id: Uuid::from_u64_pair(*id, n), ltime: n, ..event(name) });
                sleep(Duration::from_millis((*pause).into())).await;
            }
            for (name, reader) in [None, Some("a")].into_iter().zip(readers) {
                let all = (0u64..).zip(&sent).filter(|(_, e)| name.is_none_or(|name| name == e.0));
                let all: BTreeMap<_, _> = all.map(|(n, e)| (n, e.0.to_owned())).collect();
                assert_eq!(reader.await.unwrap(), all);
            }
        });
    }
}

/// So many services with four long tags each, all different, and a pattern for which no small automaton does.
fn a_lot(services: usize) -> (Local, Event) {
    let mut state = 7_u64;
    let mut tag = || {
        let letters = (0..1000).map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            if state & 1 == 0 { 'a' } else { 'b' }
        });
        letters.collect::<String>()
    };
    let all: Vec<_> = (0..services)
        .map(|n| (format!("s{n}"), [tag(), tag(), tag(), tag()]))
        .collect();
    let all: Vec<_> = all
        .iter()
        .map(|(id, tags)| (id.as_str(), tags.each_ref().map(String::as_str)))
        .collect();
    let all: Vec<_> = all.iter().map(|(id, tags)| (*id, *id, &tags[..])).collect();
    (local(&all), hard(0))
}

/// An event with the `n`th such pattern.
fn hard(n: usize) -> Event {
    Event {
        service: "^s".to_owned(),
        tag: format!("a[^x]{{{0}}}x|b.{{{0}}}y", 40 + n),
        ..event("hard")
    }
}

// req: EVT-001 (ruling M14-Q1)
#[test]
fn filters_that_take_too_long_are_given_up() {
    let (local, e) = a_lot(500);
    let begun = std::time::Instant::now();
    assert_eq!(mean(&e, "n", &local), Err(Unclear::TooLong));
    // One text is never long, so it ends soon after the limit.
    assert!(begun.elapsed() < LOOKS * 4, "{:?}", begun.elapsed());
    // The size of an agent alone is no reason.
    let easy = Event {
        tag: "^x".to_owned(),
        ..hard(0)
    };
    assert_eq!(mean(&easy, "n", &local), Ok(false));
    let long = "x".repeat(TEXT_MAX + 1);
    let one = self::local(&[("s", "s", &[&long])]);
    assert_eq!(mean(&easy, "n", &one), Err(Unclear::TooLong));
    assert_eq!(
        mean(
            &Event {
                tag: String::new(),
                ..easy
            },
            "n",
            &one
        ),
        Ok(true)
    );
}

// req: EVT-001
#[tokio::test]
async fn a_hard_pattern_holds_up_no_worker() {
    let (local, e) = a_lot(500);
    let (tx, rx) = broadcast::channel(8);
    let events = Events::default();
    let own = events.clone();
    let follow = tokio::spawn(async move { own.follow(rx, "n", || local.clone()).await });
    for e in [&e, &event("next")] {
        let (name, payload) = encode(e).unwrap();
        let sent = GossipEvent::User {
            name,
            payload,
            ltime: 1,
        };
        assert!(tx.send(sent).is_ok());
    }
    // This runtime has one worker.
    let (begun, mut longest) = (Instant::now(), Duration::ZERO);
    while events.list(None).events.is_empty() {
        assert!(begun.elapsed() < Duration::from_secs(20));
        let now = Instant::now();
        sleep(Duration::from_millis(1)).await;
        longest = longest.max(now.elapsed());
    }
    assert!(longest < LOOKS / 2, "{longest:?}");
    // The hard one is not for this node, and the next one is.
    assert_eq!(events.list(None).events[0].name, "next");
    follow.abort();
}

// req: EVT-001
#[test]
fn kept_patterns_need_little_memory() {
    const THREADS: usize = 4;
    let used = || {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status
            .lines()
            .find_map(|l| l.strip_prefix("VmRSS:"))
            .unwrap();
        line.trim()
            .trim_end_matches(" kB")
            .parse::<usize>()
            .unwrap()
            / 1024
    };
    let (local, _) = a_lot(2);
    let mut patterns = Patterns::default();
    let before = used();
    for n in 0..16 {
        // Each thread that searches has memory of its own, and the runtime takes any.
        for _ in 0..THREADS {
            let look = || patterns.mean(&hard(n), "n", &local);
            let _ = std::thread::scope(|all| all.spawn(look).join());
        }
    }
    let more = used().saturating_sub(before);
    assert!(more < 24, "{more} MiB");
}

// req: EVT-001: an event between the two would wake nobody.
#[test]
fn a_reader_waits_before_it_looks() {
    let events = Events::default();
    let kept = events.kept();
    std::thread::scope(|all| {
        let reader = all.spawn(|| {
            let mut runtime = tokio::runtime::Builder::new_current_thread();
            let runtime = runtime.enable_time().build().unwrap();
            runtime.block_on(events.changed(None, 0, Duration::ZERO))
        });
        // It cannot read the list yet.
        let begun = std::time::Instant::now();
        while events.0.grown.receiver_count() == 0 && begun.elapsed() < Duration::from_secs(10) {
            std::thread::yield_now();
        }
        let waits = events.0.grown.receiver_count();
        drop(kept);
        reader.join().unwrap();
        assert_eq!(waits, 1);
    });
}
