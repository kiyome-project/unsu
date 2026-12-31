use std::collections::BTreeMap;

use proptest::prelude::*;
use serde_json::{Value as Json, json};
use unsu_rpc::subscribe::{Event, Message as _, head};
use unsu_state::{Restore, Store, write};
use unsu_structs::{KVSRequest, RegisterRequest};

use super::*;
use crate::support::capture::Logs;

/// Registers `request` at `index`; whether that worked.
fn register(store: &mut Store, index: u64, request: &Json) -> bool {
    let request: RegisterRequest = serde_json::from_value(request.clone()).unwrap();
    let mut w = write(store, index).unwrap();
    let done = w.ensure_registration(&request).is_ok();
    if done {
        w.commit();
    }
    done
}

fn deregister(store: &mut Store, index: u64, request: &Json) {
    let mut w = write(store, index).unwrap();
    w.deregister(&serde_json::from_value(request.clone()).unwrap())
        .unwrap();
    w.commit();
}

fn set_key(store: &mut Store, index: u64) {
    let mut w = write(store, index).unwrap();
    let set = json!({"Op": "set", "DirEnt": {"Key": "k", "Flags": index}});
    w.kvs_apply(&serde_json::from_value::<KVSRequest>(set).unwrap())
        .unwrap();
    w.commit();
}

/// An instance `id` of `name` on `node`.
fn instance(node: &str, id: &str, name: &str) -> Json {
    json!({"Node": node, "Address": "192.0.2.1", "Service": {"ID": id, "Service": name}})
}

fn events((index, payload): &Message) -> Vec<Event> {
    let message = [head(*index, payload.len()), payload.clone()].concat();
    let event = Event::decode(&message[5..]).unwrap();
    assert_eq!(event.index, *index);
    match event.payload {
        Some(Payload::Batch(batch)) => {
            assert!(batch.events.len() > 1, "one alone is no batch");
            assert!(batch.events.iter().all(|e| e.index == *index));
            batch.events
        }
        _ => vec![event],
    }
}

/// More than most tests need.
const NOW_MAX: usize = 192 << 20;
const OLD_MAX: usize = 64 << 20;

/// What a client knows: instances by node and service ID.
#[derive(Default, Debug, PartialEq, Clone)]
struct Client(BTreeMap<(String, String), ServiceHealth>);

impl Client {
    /// Takes a message, and gives what it said as `+node/id` or `-node/id`.
    fn take(&mut self, message: &Message) -> Vec<String> {
        let said = events(message)
            .into_iter()
            .map(|event| match event.payload {
                Some(Payload::Health(health)) => {
                    let instance = health.instance.as_ref().unwrap();
                    let node = instance.node.as_ref().unwrap().name.clone();
                    let id = instance.service.as_ref().unwrap().id.clone();
                    let said = format!("{}{node}/{id}", if health.gone { '-' } else { '+' });
                    if health.gone {
                        assert!(self.0.remove(&(node, id)).is_some(), "{said}");
                    } else {
                        self.0.insert((node, id), *health);
                    }
                    said
                }
                Some(Payload::EndOfSnapshot(true)) => "end".to_owned(),
                other => panic!("{other:?}"),
            });
        said.collect()
    }

    fn knows(version: &Version) -> Self {
        let mut client = Self::default();
        for message in version.snapshot() {
            assert_eq!(message.0, version.index);
            client.take(&message);
        }
        client
    }
}

/// What a client that has `seen` is sent to have `now`.
fn way(now: &Version, seen: &Version) -> Vec<Message> {
    if now.follows(seen) {
        now.step().collect()
    } else {
        Way::new(seen, now).map(Result::unwrap).collect()
    }
}

/// Before any look.
fn none() -> Version {
    Version::none(&unlimited())
}

fn unlimited() -> Arc<Budget> {
    Arc::clone(&Views::new(NOW_MAX, OLD_MAX).0.budget)
}

/// The next version of `web`, by itself.
fn next(store: &Store, last: &Version) -> Option<Version> {
    next_of("web", store, last)
}

fn next_of(name: &str, store: &Store, last: &Version) -> Option<Version> {
    let s = store.snapshot();
    look(&s, name, s.service_index(name), last, &unlimited()).unwrap()
}

// req: STS-5
#[test]
fn what_makes_an_event_follows_section_11_1() {
    let mut store = Store::new();
    let mut web = none();
    let mut other = none();
    let mut client = Client::default();
    let mut index = 0;
    let check = |fields: Json| {
        let mut check = json!({"Node": "n1", "CheckID": "c", "Status": "passing"});
        check
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        json!({"Node": "n1", "Address": "192.0.2.1", "Check": check})
    };
    let mut changed = instance("n1", "a", "web");
    changed["Service"]["Port"] = 81.into();
    let address = json!({"Node": "n1", "Address": "192.0.2.9"});
    let renamed = json!({"Node": "n1", "Address": "192.0.2.9",
        "Service": {"ID": "a", "Service": "other"}});
    // A line of the table, the write, and what web is told.
    let cases: [(&str, Json, &[&str]); 12] = [
        (
            "the first look",
            instance("n1", "a", "web"),
            &["+n1/a", "end"],
        ),
        ("another comes", instance("n2", "b", "WEB"), &["+n2/b"]),
        ("the same again", instance("n2", "b", "WEB"), &[]),
        ("another service", instance("n2", "x", "db"), &[]),
        ("a field", changed, &["+n1/a"]),
        (
            "a check comes",
            check(json!({"ServiceID": "a"})),
            &["+n1/a"],
        ),
        (
            "its output",
            check(json!({"ServiceID": "a", "Output": "new"})),
            &["+n1/a"],
        ),
        ("a second one on n1", instance("n1", "b", "web"), &["+n1/b"]),
        (
            "a check of the node",
            check(json!({"CheckID": "of-node"})),
            &["+n1/a", "+n1/b"],
        ),
        ("the node's address", address, &["+n1/a", "+n1/b"]),
        ("another name", renamed.clone(), &["-n1/a"]),
        ("the same name again", renamed, &[]),
    ];
    for (what, request, told) in cases {
        index += 1;
        assert!(register(&mut store, index, &request), "{what}");
        let version = next(&store, &web);
        let messages: Vec<_> = match &version {
            Some(first) if web.number == 0 => first.snapshot().collect(),
            Some(version) => way(version, &web),
            None => Vec::new(),
        };
        if web.number > 0 {
            assert!(messages.len() <= 1, "{what}");
        }
        let said: Vec<_> = messages.iter().flat_map(|m| client.take(m)).collect();
        assert_eq!(said, told, "{what}");
        assert!(messages.iter().all(|m| m.0 == index), "{what}");
        web = version.unwrap_or(web);
        other = next_of("other", &store, &other).unwrap_or(other);
    }
    // What the renamed one is under its new name.
    let new = Client::knows(&other).0;
    let service = new.values().next().unwrap().instance.clone().unwrap();
    assert_eq!(service.checks.len(), 2);
    for (what, request, told) in [
        (
            "a check goes",
            json!({"Node": "n1", "CheckID": "of-node"}),
            "+n1/b",
        ),
        (
            "an instance goes",
            json!({"Node": "n1", "ServiceID": "b"}),
            "-n1/b",
        ),
        ("a node goes", json!({"Node": "n2"}), "-n2/b"),
    ] {
        index += 1;
        deregister(&mut store, index, &request);
        let version = next(&store, &web).unwrap();
        let messages: Vec<_> = way(&version, &web);
        assert_eq!(messages.len(), 1, "{what}");
        assert_eq!(
            (messages[0].0, client.take(&messages[0])),
            (index, vec![told.to_owned()])
        );
        web = version;
    }
    assert_eq!(client, Client::default());
}

// req: STS-5
#[test]
fn a_large_step_wakes_a_waiting_client_at_its_end() {
    // agent.md §11.4: a second message with the same index wakes nobody. ruling: M10-Q10
    let mut store = Store::new();
    for i in 0..10 {
        let mut request = instance("n1", &format!("s{i}"), "web");
        request["Check"] = json!({"Node": "n1", "CheckID": format!("c{i}"),
            "ServiceID": format!("s{i}"), "Output": "x".repeat(300_000)});
        assert!(register(&mut store, i + 1, &request));
    }
    let old = next(&store, &none()).unwrap();
    let mut client = Client::knows(&old);
    assert!(register(
        &mut store,
        11,
        &json!({"Node": "n1", "Address": "192.0.2.9"})
    ));
    let new = next(&store, &old).unwrap();
    let messages: Vec<_> = way(&new, &old);
    assert_eq!(messages.len(), 4);
    for (i, message) in messages.iter().enumerate() {
        assert!(message.1.len() + AROUND <= PART_MAX);
        assert_eq!(message.0, if i == 3 { 11 } else { 10 });
        client.take(message);
    }
    assert_eq!(client, Client::knows(&new));
}

#[derive(Debug, Clone)]
enum Write {
    Service(u8, u8, bool, u8),
    Check(u8, u8, bool),
    NoService(u8, u8),
    NoNode(u8),
}

fn any_write() -> impl Strategy<Value = Write> {
    prop_oneof![
        4 => (0..3u8, 0..3u8, any::<bool>(), 0..2u8)
            .prop_map(|(node, id, web, port)| Write::Service(node, id, web, port)),
        2 => (0..3u8, 0..4u8, any::<bool>()).prop_map(|(n, id, ok)| Write::Check(n, id, ok)),
        1 => (0..3u8, 0..3u8).prop_map(|(node, id)| Write::NoService(node, id)),
        1 => (0..3u8).prop_map(Write::NoNode),
    ]
}

proptest! {
    // req: STS-5
    #[test]
    fn any_way_leads_to_the_latest(
        writes in prop::collection::vec((any_write(), any::<bool>(), any::<bool>()), 1..40),
    ) {
        let mut store = Store::new();
        let mut last = Arc::new(next(&store, &none()).unwrap());
        let mut seen = Arc::clone(&last);
        let mut client = Client::knows(&seen);
        // The first entry of a log is no write.
        for (index, (write, view_looks, client_looks)) in (2..).zip(writes) {
            match write {
                Write::Service(node, id, web, port) => {
                    let name = if web { "web" } else { "other" };
                    let mut request = instance(&format!("n{node}"), &format!("s{id}"), name);
                    request["Service"]["Port"] = port.into();
                    register(&mut store, index, &request);
                }
                // Of the node for `s3`.
                Write::Check(node, id, ok) => {
                    let of = if id == 3 { String::new() } else { format!("s{id}") };
                    let status = if ok { "passing" } else { "critical" };
                    register(&mut store, index, &json!({"Node": format!("n{node}"),
                        "Address": "192.0.2.1", "Check": {"Node": format!("n{node}"),
                        "CheckID": format!("c{id}"), "ServiceID": of, "Status": status}}));
                }
                Write::NoService(node, id) => {
                    let of = json!({"Node": format!("n{node}"), "ServiceID": format!("s{id}")});
                    deregister(&mut store, index, &of);
                }
                Write::NoNode(node) => {
                    deregister(&mut store, index, &json!({"Node": format!("n{node}")}));
                }
            }
            if view_looks && let Some(version) = next(&store, &last) {
                prop_assert!(version.index > last.index);
                last = Arc::new(version);
            }
            if client_looks && seen.number != last.number {
                for message in way(&last, &seen) {
                    prop_assert_eq!(message.0, last.index);
                    client.take(&message);
                }
                seen = Arc::clone(&last);
                prop_assert_eq!(&client, &Client::knows(&last));
            }
        }
        // The rows are what a first look finds.
        if let Some(version) = next(&store, &last) {
            last = Arc::new(version);
        }
        let fresh = next(&store, &none()).unwrap();
        prop_assert_eq!(Client::knows(&last), Client::knows(&fresh));
    }
}

async fn settled() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

fn version(subscription: &mut Subscription) -> Arc<Version> {
    subscription.latest().unwrap()
}

/// The bytes of what views have now, and those of what only slow streams have.
fn shares(views: &Views) -> (usize, usize) {
    let budget = &views.0.budget;
    let load = |share: &AtomicUsize| share.load(Ordering::Relaxed);
    (load(&budget.now), load(&budget.old))
}

fn held(views: &Views) -> usize {
    let (now, old) = shares(views);
    now + old
}

// req: STS-5
#[tokio::test(start_paused = true)]
async fn two_subscribers_share_the_bytes() {
    let mut store = Store::new();
    register(&mut store, 1, &instance("n1", "a", "web"));
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let mut a = views.subscribe(&reader, "web").await.unwrap();
    let mut b = views.subscribe(&reader, "WEB").await.unwrap();
    let (first_a, first_b) = (version(&mut a), version(&mut b));
    let bodies = |v: &Version| v.snapshot().map(|m| m.1.as_ptr()).next();
    assert_eq!(bodies(&first_a), bodies(&first_b));
    for (index, node) in [(2, "n2"), (3, "n1")] {
        // One event, then a batch.
        let mut request = instance(node, "b", "web");
        request["Address"] = "192.0.2.7".into();
        let (seen_a, seen_b) = (version(&mut a), version(&mut b));
        register(&mut store, index, &request);
        tokio::join!(a.changed(), b.changed());
        let (now_a, now_b) = (version(&mut a), version(&mut b));
        let (a, b): (Vec<_>, Vec<_>) = (way(&now_a, &seen_a), way(&now_b, &seen_b));
        assert_eq!((a.len(), a[0].0), (1, index));
        assert_eq!(a[0].1.as_ptr(), b[0].1.as_ptr());
    }
    assert_eq!(views.0.views.lock().unwrap().len(), 1);
}

// req: STS-5
#[tokio::test(start_paused = true)]
async fn the_last_one_out_ends_the_view() {
    let mut store = Store::new();
    register(&mut store, 1, &instance("n1", "a", "web"));
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let a = views.subscribe(&reader, "web").await.unwrap();
    let mut b = views.subscribe(&reader, "web").await.unwrap();
    drop(a);
    register(&mut store, 2, &instance("n1", "b", "web"));
    b.changed().await;
    assert_eq!(version(&mut b).index, 2);
    assert!(held(&views) > 0);
    drop(b);
    settled().await;
    assert!(views.0.views.lock().unwrap().is_empty());
    assert_eq!(held(&views), 0);
}

// req: STS-5, ARC-6
#[tokio::test(start_paused = true)]
async fn a_skipped_version_costs_nothing_but_the_way() {
    // ruling: M10-Q3
    let mut store = Store::new();
    for i in 0..20 {
        register(&mut store, i + 1, &instance(&format!("n{i}"), "a", "web"));
    }
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let mut slow = views.subscribe(&reader, "web").await.unwrap();
    let seen = version(&mut slow);
    let mut client = Client::knows(&seen);
    let once = held(&views);
    for i in 0..1000 {
        let mut request = instance(&format!("n{}", i % 20), "a", "web");
        request["Service"]["Port"] = (i + 1).into();
        register(&mut store, 100 + i, &request);
        tokio::time::sleep(Duration::from_millis(2)).await;
        // The ports take some bytes, and the old rows have their records too.
        let (now, old) = shares(&views);
        assert!(now <= once + 500, "{now} of {once}");
        assert!(old <= once + 20 * 4000, "{old} of {once}");
    }
    slow.changed().await;
    let now = version(&mut slow);
    assert_eq!((now.number, now.index), (seen.number + 1000, 1099));
    let messages: Vec<_> = way(&now, &seen);
    assert_eq!((messages.len(), messages[0].0), (1, 1099));
    assert_eq!(client.take(&messages[0]).len(), 20);
    assert_eq!(client, Client::knows(&now));
    // ruling: M10-Q20: what is made for this client alone counts too, and goes with what it has seen.
    let (before, keeps) = (shares(&views), seen.keeps.lock().0);
    let mut own = super::way(&seen, &now).await;
    let changes = shares(&views).1 - before.1;
    let length = own.next().unwrap().unwrap().1.len();
    assert!(changes > 0);
    assert_eq!(shares(&views), (before.0, before.1 + changes + length));
    let more = seen.keeps.lock().0 - keeps;
    assert_eq!(more, changes + length);
    drop(own);
    assert_eq!(seen.keeps.lock().0, keeps);
    assert_eq!(shares(&views), before);
    drop(seen);
    assert_eq!(shares(&views), (before.0, 0));
    // ruling: M10-Q22: a view that goes leaves nothing.
    register(&mut store, 2000, &instance("n21", "a", "web"));
    slow.changed().await;
    drop((version(&mut slow), now, slow));
    settled().await;
    assert_eq!(shares(&views), (0, 0));
}

// req: STS-5, ARC-6
#[tokio::test(start_paused = true)]
async fn an_old_row_belongs_to_the_newest_version_that_is_left() {
    // ruling: M10-Q20
    let mut store = Store::new();
    for i in 0..4 {
        register(&mut store, i + 1, &instance(&format!("n{i}"), "a", "web"));
    }
    for (index, id) in [(5, "c1"), (6, "c2")] {
        let check = json!({"Node": "n3", "CheckID": id, "ServiceID": "a"});
        let request = json!({"Node": "n3", "Address": "192.0.2.1", "Check": check});
        assert!(register(&mut store, index, &request));
    }
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let mut web = views.subscribe(&reader, "web").await.unwrap();
    let mut seen = Vec::new();
    for i in 0..3 {
        seen.push(version(&mut web));
        let mut request = instance(&format!("n{i}"), "a", "web");
        request["Service"]["Port"] = 80.into();
        register(&mut store, 10 + i, &request);
        web.changed().await;
    }
    // Only the oldest is left, and nobody has the version that is replaced now.
    seen.truncate(1);
    version(&mut web);
    let keeps = || seen[0].keeps.lock().0;
    let before = keeps();
    let body = seen[0].rows[3].body.len();
    let mut request = instance("n3", "a", "web");
    for (index, port) in [(20, 80), (21, 81), (22, 82)] {
        request["Service"]["Port"] = port.into();
        register(&mut store, index, &request);
        web.changed().await;
        settled().await;
        // The first replaces the row of the oldest, which counts with its records from now on. The
        // others replace rows that nobody has.
        let records = size_of::<unsu_structs::Node>()
            + size_of::<unsu_structs::NodeService>()
            + 2 * size_of::<HealthCheck>();
        assert_eq!(keeps(), before + ROW + 2 * body + records);
    }
}

// req: STS-5
#[test]
fn a_look_keeps_the_rows_that_did_not_change() {
    let (mut store, mut other) = (Store::new(), Store::new());
    for (i, node) in ["n1", "n2", "n3"].into_iter().enumerate() {
        for store in [&mut store, &mut other] {
            register(store, i as u64 + 1, &instance(node, "a", "web"));
        }
    }
    let first = next(&store, &none()).unwrap();
    assert_eq!(first.held.bytes(), VERSION + 3 * size_of::<usize>());
    // Other records with the same bytes are the same row, and nothing to tell.
    let again = next(&other, &none()).unwrap();
    assert!(diff(&first.rows, &again.rows).is_empty());
    deregister(&mut other, 4, &json!({"Node": "n1", "ServiceID": "a"}));
    let second = next(&other, &first).unwrap();
    assert_eq!(second.rows.len(), 2);
    assert!(Arc::ptr_eq(&second.rows[0], &first.rows[1]));
    assert!(Arc::ptr_eq(&second.rows[1], &first.rows[2]));
}

// req: STS-5, BQ-4
#[test]
fn the_index_of_a_version_is_above_the_last_one() {
    // ruling: M10-Q14
    let mut store = Store::new();
    let look = |store: &Store, index, last: &Version| {
        let version = look(&store.snapshot(), "web", index, last, &unlimited());
        version.unwrap().unwrap().index
    };
    register(&mut store, 1, &instance("n1", "a", "db"));
    assert_eq!(look(&store, 7, &none()), 1);
    register(&mut store, 2, &instance("n1", "b", "web"));
    register(&mut store, 9, &instance("n1", "c", "db"));
    // That of the service, unless it is not above the last: then that of the catalog.
    assert_eq!(look(&store, 2, &none()), 2);
    let first = next(&store, &none()).unwrap();
    register(&mut store, 10, &instance("n1", "d", "web"));
    register(&mut store, 11, &instance("n1", "e", "db"));
    assert_eq!(first.index, 2);
    assert_eq!(look(&store, 10, &first), 10);
    assert_eq!(look(&store, 2, &first), 11);
    deregister(&mut store, 12, &json!({"Node": "n1", "ServiceID": "b"}));
    deregister(&mut store, 13, &json!({"Node": "n1", "ServiceID": "d"}));
    register(&mut store, 14, &instance("n1", "f", "db"));
    assert_eq!(look(&store, 13, &first), 13);
}

// req: STS-5
#[test]
fn messages_reach_their_limits_and_no_further() {
    // ruling: M10-Q10
    let look = |outputs: &[usize]| {
        let mut store = Store::new();
        for (i, bytes) in outputs.iter().enumerate() {
            let mut request = instance(&format!("n{i}"), "a", "web");
            request["Check"] = json!({"Node": format!("n{i}"), "CheckID": "c",
                "ServiceID": "a", "Output": "x".repeat(*bytes)});
            assert!(register(&mut store, i as u64 + 1, &request));
        }
        look(&store.snapshot(), "web", 5, &none(), &unlimited()).map(Option::unwrap)
    };
    let beside = |outputs: &[usize]| {
        let rows = look(outputs).unwrap().rows;
        rows.iter().map(|row| row.body.len()).sum::<usize>() - outputs.iter().sum::<usize>()
    };
    let steps = |second: usize| {
        let version = look(&[500_000, second]).unwrap();
        let steps = Steps::new(&version, 6, diff(&[], &version.rows));
        steps.map(|(m, _)| m.1.len()).collect::<Vec<_>>()
    };
    let most = PART_MAX - 2 * AROUND - beside(&[500_000; 2]) - 500_000;
    let one = steps(most);
    assert!(one.len() == 1 && one[0] <= PART_MAX, "{one:?}");
    assert_eq!(steps(most + 1).len(), 2);
    let most = MESSAGE_MAX - AROUND - beside(&[MESSAGE_MAX - 1000]);
    assert!(look(&[most]).is_ok());
    assert!(matches!(look(&[most + 1]), Err(End::TooLarge(_))));
}

// req: STS-5, ARC-6
#[tokio::test(start_paused = true)]
async fn who_is_slow_pays_and_nobody_else() {
    // ruling: M10-Q20
    let run = async |old_max: usize| {
        let mut store = Store::new();
        for i in 0..50 {
            register(&mut store, i + 1, &instance(&format!("n{i}"), "a", "web"));
        }
        register(&mut store, 60, &instance("n0", "x", "db"));
        // The views have room for what they have now, and for little more.
        let (views, reader) = (Views::new(150_000, old_max), store.reader());
        let mut db = views.subscribe(&reader, "db").await.unwrap();
        let mut web = views.subscribe(&reader, "web").await.unwrap();
        version(&mut db);
        // Eight streams, each with another version, and none reads.
        let mut slow = Vec::new();
        for i in 0..8 {
            slow.push(version(&mut web));
            let mut request = instance("n0", "a", "web");
            request["Service"]["Port"] = (i + 1).into();
            register(&mut store, 100 + 2 * i, &request);
            web.changed().await;
            // Nobody else notices.
            let mut request = instance("n0", "x", "db");
            request["Service"]["Port"] = (i + 1).into();
            register(&mut store, 101 + 2 * i, &request);
            db.changed().await;
            assert_eq!(version(&mut db).index, 101 + 2 * i);
            let mut new = views.subscribe(&reader, "db").await.unwrap();
            assert!(new.latest().is_ok());
        }
        assert!(!version(&mut web).too_old.is_cancelled());
        let ended = slow.iter().take_while(|v| v.too_old.is_cancelled()).count();
        // The oldest first.
        assert!(!slow[ended..].iter().any(|v| v.too_old.is_cancelled()));
        slow.drain(..ended);
        let old = shares(&views).1;
        assert!(old <= old_max, "{old}");
        // Alone in a share that is too small, a stream ends too.
        let budget = &views.0.budget;
        let rest = Held::old(budget, old_max + 1);
        let now = version(&mut web);
        if let Some(seen) = slow.first() {
            let mut way = super::way(seen, &now).await;
            assert_eq!(way.next().unwrap().err(), Some(End::Slow));
            assert!(slow.iter().all(|v| v.too_old.is_cancelled()));
        }
        drop(rest);
        drop(slow);
        assert_eq!(shares(&views).1, 0);
        assert_eq!(budget.going.load(Ordering::Relaxed), 0);
        (ended, old)
    };
    let (ended, all) = run(1 << 20).await;
    assert_eq!(ended, 0);
    // One is a row, a list of 50 and a step.
    assert!(all / 8 > 50 * size_of::<Arc<Row>>());
    assert_eq!(run(all - 1).await.0, 1);
    // The first ones are a little smaller.
    assert!((4..=5).contains(&run(all / 2).await.0));
}

// req: STS-5
#[tokio::test(start_paused = true)]
async fn other_services_wake_nobody() {
    let mut store = Store::new();
    register(&mut store, 1, &instance("n1", "a", "web"));
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let mut web = views.subscribe(&reader, "web").await.unwrap();
    let mut none = views.subscribe(&reader, "none").await.unwrap();
    version(&mut web);
    version(&mut none);
    for index in (2..1002).step_by(2) {
        register(
            &mut store,
            index,
            &instance("n2", &format!("s{index}"), "db"),
        );
        set_key(&mut store, index + 1);
        tokio::task::yield_now().await;
    }
    settled().await;
    for subscription in [&mut web, &mut none] {
        assert!(!subscription.latest.has_changed().unwrap());
        assert_eq!(version(subscription).number, 1);
    }
}

// req: STS-5, BQ-4
#[tokio::test(start_paused = true)]
async fn an_empty_service_has_the_index_of_the_catalog() {
    // agent.md §11.3; ruling: M10-Q14
    let mut store = Store::new();
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let mut early = views.subscribe(&reader, "early").await.unwrap();
    assert_eq!(version(&mut early).index, 1);
    register(&mut store, 5, &instance("n1", "a", "db"));
    set_key(&mut store, 6);
    let mut web = views.subscribe(&reader, "web").await.unwrap();
    let empty = version(&mut web);
    let end: Vec<_> = empty
        .snapshot()
        .map(|m| (m.0, Client::default().take(&m)))
        .collect();
    assert_eq!(end, [(5, vec!["end".to_owned()])]);
    register(&mut store, 7, &instance("n1", "b", "web"));
    web.changed().await;
    assert_eq!(version(&mut web).index, 7);
    set_key(&mut store, 8);
    deregister(&mut store, 9, &json!({"Node": "n1", "ServiceID": "b"}));
    web.changed().await;
    let gone = version(&mut web);
    assert_eq!((gone.index, gone.rows.len()), (9, 0));
}

// req: STS-5
#[tokio::test(start_paused = true)]
async fn a_restore_ends_it_and_a_new_view_begins() {
    // ruling: M10-Q6
    let mut store = Store::new();
    register(&mut store, 50, &instance("n1", "old", "web"));
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let mut a = views.subscribe(&reader, "web").await.unwrap();
    version(&mut a);
    Restore::new().install(&mut store, 51).unwrap();
    // In the same moment: the old view runs still.
    assert_eq!(views.0.views.lock().unwrap().len(), 1);
    let mut b = views.subscribe(&reader, "web").await.unwrap();
    assert!(version(&mut b).rows.is_empty());
    a.changed().await;
    assert_eq!(a.latest().err(), Some(End::Restored));
    // It is another view, which goes on.
    drop(a);
    register(&mut store, 52, &instance("n1", "new", "web"));
    b.changed().await;
    assert_eq!(version(&mut b).index, 52);
}

// req: STS-5, ARC-6
#[tokio::test(start_paused = true)]
async fn what_no_agent_takes_ends_the_view() {
    // ruling: M10-Q10
    let logs = Logs::default();
    let _guard = tracing::subscriber::set_default(logs.clone());
    let mut store = Store::new();
    let with_output = |i: usize, bytes: usize| {
        let mut request = instance("n1", &format!("s{i:02}"), "web");
        request["Check"] = json!({"Node": "n1", "CheckID": format!("c{i}"),
            "ServiceID": format!("s{i:02}"), "Output": "x".repeat(bytes)});
        request
    };
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let near = MESSAGE_MAX - 1000;
    for i in 0..8 {
        register(&mut store, i as u64 + 1, &with_output(i, near));
    }
    // Just within both limits: 8 of nearly 8 MiB.
    let mut a = views.subscribe(&reader, "web").await.unwrap();
    assert_eq!(version(&mut a).rows.len(), 8);
    register(&mut store, 9, &with_output(8, 8000));
    a.changed().await;
    let above = End::TooLarge(format!("the instances take more than 64 MiB: {WAY_OUT}"));
    assert_eq!(a.latest().err(), Some(above.clone()));
    // Whoever asks again hears the same.
    let mut b = views.subscribe(&reader, "web").await.unwrap();
    assert_eq!(b.latest().err(), Some(above));
    for i in 1..9 {
        deregister(
            &mut store,
            9 + i,
            &json!({"Node": "n1", "ServiceID": format!("s{i:02}")}),
        );
    }
    let mut c = views.subscribe(&reader, "web").await.unwrap();
    assert_eq!(version(&mut c).rows.len(), 1);
    register(&mut store, 20, &with_output(0, MESSAGE_MAX));
    c.changed().await;
    let Err(End::TooLarge(why)) = c.latest() else {
        panic!("a row of 8 MiB");
    };
    assert_eq!(
        why,
        format!("one instance is larger than 8 MiB by itself, which no agent takes: {WAY_OUT}")
    );
    // One line a minute.
    assert_eq!(
        logs.count(
            tracing::Level::WARN,
            "agents cannot subscribe to the service"
        ),
        1
    );
}

// req: STS-5, ARC-6
#[tokio::test(start_paused = true)]
async fn views_of_services_that_do_not_exist_are_bounded() {
    // ruling: M10-Q11
    let mut store = Store::new();
    let logs = Logs::default();
    let _guard = tracing::subscriber::set_default(logs.clone());
    let (views, reader) = (
        Views::new(10 * (VIEW + VERSION + 100), OLD_MAX),
        store.reader(),
    );
    let mut open = Vec::new();
    for i in 0..100 {
        match views.subscribe(&reader, &format!("none-{i}")).await {
            Ok(subscription) => open.push(subscription),
            Err(end) => assert_eq!(end, End::Full),
        }
    }
    assert_eq!(open.len(), 10);
    assert_eq!(logs.count(tracing::Level::WARN, "take more than"), 1);
    // Who has one keeps it, and others may join.
    open.push(views.subscribe(&reader, "NONE-0").await.unwrap());
    register(
        &mut store,
        5,
        &json!({"Node": "n1", "Address": "192.0.2.1"}),
    );
    settled().await;
    assert!(open.iter_mut().all(|o| o.latest().is_ok()));
    drop(open);
    settled().await;
    assert_eq!(held(&views), 0);
    assert!(views.subscribe(&reader, "none-99").await.is_ok());
}

// req: STS-5, ARC-6
#[tokio::test(start_paused = true)]
async fn an_update_beyond_the_limit_ends_the_view() {
    // ruling: M10-Q11: rows and steps are counted before they are kept.
    let run = async |max: usize| {
        let mut store = Store::new();
        register(&mut store, 1, &instance("n0", "x", "db"));
        register(&mut store, 2, &instance("n1", "a", "web"));
        register(&mut store, 3, &instance("n1", "b", "web"));
        let (views, reader) = (Views::new(max, OLD_MAX), store.reader());
        let mut db = views.subscribe(&reader, "db").await.unwrap();
        let mut web = views.subscribe(&reader, "web").await.unwrap();
        let seen = version(&mut web);
        let mut before = seen.held.bytes.load(Ordering::Relaxed);
        for row in &seen.rows {
            before += row.held.bytes.load(Ordering::Relaxed);
        }
        // Two new rows, and a batch of both.
        register(
            &mut store,
            9,
            &json!({"Node": "n1", "Address": "192.0.2.9"}),
        );
        web.changed().await;
        let now = web.latest();
        assert_eq!(version(&mut db).rows.len(), 1);
        // The version before is old only when the new one is there.
        let most = shares(&views).0 + before;
        let step = now.as_ref().map_or(0, |now| now.step[0].1.len());
        // A view that ended keeps nothing.
        drop((seen, web, db, now.clone()));
        let ended = now.err();
        settled().await;
        assert_eq!(held(&views), 0);
        (ended, most, step)
    };
    let (ended, most, step) = run(NOW_MAX).await;
    assert_eq!(ended, None);
    assert!(step > 0);
    assert_eq!(run(most).await.0, None);
    // Without room for the step, then for the second row.
    assert_eq!(run(most - 1).await.0, Some(End::Full));
    assert_eq!(run(most - step - 1).await.0, Some(End::Full));
}

// req: STS-5, ARC-6
#[tokio::test]
async fn many_writes_to_a_large_service_leave_pauses() {
    // ruling: M10-Q5. The time is the real one, which the length of a look needs.
    let mut store = Store::new();
    for i in 0..3000 {
        register(&mut store, i + 1, &instance(&format!("n{i}"), "a", "web"));
    }
    let (views, reader) = (Views::new(NOW_MAX, OLD_MAX), store.reader());
    let mut web = views.subscribe(&reader, "web").await.unwrap();
    let (first, start) = (version(&mut web).number, Instant::now());
    let mut index = 3000;
    while version(&mut web).number < first + 5 {
        index += 1;
        let mut request = instance("n0", "a", "web");
        request["Service"]["Port"] = index.into();
        register(&mut store, index, &request);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // A look takes 1 ms at least, and ten times that is the pause; the writes came 40 times as often.
    let least = Duration::from_millis(4 * 11);
    assert!(start.elapsed() > least, "{:?}", start.elapsed());
}
