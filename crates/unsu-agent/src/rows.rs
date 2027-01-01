//! The instances of a service as a stream told them (`agent.md` §11.3): pure, without a clock and
//! without a network.

use std::sync::Arc;

use imbl::OrdMap;
use indexmap::IndexMap;
use unsu_rpc::subscribe::{Batch, Event, Message as _, Payload, ServiceHealth};
use unsu_state::{fold, folds_equal, node_key};
use unsu_structs::go::Opaque;
use unsu_structs::{CheckServiceNode, HealthCheck, Node, NodeService};

/// What a text or a list takes beside its bytes: its place in what has it, and its allocation.
const PLACE: usize = 48;

/// What an instance takes at least: its structs, its key, its place in the map.
const ROW: usize =
    size_of::<CheckServiceNode>() + size_of::<Node>() + size_of::<NodeService>() + 6 * PLACE;

struct Row {
    instance: Arc<CheckServiceNode>,
    size: usize,
}

/// The instances of a service. A clone is cheap.
#[derive(Clone, Default)]
pub(crate) struct Rows {
    /// By the folded name of the node and the folded ID of the service: the order of the server.
    map: OrdMap<(String, String), Arc<Row>>,
    pub index: u64,
    /// About what they take in memory.
    pub size: usize,
}

impl Rows {
    /// The instances of an answer with `index`, which took `bytes`.
    pub fn of(nodes: Vec<CheckServiceNode>, index: u64, bytes: usize) -> Self {
        let mut rows = Self {
            index,
            size: bytes,
            ..Self::default()
        };
        for instance in nodes {
            if let (Some(node), Some(service)) = (&instance.node, &instance.service) {
                let key = (node_key(&node.node), fold(&service.id));
                let size = ROW + places(&instance);
                rows.size += size;
                let instance = Arc::new(instance);
                rows.map.insert(key, Arc::new(Row { instance, size }));
            }
        }
        rows
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// About what `nodes`, which are some of these, take in memory.
    pub fn size_of(&self, nodes: &[CheckServiceNode]) -> usize {
        if nodes.len() == self.map.len() {
            return self.size;
        }
        let of = |of: &CheckServiceNode| {
            let key = (
                node_key(&of.node.as_ref()?.node),
                fold(&of.service.as_ref()?.id),
            );
            Some(self.map.get(&key)?.size)
        };
        nodes.iter().filter_map(of).sum()
    }

    pub fn instances(&self) -> impl Iterator<Item = Arc<CheckServiceNode>> + Send {
        self.map.values().map(|row| Arc::clone(&row.instance))
    }

    fn put(&mut self, health: ServiceHealth, service: &str) -> Result<(), &'static str> {
        let ServiceHealth { gone, instance } = health;
        // unsu texts, here and below
        let instance = instance.ok_or("an event without an instance")?;
        let bytes = instance.encoded_len();
        let instance = instance.read()?;
        let (Some(node), Some(of)) = (&instance.node, &instance.service) else {
            return Err("an instance without its node or its service");
        };
        if !folds_equal(&of.service, service) {
            return Err("an instance of another service");
        }
        let key = (node_key(&node.node), fold(&of.id));
        let old = if gone {
            // One that was never there is gone as well.
            self.map.remove(&key)
        } else {
            let size = ROW + bytes + places(&instance);
            self.size += size;
            let instance = Arc::new(instance);
            self.map.insert(key, Arc::new(Row { instance, size }))
        };
        self.size -= old.map_or(0, |row| row.size);
        Ok(())
    }
}

/// What the lists and maps of an instance take beside the bytes of the message.
fn places(instance: &CheckServiceNode) -> usize {
    let mut places = 0;
    if let Some(node) = &instance.node {
        places += map(node.tagged_addresses.as_ref(), |_| 0) + map(node.meta.as_ref(), |_| 0);
    }
    if let Some(service) = &instance.service {
        places += texts(service.tags.as_ref())
            + map(service.meta.as_ref(), |_| 0)
            + map(service.tagged_addresses.as_ref(), |_| 0)
            + values(&service.ports)
            + map(service.proxy.config.as_ref(), values)
            + values(&service.proxy.local_service_ports)
            + list(service.proxy.upstreams.as_ref(), |u| {
                map(u.config.as_ref(), values)
            })
            + list(service.proxy.envoy_extensions.as_ref(), |e| {
                map(e.arguments.as_ref(), values)
            })
            + list(service.proxy.expose.paths.as_ref(), |_| 0);
        if let Some(meta) = &service.connect.peer_meta {
            places += texts(meta.sni.as_ref()) + texts(meta.spiffe_id.as_ref());
        }
    }
    places
        + list(instance.checks.as_ref(), |check: &HealthCheck| {
            texts(check.service_tags.as_ref())
                + map(check.definition.header.as_ref(), |values| {
                    PLACE * (values.len() + 1)
                })
                + texts(check.definition.script_args.as_ref())
        })
}

fn texts(of: Option<&Vec<String>>) -> usize {
    of.map_or(0, |of| of.len() * PLACE)
}

fn list<T>(of: Option<&Vec<T>>, within: impl Fn(&T) -> usize) -> usize {
    let of = of.into_iter().flatten();
    of.map(|one| size_of::<T>() + PLACE + within(one)).sum()
}

fn map<T>(of: Option<&IndexMap<String, T>>, within: impl Fn(&T) -> usize) -> usize {
    let of = of.into_iter().flatten();
    of.map(|(_, value)| 2 * PLACE + size_of::<T>() + within(value))
        .sum()
}

/// The recursion ends: `Instance::read` bounds the levels.
fn values(of: &Opaque) -> usize {
    let one = |value| size_of::<Opaque>() + PLACE + values(value);
    match of {
        Opaque::Array(all) => all.iter().map(one).sum(),
        Opaque::Map(all) => all.iter().map(|(k, v)| one(k) + one(v)).sum(),
        _ => 0,
    }
}

/// What a message led to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Took {
    /// The snapshot goes on.
    More,
    /// Readers may see the rows.
    Whole,
    /// The subscription is of no use any more.
    Bad(&'static str),
}

/// What one subscription told.
pub(crate) struct Staged {
    service: String,
    /// What readers see: the last whole snapshot with its changes.
    shown: Rows,
    /// The snapshot that is under way.
    next: Option<Rows>,
}

impl Staged {
    /// Before the first snapshot of `service`; until its end `shown` stands.
    pub fn new(service: &str, shown: Rows) -> Self {
        Self {
            service: service.to_owned(),
            shown,
            next: Some(Rows::default()),
        }
    }

    pub fn rows(&self) -> &Rows {
        &self.shown
    }

    /// Whether a snapshot is under way.
    pub fn is_partial(&self) -> bool {
        self.next.is_some()
    }

    /// About what all takes in memory.
    pub fn size(&self) -> usize {
        self.shown.size + self.next.as_ref().map_or(0, |rows| rows.size)
    }

    /// The size of the larger one: of what readers see, or of the snapshot under way.
    pub fn largest(&self) -> usize {
        let next = self.next.as_ref().map_or(0, |rows| rows.size);
        self.shown.size.max(next)
    }

    /// Drops what readers see if a snapshot is under way, and says whether there was something.
    pub fn forget(&mut self) -> bool {
        self.next.is_some() && std::mem::take(&mut self.shown).size > 0
    }

    pub fn take(&mut self, event: Event) -> Took {
        let Event { index, payload } = event;
        let events = match payload {
            // Also in the middle, where Consul's agents fail (ruling: M12-Q12).
            Some(Payload::StartAnew(_)) => {
                self.next = Some(Rows::default());
                return Took::More;
            }
            Some(Payload::EndOfSnapshot(_)) => {
                let Some(rows) = self.next.take() else {
                    return Took::Bad("the end of a snapshot that did not begin");
                };
                self.shown = Rows { index, ..rows };
                return Took::Whole;
            }
            Some(Payload::Health(health)) => vec![*health],
            Some(Payload::Batch(Batch { events })) => {
                let of = |event: Event| match event.payload {
                    Some(Payload::Health(health)) => Some(*health),
                    _ => None,
                };
                let Some(events) = events.into_iter().map(of).collect() else {
                    return Took::Bad("a batch with something else than instances");
                };
                events
            }
            None => return Took::Bad("an unknown message"),
        };
        // All events of a message or none.
        let mut rows = self.next.as_ref().unwrap_or(&self.shown).clone();
        for event in events {
            if let Err(why) = rows.put(event, &self.service) {
                return Took::Bad(why);
            }
        }
        // It may be lower than before (`agent.md` §11.4).
        rows.index = index;
        if let Some(next) = &mut self.next {
            *next = rows;
            return Took::More;
        }
        self.shown = rows;
        Took::Whole
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use proptest::prelude::*;
    use serde_json::json;
    use unsu_testkit::recorded_message;

    use super::*;

    fn log(run: &str) -> String {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/server");
        std::fs::read_to_string(path.join(run)).unwrap()
    }

    fn health(node: &str, id: &str, port: i64, tags: &[&str]) -> ServiceHealth {
        let node: Node = serde_json::from_value(json!({"Node": node})).unwrap();
        let service = json!({"ID": id, "Service": "web", "Port": port, "Tags": tags,
            "Meta": {"a": "b"}, "Proxy": {"Config": {"c": [1, {"d": "e"}]}}});
        let service: NodeService = serde_json::from_value(service).unwrap();
        ServiceHealth::present(&node, &service, [])
    }

    fn gone(node: &str, id: &str) -> ServiceHealth {
        ServiceHealth {
            gone: true,
            ..health(node, id, 0, &[])
        }
    }

    fn event(index: u64, payload: Payload) -> Event {
        Event {
            index,
            payload: Some(payload),
        }
    }

    fn one(index: u64, health: ServiceHealth) -> Event {
        event(index, Payload::Health(health.into()))
    }

    fn batch(index: u64, all: impl IntoIterator<Item = ServiceHealth>) -> Event {
        let events = all.into_iter().map(|h| one(index, h)).collect();
        event(index, Payload::Batch(Batch { events }))
    }

    fn end(index: u64) -> Event {
        event(index, Payload::EndOfSnapshot(true))
    }

    const ANEW: Payload = Payload::StartAnew(true);

    /// What readers see: the index, and node, ID and port of each instance.
    fn seen(staged: &Staged) -> (u64, String) {
        let rows = staged.rows();
        let row = |row: Arc<CheckServiceNode>| {
            let (node, service) = (row.node.as_ref().unwrap(), row.service.as_ref().unwrap());
            format!("{}/{}:{}", node.node, service.id, service.port)
        };
        let all: Vec<_> = rows.instances().map(row).collect();
        (rows.index, all.join(" "))
    }

    fn staged() -> Staged {
        Staged::new("WEB", Rows::default())
    }

    // req: CACHE-002, WIRE-001
    #[test]
    fn the_recorded_streams_are_read() {
        let log = log("m9/logs/b1-1.txt");
        let messages = |of: &str| -> Vec<Event> {
            let mark = format!(" [{of}] message ");
            let all = log.lines().filter_map(|l| Some(l.split_once(&mark)?.1));
            let read = |text| Event::decode(&*recorded_message(text)?).ok();
            all.map(|text| read(text).unwrap_or_else(|| panic!("{text}")))
                .collect()
        };
        let mut web = staged();
        let mut steps = Vec::new();
        for message in messages("web") {
            let took = web.take(message);
            assert!(!matches!(took, Took::Bad(_)), "{took:?}");
            let (index, seen) = seen(&web);
            steps.push(format!("{index} {seen}"));
        }
        // The first is whole at its end; then each message shows.
        assert_eq!(
            steps.get(..8).unwrap(),
            [
                "0 ",
                "20 n1/web-1:1003",
                "21 n1/web-1:1003 n2/web-2:80",
                "22 n1/web-1:1003 n2/web-2:80 n5/web-5:5001",
                "23 n1/web-1:1003 n2/web-2:80",
                "25 n1/web-1:1003 n2/web-2:81",
                "26 n1/web-1:1003 n2/web-2:81",
                "27 n1/web-1:1003 n2/web-2:81",
            ]
        );
        let emptied = steps.iter().position(|s| s == "44 ").unwrap();
        assert!(
            steps
                .get(emptied + 1)
                .unwrap()
                .starts_with("45 n100/web-100:80")
        );

        let mut many = staged();
        let took: Vec<_> = messages("many").into_iter().map(|m| many.take(m)).collect();
        assert_eq!(took.last(), Some(&Took::Whole));
        assert_eq!(many.rows().map.len(), 6);
        let mut none = staged();
        for message in messages("none") {
            assert_eq!(none.take(message), Took::Whole);
        }
        assert_eq!(seen(&none), (20, String::new()));
        // Another topic is nothing for a view.
        assert!(matches!(
            staged().take(messages("list").swap_remove(0)),
            Took::Bad(_)
        ));
    }

    // req: CACHE-002, WIRE-001
    #[test]
    fn a_recorded_batch_is_read() {
        let log = log("m10/logs/b4-1.txt");
        let instances = log.lines().filter_map(|l| {
            let text = l.get(l.find("{1: ")?..)?;
            Event::decode(&*recorded_message(text)?).ok()
        });
        let mut read = 0;
        for message in instances {
            let Some(Payload::Health(health)) = &message.payload else {
                continue;
            };
            let of = health.instance.as_ref().unwrap().service.as_ref();
            let mut staged = Staged::new(&of.unwrap().name, Rows::default());
            assert_eq!(staged.take(message), Took::More);
            assert_eq!(staged.take(end(9)), Took::Whole);
            assert_eq!(staged.rows().map.len(), 1);
            read += 1;
        }
        assert!(read > 5, "{read}");
    }

    // req: ARC-6
    #[test]
    fn some_rows_have_their_part_of_the_size() {
        let mut staged = staged();
        for (node, id) in [("A", "Web"), ("b", "web"), ("c", "web")] {
            staged.take(event(9, Payload::Health(health(node, id, 80, &[]).into())));
        }
        assert_eq!(staged.take(end(9)), Took::Whole);
        let rows = staged.rows();
        let mut nodes: Vec<_> = rows.instances().map(|row| (*row).clone()).collect();
        assert_eq!(rows.size_of(&nodes), rows.size);
        let last = rows.size_of(&nodes.split_off(2));
        assert!(last > 0);
        assert_eq!(rows.size_of(&nodes) + last, rows.size);
        assert_eq!(rows.size_of(&[]), 0);
    }

    // req: CACHE-002 (ruling M12-Q12)
    #[test]
    fn nothing_shows_before_the_end_of_a_snapshot() {
        let mut s = staged();
        let empty = (0, String::new());
        assert_eq!(s.take(one(5, health("n2", "w", 1, &[]))), Took::More);
        assert_eq!(s.take(one(5, health("N1", "w", 1, &[]))), Took::More);
        assert_eq!(seen(&s), empty);
        assert_eq!(s.take(end(5)), Took::Whole);
        assert_eq!(seen(&s), (5, "N1/w:1 n2/w:1".into()));

        // A second one, begun twice: what was there stands until its end.
        let old = seen(&s);
        assert_eq!(s.take(event(0, ANEW)), Took::More);
        assert_eq!(s.take(one(8, health("n3", "w", 1, &[]))), Took::More);
        assert_eq!(s.take(event(0, ANEW)), Took::More);
        assert_eq!(s.take(one(3, health("n4", "w", 1, &[]))), Took::More);
        assert_eq!(seen(&s), old);
        assert!(s.size() > s.rows().size);
        assert_eq!(s.take(end(3)), Took::Whole);
        assert_eq!(seen(&s), (3, "n4/w:1".into()));
        assert_eq!(s.size(), s.rows().size);

        // One gone that never was; two messages of one index; a lower index; other letters.
        assert_eq!(s.take(one(9, gone("n9", "w"))), Took::Whole);
        assert_eq!(seen(&s), (9, "n4/w:1".into()));
        assert_eq!(s.take(one(9, health("n4", "w", 2, &[]))), Took::Whole);
        assert_eq!(seen(&s), (9, "n4/w:2".into()));
        assert_eq!(s.take(one(7, health("N4", "W", 3, &[]))), Took::Whole);
        assert_eq!(seen(&s), (7, "N4/W:3".into()));
        let two = [gone("n4", "w"), health("n5", "w", 4, &[])];
        assert_eq!(s.take(batch(10, two)), Took::Whole);
        assert_eq!(seen(&s), (10, "n5/w:4".into()));

        // What is of no use changes nothing, not even the good half of a batch.
        let old = seen(&s);
        let other = |name: &str| {
            let mut other = health("n6", "w", 1, &[]);
            other
                .instance
                .as_mut()
                .unwrap()
                .service
                .as_mut()
                .unwrap()
                .name = name.into();
            other
        };
        let mut without = health("n6", "w", 1, &[]);
        without.instance.as_mut().unwrap().node = None;
        let nothing = ServiceHealth {
            gone: false,
            instance: None,
        };
        let nested = Batch {
            events: vec![batch(1, [])],
        };
        for bad in [
            one(11, other("api")),
            batch(11, [health("n7", "w", 1, &[]), other("api")]),
            one(11, without),
            one(11, nothing),
            event(11, Payload::Batch(nested)),
            end(11),
            Event {
                index: 11,
                payload: None,
            },
        ] {
            let shown = format!("{bad:?}");
            assert!(matches!(s.take(bad), Took::Bad(_)), "{shown}");
            assert_eq!(seen(&s), old);
        }
        assert_eq!(s.take(one(11, other("Web"))), Took::Whole);

        // A new subscription goes on from what the last one told.
        let mut next = Staged::new("web", s.rows().clone());
        assert_eq!(seen(&next), seen(&s));
        assert_eq!(next.take(one(1, health("n1", "w", 1, &[]))), Took::More);
        assert_eq!(seen(&next), seen(&s));
        assert_eq!(next.take(end(1)), Took::Whole);
        assert_eq!(seen(&next), (1, "n1/w:1".into()));
    }

    proptest! {
        // req: CACHE-002, ARC-6
        #[test]
        fn size_goes_with_the_rows(
            messages in prop::collection::vec((0..12_u8, prop::collection::vec((0..6_u8, any::<bool>(), 0..9_usize), 0..4)), 0..60)
        ) {
            let mut s = staged();
            // The number of tags of each instance: the same another way.
            let (mut shown, mut next) = (BTreeMap::new(), Some(BTreeMap::new()));
            for (i, (kind, all)) in messages.into_iter().enumerate() {
                let index = i as u64;
                match kind {
                    0 => {
                        next = Some(BTreeMap::new());
                        s.take(event(index, ANEW));
                    }
                    1 | 2 => {
                        let whole = next.take();
                        let took = s.take(end(index));
                        prop_assert_eq!(took == Took::Whole, whole.is_some());
                        shown = whole.unwrap_or(shown);
                    }
                    _ => {
                        let of = next.as_mut().unwrap_or(&mut shown);
                        let mut events = Vec::new();
                        for (node, is_gone, tags) in all {
                            let node = format!("n{node}");
                            if is_gone {
                                of.remove(&node);
                                events.push(gone(&node, "w"));
                            } else {
                                events.push(health(&node, "w", 1, &vec!["v"; tags]));
                                of.insert(node, tags);
                            }
                        }
                        s.take(batch(index, events));
                    }
                }
                let of = |rows: &Rows| {
                    let sum: usize = rows.map.values().map(|r| r.size).sum();
                    assert_eq!(rows.size, sum);
                    let tags = |r: &Arc<Row>| r.instance.service.as_ref().unwrap().tags.as_ref().map_or(0, Vec::len);
                    rows.map.iter().map(|((node, _), r)| (node.clone(), tags(r))).collect::<BTreeMap<_, _>>()
                };
                prop_assert_eq!(of(&s.shown), shown.clone());
                prop_assert_eq!(s.next.as_ref().map(of), next.clone());
            }
        }
    }

    /// The memory of this process that is no file, in bytes.
    fn memory() -> usize {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find_map(|l| l.strip_prefix("RssAnon:"));
        let kib = line.unwrap().trim().trim_end_matches(" kB");
        kib.parse::<usize>().unwrap() << 10
    }

    // req: ARC-6 (ruling M12-Q11). Alone in its process, as `cargo nextest` runs it.
    #[test]
    fn size_is_about_what_the_rows_take() {
        let many = |of: usize| -> Vec<String> { (0..of).map(|i| i.to_string()).collect() };
        let service = |value: serde_json::Value| {
            let mut whole = json!({"ID": "w", "Service": "web"});
            whole
                .as_object_mut()
                .unwrap()
                .extend(value.as_object().unwrap().clone());
            whole
        };
        let map = |of: usize| -> serde_json::Value {
            many(of)
                .into_iter()
                .map(|k| (k, json!("v")))
                .collect::<serde_json::Map<_, _>>()
                .into()
        };
        let checks: Vec<HealthCheck> = serde_json::from_value(json!([{"CheckID": "c"}])).unwrap();
        let cases = [
            ("small", 20_000, service(json!({})), 0),
            ("tags", 200, service(json!({"Tags": many(5000)})), 0),
            ("meta", 200, service(json!({"Meta": map(5000)})), 0),
            (
                "config",
                200,
                service(json!({"Proxy": {"Config": map(5000)}})),
                0,
            ),
            (
                "list",
                200,
                service(json!({"Proxy": {"Config": {"l": vec![1; 5000]}}})),
                0,
            ),
            (
                "upstreams",
                200,
                service(json!({"Proxy": {"Upstreams": vec![json!({}); 500]}})),
                0,
            ),
            ("checks", 200, service(json!({})), 500),
        ];
        for (what, rows, service, of_checks) in cases {
            let service: NodeService = serde_json::from_value(service).unwrap();
            let checks = checks.iter().cycle().take(of_checks);
            let before = memory();
            let mut s = staged();
            for i in 0..rows {
                let node: Node = serde_json::from_value(json!({"Node": i.to_string()})).unwrap();
                s.take(one(
                    1,
                    ServiceHealth::present(&node, &service, checks.clone()),
                ));
            }
            let (size, takes) = (s.size(), memory().saturating_sub(before));
            assert!(
                takes < size * 3 / 2 && size < takes * 3,
                "{what}: {size}, but {takes}"
            );
            // It stays, so that the next case does not take its place.
            std::mem::forget(s);
        }
    }
}
