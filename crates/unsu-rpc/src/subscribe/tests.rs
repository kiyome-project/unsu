//! The messages against `fixtures/server/m9/logs/b1-1.txt` and `fixtures/server/m10/logs/b4-1.txt`.

use std::path::Path;

use proptest::prelude::*;
use serde_json::{Value as Json, json};
use unsu_structs as state;
use unsu_testkit::recorded_message;

use super::*;

fn log(run: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/server");
    std::fs::read_to_string(path.join(run)).unwrap()
}

/// What stands after `mark` in the first line of the log that has it.
fn after<'a>(log: &'a str, mark: &str) -> &'a str {
    log.lines()
        .find_map(|l| Some(l.split_once(mark)?.1))
        .unwrap()
}

type Parts = (state::Node, state::NodeService, Vec<state::HealthCheck>);

/// `{Node, Service, Checks}` as a health read answers it: durations are texts there.
fn parts(mut instance: Json) -> Parts {
    for check in instance["Checks"].as_array_mut().unwrap() {
        for duration in ["Interval", "Timeout", "DeregisterCriticalServiceAfter"] {
            if let Some(value) = check.pointer_mut(&format!("/Definition/{duration}"))
                && let Some(text) = value.as_str()
            {
                *value = state::go::duration::parse_go_signed(text).unwrap().into();
            }
        }
    }
    let mut part = |name: &str| instance[name].take();
    let (node, service, checks) = (part("Node"), part("Service"), part("Checks"));
    (
        serde_json::from_value(node).unwrap(),
        serde_json::from_value(service).unwrap(),
        serde_json::from_value(checks).unwrap(),
    )
}

fn event(index: u64, health: ServiceHealth) -> Event {
    let payload = Some(Payload::Health(health.into()));
    Event { index, payload }
}

fn present((node, service, checks): &Parts) -> ServiceHealth {
    ServiceHealth::present(node, service, checks)
}

/// The recorded message is `event`, byte for byte.
fn assert_recorded(recorded: &str, event: &Event) {
    let bytes = recorded_message(recorded).unwrap();
    assert_eq!(Event::decode(&*bytes).unwrap(), *event);
    assert_eq!(event.encode_to_vec(), bytes);
}

// This and `recorded_fields_have_their_numbers` hold every number of §11.1.
#[test]
fn recorded_instance_is_made_from_its_registration() {
    // req: WIRE-001
    let log = log("m9/logs/b1-1.txt");
    let read: Vec<Json> = serde_json::from_str(after(&log, "health of web: ")).unwrap();
    let parts = parts(read[0].clone());
    assert_recorded(after(&log, "[web] message "), &event(20, present(&parts)));
}

/// The fields of a message as the log of B4 writes them: `2.2.5` and its value, those of a message
/// within it as well.
fn fields(path: &str, mut bytes: &[u8], out: &mut Vec<(String, Json)>) {
    use prost::encoding::{WireType, decode_key, decode_varint};
    while !bytes.is_empty() {
        let (field, kind) = decode_key(&mut bytes).unwrap();
        let path = format!("{path}{field}");
        let value = match kind {
            WireType::Varint => decode_varint(&mut bytes).unwrap().into(),
            WireType::SixtyFourBit => {
                let (number, rest) = bytes.split_at(8);
                bytes = rest;
                let number = f64::from_le_bytes(number.try_into().unwrap());
                format!("double {number:?}").into()
            }
            _ => {
                let length = decode_varint(&mut bytes).unwrap();
                let (value, rest) = bytes.split_at(usize::try_from(length).unwrap());
                bytes = rest;
                if value.is_empty() {
                    "{}".into()
                } else if value.iter().all(|b| matches!(b, b' '..=b'~')) {
                    str::from_utf8(value).unwrap().into()
                } else {
                    fields(&format!("{path}."), value, out);
                    continue;
                }
            }
        };
        out.push((path, value));
    }
}

/// `name`, `between`, then a JSON value, as often as they follow each other after a comma.
fn pairs(mut text: &str, between: &str) -> Vec<(String, Json)> {
    let mut out = Vec::new();
    while let Some((name, value)) = text.split_once(between) {
        let mut values = serde_json::Deserializer::from_str(value).into_iter::<Json>();
        out.push((name.to_owned(), values.next().unwrap().unwrap()));
        text = value[values.byte_offset()..].trim_start_matches(", ");
        if text.starts_with(';') {
            break;
        }
    }
    out
}

/// The fields of `a` that `b` does not have, by path.
fn more(a: &[(String, Json)], b: &[(String, Json)]) -> Vec<(String, Json)> {
    let mut left = b.to_vec();
    let mut out = a.to_vec();
    out.retain(|field| match left.iter().position(|l| l == field) {
        Some(at) => {
            left.remove(at);
            false
        }
        None => true,
    });
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

#[test]
fn recorded_fields_have_their_numbers() {
    // req: WIRE-001
    let log = log("m10/logs/b4-1.txt");
    let base = json!({
        "Node": {"Node": "n1", "Address": "192.0.2.1", "Datacenter": "dc1",
            "CreateIndex": 19, "ModifyIndex": 19},
        "Service": {"ID": "web-1", "Service": "web", "Weights": {"Passing": 1, "Warning": 1},
            "CreateIndex": 19, "ModifyIndex": 19},
        "Checks": [{"Node": "n1", "CheckID": "c", "Name": "c", "ServiceID": "web-1",
            "ServiceName": "web", "Status": "passing", "CreateIndex": 19, "ModifyIndex": 19}],
    });
    let whole = |instance: &Json| event(19, present(&parts(instance.clone())));
    let first = log.lines().nth(1).unwrap().trim_start();
    assert_recorded(first.split_once(' ').unwrap().1.trim(), &whole(&base));
    let of = |instance: &Json| {
        let mut out = Vec::new();
        let health = present(&parts(instance.clone())).encode_to_vec();
        fields("", &health, &mut out);
        out
    };
    let without_change = of(&base);
    let mut seen = 0;
    for line in log.lines() {
        let Some((what, result)) = line.split_once(" -> ") else {
            continue;
        };
        let Some((message, catalog)) = result.split_once("; in the catalog: ") else {
            continue;
        };
        // Refused, or what `Connect::from` leaves out.
        if message == "no event" || what.contains("SidecarService") {
            continue;
        }
        let mut instance = base.clone();
        for (path, value) in pairs(catalog, "=") {
            let (part, rest) = path.split_once('.').unwrap();
            let mut at = match part {
                "Service" => &mut instance["Service"],
                _ => &mut instance["Checks"][0],
            };
            for key in rest.split('.') {
                at = &mut at[key];
            }
            *at = value;
        }
        let (added, gone) = message.split_once("; without ").unwrap_or((message, ""));
        let mut added = pairs(added, ": ");
        // prost leaves out an empty value of a map, which every reader takes for the same.
        added.retain(|field| *field != ("2.2.6.2".to_owned(), json!("{}")));
        added.sort_by(|a, b| a.0.cmp(&b.0));
        let ours = of(&instance);
        assert_eq!(more(&ours, &without_change), added, "{line}");
        let paths = more(&without_change, &ours).into_iter().map(|f| f.0);
        assert_eq!(paths.collect::<Vec<_>>().join(", "), gone, "{line}");
        seen += 1;
    }
    assert!(seen > 130, "{seen} lines");
}

#[test]
fn recorded_removal_has_no_checks() {
    // req: WIRE-001
    let log = log("m9/logs/b1-1.txt");
    let instance = json!({
        "Node": {"Node": "n3", "Address": "192.0.2.3"},
        "Service": {"ID": "native", "Service": "web", "Port": 91, "Connect": {"Native": true},
            "Weights": {"Passing": 1, "Warning": 1}, "CreateIndex": 40, "ModifyIndex": 40,
            "TaggedAddresses": {"consul-virtual": {"Address": "240.0.0.1", "Port": 91}}},
        "Checks": [],
    });
    let native = parts(instance);
    // The node goes with two instances: a batch.
    let line = log
        .lines()
        .find(|l| l.contains("message {1: 43, 4: "))
        .unwrap();
    let recorded = recorded_message(line.split_once("message ").unwrap().1).unwrap();
    let Some(Payload::Batch(batch)) = Event::decode(&*recorded).unwrap().payload else {
        panic!("{line}");
    };
    let of_native = batch.events.into_iter().find(|e| {
        matches!(&e.payload, Some(Payload::Health(h))
            if h.instance.as_ref().unwrap().service.as_ref().unwrap().id == "native")
    });
    let gone = ServiceHealth::gone(&native.0, &native.1);
    assert_eq!(of_native, Some(event(43, gone.clone())));
    let node = gone.instance.unwrap().node.unwrap();
    let mut numbers = Vec::new();
    fields("", &node.encode_to_vec(), &mut numbers);
    assert_eq!(
        numbers,
        [("2".into(), json!("n3")), ("7".into(), json!("{}"))]
    );
}

#[test]
fn a_shared_payload_goes_behind_its_head() {
    // req: WIRE-001
    let parts = |name: &str| {
        let node = state::Node {
            node: name.into(),
            ..state::Node::default()
        };
        ServiceHealth::gone(&node, &state::NodeService::default())
    };
    let bodies = ["a", "b"].map(|n| Payload::Health(parts(n).into()).encoded());
    let whole = |index, payload: &Bytes| {
        let message = [head(index, payload.len()), payload.clone()].concat();
        let (prefix, message) = message.split_at(PREFIX);
        assert_eq!(prefix[0], 0);
        assert_eq!(
            prefix[1..],
            u32::try_from(message.len()).unwrap().to_be_bytes()
        );
        Event::decode(message).unwrap()
    };
    assert_eq!(whole(300, &bodies[0]), event(300, parts("a")));
    let events = ["a", "b"].map(|n| event(300, parts(n))).to_vec();
    let payload = Some(Payload::Batch(Batch { events }));
    let both = Event {
        index: 300,
        payload,
    };
    assert_eq!(whole(300, &batch(300, &bodies)), both);
    assert_eq!(batch(300, &bodies), both.payload.unwrap().encoded());
}

#[test]
fn recorded_request_is_read() {
    // req: WIRE-001. rpc.md §9.18, and the same with a field that nobody knows.
    let text = r#"{1: 1, 5: "unsu-ref", 10: {1: "web"}}"#;
    let expected = SubscribeRequest {
        topic: 1,
        datacenter: "unsu-ref".into(),
        one: Some(Named { key: "web".into() }),
        ..SubscribeRequest::default()
    };
    for text in [text, &text.replace("10:", "77: 5, 10:")] {
        let bytes = recorded_message(text).unwrap();
        assert_eq!(SubscribeRequest::decode(&*bytes).unwrap(), expected);
    }
}

#[test]
fn token_is_never_shown() {
    // req: WIRE-001
    let request = SubscribeRequest {
        token: "secret".into(),
        datacenter: "dc1".into(),
        ..SubscribeRequest::default()
    };
    let shown = format!("{request:?}");
    assert!(
        shown.contains("dc1") && !shown.contains("secret"),
        "{shown}"
    );
}

fn any_value() -> impl Strategy<Value = Opaque> {
    let leaf = prop_oneof![
        Just(Opaque::Nil),
        any::<bool>().prop_map(Opaque::Bool),
        any::<u64>().prop_map(Opaque::Uint),
        any::<i64>().prop_map(Opaque::Int),
        (-1e9f32..1e9).prop_map(Opaque::F32),
        (-1e9f64..1e9).prop_map(Opaque::F64),
        any::<Vec<u8>>().prop_map(Opaque::Raw),
    ];
    leaf.prop_recursive(3, 16, 4, |inner| {
        let pair = (any::<String>().prop_map(|k| Opaque::str(&k)), inner.clone());
        prop_oneof![
            prop::collection::vec(inner, 0..4).prop_map(Opaque::Array),
            prop::collection::vec(pair, 0..4).prop_map(Opaque::Map),
        ]
    })
}

proptest! {
    #[test]
    fn messages_come_back(
        texts in prop::array::uniform5(any::<String>()),
        numbers in prop::array::uniform5(any::<i64>()),
        yes: bool,
        value in any_value(),
    ) {
        // req: WIRE-001
        let [name, key, tag, output, address] = texts;
        let node = state::Node {
            node: name.clone(),
            meta: Some([(key.clone(), tag.clone())].into_iter().collect()),
            ..state::Node::default()
        };
        let mut service = state::NodeService {
            id: name.clone(),
            port: numbers[0],
            tags: Some(vec![tag, key.clone()]),
            enable_tag_override: yes,
            create_index: numbers[1].unsigned_abs(),
            ..state::NodeService::default()
        };
        let at = state::ServiceAddress { address, port: numbers[2] };
        service.tagged_addresses = Some([(key.clone(), at)].into_iter().collect());
        service.proxy.config = Some([(key, value)].into_iter().collect());
        let mut check = state::HealthCheck { output, ..state::HealthCheck::default() };
        check.definition.ttl = numbers[3];
        let sent = event(numbers[4].unsigned_abs(), ServiceHealth::present(&node, &service, [&check]));
        let bytes = sent.encode_to_vec();
        prop_assert_eq!(Event::decode(&*bytes).unwrap(), sent);
    }
}

// req: WIRE-001, ARC-6
#[test]
fn deep_values_cost_what_their_size_does() {
    let entries = (0..8000).map(|i| (Opaque::str(&format!("key-{i:05}")), Opaque::Uint(i)));
    let small = Opaque::Map(entries.collect());
    let nested = |levels: usize| {
        (0..levels).fold(small.clone(), |value, level| {
            if level % 2 == 0 {
                Opaque::Array(vec![value])
            } else {
                Opaque::Map(vec![(Opaque::str("k"), value)])
            }
        })
    };
    let encode = |value: &Opaque| {
        let took = (0..5).map(|_| {
            let start = std::time::Instant::now();
            std::hint::black_box(Value::from(value).encode_to_vec());
            start.elapsed()
        });
        (Value::from(value).encode_to_vec(), took.min().unwrap())
    };
    // A registration can have 195 levels.
    let (_, flat) = encode(&nested(0));
    let (deep, took) = encode(&nested(195));
    assert!(took < 10 * flat, "{took:?}, flat {flat:?}");
    // It is what it was, level by level.
    let mut bytes = Bytes::from(deep);
    for level in (0..195).rev() {
        let value = match Value::decode(bytes).unwrap().kind {
            Some(Kind::List(list)) if level % 2 == 0 => List::decode(list).unwrap().values.pop(),
            Some(Kind::Map(map)) if level % 2 == 1 => Map::decode(map).unwrap().entries.remove("k"),
            other => panic!("{other:?} at {level}"),
        };
        bytes = value.unwrap().encode_to_vec().into();
    }
    assert_eq!(bytes, encode(&small).0);
}
