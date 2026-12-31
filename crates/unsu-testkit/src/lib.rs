//! Test-only fixtures and cluster harness; see `docs/spec/03-architecture.md` section 2.

use serde_json::{Value, json};

/// The bytes of a protobuf message that `docs/protocol/agent.md` §11 and its logs write as
/// `{1: 20, 10: {2: "text"}}`, the fields in their order; `None` when `text` is not one.
#[must_use]
pub fn recorded_message(text: &str) -> Option<Vec<u8>> {
    let (message, rest) = message(text.trim())?;
    rest.is_empty().then_some(message)
}

/// A name, `between`, then a JSON value, as often as they follow each other after a comma, up to a
/// semicolon; `None` when `text` has something else. So the logs write what a catalog has.
#[must_use]
pub fn recorded_values(mut text: &str, between: &str) -> Option<Vec<(String, Value)>> {
    let mut out = Vec::new();
    while let Some((name, value)) = text.split_once(between) {
        let mut values = serde_json::Deserializer::from_str(value).into_iter();
        out.push((name.to_owned(), values.next()?.ok()?));
        text = value.get(values.byte_offset()..)?.trim_start_matches(", ");
        if text.starts_with(';') {
            break;
        }
    }
    Some(out)
}

/// What Consul's catalog had of each field of a service and of a check, in one of each: the log of
/// `fixtures/server/m10/b4.py` has them registered one at a time.
#[must_use]
pub fn recorded_instance(log: &str) -> Option<[Value; 2]> {
    let mut both = Value::Null;
    let fields = log.split("=== ");
    let fields = fields.filter(|part| part.starts_with("every field of a "));
    for line in fields.flat_map(str::lines) {
        let Some((_, catalog)) = line.split_once("; in the catalog: ") else {
            continue;
        };
        // Refused, or not kept.
        if catalog.starts_with("no") {
            continue;
        }
        for (path, value) in recorded_values(catalog, "=")? {
            let nested = |value, key: &str| json!({key: value});
            add(&mut both, path.rsplit('.').fold(value, nested));
        }
    }
    Some([both.get("Service")?.clone(), both.get("Check")?.clone()])
}

/// Puts into `to` what it lacks of `more`. A list of structures has one.
fn add(to: &mut Value, more: Value) {
    match (to, more) {
        (Value::Object(to), Value::Object(more)) => {
            for (key, value) in more {
                add(to.entry(key).or_insert(Value::Null), value);
            }
        }
        (Value::Array(to), Value::Array(more)) => {
            if let (Some(to @ Value::Object(_)), Some(more)) =
                (to.first_mut(), more.into_iter().next())
            {
                add(to, more);
            }
        }
        (to, more) if [json!(null), json!(""), json!(false)].contains(to) => *to = more,
        _ => {}
    }
}

fn message(text: &str) -> Option<(Vec<u8>, &str)> {
    let mut out = Vec::new();
    let mut rest = text.strip_prefix('{')?;
    while !rest.starts_with('}') {
        let (field, value) = rest.trim_start_matches(", ").split_once(": ")?;
        let field: u64 = field.parse().ok()?;
        let bytes;
        (bytes, rest) = if value.starts_with('{') {
            message(value)?
        } else if value.starts_with('"') {
            let mut texts = serde_json::Deserializer::from_str(value).into_iter::<String>();
            let bytes = texts.next()?.ok()?.into_bytes();
            (bytes, value.get(texts.byte_offset()..)?)
        } else {
            let (number, rest) = value.split_at(value.find([',', '}'])?);
            varint(field << 3, &mut out);
            varint(number.parse().ok()?, &mut out);
            (Vec::new(), rest)
        };
        if !value.starts_with(|c: char| c.is_ascii_digit()) {
            varint(field << 3 | 2, &mut out);
            varint(bytes.len() as u64, &mut out);
            out.extend(bytes);
        }
    }
    Some((out, rest.strip_prefix('}')?))
}

fn varint(mut n: u64, out: &mut Vec<u8>) {
    while n > 0x7f {
        out.push(n.to_le_bytes()[0] | 0x80);
        n >>= 7;
    }
    out.push(n.to_le_bytes()[0]);
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{recorded_instance, recorded_message, recorded_values};

    #[test]
    fn recorded_values_are_read() {
        // req: WIRE-001
        let read = recorded_values(r#"A.b="x, y=1", C=[1, {}]; error "e=1""#, "=").unwrap();
        assert_eq!(
            read,
            [
                ("A.b".into(), json!("x, y=1")),
                ("C".into(), json!([1, {}]))
            ]
        );
        assert_eq!(recorded_values("a=b", "="), None);
    }

    #[test]
    fn a_recorded_instance_has_all_fields() {
        // req: WIRE-001
        let log = "=== every field of a service\n A -> 1; in the catalog: Service.A.b=[{\"c\": \"\"}]\n \
            B -> no event; in the catalog: no instance; error \"x=1\"\n \
            C -> 2; in the catalog: Service.A.b=[{\"c\": 1, \"d\": null}], Service.e=[\"x\"]\n\
            === every field of a check\n F -> 3; in the catalog: Check.f=2\n \
            F -> 3; in the catalog: Check.f=3\n=== odd\n G -> 3; in the catalog: Check.g=3";
        let want = [
            json!({"A": {"b": [{"c": 1, "d": null}]}, "e": ["x"]}),
            json!({"f": 2}),
        ];
        assert_eq!(recorded_instance(log), Some(want));
        assert_eq!(recorded_instance(""), None);
    }

    #[test]
    fn a_recorded_message_is_its_bytes() {
        // req: WIRE-001. The request of `rpc.md` §9.18: 19 bytes.
        let request = recorded_message(r#"{1: 1, 5: "unsu-ref", 10: {1: "web"}}"#);
        assert_eq!(
            request.unwrap(),
            b"\x08\x01\x2a\x08unsu-ref\x52\x05\x0a\x03web"
        );
        assert_eq!(
            recorded_message("{2: {}, 3: 300}").unwrap(),
            b"\x12\0\x18\xac\x02"
        );
        for wrong in ["", "{", "{1}", "{1: }", "{x: 1}", r#"{1: "a}"#, "{1: 1} "] {
            assert_eq!(
                recorded_message(wrong.trim_start()).is_some(),
                wrong.ends_with(' ')
            );
        }
    }
}
