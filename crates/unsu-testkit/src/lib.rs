//! Test-only fixtures and cluster harness; see `docs/spec/03-architecture.md` section 2.

use serde_json::Value;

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

    use super::{recorded_message, recorded_values};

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
