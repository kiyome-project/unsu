//! What a message can make of a few bytes: an empty check takes two of them, and some 800 in memory.
//! So its elements are counted before it is decoded.

use bytes::{Buf as _, Bytes};
use prost::Message as _;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};

use super::Event;
use crate::BODY_MAX_ELEMENTS;

/// The fields of a message that count: those there can be many of, and the way to them. Each with what
/// counts in it.
struct Shape(&'static [(u32, Option<&'static Shape>)]);

static EVENT: Shape = Shape(&[(4, Some(&BATCH)), (10, Some(&HEALTH))]);
static BATCH: Shape = Shape(&[(1, Some(&EVENT))]);
static HEALTH: Shape = Shape(&[(2, Some(&INSTANCE))]);
static INSTANCE: Shape = Shape(&[(1, Some(&NODE)), (2, Some(&SERVICE)), (3, Some(&CHECK))]);
static NODE: Shape = Shape(&[(5, None), (6, None)]);
static SERVICE: Shape = Shape(&[
    (4, None),
    (6, None),
    (11, Some(&PROXY)),
    (12, Some(&CONNECT)),
    (15, None),
    (20, None),
]);
static CONNECT: Shape = Shape(&[(4, Some(&PEER_META))]);
static PEER_META: Shape = Shape(&[(1, None), (2, None)]);
static PROXY: Shape = Shape(&[
    (5, Some(&MAP)),
    (6, Some(&UPSTREAM)),
    (8, Some(&EXPOSE)),
    (12, Some(&EXTENSION)),
    (14, None),
]);
static UPSTREAM: Shape = Shape(&[(7, Some(&MAP))]);
static EXPOSE: Shape = Shape(&[(2, None)]);
static EXTENSION: Shape = Shape(&[(3, Some(&MAP))]);
static CHECK: Shape = Shape(&[(9, None), (10, Some(&DEFINITION))]);
static DEFINITION: Shape = Shape(&[(3, Some(&HEADER)), (10, None)]);
static HEADER: Shape = Shape(&[(2, Some(&VALUES))]);
static VALUES: Shape = Shape(&[(1, None)]);
static MAP: Shape = Shape(&[(1, Some(&ENTRY))]);
static ENTRY: Shape = Shape(&[(2, Some(&VALUE))]);
static VALUE: Shape = Shape(&[(5, Some(&MAP)), (6, Some(&LIST))]);
static LIST: Shape = Shape(&[(1, Some(&VALUE))]);

// unsu texts
const TOO_MANY: &str = "a message with too many elements";
const CUT: &str = "a message is cut";

impl Event {
    /// Decodes `message`, unless it has more elements than a request may have.
    ///
    /// # Errors
    /// If it has more, or is no message.
    pub fn read(message: Bytes) -> Result<Self, String> {
        let mut left = BODY_MAX_ELEMENTS;
        let mut parts = vec![(&*message, &EVENT)];
        while let Some((mut part, shape)) = parts.pop() {
            while part.has_remaining() {
                let (tag, wire) = decode_key(&mut part).map_err(|e| e.to_string())?;
                let counts = shape.0.iter().find(|(counted, _)| *counted == tag);
                let Some((_, inner)) = counts.filter(|_| wire == WireType::LengthDelimited) else {
                    skip_field(wire, tag, &mut part, DecodeContext::default())
                        .map_err(|e| e.to_string())?;
                    continue;
                };
                let length = decode_varint(&mut part).map_err(|e| e.to_string())?;
                let length = usize::try_from(length).unwrap_or(usize::MAX);
                let (field, rest) = part.split_at_checked(length).ok_or(CUT)?;
                part = rest;
                left = left.checked_sub(1).ok_or(TOO_MANY)?;
                parts.extend(inner.map(|inner| (field, inner)));
            }
        }
        Self::decode(message).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    /// A field with `body` in it.
    fn field(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut field = Vec::new();
        prost::encoding::encode_key(tag.into(), WireType::LengthDelimited, &mut field);
        prost::encoding::encode_varint(body.len() as u64, &mut field);
        [&field, body].concat()
    }

    /// `body` within the fields `path`, the outermost first.
    fn within(path: &[u8], body: Vec<u8>) -> Bytes {
        let body = path.iter().rev().fold(body, |body, tag| field(*tag, &body));
        body.into()
    }

    // req: CACHE-002, ARC-6
    #[test]
    fn elements_are_counted_wherever_they_are() {
        // Checks, tags, ports, entries of a `Config`, values of a list in one, and events.
        let paths: [(&[u8], u8); 6] = [
            (&[10, 2], 3),
            (&[10, 2, 2], 4),
            (&[10, 2, 2], 20),
            (&[10, 2, 2, 11, 5], 1),
            (&[10, 2, 2, 11, 5, 1, 2, 6], 1),
            (&[4], 1),
        ];
        let most = usize::try_from(BODY_MAX_ELEMENTS).unwrap();
        for (path, tag) in paths {
            let many = |n: usize| within(path, [field(tag, &[])].concat().repeat(n));
            let fits = many(most - path.len());
            assert_eq!(Event::read(fits.clone()), Ok(Event::decode(fits).unwrap()));
            let too_many = Event::read(many(most - path.len() + 1));
            assert_eq!(too_many, Err(TOO_MANY.to_owned()), "{path:?}");
        }
        // Not a text that looks like many elements, nor a field that nobody knows.
        for path in [&[10, 2, 3, 6][..], &[10, 2, 99]] {
            let text = within(path, b"\x1a\x00".repeat(most * 2));
            assert!(Event::read(text).is_ok(), "{path:?}");
        }
        for bad in [&[0x52, 5, 1][..], &[0x52, 0xff], &[0x52, 1, 0x12], &[0]] {
            assert!(Event::read(Bytes::from_static(bad)).is_err(), "{bad:?}");
        }
    }

    // req: CACHE-002, ARC-6
    #[test]
    fn no_field_is_forgotten() {
        let shapes: HashMap<_, _> = [
            ("Payload", &EVENT),
            ("Batch", &BATCH),
            ("ServiceHealth", &HEALTH),
            ("Instance", &INSTANCE),
            ("Node", &NODE),
            ("Service", &SERVICE),
            ("Connect", &CONNECT),
            ("PeerMeta", &PEER_META),
            ("Proxy", &PROXY),
            ("Upstream", &UPSTREAM),
            ("Expose", &EXPOSE),
            ("EnvoyExtension", &EXTENSION),
            ("Check", &CHECK),
            ("Definition", &DEFINITION),
            ("Values", &VALUES),
            ("Map", &MAP),
            ("Kind", &VALUE),
            ("List", &LIST),
        ]
        .into();
        // The type of a field, by the last name in its line; two have another name than their fields.
        let of = |name: &str| match name {
            "Event" => Some(&EVENT),
            "Value" => Some(&VALUE),
            "Kind" | "Payload" => None,
            name => shapes.get(name).copied(),
        };
        let mut found: HashMap<&str, Vec<u32>> = HashMap::new();
        let (mut parent, mut tag) = ("", None);
        for line in include_str!("../subscribe.rs").lines().map(str::trim) {
            let named = ["pub struct ", "pub enum "].map(|begin| line.strip_prefix(begin));
            if let Some(name) = named.into_iter().flatten().next() {
                parent = name.split([' ', '(']).next().unwrap();
            } else if let Some((attribute, end)) = line
                .strip_prefix("#[prost(")
                .and_then(|l| l.split_once("tag = \""))
            {
                let number: u32 = end.split_once('"').unwrap().0.parse().unwrap();
                tag = Some((number, attribute));
            } else if let Some((number, attribute)) = tag.take() {
                let mut name = line.split(|c: char| !c.is_alphanumeric());
                let name = name.rfind(|n| !n.is_empty()).unwrap();
                let inner = if attribute.contains("message") {
                    of(name)
                } else {
                    // A message that is kept as bytes.
                    of(line.split('(').next().unwrap()).filter(|_| parent == "Kind")
                };
                let many = attribute.contains("repeated") || attribute.contains("btree_map");
                if !many && inner.is_none() {
                    continue;
                }
                found.entry(parent).or_default().push(number);
                let shape = shapes[parent].0.iter().find(|(t, _)| *t == number);
                let (_, known) = shape.unwrap_or_else(|| panic!("{parent} {number}"));
                let known = known.map(|k| {
                    if attribute.contains("btree_map") {
                        k.0[0].1.unwrap()
                    } else {
                        k
                    }
                });
                match (inner, known) {
                    (None, None) => {}
                    (Some(a), Some(b)) => assert!(std::ptr::eq(a, b), "{parent} {number}"),
                    _ => panic!("{parent} {number}"),
                }
            }
        }
        for (name, shape) in shapes {
            assert_eq!(found[name].len(), shape.0.len(), "{name}");
        }
    }
}
