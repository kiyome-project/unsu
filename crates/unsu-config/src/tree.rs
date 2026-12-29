//! HCL and JSON into one value tree (config.md §2: JSON objects are HCL
//! blocks). Strings zeroize on drop, as any of them may be `encrypt`.

use std::collections::BTreeMap;

use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use zeroize::Zeroizing;

use crate::error::ConfigError;
use crate::hcl1;

/// The deepest an HCL source may nest, counting objects, lists and block labels (ARC-6).
// ruling: unsu limit, M4d-Q121; `serde_json` stops at 128 on its own.
pub(crate) const MAX_DEPTH: usize = 64;

/// A config object.
pub(crate) type Map = BTreeMap<String, Node>;

/// A config value.
#[derive(Clone)]
pub(crate) enum Node {
    /// Only for the services that are sent on; see [`Node::settled`].
    Null,
    Bool(bool),
    Int(i64),
    /// A number that is not written as an integer.
    Float(f64),
    Str(Zeroizing<String>),
    List(Vec<Node>),
    Map(Map),
}

impl Node {
    /// The Go type name `mapstructure` would see, for type errors (config.md §2
    /// observed `string`, `int` and `bool`; the others are unsu's).
    pub(crate) fn go_type(&self) -> &'static str {
        match self {
            Node::Null => "null",
            Node::Bool(_) => "bool",
            Node::Int(_) => "int",
            Node::Float(_) => "float64",
            Node::Str(_) => "string",
            Node::List(_) => "slice",
            Node::Map(_) => "map",
        }
    }

    pub(crate) fn is_null(&self) -> bool {
        matches!(self, Node::Null)
    }

    /// The value without a null: a null key is unset, and one in a list is the empty string
    /// (config.md §3.1, "Repeated name in JSON").
    pub(crate) fn settled(self) -> Option<Node> {
        Some(match self {
            Node::Null => return None,
            // Dropped, it could leave a list empty, which is no restriction for some keys.
            Node::List(items) => {
                let items = items.into_iter().map(Node::settled);
                Node::List(items.map(|i| i.unwrap_or_else(|| Node::str(""))).collect())
            }
            Node::Map(map) => {
                let all = map.into_iter().map(|(k, v)| Some((k, v.settled()?)));
                Node::Map(all.flatten().collect())
            }
            other => other,
        })
    }

    pub(crate) fn str(s: impl Into<String>) -> Node {
        Node::Str(Zeroizing::new(s.into()))
    }
}

/// `text` as JSON. `name` names the source in errors. Of a repeated name the last value alone
/// counts, and `null` is no value; in a list it is the empty string (config.md §3.1, "Repeated name
/// in JSON").
pub(crate) fn parse_json(text: &str, name: &str) -> Result<Map, ConfigError> {
    let map = parse_json_nulls(text, name)?.into_iter();
    Ok(map.filter_map(|(k, v)| Some((k, v.settled()?))).collect())
}

/// [`parse_json`] with the `null`s.
pub(crate) fn parse_json_nulls(text: &str, name: &str) -> Result<Map, ConfigError> {
    // config.md §3.2, "JSON files": 0 bytes set nothing.
    if text.is_empty() {
        return Ok(Map::new());
    }
    json(text, name, false)
}

/// `text` as HCL1, or as strict JSON if it starts with `{` (config.md §3.2, "Which reader").
pub(crate) fn parse_hcl(text: &str, name: &str) -> Result<Map, ConfigError> {
    // ruling: M4d-Q121. Consul's own reader of this form drops members without a word.
    if text
        .trim_start_matches([' ', '\t', '\r', '\n'])
        .starts_with('{')
    {
        return json(text, name, true);
    }
    hcl1::read(text).map_err(|fault| refused(name, fault.show(text)))
}

fn refused(name: &str, detail: String) -> ConfigError {
    ConfigError::Parse {
        source_name: name.to_owned(),
        detail,
    }
}

fn json(text: &str, name: &str, strict: bool) -> Result<Map, ConfigError> {
    let mut reader = serde_json::Deserializer::from_str(text);
    let node = (Json { strict }.deserialize(&mut reader))
        .and_then(|node| reader.end().map(|()| node))
        .map_err(|e| {
            // Position only: serde_json's text can quote the input.
            // unsu text
            let what = if e.is_data() {
                "null or a repeated name"
            } else {
                "syntax error"
            };
            // `serde_json` counts the bytes up to the wrong one, 0 behind a line end.
            let line = text.split('\n').nth(e.line().saturating_sub(1));
            let column = line
                .unwrap_or_default()
                .char_indices()
                .take_while(|(i, _)| *i < e.column())
                .count()
                .max(1);
            let detail = format!("{what} at line {}, column {column}", e.line());
            refused(name, detail)
        })?;
    match node {
        Node::Map(m) => Ok(m),
        Node::Null => Ok(Map::new()),
        // unsu text
        _ => Err(refused(name, "not an object".to_owned())),
    }
}

/// Reads a JSON value. `strict` refuses `null` and a repeated name.
#[derive(Clone, Copy)]
struct Json {
    strict: bool,
}

impl<'de> DeserializeSeed<'de> for Json {
    type Value = Node;

    fn deserialize<D: Deserializer<'de>>(self, reader: D) -> Result<Self::Value, D::Error> {
        reader.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Json {
    type Value = Node;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
        if self.strict {
            return Err(E::custom("null"));
        }
        Ok(Node::Null)
    }

    fn visit_bool<E>(self, b: bool) -> Result<Self::Value, E> {
        Ok(Node::Bool(b))
    }

    fn visit_i64<E>(self, i: i64) -> Result<Self::Value, E> {
        Ok(Node::Int(i))
    }

    #[allow(clippy::cast_precision_loss)] // beyond `i64` it is a float, as in Consul
    fn visit_u64<E>(self, u: u64) -> Result<Self::Value, E> {
        Ok(i64::try_from(u).map_or(Node::Float(u as f64), Node::Int))
    }

    fn visit_f64<E>(self, f: f64) -> Result<Self::Value, E> {
        Ok(Node::Float(f))
    }

    fn visit_str<E>(self, s: &str) -> Result<Self::Value, E> {
        Ok(Node::str(s))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element_seed(self)? {
            items.push(item);
        }
        Ok(Node::List(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut object: A) -> Result<Self::Value, A::Error> {
        let mut map = Map::new();
        while let Some(name) = object.next_key::<String>()? {
            let earlier = map.remove(&name);
            if self.strict && earlier.is_some() {
                return Err(A::Error::custom("repeated name"));
            }
            map.insert(name, object.next_value_seed(self)?);
        }
        Ok(Node::Map(map))
    }
}
