//! JSON bodies as request structs, read as Go's decoder reads them (http-api.md §9.14, §9.19 to
//! §9.22; rulings M5-Q44, Q45, Q56).
//!
//! The keys and types are those serde gives of the generated structs; the tables hold only what
//! serde cannot know. An error text repeats what was sent: it is for the client and must not reach
//! a log (SEC-004).

use std::fmt;
use std::iter;
use std::vec::IntoIter;

use axum::http::StatusCode;
use axum::response::Response;
use indexmap::IndexMap;
use kiyome_gotypes::duration::parse_go_signed;
use kiyome_http::gojson::{
    ERR_DEPTH, ERR_EMPTY, Node, decode_limited, fold_eq, older, value_unmarshal,
};
use serde::Deserializer;
use serde::de::{
    DeserializeOwned, DeserializeSeed, IntoDeserializer as _, MapAccess, SeqAccess, Visitor,
};
use unsu_rpc::BODY_MAX_ELEMENTS;

use crate::conventions::text;

/// The deepest nesting of a body that becomes a struct. unsu's codec reads 256 levels, and an
/// answer has some more around an object than its request had.
const MAX_DEPTH: usize = 200;
/// The most structs in each other. Only a sidecar in a sidecar comes above seven, and each takes up
/// to 30 KiB of stack in a debug build, here and in the codec.
const MAX_STRUCTS: usize = 40;

/// Whose types a body is read into, which its error texts name.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Package {
    Structs,
    Api,
}

/// What a route's body has beside its struct.
pub(crate) struct Shape {
    /// In front of every error text: `Request decode failed: `.
    pub prefix: &'static str,
    /// The Go type of the whole body, as an error names it.
    pub go: &'static str,
    pub package: Package,
    /// Whether the body is an object without a name: paths then begin `.Alias.` (§9.19).
    pub is_alias: bool,
    /// Keys taken and thrown away, by the struct they stand in.
    pub ignored: &'static [(&'static str, &'static str)],
    /// Whether unknown keys of the root are ignored (session create).
    pub is_lenient: bool,
}

impl Shape {
    pub(crate) const fn new(go: &'static str) -> Self {
        Self {
            prefix: "Request decode failed: ",
            go,
            package: Package::Structs,
            is_alias: false,
            ignored: &[],
            is_lenient: false,
        }
    }

    fn refuse(&self, problem: &str) -> Response {
        text(StatusCode::BAD_REQUEST, format!("{}{problem}", self.prefix))
    }
}

/// The body as a value.
///
/// # Errors
/// 400 with the prefix; `EOF` for a blank one.
pub(crate) fn node(body: &[u8], shape: &Shape) -> Result<Node, Response> {
    // ruling: M5-Q51
    let most = usize::try_from(BODY_MAX_ELEMENTS).unwrap_or(usize::MAX);
    decode_limited(body, most).map_err(|problem| {
        // http-api.md §9.14.
        shape.refuse(if problem == ERR_EMPTY {
            "EOF"
        } else {
            &problem
        })
    })
}

/// A value of [`node`] as a `T`.
///
/// # Errors
/// 400 with the prefix and the first fault in the order of the body.
pub(crate) fn from_node<T: DeserializeOwned>(node: Node, shape: &Shape) -> Result<T, Response> {
    let at = At {
        shape,
        path: None,
        first: "",
        is_frozen: false,
        go: Some(shape.go),
        in_list: false,
        is_whole: false,
        depth: 0,
        structs: 0,
    };
    let node = Some(node);
    T::deserialize(De { node, at }).map_err(|Error(problem)| shape.refuse(&problem))
}

/// [`node`] and [`from_node`].
///
/// # Errors
/// Theirs.
pub(crate) fn decode<T: DeserializeOwned>(body: &[u8], shape: &Shape) -> Result<T, Response> {
    from_node(node(body, shape)?, shape)
}

/// Objects without a name of their own: `Alias` follows their key, and the first word of the path
/// stays that of the object around them, also further down (§9.19).
const NAMELESS: &[&str] = &[
    DEFINITION,
    "ConnectProxyConfig",
    "Upstream",
    "ExposePath",
    "ServiceConnect",
    "ServiceDefinition",
];
const DEFINITION: &str = "HealthCheckDefinition";
/// Unknown keys are ignored in them (§9.20).
const LENIENT: &[&str] = &[DEFINITION, "CheckType", "ServiceConnect"];
/// Fields that JSON does not know (§9.20): "msgpack only" in `unsu-structs/src/generated.rs`.
const MSGPACK_ONLY: &[(&str, &str)] = &[
    ("NodeService", "LocallyRegisteredAsSidecar"),
    ("ConnectProxyConfig", "MutualTLSMode"),
    ("Upstream", "IngressHosts"),
];
/// The integers that are durations (§9.4), in `HealthCheckDefinition` and `CheckType`.
const DURATIONS: &[&str] = &[
    "Interval",
    "Timeout",
    "DeregisterCriticalServiceAfter",
    "TTL",
];
/// A list whose items the schema does not know; serde would take anything.
const PORTS: &str = "structs.ServicePorts";

/// The Go types that serde does not know, by struct and field (§9.19, ruling M5-Q45). Those of
/// `types` are plain ones in package `api`.
#[rustfmt::skip]
const GO_TYPES: &[(&str, &str, &str)] = &[
    ("RegisterRequest", "ID", "types.NodeID"),
    ("RegisterRequest", "Checks", "structs.HealthChecks"),
    ("DeregisterRequest", "CheckID", "types.CheckID"),
    ("HealthCheck", "CheckID", "types.CheckID"),
    ("HealthCheck", "Definition", "struct { Interval interface {}; Timeout interface {}; DeregisterCriticalServiceAfter interface {}; TTL interface {}; *structs.Alias }"),
    (DEFINITION, "OutputMaxSize", "uint"),
    ("CheckType", "CheckID", "types.CheckID"),
    ("NodeService", "Kind", "structs.ServiceKind"),
    ("NodeService", "Ports", PORTS),
    ("NodeService", "Connect", r#"struct { SidecarServiceSnake *structs.ServiceDefinition "json:\"sidecar_service\""; *structs.Alias }"#),
    ("NodeService", "Proxy", r#"struct { DestinationServiceNameSnake string "json:\"destination_service_name\""; DestinationServiceIDSnake string "json:\"destination_service_id\""; LocalServiceAddressSnake string "json:\"local_service_address\""; LocalServicePortsSnake structs.ServicePorts "json:\"local_service_ports\""; LocalServicePortSnake int "json:\"local_service_port\""; LocalServiceSocketPathSnake string "json:\"local_service_socket_path\""; MeshGatewaySnake structs.MeshGatewayConfig "json:\"mesh_gateway\""; TransparentProxySnake structs.TransparentProxyConfig "json:\"transparent_proxy\""; AccessLogsSnake structs.AccessLogsConfig "json:\"access_logs\""; *structs.Alias }"#),
    ("ServiceConnect", "SidecarService", r#"struct { EnableTagOverrideSnake bool "json:\"enable_tag_override\""; TaggedAddressesSnake map[string]structs.ServiceAddress "json:\"tagged_addresses\""; *structs.Alias }"#),
    ("ServiceDefinition", "Kind", "structs.ServiceKind"),
    ("ServiceDefinition", "Checks", "structs.CheckTypes"),
    ("ConnectProxyConfig", "Mode", "structs.ProxyMode"),
    ("ConnectProxyConfig", "Config", "map[string]interface {}"),
    ("ConnectProxyConfig", "LocalServicePorts", PORTS),
    ("ConnectProxyConfig", "Upstreams", "structs.Upstreams"),
    ("Upstream", "Config", "map[string]interface {}"),
    ("EnvoyExtension", "Arguments", "map[string]interface {}"),
    ("MeshGatewayConfig", "Mode", "structs.MeshGatewayMode"),
    ("AccessLogsConfig", "Type", "structs.LogSinkType"),
    ("Session", "Behavior", "structs.SessionBehavior"),
    ("Session", "Checks", "[]types.CheckID"),
    ("ServiceQuery", "IgnoreCheckIDs", "[]types.CheckID"),
];
/// `Definition` in package `api` (§9.19).
const API_DEFINITION: &str = "struct { IntervalDuration interface {}; TimeoutDuration interface {}; DeregisterCriticalServiceAfterDuration interface {}; *api.Alias }";

impl Shape {
    fn go_type(&self, owner: &str, field: &str) -> Option<&'static str> {
        let row = GO_TYPES.iter().find(|row| (row.0, row.1) == (owner, field));
        let go = row.map(|row| row.2)?;
        match self.package {
            Package::Api if field == "Definition" => Some(API_DEFINITION),
            Package::Api if go.contains("types.") => None,
            _ => Some(go),
        }
    }

    /// The name Go has for a generated struct.
    fn go_name(&self, name: &'static str) -> &'static str {
        match (name, self.package) {
            ("CoordinateCoordinate", _) => "Coordinate",
            ("NodeService", Package::Api) => "AgentService",
            ("Weights", Package::Api) => "AgentWeights",
            _ => name,
        }
    }

    /// The field of `owner` that `key` names, and whether by its second spelling (§9.20).
    fn field(
        &self,
        owner: &str,
        fields: &'static [&'static str],
        key: &str,
    ) -> Option<(&'static str, bool)> {
        let find = |key: &str| fields.iter().copied().find(|field| same(key, field));
        let (field, is_second) = if let Some(field) = find(key) {
            (field, false)
        } else if owner != DEFINITION {
            // ruling: M5-Q56
            let plain = NAMELESS.contains(&owner).then(|| key.replace('_', ""))?;
            (find(&plain)?, true)
        } else if self.package == Package::Api {
            // http-api.md §9.21
            let long = |field: &&str| *field != "TTL" && same(key, &format!("{field}Duration"));
            (DURATIONS.iter().copied().find(long)?, true)
        } else {
            return None;
        };
        (!MSGPACK_ONLY.contains(&(owner, field))).then_some((field, is_second))
    }
}

/// Whether Go takes `key` for `field`, which is ASCII. `fold_eq` alone would let `ß` be `ss`, and
/// is slow for a body of many keys.
fn same(key: &str, field: &str) -> bool {
    key.chars().count() == field.len() && fold_eq(key, field)
}

/// A text for the client.
#[derive(Debug)]
struct Error(String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl serde::de::Error for Error {
    fn custom<T: fmt::Display>(problem: T) -> Self {
        Self(problem.to_string())
    }
}

/// The last word of a path, and those before it.
struct Word<'a> {
    before: Option<&'a Word<'a>>,
    word: &'static str,
}

/// Where in the body a value stands.
#[derive(Clone, Copy)]
struct At<'a> {
    shape: &'a Shape,
    /// `None` for the whole body and the items of its list.
    path: Option<&'a Word<'a>>,
    /// The first word of an error's path.
    first: &'static str,
    /// Whether `first` stays as it is further down.
    is_frozen: bool,
    /// The Go type, where serde does not know it.
    go: Option<&'static str>,
    /// Whether it is an item of a list.
    in_list: bool,
    /// Whether whole numbers in values without a type stay integers.
    is_whole: bool,
    /// Lists and objects around it.
    depth: usize,
    /// Those that are structs.
    structs: usize,
}

impl At<'_> {
    /// For what is in this list or object.
    fn inside(self) -> Result<Self, Error> {
        if self.depth == MAX_DEPTH || self.structs == MAX_STRUCTS {
            return Err(Error(ERR_DEPTH.to_owned()));
        }
        Ok(Self {
            go: None,
            in_list: false,
            depth: self.depth + 1,
            ..self
        })
    }

    fn item(self) -> Result<Self, Error> {
        Ok(Self {
            go: self.go.and_then(|go| go.strip_prefix("[]")),
            in_list: true,
            ..self.inside()?
        })
    }

    fn words(&self) -> String {
        let words = iter::successors(self.path, |word| word.before);
        let mut words: Vec<_> = words.map(|word| word.word).collect();
        words.reverse();
        words.join(".")
    }

    /// The error for a value of `kind`, which is no `go`; for a probe the type alone.
    fn wrong(&self, kind: Option<&str>, go: &str) -> Error {
        let mut go = self.go.unwrap_or(go).to_owned();
        if self.shape.package == Package::Api {
            go = go.replace("structs.", "api.");
        }
        Error(match kind {
            None => go,
            Some(kind) if self.path.is_none() => value_unmarshal(kind, &go),
            Some(kind) => older::unmarshal(kind, self.first, &self.words(), &go),
        })
    }

    /// The error for a number that does not fit, which Go repeats.
    fn wrong_number(&self, number: &str, go: &str) -> Error {
        self.wrong(Some(&format!("number {number}")), go)
    }

    fn float(&self, number: &str) -> Result<f64, Error> {
        let float = number.parse().ok().filter(|f: &f64| f.is_finite());
        float.ok_or_else(|| self.wrong_number(number, "float64"))
    }
}

/// A value and its place. `None` is a probe: whatever it is asked for, its error is the name of
/// that type.
struct De<'a> {
    node: Option<Node>,
    at: At<'a>,
}

fn kind(node: Option<&Node>) -> Option<&'static str> {
    node.map(Node::kind)
}

impl De<'_> {
    fn string(self) -> Result<String, Error> {
        match self.node {
            Some(Node::Null) => Ok(String::new()),
            Some(Node::String(text)) => Ok(text),
            other => Err(self.at.wrong(kind(other.as_ref()), "string")),
        }
    }

    /// An `int` or `uint64`: a whole number within 64 bits, without a point or exponent.
    fn integer<T: std::str::FromStr + Default>(self, go: &str) -> Result<T, Error> {
        match self.node {
            Some(Node::Null) => Ok(T::default()),
            Some(Node::Number(n)) => n.parse().map_err(|_| self.at.wrong_number(&n, go)),
            other => Err(self.at.wrong(kind(other.as_ref()), go)),
        }
    }

    /// http-api.md §9.4, §9.19: a duration is no type error.
    fn duration(self) -> Result<i64, Error> {
        let sent = match self.node {
            Some(Node::String(text)) => return parse_go_signed(&text).map_err(Error),
            #[expect(clippy::cast_possible_truncation, reason = "a fraction is cut")]
            Some(Node::Number(n)) => return self.at.float(&n).map(|n| n as i64),
            Some(Node::Bool(b)) => b.to_string(),
            // shortcut: what is in it is not shown; when somebody misses it.
            Some(Node::Array(_)) => "[]".to_owned(),
            Some(Node::Object(_)) => "{}".to_owned(),
            Some(Node::Null) | None => return Ok(0),
        };
        if self.at.shape.package == Package::Structs {
            return Ok(0);
        }
        let problem = format!("strconv.ParseFloat: parsing \"{sent}\": invalid syntax");
        Err(Error(problem))
    }
}

impl<'de> Deserializer<'de> for De<'_> {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let at = self.at;
        let Some(node) = self.node else {
            return Err(at.wrong(None, "interface {}"));
        };
        if at.go == Some(PORTS) && !matches!(node, Node::Null | Node::Array(_)) {
            return Err(at.wrong(Some(node.kind()), PORTS));
        }
        match node {
            Node::Null => visitor.visit_unit(),
            Node::Bool(b) => visitor.visit_bool(b),
            Node::String(text) => visitor.visit_string(text),
            Node::Number(n) => {
                if at.is_whole {
                    if let Ok(n) = n.parse() {
                        return visitor.visit_u64(n);
                    }
                    if let Ok(n) = n.parse() {
                        return visitor.visit_i64(n);
                    }
                }
                // http-api.md §9.22
                visitor.visit_f64(at.float(&n)?)
            }
            Node::Array(items) => {
                let items = items.into_iter().map(Some);
                visitor.visit_seq(Items {
                    items,
                    at: at.item()?,
                })
            }
            Node::Object(members) => {
                // The last of two equal keys counts; `Opaque` alone would keep both.
                let members: IndexMap<_, _> = members.into_iter().collect();
                visitor.visit_map(Pairs::new(members.into_iter().map(some), at.inside()?))
            }
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.node {
            Some(Node::Null) => visitor.visit_bool(false),
            Some(Node::Bool(b)) => visitor.visit_bool(b),
            other => Err(self.at.wrong(kind(other.as_ref()), "bool")),
        }
    }

    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let field = self.at.path.map(|word| word.word);
        visitor.visit_i64(if field.is_some_and(|field| DURATIONS.contains(&field)) {
            self.duration()?
        } else {
            self.integer("int")?
        })
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_u64(self.integer("uint64")?)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_f64(match self.node {
            Some(Node::Null) => 0.0,
            Some(Node::Number(n)) => self.at.float(&n)?,
            other => return Err(self.at.wrong(kind(other.as_ref()), "float64")),
        })
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_string(visitor)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_string(self.string()?)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.node {
            Some(Node::Null) => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let at = self.at.item()?;
        let items = match self.node {
            Some(Node::Null) => Vec::new(),
            Some(Node::Array(items)) => items,
            other => {
                let items = iter::once(None);
                let item = visitor.visit_seq(Items { items, at });
                let go = format!("[]{}", item.err().unwrap_or(Error(String::new())));
                return Err(self.at.wrong(kind(other.as_ref()), &go));
            }
        };
        let items = items.into_iter().map(Some);
        visitor.visit_seq(Items { items, at })
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let at = self.at.inside()?;
        let members = match self.node {
            Some(Node::Null) => Vec::new(),
            Some(Node::Object(members)) => members,
            other => {
                let value = visitor.visit_map(Pairs::new(iter::once((String::new(), None)), at));
                let value = value.err().unwrap_or(Error(String::new()));
                let go = format!("map[string]{value}");
                return Err(self.at.wrong(kind(other.as_ref()), &go));
            }
        };
        visitor.visit_map(Pairs::new(members.into_iter().map(some), at))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let shape = self.at.shape;
        let members = match self.node {
            Some(Node::Object(members)) => members,
            Some(Node::Null) if !self.at.in_list => Vec::new(),
            Some(Node::Null) => {
                // unsu text, ruling M5-Q46
                let list = Some(self.at.words()).filter(|words| !words.is_empty());
                let list = list.as_deref().unwrap_or("the body");
                return Err(Error(format!("null is no object in {list}")));
            }
            other => {
                let go = match name {
                    "CoordinateCoordinate" => "coordinate.Coordinate".to_owned(),
                    _ => format!("structs.{}", shape.go_name(name)),
                };
                return Err(self.at.wrong(kind(other.as_ref()), &go));
            }
        };
        let is_root = self.at.path.is_none();
        let alias = Word {
            before: self.at.path,
            word: "Alias",
        };
        let mut at = self.at.inside()?;
        at.structs += 1;
        if is_root && shape.is_alias {
            at.path = Some(&alias);
        } else if NAMELESS.contains(&name) {
            at.path = Some(&alias);
            at.is_frozen = true;
        } else if !at.is_frozen {
            at.first = shape.go_name(name);
        }
        let is_lenient = LENIENT.contains(&name) || is_root && shape.is_lenient;
        visitor.visit_map(Fields {
            members: known(shape, name, fields, is_lenient, members).into_iter(),
            value: None,
            owner: name,
            at,
        })
    }

    /// What a type that reads base64 asks for.
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.node {
            Some(Node::Null | Node::String(_)) => visitor.visit_string(self.string()?),
            other => Err(self.at.wrong(kind(other.as_ref()), "[]uint8")),
        }
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_bytes(visitor)
    }

    serde::forward_to_deserialize_any! {
        i8 i16 i32 i128 u8 u16 u32 u128 f32 char unit unit_struct newtype_struct tuple
        tuple_struct enum identifier ignored_any
    }
}

/// A member of an object that becomes a struct.
struct Member {
    /// The field it sets, or an unknown key.
    field: Result<&'static str, String>,
    is_second: bool,
    node: Node,
}

/// The members that count, in the order of the body, up to the first unknown key.
fn known(
    shape: &Shape,
    owner: &str,
    fields: &'static [&'static str],
    is_lenient: bool,
    members: Vec<(String, Node)>,
) -> Vec<Member> {
    let mut known: Vec<Member> = Vec::new();
    for (key, node) in members {
        let is_ignored = |(name, ignored): &(&str, &str)| *name == owner && same(&key, ignored);
        let Some((field, is_second)) = shape.field(owner, fields, &key) else {
            if is_lenient || shape.ignored.iter().any(is_ignored) {
                continue;
            }
            known.push(Member {
                field: Err(key),
                is_second: false,
                node,
            });
            break;
        };
        // http-api.md §9.14: as if absent.
        if node == Node::Null {
            continue;
        }
        let field = Ok(field);
        if let Some(i) = known.iter().position(|member| member.field == field) {
            if is_second && known.get(i).is_some_and(|member| !member.is_second) {
                continue;
            }
            known.remove(i);
        }
        known.push(Member {
            field,
            is_second,
            node,
        });
    }
    known
}

/// The members of a struct.
struct Fields<'a> {
    members: IntoIter<Member>,
    value: Option<(&'static str, Node)>,
    owner: &'static str,
    at: At<'a>,
}

impl<'de> MapAccess<'de> for Fields<'_> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        let Some(member) = self.members.next() else {
            return Ok(None);
        };
        let unknown = |key: String| {
            let key = kiyome_gotypes::quote(&key);
            Error(format!("json: unknown field {key}"))
        };
        let field = member.field.map_err(unknown)?;
        self.value = Some((field, member.node));
        seed.deserialize(field.into_deserializer()).map(Some)
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        let (word, node) = self.value.take().unwrap_or(("", Node::Null));
        let go = self.at.shape.go_type(self.owner, word);
        let word = Word {
            before: self.at.path,
            word,
        };
        seed.deserialize(De {
            node: Some(node),
            at: At {
                path: Some(&word),
                go,
                is_whole: go == Some(PORTS),
                ..self.at
            },
        })
    }
}

struct Items<'a, I> {
    items: I,
    at: At<'a>,
}

impl<'de, I: Iterator<Item = Option<Node>>> SeqAccess<'de> for Items<'_, I> {
    type Error = Error;

    fn next_element_seed<S: DeserializeSeed<'de>>(
        &mut self,
        seed: S,
    ) -> Result<Option<S::Value>, Error> {
        let at = self.at;
        let item = self
            .items
            .next()
            .map(|node| seed.deserialize(De { node, at }));
        item.transpose()
    }
}

/// The members of a map.
struct Pairs<'a, I> {
    members: I,
    value: Option<Node>,
    at: At<'a>,
}

impl<'a, I> Pairs<'a, I> {
    fn new(members: I, at: At<'a>) -> Self {
        Self {
            members,
            value: None,
            at,
        }
    }
}

fn some((key, node): (String, Node)) -> (String, Option<Node>) {
    (key, Some(node))
}

impl<'de, I: Iterator<Item = (String, Option<Node>)>> MapAccess<'de> for Pairs<'_, I> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        let Some((key, value)) = self.members.next() else {
            return Ok(None);
        };
        self.value = value;
        seed.deserialize(key.into_deserializer()).map(Some)
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        let node = self.value.take();
        seed.deserialize(De { node, at: self.at })
    }
}

/// The decoder for `fuzz/fuzz_targets/http_body.rs`.
#[cfg(any(fuzzing, test))]
pub mod fuzzing {
    use unsu_structs::{
        CoordinateUpdateRequest, DeregisterRequest, PreparedQuery, RegisterRequest, Session,
    };

    use super::{Package, Shape, decode};

    /// Reads `data` without its first byte as the struct which that byte picks.
    pub fn body(data: &[u8]) {
        let Some((which, body)) = data.split_first() else {
            return;
        };
        let strict = Shape::new("structs.RegisterRequest");
        let api = Shape {
            package: Package::Api,
            ..Shape::new("api.RegisterRequest")
        };
        let alias = Shape {
            is_alias: true,
            is_lenient: true,
            ignored: &[("DeregisterRequest", "Address")],
            ..Shape::new("struct { *structs.Alias }")
        };
        match which % 6 {
            0 => drop(decode::<RegisterRequest>(body, &strict)),
            1 => drop(decode::<Vec<RegisterRequest>>(body, &api)),
            2 => drop(decode::<DeregisterRequest>(body, &alias)),
            3 => drop(decode::<Session>(body, &alias)),
            4 => drop(decode::<PreparedQuery>(body, &strict)),
            _ => drop(decode::<CoordinateUpdateRequest>(body, &strict)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use kiyome_http::gojson::ERR_VALUES;
    use serde_json::Value;
    use unsu_structs::go::Opaque;
    use unsu_structs::{
        CoordinateUpdateRequest, DeregisterRequest, HealthCheckDefinition, NodeService,
        PreparedQuery, RegisterRequest, Session,
    };

    use super::*;
    use crate::budget::Charge;

    const R: Shape = Shape::new("structs.RegisterRequest");
    const API: Shape = Shape {
        package: Package::Api,
        ..R
    };
    const DEREGISTER: Shape = Shape {
        is_alias: true,
        ignored: &[("DeregisterRequest", "Address")],
        ..Shape::new("struct { Address string; *structs.Alias }")
    };
    const SESSION: Shape = Shape {
        is_alias: true,
        is_lenient: true,
        ..Shape::new("struct { LockDelay interface {}; *structs.Alias }")
    };

    fn body(res: Response) -> String {
        let read = axum::body::to_bytes(res.into_body(), usize::MAX);
        let runtime = tokio::runtime::Builder::new_current_thread().build();
        String::from_utf8(runtime.unwrap().block_on(read).unwrap().to_vec()).unwrap()
    }

    /// The struct, or the text behind the prefix.
    fn read<T: DeserializeOwned>(sent: &str, shape: &Shape) -> Result<T, String> {
        decode(sent.as_bytes(), shape).map_err(|res| {
            assert_eq!(res.status(), StatusCode::BAD_REQUEST);
            let text = body(res);
            text.strip_prefix(shape.prefix).expect("the prefix").into()
        })
    }

    fn r(sent: &str) -> Result<RegisterRequest, String> {
        read(sent, &R)
    }

    fn refused(sent: &str) -> String {
        r(sent).map(drop).expect_err(sent)
    }

    fn service(sent: &str) -> Result<NodeService, String> {
        r(&format!(r#"{{"Service":{sent}}}"#)).map(|r| *r.service.unwrap())
    }

    fn definition(sent: &str, shape: &Shape) -> Result<HealthCheckDefinition, String> {
        let sent = format!(r#"{{"Check":{{"Definition":{sent}}}}}"#);
        read::<RegisterRequest>(&sent, shape).map(|r| r.check.unwrap().definition)
    }

    fn unknown(key: &str) -> String {
        format!("json: unknown field \"{key}\"")
    }

    /// A line of `w2-1.txt` as its body.
    fn sent(what: &str) -> String {
        let Some((path, value)) = what.split_once(" = ") else {
            return what.into();
        };
        path.rsplit('.').fold(value.into(), |value, key| match key {
            "[]" => format!("[{value}]"),
            key => format!("{{\"{key}\":{value}}}"),
        })
    }

    // req: API-003
    #[test]
    fn type_errors_have_the_recorded_text() {
        // http-api.md §9.19
        let log = include_str!("../../../fixtures/api/server-agent/logs/w2-1.txt");
        let mut route = "";
        let mut seen = BTreeMap::new();
        for line in log.lines() {
            if let Some(next) = line.strip_prefix("== ") {
                route = next.split(',').next().unwrap();
                continue;
            }
            let Some((what, answer)) = line.trim_start().split_once(": 400 '") else {
                continue;
            };
            let recorded = answer[..answer.rfind('\'').unwrap()].replace(r"\\", r"\");
            let Some(recorded) = recorded.strip_prefix(R.prefix) else {
                continue; // transactions (Task 15b) and autopilot
            };
            let sent = sent(what);
            let got = match route {
                _ if what == r#"{"LockDelay":"x"}"# => continue, // Task 14
                "PUT /v1/catalog/register" => r(&sent).map(drop),
                "PUT /v1/catalog/deregister" => {
                    read::<DeregisterRequest>(&sent, &DEREGISTER).map(drop)
                }
                "PUT /v1/session/create" => read::<Session>(&sent, &SESSION).map(drop),
                "PUT /v1/coordinate/update" => {
                    let shape = Shape::new("structs.CoordinateUpdateRequest");
                    read::<CoordinateUpdateRequest>(&sent, &shape).map(drop)
                }
                "POST /v1/query" => {
                    read::<PreparedQuery>(&sent, &Shape::new("structs.PreparedQuery")).map(drop)
                }
                route => panic!("{route}"),
            };
            assert_eq!(got.expect_err(&sent), recorded, "{route} {sent}");
            *seen.entry(route).or_insert(0) += 1;
        }
        assert_eq!(seen.len(), 5);
        assert_eq!(seen["PUT /v1/session/create"], 11);
        assert_eq!(seen["PUT /v1/coordinate/update"], 8);

        // http-api.md §9.14, log `f9`
        for port in ["80.0", "80.5", "8e1", "99999999999999999999"] {
            assert_eq!(
                service(&format!(r#"{{"Port":{port}}}"#)).unwrap_err(),
                format!(
                    "json: cannot unmarshal number {port} into Go struct field \
                     NodeService.Service.Port of type int"
                )
            );
        }
        let whole = "json: cannot unmarshal array into Go value of type structs.RegisterRequest";
        assert_eq!(refused("[]"), whole);
        assert_eq!(
            refused(r#"{"NodeMeta":[]}"#),
            "json: cannot unmarshal array into Go struct field RegisterRequest.NodeMeta of type \
             map[string]string"
        );
    }

    // req: API-003
    #[test]
    fn a_transaction_has_names_of_its_own() {
        // http-api.md §9.19: the path is a register's, the names are those of the log.
        for (sent, kind, field) in [
            (
                r#"{"Service":5}"#,
                "number",
                "RegisterRequest.Service of type api.AgentService",
            ),
            (
                r#"{"Service":{"Port":"1"}}"#,
                "string",
                "AgentService.Service.Port of type int",
            ),
            (
                r#"{"Service":{"Weights":{"Passing":"1"}}}"#,
                "string",
                "AgentWeights.Service.Weights.Passing of type int",
            ),
            (
                r#"{"Check":{"CheckID":5}}"#,
                "number",
                "HealthCheck.Check.CheckID of type string",
            ),
            (
                r#"{"Check":5}"#,
                "number",
                "RegisterRequest.Check of type api.HealthCheck",
            ),
            (
                r#"{"Check":{"Definition":5}}"#,
                "number",
                "HealthCheck.Check.Definition of type struct { IntervalDuration interface {}; \
                 TimeoutDuration interface {}; DeregisterCriticalServiceAfterDuration interface \
                 {}; *api.Alias }",
            ),
            (
                r#"{"Check":{"Definition":{"HTTP":5}}}"#,
                "number",
                "HealthCheck.Check.Definition.Alias.HTTP of type string",
            ),
        ] {
            let text = format!("json: cannot unmarshal {kind} into Go struct field {field}");
            assert_eq!(read::<RegisterRequest>(sent, &API).unwrap_err(), text);
        }
        // An item of a body that is a list.
        let list = Shape::new("structs.Weights");
        let got = read::<Vec<unsu_structs::Weights>>("[5]", &list).unwrap_err();
        let text = "json: cannot unmarshal number into Go value of type structs.Weights";
        assert_eq!(got, text);
        let got = read::<Vec<unsu_structs::Weights>>("[null]", &list).unwrap_err();
        assert_eq!(got, "null is no object in the body");
    }

    /// The structs of `generated.rs`: the key, the Go type and what else the comment says.
    fn schema() -> BTreeMap<&'static str, Vec<(&'static str, &'static str, &'static str)>> {
        let mut structs = BTreeMap::new();
        let mut name = "";
        for line in include_str!("../../unsu-structs/src/generated.rs").lines() {
            if let Some(line) = line.strip_prefix("pub struct ") {
                name = line.split([' ', '(']).next().unwrap();
                structs.insert(name, Vec::new());
            } else if let Some(line) = line.strip_prefix("    /// Wire key `") {
                let (key, line) = line.split_once("`, Go type `").unwrap();
                let (go, more) = line.split_once('`').unwrap();
                structs.get_mut(name).unwrap().push((key, go, more));
            }
        }
        structs
    }

    // req: API-003
    #[test]
    fn every_go_name_has_a_row() {
        let schema = schema();
        // `Node` comes only in a transaction, where its names are plain ones (§9.19).
        let mut left = vec![
            "RegisterRequest",
            "DeregisterRequest",
            "CoordinateUpdateRequest",
            "Session",
            "PreparedQuery",
        ];
        let mut reached = BTreeSet::new();
        let (mut rows, mut hidden) = (BTreeSet::new(), BTreeSet::new());
        while let Some(name) = left.pop() {
            if !reached.insert(name) {
                continue;
            }
            for &(key, go, more) in &schema[name] {
                if more.contains("msgpack only") {
                    hidden.insert((name, key));
                    continue;
                }
                let base = go
                    .replace("[]", "")
                    .replace("map[string]", "")
                    .replace('*', "");
                let base = match base.as_str() {
                    "coordinate.Coordinate" => "CoordinateCoordinate",
                    base => base,
                };
                let get = |name| schema.get_key_value(name).map(|(name, _)| *name);
                // `HealthChecks` is a list of `HealthCheck`.
                left.extend(get(base).or_else(|| get(base.trim_end_matches('s'))));
                let basic = [
                    "string",
                    "bool",
                    "int",
                    "uint64",
                    "float64",
                    "time.Duration",
                ];
                if let Some(row) = GO_TYPES.iter().find(|row| (row.0, row.1) == (name, key)) {
                    rows.insert((name, key));
                    let is_known = row.2.starts_with("struct {") || row.2 == PORTS;
                    let go = go.replace("{}", " {}");
                    assert!(
                        is_known || row.2 == go || row.2 == format!("structs.{go}"),
                        "{row:?}"
                    );
                } else if !basic.contains(&base) && get(base).is_none() {
                    assert_eq!((name, key), ("NodeService", "AI"), "{go}");
                }
                if ["int", "time.Duration"].contains(&go) && key != "LockDelay" {
                    assert_eq!(
                        go == "time.Duration",
                        DURATIONS.contains(&key),
                        "{name}.{key}"
                    );
                }
            }
        }
        assert_eq!(rows, GO_TYPES.iter().map(|row| (row.0, row.1)).collect());
        assert_eq!(hidden, MSGPACK_ONLY.iter().copied().collect());
        for name in NAMELESS.iter().chain(LENIENT) {
            assert!(reached.contains(name), "{name}");
        }
    }

    // req: API-003
    #[test]
    fn unknown_keys_are_refused() {
        // http-api.md §9.14, log `f9`
        assert_eq!(refused(r#"{"Nope":1}"#), unknown("Nope"));
        assert_eq!(refused(r#"{"Nope":null}"#), unknown("Nope"));
        assert_eq!(refused(r#"{"Node\u0061":""}"#), unknown("Nodea"));
        // Log `w7`: the first fault in the text.
        assert_eq!(refused(r#"{"Nope":1,"Node":5}"#), unknown("Nope"));
        let node = "json: cannot unmarshal number into Go struct field RegisterRequest.Node of type string";
        assert_eq!(refused(r#"{"Node":5,"Nope":1}"#), node);
        assert_eq!(refused(r#"{"Node":5,"Nope":1,"Node":"a"}"#), node);

        // http-api.md §9.20
        for (sent, key) in [
            (
                r#"{"LocallyRegisteredAsSidecar":true}"#,
                "LocallyRegisteredAsSidecar",
            ),
            (r#"{"Proxy":{"MutualTLSMode":"x"}}"#, "MutualTLSMode"),
            (
                r#"{"Proxy":{"Upstreams":[{"IngressHosts":[]}]}}"#,
                "IngressHosts",
            ),
            (r#"{"tagged_addresses":{}}"#, "tagged_addresses"),
            (r#"{"Weights":{"Nope":1}}"#, "Nope"),
            (r#"{"Locality":{"Nope":1}}"#, "Nope"),
            (r#"{"TaggedAddresses":{"lan":{"Nope":1}}}"#, "Nope"),
            (r#"{"Connect":{"SidecarService":{"Nope":1}}}"#, "Nope"),
            (r#"{"Proxy":{"Nope":1}}"#, "Nope"),
            (r#"{"Proxy":{"MeshGateway":{"Nope":1}}}"#, "Nope"),
            (r#"{"Proxy":{"Expose":{"Nope":1}}}"#, "Nope"),
            (r#"{"Proxy":{"Expose":{"Paths":[{"Nope":1}]}}}"#, "Nope"),
            (r#"{"Proxy":{"Upstreams":[{"Nope":1}]}}"#, "Nope"),
            (r#"{"Proxy":{"TransparentProxy":{"Nope":1}}}"#, "Nope"),
            (
                r#"{"Proxy":{"TransparentProxy":{"outbound_listener_port":1}}}"#,
                "outbound_listener_port",
            ),
            (r#"{"Proxy":{"AccessLogs":{"Nope":1}}}"#, "Nope"),
        ] {
            assert_eq!(service(sent).unwrap_err(), unknown(key), "{sent}");
        }
        for key in ["Nope", "IntervalDuration", "tls_skip_verify"] {
            let got = definition(&format!(r#"{{"{key}":5,"HTTP":"x"}}"#), &R).unwrap();
            let http = HealthCheckDefinition {
                http: "x".into(),
                ..HealthCheckDefinition::default()
            };
            assert_eq!(got, http, "{key}");
        }
        assert_eq!(
            service(r#"{"Connect":{"Nope":1}}"#).unwrap(),
            NodeService::default()
        );
        let config = service(r#"{"Proxy":{"Config":{"a_b":"x","Nope":{"Nope":true}}}}"#).unwrap();
        let config = config.proxy.config.unwrap();
        assert_eq!(config.keys().collect::<Vec<_>>(), ["a_b", "Nope"]);

        // What a route takes and ignores.
        let sent = r#"{"Address":5,"Node":"n"}"#;
        assert_eq!(
            read::<DeregisterRequest>(sent, &DEREGISTER).unwrap().node,
            "n"
        );
        let got = read::<DeregisterRequest>(r#"{"Nope":5}"#, &DEREGISTER);
        assert_eq!(got.unwrap_err(), unknown("Nope"));
        let sent = r#"{"Nope":5,"Datacenter":"x","Name":"s"}"#;
        assert_eq!(read::<Session>(sent, &SESSION).unwrap().name, "s");
        let sent = r#"{"ServiceChecks":[{"Nope":5}]}"#;
        assert_eq!(
            read::<Session>(sent, &SESSION).unwrap_err(),
            unknown("Nope")
        );
    }

    // req: API-003
    #[test]
    fn second_spellings() {
        // http-api.md §9.20
        for (snake, plain) in [
            (
                r#""destination_service_name":"x""#,
                r#""DestinationServiceName":"x""#,
            ),
            (r#""local_service_port":5"#, r#""LocalServicePort":5"#),
            (
                r#""mesh_gateway":{"mode":"local"}"#,
                r#""MeshGateway":{"Mode":"local"}"#,
            ),
            (
                r#""transparent_proxy":{"OutboundListenerPort":5}"#,
                r#""TransparentProxy":{"OutboundListenerPort":5}"#,
            ),
            (
                r#""Upstreams":[{"destination_name":"u","local_bind_port":1}]"#,
                r#""Upstreams":[{"DestinationName":"u","LocalBindPort":1}]"#,
            ),
            (
                r#""Expose":{"Paths":[{"listener_port":5}]}"#,
                r#""Expose":{"Paths":[{"ListenerPort":5}]}"#,
            ),
        ] {
            let proxy = |sent: &str| service(&format!(r#"{{"Proxy":{{{sent}}}}}"#)).unwrap();
            assert_eq!(proxy(snake), proxy(plain));
            assert_ne!(proxy(snake), NodeService::default());
        }
        let sidecar = service(r#"{"Connect":{"sidecar_service":{"tagged_addresses":{"a":{}}}}}"#);
        let sidecar = sidecar.unwrap().connect.sidecar_service.unwrap();
        assert_eq!(sidecar.tagged_addresses.unwrap().len(), 1);
        let plain = r#""DestinationServiceName":"a""#;
        let snake = r#""destination_service_name":"b""#;
        for (sent, name) in [
            (format!("{plain},{snake}"), "a"),
            (format!("{snake},{plain}"), "a"),
            (format!("{snake},{snake}"), "b"),
            (format!(r#""DestinationServiceName":null,{snake}"#), "b"),
        ] {
            let got = service(&format!(r#"{{"Proxy":{{{sent}}}}}"#)).unwrap();
            assert_eq!(got.proxy.destination_service_name, name, "{sent}");
        }
    }

    // req: API-003
    #[test]
    fn keys_and_duplicates() {
        // http-api.md §9.14, log `f9`
        for key in ["Node", "node", "NODE", "nOdE"] {
            assert_eq!(
                r(&format!(r#"{{"{key}":"a"}}"#)).unwrap().node,
                "a",
                "{key}"
            );
        }
        assert_eq!(r(r#"{"Node":"a","NODE":"b"}"#).unwrap().node, "b");
        assert_eq!(r(r#"{"NODE":"b","Node":"a"}"#).unwrap().node, "a");
        // gojson's `fold_eq`: the long s.
        assert_eq!(r("{\"Addre\u{17f}s\":\"a\"}").unwrap().address, "a");
        assert_eq!(refused("{\"Addre\u{df}\":\"a\"}"), unknown("Addre\u{df}"));
        let got = r(r#"{"Service":{"ID":"a","Port":1},"service":{"Service":"b"}}"#).unwrap();
        let last = NodeService {
            service: "b".into(),
            ..NodeService::default()
        };
        assert_eq!(*got.service.unwrap(), last);
        let got = r(r#"{"NodeMeta":{"a":"1","A":"2","a":"3"}}"#).unwrap();
        let meta: Vec<_> = got.node_meta.unwrap().into_iter().collect();
        assert_eq!(meta, [("a".into(), "3".into()), ("A".into(), "2".into())]);
        let got = service(r#"{"Proxy":{"Config":{"m":{"a":"1","b":"2","a":"3"}}}}"#).unwrap();
        let pair = |k, v| (Opaque::str(k), Opaque::str(v));
        let map = Opaque::Map(vec![pair("a", "3"), pair("b", "2")]);
        assert_eq!(got.proxy.config.unwrap()["m"], map);
    }

    // req: API-003
    #[test]
    fn null_is_absent() {
        // http-api.md §9.14
        for (key, _, _) in &schema()["RegisterRequest"] {
            let got = r(&format!(r#"{{"{key}":null}}"#)).unwrap();
            assert_eq!(got, RegisterRequest::default(), "{key}");
        }
        assert_eq!(r("null").unwrap(), RegisterRequest::default());
        // ruling: M5-Q46
        let check = r#"{"Check":{"Definition":null,"Name":"c"}}"#;
        let check = r(check).unwrap().check.unwrap();
        assert_eq!(
            (check.name.as_str(), check.definition),
            ("c", HealthCheckDefinition::default())
        );
        let got = r(r#"{"NodeMeta":{"a":null}}"#).unwrap();
        assert_eq!(got.node_meta.unwrap()["a"], "");
        assert_eq!(
            service(r#"{"Tags":[null,"b"]}"#).unwrap().tags.unwrap(),
            ["", "b"]
        );
        let got = service(r#"{"TaggedAddresses":{"lan":null}}"#).unwrap();
        assert_eq!(
            got.tagged_addresses.unwrap()["lan"],
            unsu_structs::ServiceAddress::default()
        );
        let got = definition(r#"{"Header":{"a":null}}"#, &R).unwrap();
        assert_eq!(got.header.unwrap()["a"], Vec::<String>::new());
        let shape = Shape::new("structs.CoordinateUpdateRequest");
        let got = read::<CoordinateUpdateRequest>(r#"{"Coord":{"Vec":[null,1]}}"#, &shape);
        assert_eq!(got.unwrap().coord.unwrap().vec.unwrap(), [0.0, 1.0]);
        // `[]` and `{}` are not (§9.14, "What a registration stores").
        let got = r(r#"{"NodeMeta":{},"Checks":[]}"#).unwrap();
        assert!(got.node_meta.unwrap().is_empty() && got.checks.unwrap().is_empty());
    }

    // req: API-003, ARC-6
    #[test]
    fn null_objects_in_a_list_are_refused() {
        // ruling: M5-Q46
        assert_eq!(
            refused(r#"{"Checks":[null]}"#),
            "null is no object in Checks"
        );
        let got = service(r#"{"Proxy":{"Expose":{"Paths":[{},null]}}}"#).unwrap_err();
        assert_eq!(got, "null is no object in Service.Proxy.Alias.Expose.Paths");
    }

    // req: API-003
    #[test]
    fn durations_of_a_definition() {
        // http-api.md §9.4, §9.19
        let all = |sent: &str, shape: &Shape| {
            let keys = DURATIONS.iter().map(|key| format!(r#""{key}":{sent}"#));
            definition(
                &format!("{{{}}}", keys.collect::<Vec<_>>().join(",")),
                shape,
            )
            .map(|d| {
                let same = [d.timeout, d.deregister_critical_service_after, d.ttl];
                assert_eq!(same, [d.interval; 3]);
                d.interval
            })
        };
        for (sent, nanos) in [
            (r#""10s""#, 10_000_000_000),
            ("10000000000", 10_000_000_000),
            (r#""-1s""#, -1_000_000_000),
            ("1.5", 1),
            ("null", 0),
        ] {
            assert_eq!(all(sent, &R).unwrap(), nanos, "{sent}");
            assert_eq!(all(sent, &API).unwrap(), nanos, "{sent}");
        }
        for sent in ["true", "[]", "{}"] {
            assert_eq!(all(sent, &R).unwrap(), 0, "{sent}");
            let text = format!("strconv.ParseFloat: parsing \"{sent}\": invalid syntax");
            assert_eq!(all(sent, &API).unwrap_err(), text);
        }
        for sent in [r#""""#, r#""abc""#] {
            let text = format!("time: invalid duration {sent}");
            assert_eq!(all(sent, &R).unwrap_err(), text);
            assert_eq!(all(sent, &API).unwrap_err(), text);
        }
        // http-api.md §9.21
        for (sent, nanos) in [
            (r#"{"IntervalDuration":5}"#, 5),
            (r#"{"IntervalDuration":5,"Interval":6}"#, 6),
            (r#"{"Interval":6,"IntervalDuration":5}"#, 6),
            (r#"{"TTLDuration":5}"#, 0),
        ] {
            assert_eq!(
                definition(sent, &API).unwrap(),
                HealthCheckDefinition {
                    interval: nanos,
                    ..HealthCheckDefinition::default()
                }
            );
        }
        // In a sidecar's check the other whole numbers are none.
        let check = |sent: &str| {
            service(&format!(
                r#"{{"Connect":{{"SidecarService":{{"Check":{{{sent}}}}}}}}}"#
            ))
        };
        let got = check(r#""TTL":"1s","SuccessBeforePassing":2"#).unwrap();
        let got = got.connect.sidecar_service.unwrap().check;
        assert_eq!((got.ttl, got.success_before_passing), (1_000_000_000, 2));
        assert!(
            check(r#""SuccessBeforePassing":"1s""#)
                .unwrap_err()
                .ends_with(" of type int")
        );
    }

    // req: API-003
    #[test]
    fn numbers() {
        // http-api.md §9.14
        for port in [-1, 70_000] {
            assert_eq!(
                service(&format!(r#"{{"Port":{port}}}"#)).unwrap().port,
                port
            );
        }
        let got = definition(r#"{"OutputMaxSize":18446744073709551615}"#, &R).unwrap();
        assert_eq!(got.output_max_size, u64::MAX);
        // http-api.md §9.22
        let config = r#"{"a":5,"b":9007199254740993,"c":-0,"d":null,"e":true,"f":"5","g":[],"h":{},
            "i":[1,{"j":2.5}]}"#;
        let got = service(&format!(r#"{{"Proxy":{{"Config":{config}}}}}"#)).unwrap();
        let got: Vec<_> = got.proxy.config.unwrap().into_values().collect();
        let nested = Opaque::Map(vec![(Opaque::str("j"), Opaque::F64(2.5))]);
        assert_eq!(
            got,
            [
                Opaque::F64(5.0),
                Opaque::F64(9_007_199_254_740_992.0),
                Opaque::F64(-0.0),
                Opaque::Nil,
                Opaque::Bool(true),
                Opaque::str("5"),
                Opaque::Array(vec![]),
                Opaque::Map(vec![]),
                Opaque::Array(vec![Opaque::F64(1.0), nested]),
            ]
        );
        assert_eq!(
            service(r#"{"Proxy":{"Config":{"a":1e400}}}"#).unwrap_err(),
            "json: cannot unmarshal number 1e400 into Go struct field \
             NodeService.Service.Proxy.Alias.Config of type float64"
        );
        // A port is an `int` in Go (`ServicePorts` in the schema), so it must not become a float.
        let got = service(r#"{"Ports":[{"Port":8080,"x":-1,"y":1.5}],"AI":{"a":1}}"#).unwrap();
        let pair = |k, v| (Opaque::str(k), v);
        let port = vec![
            pair("Port", Opaque::Uint(8080)),
            pair("x", Opaque::Int(-1)),
            pair("y", Opaque::F64(1.5)),
        ];
        assert_eq!(got.ports, Opaque::Array(vec![Opaque::Map(port)]));
        assert_eq!(got.ai, Opaque::Map(vec![pair("a", Opaque::F64(1.0))]));
        assert_eq!(
            service(r#"{"Ports":null}"#).unwrap(),
            NodeService::default()
        );
    }

    // req: API-003
    #[test]
    fn bodies_that_are_no_json() {
        // http-api.md §9.14
        for (sent, text) in [
            ("", "EOF"),
            (" \n", "EOF"),
            ("{", "unexpected EOF"),
            (
                r#"{"Node":"a",}"#,
                "invalid character '}' looking for beginning of object key string",
            ),
            (
                "\u{feff}{}",
                "invalid character 'ï' looking for beginning of value",
            ),
        ] {
            assert_eq!(refused(sent), text, "{sent}");
        }
        for sent in [r#"{"Node":"a"} x"#, r#"{"Node":"a"}{}"#] {
            assert_eq!(r(sent).unwrap().node, "a");
        }
    }

    // req: SEC-009, ARC-6
    #[test]
    fn a_body_of_too_many_values_is_refused() {
        // ruling: M5-Q51
        let tags = vec!["\"\""; 65_536].join(",");
        assert_eq!(
            refused(&format!(r#"{{"Service":{{"Tags":[{tags}]}}}}"#)),
            ERR_VALUES
        );
        assert_eq!(refused(&"[".repeat(1_001)), ERR_DEPTH);
        // Below `gojson`'s limit, but servers would not read it from each other.
        let config = |depth: usize| {
            let (open, close) = ("[".repeat(depth), "]".repeat(depth));
            service(&format!(
                r#"{{"Proxy":{{"Config":{{"a":{open}{close}}}}}}}"#
            ))
        };
        config(196).unwrap();
        assert_eq!(config(197).unwrap_err(), ERR_DEPTH);
        // The largest frames on the stack.
        let sidecars = |n: usize| {
            let open = r#"{"Connect":{"SidecarService":"#.repeat(n);
            service(&format!("{open}{{}}{}", "}}".repeat(n)))
        };
        sidecars(18).unwrap();
        assert_eq!(sidecars(400).unwrap_err(), ERR_DEPTH);
    }

    // req: API-003
    #[test]
    fn what_is_shown_can_be_sent() {
        let sent = r#"{
            "ID": "i", "Node": "n", "Address": "a", "Datacenter": "d", "TaggedAddresses": {"lan": "a"},
            "NodeMeta": {"k": "v"}, "SkipNodeUpdate": true, "PeerName": "p", "Token": "t",
            "CreateIndex": 1, "ModifyIndex": 2, "Locality": {"Region": "r", "Zone": "z"},
            "Service": {
                "Kind": "k", "ID": "i", "Service": "s", "Tags": ["t"], "Address": "a",
                "TaggedAddresses": {"lan": {"Address": "a", "Port": 1}}, "Meta": {"k": "v"},
                "Port": 1, "Ports": [{"Name": "n", "Port": 2, "Default": true}],
                "SocketPath": "s", "Weights": {"Passing": 1, "Warning": 2},
                "EnableTagOverride": true, "PeerName": "p", "CreateIndex": 3, "ModifyIndex": 4,
                "Locality": {"Region": "r"}, "AI": {"a": 1.5},
                "Proxy": {
                    "DestinationServiceName": "n", "DestinationServiceID": "i",
                    "LocalServiceAddress": "a", "LocalServicePort": 1, "LocalServiceSocketPath": "s",
                    "LocalServicePorts": [{"Name": "n", "Port": 2, "Default": true}],
                    "Mode": "m", "Config": {"a": [1.5, null, {"b": "c"}]},
                    "Upstreams": [{
                        "DestinationType": "t", "DestinationNamespace": "n",
                        "DestinationPartition": "p", "DestinationPeer": "p", "DestinationName": "n",
                        "Datacenter": "d", "LocalBindAddress": "a", "LocalBindPort": 1,
                        "LocalBindSocketPath": "s", "LocalBindSocketMode": "m", "Config": {"a": 1.5},
                        "MeshGateway": {"Mode": "m"}, "CentrallyConfigured": true
                    }],
                    "MeshGateway": {"Mode": "m"},
                    "Expose": {"Checks": true, "Paths": [{
                        "ListenerPort": 1, "Path": "p", "LocalPathPort": 2, "Protocol": "p",
                        "ParsedFromCheck": true
                    }]},
                    "TransparentProxy": {"OutboundListenerPort": 1, "DialedDirectly": true},
                    "AccessLogs": {
                        "Enabled": true, "DisableListenerLogs": true, "Type": "t", "Path": "p",
                        "JSONFormat": "j", "TextFormat": "t"
                    },
                    "EnvoyExtensions": [{
                        "Name": "n", "Required": true, "Arguments": {"a": "b"},
                        "ConsulVersion": "c", "EnvoyVersion": "e"
                    }]
                },
                "Connect": {
                    "Native": true, "PeerMeta": {"SNI": ["s"], "SpiffeID": ["i"], "Protocol": "p"},
                    "SidecarService": {}
                }
            },
            "Check": {
                "Node": "n", "CheckID": "c", "Name": "n", "Status": "s", "Notes": "n",
                "Output": "o", "ServiceID": "i", "ServiceName": "n", "ServiceTags": ["t"],
                "Type": "t", "Interval": "i", "Timeout": "t", "ExposedPort": 1, "PeerName": "p",
                "CreateIndex": 5, "ModifyIndex": 6,
                "Definition": {
                    "Interval": "10s", "Timeout": "500ms", "DeregisterCriticalServiceAfter": "1m30s",
                    "TTL": 5, "HTTP": "h", "TLSServerName": "t", "TLSSkipVerify": true,
                    "Header": {"a": ["b"]}, "Method": "m", "Body": "b", "DisableRedirects": true,
                    "TCP": "t", "TCPUseTLS": true, "UDP": "u", "H2PING": "h", "OSService": "o",
                    "H2PingUseTLS": true, "ScriptArgs": ["s"], "DockerContainerID": "d",
                    "Shell": "s", "GRPC": "g", "GRPCUseTLS": true, "AliasNode": "a",
                    "AliasService": "a", "SessionName": "s", "OutputMaxSize": 7
                }
            },
            "Checks": [{"Name": "c"}]
        }"#;
        let sent: Value = serde_json::from_str(sent).unwrap();
        // Nothing is forgotten above.
        let schema = schema();
        for (name, at) in [
            ("RegisterRequest", ""),
            ("NodeService", "/Service"),
            ("ConnectProxyConfig", "/Service/Proxy"),
            ("Upstream", "/Service/Proxy/Upstreams/0"),
            ("HealthCheck", "/Check"),
            (DEFINITION, "/Check/Definition"),
        ] {
            let keys: BTreeSet<_> = sent
                .pointer(at)
                .unwrap()
                .as_object()
                .unwrap()
                .keys()
                .collect();
            let fields = schema[name]
                .iter()
                .filter(|field| !field.2.contains("msgpack only"));
            let fields: Vec<_> = fields.map(|field| field.0.to_owned()).collect();
            assert_eq!(keys, fields.iter().collect(), "{name}");
        }
        let decoded = r(&sent.to_string()).unwrap();
        let charge = Charge::new(0).unwrap_or_else(|_| panic!());
        let shown = body(crate::conventions::json(decoded.clone(), charge));
        assert_eq!(r(&shown).unwrap(), decoded);
        let shown: Value = serde_json::from_str(&shown).unwrap();
        for part in ["/Service/Proxy", "/Check/Definition", "/Service/Ports"] {
            assert_eq!(shown.pointer(part), sent.pointer(part));
        }
    }

    // req: SEC-009, ARC-6
    #[test]
    fn the_seeds_of_the_fuzzer_do_not_panic() {
        let seeds = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fuzz/seeds/http_body");
        let mut count = 0;
        for seed in std::fs::read_dir(seeds).unwrap() {
            let mut seed = std::fs::read(seed.unwrap().path()).unwrap();
            // Each as every struct, whole and cut short.
            for which in 0..6 {
                seed[0] = which;
                for end in 0..=seed.len() {
                    fuzzing::body(&seed[..end]);
                }
            }
            count += 1;
        }
        assert!(count >= 6);
    }
}
