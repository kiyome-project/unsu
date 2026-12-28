//! JSON bodies as request structs, read as Go's decoder reads them (http-api.md §9.14, §9.19 to
//! §9.22; rulings M5-Q44, Q45, Q56).
//!
//! The keys and types are those serde gives of the generated structs; the tables hold only what
//! serde cannot know. An error text repeats what was sent: it is for the client and must not reach
//! a log (SEC-004).
//!
//! Where unsu differs from Consul on purpose:
//!
//! - `null` for an object in a list is refused, except in `Ports` and `LocalServicePorts`; `null`
//!   for `Proxy` and `Definition` is as if absent (M5-Q46).
//! - A body has at most 65 536 values, and the structs it becomes have at most as many fields
//!   (M5-Q51).
//! - At most 40 structs and 200 levels in each other (M5-Q61).
//! - In `Proxy`, its `Upstreams` and `Expose.Paths`, a key may have any `_` (M5-Q56).
//! - A key of a struct that comes twice, each time with an object or a list, is refused; Consul
//!   merges the two (M5-Q62, §9.14). So it is with its two spellings, where Consul takes one
//!   (§9.20). Only the arguments of a check may come twice. `Agent` and `Defaults` in `AI` are
//!   refused with any two values, as their types are not recorded.
//! - A list or a map whose second value is of another kind is refused with the same text; Consul
//!   names the type (§9.14, §9.19).
//! - A fault in a value that a later `null` of its key ends passes. Consul refuses a fault in a
//!   value that another one replaces (§9.14); for `null` that is not recorded.
//! - The `AI` of a sidecar is shown with all its keys; Consul leaves out the empty ones (§9.20, log
//!   `w15`).
//! - `Ports`, `AI` and `Connect` of a service in a transaction are kept, and checked as those of a
//!   registration; Consul drops them without a word (M5-Q55, §9.21).
//! - An error text repeats at most 1 KiB of what was sent; Consul repeats all of it (M5-Q62,
//!   §9.14).

use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::iter;

use axum::http::StatusCode;
use axum::response::Response;
use indexmap::IndexMap;
use kiyome_gotypes::duration::parse_go_signed;
use kiyome_http::gojson::{
    ERR_DEPTH, ERR_EMPTY, ERR_VALUES, Node, decode_limited, fold_eq, older, value_unmarshal,
};
use serde::de::{
    DeserializeOwned, DeserializeSeed, Error as _, IntoDeserializer as _, MapAccess, SeqAccess,
    Visitor,
};
use serde::{Deserialize, Deserializer, Serialize};
use unsu_rpc::BODY_MAX_ELEMENTS;
use unsu_structs::ServicePort;
use unsu_structs::go::Opaque;

use crate::conventions::text;

/// The deepest nesting of a body that becomes a struct. unsu's codec reads 256 levels, and an
/// answer has some more around an object than its request had.
const MAX_DEPTH: usize = 200;
/// The most structs in each other. Only a sidecar in a sidecar comes above seven, and each takes up
/// to 30 KiB of stack in a debug build, here and in the codec.
const MAX_STRUCTS: usize = 40;
/// The most of a body that an error text repeats, in bytes. ruling: M5-Q62
const MAX_REPEATED: usize = 1_024;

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
    /// Whether unknown keys of the root are ignored (session create).
    pub is_lenient: bool,
    /// Whether the text for an unknown `Namespace` says more (§9.14, §9.20).
    pub explains_namespace: bool,
    /// Keys that the route takes and drops: the struct and the key (§9.21).
    pub ignored: &'static [(&'static str, &'static str)],
}

impl Shape {
    pub(crate) const fn new(go: &'static str) -> Self {
        Self {
            prefix: "Request decode failed: ",
            go,
            package: Package::Structs,
            is_alias: false,
            is_lenient: false,
            explains_namespace: false,
            ignored: &[],
        }
    }

    pub(crate) fn refuse(&self, problem: &str) -> Response {
        text(StatusCode::BAD_REQUEST, format!("{}{problem}", self.prefix))
    }
}

/// The most values of a body, and the most fields of the structs it becomes. ruling: M5-Q51
fn max_values() -> usize {
    usize::try_from(BODY_MAX_ELEMENTS).unwrap_or(usize::MAX)
}

/// The body as a value.
///
/// # Errors
/// 400 with the prefix; `EOF` for a blank one.
pub(crate) fn node(body: &[u8], shape: &Shape) -> Result<Node, Response> {
    decode_limited(body, max_values()).map_err(|problem| {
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
        left: &Cell::new(max_values()),
        path: None,
        first: "",
        is_frozen: false,
        go: Some(shape.go),
        in_list: false,
        is_reset: false,
        later: None,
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
    "CheckType",
    "ConnectProxyConfig",
    "Upstream",
    "ExposePath",
    "ServiceConnect",
    "ServiceDefinition",
    "AI",
    "AIMCPServer",
];
const DEFINITION: &str = "HealthCheckDefinition";
/// Unknown keys are ignored in them (§9.14, §9.20).
const LENIENT: &[&str] = &[DEFINITION, "ServiceConnect", "ServiceCheck"];
/// The second spellings (§9.20): the struct, the key and the field. Of two for one field, the first
/// here counts.
#[rustfmt::skip]
const SPELLINGS: &[(&str, &str, &str)] = &[
    ("ConnectProxyConfig", "destination_service_name", "DestinationServiceName"),
    ("ConnectProxyConfig", "destination_service_id", "DestinationServiceID"),
    ("ConnectProxyConfig", "local_service_address", "LocalServiceAddress"),
    ("ConnectProxyConfig", "local_service_ports", "LocalServicePorts"),
    ("ConnectProxyConfig", "local_service_port", "LocalServicePort"),
    ("ConnectProxyConfig", "local_service_socket_path", "LocalServiceSocketPath"),
    ("ConnectProxyConfig", "mesh_gateway", "MeshGateway"),
    ("ConnectProxyConfig", "transparent_proxy", "TransparentProxy"),
    ("ConnectProxyConfig", "access_logs", "AccessLogs"),
    ("Upstream", "destination_name", "DestinationName"),
    ("Upstream", "destination_port", "DestinationPort"),
    ("Upstream", "local_bind_port", "LocalBindPort"),
    ("ExposePath", "listener_port", "ListenerPort"),
    ("ServiceConnect", "sidecar_service", "SidecarService"),
    ("ServiceDefinition", "enable_tag_override", "EnableTagOverride"),
    ("ServiceDefinition", "tagged_addresses", "TaggedAddresses"),
    ("AI", "inference_model", "InferenceModel"),
    ("AI", "mcp_server", "MCPServer"),
    ("AIMCPServer", "protocol_version", "ProtocolVersion"),
    ("CheckType", "args", "ScriptArgs"),
    ("CheckType", "script_args", "ScriptArgs"),
    ("CheckType", "deregister_critical_service_after", "DeregisterCriticalServiceAfter"),
    ("CheckType", "docker_container_id", "DockerContainerID"),
    ("CheckType", "tls_server_name", "TLSServerName"),
    ("CheckType", "tls_skip_verify", "TLSSkipVerify"),
    ("CheckType", "tcp_use_tls", "TCPUseTLS"),
    ("CheckType", "grpc_use_tls", "GRPCUseTLS"),
    ("CheckType", "h2ping_use_tls", "H2PingUseTLS"),
    // No field of the struct: read and dropped.
    ("CheckType", "ServiceID", "ServiceID"),
    ("CheckType", "service_id", "ServiceID"),
    ("DeregisterRequest", "Address", "Address"),
];
/// Whose keys may have any `_`. ruling: M5-Q56
const ANY_SNAKE: &[&str] = &["ConnectProxyConfig", "Upstream", "ExposePath"];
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
/// Those of autopilot, where `null` is 0 and each value of a key is read (§9.14, §9.26).
const AUTOPILOT_DURATIONS: &[&str] = &["LastContactThreshold", "ServerStabilizationTime"];
/// A list of [`ServicePort`]: the schema does not know its items, and serde would take anything.
const PORTS: &str = "structs.ServicePorts";
/// A [`ServiceAI`], which the schema leaves open as well (§9.20).
const AI: &str = r#"struct { InferenceModelSnake *structs.AIInferenceModel "json:\"inference_model\""; MCPServerSnake *structs.AIMCPServer "json:\"mcp_server\""; *structs.Alias }"#;

/// The Go types that serde does not know, by struct and field (§9.19, ruling M5-Q45). Those of
/// `types` are plain ones in package `api`.
#[rustfmt::skip]
const GO_TYPES: &[(&str, &str, &str)] = &[
    ("RegisterRequest", "ID", "types.NodeID"),
    ("RegisterRequest", "Checks", "structs.HealthChecks"),
    ("DeregisterRequest", "CheckID", "types.CheckID"),
    ("DeregisterRequest", "Address", "string"),
    ("HealthCheck", "CheckID", "types.CheckID"),
    ("HealthCheck", "Definition", "struct { Interval interface {}; Timeout interface {}; DeregisterCriticalServiceAfter interface {}; TTL interface {}; *structs.Alias }"),
    (DEFINITION, "OutputMaxSize", "uint"),
    ("CheckType", "CheckID", "types.CheckID"),
    ("CheckType", "ServiceID", "string"),
    ("NodeService", "Kind", "structs.ServiceKind"),
    ("NodeService", "Ports", PORTS),
    ("NodeService", "AI", AI),
    ("ServiceConnect", "SidecarService", r#"struct { EnableTagOverrideSnake bool "json:\"enable_tag_override\""; TaggedAddressesSnake map[string]structs.ServiceAddress "json:\"tagged_addresses\""; *structs.Alias }"#),
    ("ServiceDefinition", "Kind", "structs.ServiceKind"),
    ("ServiceDefinition", "Checks", "structs.CheckTypes"),
    ("ServiceDefinition", "Ports", PORTS),
    ("ServiceDefinition", "AI", AI),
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
    ("KVTxnOp", "Verb", "api.KVOp"),
    ("TxnNodeOp", "Verb", "api.NodeOp"),
    ("TxnServiceOp", "Verb", "api.ServiceOp"),
    ("TxnCheckOp", "Verb", "api.CheckOp"),
    ("AutopilotConfiguration", "MinQuorum", "uint"),
];
/// A `CheckType`, also as an item of `Checks` (§9.19).
const CHECK_TYPE: &str = r#"struct { Interval interface {}; Timeout interface {}; TTL interface {}; DeregisterCriticalServiceAfter interface {}; Args []string "json:\"args\""; ScriptArgsSnake []string "json:\"script_args\""; DeregisterCriticalServiceAfterSnake interface {} "json:\"deregister_critical_service_after\""; DockerContainerIDSnake string "json:\"docker_container_id\""; TLSServerNameSnake string "json:\"tls_server_name\""; TLSSkipVerifySnake bool "json:\"tls_skip_verify\""; TCPUseTLSSnake bool "json:\"tcp_use_tls\""; GRPCUseTLSSnake bool "json:\"grpc_use_tls\""; H2PingUseTLSSnake bool "json:\"h2ping_use_tls\""; ServiceID string "json:\"ServiceID\""; ServiceIDSnake string "json:\"service_id\""; *structs.Alias }"#;
/// The `Proxy` and the `Connect` of a service or a sidecar (§9.19, §9.20).
const PROXY: &str = r#"struct { DestinationServiceNameSnake string "json:\"destination_service_name\""; DestinationServiceIDSnake string "json:\"destination_service_id\""; LocalServiceAddressSnake string "json:\"local_service_address\""; LocalServicePortsSnake structs.ServicePorts "json:\"local_service_ports\""; LocalServicePortSnake int "json:\"local_service_port\""; LocalServiceSocketPathSnake string "json:\"local_service_socket_path\""; MeshGatewaySnake structs.MeshGatewayConfig "json:\"mesh_gateway\""; TransparentProxySnake structs.TransparentProxyConfig "json:\"transparent_proxy\""; AccessLogsSnake structs.AccessLogsConfig "json:\"access_logs\""; *structs.Alias }"#;
const CONNECT: &str = r#"struct { SidecarServiceSnake *structs.ServiceDefinition "json:\"sidecar_service\""; *structs.Alias }"#;
/// `MCPServer` of `AI` (§9.20, log `w15`).
const MCP_SERVER: &str =
    r#"struct { ProtocolVersionSnake string "json:\"protocol_version\""; *structs.Alias }"#;
/// `Definition` in package `api` (§9.19).
const API_DEFINITION: &str = "struct { IntervalDuration interface {}; TimeoutDuration interface {}; DeregisterCriticalServiceAfterDuration interface {}; *api.Alias }";

/// `AI` as Go stores it (§9.20). The types of `Agent` and `Defaults` are not recorded, so any value
/// is kept in them.
#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename = "AI", rename_all = "PascalCase")]
struct ServiceAI {
    agent: Opaque,
    inference_model: Option<InferenceModel>,
    #[serde(rename = "MCPServer")]
    mcp_server: Option<McpServer>,
    role: String,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename = "AIInferenceModel", rename_all = "PascalCase")]
struct InferenceModel {
    defaults: Opaque,
    path: String,
    protocol: String,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename = "AIMCPServer", rename_all = "PascalCase")]
struct McpServer {
    path: String,
    protocol_version: String,
    transport: String,
}

/// A key as the struct knows it.
#[derive(Clone, Copy)]
struct Spelling {
    field: &'static str,
    /// Its word in a path.
    word: &'static str,
    /// 0 for the plain one. Of two for one field, the lower counts.
    rank: usize,
}

impl Spelling {
    const fn plain(field: &'static str) -> Self {
        Self {
            field,
            word: field,
            rank: 0,
        }
    }
}

impl Shape {
    /// Whether every value of `field` is read, one that does not count too (§9.21).
    fn is_api_duration(&self, owner: &str, field: &str) -> bool {
        self.package == Package::Api && owner == DEFINITION && DURATIONS.contains(&field)
    }

    fn go_type(&self, owner: &str, field: &str) -> Option<&'static str> {
        let row = GO_TYPES.iter().find(|row| (row.0, row.1) == (owner, field));
        let go = row.map(|row| row.2)?;
        match self.package {
            Package::Api if field == "Definition" => Some(API_DEFINITION),
            Package::Api if go.contains("types.") || field == "SidecarService" => None,
            _ => Some(go),
        }
    }

    /// The name Go has for a generated struct.
    fn go_name(&self, name: &'static str) -> &'static str {
        match (name, self.package) {
            ("CoordinateCoordinate", _) => "Coordinate",
            ("NodeService", Package::Api) => "AgentService",
            ("Weights", Package::Api) => "AgentWeights",
            ("AI", Package::Api) => "AgentServiceAI",
            ("ServiceConnect", Package::Api) => "AgentServiceConnect",
            ("ServiceDefinition", Package::Api) => "AgentServiceRegistration",
            ("TxnNodeOp", Package::Api) => "NodeTxnOp",
            ("TxnServiceOp", Package::Api) => "ServiceTxnOp",
            ("TxnCheckOp", Package::Api) => "CheckTxnOp",
            _ => name,
        }
    }

    /// What `key` is in `owner`.
    fn spelling(
        &self,
        owner: &str,
        fields: &'static [&'static str],
        key: &str,
    ) -> Option<Spelling> {
        let find = |key: &str| fields.iter().copied().find(|field| same(key, field));
        let mut rows = SPELLINGS.iter().zip(1..);
        let known = if let Some(field) = find(key) {
            Spelling::plain(field)
        } else if let Some((row, rank)) = rows.find(|(row, _)| row.0 == owner && same(key, row.1)) {
            Spelling {
                field: row.2,
                word: row.1,
                rank,
            }
        } else {
            let field = if ANY_SNAKE.contains(&owner) {
                find(&key.replace('_', ""))?
            } else if owner == DEFINITION && self.package == Package::Api {
                // http-api.md §9.21
                let long = |field: &&str| *field != "TTL" && same(key, &format!("{field}Duration"));
                DURATIONS.iter().copied().find(long)?
            } else {
                return None;
            };
            Spelling {
                rank: usize::MAX,
                ..Spelling::plain(field)
            }
        };
        (!MSGPACK_ONLY.contains(&(owner, known.field))).then_some(known)
    }
}

/// Whether Go takes `key` for `field`, which is ASCII. `fold_eq` alone would let `ß` be `ss`, and
/// is slow for a body of many keys.
pub(crate) fn same(key: &str, field: &str) -> bool {
    key.chars().count() == field.len() && fold_eq(key, field)
}

/// What an error text repeats of `sent`.
pub(crate) fn cut(mut sent: String) -> String {
    if sent.len() > MAX_REPEATED {
        sent.truncate(sent.floor_char_boundary(MAX_REPEATED));
        sent.push_str("...");
    }
    sent
}

/// The nanoseconds of a duration that was sent as a text.
///
/// # Errors
/// Go's text, with what was sent [`cut`].
pub(crate) fn duration(sent: String) -> Result<i64, String> {
    parse_go_signed(&sent).map_err(|problem| {
        if sent.len() > MAX_REPEATED {
            let sent = kiyome_gotypes::quote(&cut(sent));
            format!("time: invalid duration {sent}")
        } else {
            problem
        }
    })
}

/// The bytes of `text`, the standard base64 with padding and line breaks anywhere, or the byte
/// where it stops being that (http-api.md §9.21).
fn base64(text: &str) -> Result<Vec<u8>, usize> {
    let bytes = text.bytes().enumerate();
    let mut rest = bytes.filter(|(_, b)| !matches!(b, b'\r' | b'\n'));
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    loop {
        let (mut group, mut begin) = (0, 0);
        for place in 0..4 {
            let Some((at, byte)) = rest.next() else {
                return if place == 0 { Ok(out) } else { Err(begin) };
            };
            if place == 0 {
                begin = at;
            }
            let bits = match byte {
                b'A'..=b'Z' => byte - b'A',
                b'a'..=b'z' => byte - b'a' + 26,
                b'0'..=b'9' => byte - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                b'=' if place > 1 => {
                    if place == 2 {
                        match rest.next() {
                            Some((_, b'=')) => {}
                            Some((at, _)) => return Err(at - 1),
                            None => return Err(text.len()),
                        }
                    }
                    if let Some((at, _)) = rest.next() {
                        return Err(at);
                    }
                    let group: u32 = group << (6 * (4 - place));
                    out.extend(group.to_be_bytes().into_iter().skip(1).take(place - 1));
                    return Ok(out);
                }
                _ => return Err(at),
            };
            group = group << 6 | u32::from(bits);
        }
        out.extend(group.to_be_bytes().into_iter().skip(1));
    }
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
    text: &'static str,
    /// Whether it is one of [`DURATIONS`].
    is_duration: bool,
}

impl<'a> Word<'a> {
    /// `key` of the struct at `path`.
    fn new(path: Option<&'a Word<'a>>, key: Spelling) -> Self {
        // A second spelling stands beside the `Alias` (§9.19).
        let alias = path.filter(|word| key.rank > 0 && word.text == "Alias");
        Self {
            before: alias.map_or(path, |alias| alias.before),
            text: key.word,
            is_duration: DURATIONS.contains(&key.field),
        }
    }
}

/// The values of a key after its first one. Their type is known only where that one is read.
#[derive(Clone, Copy)]
struct Later<'a> {
    field: &'static str,
    /// The path of the struct.
    path: Option<&'a Word<'a>>,
    members: &'a Cell<VecDeque<Member>>,
}

/// Where in the body a value stands.
#[derive(Clone, Copy)]
struct At<'a> {
    shape: &'a Shape,
    /// How many fields the structs of the body may still have.
    left: &'a Cell<usize>,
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
    /// Whether a later `null` ended the value (§9.14). It ends a list, a map or a pointer; others
    /// keep what they had.
    is_reset: bool,
    later: Option<Later<'a>>,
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
            is_reset: false,
            later: None,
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
        let mut words: Vec<_> = words.map(|word| word.text).collect();
        words.reverse();
        words.join(".")
    }

    /// The error for a value of `kind`, which is no `go`; for a probe the type alone.
    fn wrong(&self, kind: Option<&str>, go: &str) -> Error {
        let mut go = self.go.unwrap_or(go).to_owned();
        if self.shape.package == Package::Api {
            go = if go == AI {
                "api.AgentServiceAI".to_owned()
            } else {
                go.replace("structs.", "api.")
            };
        }
        Error(match kind {
            None => go,
            Some(kind) if self.path.is_none() => value_unmarshal(kind, &go),
            Some(kind) => older::unmarshal(kind, self.first, &self.words(), &go),
        })
    }

    /// The error for a number that does not fit, which Go repeats.
    fn wrong_number(&self, number: &str, go: &str) -> Error {
        self.wrong(Some(&format!("number {}", cut(number.to_owned()))), go)
    }

    fn float(&self, number: &str) -> Result<f64, Error> {
        let float = number.parse().ok().filter(|f: &f64| f.is_finite());
        float.ok_or_else(|| self.wrong_number(number, "float64"))
    }

    /// Gives `read` each later value of the key, and whether it is the one that counts. A fault
    /// waits for its place in the body, as the first one is named (§9.14). Nothing gets to what is
    /// behind it, so that goes: a struct keeps one text, however many faults it has.
    fn read_later(&self, mut read: impl FnMut(De<'_>, bool) -> Result<(), Error>) {
        let Some(later) = self.later else {
            return;
        };
        let mut members = later.members.take();
        let mut end = members.len();
        for (i, member) in members.iter_mut().enumerate() {
            let Some(key) = member.key.as_ref().ok().filter(|k| k.field == later.field) else {
                continue;
            };
            let word = Word::new(later.path, *key);
            let node = Some(std::mem::replace(&mut member.node, Node::Null));
            let at = At {
                path: Some(&word),
                later: None,
                ..*self
            };
            if let Err(problem) = read(De { node, at }, member.counts) {
                member.key = Err(problem);
                end = i + 1;
                break;
            }
        }
        members.truncate(end);
        later.members.set(members);
    }

    /// Refuses the later values of a list or an object: of another kind they are no `go`.
    fn refuse_later(&self, go: impl Fn() -> Option<String>) {
        self.read_later(|De { node, at }, _| {
            let is_open = matches!(node, Some(Node::Array(_) | Node::Object(_)));
            let go = go().or_else(|| at.go.map(str::to_owned));
            Err(if let Some(go) = go.filter(|_| !is_open) {
                at.wrong(kind(node.as_ref()), &go)
            } else {
                let key = at.path.map_or("", |word| word.text);
                // unsu text, ruling M5-Q62
                Error(format!("the key \"{key}\" comes twice"))
            })
        });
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

/// `node` as Go stores a `T`, for a field that the schema leaves open (§9.20).
fn stored<'de, T: DeserializeOwned + Serialize, V: Visitor<'de>>(
    node: Node,
    at: At<'_>,
    visitor: V,
) -> Result<V::Value, Error> {
    let node = Some(node);
    let stored = serde_json::to_value(T::deserialize(De { node, at })?).map_err(Error::custom)?;
    stored.deserialize_any(visitor).map_err(Error::custom)
}

impl De<'_> {
    /// What `read` makes of the value that counts. Each value of the key is read (§9.14, §9.20).
    fn counted<T>(self, read: impl Fn(De<'_>) -> Result<T, Error>) -> Result<T, Error> {
        let at = self.at;
        let mut value = read(self)?;
        at.read_later(|de, counts| {
            let later = read(de)?;
            if counts {
                value = later;
            }
            Ok(())
        });
        Ok(value)
    }

    /// The value of a key that may come again only as the arguments of a check (§9.20, ruling
    /// M5-Q62).
    fn open(self) -> Result<Option<Node>, Error> {
        if self.at.later.is_some_and(|l| l.field == "ScriptArgs") {
            let items = self.counted(|de| {
                let Some(Node::Array(items)) = de.node else {
                    return Err(de.at.wrong(kind(de.node.as_ref()), "[]string"));
                };
                let at = de.at.item()?;
                let items = items.into_iter().map(Some);
                items
                    .map(|node| De { node, at }.string().map(Node::String))
                    .collect()
            })?;
            return Ok(Some(Node::Array(items)));
        }
        self.at.refuse_later(|| None);
        Ok(self.node)
    }

    fn string(self) -> Result<String, Error> {
        match self.node {
            Some(Node::Null) => Ok(String::new()),
            Some(Node::String(text)) => Ok(text),
            other => Err(self.at.wrong(kind(other.as_ref()), "string")),
        }
    }

    fn base64_text(self) -> Result<String, Error> {
        match self.node {
            Some(Node::Null | Node::String(_)) => self.string(),
            other => Err(self.at.wrong(kind(other.as_ref()), "[]uint8")),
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
            Some(Node::String(text)) => return duration(text).map_err(Error),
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
        // What is dropped has a type too.
        let is_string = at.go == Some("string");
        if !is_string {
            at.refuse_later(|| None);
        }
        match node {
            Node::Null => visitor.visit_unit(),
            _ if is_string => {
                let node = Some(node);
                De { node, at }.deserialize_string(visitor)
            }
            _ if at.is_reset => visitor.visit_unit(),
            Node::Array(_) if at.go == Some(PORTS) => {
                stored::<Vec<ServicePort>, _>(node, at, visitor)
            }
            Node::Object(_) if at.go == Some(AI) => stored::<ServiceAI, _>(node, at, visitor),
            _ if at.go == Some(PORTS) || at.go == Some(AI) => {
                Err(at.wrong(Some(node.kind()), PORTS))
            }
            Node::Bool(b) => visitor.visit_bool(b),
            Node::String(text) => visitor.visit_string(text),
            // http-api.md §9.22
            Node::Number(n) => visitor.visit_f64(at.float(&n)?),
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
        visitor.visit_bool(self.counted(|de| match de.node {
            Some(Node::Null) => Ok(false),
            Some(Node::Bool(b)) => Ok(b),
            other => Err(de.at.wrong(kind(other.as_ref()), "bool")),
        })?)
    }

    #[expect(
        clippy::redundant_closure_for_method_calls,
        reason = "`De::duration` alone is of one lifetime"
    )]
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let path = self.at.path;
        visitor.visit_i64(if path.is_some_and(|word| word.is_duration) {
            self.duration()?
        } else if path.is_some_and(|word| AUTOPILOT_DURATIONS.contains(&word.text)) {
            self.counted(|de| de.duration())?
        } else {
            self.counted(|de| de.integer("int"))?
        })
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_u64(self.counted(|de| de.integer("uint64"))?)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_f64(self.counted(|de| match de.node {
            Some(Node::Null) => Ok(0.0),
            Some(Node::Number(n)) => de.at.float(&n),
            other => Err(de.at.wrong(kind(other.as_ref()), "float64")),
        })?)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_string(visitor)
    }

    #[expect(
        clippy::redundant_closure_for_method_calls,
        reason = "`De::string` alone is of one lifetime"
    )]
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_string(self.counted(|de| de.string())?)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.node {
            Some(Node::Null) => visitor.visit_none(),
            _ if self.at.is_reset => {
                self.open()?;
                visitor.visit_none()
            }
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let whole = self.at;
        let at = whole.item()?;
        let items = match self.open()? {
            Some(Node::Null) => Vec::new(),
            Some(Node::Array(items)) => items,
            other => {
                let items = iter::once(None);
                let item = visitor.visit_seq(Items { items, at });
                let go = format!("[]{}", item.err().unwrap_or(Error(String::new())));
                return Err(whole.wrong(kind(other.as_ref()), &go));
            }
        };
        let items = items.into_iter().map(Some);
        visitor.visit_seq(Items { items, at })
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let at = self.at.inside()?;
        self.at.refuse_later(|| None);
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
        let go_name = shape.go_name(name);
        // In package `api` some have a name, and then no key is ignored in them (§9.19, §9.21).
        let is_one_of = |list: &[&str]| list.contains(&name) && go_name == name;
        let go = || match go_name {
            "Coordinate" => "coordinate.Coordinate".to_owned(),
            "CheckType" => CHECK_TYPE.to_owned(),
            "ConnectProxyConfig" => PROXY.to_owned(),
            "ServiceConnect" => CONNECT.to_owned(),
            "AIMCPServer" => MCP_SERVER.to_owned(),
            _ => format!("structs.{go_name}"),
        };
        self.at.refuse_later(|| Some(go()));
        let members = match self.node {
            Some(Node::Object(members)) => members,
            // http-api.md §9.20
            Some(Node::Null) if !self.at.in_list || name == "ServicePort" => Vec::new(),
            Some(Node::Null) => {
                // unsu text, ruling M5-Q46
                let list = Some(self.at.words()).filter(|words| !words.is_empty());
                let list = list.as_deref().unwrap_or("the body");
                return Err(Error(format!("null is no object in {list}")));
            }
            other => return Err(self.at.wrong(kind(other.as_ref()), &go())),
        };
        // unsu text, ruling M5-Q51
        let left = self.at.left.get().checked_sub(fields.len());
        self.at
            .left
            .set(left.ok_or_else(|| Error(ERR_VALUES.to_owned()))?);
        let is_root = self.at.path.is_none();
        let alias = Word {
            before: self.at.path,
            text: "Alias",
            is_duration: false,
        };
        let mut at = self.at.inside()?;
        at.structs += 1;
        if is_root && shape.is_alias {
            at.path = Some(&alias);
        } else if is_one_of(NAMELESS) {
            at.path = Some(&alias);
            at.is_frozen = true;
        } else if !at.is_frozen {
            at.first = go_name;
        }
        let is_lenient = is_one_of(LENIENT) || is_root && shape.is_lenient;
        visitor.visit_map(Fields {
            members: Cell::new(known(shape, name, fields, is_lenient, members).into()),
            value: None,
            owner: name,
            at,
        })
    }

    /// What a type that reads base64 asks for.
    #[expect(
        clippy::redundant_closure_for_method_calls,
        reason = "`De::base64_text` alone is of one lifetime"
    )]
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_string(self.counted(|de| de.base64_text())?)
    }

    /// The bytes themselves, with the errors of Go's base64.
    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_byte_buf(self.counted(|de| {
            base64(&de.base64_text()?)
                .map_err(|at| Error(format!("illegal base64 data at input byte {at}")))
        })?)
    }

    serde::forward_to_deserialize_any! {
        i8 i16 i32 i128 u8 u16 u32 u128 f32 char unit unit_struct newtype_struct tuple
        tuple_struct enum identifier ignored_any
    }
}

/// A member of an object that becomes a struct.
struct Member {
    /// What it sets, or what is wrong with its key or, once that is read, its value.
    key: Result<Spelling, Error>,
    /// Whether it is passed over: its value is read with the first one of its field, or never.
    is_later: bool,
    /// Whether it is the one of its field that counts.
    counts: bool,
    /// Whether a `null` came after it; in the first of a field, after the one that counts.
    is_reset: bool,
    node: Node,
}

impl Member {
    fn new(key: Result<Spelling, Error>, node: Node) -> Self {
        Self {
            key,
            is_later: false,
            counts: false,
            is_reset: false,
            node,
        }
    }

    fn is_of(&self, field: &str) -> bool {
        matches!(&self.key, Ok(key) if key.field == field)
    }

    /// Whether another spelling counts instead, if there is one (§9.20).
    fn is_empty(&self) -> bool {
        match &self.node {
            Node::Null | Node::Bool(false) => true,
            Node::String(text) => text.is_empty(),
            Node::Number(n) => n.parse() == Ok(0.0),
            Node::Array(items) => self.is_reset || items.is_empty(),
            Node::Object(members) => self.is_reset || members.is_empty(),
            Node::Bool(true) => false,
        }
    }
}

/// The members but for `null`, in the order of the body, up to the first wrong key.
fn known(
    shape: &Shape,
    owner: &str,
    fields: &'static [&'static str],
    is_lenient: bool,
    members: Vec<(String, Node)>,
) -> Vec<Member> {
    let mut known: Vec<Member> = Vec::new();
    // Of each field the first member, and the last of each spelling by its rank.
    let mut places: BTreeMap<&str, (usize, BTreeMap<usize, usize>)> = BTreeMap::new();
    for (sent, node) in members {
        let is_ignored = |row: &(&str, &str)| row.0 == owner && same(&sent, row.1);
        if shape.ignored.iter().any(is_ignored) {
            continue;
        }
        let Some(key) = shape.spelling(owner, fields, &sent) else {
            if is_lenient {
                continue;
            }
            let end = if shape.explains_namespace && sent == "Namespace" {
                " - Namespaces are a Consul Enterprise feature"
            } else {
                ""
            };
            let sent = kiyome_gotypes::quote(&cut(sent));
            let problem = format!("json: unknown field {sent}{end}");
            known.push(Member::new(Err(Error(problem)), Node::Null));
            break;
        };
        // http-api.md §9.21; `TTL` is none of the three.
        if node == Node::Null
            && key.rank == 0
            && key.field != "TTL"
            && shape.is_api_duration(owner, key.field)
        {
            let problem = "strconv.ParseFloat: parsing \"null\": invalid syntax";
            known.push(Member::new(Err(Error(problem.to_owned())), node));
            break;
        }
        // http-api.md §9.14: as if absent, but for what came before.
        if node == Node::Null && !AUTOPILOT_DURATIONS.contains(&key.field) {
            let last = places
                .get(key.field)
                .and_then(|(_, last)| last.get(&key.rank));
            if let Some(member) = last.and_then(|&i| known.get_mut(i)) {
                member.is_reset = true;
            }
            continue;
        }
        let i = known.len();
        let (first, last) = places.entry(key.field).or_insert((i, BTreeMap::new()));
        last.insert(key.rank, i);
        known.push(Member {
            is_later: *first != i,
            ..Member::new(Ok(key), node)
        });
    }
    for (field, (first, last)) in places {
        // In Go it is an `interface {}`: any value but `null` counts, and no other is read
        // (§9.14, §9.20).
        let is_duration = [DEFINITION, "CheckType"].contains(&owner) && DURATIONS.contains(&field);
        let is_empty = |i: usize| {
            let member = known.get(i);
            member.is_none_or(|m| {
                if is_duration {
                    m.is_reset
                } else {
                    m.is_empty()
                }
            })
        };
        let mut last: Vec<_> = last.into_values().collect();
        if shape.is_api_duration(owner, field) {
            // The one with `Duration` comes first (§9.21).
            last.reverse();
        }
        let counts = last.into_iter().min_by_key(|&i| is_empty(i));
        let counts = counts.unwrap_or(first);
        let is_reset = known.get(counts).is_some_and(|member| member.is_reset);
        if let Some(member) = known.get_mut(first) {
            member.is_reset = is_reset;
            member.is_later = is_duration;
        }
        if let Some(member) = known.get_mut(counts) {
            member.counts = true;
            member.is_later &= !is_duration || is_reset;
        }
    }
    // http-api.md §9.20
    let mut pings = known.iter().filter(|member| member.is_of("H2PING"));
    if owner == "CheckType"
        && pings.any(|ping| ping.counts && !ping.is_empty())
        && !known.iter().any(|member| member.is_of("H2PingUseTLS"))
    {
        let key = Ok(Spelling::plain("H2PingUseTLS"));
        known.push(Member::new(key, Node::Bool(true)));
    }
    known
}

/// The members of a struct.
struct Fields<'a> {
    members: Cell<VecDeque<Member>>,
    value: Option<(Spelling, bool, Node)>,
    owner: &'static str,
    at: At<'a>,
}

impl<'de> MapAccess<'de> for Fields<'_> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        while let Some(member) = self.members.get_mut().pop_front() {
            let key = member.key?;
            if !member.is_later {
                self.value = Some((key, member.is_reset, member.node));
                return seed.deserialize(key.field.into_deserializer()).map(Some);
            }
            if self.at.shape.is_api_duration(self.owner, key.field) {
                let (node, at) = (Some(member.node), self.at);
                let path = Some(&Word::new(at.path, key));
                De {
                    node,
                    at: At { path, ..at },
                }
                .duration()?;
            }
        }
        Ok(None)
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        let absent = (Spelling::plain(""), false, Node::Null);
        let (key, is_reset, node) = self.value.take().unwrap_or(absent);
        let path = self.at.path;
        seed.deserialize(De {
            node: Some(node),
            at: At {
                path: Some(&Word::new(path, key)),
                go: self.at.shape.go_type(self.owner, key.field),
                is_reset,
                later: Some(Later {
                    field: key.field,
                    path,
                    members: &self.members,
                }),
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
            ..Shape::new("struct { *structs.Alias }")
        };
        // The seeds begin with a digit.
        match which.wrapping_sub(b'0') % 8 {
            0 => drop(decode::<RegisterRequest>(body, &strict)),
            1 => drop(decode::<Vec<RegisterRequest>>(body, &api)),
            2 => drop(decode::<DeregisterRequest>(body, &alias)),
            3 => drop(decode::<Session>(body, &alias)),
            4 => drop(decode::<PreparedQuery>(body, &strict)),
            5 => drop(decode::<CoordinateUpdateRequest>(body, &strict)),
            6 => crate::routes::txn::fuzz(body),
            _ => crate::routes::operator::fuzz(body),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use kiyome_http::gojson::ERR_VALUES;
    use serde_json::{Value, json};
    use unsu_structs::go::{Bytes, Opaque};
    use unsu_structs::{
        CoordinateUpdateRequest, DeregisterRequest, DirEntry, HealthCheckDefinition, NodeService,
        PreparedQuery, RegisterRequest, Session,
    };

    use super::*;
    use crate::budget::Charge;

    const R: Shape = Shape {
        explains_namespace: true,
        ..Shape::new("structs.RegisterRequest")
    };
    const API: Shape = Shape {
        package: Package::Api,
        ..Shape::new("structs.RegisterRequest")
    };
    const DEREGISTER: Shape = Shape {
        is_alias: true,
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

    /// Some of what `PUT /v1/txn` ignores.
    const TXN: Shape = Shape {
        ignored: &[("NodeService", "Namespace"), ("NodeService", "ContentHash")],
        ..API
    };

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
                continue; // transactions and autopilot
            };
            let sent = sent(what);
            let got = match route {
                _ if what == r#"{"LockDelay":"x"}"# => continue, // `routes/session.rs`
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
    fn ports_sidecar_checks_and_replaced_faults_are_as_recorded() {
        // http-api.md §9.14, §9.19, §9.20
        let log = include_str!("../../../fixtures/api/server-agent/logs/w14-1.txt");
        let log = log.split("\n== 4. ").next().unwrap();
        let (mut refused, mut taken) = (0, 0);
        for line in log.lines().filter(|line| line.starts_with("  \"")) {
            if let Some((sent, answer)) = line.split_once(": 400 '") {
                let recorded = answer[..answer.rfind('\'').unwrap()].replace(r"\\", r"\");
                let got = r(&format!("{{{sent}}}")).expect_err(sent);
                assert_eq!(
                    Some(got.as_str()),
                    recorded.strip_prefix(R.prefix),
                    "{sent}"
                );
                refused += 1;
            } else if !line.contains(r#""Checks":[null]"#) {
                // Else M5-Q46. A 500 is the server's.
                let (sent, _) = line
                    .rsplit_once(": 200 '")
                    .or(line.split_once(": 500 '"))
                    .unwrap();
                r(&format!("{{{sent}}}")).expect(sent);
                taken += 1;
            }
        }
        assert_eq!((refused, taken), (40, 45));
    }

    /// `v` without what is empty, as the log shows it.
    fn pruned(v: Value) -> Value {
        match v {
            Value::Array(items) => items.into_iter().map(pruned).collect(),
            Value::Object(members) => {
                let members = members.into_iter().map(|(key, v)| (key, pruned(v)));
                let empty = [
                    json!(null),
                    json!(""),
                    json!(0),
                    json!(false),
                    json!([]),
                    json!({}),
                ];
                Value::Object(members.filter(|(_, v)| !empty.contains(v)).collect())
            }
            v => v,
        }
    }

    // req: API-003
    #[test]
    fn keys_of_a_sidecar_and_an_upstream_are_as_recorded() {
        // http-api.md §9.19, §9.20
        const SIDECAR: &str = "/Connect/SidecarService";
        let log = include_str!("../../../fixtures/api/server-agent/logs/w15-1.txt");
        let (mut section, mut key) = ("", "");
        let (mut refused, mut taken) = (0, 0);
        for line in log.lines() {
            if let Some(next) = line.strip_prefix("== ") {
                section = next.split([':', ',']).next().unwrap();
            }
            let codes = [": 200 ", ": 400 ", ": 500 "];
            let Some(at) = codes.iter().filter_map(|code| line.find(code)).min() else {
                continue;
            };
            let (sent, answer) = (line[..at].trim_start(), &line[at + 2..]);
            let mut value = sent;
            if section.starts_with("keys of") && line.as_bytes()[2] != b' ' {
                (key, value) = sent.split_once(" = ").unwrap();
            }
            let member = format!("{{\"{key}\":{value}}}");
            let sidecar =
                |part: &str| format!(r#"{{"Service":"s","Connect":{{"SidecarService":{part}}}}}"#);
            let check = |part: &str| {
                vec![
                    (
                        format!("{SIDECAR}/Check"),
                        sidecar(&format!(r#"{{"Check":{part}}}"#)),
                    ),
                    // "0 of 162 differ"
                    (
                        format!("{SIDECAR}/Checks/0"),
                        sidecar(&format!(r#"{{"Checks":[{part}]}}"#)),
                    ),
                ]
            };
            let one = |path: &str, service| vec![(path.to_owned(), service)];
            let services = match (section, key) {
                ("keys of Connect.SidecarService.Check", _) => check(&member),
                ("both spellings in one check", _) => check(&format!("{{{sent}}}")),
                ("keys of Connect.SidecarService", _) => one(SIDECAR, sidecar(&member)),
                ("keys of Service", "Service.AI") => {
                    one("/AI", format!(r#"{{"Service":"s","AI":{value}}}"#))
                }
                ("keys of Service", "SidecarService.AI") => {
                    let path = format!("{SIDECAR}/AI");
                    one(&path, sidecar(&format!(r#"{{"AI":{value}}}"#)))
                }
                ("keys of Service", _) => one("", member),
                ("keys of Proxy.Upstreams" | "keys of Proxy.Upstreams of a connect-proxy", _) => {
                    let proxy = format!(r#"{{"Service":"s","Proxy":{{"Upstreams":[{member}]}}}}"#);
                    one("/Proxy/Upstreams/0", proxy)
                }
                ("every key and value on 0x04", _) => one("", sent.to_owned()),
                _ => panic!("{section}"),
            };
            for (path, sent) in services {
                let got = service(&sent);
                if let Some(recorded) = answer.strip_prefix("400 ") {
                    let recorded = recorded.strip_prefix(R.prefix).unwrap();
                    let mut recorded = recorded.to_owned();
                    if path.ends_with("/Checks/0") {
                        recorded = recorded.replace(".Check.", ".Checks.");
                    }
                    assert_eq!(got.expect_err(&sent), recorded, "{sent}");
                    refused += 1;
                    continue;
                }
                let got = kiyome_codec::to_vec(&got.expect(&sent)).unwrap();
                let got: Value = kiyome_codec::from_slice(&got).unwrap();
                taken += 1;
                // The 500s are the server's; the last line stands for what follows it.
                let stored = answer.rsplit_once("0x04 ").map(|(_, stored)| stored);
                let stored = stored.or(answer.strip_prefix("200 {").map(|_| &answer[4..]));
                if let Some(stored) = stored {
                    let stored: Value = serde_json::from_str(stored).unwrap();
                    let got = got.pointer(&path).unwrap();
                    assert!(
                        *got == stored || pruned(got.clone()) == stored,
                        "{sent}: {got}"
                    );
                }
            }
        }
        assert_eq!((refused, taken), (214, 180));
    }

    // req: API-003
    #[test]
    fn both_spellings_of_a_key_are_as_recorded() {
        // http-api.md §9.14, §9.20
        let log = include_str!("../../../fixtures/api/server-agent/logs/w17-1.txt");
        let log = log.split("\n== 2. ").nth(1).unwrap();
        let log = log.split("\n== 3. ").next().unwrap();
        let (mut place, mut keys) = ("", "");
        let (mut refused, mut taken, mut open) = (0, 0, BTreeMap::new());
        for line in log.lines().skip(1) {
            if let Some(next) = line.strip_prefix("-- ") {
                (place, keys) = next.split_once(": ").unwrap();
                continue;
            }
            let (sent, answer) = line.trim_start().split_once("}: ").unwrap();
            let (before, after, path) = match place {
                "a check of the sidecar" => (
                    r#"{"Connect":{"SidecarService":{"Check":"#,
                    "}}}",
                    "/Connect/SidecarService/Check",
                ),
                "Proxy" => (r#"{"Proxy":"#, "}", "/Proxy"),
                "an upstream" => (r#"{"Proxy":{"Upstreams":["#, "]}}", "/Proxy/Upstreams/0"),
                "a path of Expose" => (
                    r#"{"Proxy":{"Expose":{"Paths":["#,
                    "]}}}",
                    "/Proxy/Expose/Paths/0",
                ),
                place => panic!("{place}"),
            };
            let sent = format!("{before}{sent}}}{after}");
            let got = service(&sent);
            // ruling: M5-Q62
            if got.as_ref().is_err_and(|e| e.ends_with(" comes twice")) {
                *open.entry(keys).or_insert(0) += 1;
            } else if let Some(recorded) = answer.strip_prefix("400 '") {
                let recorded = recorded.strip_suffix("'; not stored").unwrap();
                let recorded = recorded.strip_prefix(R.prefix).unwrap();
                assert_eq!(got.expect_err(&sent), recorded, "{sent}");
                refused += 1;
            } else {
                let stored = answer.strip_prefix("200 stored ").unwrap();
                let stored: BTreeMap<String, Value> = serde_json::from_str(stored).unwrap();
                let got = kiyome_codec::to_vec(&got.expect(&sent)).unwrap();
                let got: Value = kiyome_codec::from_slice(&got).unwrap();
                for (key, want) in stored {
                    assert_eq!(got.pointer(path).unwrap()[key], want, "{sent}");
                }
                taken += 1;
            }
        }
        assert_eq!((refused, taken), (86, 113));
        let want = [
            ("Config, config", 8),
            ("LocalServicePorts, local_service_ports", 10),
            ("MeshGateway, mesh_gateway", 12),
        ];
        assert_eq!(open, BTreeMap::from(want));
    }

    // req: API-003
    #[test]
    fn each_value_of_a_key_is_read() {
        // http-api.md §9.14: a fault in one that is replaced later is refused, the first of two is
        // named.
        let wrong = |kind: &str, field: &str| {
            format!("json: cannot unmarshal {kind} into Go struct field {field}")
        };
        for (sent, kind, field) in [
            (
                r#"{"Address":5,"Address":"192.0.2.1"}"#,
                "number",
                "RegisterRequest.Address of type string",
            ),
            (
                r#"{"Node":"a","node":[]}"#,
                "array",
                "RegisterRequest.Node of type string",
            ),
            (
                r#"{"Node":"a","Address":true,"Node":5}"#,
                "bool",
                "RegisterRequest.Address of type string",
            ),
            (
                r#"{"SkipNodeUpdate":1,"SkipNodeUpdate":true}"#,
                "number",
                "RegisterRequest.SkipNodeUpdate of type bool",
            ),
            (
                r#"{"Service":{"Port":80.5,"Port":80}}"#,
                "number 80.5",
                "NodeService.Service.Port of type int",
            ),
            (
                r#"{"Service":{"ModifyIndex":1,"ModifyIndex":-1}}"#,
                "number -1",
                "NodeService.Service.ModifyIndex of type uint64",
            ),
            (
                r#"{"Service":{},"Service":5}"#,
                "number",
                "RegisterRequest.Service of type structs.NodeService",
            ),
        ] {
            assert_eq!(refused(sent), wrong(kind, field), "{sent}");
        }
        let shape = Shape::new("structs.CoordinateUpdateRequest");
        let got = read::<CoordinateUpdateRequest>(r#"{"Coord":{"Error":"x","Error":1}}"#, &shape);
        let field = "Coordinate.Coord.Error of type float64";
        assert_eq!(got.unwrap_err(), wrong("string", field));
        let sidecar = |sent: &str| {
            let sent = format!(r#"{{"Connect":{{"SidecarService":{{"Check":{sent}}}}}}}"#);
            service(&sent).map(drop)
        };
        for sent in [
            r#"{"ServiceID":5,"ServiceID":null}"#,
            r#"{"ScriptArgs":[5],"ScriptArgs":null}"#,
        ] {
            assert!(sidecar(sent).is_err(), "{sent}");
        }
        // A duration is read once (§9.14, §9.20), and `null` leaves none.
        for (sent, nanos) in [
            (r#"{"Interval":"x","Interval":"1ns"}"#, 1),
            (r#"{"Interval":5,"Interval":[]}"#, 0),
            (r#"{"Interval":5,"Interval":null}"#, 0),
            (r#"{"Interval":5,"Interval":null,"Interval":"2ns"}"#, 2),
        ] {
            assert_eq!(definition(sent, &R).unwrap().interval, nanos, "{sent}");
        }
        // That of a session is a text.
        let got = read::<Session>(r#"{"TTL":"10s","TTL":null}"#, &SESSION).unwrap();
        assert_eq!(got.ttl, "10s");
        assert!(read::<Session>(r#"{"TTL":5,"TTL":"10s"}"#, &SESSION).is_err());
        // As many as a body may have.
        let many = vec![r#""Node":"a""#; 65_000].join(",");
        assert_eq!(r(&format!("{{{many},\"Node\":\"b\"}}")).unwrap().node, "b");
    }

    // req: SEC-009, ARC-6
    #[test]
    fn a_repeated_fault_is_kept_once() {
        // The largest body (http-api.md §9.14), and an error text of 1 KiB for each `Check`.
        let start = r#"{"Service":{"Connect":{"SidecarService":{"Check":{}"#;
        let again = r#","Check":5"#;
        let count = (524_288 - start.len() - "}}}}".len()) / again.len();
        let got = refused(&format!("{start}{}}}}}}}}}", again.repeat(count)));
        let field = "NodeService.Service.Connect.Alias.SidecarService.Alias.Check";
        let text = "json: cannot unmarshal number into Go struct field";
        assert_eq!(got, format!("{text} {field} of type {CHECK_TYPE}"));

        let five = || Node::Number("5".into());
        let mut sent = vec![("Check".to_owned(), Node::Object(vec![]))];
        sent.extend((0..count).map(|_| ("Check".to_owned(), five())));
        let mut sent = known(&R, "ServiceDefinition", &["Check"], false, sent);
        // `next_key_seed` has taken the first one.
        sent.remove(0);
        assert_eq!(sent.len(), count);
        let members = Cell::new(sent.into());
        let at = At {
            shape: &R,
            left: &Cell::new(0),
            path: None,
            first: "",
            is_frozen: false,
            go: None,
            in_list: false,
            is_reset: false,
            later: Some(Later {
                field: "Check",
                path: None,
                members: &members,
            }),
            depth: 0,
            structs: 0,
        };
        at.refuse_later(|| Some(CHECK_TYPE.to_owned()));
        let members = members.take();
        assert_eq!(members.len(), 1);
        assert!(members[0].key.is_err());

        // The first fault in the body, whichever key is read first.
        for (sent, field) in [
            (
                r#"{"Node":"a","Address":"x","Address":5,"Node":5,"Node":5}"#,
                "Address",
            ),
            (
                r#"{"Node":"a","Address":"x","Node":5,"Address":5,"Nope":1}"#,
                "Node",
            ),
            (r#"{"Node":"a","Node":5,"Address":5}"#, "Node"),
        ] {
            let want = format!("{text} RegisterRequest.{field} of type string");
            assert_eq!(refused(sent), want, "{sent}");
        }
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
            // Log `w17`
            (
                r#"{"Service":{"AI":5}}"#,
                "number",
                "AgentService.Service.AI of type api.AgentServiceAI",
            ),
            (
                r#"{"Service":{"Ports":5}}"#,
                "number",
                "AgentService.Service.Ports of type api.ServicePorts",
            ),
            (
                r#"{"Service":{"Connect":5}}"#,
                "number",
                "AgentService.Service.Connect of type api.AgentServiceConnect",
            ),
            (
                r#"{"Service":{"Connect":{"SidecarService":5}}}"#,
                "number",
                "AgentServiceConnect.Service.Connect.SidecarService of type \
                 api.AgentServiceRegistration",
            ),
        ] {
            let text = format!("json: cannot unmarshal {kind} into Go struct field {field}");
            assert_eq!(read::<RegisterRequest>(sent, &API).unwrap_err(), text);
        }
        for sent in [
            r#"{"AI":{"Nope":1}}"#,
            r#"{"Ports":[{"Nope":1}]}"#,
            r#"{"Connect":{"Nope":1}}"#,
            r#"{"Connect":{"SidecarService":{"Nope":1}}}"#,
        ] {
            let sent = format!(r#"{{"Service":{sent}}}"#);
            let got = read::<RegisterRequest>(&sent, &API).unwrap_err();
            assert_eq!(got, unknown("Nope"), "{sent}");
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
                } else {
                    let is_known = basic.contains(&base) || get(base).is_some();
                    assert!(is_known, "{name}.{key} {go}");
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
        // Read and dropped.
        let dropped = [("CheckType", "ServiceID"), ("DeregisterRequest", "Address")];
        rows.extend(dropped);
        // Package `api` has its own types for these.
        rows.extend(["KVTxnOp", "TxnNodeOp", "TxnServiceOp", "TxnCheckOp"].map(|op| (op, "Verb")));
        // Not generated: `routes/operator.rs`.
        rows.insert(("AutopilotConfiguration", "MinQuorum"));
        // `AI`, whose structs are not generated.
        reached.extend(["AI", "AIMCPServer"]);
        for (owner, _, field) in SPELLINGS {
            let has = |fields: &Vec<(&str, &str, &str)>| fields.iter().any(|f| f.0 == *field);
            assert!(
                schema.get(owner).is_none_or(has) || dropped.contains(&(owner, field)),
                "{owner}.{field}"
            );
            // The whole body of a deregistration has no name either (§9.19).
            let is_body = *owner == "DeregisterRequest";
            assert!(NAMELESS.contains(owner) || is_body, "{owner}");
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
        let sent = r#"{"Address":"x","Node":"n"}"#;
        assert_eq!(
            read::<DeregisterRequest>(sent, &DEREGISTER).unwrap().node,
            "n"
        );
        let got = read::<DeregisterRequest>(r#"{"Nope":5}"#, &DEREGISTER);
        assert_eq!(got.unwrap_err(), unknown("Nope"));
        let sent = r#"{"Nope":5,"Datacenter":"x","Name":"s"}"#;
        assert_eq!(read::<Session>(sent, &SESSION).unwrap().name, "s");
        for sent in [
            r#"{"Namespace":"x","Service":"s"}"#,
            r#"{"namespace":null,"contenthash":{},"Service":"s"}"#,
        ] {
            let sent = format!(r#"{{"Service":{sent}}}"#);
            let got = read::<RegisterRequest>(&sent, &TXN).unwrap();
            assert_eq!(got.service.unwrap().service, "s", "{sent}");
            assert!(r(&sent).is_err(), "{sent}");
        }
        let got = read::<RegisterRequest>(r#"{"Namespace":"x"}"#, &TXN);
        assert_eq!(got.unwrap_err(), unknown("Namespace"));
        let sent = r#"{"ServiceChecks":[{"Nope":5,"id":"c"}]}"#;
        let checks = read::<Session>(sent, &SESSION).unwrap().service_checks;
        assert_eq!(checks.unwrap()[0].id, "c");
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
            (format!(r#""DestinationServiceName":"",{snake}"#), "b"),
            (format!(r#"{snake},"DestinationServiceName":"""#), "b"),
            // ruling: M5-Q56
            (r#""Destination_ServiceName":"c""#.into(), "c"),
        ] {
            let got = service(&format!(r#"{{"Proxy":{{{sent}}}}}"#)).unwrap();
            assert_eq!(got.proxy.destination_service_name, name, "{sent}");
        }
        // §9.19: without the last `Alias`, also further down.
        for (sent, end) in [
            (
                r#"{"local_service_port":"x"}"#,
                "local_service_port of type int",
            ),
            (
                r#"{"access_logs":{"Enabled":"x"}}"#,
                "access_logs.Enabled of type bool",
            ),
        ] {
            let got = service(&format!(r#"{{"Proxy":{sent}}}"#)).unwrap_err();
            let text =
                "json: cannot unmarshal string into Go struct field NodeService.Service.Proxy";
            assert_eq!(got, format!("{text}.{end}"));
        }
        let check = |sent: &str| {
            let sent = format!(r#"{{"Connect":{{"SidecarService":{{"Check":{sent}}}}}}}"#);
            service(&sent)
                .unwrap()
                .connect
                .sidecar_service
                .unwrap()
                .check
        };
        // An empty one gives way, and what a `null` ended.
        for sent in [
            r#"{"ScriptArgs":[],"script_args":["a"]}"#,
            r#"{"script_args":["a"],"args":[]}"#,
            r#"{"ScriptArgs":["b"],"ScriptArgs":null,"args":["a"]}"#,
            r#"{"args":["a"],"ScriptArgs":null}"#,
        ] {
            assert_eq!(check(sent).script_args.unwrap(), ["a"], "{sent}");
        }
        // `null` is as if absent (§9.14).
        assert!(check(r#"{"H2PING":"v","H2PingUseTLS":null}"#).h2_ping_use_tls);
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
    fn a_second_object_or_list_is_refused() {
        // ruling: M5-Q62
        let twice = |key: &str| format!("the key \"{key}\" comes twice");
        for (sent, key) in [
            (
                r#"{"Service":{"Service":"s"},"service":{"Port":1}}"#,
                "Service",
            ),
            (r#"{"Service":{"Service":"s"},"Service":{}}"#, "Service"),
            (r#"{"Checks":[{"Name":"c"}],"CHECKS":[]}"#, "Checks"),
            (r#"{"NodeMeta":{"a":"1"},"NodeMeta":{"b":"2"}}"#, "NodeMeta"),
            (r#"{"Service":{"Tags":["a"],"Tags":["b"]}}"#, "Tags"),
            (
                r#"{"Service":{"Proxy":{"mesh_gateway":{},"Mesh_Gateway":{}}}}"#,
                "mesh_gateway",
            ),
            (r#"{"Service":{"Ports":[],"Ports":[]}}"#, "Ports"),
            (r#"{"Service":{},"Service":null,"Service":{}}"#, "Service"),
            // Beside the other spelling (§9.20).
            (
                r#"{"Service":{"Proxy":{"mesh_gateway":{"Mode":"local"},"MeshGateway":{}}}}"#,
                "MeshGateway",
            ),
            (
                r#"{"Service":{"Proxy":{"LocalServicePorts":[],"local_service_ports":[null]}}}"#,
                "local_service_ports",
            ),
            (
                r#"{"Service":{"Proxy":{"access_logs":{},"Access_Logs":{}}}}"#,
                "access_logs",
            ),
            (
                r#"{"Service":{"Connect":{"SidecarService":{},"sidecar_service":{}}}}"#,
                "sidecar_service",
            ),
            (
                r#"{"Service":{"Connect":{"sidecar_service":{},"sidecar_service":null,
                    "SidecarService":{}}}}"#,
                "SidecarService",
            ),
            (
                r#"{"Service":{"Meta":{"a":"b"},"Meta":{},"Meta":null}}"#,
                "Meta",
            ),
            // No list, so Consul refuses as well.
            (r#"{"Service":{"Tags":["a"],"Tags":5}}"#, "Tags"),
        ] {
            assert_eq!(refused(sent), twice(key), "{sent}");
        }
        // The first fault in the text.
        assert_eq!(
            refused(r#"{"Service":{},"Service":{},"Nope":1}"#),
            twice("Service")
        );
        assert_eq!(
            refused(r#"{"Nope":1,"Service":{},"Service":{}}"#),
            unknown("Nope")
        );
        // A second `null` (§9.14): it ends a list, a map and what is a pointer in Go.
        let kept = r(
            r#"{"Node":"n","Node":null,"Service":null,"Service":{"Port":1,"Port":null,
            "Connect":{"Native":true},"Connect":null,"Tags":["a"],"Tags":null,
            "Meta":{"a":"b"},"Meta":null,"Weights":{"Passing":3},"Weights":null,
            "Ports":[null],"Ports":null},"Check":{"Name":"c"},"Check":null}"#,
        );
        let mut service = NodeService {
            port: 1,
            ..NodeService::default()
        };
        service.connect.native = true;
        let want = RegisterRequest {
            node: "n".into(),
            service: Some(Box::new(service)),
            ..RegisterRequest::default()
        };
        assert_eq!(kept.unwrap(), want);
        // A duration is a text or a number.
        let got = definition(r#"{"TTL":5,"TTL":"1ns"}"#, &R).unwrap();
        assert_eq!(got.ttl, 1);
        // The second spelling is a key of its own.
        let got = r(r#"{"Service":{"Proxy":{"Config":{"a":"b"},"config_":null}}}"#).unwrap();
        assert!(got.service.unwrap().proxy.config.is_some());
    }

    // req: API-003, ARC-6
    #[test]
    fn a_refusal_repeats_at_most_a_kib() {
        // ruling: M5-Q62
        for (long, shown) in [
            ("x".repeat(1_024), "x".repeat(1_024)),
            ("x".repeat(1_025), "x".repeat(1_024) + "..."),
            ("é".repeat(100_000), "é".repeat(512) + "..."),
            // Cut at a character.
            (
                "x".to_owned() + &"é".repeat(600),
                "x".to_owned() + &"é".repeat(511) + "...",
            ),
        ] {
            assert_eq!(refused(&format!(r#"{{"{long}":1}}"#)), unknown(&shown));
            let got = definition(&format!(r#"{{"TTL":"{long}"}}"#), &R).unwrap_err();
            assert_eq!(got, format!("time: invalid duration \"{shown}\""));
        }
        let got = service(&format!(r#"{{"Port":{}}}"#, "9".repeat(5_000))).unwrap_err();
        let number = format!("number {}... into", "9".repeat(1_024));
        assert!(got.contains(&number) && got.len() < 1_200, "{got}");
        // What is long and good is read.
        let got = definition(&format!(r#"{{"TTL":"{}"}}"#, "1ns".repeat(500)), &R).unwrap();
        assert_eq!(got.ttl, 500);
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
            service(r#"{"Proxy":null}"#).unwrap(),
            NodeService::default()
        );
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
        ] {
            assert_eq!(all(sent, &R).unwrap(), nanos, "{sent}");
            assert_eq!(all(sent, &API).unwrap(), nanos, "{sent}");
        }
        assert_eq!(all("null", &R).unwrap(), 0);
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
    fn two_spellings_of_a_duration_in_a_transaction() {
        // http-api.md §9.21
        let log = include_str!("../../../fixtures/api/server-agent/logs/w20-1.txt");
        let section = log.split("\n== ").find(|s| s.starts_with("3. ")).unwrap();
        let (mut stored, mut refused) = (0, 0);
        for line in section.lines().skip(1) {
            let (sent, answer) = line.split_once("}: ").unwrap();
            let sent = format!("{}}}", sent.trim_start());
            let got = definition(&sent, &API);
            if let Some(text) = answer.strip_prefix("400 'Failed to parse body: ") {
                assert_eq!(got.unwrap_err(), text.trim_end_matches('\''), "{sent}");
                refused += 1;
            } else {
                let nanos = answer.rsplit(' ').next().unwrap().parse().unwrap();
                let mut want = HealthCheckDefinition::default();
                *if sent.contains("\"Interval") {
                    &mut want.interval
                } else if sent.contains("\"Timeout") {
                    &mut want.timeout
                } else {
                    &mut want.deregister_critical_service_after
                } = nanos;
                assert_eq!(got.unwrap(), want, "{sent}");
                stored += 1;
            }
        }
        assert_eq!((stored, refused), (54, 30));
        for (sent, nanos) in [
            (r#"{"TTLDuration":5}"#, 0),
            // Not recorded: as §9.14 has it for other keys.
            (
                r#"{"Interval":6,"IntervalDuration":5,"IntervalDuration":null}"#,
                6,
            ),
            (r#"{"IntervalDuration":5,"IntervalDuration":7}"#, 7),
        ] {
            assert_eq!(definition(sent, &API).unwrap().interval, nanos, "{sent}");
        }
        for sent in [
            r#"{"Interval":"x","Interval":"1s"}"#,
            r#"{"IntervalDuration":"x","Interval":"1s","IntervalDuration":"y"}"#,
        ] {
            let got = definition(sent, &API).unwrap_err();
            assert_eq!(got, r#"time: invalid duration "x""#, "{sent}");
        }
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
    }

    // req: API-003, FSM-1
    #[test]
    fn ports_are_stored_as_go_writes_them() {
        // http-api.md §9.20
        let port = |default, name, port| {
            Opaque::Map(vec![
                (Opaque::str("Default"), Opaque::Bool(default)),
                (Opaque::str("Name"), Opaque::str(name)),
                (Opaque::str("Port"), port),
            ])
        };
        let list = r#"[{"port":80,"NAME":"a","default":true},{"Port":-1},null]"#;
        let want = Opaque::Array(vec![
            port(true, "a", Opaque::Uint(80)),
            port(false, "", Opaque::Int(-1)),
            port(false, "", Opaque::Uint(0)),
        ]);
        let sent = format!(r#"{{"Ports":{list},"Proxy":{{"local_service_ports":{list}}}}}"#);
        let got = service(&sent).unwrap();
        assert_eq!((&got.ports, &got.proxy.local_service_ports), (&want, &want));
        assert_eq!(
            service(r#"{"Ports":[]}"#).unwrap().ports,
            Opaque::Array(vec![])
        );
        assert_eq!(
            service(r#"{"Ports":null}"#).unwrap(),
            NodeService::default()
        );
    }

    // req: API-003
    #[test]
    fn bytes_are_base64() {
        let shape = Shape::new("api.KVPair");
        let get = |value| read::<DirEntry>(&format!(r#"{{"Value":{value}}}"#), &shape);
        assert_eq!(get(r#""dg==""#).unwrap().value, Some(Bytes(b"v".to_vec())));
        assert_eq!(get("null").unwrap().value, None);
        // http-api.md §9.19
        let text =
            "json: cannot unmarshal number into Go struct field DirEntry.Value of type []uint8";
        assert_eq!(get("5").unwrap_err(), text);
        let list = read::<Vec<Bytes>>(r#"[null,"dg=="]"#, &shape).unwrap();
        assert_eq!(list, [Bytes(vec![]), Bytes(b"v".to_vec())]);
    }

    // req: API-003, TXN-001
    #[test]
    fn base64_is_read_as_recorded() {
        // http-api.md §9.21, log `w8`
        let log = include_str!("../../../fixtures/api/server-agent/logs/w8-1.txt");
        let text = |s: &str| {
            s.replace("\\n", "\n")
                .replace("\\r", "\r")
                .replace("\\x00", "\0")
        };
        let (mut good, mut bad) = (0, 0);
        for line in log.lines().skip(1) {
            let (sent, answer) = line.trim_start().split_once("': ").unwrap();
            let sent = text(&sent[1..]);
            let got = base64(&sent);
            if let Some(stored) = answer.strip_prefix("200 stored b'") {
                let mut stored = text(stored.trim_end_matches('\'')).into_bytes();
                if stored == br"\xfb\xff" {
                    stored = vec![0xfb, 0xff];
                }
                assert_eq!(got, Ok(stored), "{sent:?}");
                good += 1;
            } else {
                let (_, at) = answer.rsplit_once("at input byte ").unwrap();
                let at = at.trim_end_matches('\'').parse().unwrap();
                assert_eq!(got, Err(at), "{sent:?}");
                bad += 1;
            }
        }
        assert_eq!((good, bad), (10, 28));
        assert_eq!(base64(""), Ok(vec![]));
        let all = (0..=255).collect::<Vec<u8>>();
        let shown = serde_json::to_value(Bytes(all.clone())).unwrap();
        assert_eq!(base64(shown.as_str().unwrap()), Ok(all));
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
        // The fields of the structs count too: 17 of a check beside the 15 of the request.
        let checks = |n: usize| r(&format!(r#"{{"Checks":[{}]}}"#, vec!["{}"; n].join(",")));
        assert_eq!(schema()["HealthCheck"].len(), 17);
        assert_eq!(
            checks((65_536 - 15) / 17).unwrap().checks.unwrap().len(),
            3_854
        );
        assert_eq!(checks(3_855).unwrap_err(), ERR_VALUES);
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

    /// A value for a field of Go type `go`, and in it one for every field that JSON knows.
    fn filled(go: &str, key: &str, more: &str, depth: usize) -> Value {
        let schema = schema();
        let of = |go: &str| filled(go, key, more, depth);
        if let Some(go) = go.strip_prefix('*') {
            of(go)
        } else if let Some(go) = go.strip_prefix("[]") {
            json!([of(go)])
        } else if let Some(go) = go.strip_prefix("map[string]") {
            json!({ "k": of(go) })
        } else if let Some(fields) = schema.get(go) {
            let known = fields
                .iter()
                .filter(|field| !field.2.contains("msgpack only"));
            let known = known.take(if depth == 0 { 0 } else { usize::MAX });
            let value = |&(key, go, more): &(&str, &str, &str)| {
                (key.to_owned(), filled(go, key, more, depth - 1))
            };
            Value::Object(known.map(value).collect())
        } else if go.ends_with('s') && schema.contains_key(&go[..go.len() - 1]) {
            json!([of(&go[..go.len() - 1])])
        } else {
            match (go, key) {
                (_, "Ports" | "LocalServicePorts") => json!([of("ServicePort")]),
                (_, "AI") => json!({ "InferenceModel": { "Path": key }, "Role": key }),
                ("interface{}", _) => json!([1.5, null, { "b": "c" }]),
                ("time.Duration", _) if more.contains("string in JSON") => json!("1m30s"),
                ("time.Duration" | "int" | "uint" | "uint64", _) => json!(key.len()),
                ("bool", _) => json!(true),
                _ => json!(key),
            }
        }
    }

    // req: API-003
    #[test]
    fn what_is_shown_can_be_sent() {
        let sent = filled("RegisterRequest", "", "", 6);
        let decoded = r(&sent.to_string()).unwrap();
        let charge = Charge::new(0).unwrap_or_else(|_| panic!());
        let shown = body(crate::conventions::json(decoded.clone(), charge));
        assert_eq!(r(&shown).unwrap(), decoded);
        let shown: Value = serde_json::from_str(&shown).unwrap();
        for part in ["/Service/Proxy", "/Service/Ports", "/Check", "/NodeMeta"] {
            assert!(sent.pointer(part).is_some());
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
            for which in 0..8 {
                seed[0] = which;
                for end in 0..=seed.len() {
                    fuzzing::body(&seed[..end]);
                }
            }
            count += 1;
        }
        assert!(count >= 8);
    }
}
