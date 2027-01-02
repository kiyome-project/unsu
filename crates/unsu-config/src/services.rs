//! The service and check definitions of config files (config.md §6): for the agent itself, and as
//! bodies for `/v1/agent/service/register` for `unsu services` (cli.md §6.3).

use std::fmt;
use std::path::PathBuf;

use serde::de::DeserializeOwned;
use serde_json::{Map as Object, Value, json};
use unsu_structs::go::quote;
use unsu_structs::{CheckType, ServiceDefinition};

use crate::config::{CHECK_OUTPUT, parse_duration};
use crate::error::ConfigError;
use crate::keys::{self, Report, Ty, check_type};
use crate::tree::{self, Map, Node};
use crate::{Format, dir_files, format_of, read_error, read_text};

/// What stands under a key.
enum Shape {
    Of(Ty),
    /// An object of these.
    One(&'static [Field]),
    /// A list of them.
    Many(&'static [Field]),
    /// Such objects by name.
    Named(&'static [Field]),
    /// Lists of strings by name.
    Lists,
    /// Read, and not sent.
    Token,
    Enterprise,
}

/// A field as `http-api.md` §9.20 names it, and what it holds. In a file its name counts in any case
/// and with or without `_`.
struct Field(&'static str, Shape);

use Shape::{Enterprise, Lists, Many, Named, Of, One, Token};
use Ty::{Bool, Dur, Int, List, Obj, Str, StrMap};

// config.md §6; the names of the JSON: http-api.md §9.20
static SERVICE: [Field; 21] = [
    Field("Kind", Of(Str)),
    Field("ID", Of(Str)),
    Field("Name", Of(Str)),
    Field("Tags", Of(List)),
    Field("Port", Of(Int)),
    Field("Ports", Many(&PORT)),
    Field("Address", Of(Str)),
    Field("SocketPath", Of(Str)),
    Field("TaggedAddresses", Named(&ADDRESS)),
    Field("EnableTagOverride", Of(Bool)),
    Field("Meta", Of(StrMap)),
    Field("Weights", One(&WEIGHTS)),
    Field("Check", One(&CHECK)),
    Field("Checks", Many(&CHECK)),
    Field("Proxy", One(&PROXY)),
    Field("Connect", One(&CONNECT)),
    Field("Locality", One(&LOCALITY)),
    Field("Token", Token),
    Field("Namespace", Enterprise),
    Field("Partition", Enterprise),
    Field("AI", Enterprise),
];
static PORT: [Field; 3] = [
    Field("Name", Of(Str)),
    Field("Port", Of(Int)),
    Field("Default", Of(Bool)),
];
static ADDRESS: [Field; 2] = [Field("Address", Of(Str)), Field("Port", Of(Int))];
static WEIGHTS: [Field; 2] = [Field("Passing", Of(Int)), Field("Warning", Of(Int))];
static LOCALITY: [Field; 2] = [Field("Region", Of(Str)), Field("Zone", Of(Str))];
static CHECK: [Field; 35] = [
    // `id` is `CheckID` in the recorded body.
    Field("ID", Of(Str)),
    Field("CheckID", Of(Str)),
    Field("Name", Of(Str)),
    Field("Notes", Of(Str)),
    Field("Status", Of(Str)),
    Field("ServiceID", Of(Str)),
    Field("Args", Of(List)),
    Field("ScriptArgs", Of(List)),
    Field("HTTP", Of(Str)),
    Field("H2PING", Of(Str)),
    Field("H2PingUseTLS", Of(Bool)),
    Field("Header", Lists),
    Field("Method", Of(Str)),
    Field("Body", Of(Str)),
    Field("DisableRedirects", Of(Bool)),
    Field("TCP", Of(Str)),
    Field("TCPUseTLS", Of(Bool)),
    Field("UDP", Of(Str)),
    Field("Interval", Of(Dur)),
    Field("DockerContainerID", Of(Str)),
    Field("Shell", Of(Str)),
    Field("GRPC", Of(Str)),
    Field("GRPCUseTLS", Of(Bool)),
    Field("OSService", Of(Str)),
    Field("TLSServerName", Of(Str)),
    Field("TLSSkipVerify", Of(Bool)),
    Field("AliasNode", Of(Str)),
    Field("AliasService", Of(Str)),
    Field("Timeout", Of(Dur)),
    Field("TTL", Of(Dur)),
    Field("SuccessBeforePassing", Of(Int)),
    Field("FailuresBeforeWarning", Of(Int)),
    Field("FailuresBeforeCritical", Of(Int)),
    Field("DeregisterCriticalServiceAfter", Of(Dur)),
    Field("OutputMaxSize", Of(Int)),
];
static CONNECT: [Field; 2] = [
    Field("Native", Of(Bool)),
    Field("SidecarService", One(&SERVICE)),
];
static MESH_GATEWAY: [Field; 1] = [Field("Mode", Of(Str))];
static PROXY: [Field; 15] = [
    Field("DestinationServiceName", Of(Str)),
    Field("DestinationServiceID", Of(Str)),
    Field("LocalServiceAddress", Of(Str)),
    Field("LocalServicePort", Of(Int)),
    Field("LocalServicePorts", Many(&PORT)),
    Field("LocalServiceSocketPath", Of(Str)),
    Field("Mode", Of(Str)),
    Field("MutualTLSMode", Of(Str)),
    Field("Config", Of(Obj)),
    Field("Upstreams", Many(&UPSTREAM)),
    Field("MeshGateway", One(&MESH_GATEWAY)),
    Field("Expose", One(&EXPOSE)),
    Field("TransparentProxy", One(&TRANSPARENT)),
    Field("AccessLogs", One(&ACCESS_LOGS)),
    Field("EnvoyExtensions", Many(&EXTENSION)),
];
static UPSTREAM: [Field; 13] = [
    Field("DestinationType", Of(Str)),
    Field("DestinationNamespace", Enterprise),
    Field("DestinationPartition", Enterprise),
    Field("DestinationPeer", Of(Str)),
    Field("DestinationName", Of(Str)),
    Field("DestinationPort", Of(Str)),
    Field("Datacenter", Of(Str)),
    Field("LocalBindAddress", Of(Str)),
    Field("LocalBindPort", Of(Int)),
    Field("LocalBindSocketPath", Of(Str)),
    Field("LocalBindSocketMode", Of(Str)),
    Field("Config", Of(Obj)),
    Field("MeshGateway", One(&MESH_GATEWAY)),
];
static EXPOSE: [Field; 2] = [Field("Checks", Of(Bool)), Field("Paths", Many(&PATH))];
static PATH: [Field; 4] = [
    Field("ListenerPort", Of(Int)),
    Field("Path", Of(Str)),
    Field("LocalPathPort", Of(Int)),
    Field("Protocol", Of(Str)),
];
static TRANSPARENT: [Field; 2] = [
    Field("OutboundListenerPort", Of(Int)),
    Field("DialedDirectly", Of(Bool)),
];
static ACCESS_LOGS: [Field; 6] = [
    Field("Enabled", Of(Bool)),
    Field("DisableListenerLogs", Of(Bool)),
    Field("Type", Of(Str)),
    Field("Path", Of(Str)),
    Field("JSONFormat", Of(Str)),
    Field("TextFormat", Of(Str)),
];
static EXTENSION: [Field; 5] = [
    Field("Name", Of(Str)),
    Field("Required", Of(Bool)),
    Field("Arguments", Of(Obj)),
    Field("ConsulVersion", Of(Str)),
    Field("EnvoyVersion", Of(Str)),
];

/// What is registered at an agent. `Debug` shows no more than the ID, as it has a token.
#[derive(Clone)]
pub enum Definition {
    /// A service with its checks.
    Service(Box<ServiceDefinition>),
    /// A check of the node or of a service that is there.
    Check(Box<CheckDefinition>),
}

/// The definition of a check of its own.
#[derive(Clone)]
pub struct CheckDefinition {
    /// The service it is for; empty for the node.
    pub service_id: String,
    /// The token of its registration in the catalog.
    pub token: String,
    /// The check.
    pub check: CheckType,
}

impl Definition {
    /// Its ID, which is its name if it has none.
    #[must_use]
    pub fn id(&self) -> &str {
        let (id, name) = match self {
            Self::Service(s) => (&s.id, &s.name),
            Self::Check(c) => (&c.check.check_id, &c.check.name),
        };
        if id.is_empty() { name } else { id }
    }

    pub(crate) fn has_token(&self) -> bool {
        let token = match self {
            Self::Service(s) => &s.token,
            Self::Check(c) => &c.token,
        };
        !token.is_empty()
    }
}

impl From<ServiceDefinition> for Definition {
    fn from(def: ServiceDefinition) -> Self {
        Self::Service(Box::new(def))
    }
}

/// `service "web"`
impl fmt::Display for Definition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let what = match self {
            Self::Service(_) => "service",
            Self::Check(_) => "check",
        };
        write!(f, "{what} {}", quote(self.id()))
    }
}

impl fmt::Debug for Definition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// A definition of a config file.
#[derive(Clone, Debug)]
pub struct InFile {
    /// The file, or `-hcl`.
    pub file: String,
    /// What it defines.
    pub def: Definition,
}

impl fmt::Display for InFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.file, self.def)
    }
}

/// The definition of a watch in a config file, which only the agent reads. `Debug` shows its place alone.
#[derive(Clone)]
pub struct WatchInFile {
    /// `FILE: watches[0]`
    pub place: String,
    /// What is there. A block of HCL is a list of one in it.
    pub params: Object<String, Value>,
}

impl fmt::Debug for WatchInFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.place)
    }
}

/// Takes the watches out of `map`, which is that of `file` and which [`keys::check`] has looked at.
pub(crate) fn take_watches(map: &mut Map, file: &str) -> Vec<WatchInFile> {
    let Some(Node::List(items)) = map.remove("watches") else {
        return Vec::new();
    };
    let all = items.into_iter().enumerate().map(|(i, node)| WatchInFile {
        place: format!("{file}: watches[{i}]"),
        params: match plain(node) {
            Value::Object(params) => params,
            _ => Object::new(),
        },
    });
    all.collect()
}

/// Takes the definitions out of `map`, which [`keys::check`] has looked at, in the order in which they
/// count: of two with the same ID the last one does (agent.md §6).
pub(crate) fn take(map: &mut Map) -> Result<Vec<Definition>, ConfigError> {
    let mut all = Vec::new();
    for (path, mut node) in entries(map, "services", "service") {
        let token = token(&path, &mut node)?;
        let mut body = service(&path, node)?;
        proxy_is_whole(&body)?;
        // Its checks are all in `Checks`.
        body.as_object_mut().map(|body| body.remove("Check"));
        let checks = body.get_mut("Checks").and_then(Value::as_array_mut);
        for check in checks.into_iter().flatten() {
            as_typed(&path, check)?;
        }
        let service: ServiceDefinition = typed(&path, body)?;
        all.push(ServiceDefinition { token, ..service }.into());
    }
    for (path, mut node) in entries(map, "checks", "check") {
        let token = token(&path, &mut node)?;
        let mut check = object(&path, node, &CHECK)?;
        let service_id = match check.remove("ServiceID") {
            Some(Value::String(id)) => id,
            _ => String::new(),
        };
        let mut check = Value::Object(check);
        as_typed(&path, &mut check)?;
        all.push(Definition::Check(Box::new(CheckDefinition {
            service_id,
            token,
            check: typed(&path, check)?,
        })));
    }
    Ok(all)
}

/// Those of the list `many` and then `one`, each with its path.
fn entries(map: &mut Map, many: &str, one: &str) -> Vec<(String, Node)> {
    let items = match map.remove(many) {
        Some(Node::List(items)) => items,
        _ => Vec::new(),
    };
    let items = items.into_iter().enumerate();
    let mut all: Vec<_> = items.map(|(i, n)| (format!("{many}[{i}]"), n)).collect();
    all.extend(map.remove(one).map(|n| (one.to_owned(), n)));
    all
}

/// Takes the token out of a definition.
fn token(path: &str, node: &mut Node) -> Result<String, ConfigError> {
    let Node::Map(map) = node else {
        return Ok(String::new());
    };
    let Some(key) = map.keys().find(|k| k.eq_ignore_ascii_case("token")) else {
        return Ok(String::new());
    };
    let key = key.clone();
    let mut token = map.remove(&key).unwrap_or(Node::Null);
    let path = format!("{path}.{key}");
    check_type(&path, Str, &mut token)?;
    if map.keys().any(|k| k.eq_ignore_ascii_case("token")) {
        return Err(twice(&path));
    }
    Ok(match token {
        Node::Str(token) => token.to_string(),
        _ => String::new(),
    })
}

/// Turns the durations of `check` into nanoseconds, as its type has them, and gives it what
/// one of a file has: a most for its output, and H2PING its TLS, unless the file turns it off (checks.md §5.4).
fn as_typed(path: &str, check: &mut Value) -> Result<(), ConfigError> {
    let durations = CHECK.iter().filter(|f| matches!(f.1, Of(Dur)));
    for Field(name, _) in durations {
        if let Some(value) = check.get_mut(*name) {
            let text = value.as_str().unwrap_or_default();
            let time = parse_duration(&format!("{path}.{name}"), text)?;
            *value = i64::try_from(time.as_nanos()).unwrap_or(i64::MAX).into();
        }
    }
    if let Value::Object(check) = check {
        // agent-operations.md §14: 0 is the number of the agent, none is not.
        let own = check.entry("OutputMaxSize");
        own.or_insert_with(|| CHECK_OUTPUT.into());
    }
    if let Value::Object(check) = check
        && check.get("H2PING").is_some_and(|ping| ping != "")
    {
        check.entry("H2PingUseTLS").or_insert(Value::Bool(true));
    }
    Ok(())
}

fn typed<T: DeserializeOwned>(path: &str, body: Value) -> Result<T, ConfigError> {
    // Without the text of the parser, which can quote a secret.
    let wrong = |_| ConfigError::Invalid(format!("{path}: a value has the wrong type"));
    serde_json::from_value(body).map_err(wrong)
}

/// `id` and `ID`: which one counts is not to be seen. unsu text
fn twice(path: &str) -> ConfigError {
    ConfigError::Invalid(format!("{path} is there twice"))
}

/// The services, and the name of each file with a `check` or `checks` beside them, which belong to the
/// agent, with this key.
pub type Services = (Vec<Value>, Vec<(String, &'static str)>);

/// The services in the files and directories `paths`, those of a file in the order `services`, then
/// `service`. All files are read, and a key that no service has is refused (cli.md §6.3).
///
/// # Errors
/// The first problem found, as [`ConfigError`].
pub fn services(paths: &[PathBuf]) -> Result<Services, ConfigError> {
    let mut maps = Vec::new();
    for path in paths {
        let files = if path.is_dir() {
            let files = dir_files(path)?.into_iter();
            files.filter(|p| format_of(p, None).is_some()).collect()
        } else {
            vec![path.clone()]
        };
        for path in files {
            // Before its name: a word such as `web` is told that there is no such file.
            std::fs::metadata(&path).map_err(|e| read_error(&path, e))?;
            let format = format_of(&path, None)
                .ok_or_else(|| ConfigError::UnknownExtension(path.clone()))?;
            let name = path.display().to_string();
            let text = read_text(&path)?;
            let map = match format {
                Format::Hcl => tree::parse_hcl(&text, &name)?,
                Format::Json => tree::parse_json_nulls(&text, &name)?,
            };
            maps.push((name, map));
        }
    }
    let (mut all, mut beside) = (Vec::new(), Vec::new());
    for (name, map) in maps {
        for key in ["check", "checks"] {
            let given = |(k, v): (&String, &Node)| k.eq_ignore_ascii_case(key) && !v.is_null();
            if map.iter().any(given) {
                beside.push((name.clone(), key));
            }
        }
        let of_file = in_file(map).map_err(|e| ConfigError::Key {
            source_name: name,
            error: Box::new(e),
        })?;
        for service in of_file {
            proxy_is_whole(&service)?;
            all.push(service);
        }
    }
    Ok((all, beside))
}

fn in_file(map: Map) -> Result<Vec<Value>, ConfigError> {
    // Only what is sent keeps its `null`s.
    let kept = map.into_iter().filter_map(|(key, node)| {
        let ours = ["service", "services"].contains(&&*key.to_ascii_lowercase());
        let node = if ours && !node.is_null() {
            Some(node)
        } else {
            node.settled()
        };
        Some((key, node?))
    });
    let mut map: Map = kept.collect();
    keys::check(&mut map, "", &mut Report::default())?;
    let all = entries(&mut map, "services", "service").into_iter();
    all.map(|(path, node)| service(&path, node)).collect()
}

/// The body for one service: `fixtures/cli/more/f12-services.txt`.
fn service(path: &str, node: Node) -> Result<Value, ConfigError> {
    let mut body = object(path, node, &SERVICE)?;
    let mut checks = match body.remove("Checks") {
        Some(Value::Array(checks)) => checks,
        _ => Vec::new(),
    };
    checks.extend(body.remove("Check"));
    body.entry("Weights")
        .or_insert_with(|| json!({"Passing": 1, "Warning": 1}));
    body.insert("Check".to_owned(), Value::Null);
    let checks = (!checks.is_empty()).then_some(checks);
    body.insert("Checks".to_owned(), json!(checks));
    Ok(Value::Object(body))
}

/// What the agent refuses in a service of the kind `connect-proxy`, before anything is sent (the two
/// recorded checks). It looks at all else itself.
fn proxy_is_whole(body: &Value) -> Result<(), ConfigError> {
    if body.get("Kind").and_then(Value::as_str) != Some("connect-proxy") {
        return Ok(());
    }
    let mut wrong = Vec::new();
    let no_port = |port: &Value| port.as_i64() == Some(0);
    if body.get("Port").is_none_or(no_port)
        && body.get("SocketPath").is_none()
        && body.get("Ports").is_none()
    {
        wrong.push("Port or SocketPath must be set for a connect-proxy");
    }
    let to = body
        .get("Proxy")
        .and_then(|p| p.get("DestinationServiceName"));
    if to.and_then(Value::as_str).unwrap_or_default().is_empty() {
        wrong.push("Proxy.DestinationServiceName must be non-empty for Connect proxy services");
    }
    if wrong.is_empty() {
        return Ok(());
    }
    let name = body.get("Name").and_then(Value::as_str).unwrap_or_default();
    let count = match wrong.len() {
        1 => "1 error".to_owned(),
        n => format!("{n} errors"),
    };
    Err(ConfigError::Invalid(format!(
        "service {}: {count} occurred:\n\t* {}\n\n",
        quote(name),
        wrong.join("\n\t* ")
    )))
}

fn members(path: &str, mut node: Node) -> Result<Map, ConfigError> {
    check_type(path, Ty::Obj, &mut node)?;
    Ok(match node {
        Node::Map(map) => map,
        _ => Map::new(),
    })
}

fn object(
    path: &str,
    node: Node,
    fields: &'static [Field],
) -> Result<Object<String, Value>, ConfigError> {
    let map = members(path, node)?;
    let mut out = Object::new();
    for (key, node) in map {
        if node.is_null() {
            continue;
        }
        let plain = key.replace('_', "").to_lowercase();
        let path = format!("{path}.{key}");
        let known = fields.iter().find(|f| f.0.to_lowercase() == plain);
        let Some(Field(name, shape)) = known else {
            return Err(ConfigError::UnknownKey(path));
        };
        let name = match *name {
            "ID" if std::ptr::eq(fields, CHECK.as_slice()) => "CheckID",
            "Args" => "ScriptArgs",
            name => name,
        };
        let Some(value) = value(&path, node, shape)? else {
            continue;
        };
        if out.insert(name.to_owned(), value).is_some() {
            return Err(twice(&path));
        }
    }
    if std::ptr::eq(fields, WEIGHTS.as_slice()) {
        // config.md §6. The agent would take 0 for what is missing (http-api.md §9.20).
        for name in ["Passing", "Warning"] {
            out.entry(name).or_insert_with(|| 1.into());
        }
    }
    Ok(out)
}

fn value(path: &str, mut node: Node, shape: &'static Shape) -> Result<Option<Value>, ConfigError> {
    let value = match shape {
        // Free in form: a `null` is sent as it stands.
        Of(ty @ (Obj | StrMap)) => {
            check_type(path, *ty, &mut node)?;
            plain(node)
        }
        Of(ty) => {
            let mut node = node.settled().unwrap_or(Node::Null);
            check_type(path, *ty, &mut node)?;
            plain(node)
        }
        One(fields) => Value::Object(object(path, node, fields)?),
        Many(fields) => {
            check_type(path, Ty::Objs, &mut node)?;
            let items = match node {
                Node::List(items) => items,
                _ => Vec::new(),
            };
            let items = items.into_iter().enumerate();
            let items = items.map(|(i, item)| object(&format!("{path}[{i}]"), item, fields));
            json!(items.collect::<Result<Vec<_>, _>>()?)
        }
        Named(_) | Lists => {
            let mut out = Object::new();
            for (name, mut node) in members(path, node)? {
                let path = format!("{path}.{name}");
                let value = if let Named(fields) = shape {
                    Value::Object(object(&path, node, fields)?)
                } else {
                    node = node.settled().unwrap_or(Node::Null);
                    check_type(&path, List, &mut node)?;
                    plain(node)
                };
                out.insert(name, value);
            }
            Value::Object(out)
        }
        // cli.md §6.3: a token in the file is not sent.
        Token => return check_type(path, Str, &mut node).map(|()| None),
        // ruling: M7-Q8. unsu text
        Enterprise if matches!(&node, Node::Str(s) if s.is_empty()) => return Ok(None),
        Enterprise => {
            return Err(ConfigError::Invalid(format!(
                "{} needs Consul Enterprise",
                path.replace('\n', "\\n")
            )));
        }
    };
    Ok(Some(value))
}

fn plain(node: Node) -> Value {
    match node {
        Node::Null => Value::Null,
        Node::Bool(b) => b.into(),
        Node::Int(i) => i.into(),
        Node::Float(f) => f.into(),
        Node::Str(s) => s.as_str().into(),
        Node::List(items) => items.into_iter().map(plain).collect(),
        Node::Map(map) => map.into_iter().map(|(k, v)| (k, plain(v))).collect(),
    }
}
