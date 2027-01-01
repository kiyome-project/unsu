//! `unsu snapshot decode` (agent-operations.md §2; ruling M13-Q11).

use std::ffi::OsString;
use std::fmt::Write as _;

use kiyome_codec::from_slice_partial;
use kiyome_snapshot::Record;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use unsu_structs::{
    CAConfiguration, CAConsulProviderState, ChunkingState, Coordinates, FederationStateRequest,
    IndexEntry, RegisterRequest, SystemMetadataEntry,
};

use crate::command::Run;
use crate::global::Env;
use crate::inspect::{Fault, LIMITS, each, quiet, structure, type_name, undecoded};
use crate::io::{Exit, Io, Stop};
use crate::snapshot::{one_file, open, read};

#[derive(clap::Args)]
#[command(
    after_help = "No server is asked, and nothing is shown of a file that is cut or damaged. Private keys, \
                  tokens and passwords are shown as `hidden`: who needs them has the file. So are the \
                  headers and the body of a check, and the user and the query of a URL. In free maps, such \
                  as the metadata or the config of a proxy or a CA, only what has the name of a secret is \
                  hidden, and the arguments of a script are shown as they are. KV entries, sessions and prepared queries come without what is in them, as with Consul; `inspect` \
                  shows the names of keys. Of a type that unsu does not know only the size is shown."
)]
pub(crate) struct Decode {
    #[arg(value_name = "FILE")]
    arguments: Vec<OsString>,
}

/// Why it ends early.
enum End {
    Fault(Fault),
    Stop(Stop),
}

impl From<Fault> for End {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

impl Run for Decode {
    #[expect(clippy::unused_async_trait_impl, reason = "it asks no agent")]
    async fn run(self, _: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let path = one_file(self.arguments)?;
        let (file, _) = open(&path)?;
        let failed = |why| Stop::Failed(format!("Error reading snapshot: {why}"));
        // Twice: whether the file is whole is known only at its end.
        let (meta, ()) = read(&file, LIMITS, |_| ()).map_err(failed)?;
        let head = serde_json::to_string(&meta).map_err(|e| failed(e.to_string()))?;
        io.out(line("SnapshotHeader", &head).as_bytes())?;
        let shown = read(&file, LIMITS, |state| {
            each(state, |record, _| {
                let data = data(record)?;
                let text = line(&type_name(record.kind), &data);
                io.out(text.as_bytes()).map_err(End::Stop)
            })
        });
        match shown.map_err(failed)?.1 {
            Ok(()) => Ok(Exit::Ok),
            Err(End::Fault(fault)) => Err(fault.stop(&file)),
            Err(End::Stop(stop)) => Err(stop),
        }
    }
}

/// A line of the output; `data` is JSON.
fn line(name: &str, data: &str) -> String {
    // As Go writes them; they stand in strings only.
    let data = data.replace('<', "\\u003c").replace('>', "\\u003e");
    let data = data.replace('&', "\\u0026");
    quiet(&format!("{{\"Data\":{data},\"Type\":\"{name}\"}}\n"))
}

/// What is shown of `record`, as JSON.
fn data(record: Record<'_>) -> Result<String, Fault> {
    // `decode.stdout`: these come empty, whatever is in them.
    let empty = match record.kind {
        2 => concat!(
            r#"{"Datacenter":"","Op":"","DirEnt":{"LockIndex":0,"Key":"","Flags":0,"#,
            r#""Value":null,"CreateIndex":0,"ModifyIndex":0},"Token":""}"#,
        ),
        3 => concat!(
            r#"{"Datacenter":"","Op":"","Session":{"ID":"","Name":"","Node":"","#,
            r#""LockDelay":0,"Behavior":"","TTL":"","NodeChecks":null,"ServiceChecks":null,"#,
            r#""CreateIndex":0,"ModifyIndex":0},"Token":""}"#,
        ),
        5 => r#"{"Datacenter":"","Op":"","ReapIndex":0,"Token":""}"#,
        7 => r#"{"Datacenter":"","Op":"","Query":null,"Token":""}"#,
        9 => concat!(
            r#"{"Datacenter":"","Config":{"CleanupDeadServers":false,"#,
            r#""LastContactThreshold":0,"MaxTrailingLogs":0,"MinQuorum":0,"#,
            r#""ServerStabilizationTime":0,"RedundancyZoneTag":"","#,
            r#""DisableUpgradeMigration":false,"UpgradeVersionTag":"","CreateIndex":0,"#,
            r#""ModifyIndex":0},"CAS":false,"Token":""}"#,
        ),
        13 => concat!(
            r#"{"Op":"","Datacenter":"","Index":0,"Roots":null,"Config":null,"#,
            r#""ProviderState":null,"Token":""}"#,
        ),
        _ => "",
    };
    if !empty.is_empty() {
        return Ok(empty.to_owned());
    }
    let mut data = match record.kind {
        0 => of::<RegisterRequest>(record)?,
        6 => of::<Coordinates>(record)?,
        14 => of::<CAConsulProviderState>(record)?,
        15 => {
            let mut config = of::<CAConfiguration>(record)?;
            if let Some(config) = config.as_object_mut() {
                // `decode.stdout` does not have it.
                config.remove("ClusterID");
            }
            config
        }
        16 => of::<IndexEntry>(record)?,
        29 => of::<ChunkingState>(record)?,
        30 => of::<FederationStateRequest>(record)?,
        31 => of::<SystemMetadataEntry>(record)?,
        // ruling: M13-Q11. unsu text
        _ => json!({ "Size": record.raw.len() }),
    };
    hide(&mut data, false);
    let mut text = String::new();
    write(&data, &mut text);
    Ok(text)
}

/// The value of `record`, which is a `T`.
fn of<T: DeserializeOwned + Serialize>(record: Record<'_>) -> Result<Value, Fault> {
    let wrong = |why: &str| Fault::Other(undecoded(Some(record.kind), why));
    let (value, _) = from_slice_partial::<T>(record.raw).map_err(|e| wrong(structure(&e)))?;
    // unsu text
    serde_json::to_value(&value).map_err(|_| wrong("it is no JSON"))
}

/// The ends of the names that hold a secret, in small letters and without `_`, `-` and an `s` at the end.
// ruling: M13-Q11, M13-Q11a
const SECRETS: [&str; 16] = [
    "token",
    "secret",
    "secretid",
    "secretkey",
    "accesskey",
    "apikey",
    "password",
    "passwd",
    "passphrase",
    "privatekey",
    "signingkey",
    "credential",
    "authorization",
    "cookie",
    "jwt",
    "bearer",
];

/// Whether all below `name` is hidden. The headers and the body of a check can hold a token under any
/// name; `Data` is a part of a write that was too large for one entry of the log.
fn is_secret(name: &str) -> bool {
    let plain = name.to_lowercase().replace(['_', '-'], "");
    let plain = plain.strip_suffix('s').unwrap_or(&plain);
    matches!(name, "Header" | "Body" | "Data") || SECRETS.iter().any(|s| plain.ends_with(s))
}

const HIDDEN: &str = "hidden";

/// Hides the secrets in `value`, and all of it if it is `secret` itself.
fn hide(value: &mut Value, secret: bool) {
    match value {
        Value::String(text) if secret && !text.is_empty() => HIDDEN.clone_into(text),
        Value::String(text) => {
            if let Some(shown) = without_url_secrets(text) {
                *text = shown;
            }
        }
        Value::Number(_) if secret => *value = Value::from(HIDDEN),
        Value::Array(all) => all.iter_mut().for_each(|v| hide(v, secret)),
        Value::Object(all) => {
            for (name, value) in all {
                // ruling: M13-Q11a: one looks for these in an archive.
                if name != "ScriptArgs" {
                    hide(value, secret || is_secret(name));
                }
            }
        }
        _ => {}
    }
}

/// `text` without the user, the values of the query and the fragment of each URL in it; `None` if it
/// has none. An output of a check can hold one amid other words.
fn without_url_secrets(text: &str) -> Option<String> {
    let (mut before, mut rest) = text.split_once("://")?;
    let scheme = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.');
    // A text that is a URL is one to its end, whatever stands in it.
    let whole = before.trim().chars().all(scheme);
    let mut out = String::new();
    loop {
        out.push_str(before);
        out.push_str("://");
        let ends = |c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>');
        let end = rest.find(ends).filter(|_| !whole);
        let (url, after) = rest.split_at(end.unwrap_or(rest.len()));
        out.push_str(&shown_url(url));
        let Some(next) = after.split_once("://") else {
            out.push_str(after);
            return Some(out);
        };
        (before, rest) = next;
    }
}

/// What is shown of a URL, without its scheme.
fn shown_url(url: &str) -> String {
    let (host, rest) = url.split_at(url.find(['/', '?', '#']).unwrap_or(url.len()));
    let (user, host) = host
        .rsplit_once('@')
        .map_or((false, host), |(_, h)| (true, h));
    let port = host.rsplit_once(':').map_or("", |(_, port)| port);
    if !port.ends_with(']') && !port.bytes().all(|b| b.is_ascii_digit()) {
        // No port: a password with a `/` in it, for instance.
        return HIDDEN.to_owned();
    }
    let mut out = if user {
        format!("{HIDDEN}@{host}")
    } else {
        host.to_owned()
    };
    let (rest, fragment) = rest.split_once('#').unwrap_or((rest, ""));
    let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
    out.push_str(path);
    for (i, pair) in query.split('&').enumerate().filter(|(_, p)| !p.is_empty()) {
        out.push(if i == 0 { '?' } else { '&' });
        if let Some((name, _)) = pair.split_once('=') {
            out.push_str(name);
            out.push('=');
        }
        out.push_str(HIDDEN);
    }
    if !fragment.is_empty() {
        out.push('#');
        out.push_str(HIDDEN);
    }
    out
}

/// The order of the names in `decode.stdout`. Those that are not recorded follow by name, and then
/// [`LAST`].
const ORDER: [&str; 53] = [
    "Key",
    "Value",
    "Provider",
    "Datacenter",
    "ID",
    "Op",
    "Node",
    "Segment",
    "Coord",
    "CheckID",
    "Name",
    "Status",
    "Notes",
    "Output",
    "ServiceID",
    "ServiceName",
    "ServiceTags",
    "Type",
    "Tags",
    "Address",
    "TaggedAddresses",
    "NodeMeta",
    "Meta",
    "Port",
    "Weights",
    "EnableTagOverride",
    "Proxy",
    "Connect",
    "Service",
    "Check",
    "Checks",
    "Locality",
    "SkipNodeUpdate",
    "Mode",
    "MeshGateway",
    "Expose",
    "Vec",
    "Error",
    "Adjustment",
    "Height",
    "Interval",
    "Timeout",
    "ExposedPort",
    "Definition",
    "HTTP",
    "PrivateKey",
    "RootCert",
    "IntermediateCert",
    "Config",
    "UpdatedAt",
    "PrimaryModifyIndex",
    "State",
    "ForceWithoutCrossSigning",
];
const LAST: [&str; 4] = ["PeerName", "Token", "CreateIndex", "ModifyIndex"];

/// Where `name` stands in its object.
fn place(name: &str, value: &Value) -> usize {
    // A service has its name there, a registration its service.
    let name = match name {
        "Service" if value.is_string() => "Name",
        name => name,
    };
    let first = ORDER.iter().position(|n| *n == name);
    let last = || LAST.iter().position(|n| *n == name);
    first.unwrap_or_else(|| ORDER.len() + last().map_or(0, |at| at + 1))
}

/// Writes `value` to `out` in the order and with the numbers of Consul.
fn write(value: &Value, out: &mut String) {
    match value {
        Value::Array(all) => {
            for (i, value) in all.iter().enumerate() {
                out.push(if i == 0 { '[' } else { ',' });
                write(value, out);
            }
            out.push_str(if all.is_empty() { "[]" } else { "]" });
        }
        Value::Object(all) => {
            let mut all: Vec<_> = all.iter().collect();
            all.sort_by_cached_key(|&(name, value)| (place(name, value), name));
            for (i, (name, value)) in all.iter().enumerate() {
                out.push(if i == 0 { '{' } else { ',' });
                let _ = write!(out, "{}:", Value::from(name.as_str()));
                write(value, out);
            }
            out.push_str(if all.is_empty() { "{}" } else { "}" });
        }
        // `decode.stdout`: `0.1` and `0.0000013991505896483913`, where `Value` writes an exponent. In
        // others an exponent is unsu's choice: `Display` would write up to 300 zeros.
        Value::Number(n) if n.is_f64() => {
            let _ = match n.as_f64() {
                Some(n) if n == 0.0 || (1e-6..1e21).contains(&n.abs()) => write!(out, "{n}"),
                _ => write!(out, "{n}"),
            };
        }
        other => {
            let _ = write!(out, "{other}");
        }
    }
}

#[cfg(test)]
mod tests;
