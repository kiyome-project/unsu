//! `unsu snapshot decode` (agent-operations.md §2; ruling M13-Q11).

use std::ffi::OsString;
use std::fmt::Write as _;

use kiyome_codec::{Options, from_slice_partial_with};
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
    after_help = "No server is asked, and nothing is shown of a file that is cut or damaged. Private \
                  keys, tokens and passwords are shown as `hidden`: who needs them has the file. So \
                  are the headers and the body of a check, and what follows the `?` of a URL, all of \
                  one with an `@`, and a text from the first URL in it on. In free maps, such as the \
                  metadata or the config of a proxy or a CA, only what has the name of a secret is \
                  hidden, and the arguments of a script are shown as they are. So a secret in the path \
                  of a URL, in `user:password@tcp(host)/db` or in a text without a URL is shown: read \
                  the output before you pass it on. KV entries, sessions and prepared queries come without what is in them, as with Consul; `inspect` shows \
                  the names of keys. Of a type that unsu does not know only the size is shown."
)]
pub(crate) struct Decode {
    #[arg(value_name = "FILE")]
    arguments: Vec<OsString>,
}

/// The most values of a record (unsu value): each takes up to some 700 bytes here, and one byte in the file.
const VALUES: u64 = 1_000_000;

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
    let mut limits = Options::default();
    limits.max_elements = Some(VALUES);
    let (value, _) =
        from_slice_partial_with::<T>(record.raw, limits).map_err(|e| wrong(structure(&e)))?;
    // unsu text
    serde_json::to_value(&value).map_err(|_| wrong("it is no JSON"))
}

/// What makes a name one of a secret wherever it stands in it, and [`ENDS`] at its end; see
/// [`is_secret`]. To hide too much does no harm.
// ruling: M13-Q11, M13-Q11a
const WORDS: [&str; 21] = [
    "token",
    "secret",
    "password",
    "passwd",
    "passphrase",
    "credential",
    "authorization",
    "cookie",
    "jwt",
    "bearer",
    "accesskey",
    "apikey",
    "clientkey",
    "encryptkey",
    "encryptionkey",
    "gossipkey",
    "hmackey",
    "privatekey",
    "serverkey",
    "signingkey",
    "tlskey",
];
/// Too short to stand anywhere.
const ENDS: [&str; 4] = ["pass", "pwd", "pw", "psk"];

/// Whether all below `name` is hidden. The headers and the body of a check can hold a token under any
/// name; `Data` is a part of a write that was too large for one entry of the log.
pub(crate) fn is_secret(name: &str) -> bool {
    let plain = name.chars().filter(|c| c.is_alphanumeric());
    let plain = plain.collect::<String>().to_lowercase();
    matches!(name, "Header" | "Body" | "Data")
        || WORDS.iter().any(|w| plain.contains(w))
        || ENDS.iter().any(|w| plain.ends_with(w))
}

/// Whether `text` holds a private key as PEM, also within another form such as JSON.
pub(crate) fn has_key(text: &str) -> bool {
    text.contains("PRIVATE KEY")
}

pub(crate) const HIDDEN: &str = "hidden";

/// Hides the secrets in `value`, and all of it if it is `secret` itself.
pub(crate) fn hide(value: &mut Value, secret: bool) {
    match value {
        Value::String(text) if (secret && !text.is_empty()) || has_key(text) => {
            HIDDEN.clone_into(text);
        }
        Value::String(text) => {
            if let Some(shown) = without_url_secrets(text) {
                *text = shown;
            }
        }
        Value::Number(_) if secret => *value = Value::from(HIDDEN),
        Value::Array(all) => all.iter_mut().for_each(|v| hide(v, secret)),
        Value::Object(all) => {
            for (name, value) in all {
                if let ("ScriptArgs", Value::Array(all)) = (&**name, &mut *value) {
                    // ruling: M13-Q11a: one looks for these in an archive.
                    for value in all {
                        if value.as_str().is_some_and(has_key) {
                            *value = Value::from(HIDDEN);
                        }
                    }
                } else {
                    hide(value, secret || is_secret(name));
                }
            }
        }
        _ => {}
    }
}

/// `text` with `hidden` for what can hold a secret in a URL; `None` if it has none. Of a URL that is the
/// whole value all goes if it has an `@`, and else what follows the first `?` or `#`. Amid other words,
/// as in the output of a check, nobody can tell where a wrong one ends: all goes to the end.
// ruling: M13-Q11c
fn without_url_secrets(text: &str) -> Option<String> {
    let (before, url) = text.split_once("://")?;
    let scheme = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.');
    let whole =
        before.chars().all(scheme) && !url.contains(|c: char| c.is_whitespace() || c == '@');
    let shown = match url.find(['?', '#']) {
        _ if !whole => 0,
        Some(at) => at + 1,
        None => url.len(),
    };
    let hidden = if shown < url.len() { HIDDEN } else { "" };
    Some(format!("{before}://{}{hidden}", url.get(..shown)?))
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
