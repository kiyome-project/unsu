//! `unsu kv` (cli.md §6.4; rulings M7-Q12, Q15 to Q18, Q20 and Q38).

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};

use clap::ArgAction;
use kiyome_http::gojson::{ERR_EMPTY, ERR_EOF, Node, decode, fold_eq, older, value_unmarshal};
use serde::Serialize;
use serde::de::IgnoredAny;
use serde_json::ser::PrettyFormatter;
use unsu_api::{Client, KvDelete, KvPut, check_key, escape, os_text};
use unsu_structs::go::Bytes;
use unsu_structs::{DirEntry, base64, unprintable};

use crate::command::Run;
use crate::flags::{go_bool, go_uint};
use crate::global::{Connection, Env, enterprise};
use crate::io::{DONE, Exit, Io, Stop};

/// The flags of all these commands.
#[derive(clap::Args)]
struct Common {
    #[command(flatten)]
    connection: Connection,
    #[arg(long, hide = true)]
    namespace: Option<String>,
    #[arg(long, hide = true)]
    partition: Option<String>,
}

#[derive(clap::Args)]
#[command(
    after_help = "A value comes out as it is stored, with a newline behind it. Use -base64 for values \
                  that are no text."
)]
#[expect(clippy::struct_excessive_bools, reason = "each is a flag")]
pub(crate) struct Get {
    #[command(flatten)]
    common: Common,
    /// Encode the values with Base64
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    base64: bool,
    /// Show the flags, the session and the indexes too
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    detailed: bool,
    /// List keys without their values, each cut behind the next -separator
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    keys: bool,
    /// Show every key that begins with this text; with -keys their whole names
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    recurse: bool,
    /// Where -keys cuts; empty for whole names
    #[arg(long, value_name = "TEXT", default_value = "/")]
    separator: String,
    #[arg(value_name = "KEY_OR_PREFIX")]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
#[expect(clippy::struct_excessive_bools, reason = "each is a flag")]
pub(crate) struct Put {
    #[command(flatten)]
    common: Common,
    /// Take the lock of the key for -session
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    acquire: bool,
    /// DATA is Base64: store what it encodes; nothing is written if it is wrong
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    base64: bool,
    /// Write only if the key still has the index -modify-index; not with -acquire or -release
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    cas: bool,
    /// A number to store beside the value
    #[arg(long, value_name = "NUMBER", default_value = "0", value_parser = go_uint)]
    flags: u64,
    /// The index for -cas; 0, as without this flag, means that there is no such key yet
    #[arg(long, value_name = "INDEX", value_parser = go_uint)]
    modify_index: Option<u64>,
    /// Give the lock of the key back that -session holds
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    release: bool,
    /// The ID of the session for -acquire and -release
    #[arg(long, value_name = "ID")]
    session: Option<String>,
    /// The key, then its value: the text itself, `@path` for a file or `-` for standard input. Every
    /// user of this host can read a command line: give a secret by one of the last two, and a value
    /// that begins with `@`, or is just `-`, by standard input. Without DATA the value is empty
    #[arg(value_name = "KEY [DATA]")]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
pub(crate) struct Delete {
    #[command(flatten)]
    common: Common,
    /// Delete only if the key still has the index -modify-index
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    cas: bool,
    /// The index for -cas
    #[arg(long, value_name = "INDEX", value_parser = go_uint)]
    modify_index: Option<u64>,
    /// Delete every key that begins with this text: `a` means `a/b` and `ab` too. `/` means all
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    recurse: bool,
    #[arg(value_name = "KEY_OR_PREFIX")]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
#[command(
    after_help = "Keys that `kv import` cannot write are named on standard error; they stand in the \
                  JSON all the same."
)]
pub(crate) struct Export {
    #[command(flatten)]
    common: Common,
    /// What the keys begin with; all keys without it
    #[arg(value_name = "PREFIX")]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
#[command(after_help = "All of DATA is checked before the first key is written.")]
pub(crate) struct Import {
    #[command(flatten)]
    common: Common,
    /// Put this in front of each key, with one slash between them
    #[arg(long, value_name = "TEXT", default_value = "")]
    prefix: String,
    /// What `kv export` wrote: the text itself, `@path` for a file or `-` for standard input
    #[arg(value_name = "DATA")]
    arguments: Vec<OsString>,
}

impl Common {
    fn client(&self, env: Env<'_>, io: &mut Io<'_>) -> Result<Client, Stop> {
        enterprise("namespace", self.namespace.as_deref())?;
        enterprise("partition", self.partition.as_deref())?;
        self.connection.client(env, io)
    }

    fn dc(&self) -> Option<String> {
        self.connection.query().dc
    }
}

impl Run for Get {
    async fn run(mut self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.common.client(env, io)?;
        let key = one_key(std::mem::take(&mut self.arguments))?.unwrap_or_default();
        let query = self.common.connection.query();
        let failed = |e| failed(format!("Error querying Consul agent: {e}"));
        let mut out = Vec::new();
        if self.keys {
            // `fixtures/cli/more/f9-get.txt`
            let separator = if self.recurse { "" } else { &self.separator };
            let found = client.kv_keys(&key, separator, &query).await;
            for key in found.map_err(failed)?.unwrap_or_default().1 {
                line(&mut out, &[key.as_bytes()]);
            }
        } else if self.recurse {
            let found = client.kv_list(&key, &query).await;
            let found = found.map_err(failed)?.unwrap_or_default().1;
            for (at, entry) in found.iter().enumerate() {
                if !self.detailed {
                    let value = self.value(entry)?;
                    line(&mut out, &[entry.key.as_bytes(), b":", &value]);
                    continue;
                }
                if at > 0 {
                    line(&mut out, &[]);
                }
                self.details(entry, &mut out)?;
            }
        } else {
            if shown(&key).is_empty() {
                return Err(no_key());
            }
            let Some((_, entry)) = client.kv_get(&key, &query).await.map_err(failed)? else {
                return Err(Stop::Failed(format!(
                    "Error! No key exists at: {}",
                    one_line(shown(&key))
                )));
            };
            if self.detailed {
                self.details(&entry, &mut out)?;
            } else {
                line(&mut out, &[&self.value(&entry)?]);
            }
        }
        io.out(&out)?;
        Ok(Exit::Ok)
    }
}

impl Get {
    /// The bytes as they are stored (ruling M7-Q16), or their Base64.
    fn value(&self, entry: &DirEntry) -> Result<Vec<u8>, Stop> {
        let value = entry.value.clone().unwrap_or_default();
        if !self.base64 {
            return Ok(value.0);
        }
        let quoted = serde_json::to_vec(&value).map_err(unwritable)?;
        Ok(quoted.into_iter().filter(|b| *b != b'"').collect())
    }

    /// `kv-get-detailed`
    fn details(&self, entry: &DirEntry, out: &mut Vec<u8>) -> Result<(), Stop> {
        let session = match &*entry.session {
            "" => "-",
            session => session,
        };
        for (name, value) in [
            ("CreateIndex", entry.create_index.to_string()),
            ("Flags", entry.flags.to_string()),
            ("Key", entry.key.clone()),
            ("LockIndex", entry.lock_index.to_string()),
            ("ModifyIndex", entry.modify_index.to_string()),
            ("Session", session.to_owned()),
        ] {
            line(out, &[format!("{name:<17}{value}").as_bytes()]);
        }
        let value = self.value(entry)?;
        if value.is_empty() {
            line(out, &[b"Value"]);
        } else {
            line(out, &[format!("{:<17}", "Value").as_bytes(), &value]);
        }
        Ok(())
    }
}

impl Run for Put {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.common.client(env, io)?;
        let given = self.arguments.len();
        let mut arguments = self.arguments.into_iter();
        let Some(key) = arguments.next() else {
            return Err(no_key());
        };
        let key = text(key)?;
        let session = self.session.filter(|s| !s.is_empty());
        let mut how = KvPut {
            flags: self.flags,
            dc: self.common.dc(),
            ..KvPut::default()
        };
        if given > 2 {
            return Err(Stop::Failed(format!(
                "Error! Too many arguments (expected 1 or 2, got {given})"
            )));
        }
        if self.acquire && self.release {
            // ruling: M7-Q17. unsu text
            let why = "Error! Cannot specify both -acquire and -release";
            return Err(Stop::Failed(why.to_owned()));
        }
        if self.cas && (self.acquire || self.release) {
            // ruling: M7-Q17. unsu text: Consul takes no lock then, and says `Success!`.
            let why = "Error! Cannot specify -cas with -acquire or -release";
            return Err(Stop::Failed(why.to_owned()));
        }
        if self.modify_index.is_some() && !self.cas {
            // ruling: M7-Q17: Consul writes without a condition then.
            return Err(Stop::Failed(INDEX_ALONE.to_owned()));
        }
        if (self.acquire || self.release) && session.is_none() {
            let why = "Error! Missing -session (required with -acquire and -release)";
            return Err(Stop::Failed(why.to_owned()));
        }
        let mut value = match arguments.next() {
            Some(data) => read_data(data, io)?,
            None => Vec::new(),
        };
        if self.base64 {
            // ruling: M7-Q17: nothing is written then.
            value = base64(&value).map_err(|at| {
                Stop::Failed(format!(
                    "Error! Cannot base 64 decode data: illegal base64 data at input byte {at}"
                ))
            })?;
        }
        let name = one_line(&key);
        // What is sent, how it is told, and what a refusal means.
        let (what, done, refused) = if self.cas {
            let index = self.modify_index.unwrap_or_default();
            how.cas = Some(index);
            let refused = if index == 0 {
                "CAS performed with index=0 and key already exists."
            } else {
                "CAS failed"
            };
            (
                format!("Error! Did not write to {name}"),
                format!("Success! Data written to: {key}"),
                format!("Error! Did not write to {name}: {refused}"),
            )
        } else {
            let (done, refused) = if self.acquire {
                how.acquire = session;
                (
                    "Success! Lock acquired on",
                    "Error! Did not acquire lock".to_owned(),
                )
            } else if self.release {
                how.release = session;
                (
                    "Success! Lock released on",
                    "Error! Did not release lock".to_owned(),
                )
            } else {
                // unsu text
                let refused = format!("Error! Did not write to {name}: {REFUSED}");
                ("Success! Data written to", refused)
            };
            (
                "Error! Failed writing data".to_owned(),
                format!("{done}: {key}"),
                refused,
            )
        };
        let written = client.kv_put(&key, value, how).await;
        if !written.map_err(|e| Stop::write(&what, &e))? {
            return Err(Stop::Failed(refused));
        }
        io.written(&done, DONE);
        Ok(Exit::Ok)
    }
}

impl Run for Delete {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.common.client(env, io)?;
        let key = one_key(self.arguments)?.unwrap_or_default();
        let shown = shown(&key);
        let name = one_line(shown);
        if self.recurse && key.is_empty() {
            // ruling: M7-Q38. unsu text: `-recurse "$X"` with an empty variable must not do it.
            return Err(Stop::Failed(
                "Error! Missing KEY argument: -recurse would delete every key. If you mean that, \
                 give / as the key"
                    .to_owned(),
            ));
        }
        if !self.recurse && shown.is_empty() {
            return Err(no_key());
        }
        // `fixtures/cli/more/f8-delete.txt`
        let why = match (self.cas, self.modify_index) {
            (true, _) if self.recurse => "Cannot specify both -cas and -recurse!",
            (true, None | Some(0)) => {
                "Cannot delete a key that does not exist. Provide a -modify-index greater than \
                 than 0."
            }
            (false, Some(_)) => INDEX_ALONE,
            _ => "",
        };
        if !why.is_empty() {
            return Err(Stop::Failed(why.to_owned()));
        }
        let how = KvDelete {
            recurse: self.recurse,
            cas: self.modify_index,
            dc: self.common.dc(),
        };
        let what = if self.recurse {
            format!("Error! Did not delete prefix {name}")
        } else {
            format!("Error! Did not delete key {name}")
        };
        let deleted = client.kv_delete(&key, how).await;
        let deleted = deleted.map_err(|e| {
            if self.recurse || self.cas {
                Stop::write(&what, &e)
            } else {
                Stop::write(&format!("Error deleting key {name}"), &e)
            }
        })?;
        if !deleted {
            let why = if self.cas { "CAS failed" } else { REFUSED };
            return Err(Stop::Failed(format!("{what}: {why}")));
        }
        let done = if self.recurse {
            "Success! Deleted keys with prefix"
        } else {
            "Success! Deleted key"
        };
        io.written(&format!("{done}: {shown}"), DONE);
        Ok(Exit::Ok)
    }
}

impl Run for Export {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.common.client(env, io)?;
        let prefix = one_key(self.arguments)?.unwrap_or_default();
        let found = client
            .kv_list(&prefix, &self.common.connection.query())
            .await;
        // cli.md §4.1
        let found = found.map_err(|e| failed(format!("Error querying Consul agent: {e}")))?;
        let found = found.unwrap_or_default().1;
        for DirEntry { key, .. } in &found {
            // unsu text
            let why = if check_key(key).is_err() || key.contains(unprintable) {
                "`kv import` and `kv put` cannot write this key"
            } else if key.contains(char::REPLACEMENT_CHARACTER) {
                "this key may hold bytes that are no UTF-8, which JSON cannot show"
            } else {
                continue;
            };
            io.err(&format!("{why}: {}", escape(key)));
        }
        io.out(&exported(&found)?)?;
        Ok(Exit::Ok)
    }
}

impl Run for Import {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.common.client(env, io)?;
        let given = self.arguments.len();
        let mut arguments = self.arguments.into_iter();
        let data = match (arguments.next(), given) {
            (Some(data), 1) => read_data(data, io)?,
            (None, _) => {
                return Err(Stop::Failed("Error! Missing DATA argument".to_owned()));
            }
            _ => {
                return Err(Stop::Failed(format!(
                    "Error! Too many arguments (expected 1, got {given})"
                )));
            }
        };
        let entries = read_entries(&data, &self.prefix)?;
        let all = entries.len();
        for (done, entry) in entries.into_iter().enumerate() {
            let key = entry.key;
            let how = KvPut {
                flags: entry.flags,
                dc: self.common.dc(),
                ..KvPut::default()
            };
            // ruling: M7-Q20. unsu text
            let count = |done| format!("{done} of {all} entries were imported");
            let name = one_line(&key);
            let stopped = || format!("stopped at {name}: {}", count(done));
            let what = format!("Error! Failed writing data for key {name}");
            match client.kv_put(&key, entry.value, how).await {
                // It goes on although nobody reads this (ruling M7-Q15).
                Ok(true) => io.written(&format!("Imported: {}", escape(&key)), &count(done + 1)),
                Ok(false) => {
                    let why = format!("{what}: {REFUSED}\n{}", stopped());
                    return Err(Stop::Failed(why));
                }
                Err(e) => return Err(Stop::write_and(&what, &e, &stopped())),
            }
        }
        Ok(Exit::Ok)
    }
}

/// Why a write without a condition did not happen: no recording has such an answer. unsu text
const REFUSED: &str = "the server refused";

/// `fixtures/cli/more/f8-delete.txt`
const INDEX_ALONE: &str = "Cannot specify -modify-index without -cas!";

fn failed(why: String) -> Stop {
    Stop::Failed(why)
}

fn no_key() -> Stop {
    failed("Error! Missing KEY argument".to_owned())
}

// unsu text
#[expect(clippy::needless_pass_by_value, reason = "for `map_err`")]
fn unwritable(e: serde_json::Error) -> Stop {
    failed(format!("the JSON cannot be written: {e}"))
}

/// ruling: M7-Q18
fn text(key: OsString) -> Result<String, Stop> {
    // unsu text
    key.into_string()
        .map_err(|_| failed("the key is no UTF-8 text".to_owned()))
}

/// The one key or prefix of `get`, `delete` and `export`.
fn one_key(arguments: Vec<OsString>) -> Result<Option<String>, Stop> {
    let given = arguments.len();
    if given > 1 {
        // cli.md §4
        return Err(failed(format!(
            "Too many arguments (expected 1, got {given})"
        )));
    }
    arguments.into_iter().next().map(text).transpose()
}

/// `key` without the slash that `get` and `delete` cut, as the texts show it
/// (`fixtures/cli/more/f8-keys.txt`). [`Client`] cuts it itself.
fn shown(key: &str) -> &str {
    key.strip_prefix('/').unwrap_or(key)
}

/// `key` for an error: a line of its own would look like one of ours. [`Io::err`] escapes the rest but
/// tabs, which stay as recorded (`fixtures/cli/more/f8-keys.txt`).
fn one_line(key: &str) -> String {
    key.replace('\n', "\\n")
}

fn line(out: &mut Vec<u8>, parts: &[&[u8]]) {
    for part in parts {
        out.extend_from_slice(part);
    }
    out.push(b'\n');
}

/// DATA: itself, `@path` or `-` (cli.md §6.4).
fn read_data(data: OsString, io: &mut Io<'_>) -> Result<Vec<u8>, Stop> {
    if data == "-" {
        let mut all = Vec::new();
        // unsu text
        let read = io.stdin.read_to_end(&mut all);
        read.map_err(|e| failed(format!("Error! Failed to read stdin: {}", os_text(&e))))?;
        return Ok(all);
    }
    let Some(path) = data.as_bytes().strip_prefix(b"@") else {
        return Ok(data.into_vec());
    };
    let path = OsStr::from_bytes(path);
    std::fs::read(path).map_err(|e| {
        let (path, why) = (path.display(), os_text(&e));
        failed(format!("Error! Failed to read file: open {path}: {why}"))
    })
}

/// The JSON of `kv export` (`kv-export`).
fn exported(found: &[DirEntry]) -> Result<Vec<u8>, Stop> {
    #[derive(Serialize)]
    struct Line<'a> {
        key: &'a str,
        flags: u64,
        value: Bytes,
    }
    let lines = found.iter().map(|entry| Line {
        key: &entry.key,
        flags: entry.flags,
        value: entry.value.clone().unwrap_or_default(),
    });
    let mut out = Vec::new();
    let format = PrettyFormatter::with_indent(b"\t");
    let mut json = serde_json::Serializer::with_formatter(&mut out, format);
    serde::Serializer::collect_seq(&mut json, lines).map_err(unwritable)?;
    out.push(b'\n');
    // `fixtures/cli/more/f17-export.txt`. These stand in the keys only.
    let mut out = String::from_utf8_lossy(&out).into_owned();
    for (c, escaped) in [
        ('<', "\\u003c"),
        ('>', "\\u003e"),
        ('&', "\\u0026"),
        ('\u{2028}', "\\u2028"),
        ('\u{2029}', "\\u2029"),
    ] {
        out = out.replace(c, escaped);
    }
    Ok(out.into_bytes())
}

/// What `kv import` writes for one key.
struct Entry {
    key: String,
    flags: u64,
    value: Vec<u8>,
}

/// The entries in `data`, all of them checked (ruling M7-Q20), with `prefix` in front of the keys.
fn read_entries(data: &[u8], prefix: &str) -> Result<Vec<Entry>, Stop> {
    let wrong = |why: &str| failed(format!("Cannot unmarshal data: {why}"));
    // unsu text: Go would write a key with U+FFFD in it.
    std::str::from_utf8(data).map_err(|_| wrong("it is no UTF-8 text"))?;
    let all = decode(data).map_err(|why| match &*why {
        ERR_EMPTY | ERR_EOF => wrong("unexpected end of JSON input"),
        why => wrong(why),
    })?;
    // `decode` does not look at what stands behind the value.
    let mut values = serde_json::Deserializer::from_slice(data).into_iter::<IgnoredAny>();
    if let Some(Err(e)) = values.next() {
        return Err(wrong(&e.to_string()));
    }
    let rest = data.get(values.byte_offset()..).unwrap_or_default();
    let rest = String::from_utf8_lossy(rest);
    if let Some(c) = rest
        .trim_start_matches([' ', '\t', '\r', '\n'])
        .chars()
        .next()
    {
        return Err(wrong(&format!(
            "invalid character '{c}' after top-level value"
        )));
    }
    let all = match all {
        Node::Null => Vec::new(),
        Node::Array(all) => all,
        // `fixtures/cli/more/f9-import.txt`
        other => return Err(wrong(&value_unmarshal(other.kind(), "[]*impexp.Entry"))),
    };
    let entries = all.into_iter().map(|node| match node {
        Node::Object(fields) => read_entry(fields, prefix),
        other => Err(wrong(&value_unmarshal(other.kind(), "impexp.Entry"))),
    });
    entries.collect()
}

fn read_entry(fields: Vec<(String, Node)>, prefix: &str) -> Result<Entry, Stop> {
    let (mut key, mut value, mut namespace) = (String::new(), String::new(), String::new());
    let mut flags = 0;
    for (name, node) in fields {
        let text = match () {
            () if fold_eq(&name, "key") => Some(&mut key),
            () if fold_eq(&name, "value") => Some(&mut value),
            () if fold_eq(&name, "namespace") => Some(&mut namespace),
            () => None,
        };
        let go_type = if text.is_some() { "string" } else { "uint64" };
        if text.is_none() && !fold_eq(&name, "flags") {
            continue;
        }
        let name = name.to_lowercase();
        older::check_scalar(&node, "Entry", &name, go_type)
            .map_err(|why| failed(format!("Cannot unmarshal data: {why}")))?;
        match (text, node) {
            (Some(text), Node::String(given)) => *text = given,
            (None, Node::Number(number)) => flags = number.parse().unwrap_or_default(),
            // `null` leaves what is there.
            _ => {}
        }
    }
    if key.is_empty() {
        // The server's own text. With the prefix all of them would be the same key.
        let why = "Error! Failed writing data for key : Missing key name";
        return Err(failed(why.to_owned()));
    }
    if !prefix.is_empty() {
        // One slash in any case; one behind the key is part of it.
        let (prefix, rest) = (prefix.trim_end_matches('/'), key.trim_start_matches('/'));
        key = format!("{prefix}/{rest}");
    }
    let name = one_line(&key);
    if !namespace.is_empty() {
        // ruling: M7-Q8. unsu text
        let why = format!("the namespace of key {name} needs Consul Enterprise");
        return Err(failed(why));
    }
    check_key(&key)
        .map_err(|e| failed(format!("Error! Failed writing data for key {name}: {e}")))?;
    let value = base64(value.as_bytes()).map_err(|at| {
        failed(format!(
            "Error base 64 decoding value for key {name}: illegal base64 data at input byte {at}"
        ))
    })?;
    Ok(Entry { key, flags, value })
}

#[cfg(test)]
mod tests;
