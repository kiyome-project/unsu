//! `unsu snapshot inspect` (cli.md §6.8; ruling M7-Q27).

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use clap::ArgAction;
use kiyome_codec::{Error as CodecError, from_slice_partial};
use kiyome_snapshot::{Limits, RecordReader, StateBin, StateBinError};
use serde::{Deserialize, Serialize};

use crate::command::Run;
use crate::flags::{go_bool, go_int};
use crate::global::Env;
use crate::io::{Exit, Io, Stop, go_json};
use crate::snapshot::{one_file, open, read};
use crate::table::spaced;

#[derive(clap::Args)]
#[command(
    after_help = "No server is asked. FILE is read as a whole, and nothing is shown if it is cut or damaged. \
                  With -kvdetails the output holds names of keys, but never a value. By default keys count \
                  together that are the same as far as the second `/`."
)]
pub(crate) struct Inspect {
    /// `pretty`, or `json` for programs
    #[arg(long, value_name = "FORMAT", default_value = "pretty")]
    format: String,
    /// With -kvdetails: how many parts of a key, between its slashes, count; 0 puts all keys together
    #[arg(long, value_name = "PARTS", default_value = "2", value_parser = go_int)]
    kvdepth: i64,
    /// Show the space that the keys take, too
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    kvdetails: bool,
    /// With -kvdetails: only keys that begin with this
    #[arg(long, value_name = "PREFIX", default_value = "")]
    kvfilter: String,
    #[arg(value_name = "FILE")]
    arguments: Vec<OsString>,
}

/// `state.bin`: the size that no state of unsu exceeds, as `STATE_CEILING` of unsu-fsm.
const LIMITS: Limits = Limits {
    state_bin: 16 << 30,
    ..Limits::DEFAULT
};

/// The largest record: the reader holds one in up to twice its size.
const RECORD: u64 = 64 << 20;

/// What the names of the keys may take in memory, with [`NAME`] for each beside its text.
const NAMES: usize = 64 << 20;
const NAME: usize = 64;

/// The names of the types (`snapshot.md` §5, `fixtures/cli/more/f15-inspect.txt`).
const TYPES: [&str; 45] = [
    "Register",
    "Deregister",
    "KVS",
    "Session",
    "ACL",
    "Tombstone",
    "CoordinateBatchUpdate",
    "PreparedQuery",
    "Txn",
    "Autopilot",
    "Area",
    "ACLBootstrap",
    "Intention",
    "ConnectCA",
    "ConnectCAProviderState",
    "ConnectCAConfig",
    "Index",
    "ACLToken",
    "ACLTokenDelete",
    "ACLPolicy",
    "ACLPolicyDelete",
    "ConnectCALeaf",
    "ConfigEntry",
    "ACLRole",
    "ACLRoleDelete",
    "ACLBindingRule",
    "ACLBindingRuleDelete",
    "ACLAuthMethod",
    "ACLAuthMethodDelete",
    "ChunkingState",
    "FederationState",
    "SystemMetadata",
    "ServiceVirtualIP",
    "FreeVirtualIP",
    "KindServiceName",
    "Peering",
    "PeeringDelete",
    "",
    "PeeringTrustBundle",
    "PeeringTrustBundleDelete",
    "PeeringSecret",
    "RaftLogVerifierCheckpoint",
    "Resource",
    "UpdateManualVirtualIPRequestType",
    "Census",
];

const KVS: u8 = 2;

fn type_name(kind: u8) -> String {
    let name = TYPES.get(usize::from(kind)).filter(|name| !name.is_empty());
    name.map_or_else(|| format!("Unknown({kind})"), |&name| name.to_owned())
}

impl Run for Inspect {
    #[expect(clippy::unused_async_trait_impl, reason = "it asks no agent")]
    async fn run(self, _: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let path = one_file(self.arguments)?;
        if path.is_dir() {
            let path = path.display();
            return Err(Stop::Failed(format!(
                "Error reading snapshot: failed to decompress snapshot: read {path}: is a directory"
            )));
        }
        let json = match &*self.format {
            "pretty" => false,
            "json" => true,
            other => {
                return Err(Stop::Failed(format!(
                    "Error outputting enhanced snapshot data: Unknown format: {other}"
                )));
            }
        };
        let keys = if self.kvdetails {
            // unsu text: Consul crashes.
            let depth = usize::try_from(self.kvdepth)
                .map_err(|_| Stop::Failed("-kvdepth must not be below 0".to_owned()))?;
            let filter = self.kvfilter;
            Some(Keys { depth, filter })
        } else {
            None
        };
        let info = inspect(&path, keys.as_ref())?;
        let out = if json {
            // Go leaves these as they are, but some terminals obey them.
            let text = go_json(&info, b"   ")?;
            let mut out = String::new();
            for c in String::from_utf8_lossy(&text).chars() {
                if c.is_control() && c != '\n' {
                    let _ = write!(out, "\\u{:04x}", u32::from(c));
                } else {
                    out.push(c);
                }
            }
            out
        } else {
            info.pretty()
        };
        io.out(out.as_bytes())?;
        Ok(Exit::Ok)
    }
}

/// Which keys `-kvdetails` shows, and how much of them.
struct Keys {
    depth: usize,
    filter: String,
}

impl Keys {
    /// What `key` counts for.
    fn name<'a>(&self, key: &'a str) -> Option<&'a str> {
        if !key.starts_with(&self.filter) {
            return None;
        }
        let Some(nth) = self.depth.checked_sub(1) else {
            return Some("");
        };
        let end = key.match_indices('/').nth(nth).map(|(at, _)| at);
        end.map_or(Some(key), |at| key.get(..at))
    }
}

/// The JSON of Consul (golden file `snapshot-inspect-json.stdout`).
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Info {
    meta: Meta,
    stats: Vec<Stat>,
    #[serde(rename = "StatsKV")]
    stats_kv: Option<Vec<Stat>>,
    total_size: u64,
    #[serde(rename = "TotalSizeKV")]
    total_size_kv: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Meta {
    #[serde(rename = "ID")]
    id: String,
    size: u64,
    index: u64,
    term: u64,
    version: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Stat {
    name: String,
    sum: u64,
    count: u64,
}

/// The records of one name.
#[derive(Default)]
struct Sum {
    bytes: u64,
    count: u64,
}

impl Sum {
    fn add(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_add(bytes);
        self.count = self.count.saturating_add(1);
    }
}

#[derive(Default)]
struct Counts {
    types: BTreeMap<u8, Sum>,
    keys: BTreeMap<String, Sum>,
}

/// Why the records of a whole archive cannot be counted.
enum Fault {
    /// The record whose type byte is at `offset` is none.
    Record {
        offset: usize,
        why: String,
    },
    Other(String),
}

fn inspect(path: &Path, keys: Option<&Keys>) -> Result<Info, Stop> {
    let (file, _) = open(path)?;
    let whole = read(&file, LIMITS, |state| count(state, keys));
    let (meta, counts) =
        whole.map_err(|why| Stop::Failed(format!("Error reading snapshot: {why}")))?;
    let counts = counts.map_err(|fault| {
        let why = match fault {
            Fault::Record { offset, why } => undecoded(kind_at(&file, offset), &why),
            Fault::Other(why) => why,
        };
        Stop::Failed(format!("Error extracting snapshot data: {why}"))
    })?;
    let types = counts.types.into_iter();
    let (stats, total_size) = stats(types.map(|(kind, sum)| (type_name(kind), sum)));
    let (stats_kv, total_size_kv) = self::stats(counts.keys);
    Ok(Info {
        meta: Meta {
            id: meta.id,
            size: meta.size,
            index: meta.index,
            term: meta.term,
            version: meta.version,
        },
        stats,
        stats_kv: Some(stats_kv).filter(|rows| !rows.is_empty()),
        total_size,
        total_size_kv,
    })
}

fn undecoded(kind: Option<u8>, why: &str) -> String {
    let name = kind.map_or_else(|| "Unknown".to_owned(), type_name);
    format!("failed to decode msg type {name}, error {why}")
}

/// The byte of `state.bin` at `offset`: the error of the reader does not have it.
fn kind_at(file: &File, offset: usize) -> Option<u8> {
    let whole = read(file, LIMITS, |state| {
        let skipped = u64::try_from(offset).ok()?;
        io::copy(&mut (&mut *state).take(skipped), &mut io::sink()).ok()?;
        let mut kind = [0];
        state.read_exact(&mut kind).ok()?;
        let [kind] = kind;
        Some(kind)
    });
    whole.ok()?.1
}

/// The rows and their sum: the largest first, and of the same size by name.
fn stats(sums: impl IntoIterator<Item = (String, Sum)>) -> (Vec<Stat>, u64) {
    let stat = |(name, Sum { bytes: sum, count })| Stat { name, sum, count };
    let mut rows: Vec<Stat> = sums.into_iter().map(stat).collect();
    rows.sort_by(|a, b| (Reverse(a.sum), &a.name).cmp(&(Reverse(b.sum), &b.name)));
    let total = rows.iter().map(|row| row.sum).sum();
    (rows, total)
}

/// Ends the input if a record is larger than [`RECORD`].
struct Bounded<'a> {
    input: &'a mut dyn Read,
    /// The bytes since the last record that was whole.
    since: &'a Cell<u64>,
}

impl Read for Bounded<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.input.read(buf)?;
        let since = self.since.get();
        self.since.set(since.saturating_add(len(read)));
        if self.since.get() > RECORD {
            // unsu text
            let why = format!("a record is larger than the limit of {RECORD} bytes");
            return Err(io::Error::other(why));
        }
        Ok(read)
    }
}

fn len(bytes: usize) -> u64 {
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Entry {
    key: String,
}

/// Counts the records of `state.bin`, and the keys if they are asked for.
fn count(state: &mut dyn Read, keys: Option<&Keys>) -> Result<Counts, Fault> {
    let since = Cell::new(0);
    let input = Bounded {
        input: state,
        since: &since,
    };
    let mut records = RecordReader::new(input);
    let index = StateBin::read_header(&mut records).map_err(fault)?;
    let mut header = Vec::new();
    let written = StateBin::write_header(&mut header, index);
    written.map_err(|e| Fault::Other(e.to_string()))?;
    // `snapshot.md` §9: the header counts in the first record.
    let mut before = len(header.len());
    let mut counts = Counts::default();
    let mut names = 0_usize;
    while let Some(record) = records.next() {
        let record = record.map_err(fault)?;
        since.set(0);
        let bytes = len(record.raw.len()).saturating_add(1 + before);
        before = 0;
        counts.types.entry(record.kind).or_default().add(bytes);
        let Some(keys) = keys.filter(|_| record.kind == KVS) else {
            continue;
        };
        let (entry, _) = from_slice_partial::<Entry>(record.raw)
            .map_err(|e| Fault::Other(undecoded(Some(KVS), &e.to_string())))?;
        let Some(name) = keys.name(&entry.key) else {
            continue;
        };
        if let Some(sum) = counts.keys.get_mut(name) {
            sum.add(bytes);
            continue;
        }
        names = names.saturating_add(name.len()).saturating_add(NAME);
        if names > NAMES {
            // unsu text
            let why = "too many names of keys: use a smaller -kvdepth, or -kvfilter";
            return Err(Fault::Other(why.to_owned()));
        }
        counts.keys.entry(name.to_owned()).or_default().add(bytes);
    }
    Ok(counts)
}

fn fault(e: StateBinError) -> Fault {
    match e {
        StateBinError::Record { offset, source } => {
            let why = match source {
                CodecError::Truncated => "unexpected EOF".to_owned(),
                other => other.to_string(),
            };
            Fault::Record { offset, why }
        }
        StateBinError::Io(e) => Fault::Other(e.to_string()),
        header @ StateBinError::Header(_) => Fault::Other(header.to_string()),
    }
}

impl Info {
    /// Golden files `snapshot-inspect.stdout` and `snapshot-inspect-kvdetails.stdout`
    fn pretty(&self) -> String {
        let meta = &self.meta;
        let head = [
            ("ID", meta.id.clone()),
            ("Size", meta.size.to_string()),
            ("Index", meta.index.to_string()),
            ("Term", meta.term.to_string()),
            ("Version", meta.version.to_string()),
        ];
        let head: Vec<_> = head
            .into_iter()
            .map(|(name, value)| vec![format!(" {name}"), value])
            .collect();
        let mut text = spaced(&head, GAP);
        text += &table("Type", &self.stats, self.total_size);
        if let Some(keys) = &self.stats_kv {
            text += &table("Key Name", keys, self.total_size_kv);
        }
        text
    }
}

const GAP: usize = 6;

/// An empty line, `stats` and their sum.
fn table(name: &str, stats: &[Stat], total: u64) -> String {
    let row = |name: &str, count: &str, size: &str| {
        vec![format!(" {name}"), count.to_owned(), size.to_owned()]
    };
    let line = row("----", "----", "----");
    let mut rows = vec![Vec::new(), row(name, "Count", "Size"), line.clone()];
    for stat in stats {
        rows.push(row(&stat.name, &stat.count.to_string(), &size(stat.sum)));
    }
    rows.push(line);
    rows.push(row("Total", "", &size(total)));
    spaced(&rows, GAP)
}

/// `fixtures/cli/more/f15-inspect.txt`: one decimal, which goes if it is 0.
#[expect(
    clippy::cast_precision_loss,
    reason = "a snapshot has less than 2^53 bytes"
)]
fn size(bytes: u64) -> String {
    let (unit, name) = match bytes {
        0..0x400 => return format!("{bytes}B"),
        0x400..0x10_0000 => (0x400, "KB"),
        0x10_0000..0x4000_0000 => (0x10_0000, "MB"),
        _ => (0x4000_0000_u64, "GB"),
    };
    let number = format!("{:.1}", bytes as f64 / unit as f64);
    format!("{}{name}", number.strip_suffix(".0").unwrap_or(&number))
}

#[cfg(test)]
mod tests;
