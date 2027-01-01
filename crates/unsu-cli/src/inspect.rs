//! `unsu snapshot inspect` (cli.md §6.8; ruling M7-Q27).

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use clap::ArgAction;
use kiyome_codec::{Error as CodecError, from_slice_partial};
use kiyome_snapshot::{Limits, Record, RecordReader, SnapshotMeta, StateBin, StateBinError};
use serde::Deserialize;
use serde::ser::{Serialize, SerializeMap as _, Serializer};
use serde_json::Value;
use unsu_api::escape;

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
pub(crate) const LIMITS: Limits = Limits {
    state_bin: 16 << 30,
    ..Limits::DEFAULT
};

/// The largest record: the reader holds one in up to twice its size, and asks for as much at once.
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

pub(crate) fn type_name(kind: u8) -> String {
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
        // shortcut: the output is one text, copied twice, so a crafted name of 60 MiB takes up to 1.2 GB;
        // write the rows one by one if that ever matters.
        let out = if json {
            quiet(&String::from_utf8_lossy(&go_json(&info, b"   ")?))
        } else {
            info.pretty()
        };
        io.out(out.as_bytes())?;
        Ok(Exit::Ok)
    }
}

/// The JSON `text` for a terminal: Go leaves some characters as they are, but there are terminals that
/// obey them.
pub(crate) fn quiet(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        let plain = c == '\n' || (c.is_ascii() && !c.is_ascii_control());
        if !plain && escape(c.encode_utf8(&mut [0; 4])) != c.to_string() {
            let _ = write!(out, "\\u{:04x}", u32::from(c));
        } else {
            out.push(c);
        }
    }
    out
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

/// What a snapshot holds.
struct Info {
    meta: SnapshotMeta,
    types: Rows,
    keys: Rows,
}

/// The JSON of Consul (golden file `snapshot-inspect-json.stdout`).
impl Serialize for Info {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        let mut map = to.serialize_map(None)?;
        map.serialize_entry("Meta", &Head(&self.meta))?;
        let tables = [("Stats", &self.types), ("StatsKV", &self.keys)];
        for (name, rows) in tables {
            // The types stand there without a record too.
            let none = name == "StatsKV" && rows.0.is_empty();
            map.serialize_entry(name, &(!none).then_some(rows))?;
        }
        for (name, rows) in tables {
            map.serialize_entry(&name.replace("Stats", "TotalSize"), &rows.total())?;
        }
        map.end()
    }
}

struct Head<'a>(&'a SnapshotMeta);

impl Head<'_> {
    /// What both forms show, in their order.
    fn lines(&self) -> [(&'static str, Value); 5] {
        let meta = self.0;
        [
            ("ID", Value::from(&*meta.id)),
            ("Size", meta.size.into()),
            ("Index", meta.index.into()),
            ("Term", meta.term.into()),
            ("Version", meta.version.into()),
        ]
    }
}

impl Serialize for Head<'_> {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        to.collect_map(self.lines())
    }
}

/// Names with their records: the largest first, and of the same size by name.
struct Rows(Vec<(String, Sum)>);

impl Rows {
    fn new(sums: impl IntoIterator<Item = (String, Sum)>) -> Self {
        let mut rows: Vec<_> = sums.into_iter().collect();
        rows.sort_by(|(a, x), (b, y)| y.bytes.cmp(&x.bytes).then_with(|| a.cmp(b)));
        Self(rows)
    }

    fn total(&self) -> u64 {
        self.0.iter().map(|(_, sum)| sum.bytes).sum()
    }

    /// An empty line, the rows and their total. `name` is the title of the first column.
    fn table(&self, name: &str) -> String {
        let row = |name: &str, count: &str, size: &str| {
            vec![format!(" {name}"), count.to_owned(), size.to_owned()]
        };
        let line = row("----", "----", "----");
        let mut rows = vec![Vec::new(), row(name, "Count", "Size"), line.clone()];
        for (name, sum) in &self.0 {
            rows.push(row(name, &sum.count.to_string(), &size(sum.bytes)));
        }
        rows.push(line);
        rows.push(row("Total", "", &size(self.total())));
        spaced(&rows, GAP)
    }
}

impl Serialize for Rows {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        to.collect_seq(self.0.iter().map(Row))
    }
}

struct Row<'a>(&'a (String, Sum));

impl Serialize for Row<'_> {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        let (name, sum) = self.0;
        let mut map = to.serialize_map(None)?;
        map.serialize_entry("Name", name)?;
        map.serialize_entry("Sum", &sum.bytes)?;
        map.serialize_entry("Count", &sum.count)?;
        map.end()
    }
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

/// Why the records of a whole archive cannot be read.
pub(crate) enum Fault {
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
    let counts = counts.map_err(|fault| fault.stop(&file))?;
    let types = counts.types.into_iter();
    Ok(Info {
        meta,
        types: Rows::new(types.map(|(kind, sum)| (type_name(kind), sum))),
        keys: Rows::new(counts.keys),
    })
}

impl Fault {
    /// The end of a command that read `file`.
    pub(crate) fn stop(self, file: &File) -> Stop {
        let why = match self {
            Self::Record { offset, why } => undecoded(kind_at(file, offset), &why),
            Self::Other(why) => why,
        };
        Stop::Failed(format!("Error extracting snapshot data: {why}"))
    }
}

pub(crate) fn undecoded(kind: Option<u8>, why: &str) -> String {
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

/// Ends the input when two times [`RECORD`] were read without a whole record. The reader takes more at
/// once than the record that it is at, and its buffer may have doubled once more by then.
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
        if self.since.get() > 2 * RECORD {
            return Err(io::Error::other(too_large()));
        }
        Ok(read)
    }
}

// unsu text
fn too_large() -> String {
    format!("a record is larger than the limit of {RECORD} bytes")
}

fn len(bytes: usize) -> u64 {
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Entry {
    key: String,
}

/// Gives each record of `state.bin` to `on`, with the bytes that it takes there.
pub(crate) fn each<E: From<Fault>>(
    state: &mut dyn Read,
    mut on: impl FnMut(Record<'_>, u64) -> Result<(), E>,
) -> Result<(), E> {
    let since = Cell::new(0);
    let input = Bounded {
        input: state,
        since: &since,
    };
    let mut records = RecordReader::new(input);
    let index = StateBin::read_header(&mut records).map_err(fault)?;
    since.set(0);
    let mut header = Vec::new();
    let written = StateBin::write_header(&mut header, index);
    written.map_err(|e| Fault::Other(e.to_string()))?;
    // `snapshot.md` §9: the header counts in the first record.
    let mut before = len(header.len());
    while let Some(record) = records.next() {
        let record = record.map_err(fault)?;
        since.set(0);
        if len(record.raw.len()) > RECORD {
            return Err(Fault::Other(too_large()).into());
        }
        let bytes = len(record.raw.len()).saturating_add(1 + before);
        before = 0;
        on(record, bytes)?;
    }
    Ok(())
}

/// Counts the records of `state.bin`, and the keys if they are asked for.
fn count(state: &mut dyn Read, keys: Option<&Keys>) -> Result<Counts, Fault> {
    let mut counts = Counts::default();
    let mut names = 0_usize;
    each(state, |record, bytes| {
        counts.types.entry(record.kind).or_default().add(bytes);
        let Some(keys) = keys.filter(|_| record.kind == KVS) else {
            return Ok(());
        };
        let (entry, _) = from_slice_partial::<Entry>(record.raw)
            .map_err(|e| Fault::Other(undecoded(Some(KVS), structure(&e))))?;
        let Some(name) = keys.name(&entry.key) else {
            return Ok(());
        };
        if let Some(sum) = counts.keys.get_mut(name) {
            sum.add(bytes);
            return Ok(());
        }
        names = names.saturating_add(name.len()).saturating_add(NAME);
        if names > NAMES {
            // unsu text
            let why = "too many names of keys: use a smaller -kvdepth, or -kvfilter";
            return Err(Fault::Other(why.to_owned()));
        }
        counts.keys.entry(name.to_owned()).or_default().add(bytes);
        Ok(())
    })?;
    Ok(counts)
}

/// What is wrong, without the text of the codec: that can quote the input, and so a secret.
// ruling: M13-Q11a. unsu text, but for the first (cli.md §6.8)
pub(crate) fn structure(e: &CodecError) -> &'static str {
    match e {
        CodecError::Truncated => "unexpected EOF",
        CodecError::InvalidTag(_) | CodecError::UnsupportedExt(_) => "invalid tag",
        CodecError::TooDeep(_) | CodecError::StructDepth(_) => "nested too deeply",
        CodecError::Budget { .. } | CodecError::ByteBudget { .. } => "too large to decode",
        _ => "a value has the wrong type",
    }
}

fn fault(e: StateBinError) -> Fault {
    match e {
        StateBinError::Record { offset, source } => {
            let why = structure(&source).to_owned();
            Fault::Record { offset, why }
        }
        StateBinError::Io(e) => Fault::Other(e.to_string()),
        StateBinError::Header(e) => {
            Fault::Other(format!("snapshot state.bin header: {}", structure(&e)))
        }
    }
}

impl Info {
    /// Golden files `snapshot-inspect.stdout` and `snapshot-inspect-kvdetails.stdout`
    fn pretty(&self) -> String {
        let lines = Head(&self.meta).lines().map(|(name, value)| {
            let value = value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_owned);
            vec![format!(" {name}"), value]
        });
        let mut text = spaced(&lines, GAP);
        text += &self.types.table("Type");
        if !self.keys.0.is_empty() {
            text += &self.keys.table("Key Name");
        }
        text
    }
}

const GAP: usize = 6;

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
