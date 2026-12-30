//! `cargo xtask fixtures compat-snapshot`: what a server answers after a restore, compared with
//! what another one answered and with a list of known failures (`compat-snapshot`, spec 08
//! section 5). `cargo xtask fixtures snapshot-records` tells the records of an archive apart without
//! showing them.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, ensure};
use clap::Parser;
use kiyome_snapshot::{StateBin, read_archive};
use kiyome_xtask::fixtures;
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use crate::compat::{MISSING, check_list, exit_code, read_list};

/// Compares two files of answers, each a JSON object of names and answers.
#[derive(Debug, Parser)]
#[command(name = "xtask fixtures compat-snapshot")]
struct Args {
    /// The answers that are expected, as `fixtures/snapshot/oracle.sh` writes them.
    #[arg(long)]
    recorded: PathBuf,
    /// The answers to compare.
    #[arg(long)]
    actual: PathBuf,
    /// The known failures: `NAME # reason` on a line, such as `/v1/catalog/nodes # …`.
    #[arg(long)]
    known: PathBuf,
}

/// Prints the SHA-256 of each record of an archive, by its type ID and its name: a snapshot holds private keys
/// and tokens.
#[derive(Debug, Parser)]
#[command(name = "xtask fixtures snapshot-records")]
struct RecordsArgs {
    archive: PathBuf,
}

/// Runs the command. Returns the exit code of the process.
pub fn run(
    args: impl IntoIterator<Item = OsString>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> u8 {
    exit_code(args, out, err, compat)
}

/// Runs `snapshot-records`. Returns the exit code of the process.
pub fn run_records(
    args: impl IntoIterator<Item = OsString>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> u8 {
    exit_code(args, out, err, records)
}

/// Prints what differs and what is wrong with the list. Whether the run passes.
fn compat(args: &Args, out: &mut dyn Write) -> Result<bool> {
    let list = read_list(&args.known)?;
    let (recorded, actual) = (load(&args.recorded)?, load(&args.actual)?);
    ensure!(
        !recorded.is_empty(),
        "no answers in {}",
        args.recorded.display()
    );
    let mut found = Vec::new();
    for (name, expected) in &recorded {
        let differences = actual.get(name).map_or_else(
            || vec![MISSING.to_owned()],
            |got| fixtures::diff(expected, got),
        );
        found.extend(differences.into_iter().map(|what| (name.clone(), what)));
    }
    let differing: BTreeSet<_> = found.iter().map(|(name, _)| name).collect();
    let (total, agree) = (recorded.len(), recorded.len() - differing.len());
    let new = actual.keys().filter(|name| !recorded.contains_key(*name));
    found.extend(new.map(|name| (name.clone(), "not recorded".to_owned())));

    let ok = check_list(&list, &found, |_| true, out)?;
    writeln!(out, "{agree} of {total} answers agree")?;
    Ok(ok)
}

/// The answers of a file by their names.
fn load(path: &Path) -> Result<BTreeMap<String, Value>> {
    let reading = || format!("reading {}", path.display());
    let text = std::fs::read_to_string(path).with_context(reading)?;
    serde_json::from_str(&text).with_context(reading)
}

/// Prints `{"TYPE ID/NAME": [SHA-256, …]}`, records of one name in the order of the archive.
fn records(args: &RecordsArgs, out: &mut dyn Write) -> Result<bool> {
    let reading = || format!("reading {}", args.archive.display());
    let file = std::fs::File::open(&args.archive).with_context(reading)?;
    let archive = read_archive(file).with_context(reading)?;
    let (_, records) = StateBin::parse(&archive.state_bin).with_context(reading)?;
    let mut hashes: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for record in records {
        let record = record.with_context(reading)?;
        let mut value = kiyome_codec::from_slice(record.raw).with_context(reading)?;
        let name = name(record.kind, &value);
        hashes.entry(name).or_default().push(hash(&mut value)?);
    }
    writeln!(out, "{}", serde_json::to_string(&hashes)?)?;
    Ok(true)
}

/// The type ID of a record and what tells it from the others of its type (snapshot.md §6), never a secret.
fn name(kind: u8, record: &kiyome_codec::Value) -> String {
    use kiyome_codec::Value;
    let text = |of: &Value, key| Some(of.get(key)?.as_str()?.to_owned());
    let name = match kind {
        0 => text(record, "Node").map(|node| {
            let part = |kind, id| Some(format!("{node}/{kind}/{}", text(record.get(kind)?, id)?));
            let part = part("Service", "ID").or_else(|| part("Check", "CheckID"));
            part.unwrap_or(node)
        }),
        2 | 5 | 16 | 31 => text(record, "Key"),
        3 | 7 | 27 => text(record, "Name"),
        6 => match record {
            Value::Array(nodes) => nodes.first().and_then(|node| text(node, "Node")),
            _ => None,
        },
        13 | 14 | 19 | 23 | 25 => text(record, "ID"),
        17 => text(record, "AccessorID"),
        _ => None,
    };
    name.map_or_else(|| kind.to_string(), |name| format!("{kind}/{name}"))
}

/// The SHA-256 of a record with its maps sorted: Consul writes some in another order each time.
fn hash(record: &mut kiyome_codec::Value) -> Result<String> {
    sort_maps(record);
    let sum = Sha256::digest(kiyome_codec::to_vec(record)?);
    let hex: Vec<_> = sum.iter().map(|b| format!("{b:02x}")).collect();
    Ok(hex.concat())
}

fn sort_maps(value: &mut kiyome_codec::Value) {
    use kiyome_codec::Value;
    match value {
        Value::Array(items) => items.iter_mut().for_each(sort_maps),
        Value::Map(entries) => {
            for (_, v) in entries.iter_mut() {
                sort_maps(v);
            }
            entries.sort_by_cached_key(|(k, _)| format!("{k:?}"));
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The exit code and the output for these answers and this list.
    fn compare(recorded: &Value, actual: &Value, known: &str) -> (u8, String) {
        let dir = tempfile::tempdir().unwrap();
        let mut args: Vec<OsString> = vec!["compat-snapshot".into()];
        for (flag, text) in [
            ("recorded", recorded.to_string()),
            ("actual", actual.to_string()),
            ("known", known.to_owned()),
        ] {
            let path = dir.path().join(flag);
            std::fs::write(&path, text).unwrap();
            args.extend([format!("--{flag}").into(), path.into()]);
        }
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run(args, &mut out, &mut err);
        out.extend(err);
        (code, String::from_utf8(out).unwrap())
    }

    // req: SNAP-004
    #[test]
    fn equal_answers_pass() {
        let answers = json!({"/v1/a": [1], "/v1/b": {"C": 2}});
        let (code, out) = compare(&answers, &answers, "# a comment\n");
        assert_eq!((code, out.as_str()), (0, "2 of 2 answers agree\n"));
    }

    // req: SNAP-004
    #[test]
    fn a_difference_has_to_be_listed() {
        let (recorded, actual) = (json!({"/a": 1, "/b": 2}), json!({"/a": 1, "/b": 3}));
        let what = "/b: : expected 2, got 3";
        let count = "1 of 2 answers agree\n";
        let (code, out) = compare(&recorded, &actual, "/b # its own\n");
        assert_eq!((code, out), (0, format!("{what} (known)\n{count}")));
        let (code, out) = compare(&recorded, &actual, "");
        assert_eq!((code, out), (1, format!("{what}\n{count}")));
    }

    // req: SNAP-004
    #[test]
    fn a_listed_answer_that_agrees_fails() {
        let answers = json!({"/a": 1});
        let (code, out) = compare(&answers, &answers, "/a # its own\n");
        assert_eq!(code, 1);
        assert!(
            out.starts_with("/a: on the list, but nothing differs\n"),
            "{out}"
        );
    }

    // req: SNAP-004
    #[test]
    fn a_missing_answer_always_fails() {
        let (code, out) = compare(&json!({"/a": 1, "/b": 2}), &json!({"/a": 1}), "/b # x\n");
        assert_eq!(code, 1);
        assert!(out.starts_with("/b: missing in the replay\n"), "{out}");
    }

    // req: SNAP-004
    #[test]
    fn an_answer_too_many_fails_and_so_do_none() {
        let (code, out) = compare(&json!({"/a": 1}), &json!({"/a": 1, "/b": 2}), "");
        assert_eq!(code, 1);
        assert!(out.starts_with("/b: not recorded\n"), "{out}");
        let (code, out) = compare(&json!({}), &json!({}), "");
        assert_eq!(code, 1);
        assert!(out.starts_with("error: no answers in "), "{out}");
        let (code, out) = compare(&json!([]), &json!({}), "");
        assert_eq!(code, 1);
        assert!(out.starts_with("error: reading "), "{out}");
    }

    /// The exit code and the output of `snapshot-records` for a file below `fixtures/snapshot`.
    fn hashes(file: &str) -> (u8, String) {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../fixtures/snapshot");
        let args: [OsString; 2] = ["snapshot-records".into(), path.join(file).into()];
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run_records(args, &mut out, &mut err);
        out.extend(err);
        (code, String::from_utf8(out).unwrap())
    }

    // req: SNAP-004
    #[test]
    fn records_are_told_apart_by_type_name_and_hash() {
        let (code, out) = hashes("consul-2.1.1-acl/snapshot.snap");
        assert_eq!(code, 0, "{out}");
        let found: BTreeMap<String, Vec<String>> = serde_json::from_str(&out).unwrap();
        // Every record of the archive (inspect.txt) has a name of its own.
        assert_eq!(found.len(), 106, "{:?}", found.keys());
        assert!(
            found.values().all(|h| h.len() == 1 && h[0].len() == 64),
            "{out}"
        );
        for name in [
            "0/ext-1",
            "0/server-1/Service/consul",
            "0/server-1/Check/serfHealth",
            "2/app/config/b",
            "3/holder",
            "5/tmp/x",
            "6/server-1",
            "7/web-q",
            "9",
            "15",
            "16/tombstones",
            "29",
            "30",
            "31/server-management-token",
        ] {
            assert!(found.contains_key(name), "{name}: {:?}", found.keys());
        }
        // Types with a random ID, and how many of each there are.
        for (kind, count) in [(13, 1), (14, 1), (17, 7), (19, 4), (23, 1), (25, 2)] {
            let kind = format!("{kind}/");
            let named = found.keys().filter(|name| name.starts_with(&kind));
            assert_eq!(named.count(), count, "{kind}");
        }
        let (code, out) = hashes("consul-2.1.1/oracle.json");
        assert_eq!(code, 1);
        assert!(out.contains("oracle.json"), "{out}");
    }

    // req: SNAP-004
    #[test]
    fn a_record_without_its_name_is_named_by_its_type() {
        // An empty map and an empty list.
        for (kind, raw) in [(0, b"\x80"), (6, b"\x90"), (6, b"\x80"), (200, b"\x80")] {
            let record = kiyome_codec::from_slice(raw).unwrap();
            assert_eq!(name(kind, &record), kind.to_string());
        }
    }

    // req: SNAP-004
    #[test]
    fn the_order_of_a_map_does_not_change_the_hash() {
        let hash = |raw: &[u8]| hash(&mut kiyome_codec::from_slice(raw).unwrap()).unwrap();
        // {"C": {"a": 1, "b": [{"x": 1, "y": 2}]}}, and the same with both inner maps the other way round.
        let one = b"\x81\xa1C\x82\xa1a\x01\xa1b\x91\x82\xa1x\x01\xa1y\x02";
        let two = b"\x81\xa1C\x82\xa1b\x91\x82\xa1y\x02\xa1x\x01\xa1a\x01";
        assert_eq!(hash(one), hash(two));
        // Another value, and another order of a list.
        assert_ne!(hash(b"\x81\xa1a\x01"), hash(b"\x81\xa1a\x02"));
        assert_ne!(hash(b"\x92\x01\x02"), hash(b"\x92\x02\x01"));
    }
}
