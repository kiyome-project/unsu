//! `cargo xtask fixtures compat-dns`: the DNS answers of unsu, compared with the recordings of
//! Consul and with a list of known failures (`compat-dns`, spec 08 section 5).

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, ensure};
use clap::Parser;
use kiyome_xtask::fixtures;
use serde_json::Value;

use crate::compat::{MISSING, check_list, exit_code, read_list};

/// Compares DNS answers with their recordings.
#[derive(Debug, Parser)]
#[command(name = "xtask fixtures compat-dns")]
struct Args {
    /// The recordings of Consul, `*.jsonl` as `fixtures/dns/normalise.py` writes them.
    #[arg(long)]
    recorded: PathBuf,
    /// The answers of unsu, in files of the same names.
    #[arg(long)]
    actual: PathBuf,
    /// The known failures: `FILE/QUERY # reason` on a line, such as `queries/consul NS udp # …`.
    #[arg(long)]
    known: PathBuf,
}

/// Runs the command. Returns the exit code of the process.
pub fn run(
    args: impl IntoIterator<Item = OsString>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> u8 {
    exit_code(args, out, err, compat)
}

/// Prints what differs and what is wrong with the list. Whether the run passes.
fn compat(args: &Args, out: &mut dyn Write) -> Result<bool> {
    let list = read_list(&args.known)?;
    let (recorded, actual) = (load(&args.recorded)?, load(&args.actual)?);
    ensure!(
        !recorded.is_empty(),
        "no recordings in {}",
        args.recorded.display()
    );
    let mut found = Vec::new();
    for (name, line) in &recorded {
        let differences = match actual.get(name) {
            None => vec![MISSING.to_owned()],
            Some(got) => match got.get("error").and_then(Value::as_str) {
                Some(error) => vec![format!("{MISSING}: {error}")],
                None => fixtures::diff(answer(line), answer(got)),
            },
        };
        found.extend(differences.into_iter().map(|what| (name.clone(), what)));
    }
    let differing: BTreeSet<_> = found.iter().map(|(name, _)| name).collect();
    let (total, agree) = (recorded.len(), recorded.len() - differing.len());
    let new = actual.keys().filter(|name| !recorded.contains_key(*name));
    found.extend(new.map(|name| (name.clone(), "not recorded".to_owned())));

    let mut ok = check_list(&list, &found, |_| true, out)?;
    // ruling: M6-Q27
    if agree * 10 < total * 9 {
        ok = false;
        writeln!(out, "fewer than 90 % of the queries agree")?;
    }
    writeln!(out, "{agree} of {total} queries agree")?;
    Ok(ok)
}

/// What is compared: the decoded message, as the bytes differ in each run, or a line of
/// `ordering.jsonl` as it is (dns.md §9).
fn answer(line: &Value) -> &Value {
    line.get("decoded").unwrap_or(line)
}

/// The lines of all files in `dir` by their `FILE/QUERY`.
fn load(dir: &Path) -> Result<BTreeMap<String, Value>> {
    let mut lines = BTreeMap::new();
    for entry in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let path = entry?.path();
        let file = path.file_stem().unwrap_or_default().to_string_lossy();
        for line in std::fs::read_to_string(&path)?.lines() {
            let line = serde_json::from_str::<Value>(line).unwrap_or_default();
            let query = line.get("query").and_then(Value::as_str);
            let query =
                query.with_context(|| format!("no query in a line of {}", path.display()))?;
            let name = format!("{file}/{query}");
            ensure!(!lines.contains_key(&name), "{name} stands twice");
            lines.insert(name, line);
        }
    }
    Ok(lines)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const REASON: &str = "queries/q0 A udp # not served yet\n";

    /// The line of a query answered with this code. The bytes differ in each run.
    fn answer(query: &str, rcode: u8) -> Value {
        json!({"query": query, "response_hex": format!("{rcode}"), "decoded": {"rcode": rcode}})
    }

    /// `queries.jsonl` with ten queries, recorded with code 0 and answered with these codes.
    fn ten(codes: [u8; 10]) -> [Vec<Value>; 2] {
        let lines = |codes: [u8; 10]| {
            let lines = codes.into_iter().enumerate();
            let lines = lines.map(|(n, code)| answer(&format!("q{n} A udp"), code));
            lines.collect()
        };
        [lines([0; 10]), lines(codes)]
    }

    /// The exit code and the output for a file of this name with these lines, recorded and actual.
    fn compare(file: &str, [recorded, actual]: &[Vec<Value>; 2], known: &str) -> (u8, String) {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        for (side, lines) in [("recorded", recorded), ("actual", actual)] {
            let text: Vec<String> = lines.iter().map(|line| format!("{line}\n")).collect();
            std::fs::create_dir(dir.join(side)).unwrap();
            std::fs::write(dir.join(side).join(file), text.concat()).unwrap();
        }
        std::fs::write(dir.join("known"), known).unwrap();
        let mut args: Vec<OsString> = vec!["compat-dns".into()];
        for (flag, path) in [
            ("--recorded", "recorded"),
            ("--actual", "actual"),
            ("--known", "known"),
        ] {
            args.extend([flag.into(), dir.join(path).into()]);
        }
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run(args, &mut out, &mut err);
        out.extend(err);
        (code, String::from_utf8(out).unwrap())
    }

    // req: DNS-001
    #[test]
    fn equal_answers_pass() {
        let [recorded, mut actual] = ten([0; 10]);
        actual[0]["response_hex"] = json!("other bytes");
        actual.reverse();
        let (code, out) = compare("queries.jsonl", &[recorded, actual], "# a comment\n\n");
        assert_eq!((code, out.as_str()), (0, "10 of 10 queries agree\n"));
    }

    // req: DNS-001
    #[test]
    fn a_difference_needs_a_line_with_a_reason() {
        let lines = ten([3, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        let what = "queries/q0 A udp: /rcode: expected 0, got 3";
        let count = "9 of 10 queries agree\n";
        let (code, out) = compare("queries.jsonl", &lines, REASON);
        assert_eq!((code, out), (0, format!("{what} (known)\n{count}")));
        let (code, out) = compare("queries.jsonl", &lines, "");
        assert_eq!((code, out), (1, format!("{what}\n{count}")));
        let (code, out) = compare("queries.jsonl", &lines, "queries/q0 A udp\n");
        assert_eq!(code, 1);
        assert!(out.contains("queries/q0 A udp: no reason on the list\n"));
    }

    // req: DNS-001
    #[test]
    fn a_line_without_a_difference_fails() {
        let (code, out) = compare("queries.jsonl", &ten([0; 10]), REASON);
        let what = "queries/q0 A udp: on the list, but nothing differs\n";
        assert_eq!((code, out), (1, format!("{what}10 of 10 queries agree\n")));
    }

    // req: DNS-001
    #[test]
    fn no_line_excuses_an_answer_that_is_missing() {
        let [recorded, mut actual] = ten([0; 10]);
        actual[0] = json!({"query": "q0 A udp", "error": "TimeoutError"});
        let lines = [recorded.clone(), actual.clone()];
        let (code, out) = compare("queries.jsonl", &lines, REASON);
        assert_eq!(code, 1);
        assert!(
            out.starts_with("queries/q0 A udp: missing in the replay: TimeoutError\n"),
            "{out}"
        );
        actual.remove(0);
        let (code, out) = compare("queries.jsonl", &[recorded, actual], REASON);
        assert_eq!(code, 1);
        assert!(
            out.starts_with("queries/q0 A udp: missing in the replay\n"),
            "{out}"
        );
    }

    // req: DNS-001
    #[test]
    fn a_query_without_a_recording_fails() {
        let [recorded, mut actual] = ten([0; 10]);
        actual.push(answer("new A udp", 0));
        let (code, out) = compare("queries.jsonl", &[recorded, actual.clone()], "");
        let what = "queries/new A udp: not recorded\n";
        assert_eq!((code, out), (1, format!("{what}10 of 10 queries agree\n")));
        // A query that stands twice has one answer that would not be compared.
        let (code, out) = compare(
            "queries.jsonl",
            &[actual.clone(), [actual.clone(), actual].concat()],
            "",
        );
        assert_eq!(code, 1);
        assert!(out.contains("twice"), "{out}");
    }

    // req: DNS-001
    #[test]
    fn a_line_that_is_no_answer_names_its_file() {
        let line = json!(["cut"]);
        let (code, out) = compare("queries.jsonl", &[vec![line], vec![]], "");
        assert_eq!(code, 1);
        assert!(out.contains("queries.jsonl"), "{out}");
    }

    // req: DNS-001
    #[test]
    fn a_comparison_without_recordings_fails() {
        let (code, out) = compare("queries.jsonl", &[vec![], vec![]], "");
        assert_eq!(code, 1);
        assert!(out.starts_with("error: no recordings in "), "{out}");
    }

    // req: DNS-004
    #[test]
    fn orderings_are_compared_whole() {
        let line = |orders: Value| vec![json!({"query": "q A udp", "answer_orderings": orders})];
        let lines = [
            line(json!([["a", "b"], ["b", "a"]])),
            line(json!([["a", "b"]])),
        ];
        let (code, out) = compare("ordering.jsonl", &lines, "");
        assert_eq!(code, 1);
        assert!(
            out.starts_with("ordering/q A udp: /answer_orderings: expected 2 items, got 1\n"),
            "{out}"
        );
    }

    // req: DNS-001
    #[test]
    fn nine_tenths_have_to_agree() {
        let hundred = |differing: usize| {
            let lines = |bad: usize| {
                let lines = (0..100).map(|n| answer(&format!("q{n}"), u8::from(n < bad)));
                lines.collect::<Vec<_>>()
            };
            let known: Vec<_> = (0..differing)
                .map(|n| format!("queries/q{n} # x\n"))
                .collect();
            compare(
                "queries.jsonl",
                &[lines(0), lines(differing)],
                &known.concat(),
            )
        };
        assert_eq!(hundred(10).0, 0);
        let (code, out) = hundred(11);
        assert_eq!(code, 1);
        assert!(
            out.ends_with("fewer than 90 % of the queries agree\n89 of 100 queries agree\n"),
            "{out}"
        );
    }
}
