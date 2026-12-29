use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};

use proptest::prelude::*;
use regex::Regex;
use serde_json::{Value, json};
use unsu_structs::go::Bytes;
use unsu_structs::{DirEntry, base64};

use super::*;
use crate::command::tests::{Ran, talk};

const MAYBE: &str = "The write may have been done: read before you write again.\n";

#[expect(clippy::unnecessary_wraps, reason = "as `talk` takes it")]
fn ok(text: &str) -> Option<(u16, String)> {
    Some((200, text.to_owned()))
}

/// Runs `unsu kv ARGS`; what it did and its standard output.
fn kv(args: &[&str], stdin: &[u8], answers: Vec<Option<(u16, String)>>) -> (Ran, Vec<u8>) {
    let args: Vec<_> = ["kv"].iter().chain(args).map(OsStr::new).collect();
    let mut out = Vec::new();
    (talk(&args, stdin, &mut out, answers), out)
}

/// The answer of the agent for one entry.
fn entry(key: &str, value: &[u8]) -> String {
    let value = Bytes(value.to_vec());
    json!([{"Key": key, "Value": value, "Flags": 0, "LockIndex": 0, "CreateIndex": 7,
            "ModifyIndex": 8}])
    .to_string()
}

// ---- the recordings

const PATH: &str = "Consul reaches another key by a redirect";
const FIRST: &str = "all is checked before the first write";
const BASE64: &str = "Consul writes what it could decode";

/// The recorded commands with which unsu does something else on purpose, and why.
const DIFFER: &[(&str, &str)] = &[
    // ruling: M7-Q18
    ("kv put a//b v", PATH),
    ("kv get a//b", PATH),
    ("kv delete a//b", PATH),
    ("kv get //lead", PATH),
    ("kv delete //lead", PATH),
    ("kv put a/./b v", PATH),
    ("kv get a/./b", PATH),
    ("kv delete a/./b", PATH),
    ("kv put a/../b v", PATH),
    ("kv get a/../b", PATH),
    ("kv delete a/../b", PATH),
    ("kv put .. v", PATH),
    ("kv get ..", PATH),
    ("kv delete ..", PATH),
    ("kv put . v", PATH),
    ("kv get .", PATH),
    ("kv delete .", PATH),
    // ruling: M7-Q17
    ("kv put -base64 b64 \"AP/+Cg\"", BASE64),
    ("kv put -base64 b64 \"%%%\"", BASE64),
    (
        "kv put -acquire -release -session=<id-1> both v",
        "one of the two",
    ),
    // ruling: M7-Q20
    ("the third has a bad value", FIRST),
    ("the third has a bad key", FIRST),
    ("no key", FIRST),
    // ruling: M7-Q8
    ("more fields", "unsu refuses a namespace itself"),
    // ruling: M7-Q38
    ("kv delete -recurse \"\"", "it would delete everything"),
    ("kv delete -recurse", "it would delete everything"),
    ("kv get -recurse -keys d/", "unsu asks for the keys alone"),
];

/// A recorded command line as words: quoted ones are JSON strings.
fn words(line: &str) -> Vec<OsString> {
    let (mut words, mut rest) = (Vec::new(), line);
    while !rest.is_empty() {
        let end = if rest.starts_with('"') {
            let mut text = serde_json::Deserializer::from_str(rest).into_iter::<String>();
            let word = text.next().expect("a word").expect("a string");
            words.push(match &*word {
                "(the bytes ff fe)" => OsString::from_vec(vec![0xff, 0xfe]),
                word => word.into(),
            });
            text.byte_offset()
        } else {
            let end = rest.find(' ').unwrap_or(rest.len());
            words.push(rest[..end].into());
            end
        };
        rest = rest[end..].trim_start();
    }
    words
}

/// `%XX` as the byte.
fn decoded(text: &str) -> String {
    percent_encoding::percent_decode_str(text)
        .decode_utf8()
        .expect("UTF-8")
        .into_owned()
}

/// The bytes of a Python text without its quotes.
fn python(text: &str) -> Vec<u8> {
    let (mut bytes, mut rest) = (Vec::new(), text);
    while let Some(c) = rest.chars().next() {
        let (byte, len) = if let Some(hex) = rest.strip_prefix("\\x") {
            (u8::from_str_radix(&hex[..2], 16).expect("a byte"), 4)
        } else if rest.starts_with("\\n") {
            (b'\n', 2)
        } else if rest.starts_with("\\\\") {
            (b'\\', 2)
        } else {
            // Latin-1
            (u8::try_from(c).expect("a byte"), c.len_utf8())
        };
        bytes.push(byte);
        rest = &rest[len..];
    }
    bytes
}

/// The body of a recorded answer: entries are written short there.
fn answer(text: &str) -> String {
    let short = Regex::new(r"^(.*) flags=(\d+) value=(?:None|'(.*)') session=(.*)$").expect("one");
    if !short.is_match(text) {
        return text.to_owned();
    }
    let entries = text.split(" | ").map(|entry| {
        let found = short.captures(entry).expect("an entry");
        let value = found.get(3).map(|v| Bytes(python(v.as_str())));
        let session = Some(&found[4]).filter(|s| *s != "None");
        json!({"Key": &found[1], "Flags": found[2].parse::<u64>().expect("a number"),
               "Value": value, "Session": session.unwrap_or_default(),
               "LockIndex": u64::from(session.is_some()), "CreateIndex": 7, "ModifyIndex": 8})
    });
    Value::from_iter(entries).to_string()
}

/// Output as the recordings show it.
fn shown(out: &[u8]) -> String {
    let text = match std::str::from_utf8(out) {
        Ok(text) => text.to_owned(),
        Err(_) => out
            .iter()
            .map(|&b| match b {
                b'\n' | b' '..=b'~' => char::from(b).to_string(),
                b => format!("\\x{b:02x}"),
            })
            .collect(),
    };
    let index = Regex::new(r"(?m)^((?:Create|Modify)Index +)\d+$").expect("one");
    let text = index.replace_all(&text, "$1<n>");
    text.trim_end_matches('\n').to_owned()
}

// req: CLI-001, CLI-003 (`fixtures/cli/more/f8-*.txt`, `f9-*.txt`)
#[test]
fn as_recorded() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("in.json");
    let list = r#"[{"key":"a","flags":1,"value":"MQ=="},{"key":"b","value":"Mg=="},{"key":"c"}]"#;
    fs::write(&file, list).expect("written");
    let file = file.to_str().expect("UTF-8");
    let mut differ = Vec::new();
    let mut count = 0;
    for name in ["f8-put", "f8-keys", "f8-delete", "f9-get", "f9-import"] {
        let more = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/more");
        let text = fs::read_to_string(format!("{more}/{name}.txt")).expect(name);
        let blocks: Vec<_> = text
            .strip_prefix("## ")
            .expect(name)
            .split("\n## ")
            .collect();
        for (at, block) in blocks.iter().enumerate() {
            let (title, rest) = block.split_once('\n').unwrap_or((block, ""));
            let Some((title, line)) = title.split_once(": consul ") else {
                continue;
            };
            let requests = blocks.get(at + 1).and_then(|b| b.split_once('\n'));
            let Some((_, requests)) = requests.filter(|(t, _)| t.ends_with(": requests")) else {
                // `a_value_that_is_too_large` in `crates/unsu/tests/commands.rs`
                assert!(title.starts_with("52428"), "{title}");
                continue;
            };
            let mut args = words(&line.replace("/tmp/w/in.json", file));
            let stdin = match title {
                "base64 from stdin with a newline" => "dmFs\n",
                "stdin" => list,
                _ => "",
            };
            let (mut want, mut answers) = (Vec::new(), Vec::new());
            for request in requests.lines().filter(|l| !l.is_empty()) {
                let (sent, got) = request.split_once(" -> ").expect("an answer");
                let (sent, body) = match sent.split_once(" body='") {
                    Some((sent, body)) => (sent, python(body.strip_suffix('\'').expect("its end"))),
                    None => (sent, Vec::new()),
                };
                want.push((decoded(sent), body));
                let (status, text) = got.split_once(' ').unwrap_or((got, ""));
                answers.push(Some((status.parse().expect("a status"), answer(text))));
            }
            let of = |stream: &str| {
                let lines = rest.lines().filter_map(|l| l.strip_prefix(stream));
                lines
                    .collect::<Vec<_>>()
                    .join("\n")
                    .trim_end_matches('\n')
                    .to_owned()
            };
            let want = (
                rest.lines().next().expect("a code").to_owned(),
                of("stdout: "),
                of("stderr: "),
                want,
            );

            let mut out = Vec::new();
            let args: Vec<_> = args.iter_mut().map(|a| a.as_os_str()).collect();
            let ran = talk(&args, stdin.as_bytes(), &mut out, answers);
            assert!(out.is_empty() || out.ends_with(b"\n"), "{line}");
            let mut err = ran.err.trim_end().to_owned();
            if want.2.ends_with("(usage, not kept)") {
                let first = err.lines().next().expect("a line").to_owned();
                err = format!("{first}\n(usage, not kept)");
            }
            let requests = ran.requests.into_iter();
            let requests: Vec<_> = requests.map(|(l, body)| (decoded(&l), body)).collect();
            let code = if ran.exit == Exit::Ok {
                "exit 0"
            } else {
                "exit 1"
            };
            let got = (code.to_owned(), shown(&out), err, requests);
            count += 1;
            if let Some((name, _)) = DIFFER.iter().find(|(d, _)| *d == line || *d == title) {
                assert_ne!(got, want, "{name} does not differ");
                // Refused, and nothing sent.
                if !line.starts_with("kv get -recurse") {
                    assert_eq!((&*got.0, &*got.1), ("exit 1", ""), "{name}");
                    assert!(!got.2.is_empty() && got.3.is_empty(), "{name}: {got:?}");
                }
                differ.push(*name);
            } else {
                assert_eq!(got, want, "{title}: {line}");
            }
        }
    }
    assert_eq!(count, 186);
    let all: Vec<_> = DIFFER.iter().map(|(name, _)| *name).collect();
    differ.sort_unstable();
    let mut sorted = all;
    sorted.sort_unstable();
    assert_eq!(differ, sorted);
}

// ---- what no recording holds

// req: CLI-003 (`fixtures/cli/more/f9-get.txt`; ruling M7-Q16)
#[test]
fn get_writes_the_bytes() {
    let all: Vec<u8> = (0..=255).collect();
    let large: Vec<u8> = all.iter().copied().cycle().take(512 * 1024).collect();
    for value in [&all[..], b"", &large, b"line\n", b" ", b"\xe2\x80\xae"] {
        let line = |start: &[u8], end: &[u8]| [start, end, b"\n"].concat();
        let answer = || vec![ok(&entry("k", value))];
        let (ran, out) = kv(&["get", "k"], b"", answer());
        assert_eq!((ran.exit, &*ran.err), (Exit::Ok, ""));
        assert!(out == line(b"", value), "{} bytes", value.len());
        let (_, out) = kv(&["get", "-recurse", "k"], b"", answer());
        assert!(out == line(b"k:", value), "{} bytes", value.len());
        let (_, out) = kv(&["get", "-detailed", "k"], b"", answer());
        let last: &[u8] = if value.is_empty() {
            b"Value"
        } else {
            b"Value            "
        };
        assert!(out.ends_with(&line(last, value)), "{} bytes", value.len());
        let (_, out) = kv(&["get", "-base64", "k"], b"", answer());
        let text = out.strip_suffix(b"\n").expect("a line");
        assert!(
            base64(text).as_deref() == Ok(value),
            "{} bytes",
            value.len()
        );
    }
}

// req: CLI-003 (ruling M7-Q17)
#[test]
fn put_takes_any_bytes() {
    let dir = tempfile::tempdir().expect("a directory");
    let bytes = b"\x00\xff\n-";
    // The name of a file can be any bytes too.
    let name = [dir.path().as_os_str().as_bytes(), b"/\xff"].concat();
    let path = OsStr::from_bytes(&name);
    fs::write(path, bytes).expect("written");
    let file = [b"@", &*name].concat();
    let base64 = Bytes(bytes.to_vec());
    let base64 = json!(base64).as_str().expect("a text").to_owned();
    for (args, stdin, want) in [
        (
            &[&b"put"[..], b"k", b"\xff\xfe"][..],
            &b""[..],
            &b"\xff\xfe"[..],
        ),
        (&[b"put", b"k", b"-"], bytes, bytes),
        (&[b"put", b"k", &file], b"", bytes),
        (&[b"put", b"-base64", b"k", base64.as_bytes()], b"", bytes),
        (&[b"put", b"k"], b"x", b""),
    ] {
        let args: Vec<_> = [&b"kv"[..]]
            .iter()
            .chain(args)
            .map(|a| OsStr::from_bytes(a))
            .collect();
        let mut out = Vec::new();
        let ran = talk(&args, stdin, &mut out, vec![ok("true")]);
        assert_eq!((ran.exit, &*ran.err), (Exit::Ok, ""));
        assert_eq!(out, b"Success! Data written to: k\n");
        assert_eq!(ran.requests, [("PUT /v1/kv/k".to_owned(), want.to_vec())]);
    }
    // Nothing is sent, and no text shows the value.
    let key = |word: &'static [u8]| [&b"kv"[..], word, b"k\xff"].map(OsStr::from_bytes);
    for args in [key(b"put"), key(b"get"), key(b"delete"), key(b"export")] {
        let ran = talk(&args, b"", &mut Vec::new(), vec![]);
        assert_eq!(
            (ran.exit, &*ran.err),
            (Exit::Error, "the key is no UTF-8 text\n")
        );
        assert_eq!(ran.requests, []);
    }
    let (ran, _) = kv(&["put", "-base64", "k", "c2Vj%"], b"", vec![]);
    let want = "Error! Cannot base 64 decode data: illegal base64 data at input byte 4\n";
    assert_eq!(
        (ran.exit, &*ran.err, ran.requests.len()),
        (Exit::Error, want, 0)
    );
}

// req: CLI-003, KV-001 (ruling M7-Q12)
#[test]
fn a_lost_write_says_that_it_may_be_done() {
    let list = r#"[{"key":"k","value":"MQ=="}]"#;
    for (args, start) in [
        (&["put", "k", "v"][..], "Error! Failed writing data: Put "),
        (
            &["put", "-cas", "k", "v"],
            "Error! Did not write to k: Put ",
        ),
        (
            &["put", "-acquire", "-session=s", "k", "v"],
            "Error! Failed writing data: Put ",
        ),
        (&["delete", "k"], "Error deleting key k: Delete "),
        (
            &["delete", "-recurse", "k"],
            "Error! Did not delete prefix k: Delete ",
        ),
        (
            &["delete", "-cas", "-modify-index=1", "k"],
            "Error! Did not delete key k: Delete ",
        ),
        (
            &["import", list],
            "Error! Failed writing data for key k: Put ",
        ),
    ] {
        let (ran, out) = kv(args, b"", vec![None]);
        assert_eq!((ran.exit, &*out), (Exit::Error, &b""[..]), "{args:?}");
        assert!(ran.err.starts_with(start), "{}", ran.err);
        assert!(ran.err.ends_with(MAYBE), "{}", ran.err);
        assert_eq!(ran.requests.len(), 1);
        // A refusal is none.
        let (ran, _) = kv(args, b"", vec![Some((403, "no".to_owned()))]);
        assert!(
            ran.err.contains("Unexpected response code: 403 (no)"),
            "{}",
            ran.err
        );
        assert!(!ran.err.contains("may have been done"), "{}", ran.err);
    }
    let (ran, _) = kv(&["get", "k"], b"", vec![None]);
    assert!(
        ran.err.starts_with("Error querying Consul agent: Get "),
        "{}",
        ran.err
    );
    assert_eq!(ran.err.lines().count(), 1);
}

// req: KV-001: the server refuses with a 200.
#[test]
fn a_write_that_the_server_refuses() {
    for (args, want) in [
        (
            &["put", "k", "v"][..],
            "Error! Did not write to k: the server refused\n",
        ),
        (
            &["put", "-cas", "-modify-index=3", "k", "v"],
            "Error! Did not write to k: CAS failed\n",
        ),
        (
            &["delete", "k"],
            "Error! Did not delete key k: the server refused\n",
        ),
        (
            &["delete", "-recurse", "k"],
            "Error! Did not delete prefix k: the server refused\n",
        ),
    ] {
        let (ran, out) = kv(args, b"", vec![ok("false")]);
        assert_eq!((ran.exit, &*out, &*ran.err), (Exit::Error, &b""[..], want));
    }
}

// req: CLI-003 (rulings M7-Q8, Q18 and Q20)
#[test]
fn import_checks_all_first() {
    let first = r#"{"key":"a","value":"MQ=="}"#;
    for (last, want) in [
        (
            r#"{"key":"b","value":"%"}"#,
            "Error base 64 decoding value for key b: illegal base64 data at input byte 0",
        ),
        (
            r#"{"key":"b//c"}"#,
            "Error! Failed writing data for key b//c: Invalid key. The server would take another \
             key for one with `//`, `.` or `..`: b//c",
        ),
        (
            r#"{"value":"MQ=="}"#,
            "Error! Failed writing data for key : Missing key name",
        ),
        (
            r#"{"key":"b","namespace":"x"}"#,
            "the namespace of key b needs Consul Enterprise",
        ),
        (
            r#"{"key":"b","flags":-1}"#,
            "Cannot unmarshal data: json: cannot unmarshal number -1 into Go struct field \
             Entry.flags of type uint64",
        ),
        (
            "null",
            "Cannot unmarshal data: json: cannot unmarshal null into Go value of type impexp.Entry",
        ),
        (r#"{"key":"b"}"#, ""),
    ] {
        let list = format!("[{first},{last}]");
        let (ran, out) = kv(
            &["import", "-"],
            list.as_bytes(),
            vec![ok("true"), ok("true")],
        );
        if want.is_empty() {
            assert_eq!(
                (ran.exit, &*out),
                (Exit::Ok, &b"Imported: a\nImported: b\n"[..])
            );
        } else {
            assert_eq!(
                (ran.exit, &*out, &*ran.err),
                (Exit::Error, &b""[..], &*format!("{want}\n"))
            );
            assert_eq!(ran.requests, [], "{last}");
        }
    }
    // An empty namespace is none.
    let list = r#"[{"key":"a","namespace":""},{"key":"b","namespace":null}]"#;
    assert_eq!(
        kv(&["import", list], b"", vec![ok("true"), ok("true")])
            .0
            .exit,
        Exit::Ok
    );
    // Not a key with U+FFFD in it.
    let (ran, _) = kv(&["import", "-"], b"[{\"key\":\"\xff\"}]", vec![]);
    assert_eq!(ran.err, "Cannot unmarshal data: it is no UTF-8 text\n");
    // A cut text, of any length.
    let whole = r#"[{"key":"a","flags":1,"value":"MQ=="}, null]"#;
    for at in 0..whole.len() {
        let (ran, _) = kv(&["import", "-"], &whole.as_bytes()[..at], vec![]);
        assert_eq!(
            ran.err, "Cannot unmarshal data: unexpected end of JSON input\n",
            "{at}"
        );
    }
    let (ran, _) = kv(&["import", "[],[]"], b"", vec![]);
    let want = "Cannot unmarshal data: invalid character ',' after top-level value\n";
    assert_eq!(ran.err, want);
}

// req: CLI-003 (ruling M7-Q20)
#[test]
fn import_names_where_it_stopped() {
    let list = r#"[{"key":"a"},{"key":"b"},{"key":"c"},{"key":"d"},{"key":"e"}]"#;
    let too_large = || Some((413, "too large".to_owned()));
    let (ran, out) = kv(
        &["import", "-"],
        list.as_bytes(),
        vec![ok("true"), ok("true"), too_large()],
    );
    assert_eq!(
        (ran.exit, &*out),
        (Exit::Error, &b"Imported: a\nImported: b\n"[..])
    );
    let stopped = "stopped at c: 2 of 5 entries were imported\n";
    let want = "Error! Failed writing data for key c: Unexpected response code: 413 (too large)\n";
    assert_eq!(ran.err, format!("{want}{stopped}"));
    assert_eq!(ran.requests.len(), 3);
    let (ran, _) = kv(&["import", list], b"", vec![ok("true"), ok("true"), None]);
    assert!(
        ran.err.ends_with(&format!("{stopped}{MAYBE}")),
        "{}",
        ran.err
    );
    let (ran, _) = kv(&["import", list], b"", vec![ok("false")]);
    let want = "Error! Failed writing data for key a: the server refused\n\
                stopped at a: 0 of 5 entries were imported\n";
    assert_eq!((ran.exit, &*ran.err), (Exit::Error, want));
}

/// Standard output that takes nothing.
struct Broken(io::ErrorKind);

impl Write for Broken {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(self.0.into())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// req: CLI-003 (`fixtures/cli/more/f10-output.txt`; ruling M7-Q15)
#[test]
fn a_write_survives_a_closed_pipe() {
    let list = r#"[{"key":"a"},{"key":"b"},{"key":"c"}]"#;
    for (kind, exit) in [
        (io::ErrorKind::BrokenPipe, Exit::ClosedPipe),
        (io::ErrorKind::StorageFull, Exit::Error),
    ] {
        for (args, count) in [(&["kv", "import", list][..], 3), (&["kv", "put", "k"], 1)] {
            let args: Vec<_> = args.iter().map(OsStr::new).collect();
            let answers = vec![ok("true"), ok("true"), ok("true")];
            let ran = talk(&args, b"", &mut Broken(kind), answers);
            assert_eq!((ran.exit, ran.requests.len()), (exit, count));
            assert_eq!(ran.err.is_empty(), exit == Exit::ClosedPipe, "{}", ran.err);
        }
    }
}

// req: CLI-003 (ruling M7-Q38)
#[test]
fn delete_recurse_needs_a_key() {
    for args in [&["delete", "-recurse"][..], &["delete", "-recurse", ""]] {
        let (ran, _) = kv(args, b"", vec![ok("true")]);
        let want = "Error! Missing KEY argument: -recurse would delete every key. If you mean that, \
                    give / as the key\n";
        assert_eq!(
            (ran.exit, &*ran.err, ran.requests.len()),
            (Exit::Error, want, 0)
        );
    }
    let (ran, _) = kv(&["delete", "-recurse", "/"], b"", vec![ok("true")]);
    assert_eq!(ran.exit, Exit::Ok);
    assert_eq!(ran.requests[0].0, "DELETE /v1/kv/?recurse=");
}

proptest! {
    // req: CLI-003, KV-001
    #[test]
    fn export_then_import_is_the_same(
        entries in proptest::collection::vec((".{1,20}", any::<u64>(), any::<Option<Vec<u8>>>()), 0..5)
    ) {
        let entries: Vec<_> = entries
            .into_iter()
            .filter(|(key, ..)| unsu_api::check_key(key).is_ok())
            .collect();
        let found = entries.iter().map(|(key, flags, value)| DirEntry {
            key: key.clone(),
            flags: *flags,
            value: value.clone().map(Bytes),
            ..DirEntry::default()
        });
        let text = exported(&found.collect::<Vec<_>>()).expect("a text");
        let read = read_entries(&text, "").expect("what was exported");
        let read: Vec<_> = read.into_iter().map(|e| (e.key, e.flags, e.value)).collect();
        let want: Vec<_> =
            entries.into_iter().map(|(k, f, v)| (k, f, v.unwrap_or_default())).collect();
        prop_assert_eq!(read, want);
    }
}
