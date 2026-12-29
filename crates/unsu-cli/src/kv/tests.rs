use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};

use proptest::prelude::*;
use regex::Regex;
use serde_json::{Value, json};
use unsu_structs::go::Bytes;
use unsu_structs::{DirEntry, base64};

use super::*;
use crate::command::tests::{Ran, asked, talk};

const MAYBE: &str = "The write may have been done: read before you write again.\n";

#[expect(clippy::unnecessary_wraps, reason = "as `talk` takes it")]
pub(crate) fn ok(text: &str) -> Option<(u16, String)> {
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

/// The recorded commands with which unsu does something else on purpose, why, and what its error
/// says. An empty error: only the requests differ.
const DIFFER: &[(&str, &str, &str)] = &[
    // ruling: M7-Q18
    ("kv put a//b v", PATH, "Invalid key. "),
    ("kv get a//b", PATH, "Invalid key. "),
    ("kv delete a//b", PATH, "Invalid key. "),
    ("kv get //lead", PATH, "must not begin with a '/'"),
    ("kv delete //lead", PATH, "must not begin with a '/'"),
    ("kv put a/./b v", PATH, "Invalid key. "),
    ("kv get a/./b", PATH, "Invalid key. "),
    ("kv delete a/./b", PATH, "Invalid key. "),
    ("kv put a/../b v", PATH, "Invalid key. "),
    ("kv get a/../b", PATH, "Invalid key. "),
    ("kv delete a/../b", PATH, "Invalid key. "),
    ("kv put .. v", PATH, "Invalid key. "),
    ("kv get ..", PATH, "Invalid key. "),
    ("kv delete ..", PATH, "Invalid key. "),
    ("kv put . v", PATH, "Invalid key. "),
    ("kv get .", PATH, "Invalid key. "),
    ("kv delete .", PATH, "Invalid key. "),
    // ruling: M7-Q17
    ("kv put -base64 b64 \"AP/+Cg\"", BASE64, "illegal base64"),
    ("kv put -base64 b64 \"%%%\"", BASE64, "illegal base64"),
    (
        "kv put -acquire -release -session=<id-1> both v",
        "one of the two",
        "both -acquire and -release",
    ),
    (
        "acquire and cas",
        "Consul takes no lock",
        "-cas with -acquire",
    ),
    (
        "a modify-index without cas",
        "Consul writes without a condition",
        "Cannot specify -modify-index without -cas!",
    ),
    // ruling: M7-Q20
    (
        "the third has a bad value",
        FIRST,
        "Error base 64 decoding value for key c",
    ),
    ("the third has a bad key", FIRST, "Invalid key. "),
    ("no key", FIRST, "Missing key name"),
    // ruling: M7-Q8
    (
        "more fields",
        "unsu refuses a namespace itself",
        "needs Consul Enterprise",
    ),
    // ruling: M7-Q38
    (
        "kv delete -recurse \"\"",
        "it would delete everything",
        "give / as the key",
    ),
    (
        "kv delete -recurse",
        "it would delete everything",
        "give / as the key",
    ),
    // ruling: M7-Q16
    (
        "kv get -recurse -keys d/",
        "unsu asks for the keys alone",
        "",
    ),
];

/// A recorded command line as words: quoted ones are JSON strings.
pub(crate) fn words(line: &str) -> Vec<OsString> {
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
pub(crate) fn python(text: &str) -> Vec<u8> {
    let (mut bytes, mut rest) = (Vec::new(), text);
    while let Some(c) = rest.chars().next() {
        let (byte, len) = if let Some(hex) = rest.strip_prefix("\\x") {
            (u8::from_str_radix(&hex[..2], 16).expect("a byte"), 4)
        } else if let Some(c) = rest.strip_prefix('\\') {
            let byte = match c.as_bytes()[0] {
                b'n' => b'\n',
                b't' => b'\t',
                b'r' => b'\r',
                byte => byte,
            };
            (byte, 2)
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

/// The answer to `?keys` where `entries` is that to `?recurse`.
fn keys_of(entries: &str) -> String {
    let entries: Vec<Value> = serde_json::from_str(entries).expect("entries");
    let keys = entries.iter().map(|entry| entry["Key"].clone());
    Value::from_iter(keys).to_string()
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

/// unsu text: a list of nothing is told.
fn without_warning(title: &str, err: String) -> String {
    if title != "null" {
        return err;
    }
    assert_eq!(
        err,
        "[WARN] there is no entry in DATA: nothing was imported"
    );
    String::new()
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
                let mut text = answer(text);
                if line == "kv get -recurse -keys d/" {
                    // What the agent gives to the request of unsu.
                    text = keys_of(&text);
                }
                answers.push(Some((status.parse().expect("a status"), text)));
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
                // On purpose: a key makes no lines of its own in an error (M7 of the review of `kv`).
                of("stderr: ").replace("a\nb", "a\\nb"),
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
            let err = without_warning(title, err);
            let got = (code.to_owned(), shown(&out), err, requests);
            count += 1;
            let known = DIFFER.iter().find(|(d, ..)| *d == line || *d == title);
            if let Some((name, _, why)) = known {
                assert_ne!(got, want, "{name} does not differ");
                if why.is_empty() {
                    assert_eq!((got.0, got.1, got.2), (want.0, want.1, want.2), "{name}");
                } else {
                    // Refused, and nothing sent.
                    assert_eq!((&*got.0, &*got.1), ("exit 1", ""), "{name}");
                    assert!(got.2.contains(why) && got.3.is_empty(), "{name}: {got:?}");
                }
                differ.push(*name);
            } else {
                assert_eq!(got, want, "{title}: {line}");
            }
        }
    }
    assert_eq!(count, 186);
    let all: Vec<_> = DIFFER.iter().map(|(name, ..)| *name).collect();
    differ.sort_unstable();
    let mut sorted = all;
    sorted.sort_unstable();
    assert_eq!(differ, sorted);
}

// req: CLI-001, CLI-003 (`fixtures/cli/more/f17-export.txt`)
#[test]
fn odd_keys_as_recorded() {
    let more = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/more");
    let text = fs::read_to_string(format!("{more}/f17-export.txt")).expect("a recording");
    let recorded = |title: &str| {
        let lines = text.split_once(title).expect(title).1;
        let line = lines.lines().nth(1).expect("its bytes");
        let line = line.strip_prefix("b'").and_then(|l| l.strip_suffix('\''));
        python(&line.expect(title).replace("<n>", "7"))
    };
    let answer = |title| vec![ok(&String::from_utf8(recorded(title)).expect("UTF-8"))];
    let entries = || answer("## GET /v1/kv/?recurse as bytes");

    let (ran, out) = kv(&["export", ""], b"", entries());
    assert_eq!(ran.exit, Exit::Ok);
    let want = recorded("## consul kv export \"\"");
    assert_eq!(String::from_utf8(out), String::from_utf8(want));
    // What Consul refused with a 400 when the recording was made, and U+FFFD. unsu text
    let mut named: Vec<_> = text
        .split("\n## '")
        .skip(1)
        .filter(|block| block.contains("PUT 400"))
        .map(|block| {
            let key = block.split_once("': set").expect("a key").0;
            let key: String = match key.strip_prefix("k\\u") {
                Some(hex) => char::from_u32(u32::from_str_radix(hex, 16).expect("hex"))
                    .into_iter()
                    .collect(),
                None => python(&key[1..]).into_iter().map(char::from).collect(),
            };
            format!(
                "`kv import` and `kv put` cannot write this key: k{}",
                escape(&key)
            )
        })
        .collect();
    named.push(
        "this key may hold bytes that are no UTF-8, which JSON cannot show: k\u{fffd}".to_owned(),
    );
    let mut lines: Vec<_> = ran.err.lines().map(str::to_owned).collect();
    named.sort_unstable();
    lines.sort_unstable();
    assert_eq!(lines, named);

    let (_, out) = kv(&["get", "-recurse", "k"], b"", entries());
    assert_eq!(out, recorded("## consul kv get -recurse k:"));
    let keys = answer("## GET /v1/kv/?keys as bytes");
    let (_, out) = kv(&["get", "-keys", "k"], b"", keys);
    assert_eq!(out, recorded("## consul kv get -keys k:"));

    // ruling: M7-Q16: Consul puts blanks and newlines in the place of tabs and form feeds here.
    let (_, out) = kv(&["get", "-detailed", "-recurse", "k"], b"", entries());
    let want = recorded("## consul kv get -detailed -recurse k:");
    assert_ne!(out, want);
    let bare = |bytes: Vec<u8>| {
        let mut bytes = bytes;
        bytes.retain(|b| !b.is_ascii_whitespace());
        bytes
    };
    assert_eq!(bare(out), bare(want));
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
        // A line of its own would look like one of ours.
        (
            r#"{"key":"b\nImported: z","value":"%"}"#,
            "Error base 64 decoding value for key b\\nImported: z: illegal base64 data at input \
             byte 0",
        ),
        (
            r#"{"key":"b\nc","namespace":"x"}"#,
            "the namespace of key b\\nc needs Consul Enterprise",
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
    // With a prefix all entries without a key would be the same one.
    let (ran, _) = kv(
        &["import", "-prefix=p", r#"[{"value":"MQ=="}]"#],
        b"",
        vec![],
    );
    let want = "Error! Failed writing data for key : Missing key name\n";
    assert_eq!((&*ran.err, ran.requests.len()), (want, 0));
    // Slashes at the start do not count.
    for key in ["/", "//"] {
        let list = format!(r#"[{{"key":"a"}},{{"key":"{key}"}}]"#);
        let (ran, _) = kv(&["import", "-prefix=p", &list], b"", vec![]);
        assert_eq!((&*ran.err, ran.requests.len()), (want, 0));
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
    let (ran, _) = kv(&["import", "nope"], b"", vec![]);
    assert!(
        ran.err
            .starts_with("Cannot unmarshal data: invalid character "),
        "{}",
        ran.err
    );
    let (ran, _) = kv(&["put"], b"", vec![]);
    assert_eq!(ran.err, "Error! Missing KEY argument\n");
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
    let (ran, _) = kv(&["import", r#"[{"key":"a\nb"}]"#], b"", vec![ok("false")]);
    let want = "Error! Failed writing data for key a\\nb: the server refused\n\
                stopped at a\\nb: 0 of 1 entries were imported\n";
    assert_eq!(ran.err, want);
}

// req: CLI-003, KV-001 (http-api.md §3.1): a wrong address is no empty KV.
#[test]
fn a_404_without_an_index() {
    for args in [
        &["kv", "export"][..],
        &["kv", "get", "-recurse", "a"],
        &["kv", "get", "-keys", "a"],
        &["kv", "get", "a"],
    ] {
        let ((exit, out, err), _) = asked(args, 404, "<html>");
        let want = "Error querying Consul agent: Unexpected response code: 404 (<html>)\n";
        assert_eq!((exit, &*out, &*err), (Exit::Error, "", want));
    }
    let (ran, out) = kv(&["export"], b"", vec![Some((404, String::new()))]);
    assert_eq!((ran.exit, &*out, &*ran.err), (Exit::Ok, &b"[]\n"[..], ""));
}

/// Standard output that takes nothing.
pub(crate) struct Broken(pub(crate) io::ErrorKind);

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
        for (args, count, done) in [
            (
                &["kv", "import", list][..],
                3,
                "3 of 3 entries were imported",
            ),
            (&["kv", "put", "k"], 1, "The write was done."),
            (&["kv", "delete", "k"], 1, "The write was done."),
        ] {
            let args: Vec<_> = args.iter().map(OsStr::new).collect();
            let answers = vec![ok("true"), ok("true"), ok("true")];
            let ran = talk(&args, b"", &mut Broken(kind), answers);
            assert_eq!((ran.exit, ran.requests.len()), (exit, count));
            let full = format!("cannot write to standard output: no storage space\n{done}\n");
            let quiet = exit == Exit::ClosedPipe;
            assert_eq!(ran.err, if quiet { String::new() } else { full });
        }
    }
}

// req: CLI-002, KV-001: nothing is read or written in another datacenter than the one that was named.
#[test]
fn every_request_names_the_datacenter() {
    let list = r#"[{"key":"a"},{"key":"b"}]"#;
    for (args, answer, count) in [
        (&["put", "-datacenter=dc2", "k", "v"][..], "true", 1),
        (&["import", "-datacenter=dc2", list], "true", 2),
        (&["delete", "-datacenter=dc2", "k"], "true", 1),
        (&["delete", "-datacenter=dc2", "-recurse", "k"], "true", 1),
        (&["get", "-datacenter=dc2", "-recurse", "k"], "[]", 1),
        (&["get", "-datacenter=dc2", "-keys", "k"], "[]", 1),
        (&["export", "-datacenter=dc2"], "[]", 1),
    ] {
        let (ran, _) = kv(args, b"", vec![ok(answer), ok(answer)]);
        assert_eq!(
            (ran.exit, ran.requests.len()),
            (Exit::Ok, count),
            "{args:?}"
        );
        for (line, _) in ran.requests {
            let query = line.split_once('?').map(|(_, query)| query);
            let mut query = query.unwrap_or_default().split('&');
            assert!(query.any(|q| q == "dc=dc2"), "{args:?}: {line}");
        }
    }
}

// req: CLI-003 (golden file `kv-import-empty-list`)
#[test]
fn an_import_of_nothing_says_so() {
    let (ran, out) = kv(&["import", "[]"], b"", vec![]);
    let want = "[WARN] there is no entry in DATA: nothing was imported\n";
    assert_eq!((ran.exit, &*out, &*ran.err), (Exit::Ok, &b""[..], want));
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
