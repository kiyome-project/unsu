use std::fs;

use kiyome_snapshot::{Configuration, SnapshotMeta, write_archive};

use super::*;
use crate::command::tests::{golden, unsu};
use crate::snapshot::tests::{bad, gzip, reference, text};

/// A snapshot with `records`, as `archive(stripped(base), …)` of `fixtures/cli/more_f4.py` makes it.
fn snapshot_of(id: &str, records: &[u8]) -> Vec<u8> {
    let meta = SnapshotMeta {
        version: 1,
        id: id.to_owned(),
        index: 55,
        term: 2,
        peers: Vec::new(),
        configuration: Configuration { servers: vec![] },
        configuration_index: 1,
        size: 0,
    };
    let mut state = Vec::new();
    StateBin::write_header(&mut state, 55).expect("a header");
    state.extend(records);
    write_archive(Vec::new(), &meta, &state, 0).expect("an archive")
}

fn snapshot(records: &[u8]) -> Vec<u8> {
    snapshot_of("2-55-1797848504396", records)
}

/// `kv` of `fixtures/cli/more_f4.py`: a record with a value of `n` bytes.
fn kv(key: &str, n: usize) -> Vec<u8> {
    let word = |text: &str| {
        let len = u8::try_from(text.len()).expect("a short text");
        let head = if len < 32 {
            vec![0xa0 | len]
        } else {
            vec![0xda, 0, len]
        };
        [&*head, text.as_bytes()].concat()
    };
    let mut record = vec![KVS, 0x86];
    record.extend([word("Key"), word(key), word("Value"), vec![0xdb]].concat());
    record.extend(u32::try_from(n).expect("a size").to_be_bytes());
    record.resize(record.len() + n, b'x');
    for (name, number) in [
        ("Flags", 0_u64),
        ("LockIndex", 0),
        ("CreateIndex", 1),
        ("ModifyIndex", 1),
    ] {
        record.extend(word(name));
        record.push(0xcf);
        record.extend(number.to_be_bytes());
    }
    record
}

/// The keys of the case "details".
fn details() -> Vec<u8> {
    let keys = [
        ("a/b/c", 10),
        ("a/b/d", 20),
        ("a/x", 30),
        ("b", 40),
        ("c/", 50),
        ("/lead/x", 60),
        ("a/b", 5),
        ("z/y/x/w", 70),
    ];
    snapshot(&keys.map(|(key, n)| kv(key, n)).concat())
}

/// `unsu snapshot inspect FLAGS` on a file with `data`.
fn inspected(data: &[u8], flags: &[&str]) -> (Exit, String, String) {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("i.snap");
    fs::write(&file, data).expect("written");
    let args = [&["snapshot", "inspect"], flags, &[text(&file)]].concat();
    let (exit, out, err) = unsu(&args);
    (exit, out, err.replace(text(&file), "FILE"))
}

fn shown(data: &[u8], flags: &[&str]) -> String {
    let (exit, out, err) = inspected(data, flags);
    assert_eq!((exit, &*err), (Exit::Ok, ""), "{flags:?}");
    out
}

/// What `fixtures/cli/more/f15-inspect.txt` has on standard output, by title and flags.
fn recorded() -> Vec<(String, Vec<String>, String)> {
    let path = "/../../fixtures/cli/more/f15-inspect.txt";
    let all = fs::read_to_string(format!("{}{path}", env!("CARGO_MANIFEST_DIR")));
    let all = all.expect("the recording");
    let cases = all.split("\n## ").map(|case| {
        let (head, rest) = case.split_once('\n').expect("a case");
        let (title, line) = head
            .split_once(": consul snapshot inspect")
            .expect("a command");
        let flags = line.split_whitespace().filter(|w| w.starts_with('-'));
        let out = rest.lines().filter_map(|l| l.strip_prefix("stdout: "));
        let out = out.flat_map(|l| [l, "\n"]).collect();
        let title = title.trim_start_matches("## ").to_owned();
        (title, flags.map(str::to_owned).collect(), out)
    });
    cases.collect()
}

// req: SNAP-003, CLI-003 (golden files `snapshot-inspect*`)
#[test]
fn the_golden_files() {
    let dir = tempfile::tempdir().expect("a directory");
    let (good, junk) = (dir.path().join("a.snap"), dir.path().join("junk"));
    fs::write(&good, reference()).expect("written");
    fs::write(&junk, [b'x'; 100]).expect("written");
    let good = text(&good);
    let cases: &[(&str, &[&str])] = &[
        ("snapshot-inspect", &[good]),
        ("snapshot-inspect-json", &["-format=json", good]),
        ("snapshot-inspect-kvdetails", &["-kvdetails", good]),
        ("snapshot-inspect-kvdepth-alone", &["-kvdepth=1", good]),
        ("snapshot-inspect-bad-format", &["-format=bogus", good]),
        ("snapshot-inspect-junk", &[text(&junk)]),
        ("snapshot-inspect-missing", &["/tmp/nonexist.snap"]),
        ("snapshot-inspect-no-file", &[]),
    ];
    for (case, args) in cases {
        let (exit, out, err) = unsu(&[&["snapshot", "inspect"], *args].concat());
        let code = golden(&format!("{case}.code"));
        assert_eq!(exit == Exit::Ok, code.trim() == "0", "{case}: {err}");
        assert!(matches!(exit, Exit::Ok | Exit::Error));
        assert_eq!(out, golden(&format!("{case}.stdout")), "{case}");
        assert_eq!(err, golden(&format!("{case}.stderr")), "{case}");
    }
}

// req: SNAP-003, CLI-003 (`fixtures/cli/more/f15-inspect.txt`)
#[test]
fn what_was_recorded() {
    let empty = kv("k", 0).len();
    let mut seen = [0; 5];
    for (title, flags, want) in recorded() {
        let flags: Vec<_> = flags.iter().map(String::as_str).collect();
        let number = |before: &str, after: &str| {
            let number = title.strip_prefix(before)?.strip_suffix(after)?;
            number.parse::<usize>().ok()
        };
        // Of some cases only the lines with these beginnings are kept.
        let (kind, data, lines): (_, _, &[&str]) =
            if let Some(all) = number("records of ", " bytes in all") {
                let lines: &[&str] = &["Type", "KVS", "Total", "Size"];
                (0, snapshot(&kv("k", all - empty)), lines)
            } else if let Some(kind) = number("a record of type ", "") {
                let kind = u8::try_from(kind).expect("a type");
                (
                    1,
                    snapshot(&[&[kind][..], b"\x81\xa3Key\xa1k"].concat()),
                    &[],
                )
            } else if let Some(order) = title.strip_prefix("equal sizes, the types in the order ") {
                let kinds = order.trim_matches(['(', ')']).split(", ").enumerate();
                let records = kinds.flat_map(|(i, kind)| {
                    let mut record = kv("k", if i == 0 { 88 } else { 100 });
                    record[0] = kind.parse().expect("a type");
                    record
                });
                let lines: &[&str] = &["Type", "KVS", "Tombstone", "ACL", "Total", "Size"];
                (2, snapshot(&records.collect::<Vec<_>>()), lines)
            } else if let Some(order) = title.strip_prefix("equal sizes, the keys ") {
                let keys = order.split(' ').enumerate();
                let records = keys.flat_map(|(i, key)| kv(key, if i == 0 { 88 } else { 100 }));
                let lines: &[&str] = &["Key", "a ", "b ", "c ", "d "];
                (3, snapshot(&records.collect::<Vec<_>>()), lines)
            } else if !flags.contains(&"-kvdepth=-1")
                && ["details", "-kvfilter alone", "-format=json alone"].contains(&&*title)
            {
                (4, details(), &[])
            } else {
                continue;
            };
        let kept =
            |line: &str| lines.is_empty() || lines.iter().any(|l| line.trim_start().starts_with(l));
        let out = shown(&data, &flags);
        let out = out.split_inclusive('\n').filter(|l| kept(l));
        assert_eq!(out.collect::<String>(), want, "{title} {flags:?}");
        seen[kind] += 1;
    }
    assert_eq!(seen, [14, 11, 4, 4, 13]);
}

// req: SNAP-003 (`snapshot.md` §5)
#[test]
fn names_of_all_types() {
    let path = "/../../docs/protocol/snapshot.md";
    let doc = fs::read_to_string(format!("{}{path}", env!("CARGO_MANIFEST_DIR"))).expect("it");
    let mut named = 0;
    for line in doc.lines() {
        let cells: Vec<_> = line
            .split('|')
            .map(|c| c.trim().trim_matches('`'))
            .collect();
        if let [_, id, _, label, _, _, _, _] = *cells
            && let Ok(id) = id.parse::<u8>()
            && !label.is_empty()
            && !label.starts_with("(no label")
        {
            assert_eq!(type_name(id), label, "{line}");
            named += 1;
        }
    }
    assert!(named >= 40, "{named}");
    for unknown in [37, 45, 255] {
        assert_eq!(type_name(unknown), format!("Unknown({unknown})"));
    }
}

// req: SNAP-003 (ruling M7-Q27)
#[test]
fn sizes() {
    for (bytes, want) in [
        (0, "0B"),
        (1023, "1023B"),
        (1024, "1KB"),
        (1087, "1.1KB"),
        (1_048_575, "1024KB"),
        (1 << 20, "1MB"),
        (3 << 29, "1.5GB"),
        (5 << 40, "5120GB"),
    ] {
        assert_eq!(size(bytes), want);
    }
}

// req: SNAP-001, SNAP-003, CLI-003 (`fixtures/cli/more/f15-inspect.txt`; ruling M7-Q27)
#[test]
fn a_damaged_file_shows_nothing() {
    let fails = |what: &str, data: &[u8], want: &str| {
        let (exit, out, err) = inspected(data, &["-kvdetails"]);
        assert_eq!((exit, &*out), (Exit::Error, ""), "{what}");
        assert_eq!(err, format!("Error {want}\n"), "{what}");
    };
    for (what, data, want) in bad() {
        fails(what, &data, &format!("reading snapshot: {want}"));
    }
    let extracting = "extracting snapshot data: ";
    let failed = format!("{extracting}failed to decode msg type");
    let cut = |record: &[u8]| snapshot(&[&*kv("a", 9), record].concat());
    let record = kv("k", 100);
    let data = cut(&record[..record.len() - 5]);
    fails(
        "a cut record",
        &data,
        &format!("{failed} KVS, error unexpected EOF"),
    );
    // A length of 4 GiB that is a lie, in a type without a name.
    let data = cut(&[200, 0xdb, 0xff, 0xff, 0xff, 0xff, b'x']);
    let want = format!("{failed} Unknown(200), error unexpected EOF");
    fails("a length that lies", &data, &want);
    let (_, _, err) = inspected(&cut(&[KVS, 0xc1]), &[]);
    assert!(
        err.starts_with(&format!("Error {failed} KVS, error ")),
        "{err}"
    );
    let (exit, out, err) = inspected(&snapshot(b"\x02\x81\xa3Key\x01"), &["-kvdetails"]);
    assert_eq!((exit, &*out), (Exit::Error, ""));
    assert!(
        err.starts_with(&format!("Error {failed} KVS, error ")),
        "{err}"
    );
}

// req: SNAP-001 (`fixtures/cli/more/f15-inspect.txt`)
#[test]
fn members_that_miss() {
    let mut tar = Vec::new();
    let read = flate2::read::GzDecoder::new(&*reference()).read_to_end(&mut tar);
    read.expect("gzip");
    let place = |name: &str| {
        let starts = tar.chunks(512).position(|b| b.starts_with(name.as_bytes()));
        starts.expect("a member") * 512
    };
    let (meta, state, sums) = (place("meta.json"), place("state.bin"), place("SHA256SUMS"));
    let reading = "Error reading snapshot: ";
    let integrity = "failed to read snapshot file: failed checking integrity of snapshot: ";
    for (tar, want) in [
        (
            tar[state..].to_vec(),
            format!("{integrity}hash check failed for \"meta.json\""),
        ),
        (
            [&tar[meta..state], &tar[sums..]].concat(),
            format!("{integrity}hash check failed for \"state.bin\""),
        ),
        (
            [&tar[..sums], &[0; 1024]].concat(),
            format!("{integrity}file missing for \"meta.json\""),
        ),
    ] {
        let (exit, out, err) = inspected(&gzip(&tar), &[]);
        assert_eq!((exit, &*out), (Exit::Error, ""));
        assert_eq!(err, format!("{reading}{want}\n"));
    }
}

// req: CLI-003 (`fixtures/cli/more/f15-inspect.txt`)
#[test]
fn wrong_arguments() {
    let dir = tempfile::tempdir().expect("a directory");
    let path = text(dir.path());
    let fails = |args: &[&str], want: &str| {
        let (exit, out, err) = unsu(&[&["snapshot", "inspect"], args].concat());
        assert_eq!((exit, &*out), (Exit::Error, ""), "{args:?}");
        assert_eq!(err, format!("{want}\n"), "{args:?}");
    };
    fails(&["a", "a"], "Too many arguments (expected 1, got 2)");
    let want = "Error reading snapshot: failed to decompress snapshot: read";
    fails(&[path], &format!("{want} {path}: is a directory"));
    let want = "Error opening snapshot file: open /dev/null: not a regular file";
    fails(&["/dev/null"], want);
    // unsu text: Consul crashes.
    fails(
        &["-kvdetails", "-kvdepth=-1", "a"],
        "-kvdepth must not be below 0",
    );
    assert_eq!(shown(&details(), &["-kvdepth=-1"]), shown(&details(), &[]));
}

// req: SNAP-003, SEC-004: the file can come from anywhere.
#[test]
fn nothing_reaches_the_terminal_as_it_is() {
    let evil = "\u{1b}]0;x\u{7}\n\u{9b}2J\u{7f}\u{202e}\u{feff}\u{e9}";
    let data = snapshot_of(evil, &kv(evil, 1));
    let out = shown(&data, &["-kvdetails"]);
    let bare = |text: &str| text.chars().any(|c| c.is_control() && c != '\n');
    assert!(!bare(&out) && !out.contains('\u{202e}'), "{out:?}");
    assert_eq!(out.lines().count(), 17, "{out}");
    assert!(
        out.contains(" ID           \\x1b]0;x\\x07\\n\\x9b2J\\x7f"),
        "{out}"
    );
    let out = shown(&data, &["-kvdetails", "-format=json"]);
    assert!(
        !bare(&out) && !out.contains(['\u{202e}', '\u{feff}']),
        "{out:?}"
    );
    assert!(
        out.contains("\\u009b2J\\u007f\\u202e\\ufeff\u{e9}\""),
        "{out}"
    );
    let json: serde_json::Value = serde_json::from_str(&out).expect("JSON");
    assert_eq!(
        (&json["Meta"]["ID"], &json["StatsKV"][0]["Name"]),
        (&evil.into(), &evil.into())
    );
    let (_, _, err) = inspected(&data, &["-format=\u{1b}x"]);
    assert!(err.ends_with("Unknown format: \\x1bx\n"), "{err:?}");
}

// req: SNAP-003, SEC-004
#[test]
fn memory_has_a_bound() {
    let megabyte = [b'x'; 1 << 10].repeat(1 << 10);
    let state = |head: &[u8], megabytes: usize| {
        let mut state = Vec::new();
        StateBin::write_header(&mut state, 1).expect("a header");
        state.extend(head);
        for _ in 0..megabytes {
            state.extend(&megabyte);
        }
        state
    };
    let counted = |state: &[u8], keys: Option<&Keys>| match count(&mut &*state, keys) {
        Ok(counts) => Ok(counts.types.values().map(|sum| sum.count).sum::<u64>()),
        Err(Fault::Other(why) | Fault::Record { why, .. }) => Err(why),
    };
    // One record of 60 MiB, and one that says 4 GiB: it ends before the 140 MiB behind it are read.
    let whole = state(&[4, 0xc6, 3, 0xc0, 0, 0], 60);
    assert_eq!(counted(&whole, None), Ok(1));
    let endless = state(&[4, 0xc6, 0xff, 0xff, 0xff, 0xff], 140);
    let want = "a record is larger than the limit of 67108864 bytes".to_owned();
    assert_eq!(counted(&endless, None), Err(want.clone()));
    let large = state(&[4, 0xc6, 4, 0x60, 0, 0], 70);
    assert_eq!(counted(&large, None), Err(want));
    // The reader takes more at once than the record that it is at.
    let mut two = state(&[4, 0xc6, 2, 0x80, 0, 0], 40);
    two.extend_from_within(state(&[], 0).len()..);
    two.extend(kv("k", 500_000).repeat(140));
    assert_eq!(counted(&two, None), Ok(142));
    // The largest record, right behind the header, and more than the reader takes at once behind it.
    let mut largest = state(&[4, 0xc6, 3, 0xff, 0xff, 0xfb], 64);
    largest.truncate(state(&[], 0).len() + 1 + (64 << 20));
    largest.extend(kv("k", 500_000).repeat(280));
    assert_eq!(counted(&largest, None), Ok(281));
    // Records that are whole add up to more.
    let many = kv("k", 900_000).repeat(80);
    assert_eq!(counted(&state(&many, 0), None), Ok(80));

    let long = "k".repeat(200);
    let keys: Vec<u8> = (0..300_000)
        .flat_map(|i| kv(&format!("{i}{long}"), 0))
        .collect();
    let keys = state(&keys, 0);
    let asked = |filter: &str| Keys {
        depth: 2,
        filter: filter.to_owned(),
    };
    let want = "too many names of keys: use a smaller -kvdepth, or -kvfilter".to_owned();
    assert_eq!(counted(&keys, Some(&asked(""))), Err(want));
    assert_eq!(counted(&keys, Some(&asked("1"))), Ok(300_000));
}

// req: SNAP-003: a header alone.
#[test]
fn no_records() {
    let out = shown(&snapshot(&[]), &["-kvdetails"]);
    assert!(out.ends_with(" Total                 0B\n"), "{out}");
    let (exit, _, err) = inspected(&gzip(&[0; 1024]), &[]);
    assert_eq!(exit, Exit::Error, "{err}");
    let mut state: &[u8] = b"\x80";
    let Err(Fault::Other(why)) = count(&mut state, None) else {
        panic!("a header without an index");
    };
    assert!(why.starts_with("snapshot state.bin header: "), "{why}");
}
