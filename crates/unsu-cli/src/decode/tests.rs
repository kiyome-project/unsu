use std::fs;
use std::io::{self, Write};

use kiyome_codec::to_vec;
use kiyome_snapshot::{Configuration, SnapshotMeta, StateBin, write_archive, write_archive_with};
use serde_json::Value;
use unsu_structs::{ChunkInfo, HealthCheck, HealthCheckDefinition, go};

use super::*;
use crate::command::tests::{agent_case, talk, unsu};
use crate::snapshot::tests::{bad, reference, text};

/// A snapshot with `records`.
fn snapshot(records: &[(u8, Vec<u8>)]) -> Vec<u8> {
    let meta = SnapshotMeta::new(2, 55, 1_797_848_504_396, Configuration::default(), 1);
    let mut state = Vec::new();
    StateBin::write_header(&mut state, 55).expect("a header");
    for (kind, raw) in records {
        StateBin::write_record(&mut state, *kind, raw);
    }
    write_archive(Vec::new(), &meta, &state, 0).expect("an archive")
}

/// `value` as it stands in a record.
fn raw(value: &impl Serialize) -> Vec<u8> {
    to_vec(value).expect("encoded")
}

/// `unsu snapshot decode` of a file with `data`.
fn decoded(data: &[u8]) -> (Exit, String, String) {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("d.snap");
    fs::write(&file, data).expect("written");
    unsu(&["snapshot", "decode", text(&file)])
}

fn golden() -> String {
    let path = "/../../fixtures/cli/agent/decode.stdout";
    fs::read_to_string(format!("{}{path}", env!("CARGO_MANIFEST_DIR"))).expect("the output")
}

// req: CLI-001, CLI-003, SEC-004 (ruling M13-Q11): the recorder masked the key as `<key>`.
#[test]
fn as_recorded_but_for_the_key() {
    let (exit, out, err) = decoded(&reference());
    assert_eq!((exit, &*err), (Exit::Ok, ""));
    let golden = golden();
    let want = golden.replace("\"PrivateKey\":\"<key>\"", "\"PrivateKey\":\"hidden\"");
    assert_ne!(golden, want);
    for (got, want) in out.lines().zip(want.lines()) {
        assert_eq!(got, want);
    }
    assert_eq!(out, want);
    for case in ["decode-missing", "decode-none", "decode-two"] {
        let (got, want) = agent_case(case, |_| (200, String::new()));
        assert_eq!(got, want, "{case}");
    }
    let (_, want) = agent_case("decode-junk", |_| (200, String::new()));
    assert_eq!(decoded(b"this is no snapshot"), want);
}

// req: CLI-001, SEC-004 (ruling M13-Q11)
#[test]
fn decode_prints_no_private_key() {
    let mark = "test-mark-5e1f";
    let state = CAConsulProviderState {
        id: "a".to_owned(),
        private_key: format!("-----BEGIN EC PRIVATE KEY-----\n{mark}\n"),
        ..Default::default()
    };
    let config: CAConfiguration = serde_json::from_value(json!({
        "Provider": "consul",
        "State": {"vault_token": mark},
    }))
    .expect("a config");
    let mut register = RegisterRequest {
        node: "n1".to_owned(),
        token: mark.to_owned(),
        ..Default::default()
    };
    register.node_meta = Some(
        [("app-token".to_owned(), mark.to_owned())]
            .into_iter()
            .collect(),
    );
    let header = [("Authorization".to_owned(), vec![mark.to_owned()])];
    register.check = Some(Box::new(HealthCheck {
        definition: HealthCheckDefinition {
            header: Some(header.into_iter().collect()),
            ..Default::default()
        },
        ..Default::default()
    }));
    let chunk = ChunkInfo {
        data: Some(go::Bytes(mark.as_bytes().to_vec())),
        op_num: 7,
        ..Default::default()
    };
    let chunks = ChunkingState {
        chunk_map: Some([(7, vec![chunk])].into_iter().collect()),
    };
    let secret = raw(&json!({"SecretID": mark, "Anything": mark}));
    let records = [
        (14, raw(&state)),
        (15, raw(&config)),
        (0, raw(&register)),
        (29, raw(&chunks)),
        // Its type is known, but not what is in it; and one that nobody knows.
        (17, secret.clone()),
        (2, secret.clone()),
        (99, secret.clone()),
    ];
    let (exit, out, err) = decoded(&snapshot(&records));
    assert_eq!((exit, &*err), (Exit::Ok, ""));
    let base64 = serde_json::to_string(&go::Bytes(mark.into())).expect("Base64");
    for mark in [mark, "PRIVATE KEY", base64.trim_matches('"')] {
        assert!(!out.contains(mark), "{out}");
    }
    let lines: Vec<Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).expect("JSON"))
        .collect();
    assert_eq!(lines.len(), 1 + records.len());
    assert_eq!(lines[1]["Data"]["PrivateKey"], "hidden");
    assert_eq!(lines[2]["Data"]["State"]["vault_token"], "hidden");
    assert_eq!(lines[3]["Data"]["Token"], "hidden");
    assert_eq!(lines[4]["Data"]["ChunkMap"]["7"][0]["OpNum"], 7);
    let size = secret.len();
    assert_eq!(
        lines[5],
        json!({"Data": {"Size": size}, "Type": "ACLToken"})
    );
    assert_eq!(
        lines[7],
        json!({"Data": {"Size": size}, "Type": "Unknown(99)"})
    );
}

/// The registration of a check with this definition.
fn checked(definition: HealthCheckDefinition, output: &str) -> Vec<u8> {
    let check = HealthCheck {
        definition,
        output: output.to_owned(),
        ..Default::default()
    };
    raw(&RegisterRequest {
        check: Some(Box::new(check)),
        ..Default::default()
    })
}

// req: CLI-001, SEC-004 (ruling M13-Q11a)
#[test]
fn decode_hides_what_a_check_sends() {
    const MARK: &str = "test-mark-5e1f";
    let of = |change: &dyn Fn(&mut HealthCheckDefinition)| {
        let mut definition = HealthCheckDefinition::default();
        change(&mut definition);
        checked(definition, "")
    };
    let url = |url: &str| of(&|d| d.http = url.replace("MARK", MARK));
    let header = |name: &str| {
        let all = [(name.to_owned(), vec![MARK.to_owned()])];
        of(&|d| d.header = Some(all.iter().cloned().collect()))
    };
    let proxy = json!({"Node": "n", "Service": {"Proxy": {"Config": {
        "a": {"api_key": MARK, "accessKeys": [MARK], "Credentials": {"x": MARK}, "db-passwd": MARK},
        "number_token": 51_015_101, "plain": "shown"}}}});
    let output = format!("Get \"http://u:{MARK}@h/?k={MARK}\": no, and wss://h?{MARK} too");
    for (data, want) in [
        (header("X-Api-Key"), r#""Header":{"X-Api-Key":["hidden"]}"#),
        (header("x"), r#""Header":{"x":["hidden"]}"#),
        (of(&|d| d.body = MARK.to_owned()), r#""Body":"hidden""#),
        (url("http://h:80/a?"), r#""http://h:80/a?""#),
        (
            url("http://h/p?token=MARK&b=\"MARK#MARK"),
            r#""http://h/p?hidden""#,
        ),
        (url("http://h/p#MARK"), r#""http://h/p#hidden""#),
        (url("http://h/?k=a'MARK"), r#""http://h/?hidden""#),
        (url("http://u:MARK@h:80/"), r#""http://hidden""#),
        (url("http://u:1/MARK@h/"), r#""http://hidden""#),
        (url("http://MARK/x@h/"), r#""http://hidden""#),
        (url("http://u:a MARK@h/"), r#""http://hidden""#),
        (raw(&proxy), r#""number_token":"hidden","plain":"shown""#),
        (
            checked(HealthCheckDefinition::default(), &output),
            r#""Get \"http://hidden""#,
        ),
        (
            checked(
                HealthCheckDefinition::default(),
                &format!("HTTP GET http://u:a'{MARK}@h/: 200 OK"),
            ),
            r#""HTTP GET http://hidden""#,
        ),
        (
            checked(
                HealthCheckDefinition::default(),
                &format!("parse \"http://u:{MARK} {MARK}@h/\": invalid userinfo"),
            ),
            r#""parse \"http://hidden""#,
        ),
        (
            checked(
                HealthCheckDefinition::default(),
                &format!("http://h/ said {MARK}"),
            ),
            r#""http://hidden""#,
        ),
        // One looks for these in an archive.
        (
            of(&|d| d.script_args = Some(vec!["curl".to_owned(), "http://h/?a=b".to_owned()])),
            r#""ScriptArgs":["curl","http://h/?a=b"]"#,
        ),
    ] {
        let (exit, out, err) = decoded(&snapshot(&[(0, data)]));
        assert_eq!((exit, &*err), (Exit::Ok, ""));
        let out = out.replace("\\u0026", "&");
        assert!(out.contains(want), "{want}: {out}");
        assert!(!out.contains(MARK) && !out.contains("51015101"), "{out}");
    }
}

// req: CLI-001, SEC-004 (ruling M13-Q11a)
#[test]
fn a_secret_is_known_by_its_name_in_any_form() {
    const MARK: &str = "test-mark-5e1f";
    let names = "private_key_pem,privateKeyPem,tls_key_pem,client_key,encryption_key,gossip_key,\
                 hmac_key,token_value,db_pass,pass,pwd,DB_PWD,api.key,api key,X-Vault-Tokens,\
                 MY SECRET (old),redis/password:1,wifi-psk";
    let pem = format!("-----BEGIN PRIVATE KEY-----\n{MARK}\n-----END PRIVATE KEY-----\n");
    let mut meta: serde_json::Map<String, Value> = names
        .split(',')
        .map(|name| (name.to_owned(), json!(MARK)))
        .collect();
    let count = meta.len();
    meta.insert("plain".to_owned(), json!(pem));
    meta.insert("envoy".to_owned(), json!(json!({"tls": pem}).to_string()));
    let shown = json!({"compass_rose": "a", "passing": "b", "monkey": "c", "key": "d"});
    meta.extend(shown.as_object().expect("an object").clone());
    let data = json!({"Node": "n", "NodeMeta": meta, "Check": {"Definition": {
        "ScriptArgs": ["sh", pem]}}});
    let (exit, out, err) = decoded(&snapshot(&[(0, raw(&data))]));
    assert_eq!((exit, &*err), (Exit::Ok, ""));
    assert!(!out.contains(MARK), "{out}");
    let line: Value = serde_json::from_str(out.lines().nth(1).expect("a line")).expect("JSON");
    let got = line["Data"]["NodeMeta"].as_object().expect("an object");
    let hidden = got.values().filter(|v| *v == "hidden").count();
    assert_eq!(hidden, count + 2, "{out}");
    for (name, value) in shown.as_object().expect("an object") {
        assert_eq!(got[name], *value, "{name}");
    }
    let args = &line["Data"]["Check"]["Definition"]["ScriptArgs"];
    assert_eq!(*args, json!(["sh", "hidden"]));
}

// req: CLI-001, SEC-004 (ruling M13-Q11a): the codec and serde quote what they do not take.
#[test]
fn an_error_of_decode_quotes_nothing() {
    let mark = "test-mark-5e1f";
    let list = json!([mark]);
    for (kind, data) in [
        (14, json!({"PrivateKey": {mark: mark}})),
        (14, json!({"CreateIndex": mark})),
        (0, json!({"Token": list, "Node": "n"})),
        (0, json!({"Check": mark})),
        (15, json!({"Config": mark})),
        (6, json!(mark)),
    ] {
        let (exit, out, err) = decoded(&snapshot(&[(kind, raw(&data))]));
        assert_eq!(exit, Exit::Error, "{data}: {out}");
        assert!(!out.contains(mark) && !err.contains(mark), "{out}{err}");
        let want = format!(
            "Error extracting snapshot data: failed to decode msg type {}, error a value has the \
             wrong type\n",
            type_name(kind)
        );
        assert_eq!(err, want);
    }
}

// req: CLI-001 (M13 plan, Task 3)
#[test]
fn a_broken_record_ends_decode_with_1() {
    let index = raw(&json!({"Key": "kvs", "Value": 42}));
    let good = "{\"Data\":{\"Key\":\"kvs\",\"Value\":42},\"Type\":\"Index\"}\n";
    for (kind, raw, why) in [
        // A map that says it has one more.
        (16, index[1..].to_vec(), ""),
        (31, raw(&json!(["a list"])), "SystemMetadata"),
        (2, vec![0x81, 0xa3, b'K'], "KVS, error unexpected EOF"),
    ] {
        let (exit, out, err) = decoded(&snapshot(&[(16, index.clone()), (kind, raw)]));
        assert_eq!(exit, Exit::Error);
        assert!(out.contains(good), "{out}");
        let start = "Error extracting snapshot data: failed to decode msg type ";
        assert!(err.starts_with(&format!("{start}{why}")), "{err}");
        assert_eq!(err.lines().count(), 1, "{err}");
    }
    // A file that is not whole shows nothing.
    for (name, data, _) in bad() {
        let (exit, out, err) = decoded(&data);
        assert_eq!((exit, &*out), (Exit::Error, ""), "{name}");
        assert!(err.starts_with("Error reading snapshot: "), "{name}: {err}");
    }
}

// req: CLI-001
#[test]
fn what_others_wrote_is_no_order_for_the_terminal() {
    let odd = json!({"Key": "<a>\u{1b}[2J\u{202e}\u{9b}", "Value": 1});
    let (_, out, _) = decoded(&snapshot(&[(16, raw(&odd))]));
    let line = out.lines().nth(1).expect("a line");
    assert!(line.is_ascii(), "{line}");
    let mut back: Value = serde_json::from_str(line).expect("JSON");
    assert_eq!(back["Data"].take(), odd);
}

/// The most memory that this process had, in KiB.
fn peak() -> usize {
    let status = fs::read_to_string("/proc/self/status").expect("Linux");
    let line = status.lines().find_map(|l| l.strip_prefix("VmHWM:"));
    let size = line.and_then(|l| l.split_whitespace().next());
    size.and_then(|n| n.parse().ok()).expect("a size")
}

// req: CLI-001 (M13 plan, Task 3): 64 MiB of records. `nextest` gives each test its own process.
#[test]
fn decode_reads_a_large_archive_in_little_memory() {
    let index = raw(&json!({"Key": "k".repeat(1000), "Value": 42}));
    let meta = SnapshotMeta::new(2, 55, 1, Configuration::default(), 1);
    let mut head = Vec::new();
    StateBin::write_header(&mut head, 55).expect("a header");
    let mut record = Vec::new();
    StateBin::write_record(&mut record, 16, &index);
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("large.snap");
    let count = 64 * 1024;
    let size = u64::try_from(head.len() + count * record.len()).expect("a size");
    let to = fs::File::create(&file).expect("a file");
    let written = write_archive_with(to, &meta, size, 0, |out| {
        out.write_all(&head)?;
        (0..count).try_for_each(|_| out.write_all(&record))
    });
    written.expect("an archive");
    let before = peak();
    let mut lines = Lines(0);
    let args = ["snapshot", "decode", text(&file)].map(std::ffi::OsStr::new);
    let ran = talk(&args, b"", &mut lines, Vec::new());
    assert_eq!((ran.exit, &*ran.err), (Exit::Ok, ""));
    assert_eq!(lines.0, count + 1);
    let more = peak() - before;
    assert!(more < 16 * 1024, "{more} KiB");
}

// req: CLI-001 (M13 plan, "What a small input can cost"): a file of some 40 KB with 10 million values took 6.5 GiB.
#[test]
fn a_small_file_of_many_values_is_refused() {
    const MAPS: u32 = 10_000_000;
    // `{"Config": {"x": [{"a": null}, ...]}}`
    let mut record = b"\x81\xa6Config\x81\xa1x\xdd".to_vec();
    record.extend(MAPS.to_be_bytes());
    record.resize(record.len() + 4 * MAPS as usize, 0);
    for map in record[15..].as_chunks_mut().0 {
        *map = *b"\x81\xa1a\xc0";
    }
    let size = record.len();
    let file = snapshot(&[(15, record)]);
    assert!(file.len() < 100_000, "{}", file.len());
    let before = peak();
    let (exit, _, err) = decoded(&file);
    assert_eq!(exit, Exit::Error);
    let why = "failed to decode msg type ConnectCAConfig, error too large to decode\n";
    assert!(err.ends_with(why), "{err}");
    // The record is held, in a buffer of up to twice its size, and what was decoded up to the limit.
    let more = peak().saturating_sub(before);
    println!("{more} KiB for a record of {size} bytes");
    assert!(more < 512 * 1024, "{more} KiB");
}

/// Counts lines.
struct Lines(usize);

impl Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.split(|b| *b == b'\n').count() - 1;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
