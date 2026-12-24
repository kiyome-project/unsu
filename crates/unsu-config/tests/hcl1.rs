//! HCL1 forms in config files and `-hcl` fragments (ruling M4d-Q121).
#![allow(clippy::unwrap_used, clippy::panic)] // test-only helpers

mod common;

use common::{err, field, golden, hcl, server_hcl, sources_from_cmd};
use serde_json::Value;
use unsu_config::{Source, Sources, load};

/// Recorded fields that `Config` does not hold: `RaftLogStoreConfig` (its keys
/// are in `Loaded::ignored`) and timings that openraft lacks or unsu sets
/// itself (config.md §9.7, ruling M4d-Q69).
const NOT_IN_CONFIG: [&str; 5] = [
    "RaftLogStoreConfig",
    "ConsulRaftHeartbeatTimeout",
    "ConsulRaftLeaderLeaseTimeout",
    "ConsulServerHealthInterval",
    "ConsulCoordinateUpdatePeriod",
];

// req: AGT-001
#[test]
fn hcl1_fragments_of_the_goldens_load() {
    let mut loaded = 0;
    for entry in std::fs::read_dir(common::fixtures().join("golden")).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        let Some(case) = name.strip_suffix(".cmd") else {
            continue;
        };
        let cmd = golden(&name);
        if !cmd.contains(" -hcl=") {
            continue;
        }
        let s = sources_from_cmd(&cmd);
        if case == "mult-0" {
            let log = golden("mult-0.log");
            assert_eq!(err(&s), log.trim_end().trim_start_matches("==> "));
            continue;
        }
        let l = load(&s).unwrap_or_else(|e| panic!("{case}: {e}"));
        for line in golden(&format!("{case}.fields")).lines() {
            let (name, value) = line.split_once(" = ").unwrap();
            if !NOT_IN_CONFIG.contains(&name) {
                let want: Value = serde_json::from_str(value).unwrap();
                assert_eq!(field(&l.config, name), want, "{case}: {name}");
            }
        }
        let logstore: Vec<_> = l
            .ignored
            .iter()
            .filter_map(|k| k.strip_prefix("raft_logstore."))
            .collect();
        let want: &[&str] = match case {
            "raft-boltdb" => &["backend", "boltdb.no_freelist_sync", "disable_log_cache"],
            "raft-set" => &[
                "backend",
                "verification.enabled",
                "verification.interval",
                "wal.segment_size_mb",
            ],
            _ => &[],
        };
        assert_eq!(logstore, want, "{case}");
        loaded += 1;
    }
    assert_eq!(loaded, 14);
}

// req: AGT-001
#[test]
fn duplicate_attribute_keeps_the_later_value() {
    // `dup.hcl` of config.md §7.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dup.hcl");
    std::fs::write(
        &path,
        "server=true\nbootstrap_expect=3\ndata_dir=\"/x\"\nbootstrap_expect=1\n",
    )
    .unwrap();
    let dup = load(&Sources {
        sources: vec![Source::File(path)],
        ..Sources::default()
    })
    .unwrap();
    assert!(dup.config.bootstrap);
    assert!(
        dup.warnings
            .iter()
            .any(|w| w.contains("BootstrapExpect is set to 1")),
        "{:?}",
        dup.warnings
    );

    // An empty list adds and removes nothing, behind an object too (unsu's own reading).
    let c = load(&hcl("tls { defaults { ca_file = \"/a\" } } tls = []"))
        .unwrap()
        .config;
    assert_eq!(c.tls.defaults.ca_file.unwrap().to_str(), Some("/a"));

    // One name in two blocks is no duplicate.
    let c = load(&server_hcl(
        "tls { defaults { ca_file = \"/a\" } internal_rpc { ca_file = \"/b\" ca_file = \"/c\" } }",
    ))
    .unwrap()
    .config;
    assert_eq!(c.tls.defaults.ca_file.unwrap().to_str(), Some("/a"));
    assert_eq!(c.tls.internal_rpc.ca_file.unwrap().to_str(), Some("/c"));
}

// req: AGT-001, ARC-6
#[test]
fn errors_name_line_and_column() {
    for (text, line, column) in [
        ("server = true ui = true\nports { dns = 1 http = }", 2, 24),
        ("server = true ui = ]", 1, 20),
        ("ui = true\nui = false server = true\n\nports = [", 4, 10),
        ("node_name = \"a\"\nserver = true\nui = ]\n", 3, 6),
    ] {
        assert_eq!(
            err(&hcl(text)),
            format!("failed to parse -hcl: syntax error at line {line}, column {column}"),
            "{text}"
        );
    }
    // Characters, not bytes, and never column 0.
    for (text, line, column) in [("{\"é\": é}", 1, 7), ("{\n", 2, 1)] {
        assert_eq!(
            err(&hcl(text)),
            format!("failed to parse -hcl: syntax error at line {line}, column {column}"),
            "{text}"
        );
    }
    assert_eq!(
        err(&hcl("ports { dns = 08600 }")),
        "failed to parse -hcl: not an octal number at line 1, column 15"
    );
    // ruling: M4d-Q121, strict JSON.
    for text in ["{\"ui\": null}", "{\"ui\":0,\"ui\":1}"] {
        let e = err(&hcl(text));
        assert!(
            e.starts_with("failed to parse -hcl: null or a repeated name at line 1, column 1"),
            "{e}"
        );
    }
}

// req: ARC-6, SEC-004
#[test]
fn hcl1_errors_never_echo_key_material() {
    let key = "unsu-test-key-not-a-secret-00010";
    for text in [
        format!("server = true encrypt = \"{key}\" ]"),
        format!("server = true encrypt = \"{key}"),
        format!("encrypt = \"{key}\" encrypt = \"{key}\" encrypt = [\"{key}\""),
        format!("encrypt = \"{key}\" encrypt = true"),
        format!("encrypt = {key}"),
        format!("{{\"encrypt\": \"{key}\", \"encrypt\": \"{key}\"}}"),
        format!("{{\"encrypt\": \"{key}\" {key}}}"),
    ] {
        let e = load(&hcl(&text)).unwrap_err();
        for shown in [e.to_string(), format!("{e:?}")] {
            assert!(shown.contains(" at line 1, column "), "{shown}");
            assert!(!shown.contains(key), "{shown}");
        }
    }
}
