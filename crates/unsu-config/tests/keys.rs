//! The known-key table (ruling M4c-Q23; config.md §2, §9.2).

mod common;

use common::{err, hcl, server_hcl};
use unsu_config::load;

// req: AGT-001, ARC-6
#[test]
fn unknown_key_is_rejected_with_its_name() {
    assert_eq!(err(&hcl("bogus = 1")), "invalid config key bogus");
    assert_eq!(
        err(&hcl("raft_logstore {\n  zzz = 1\n}")),
        "invalid config key raft_logstore.zzz"
    );
    assert_eq!(
        err(&hcl("retry-join = []")),
        "invalid config key retry-join"
    );
    assert_eq!(
        err(&hcl("ports {\n  bogus = 1\n}")),
        "invalid config key ports.bogus"
    );
    assert_eq!(
        err(&hcl("tls {\n  defaults {\n    x = 1\n  }\n}")),
        "invalid config key tls.defaults.x"
    );
}

// req: AGT-001, ARC-6
#[test]
fn wrong_type_names_the_path() {
    for (fragment, want) in [
        (
            "ports {\n  dns = \"x\"\n}",
            "'ports.dns' expected type 'int', got unconvertible type 'string'",
        ),
        (
            "server = 1",
            "'server' expected type 'bool', got unconvertible type 'int'",
        ),
        (
            "datacenter = true",
            "'datacenter' expected type 'string', got unconvertible type 'bool'",
        ),
        (
            "retry_join = \"a\"",
            "'retry_join' expected type 'slice', got unconvertible type 'string'",
        ),
        (
            "retry_join = [1]",
            "'retry_join[0]' expected type 'string', got unconvertible type 'int'",
        ),
        (
            "node_meta = []",
            "'node_meta' expected type 'map', got unconvertible type 'slice'",
        ),
        (
            "node_meta {\n  a = 1.5\n}",
            "'node_meta.a' expected type 'string', got unconvertible type 'float64'",
        ),
        (
            "ports = 1",
            "'ports' expected type 'map', got unconvertible type 'int'",
        ),
        (
            "raft_snapshot_interval = 5",
            "'raft_snapshot_interval' expected type 'string', got unconvertible type 'int'",
        ),
    ] {
        assert_eq!(err(&hcl(fragment)), want, "{fragment}");
    }
}

// req: AGT-001
#[test]
fn mixed_case_key_is_ignored_with_a_warning() {
    let loaded = load(&hcl("DataCenter = \"x\"")).unwrap();
    assert_eq!(loaded.config.datacenter, "dc1");
    let named: Vec<_> = loaded
        .warnings
        .iter()
        .filter(|w| w.contains("DataCenter"))
        .collect();
    assert_eq!(named.len(), 1, "{:?}", loaded.warnings);
    let loaded = load(&hcl("Ports {\n  DNS = 1\n}")).unwrap();
    assert_eq!(loaded.config.ports.dns, 8600);
}

// req: AGT-001
#[test]
fn known_unused_keys_are_listed() {
    let loaded = load(&server_hcl(
        "dns_config {\n  allow_stale = true\n}\nservice {\n  name = \"web\"\n}\nacl {\n  tokens {\n    default = \"t\"\n  }\n}",
    ))
    .unwrap();
    for key in ["dns_config.allow_stale", "service", "acl.tokens.default"] {
        assert!(
            loaded.ignored.iter().any(|k| k == key),
            "{key}: {:?}",
            loaded.ignored
        );
    }
    assert!(!loaded.ignored.iter().any(|k| k == "server"));
}

// req: AGT-001, ARC-6
#[test]
fn dotted_key_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    for (json, path) in [
        (
            r#"{"tls.defaults.verify_incoming": true}"#,
            "tls.defaults.verify_incoming",
        ),
        (
            r#"{"tls": {"defaults.verify_incoming": true}}"#,
            "tls.defaults.verify_incoming",
        ),
        (r#"{"node_meta.a": "1"}"#, "node_meta.a"),
    ] {
        let file = dir.path().join("d.json");
        std::fs::write(&file, json).unwrap();
        let mut s = hcl("");
        s.sources = vec![unsu_config::Source::File(file)];
        assert_eq!(err(&s), format!("invalid config key {path}"), "{json}");
    }
}
