//! The known-key table (ruling M4c-Q23; config.md §2, §9.2).

mod common;

use common::{err, hcl, server_hcl};
use unsu_config::{Source, Sources, load};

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
            "'retry_join' source data must be an array or slice, got string",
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
        ("ports = 1", "'ports' expected a map or struct, got \"int\""),
        (
            "raft_snapshot_interval = 5",
            "'raft_snapshot_interval' expected type 'string', got unconvertible type 'int'",
        ),
    ] {
        assert_eq!(err(&hcl(fragment)), want, "{fragment}");
    }
}

// req: AGT-001, SEC-004
#[test]
fn a_key_counts_in_any_case() {
    // ruling: M4d-Q121, config.md §3.1, "Upper and lower case of names".
    let loaded = load(&hcl(
        "Verify_Incoming = true\nTLS {\n  Internal_RPC {\n    Cert_File = \"/c\"\n    Key_File = \"/k\"\n  }\n}",
    ))
    .unwrap();
    let acl = err(&hcl("ACL {\n  Enabled = true\n}"));
    assert!(acl.starts_with("acl.enabled = true"), "{acl}");
    let rpc = loaded.config.tls.internal_rpc;
    assert!(rpc.verify_incoming);
    assert_eq!(rpc.key_file.unwrap().to_str(), Some("/k"));
    assert!(loaded.warnings.is_empty(), "{:?}", loaded.warnings);

    for (fragment, path) in [
        // Two spellings of one key.
        ("tls {}\nTLS {}", "TLS"),
        ("Server = true\nSERVER = true", "Server"),
        (
            "acl {\n  enabled = true\n  Enabled = false\n}",
            "acl.Enabled",
        ),
        ("Foo = 1", "Foo"),
        ("Ports {\n  Foo = 1\n}", "ports.Foo"),
    ] {
        assert_eq!(
            err(&hcl(fragment)),
            format!("invalid config key {path}"),
            "{fragment}"
        );
    }
}

// req: AGT-001
#[test]
fn known_unused_keys_are_listed() {
    let loaded = load(&server_hcl(
        "dns_config {\n  prefer_namespace = true\n}\nacl {\n  tokens {\n    default = \"t\"\n  }\n}",
    ))
    .unwrap();
    for key in ["dns_config.prefer_namespace", "acl.tokens.default"] {
        assert!(
            loaded.ignored.iter().any(|k| k == key),
            "{key}: {:?}",
            loaded.ignored
        );
    }
    assert!(!loaded.ignored.iter().any(|k| k == "server"));
}

// req: AGT-001 (fixtures/server/m13/logs/e2keys-1.txt: a server of Consul runs with them)
#[test]
fn recorded_keys_of_a_server_are_no_error() {
    let loaded = load(&server_hcl(
        "cache {\n  entry_fetch_max_burst = 3\n  entry_fetch_rate = 5\n}\nconfig_entries {\n  bootstrap = \
         [{ kind = \"service-defaults\", name = \"late\", protocol = \"http\" }]\n}\ndefault_query_time = \
         \"200s\"\nmax_query_time = \"500s\"\ndisable_remote_exec = true\ntranslate_wan_addrs = true",
    ))
    .unwrap();
    let want = [
        "cache.entry_fetch_max_burst",
        "cache.entry_fetch_rate",
        "config_entries.bootstrap",
        "default_query_time",
        "max_query_time",
        "translate_wan_addrs",
    ];
    assert_eq!(loaded.ignored, want);
}

// req: AGT-001
#[test]
fn keys_without_an_effect_yet_are_listed_when_they_are_set() {
    let mut s = hcl(
        "client_addr = \"127.0.0.1\"\nui = true\nprimary_datacenter = \"dc1\"\nrejoin_after_leave = true",
    );
    let loaded = load(&s).unwrap();
    assert_eq!(loaded.ignored, ["primary_datacenter", "ui"]);
    // Read, for a listener that is not there yet. `domain` is in the name of a server's
    // certificate.
    let loaded = load(&hcl(
        "domain = \"d.example\"\ncert_file = \"/c\"\nkey_file = \"/k\"\nports {\n  dns = 1\n  http = 2\n  https = 3\n}",
    ))
    .unwrap();
    assert_eq!(loaded.ignored, [""; 0]);
    // In the catalog, from a file or as a flag.
    let hcl_meta = "node_meta {\n  rack = \"r1\"\n}\ncheck_update_interval = \"10s\"";
    let meta = load(&hcl(hcl_meta)).unwrap();
    assert_eq!(meta.ignored, [""; 0]);
    let of = |s: &str| {
        load(&hcl(s))
            .unwrap()
            .config
            .check_update_interval
            .as_secs()
    };
    let below = "check_update_interval = \"-5s\"";
    assert_eq!([of(hcl_meta), of(""), of(below)], [10, 300, 0]);
    s = hcl("");
    s.flags.node_meta = vec!["rack:r1".to_owned()];
    let meta = load(&s).unwrap();
    assert_eq!(meta.ignored, [""; 0]);
    // cli.md §6.10
    let coordinates = load(&hcl("disable_coordinates = true")).unwrap();
    assert_eq!(coordinates.ignored, [""; 0]);
    let ports = &loaded.config.ports;
    assert_eq!([ports.dns, ports.http, ports.https], [1, 2, 3]);
    // As flags; their values are read.
    s = hcl("");
    s.flags.client = Some("127.0.0.3".to_owned());
    s.flags.ui = Some(false);
    s.flags.rejoin = Some(true);
    let loaded = load(&s).unwrap();
    assert_eq!(loaded.ignored, ["ui_config.enabled"]);
    assert!(!loaded.config.ui && loaded.config.rejoin_after_leave);
    // Not what -dev sets by itself.
    s = hcl("");
    s.flags.dev = true;
    assert_eq!(load(&s).unwrap().ignored, [""; 0]);
}

// req: AGT-001
#[test]
fn http_keys_have_an_effect() {
    let text = r#"
verify_incoming_https = true
compat_mode = true
disable_http_unprintable_char_filter = true
ports { http = 1 https = 2 }
addresses { http = "127.0.0.1" https = "127.0.0.1" }
limits { http_max_conns_per_client = 1 https_handshake_timeout = "1s" }
http_config { response_headers { X-A = "1" } }
tls {
  https {
    ca_file = "/a"
    ca_path = "/a"
    cert_file = "/a"
    key_file = "/a"
    tls_min_version = "TLSv1_3"
    verify_incoming = true
    verify_outgoing = true
    tls_cipher_suites = "a"
    tls_ecdh_curves = "a"
  }
}
"#;
    assert_eq!(
        load(&hcl(text)).unwrap().ignored,
        [
            "tls.https.tls_cipher_suites",
            "tls.https.tls_ecdh_curves",
            "tls.https.verify_outgoing"
        ]
    );
}

// req: AGT-001
#[test]
fn http_config_takes_the_keys_of_consul() {
    // config.md §5.8
    let block = |inner: &str| hcl(&format!("http_config {{ {inner} }}"));
    let loaded = load(&block(
        "use_cache = false max_header_bytes = 1 read_timeout = \"1s\" write_timeout = \"1s\" \
         read_header_timeout = \"1s\" idle_timeout = \"10s\"",
    ))
    .unwrap();
    assert_eq!(
        loaded.ignored,
        [
            "http_config.idle_timeout",
            "http_config.max_header_bytes",
            "http_config.read_header_timeout",
            "http_config.read_timeout",
            "http_config.write_timeout"
        ]
    );
    assert!(!loaded.config.http_config.use_cache);
    assert!(load(&block("")).unwrap().config.http_config.use_cache);
    // Both close the API to someone, so neither is accepted without an effect.
    for (key, entry) in [
        ("allow_write_http_from", "127.0.0.0/8"),
        ("block_endpoints", "/v1/kv"),
    ] {
        let list = format!("{key} = [\"{entry}\"]");
        assert_eq!(load(&block(&list)).unwrap().ignored, [""; 0], "{key}");
        assert_eq!(err(&hcl(&list)), format!("invalid config key {key}"));
        for (value, got) in [
            (format!("\"{entry}\""), "string"),
            ("1".into(), "int"),
            ("true".into(), "bool"),
        ] {
            assert_eq!(
                err(&block(&format!("{key} = {value}"))),
                // config.md §3.1
                format!("'http_config.{key}' source data must be an array or slice, got {got}")
            );
        }
        assert_eq!(
            err(&block(&format!("{key} = [\"{entry}\", 1]"))),
            format!("'http_config.{key}[1]' expected type 'string', got unconvertible type 'int'")
        );
    }
}

// req: AGT-001
#[test]
fn a_block_twice_is_refused() {
    // config.md §3.1 and §3.2
    for (fragment, path) in [
        (
            "service { name = \"a\" }\nservice { name = \"a\" }",
            "service",
        ),
        ("check { name = \"a\" }\ncheck { name = \"b\" }", "check"),
        ("ports { dns = 1 }\nports { http = 2 }", "ports"),
        ("ports = []", "ports"),
    ] {
        let want = format!("'{path}' expected a map or struct, got \"slice\"");
        assert_eq!(err(&hcl(fragment)), want, "{fragment}");
    }
    // An object is no list of strings, but what stands for its first element.
    assert_eq!(
        err(&hcl("retry_join = { a = 1 }")),
        "'retry_join[0]' expected type 'string', got unconvertible type 'map'"
    );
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

// req: ECO-001
#[test]
fn a_config_of_the_suite() {
    // Every key of agent.md §13.1 but `ports.https`.
    let text = r#"{
  "node_name": "n", "node_id": "11111111-2222-3333-4444-555555555555",
  "performance": {"raft_multiplier": 1},
  "bootstrap": true, "server": true, "data_dir": "/x", "segments": null,
  "disable_update_check": true, "log_level": "debug", "bind_addr": "127.0.0.1",
  "addresses": {},
  "ports": {"dns": 1, "http": 2, "serf_lan": 3, "serf_wan": 4, "server": 5, "grpc": 6,
    "grpc_tls": 7},
  "acl": {"enabled": false, "default_policy": "allow", "tokens": {"agent": "", "master": ""}},
  "connect": {"enabled": true, "ca_config": {"cluster_id": "11111111-2222-3333-4444-555555555555"}},
  "skip_leave_on_interrupt": true, "peering": {"enabled": true}, "version": "1.2.3",
  "primary_datacenter": "d", "datacenter": "d", "node_meta": {"k": "v"},
  "ca_file": "/a", "cert_file": "/c", "key_file": "/k"
}"#;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("config.json");
    std::fs::write(&file, text).unwrap();
    let mut s = Sources::default();
    s.sources.push(Source::File(file));
    let ignored = load(&s).unwrap().ignored;
    let named = |key: &str| ignored.iter().any(|k| k == key);
    assert!(named("version") && named("peering.enabled"), "{ignored:?}");
    assert!(!named("segments"), "{ignored:?}");
    // ruling: M16-Q3: both ways out.
    assert_eq!(
        err(&hcl(r#"{"ports": {"https": 1}}"#)),
        "tls.https: cert_file and key_file must be set when ports.https is above 0, or ports.https to -1"
    );
}

// req: EXEC-001 (`events.md` §4.2, ruling M14-Q7)
#[test]
fn remote_exec_is_off_without_its_key() {
    let of = |text: &str| {
        let loaded = load(&hcl(text)).unwrap();
        assert_eq!(loaded.ignored, [""; 0]);
        loaded.config.disable_remote_exec
    };
    assert!(of("") && of("disable_remote_exec = true"));
    assert!(!of("disable_remote_exec = false"));
    err(&hcl("disable_remote_exec = \"x\""));
}

// req: CHK-001 (agent-operations.md §14, ruling M13-Q18)
#[test]
fn the_most_of_an_output() {
    let of = |text: &str| {
        let loaded = load(&hcl(text)).unwrap();
        let c = loaded.config;
        (
            c.check_output_max_size,
            c.discard_check_output,
            loaded.warnings,
        )
    };
    assert_eq!(of(""), (4096, false, vec![]));
    let small = "check_output_max_size = 10\ndiscard_check_output = true";
    assert_eq!(of(small), (10, true, vec![]));
    assert_eq!(of("check_output_max_size = 1048576").0, 1 << 20);
    let (most, _, warnings) = of("check_output_max_size = 2147483647");
    assert_eq!((most, warnings.len()), (1 << 20, 1), "{warnings:?}");
    for none in ["0", "-1"] {
        let refused = err(&hcl(&format!("check_output_max_size = {none}")));
        let want = "check_output_max_size must be positive, to discard check output use the \
                    discard_check_output flag";
        assert!(refused.contains(want), "{refused}");
    }
    err(&hcl("check_output_max_size = \"x\""));
}
