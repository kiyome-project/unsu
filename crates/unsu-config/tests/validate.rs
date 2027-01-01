//! Validation against the recorded `consul validate` and start goldens
//! (config.md §9.2, §9.5, §9.8).
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only helper

mod common;

use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use common::{err, golden, hcl, server_hcl, sources_from_cmd};
use unsu_config::{
    Cidr, Config, Flags, LogFileKeys, Secret, Source, Sources, load, resolve_advertise,
};

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// The innermost message of a `consul validate` stderr (ruling M4c-Q35): the
/// last line that is not blank, without the `Config validation failed: `
/// prefix or a leading `\t* `.
fn innermost(stderr: &str) -> String {
    let line = stderr.lines().rev().find(|l| !l.trim().is_empty()).unwrap();
    let line = line
        .strip_prefix("Config validation failed: ")
        .unwrap_or(line);
    line.strip_prefix("\t* ").unwrap_or(line).to_owned()
}

// req: AGT-001, ARC-6, RFT-006
#[test]
fn validate_cases_match_the_goldens() {
    let dir = common::fixtures().join("cfg/validate");
    let mut names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    names.sort();
    let mut checked = 0;
    for path in names {
        let name = path.file_stem().unwrap().to_str().unwrap().to_owned();
        let Ok(code) = std::fs::read_to_string(
            common::fixtures().join(format!("golden/validate-{name}.code")),
        ) else {
            continue;
        };
        let stderr = golden(&format!("validate-{name}.stderr"));
        let s = Sources {
            sources: vec![Source::File(path)],
            ..Sources::default()
        };
        let got = load(&s);
        if code.trim() == "0" {
            let loaded = got.unwrap_or_else(|e| panic!("{name}: {e}"));
            for line in stderr.lines().filter(|l| !l.is_empty()) {
                assert!(
                    loaded.warnings.iter().any(|w| w == line),
                    "{name}: warning {line:?} not in {:?}",
                    loaded.warnings
                );
            }
        } else {
            let e = got.err().unwrap_or_else(|| panic!("{name}: loaded"));
            assert_eq!(e.to_string(), innermost(&stderr), "{name}");
        }
        checked += 1;
    }
    assert_eq!(checked, 53);
}

// req: AGT-001
#[test]
fn start_failures_match_their_logs() {
    for name in [
        "fail-no-data-dir",
        "fail-expect-no-server",
        "fail-bootstrap-and-expect",
        "fail-bad-encrypt",
        "fail-bad-bind",
        "fail-dev-expect",
        "mult-0",
        "raft-protocol-bad",
    ] {
        let s = sources_from_cmd(&golden(&format!("{name}.cmd")));
        let log = golden(&format!("{name}.log"));
        let want = log.trim_end().trim_start_matches("==> ");
        assert_eq!(err(&s), want, "{name}");
    }
}

// req: AGT-001
#[test]
fn short_key_is_left_to_the_keyring() {
    // config.md §9.8: a 4-byte key fails when the keyring is set up, not here.
    let s = sources_from_cmd(&golden("fail-short-key.cmd"));
    let loaded = load(&s).unwrap();
    assert!(loaded.config.encrypt.is_some());
}

// req: AGT-001
#[test]
fn bootstrap_and_expect_are_exclusive() {
    assert_eq!(
        err(&server_hcl("bootstrap = true\nbootstrap_expect = 3")),
        "'bootstrap_expect > 0' and 'bootstrap = true' are mutually exclusive"
    );
}

// req: AGT-001
#[test]
fn expect_requires_server() {
    assert_eq!(
        err(&hcl("bootstrap_expect = 3")),
        "'bootstrap_expect > 0' requires 'server = true'"
    );
    assert_eq!(
        err(&hcl("bootstrap = true")),
        "'bootstrap = true' requires 'server = true'"
    );
}

// req: AGT-001
#[test]
fn dev_refuses_expect() {
    let mut s = Sources::default();
    s.flags.dev = true;
    s.flags.bootstrap_expect = Some(3);
    assert_eq!(err(&s), "'bootstrap_expect > 0' not allowed in dev mode");
}

// req: AGT-001
#[test]
fn expect_one_is_bootstrap_mode() {
    // golden/prec-all.cmd: `-bootstrap` with `bootstrap_expect = 1` starts.
    let loaded = load(&server_hcl("bootstrap = true\nbootstrap_expect = 1")).unwrap();
    assert!(loaded.config.bootstrap);
    assert_eq!(loaded.config.bootstrap_expect, 0);
    // Not observed for this case.
    let loaded = load(&server_hcl("bootstrap_expect = 1")).unwrap();
    assert!(loaded.config.bootstrap);
    assert!(
        !loaded
            .warnings
            .iter()
            .any(|w| w.starts_with("bootstrap = true")),
        "{:?}",
        loaded.warnings
    );
}

// req: AGT-001
#[test]
fn the_begin_of_a_cluster_is_warned_about() {
    // `fixtures/cli/more/f16-validate.txt`, `fixtures/config/golden/fail-short-key.log`
    // unsu text
    let two = "bootstrap_expect = 2: when one of two servers is lost, the other has no leader; use 3 or more, or 1";
    for (fragment, want) in [
        ("", &[][..]),
        (
            "bootstrap = true",
            &["bootstrap = true: do not enable unless necessary"],
        ),
        (
            "bootstrap_expect = 2",
            &[two, "bootstrap_expect > 0: expecting 2 servers"],
        ),
        (
            "bootstrap_expect = 3",
            &["bootstrap_expect > 0: expecting 3 servers"],
        ),
    ] {
        let hcl = format!("node_name = \"a\"\n{fragment}");
        assert_eq!(
            load(&server_hcl(&hcl)).unwrap().warnings,
            want,
            "{fragment}"
        );
    }
}

// req: RFT-006
#[test]
fn rft006_keys_are_accepted() {
    let loaded = load(&server_hcl(
        "raft_snapshot_threshold = 100\nraft_snapshot_interval = \"5s\"\nraft_trailing_logs = 50\nraft_logstore {\n  backend = \"wal\"\n}",
    ))
    .unwrap();
    let c = &loaded.config;
    assert_eq!(c.raft_snapshot_threshold, 100);
    assert_eq!(c.raft_snapshot_interval.unwrap().as_secs(), 5);
    assert_eq!(c.raft_trailing_logs, 50);
    assert!(loaded.ignored.iter().any(|k| k == "raft_logstore.backend"));
    assert_eq!(
        err(&server_hcl("raft_logstore {\n  backend = \"x\"\n}")),
        "raft_logstore.backend must be one of 'boltdb' or 'wal'"
    );
}

// req: RFT-006
#[test]
fn multiplier_out_of_range_is_refused() {
    for n in [0, -1, 11] {
        assert_eq!(
            err(&server_hcl(&format!(
                "performance {{\n  raft_multiplier = {n}\n}}"
            ))),
            format!("performance.raft_multiplier cannot be {n}. Must be between 1 and 10")
        );
    }
    for n in 1..=10u8 {
        let loaded = load(&server_hcl(&format!(
            "performance {{\n  raft_multiplier = {n}\n}}"
        )))
        .unwrap();
        assert_eq!(loaded.config.performance.raft_multiplier, n);
    }
    assert_eq!(
        load(&server_hcl(""))
            .unwrap()
            .config
            .performance
            .raft_multiplier,
        5
    );
}

// req: RFT-003, ARC-7
#[test]
fn config_restore_limits_above_the_ceiling_are_refused() {
    // rulings: M4d-Q58, M5-Q91, M8-Q6.
    let limits = |key: &str, n: u64| server_hcl(&format!("limits {{\n  {key} = {n}\n}}"));
    for (key, max) in [
        ("restore_max_bytes", unsu_config::RESTORE_USER_MAX_BYTES),
        (
            "restore_max_elements",
            unsu_config::RESTORE_MAX_ELEMENTS_CEILING,
        ),
    ] {
        assert_eq!(
            err(&limits(key, max + 1)),
            format!("limits.{key} cannot be {}. Must be at most {max}", max + 1)
        );
        load(&limits(key, max)).unwrap();
    }
    assert_eq!(unsu_config::RESTORE_USER_MAX_BYTES, 64 << 30);
    assert_eq!(unsu_config::RESTORE_MAX_BYTES_CEILING, 16 << 30);
    assert_eq!(unsu_config::RESTORE_MAX_ELEMENTS_CEILING, 1 << 28);
}

// req: AGT-001
#[test]
fn dev_sets_the_documented_fields() {
    let s = Sources {
        flags: Flags {
            dev: true,
            ..Flags::default()
        },
        ..Sources::default()
    };
    let c = load(&s).unwrap().config;
    assert!(c.dev && c.server && c.ui);
    assert_eq!(c.bind_addr, LOCALHOST);
    assert_eq!(c.advertise_addr, Some(LOCALHOST));
    assert_eq!(c.advertise_addr_wan, Some(LOCALHOST));
    assert_eq!(c.client_addr, vec![LOCALHOST]);
    assert_eq!(c.ports.grpc, 8502);
    assert_eq!(c.data_dir, None);
    assert!(c.disable_keyring_file);
}

// req: AGT-001
#[test]
fn server_defaults() {
    let c = load(&server_hcl("")).unwrap().config;
    assert_eq!(c.datacenter, "dc1");
    assert_eq!(c.domain, "consul.");
    assert_eq!(c.bind_addr, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    assert_eq!(c.client_addr, vec![LOCALHOST]);
    assert_eq!(
        (
            c.ports.server,
            c.ports.serf_lan,
            c.ports.serf_wan,
            c.ports.http
        ),
        (8300, 8301, 8302, 8500)
    );
    assert_eq!(
        (c.ports.https, c.ports.dns, c.ports.grpc, c.ports.grpc_tls),
        (-1, 8600, -1, 8503)
    );
    assert_eq!(c.retry_interval.as_secs(), 30);
    assert_eq!(c.raft_protocol, 3);
    assert_eq!(c.raft_snapshot_threshold, 16384);
    assert_eq!(c.raft_trailing_logs, 10240);
    assert_eq!(c.performance.rpc_hold_timeout.as_secs(), 7);
    assert_eq!(c.performance.leave_drain_time.as_secs(), 5);
    assert_eq!(c.limits.rpc_client_timeout.as_secs(), 60);
    assert_eq!(c.limits.rpc_max_conns_per_client, 100);
    assert_eq!(c.limits.kv_max_value_size, 524_288);
    assert_eq!(c.limits.restore_max_bytes, 1 << 30);
    // ruling: M5-Q91.
    assert_eq!(c.limits.restore_max_elements, 1 << 26);
    assert!(!c.leave_on_terminate && c.skip_leave_on_interrupt);
    assert!(c.encrypt_verify_incoming && c.encrypt_verify_outgoing);
    assert_eq!(c.tls.internal_rpc.tls_min_version, "TLSv1_2");
    assert_eq!(c.autopilot.max_trailing_logs, 250);
    assert_eq!(c.log_level, "info");
    // golden/client-defaults.fields
    let c = load(&hcl("")).unwrap().config;
    assert!(c.leave_on_terminate && !c.skip_leave_on_interrupt);
}

// req: AGT-001
#[test]
fn tls_internal_rpc_inherits_defaults() {
    let c = load(&server_hcl(
        "verify_outgoing = true\ntls {\n  defaults {\n    ca_file = \"/ca.pem\"\n    verify_incoming = true\n  }\n  internal_rpc {\n    verify_incoming = false\n  }\n}",
    ))
    .unwrap()
    .config;
    assert_eq!(
        c.tls.internal_rpc.ca_file.as_deref(),
        Some("/ca.pem".as_ref())
    );
    assert!(c.tls.defaults.verify_incoming && !c.tls.internal_rpc.verify_incoming);
    assert!(c.tls.internal_rpc.verify_outgoing);
}

// req: AGT-001
#[test]
fn sockaddr_template_fails_clearly() {
    assert_eq!(
        err(&server_hcl("bind_addr = \"{{ GetPrivateIP }}\"")),
        "bind_addr: go-sockaddr templates are not supported: {{ GetPrivateIP }}"
    );
}

// req: ARC-6, SEC-004
#[test]
fn config_errors_never_echo_key_material() {
    let plain = "unsu-test-key-not-a-secret-00001";
    // base64 of `plain`, written out so no encoder is needed.
    let b64 = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=";
    let mut s = server_hcl("");
    s.flags.encrypt = Some(Secret::new(format!("{b64}!")));
    let e = load(&s).unwrap_err();
    for text in [e.to_string(), format!("{e:?}")] {
        assert!(!text.contains(b64) && !text.contains(plain), "{text}");
    }
    let mut s = server_hcl(&format!("encrypt = \"{b64}\""));
    let loaded = load(&s).unwrap();
    let text = format!("{loaded:?}");
    assert!(text.contains("<redacted>"));
    assert!(!text.contains(b64) && !text.contains(plain), "{text}");
    s.sources.clear();
    s.flags.encrypt = Some(Secret::new(b64));
    assert_eq!(load(&s).unwrap().config.encrypt.unwrap().expose(), b64);
}

// req: AGT-001
#[test]
fn bad_values_name_their_key() {
    for (fragment, want) in [
        (
            "retry_interval = \"x\"",
            "retry_interval: invalid duration: \"x\": time: invalid duration \"x\"",
        ),
        (
            "client_addr = \"nope\"",
            "client_addr: invalid ip address: nope",
        ),
        (
            "advertise_addr = \"::\"",
            "Advertise address cannot be 0.0.0.0, :: or [::]",
        ),
        (
            "advertise_addr = \"::ffff:0.0.0.0\"",
            "Advertise address cannot be 0.0.0.0, :: or [::]",
        ),
        // unsu text (M4c-Q50): Consul's was not recorded.
        (
            "advertise_addr_wan = \"0.0.0.0\"",
            "advertise_addr_wan cannot be 0.0.0.0, :: or [::]",
        ),
        (
            "advertise_addr_wan = \"::\"",
            "advertise_addr_wan cannot be 0.0.0.0, :: or [::]",
        ),
        (
            "advertise_addr_wan = \"::ffff:0.0.0.0\"",
            "advertise_addr_wan cannot be 0.0.0.0, :: or [::]",
        ),
        (
            "ports {\n  dns = 3000000000\n}",
            "ports.dns: invalid port: 3000000000",
        ),
        ("retry_max = -2", "retry_max: -2 is out of range"),
        (
            "datacenter = \"DC\"",
            "datacenter can only contain lowercase alphanumeric, - or _ characters. received: \"DC\"",
        ),
        (
            "encrypt = \"bad\"",
            "encrypt has invalid key: illegal base64 data at input byte 0",
        ),
        (
            "encrypt = \"AA=A\"",
            "encrypt has invalid key: illegal base64 data at input byte 2",
        ),
        (
            "encrypt = \"AAAA!AAA\"",
            "encrypt has invalid key: illegal base64 data at input byte 4",
        ),
    ] {
        assert_eq!(err(&server_hcl(fragment)), want, "{fragment}");
    }
}

// req: AGT-001, ARC-6
#[test]
fn zero_and_negative_timeouts_are_refused() {
    // These bound every RPC connection and propose in M4c-1: zero would
    // close or time out each at once.
    for (block, key) in [
        ("limits", "https_handshake_timeout"),
        ("limits", "rpc_handshake_timeout"),
        ("limits", "rpc_client_timeout"),
        ("performance", "leave_drain_time"),
        ("performance", "rpc_hold_timeout"),
    ] {
        for v in ["0s", "-5s"] {
            let fragment = format!("{block} {{\n  {key} = \"{v}\"\n}}");
            assert_eq!(
                err(&server_hcl(&fragment)),
                format!("{block}.{key}: duration must be positive: \"{v}\""),
                "{fragment}"
            );
        }
        let fragment = format!("{block} {{\n  {key} = \"1ms\"\n}}");
        load(&server_hcl(&fragment)).unwrap();
    }
}

// req: AGT-001, ARC-6
#[test]
fn zero_intervals_are_refused() {
    // ruling: M4d-Q102. `retry_interval = "0s"` was a loop without a pause.
    let load_with = |fragment: &str| load(&server_hcl(fragment)).unwrap();
    for (open, key, close) in [
        ("", "retry_interval", ""),
        ("", "reconnect_timeout", ""),
        ("", "reconnect_timeout_wan", ""),
        ("autopilot {\n  ", "last_contact_threshold", "\n}"),
    ] {
        for v in ["0s", "-5s"] {
            let e = err(&server_hcl(&format!("{open}{key} = \"{v}\"{close}")));
            let want = format!("{key}: duration must be positive: \"{v}\"");
            assert!(e.ends_with(&want), "{e}");
        }
        load_with(&format!("{open}{key} = \"1ms\"{close}"));
    }
    for n in [0, -1] {
        assert_eq!(
            err(&server_hcl(&format!("raft_snapshot_threshold = {n}"))),
            format!("raft_snapshot_threshold cannot be {n}. Must be greater than zero")
        );
    }
    load_with("raft_snapshot_threshold = 1");

    let c = load_with("").config;
    assert_eq!(c.retry_interval.as_secs(), 30);
    assert_eq!((c.reconnect_timeout, c.reconnect_timeout_wan), (None, None));
    assert_eq!(c.autopilot.last_contact_threshold.as_millis(), 200);
    // golden `validate-sttlneg`: accepted; 0 and below read as unset.
    for (v, want) in [("-5s", None), ("0s", None), ("30s", Some(30))] {
        let c = load_with(&format!("session_ttl_min = \"{v}\"")).config;
        assert_eq!(c.session_ttl_min.map(|d| d.as_secs()), want, "{v}");
    }
    let c = load_with("autopilot {\n  server_stabilization_time = \"0s\"\n}").config;
    assert!(c.autopilot.server_stabilization_time.is_zero());
    // unsu does not retry WAN joins, so nothing can spin.
    let loaded = load_with("retry_interval_wan = \"0s\"");
    assert_eq!(loaded.ignored, ["retry_interval_wan"]);
}

// req: AGT-001
#[test]
fn the_metadata_of_the_agent_is_limited() {
    // config.md §5.1; `fixtures/api/server-agent/logs/w22-1.txt`
    let map = |key: &str, pairs: &[(&str, &str)]| {
        let pairs: Vec<_> = pairs
            .iter()
            .map(|(k, v)| format!("{k:?} = {v:?}"))
            .collect();
        server_hcl(&format!("{key} = {{ {} }}", pairs.join(", ")))
    };
    let meta = |pairs: &[(&str, &str)]| map("node_meta", pairs);
    let names: Vec<_> = (0..65).map(|i| format!("k{i}")).collect();
    let many: Vec<_> = names.iter().map(|k| (&**k, "v")).collect();
    let (k129, v513) = ("k".repeat(129), "v".repeat(513));
    let e257 = "é".repeat(257);
    let pair =
        |k: &str, v: &str, why: &str| format!("Couldn't load metadata pair ('{k}', '{v}'): {why}");
    let mut bad = many.clone();
    bad[7].0 = "a.b";
    let too_many = "Node metadata cannot contain more than 64 key/value pairs".to_owned();
    for (pairs, why) in [
        (&many[..], too_many.clone()),
        (&bad, too_many),
        (
            &[(&*k129, "v")],
            pair(&k129, "v", "Key is too long (limit: 128 characters)"),
        ),
        (
            &[("k", &*v513)],
            pair("k", &v513, "Value is too long (limit: 512 characters)"),
        ),
        (
            &[("k", &*e257)],
            pair("k", &e257, "Value is too long (limit: 512 characters)"),
        ),
        (&[("", "v")], pair("", "v", "Key cannot be blank")),
        (
            &[("a.b", "v")],
            pair("a.b", "v", "Key contains invalid characters"),
        ),
        (
            &[("consul-version", "v")],
            pair(
                "consul-version",
                "v",
                "Key prefix 'consul-' is reserved for internal use",
            ),
        ),
    ] {
        assert_eq!(err(&meta(pairs)), format!("node_meta invalid: {why}"));
    }
    let most = load(&meta(&[&many[..63], &[(&k129[1..], &v513[1..])]].concat())).unwrap();
    assert_eq!(most.config.node_meta.len(), 64);

    // ruling: M5-Q72: as much as a server takes of the registration.
    let tagged = |pairs: &[(&str, &str)]| map("tagged_addresses", pairs);
    let own = [
        ("lan", "nope"),
        ("wan", &*v513),
        ("lan_ipv4", ""),
        ("wan_ipv4", ""),
    ];
    let allowed = [&many[..58], &own, &[("a b", ""), (&k129[1..], &v513[1..])]].concat();
    let loaded = load(&tagged(&allowed)).unwrap();
    assert_eq!(loaded.ignored, [""; 0]);
    // The four of the agent itself have no effect (config.md §5.1).
    let mut names = loaded.config.tagged_addresses.keys();
    assert_eq!(loaded.config.tagged_addresses.len(), 60);
    assert!(!names.any(|name| own.iter().any(|(own, _)| name == own)));
    assert_eq!(
        err(&tagged(&many[..61])),
        "tagged_addresses: at most 60 are allowed besides lan, wan, lan_ipv4 and wan_ipv4"
    );
    for pair in [(&*k129, "v"), ("k", &*v513)] {
        let text = "tagged_addresses: a name has at most 128 bytes and a value at most 512";
        assert_eq!(err(&tagged(&[pair])), text);
    }
}

const PRIVATE: Ipv4Addr = Ipv4Addr::new(10, 89, 250, 60);
const SHARED: Ipv4Addr = Ipv4Addr::new(100, 64, 7, 60);

/// The config of `fragment` after `resolve_advertise` with `private`, or its error text.
fn advertised(fragment: &str, private: &[Ipv4Addr]) -> Result<Config, String> {
    let mut c = load(&server_hcl(fragment)).unwrap().config;
    resolve_advertise(&mut c, private).map_err(|e| e.to_string())?;
    Ok(c)
}

// req: AGT-001
#[test]
fn unspecified_bind_advertises_the_private_address() {
    // config.md §9.10, d4, e1 and e8.
    for ip in [PRIVATE, SHARED] {
        // The last is `0.0.0.0` to the system.
        for bind in ["0.0.0.0", "::ffff:0.0.0.0"] {
            let c = advertised(&format!("bind_addr = \"{bind}\""), &[ip]).unwrap();
            assert_eq!(c.advertise_addr, Some(ip.into()), "{bind}");
            assert_eq!(c.advertise_addr_wan, None, "follows advertise_addr");
            assert_eq!(c.bind_addr.to_string(), bind);
        }
    }
}

// req: AGT-001
#[test]
fn several_private_addresses_refuse_start() {
    // config.md §9.10, d1 to d3, e2 and e3.
    for private in [
        &[PRIVATE, SHARED][..],
        &[PRIVATE, SHARED, Ipv4Addr::new(10, 0, 0, 1)],
    ] {
        assert_eq!(
            advertised("", private).unwrap_err(),
            "Multiple private IPv4 addresses found. Please configure one with 'bind' and/or 'advertise'."
        );
    }
}

// req: AGT-001
#[test]
fn no_private_address_keeps_the_refusal() {
    // rulings: M4c-Q50, M4d-Q103: an IPv4 address does not stand in for `::` (config.md §9.10, e15).
    for (bind, private) in [
        ("0.0.0.0", &[][..]),
        ("::ffff:0.0.0.0", &[]),
        ("::", &[]),
        ("::", &[PRIVATE]),
        ("::", &[PRIVATE, SHARED]),
    ] {
        assert_eq!(
            advertised(&format!("bind_addr = \"{bind}\""), private).unwrap_err(),
            format!(
                "bind_addr {bind} is unspecified: set advertise_addr to the address other servers reach this one at"
            )
        );
    }
}

// req: AGT-001, AGT-004
#[test]
fn a_set_advertise_address_is_never_replaced() {
    for private in [&[][..], &[PRIVATE], &[PRIVATE, SHARED]] {
        let c = advertised("advertise_addr = \"192.0.2.9\"", private).unwrap();
        assert_eq!(c.advertise_addr, Some([192, 0, 2, 9].into()));
        // A specified bind address is what `advertise_addr` follows.
        let c = advertised("bind_addr = \"192.0.2.1\"", private).unwrap();
        assert_eq!(c.advertise_addr, None);
        let c = advertised("advertise_addr_wan = \"192.0.2.8\"", &[PRIVATE]).unwrap();
        assert_eq!(c.advertise_addr, Some(PRIVATE.into()));
        assert_eq!(c.advertise_addr_wan, Some([192, 0, 2, 8].into()));
    }
}

// req: AGT-001, AGT-004
#[test]
fn http_addresses_follow_client_addr() {
    let addresses = |hcl: &str| load(&server_hcl(hcl)).unwrap().config.addresses;
    let both: [IpAddr; 2] = [LOCALHOST, "::1".parse().unwrap()];
    let ten: IpAddr = [10, 0, 0, 1].into();

    let a = addresses("");
    assert_eq!((a.http, a.https), (vec![LOCALHOST], vec![LOCALHOST]));
    let a = addresses("client_addr = \"127.0.0.1 ::1\"");
    assert_eq!((a.http, a.https), (both.to_vec(), both.to_vec()));
    // config.md §5.2
    let a = addresses("client_addr = \"127.0.0.1 ::1\"\naddresses {\n  http = \"10.0.0.1\"\n}");
    assert_eq!((a.http, a.https), (vec![ten], both.to_vec()));
    let a = addresses("addresses {\n  https = \"10.0.0.1 ::1\"\n}");
    assert_eq!((a.http, a.https), (vec![LOCALHOST], vec![ten, both[1]]));
    // config.md §5.2
    for hcl in [
        "client_addr = \"[::]\"",
        "addresses {\n  http = \"[::]\"\n  https = \"[::]\"\n}",
    ] {
        let a = addresses(hcl);
        let any: IpAddr = "::".parse().unwrap();
        assert_eq!((a.http, a.https), (vec![any], vec![any]));
    }
    // An address given twice is one listener; its IPv4-mapped form takes the same port.
    let a = addresses("client_addr = \"::1 127.0.0.1 ::1 ::ffff:127.0.0.1 127.0.0.1\"");
    assert_eq!(a.http, [both[1], both[0]]);
}

// req: AGT-001, ARC-6
#[test]
fn unix_and_template_addresses_are_refused() {
    // ruling: M5-Q18
    for (value, why) in [
        (
            "unix:///run/x.sock",
            "unix sockets are not supported: unix:///run/x.sock",
        ),
        (
            "127.0.0.1 unix:///run/x.sock",
            "unix sockets are not supported: unix:///run/x.sock",
        ),
        (
            "{{ GetPrivateIP }}",
            "go-sockaddr templates are not supported: {{ GetPrivateIP }}",
        ),
        ("127.0.0.1:8500", "invalid ip address: 127.0.0.1:8500"),
        // config.md §5.2
        ("[::1]", "invalid ip address: [::1]"),
        (" ", "at least one ip address is needed"),
    ] {
        for key in ["http", "https"] {
            let s = server_hcl(&format!("addresses {{\n  {key} = \"{value}\"\n}}"));
            let e = load(&s).unwrap_err();
            assert_eq!(e.to_string(), format!("addresses.{key}: {why}"));
        }
        let e = err(&server_hcl(&format!("client_addr = \"{value}\"")));
        assert_eq!(e, format!("client_addr: {why}"));
    }
}

// req: AGT-001
#[test]
fn http_limits_have_the_documented_defaults() {
    // config.md §5.7
    let limits = |hcl: &str| load(&server_hcl(hcl)).unwrap().config.limits;
    let l = limits("");
    assert_eq!(l.http_max_conns_per_client, 200);
    assert_eq!(l.https_handshake_timeout, Duration::from_secs(5));
    let l =
        limits("limits {\n  http_max_conns_per_client = 0\n  https_handshake_timeout = \"2s\"\n}");
    // ruling: M5-Q13, no limit
    assert_eq!(l.http_max_conns_per_client, 0);
    assert_eq!(l.https_handshake_timeout, Duration::from_secs(2));
    // http-api.md §9.8
    let l = limits("limits {\n  http_max_conns_per_client = -1\n}");
    assert_eq!(l.http_max_conns_per_client, 0);
    assert_eq!(
        err(&server_hcl(
            "limits {\n  http_max_conns_per_client = 4294967296\n}"
        )),
        "limits.http_max_conns_per_client: 4294967296 is out of range"
    );
}

// req: AGT-001, KV-001
#[test]
fn body_limits_have_the_defaults_of_consul() {
    // http-api.md §9.14
    for (hcl, want) in [
        ("", [524_288; 3]),
        ("kv_max_value_size = 2000", [524_288, 2000, 2000]),
        (
            "kv_max_value_size = 2000\n  txn_max_req_len = 3000",
            [524_288, 2000, 3000],
        ),
        (
            "http_max_request_body_size = 1000\n  txn_max_req_len = 3000",
            [1000, 524_288, 3000],
        ),
    ] {
        let loaded = load(&server_hcl(&format!("limits {{\n  {hcl}\n}}"))).unwrap();
        let l = loaded.config.limits;
        let got = [
            l.http_max_request_body_size,
            l.kv_max_value_size,
            l.txn_max_req_len,
        ];
        assert_eq!(got, want, "{hcl}");
        assert_eq!(loaded.ignored, [""; 0]);
    }
}

// req: AGT-001
#[test]
fn a_general_limit_of_zero_refuses_the_start() {
    // http-api.md §9.14
    for n in [0, -1] {
        assert_eq!(
            err(&server_hcl(&format!(
                "limits {{\n  http_max_request_body_size = {n}\n}}"
            ))),
            format!("limits.http_max_request_body_size must be strictly positive, was: {n}")
        );
    }
}

// req: AGT-001
#[test]
fn response_headers_keep_their_case_and_take_strings_only() {
    let headers =
        |inner: &str| server_hcl(&format!("http_config {{ response_headers {{ {inner} }} }}"));
    let c = load(&headers("X-A = \"1\", x-b = \"2 é\\t\""))
        .unwrap()
        .config;
    let pairs = [("X-A", "1"), ("x-b", "2 é\t")].map(|(k, v)| (k.to_owned(), v.to_owned()));
    assert_eq!(c.http_config.response_headers, pairs.into());
    // config.md §3.2, row "string"
    assert_eq!(
        err(&headers("x-b = 2")),
        "'http_config.response_headers.x-b' expected type 'string', got unconvertible type 'int'"
    );
}

// req: AGT-001, ARC-6
#[test]
fn invalid_response_headers_refuse_the_start() {
    // ruling: M5-Q19
    for (header, why) in [
        ("\"a b\" = \"v\"", "\"a b\" is not a header name"),
        ("\"\" = \"v\"", "\"\" is not a header name"),
        ("é = \"v\"", "\"é\" is not a header name"),
        (
            "X-A = \"secret\\nX-B: 1\"",
            "the value of \"X-A\" is not a header value",
        ),
        (
            "X-A = \"\\u0000\"",
            "the value of \"X-A\" is not a header value",
        ),
    ] {
        let s = server_hcl(&format!(
            "http_config {{ response_headers {{ {header} }} }}"
        ));
        assert_eq!(err(&s), format!("http_config.response_headers: {why}"));
    }
}

// req: AGT-001, ARC-6
#[test]
fn framing_response_headers_refuse_the_start() {
    // ruling: M5-Q35
    for name in [
        "Content-Length",
        "transfer-encoding",
        "CONNECTION",
        "Keep-Alive",
        "TE",
        "Trailer",
        "Upgrade",
        "Proxy-Connection",
    ] {
        let s = server_hcl(&format!(
            "http_config {{ response_headers {{ {name} = \"1\" }} }}"
        ));
        assert_eq!(
            err(&s),
            format!(
                "http_config.response_headers: \"{name}\" cannot be set, it frames the message"
            )
        );
    }
}

// req: SEC-005, API-008
#[test]
fn cidrs() {
    // config.md §5.8, http-api.md §9.12
    let cidr = |s: &str| Cidr::parse(s).unwrap_or_else(|| panic!("{s}"));
    for (list, inside, outside) in [
        (
            "10.0.0.0/8",
            &["10.0.0.0", "10.1.2.3", "10.255.255.255", "::ffff:10.1.2.3"][..],
            &[
                "9.255.255.255",
                "11.0.0.1",
                "::ffff:11.0.0.1",
                "::10.1.2.3",
                "a00::",
            ][..],
        ),
        (
            "192.0.2.1/32",
            &["192.0.2.1", "::ffff:192.0.2.1"],
            &["192.0.2.0", "192.0.2.2"],
        ),
        (
            "192.0.2.128/25",
            &["192.0.2.128", "192.0.2.255"],
            &["192.0.2.127"],
        ),
        (
            "0.0.0.0/0",
            &[
                "0.0.0.0",
                "127.0.0.1",
                "255.255.255.255",
                "::ffff:192.0.2.1",
            ],
            &["::", "::1", "2001:db8::1"],
        ),
        (
            "::/0",
            &["::", "::1", "2001:db8::1", "ffff::"],
            &["0.0.0.0", "127.0.0.1", "::ffff:192.0.2.1"],
        ),
        ("::1/128", &["::1"], &["::", "::2", "127.0.0.1"]),
        (
            "2001:db8:8000::/33",
            &["2001:db8:8000::1", "2001:db8:ffff::"],
            &["2001:db8:7fff::1", "2001:db9:8000::"],
        ),
    ] {
        for ip in inside {
            assert!(cidr(list).contains(ip.parse().unwrap()), "{list} {ip}");
        }
        for ip in outside {
            assert!(!cidr(list).contains(ip.parse().unwrap()), "{list} {ip}");
        }
    }
    for (one, same) in [
        ("10.1.2.3/8", "10.0.0.0/8"),
        ("192.0.2.1/0", "0.0.0.0/0"),
        ("2001:db8::1/32", "2001:db8::/32"),
        // unsu's choice: clients with such an address count as IPv4.
        ("::ffff:10.1.2.3/104", "10.0.0.0/8"),
        ("::ffff:0:0/96", "0.0.0.0/0"),
    ] {
        assert_eq!(cidr(one), cidr(same), "{one}");
        assert_eq!(cidr(one).to_string(), same);
    }
    assert_ne!(cidr("10.0.0.0/8"), cidr("10.0.0.0/9"));
    for none in [
        "10.0.0.0/33",
        "10.0.0.0/-1",
        "10.0.0.0/",
        "10.0.0.0",
        "10.0.0.0/+8",
        "10.0.0.0/08",
        "10.0.0.0/264",
        "10.0.0.0/8/8",
        "10.0.0.0/255.0.0.0",
        " 10.0.0.0/8",
        "10.0.0.0/8 ",
        "10.0.0/8",
        "010.0.0.0/8",
        "::/129",
        "[::1]/128",
        "fe80::1%eth0/64",
        "::ffff:10.0.0.0/95",
        "localhost/8",
        "/8",
        "/",
        "",
    ] {
        assert_eq!(Cidr::parse(none), None, "{none:?}");
    }
}

// req: SEC-005, API-008, AGT-001
#[test]
fn who_may_write_is_a_list_of_cidrs() {
    let list = |entries: &str| {
        server_hcl(&format!(
            "http_config {{ allow_write_http_from = [{entries}] }}"
        ))
    };
    // config.md §5.8; `fixtures/api/server-agent/logs/f10-1.txt`
    for bad in ["192.0.2.1", "x", "", "0.0.0.0/33"] {
        let want = format!("allow_write_http_from: invalid cidr: {bad}");
        assert_eq!(err(&list(&format!("\"10.0.0.0/8\", \"{bad}\""))), want);
        let mut flag = server_hcl("");
        flag.flags.allow_write_http_from = vec!["10.0.0.0/8".into(), bad.into()];
        assert_eq!(err(&flag), want);
    }
    let loaded = |s: &Sources| load(s).unwrap().config.http_config.allow_write_http_from;
    let cidrs = |all: &[&str]| -> Vec<Cidr> {
        let parsed = all.iter().map(|s| Cidr::parse(s).unwrap());
        parsed.collect()
    };
    // An empty list is everybody.
    assert_eq!(loaded(&list("")), cidrs(&[]));
    let mut both = list("\"192.0.2.0/24\", \"::1/128\"");
    assert_eq!(loaded(&both), cidrs(&["192.0.2.0/24", "::1/128"]));
    // config.md §9.4: the flags' first.
    both.flags.allow_write_http_from = vec!["10.0.0.0/8".into(), "127.0.0.1/32".into()];
    assert_eq!(
        loaded(&both),
        cidrs(&["10.0.0.0/8", "127.0.0.1/32", "192.0.2.0/24", "::1/128"])
    );
}

// req: AGT-001, SEC-005, ARC-6
#[test]
fn a_null_in_a_list_is_the_empty_string() {
    // config.md §3.1, §5.8
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a.json");
    let json = |keys: &str| {
        let more = r#""data_dir": "/x", "bind_addr": "192.0.2.1""#;
        std::fs::write(&file, format!("{{{more}, {keys}}}")).unwrap();
        load(&Sources {
            sources: vec![Source::File(file.clone())],
            ..Sources::default()
        })
    };
    let http = |key: &str, list: &str| json(&format!(r#""http_config": {{"{key}": {list}}}"#));
    for list in [
        "[null]",
        r#"["10.0.0.0/8", null]"#,
        r#"[null, "10.0.0.0/8"]"#,
    ] {
        let got = http("allow_write_http_from", list).unwrap_err().to_string();
        assert_eq!(got, "allow_write_http_from: invalid cidr: ", "{list}");
    }
    for (list, want) in [
        ("null", vec![]),
        ("[null]", vec![""]),
        (r#"["/v1/kv/", null]"#, vec!["/v1/kv/", ""]),
    ] {
        let c = http("block_endpoints", list).unwrap().config;
        assert_eq!(c.http_config.block_endpoints, want, "{list}");
    }
    for (list, want) in [
        ("null", vec![]),
        ("[null]", vec![]),
        (r#"[""]"#, vec![]),
        (r#"["192.0.2.1", null]"#, vec!["192.0.2.1"]),
    ] {
        let c = json(&format!(r#""retry_join": {list}"#)).unwrap().config;
        assert_eq!(c.retry_join, want, "{list}");
    }
    // Not recorded: no object is the empty string.
    let got = json(r#""services": [null]"#).unwrap_err().to_string();
    let want = "'services[0]' expected type 'map', got unconvertible type 'string'";
    assert!(got.contains(want), "{got}");
}

// req: API-008, AGT-001
#[test]
fn blocked_endpoints_are_kept_as_written() {
    // http-api.md §9.12: one that matches nothing is no error.
    let s = server_hcl("http_config { block_endpoints = [\"/v1/kv/C\", \"v1/kv\", \"/v1/%61/\"] }");
    let c = load(&s).unwrap().config;
    let want = ["/v1/kv/C", "v1/kv", "/v1/%61/"];
    assert_eq!(c.http_config.block_endpoints, want);
}

// req: AGT-001, SEC-010
#[test]
fn an_unused_https_ca_warns() {
    let warnings = |port: i32, block: &str, keys: &str| {
        let s = server_hcl(&format!(
            "cert_file = \"/c\"\nkey_file = \"/k\"\nports {{\n  https = {port}\n}}\ntls {{\n  {block} {{\n    {keys}\n  }}\n}}"
        ));
        load(&s).unwrap().warnings
    };
    let ca = "ca_file = \"/ca.pem\"";
    for keys in [ca, "ca_path = \"/ca\""] {
        assert_eq!(
            warnings(8501, "https", keys),
            [
                "tls.https names a CA, but verify_incoming is off: the HTTPS port does not check \
                 its clients"
            ]
        );
    }
    let verified = format!("{ca}\n    verify_incoming = true");
    for (port, block, keys) in [
        (-1, "https", ca),
        (0, "https", ca),
        (8501, "defaults", ca),
        (8501, "https", &verified),
    ] {
        assert_eq!(
            warnings(port, block, keys),
            [""; 0],
            "{port} {block} {keys}"
        );
    }
}

// req: AGT-001
#[test]
fn the_unprintable_filter_is_on_by_default() {
    // http-api.md §9.3
    let off = |hcl: &str| {
        let c = load(&server_hcl(hcl)).unwrap().config;
        c.disable_http_unprintable_char_filter
    };
    assert!(!off(""));
    assert!(off("disable_http_unprintable_char_filter = true"));
}

// req: SEC-010
#[test]
fn compat_mode_is_off_by_default() {
    // ruling: M5-Q11
    assert!(!load(&server_hcl("")).unwrap().config.compat_mode);
    let c = load(&server_hcl("compat_mode = true")).unwrap().config;
    assert!(c.compat_mode);
}

/// The HCL that sets the dotted `key` to `value`.
fn nested(key: &str, value: bool) -> String {
    let mut parts = key.rsplit('.');
    let last = format!("{} = {value}", parts.next().unwrap());
    parts.fold(last, |inner, block| format!("{block} {{\n{inner}\n}}"))
}

// req: AGT-001, SEC-010
#[test]
fn contradicting_verify_keys_refuse_the_start() {
    // ruling: M5-Q34
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.hcl");
    for (old, new) in [
        ("verify_incoming", "tls.defaults.verify_incoming"),
        ("verify_outgoing", "tls.defaults.verify_outgoing"),
        (
            "verify_server_hostname",
            "tls.defaults.verify_server_hostname",
        ),
        ("verify_incoming_rpc", "tls.internal_rpc.verify_incoming"),
        ("verify_incoming_https", "tls.https.verify_incoming"),
    ] {
        for value in [true, false] {
            let want = format!(
                "{old} = {value} contradicts {new} = {}: remove {old}, which is deprecated",
                !value
            );
            let both = |other| format!("{}\n{}", nested(old, value), nested(new, other));
            assert_eq!(err(&server_hcl(&both(!value))), want);
            load(&server_hcl(&both(value))).unwrap();
            // From two sources, whichever is the stronger.
            let (old, new) = (nested(old, value), nested(new, !value));
            for (file, fragment) in [(&old, &new), (&new, &old)] {
                std::fs::write(&path, file).unwrap();
                let mut s = server_hcl(fragment);
                s.sources.insert(0, Source::File(path.clone()));
                assert_eq!(err(&s), want);
            }
        }
    }
}

// req: AGT-001
#[test]
fn an_exception_for_one_port_is_no_contradiction() {
    // ruling: M5-Q34
    for general in ["verify_incoming", "tls.defaults.verify_incoming"] {
        for (rpc, https) in [
            ("verify_incoming_rpc", "verify_incoming_https"),
            (
                "tls.internal_rpc.verify_incoming",
                "tls.https.verify_incoming",
            ),
        ] {
            for value in [true, false] {
                let tls = |special: &str| {
                    let mut s = server_hcl(&nested(general, value));
                    s.sources.push(Source::Hcl(nested(special, !value)));
                    load(&s).unwrap().config.tls
                };
                let t = tls(https);
                assert_eq!(t.https.verify_incoming, !value, "{https}");
                assert_eq!(t.internal_rpc.verify_incoming, value, "{https}");
                let t = tls(rpc);
                assert_eq!(t.internal_rpc.verify_incoming, !value, "{rpc}");
                assert_eq!(t.https.verify_incoming, value, "{rpc}");
            }
        }
    }
}

// req: AGT-001
#[test]
fn rpc_can_be_the_exception_to_verify_server_hostname() {
    // ruling: M5-Q34: the old key maps to `tls.defaults`.
    let s = server_hcl(&format!(
        "{}\n{}",
        nested("verify_server_hostname", true),
        nested("tls.internal_rpc.verify_server_hostname", false)
    ));
    let tls = load(&s).unwrap().config.tls;
    assert!(tls.defaults.verify_server_hostname);
    assert!(!tls.internal_rpc.verify_server_hostname);
}

// req: AGT-001, SEC-010
#[test]
fn contradicting_tls_min_versions_refuse_the_start() {
    // ruling: M5-Q34
    let both = |old: &str, new: &str| {
        server_hcl(&format!(
            "tls_min_version = \"{old}\"\n\
             tls {{\n  defaults {{\n    tls_min_version = \"{new}\"\n  }}\n}}"
        ))
    };
    for (old, new) in [("TLSv1_3", "TLSv1_2"), ("TLSv1_2", "TLSv1_3")] {
        assert_eq!(
            err(&both(old, new)),
            format!(
                "tls_min_version = \"{old}\" contradicts tls.defaults.tls_min_version = \"{new}\": \
                 remove tls_min_version, which is deprecated"
            )
        );
    }
    let tls = load(&both("TLSv1_3", "TLSv1_3")).unwrap().config.tls;
    assert_eq!(tls.https.tls_min_version, "TLSv1_3");
    // An exception for one block stays.
    let s = server_hcl(
        "tls_min_version = \"TLSv1_3\"\ntls {\n  https {\n    tls_min_version = \"TLSv1_2\"\n  }\n}",
    );
    let tls = load(&s).unwrap().config.tls;
    assert_eq!(tls.internal_rpc.tls_min_version, "TLSv1_3");
    assert_eq!(tls.https.tls_min_version, "TLSv1_2");
}

// req: AGT-001
#[test]
fn discovery_max_stale_is_off_by_default() {
    // http-api.md §9.10
    let bound = |hcl: &str| {
        let loaded = load(&server_hcl(hcl)).unwrap();
        assert_eq!(loaded.ignored, [""; 0]);
        loaded.config.discovery_max_stale
    };
    assert!(bound("").is_zero());
    for (v, want) in [("0s", 0), ("-1s", 0), ("10s", 10)] {
        let got = bound(&format!("discovery_max_stale = \"{v}\""));
        assert_eq!(got.as_secs(), want, "{v}");
    }
    assert_eq!(
        err(&server_hcl("discovery_max_stale = 10")),
        "'discovery_max_stale' expected type 'string', got unconvertible type 'int'"
    );
}

/// What the CLI and the agent print behind their prefix.
fn refusal(s: &Sources) -> String {
    load(s).unwrap_err().refusal()
}

// req: AGT-001
#[test]
fn two_listeners_on_one_port_are_refused() {
    let cert = "tls { https { cert_file = \"/c\" key_file = \"/k\" } }";
    for (fragment, want) in [
        // `fixtures/cli/more/f16-validate.txt`; the other names and the overlaps are unsu text.
        (
            "ports { http = 8500 dns = 8500 }",
            "HTTP address 127.0.0.1:8500 already configured for DNS",
        ),
        (
            "ports { dns = 8500 }\naddresses { dns = \"::ffff:127.0.0.1\" }",
            "HTTP address 127.0.0.1:8500 already configured for DNS",
        ),
        (
            &format!("ports {{ https = 8500 }}\n{cert}"),
            "HTTPS address 127.0.0.1:8500 already configured for HTTP",
        ),
        (
            "ports { server = 8500 }",
            "server RPC address 0.0.0.0:8500 already configured for HTTP",
        ),
        (
            "ports { serf_lan = 8300 }\nbind_addr = \"192.0.2.1\"",
            "Serf LAN address 192.0.2.1:8300 already configured for server RPC",
        ),
        (
            "ports { serf_wan = 8301 }\nserf_wan = \"192.0.2.1\"",
            "Serf WAN address 192.0.2.1:8301 already configured for Serf LAN",
        ),
        (
            "client_addr = \"0.0.0.0 127.0.0.1\"",
            "DNS address 127.0.0.1:8600 already configured for DNS",
        ),
        (
            "client_addr = \"::1 ::\"",
            "DNS address [::]:8600 already configured for DNS",
        ),
    ] {
        assert_eq!(refusal(&server_hcl(fragment)), want, "{fragment}");
    }
    for fragment in [
        "ports { dns = 8500 }\naddresses { dns = \"127.0.0.2\" }",
        "ports { server = 8500 }\nbind_addr = \"127.0.0.2\"",
        // Off, or any free port.
        "ports { http = 0 https = 0 dns = 0 }",
        "ports { http = -1 https = -1 dns = -1 serf_wan = -1 }",
        "ports { serf_wan = 0 }",
        "client_addr = \":: 0.0.0.0\"",
        // It depends on the system, so the start tells.
        "ports { dns = 8500 }\naddresses { dns = \"::\" }",
    ] {
        load(&server_hcl(fragment)).unwrap_or_else(|e| panic!("{fragment}: {e}"));
    }
    // A client agent has no port of a server and no WAN pool.
    load(&hcl("ports { server = 8500 serf_wan = 8500 }")).unwrap();
}

// req: AGT-001
#[test]
fn a_port_out_of_range_is_refused() {
    for key in ["server", "serf_lan", "serf_wan", "http", "https", "dns"] {
        for port in [65536_i64, 70000, 5_000_000_000] {
            let fragment = format!("ports {{ {key} = {port} }}");
            // `fixtures/cli/more/f16-validate.txt`
            let want = format!("1 error occurred:\n\t* ports.{key}: invalid port: {port}\n\n");
            assert_eq!(refusal(&server_hcl(&fragment)), want);
        }
    }
    let largest = load(&server_hcl("ports { http = 65535 }")).unwrap();
    assert_eq!(largest.config.ports.http, 65535);
    // A server cannot run without its LAN pool. unsu text
    for port in [-1, 0] {
        let want = format!("ports.serf_lan: invalid port: {port}");
        let hcl = format!("ports {{ serf_lan = {port} }}");
        assert_eq!(err(&server_hcl(&hcl)), want);
    }
    // Not opened yet, so a config that has it starts.
    load(&server_hcl("ports { grpc = 70000 grpc_tls = 70000 }")).unwrap();
}

// req: AGT-001
#[test]
fn a_data_dir_is_looked_at_and_not_created() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().display();
    std::fs::write(tmp.path().join("file"), "").unwrap();
    std::os::unix::fs::symlink("file", tmp.path().join("link")).unwrap();
    let with = |dir: &str| Sources {
        flags: Flags {
            server: Some(true),
            data_dir: Some(dir.to_owned()),
            ..Flags::default()
        },
        ..Sources::default()
    };
    // `fixtures/cli/more/f16-validate.txt`
    for name in ["file", "link"] {
        let want = format!("data_dir \"{base}/{name}\" is not a directory");
        assert_eq!(refusal(&with(&format!("{base}/{name}"))), want);
    }
    let want = |dir: &str| format!("Error getting info on data_dir: stat {dir}: not a directory");
    let below = format!("{base}/file/x");
    assert_eq!(refusal(&with(&below)), want(&below));
    // It begins no line of its own.
    let odd = refusal(&with(&format!("{below}\nConfiguration is valid!")));
    assert_eq!(odd, want(&format!("{below}\\nConfiguration is valid!")));

    load(&with(&format!("{base}"))).unwrap();
    load(&with(&format!("{base}/new/data"))).unwrap();
    assert!(!tmp.path().join("new").exists());
    // `-dev` does not use it.
    let mut dev = with(&format!("{base}/file"));
    dev.flags.dev = true;
    load(&dev).unwrap();
}

// req: AGT-001
#[test]
fn acls_are_refused() {
    // ruling: M4c-Q75 (amended): fail closed until ACLs exist; only "allow" or unset starts.
    // unsu text
    for (fragment, set) in [
        ("acl { enabled = true }", "acl.enabled = true"),
        (
            "acl { enabled = true default_policy = \"allow\" }",
            "acl.enabled = true",
        ),
        (
            "acl { default_policy = \"deny\" }",
            "acl.default_policy = \"deny\"",
        ),
        (
            "acl { default_policy = \"Deny\" }",
            "acl.default_policy = \"Deny\"",
        ),
        (
            "acl { default_policy = \"x\" }",
            "acl.default_policy = \"x\"",
        ),
    ] {
        let want = format!("{set} is set, but unsu has no ACLs yet: remove it to start");
        assert_eq!(refusal(&server_hcl(fragment)), want, "{fragment}");
    }
    load(&server_hcl(
        "acl { enabled = false default_policy = \"allow\" }",
    ))
    .unwrap();
}

// req: AGT-001, WIRE-006
#[test]
fn https_needs_a_certificate() {
    let with = |tls: &str| server_hcl(&format!("ports {{ https = 8501 }}\n{tls}"));
    // unsu text
    assert_eq!(
        refusal(&with("")),
        "tls.https: cert_file and key_file must be set when ports.https is above 0, or ports.https to -1"
    );
    for one in ["cert_file", "key_file"] {
        assert_eq!(
            refusal(&with(&format!("tls {{ https {{ {one} = \"/x\" }} }}"))),
            "tls.https: cert_file and key_file must be set together"
        );
    }
    // The files are read at the start alone.
    load(&with("cert_file = \"/nofile\"\nkey_file = \"/nofile\"")).unwrap();
    load(&server_hcl("tls { https { cert_file = \"/x\" } }")).unwrap();
}

// req: AGT-001 (agent-operations.md §12, ruling M13-Q15)
#[test]
fn the_keys_of_the_log_file() {
    let keys = |text: &str| load(&server_hcl(text));
    let given = "log_json = true\nlog_file = \"/l/\"\nlog_rotate_bytes = 65536\n\
                 log_rotate_duration = \"90m\"\nlog_rotate_max_files = -1";
    let loaded = keys(given).unwrap();
    let want = LogFileKeys {
        json: true,
        file: "/l/".to_owned(),
        rotate_bytes: 65536,
        rotate_duration: Duration::from_mins(90),
        rotate_max_files: -1,
    };
    assert_eq!(loaded.config.log, want);
    assert!(
        loaded.warnings.iter().all(|w| !w.contains("log_")),
        "{:?}",
        loaded.warnings
    );
    assert_eq!(loaded.ignored, [""; 0]);
    assert_eq!(keys("").unwrap().config.log, LogFileKeys::default());

    // Recorded.
    let bad = keys("log_rotate_duration = \"x\"").unwrap_err().to_string();
    let want = "log_rotate_duration: invalid duration: \"x\": time: invalid duration \"x\"";
    assert!(bad.contains(want), "{bad}");

    let odd = "log_rotate_bytes = 1\nlog_rotate_duration = \"-1s\"\n";
    let loaded = keys(&format!("{odd}log_file = \"/l/a\"")).unwrap();
    for want in [
        "log_rotate_bytes = 1 counts as 65536, the least",
        "log_rotate_duration = \"-1s\" counts as 24h",
    ] {
        assert!(
            loaded.warnings.iter().any(|w| w == want),
            "{:?}",
            loaded.warnings
        );
    }
    assert_eq!(loaded.config.log.rotate_duration, Duration::ZERO);
    // Without a file they do nothing and say nothing.
    let loaded = keys(odd).unwrap();
    assert!(
        loaded.warnings.iter().all(|w| !w.contains("log_")),
        "{:?}",
        loaded.warnings
    );
}
