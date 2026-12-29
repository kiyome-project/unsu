//! The keys of DNS (config.md §5.2, §5.5).
#![allow(clippy::unwrap_used)] // test-only helper

mod common;

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use common::{err, hcl, server_hcl};
use unsu_config::{Dns, Soa, Source, load};

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

fn dns(inner: &str) -> Dns {
    let s = server_hcl(&format!("dns_config {{\n{inner}\n}}"));
    load(&s).unwrap().config.dns
}

// req: DNS-003
#[test]
fn dns_variants_load() {
    let default = dns("");
    let secs = Duration::from_secs;
    let ttl = Dns {
        node_ttl: secs(5),
        service_ttl: BTreeMap::from([("*".into(), secs(10)), ("web".into(), secs(20))]),
        node_meta_txt: false,
        soa: Soa {
            expire: 333,
            refresh: 111,
            retry: 222,
            min_ttl: 30,
        },
        ..default.clone()
    };
    let mut want = BTreeMap::from([
        ("ttl", ttl),
        (
            "udp5",
            Dns {
                udp_answer_limit: 5,
                ..default.clone()
            },
        ),
        (
            "a4",
            Dns {
                a_record_limit: 4,
                ..default.clone()
            },
        ),
        (
            "both",
            Dns {
                udp_answer_limit: 10,
                a_record_limit: 6,
                ..default.clone()
            },
        ),
        (
            "passing",
            Dns {
                only_passing: true,
                ..default.clone()
            },
        ),
        (
            "trunc",
            Dns {
                enable_truncate: true,
                ..default
            },
        ),
    ]);
    for entry in std::fs::read_dir(common::fixtures().join("../dns/variants")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "hcl") {
            continue;
        }
        let name = path.file_stem().unwrap().to_str().unwrap().to_owned();
        // The recorded agents were clients.
        let mut s = server_hcl("server = true");
        s.sources.insert(0, Source::File(path));
        let want = want.remove(name.as_str());
        assert_eq!(Some(load(&s).unwrap().config.dns), want, "{name}");
    }
    assert!(want.is_empty(), "{want:?}");
}

// req: DNS-003
#[test]
fn the_other_dns_keys_are_read() {
    let d = dns(
        "allow_stale = false\nmax_stale = \"5s\"\ndisable_compression = true\n\
         service_ttl = { \"Web-API\" = \"1500ms\" \"ΟΔΟΣİ\" = \"1s\" }",
    );
    assert!(!d.allow_stale && d.disable_compression);
    assert_eq!(d.max_stale, Duration::from_secs(5));
    // ruling: M6-Q35, without case
    let ttl = BTreeMap::from([
        ("web-api".into(), Duration::from_millis(1500)),
        // server.md §5.6: each character alone
        ("οδοσi".into(), Duration::from_secs(1)),
    ]);
    assert_eq!(d.service_ttl, ttl);
    // unsu text
    assert_eq!(
        err(&hcl("dns_config { service_ttl = { \"web\" = \"5\" } }")),
        "dns_config.service_ttl.web: invalid duration: \"5\": time: missing unit in duration \"5\""
    );
}

// req: DNS-003
#[test]
fn one_service_with_two_ttls_is_warned_about() {
    let service_ttl = "{ \"web\" = \"1s\" \"Web\" = \"2s\" \"api\" = \"3s\" }";
    let loaded = load(&hcl(&format!(
        "dns_config {{ service_ttl = {service_ttl} }}"
    )))
    .unwrap();
    // unsu text
    assert_eq!(
        loaded.warnings,
        [
            "dns_config.service_ttl: \"web\" is there more than once, as names have no case: 1s counts"
        ]
    );
    let ttl = |name: &str, secs| (name.to_owned(), Duration::from_secs(secs));
    assert_eq!(
        loaded.config.dns.service_ttl,
        BTreeMap::from([ttl("api", 3), ttl("web", 1)])
    );
}

// req: DNS-003, ARC-6
#[test]
fn dns_numbers_out_of_range() {
    let d = dns("udp_answer_limit = 0\na_record_limit = 0");
    assert_eq!((d.udp_answer_limit, d.a_record_limit), (0, 0));
    // dns.md §13.4
    let file = common::fixtures().join("../dns/m6/recorded/f10.jsonl");
    let recorded = std::fs::read_to_string(file).unwrap();
    for key in ["udp_answer_limit", "a_record_limit"] {
        let refused = err(&hcl(&format!("dns_config {{ {key} = -1 }}")));
        assert!(
            recorded.contains(&format!("\"==> {refused}\"")),
            "{refused}"
        );
    }
    for key in ["expire", "refresh", "retry", "min_ttl"] {
        for value in [-1, 1_i64 << 32] {
            // unsu text
            assert_eq!(
                err(&hcl(&format!("dns_config {{ soa {{ {key} = {value} }} }}"))),
                format!("dns_config.soa.{key}: {value} is out of range")
            );
        }
    }
    let d = dns("soa { min_ttl = 4294967295 }");
    assert_eq!((d.soa.min_ttl, d.soa.expire), (u32::MAX, 86400));
}

// req: DNS-006
#[test]
fn dns_addresses() {
    let addresses = |hcl: &str| load(&server_hcl(hcl)).unwrap().config.addresses;
    let both = [LOCALHOST, IpAddr::V6(Ipv6Addr::LOCALHOST)];
    let two: IpAddr = [127, 0, 0, 2].into();
    let client = "client_addr = \"127.0.0.2\"\n";

    let a = addresses(&format!("{client}addresses {{ dns = \"127.0.0.1 ::1\" }}"));
    assert_eq!((a.dns, a.http), (both.to_vec(), vec![two]));
    // config.md §5.2
    for hcl in ["", "addresses { dns = \"\" }", "addresses { dns = \"  \" }"] {
        assert_eq!(addresses(&format!("{client}{hcl}")).dns, [two], "{hcl}");
    }
    // config.md §5.2, "listens nowhere". ruling: M5-Q35, only where the API has its own.
    let a = addresses(
        "client_addr = \"\"\naddresses {\n  http = \"127.0.0.1\"\n  https = \"127.0.0.1\"\n}",
    );
    assert_eq!((a.dns, a.http), (vec![], vec![LOCALHOST]));
    for hcl in ["", "addresses { http = \"127.0.0.1\" }"] {
        assert_eq!(
            err(&server_hcl(&format!("client_addr = \"\"\n{hcl}"))),
            "client_addr: at least one ip address is needed"
        );
    }
    assert_eq!(
        err(&hcl("addresses { dns = \"x\" }")),
        "addresses.dns: invalid ip address: x"
    );
}

// req: DNS-006
#[test]
fn dns_flags() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a.hcl");
    std::fs::write(&file, "domain = \"file.\"\nports { dns = 1 }").unwrap();
    let mut s = server_hcl("");
    s.sources = vec![Source::File(file)];
    let c = load(&s).unwrap().config;
    assert_eq!((c.ports.dns, c.domain.as_str()), (1, "file."));
    s.flags.dns_port = Some(8601);
    s.flags.domain = Some("x.".into());
    s.flags.alt_domain = Some("Y".into());
    let c = load(&s).unwrap().config;
    assert_eq!((c.ports.dns, c.domain.as_str()), (8601, "x."));
    assert_eq!(c.alt_domain, "Y");
}

// req: DNS-003
#[test]
fn keys_without_effect() {
    // ruling: M6-Q25
    let loaded = load(&hcl(
        "recursors = [\"192.0.2.1\"]\nalt_domain = \"alt\"\ndomain = \"d\"\n\
         ports { dns = 8601 }\naddresses { dns = \"127.0.0.1\" }\n\
         dns_config {\n  recursor_strategy = \"random\"\n  recursor_timeout = \"1s\"\n  \
         use_cache = true\n  cache_max_age = \"1s\"\n  prefer_namespace = true\n  \
         allow_stale = true\n  max_stale = \"1s\"\n  node_ttl = \"1s\"\n  \
         service_ttl = { \"we*\" = \"1s\", \"*sub\" = \"4s\", \"*\" = \"2s\" }\n  enable_truncate = true\n  \
         only_passing = true\n  disable_compression = true\n  udp_answer_limit = 1\n  \
         a_record_limit = 1\n  enable_additional_node_meta_txt = true\n  \
         soa { expire = 1 refresh = 1 retry = 1 min_ttl = 1 }\n}",
    ))
    .unwrap();
    assert_eq!(
        loaded.ignored,
        [
            "dns_config.cache_max_age",
            "dns_config.prefer_namespace",
            "dns_config.recursor_strategy",
            "dns_config.recursor_timeout",
            "dns_config.use_cache",
            "recursors",
        ]
    );
    // ruling: M6-Q35. unsu text
    assert_eq!(
        loaded.warnings,
        ["dns_config.service_ttl: \"*sub\" matches no service: a `*` counts only at the end"]
    );
    // dns.md §20
    let ttl = BTreeMap::from([
        ("*".into(), Duration::from_secs(2)),
        ("we*".into(), Duration::from_secs(1)),
    ]);
    assert_eq!(loaded.config.dns.service_ttl, ttl);
}
