//! The keys of DNS (config.md §5.2, §5.5).
#![allow(clippy::unwrap_used)] // test-only helper

mod common;

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use common::{err, hcl, server_hcl};
use unsu_config::{Dns, RecursorStrategy, Soa, Source, load, resolve_advertise};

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
        "alt_domain = \"alt\"\ndomain = \"d\"\n\
         ports { dns = 8601 }\naddresses { dns = \"127.0.0.1\" }\n\
         dns_config {\n  use_cache = true\n  cache_max_age = \"1s\"\n  prefer_namespace = true\n  \
         allow_stale = true\n  max_stale = \"1s\"\n  node_ttl = \"1s\"\n  \
         service_ttl = { \"we*\" = \"1s\", \"*sub\" = \"4s\", \"*\" = \"2s\" }\n  enable_truncate = true\n  \
         only_passing = true\n  disable_compression = true\n  udp_answer_limit = 1\n  \
         a_record_limit = 1\n  enable_additional_node_meta_txt = true\n  \
         soa { expire = 1 refresh = 1 retry = 1 min_ttl = 1 }\n}",
    ))
    .unwrap();
    assert_eq!(loaded.ignored, ["dns_config.prefer_namespace",]);
    let cache = |d: &unsu_config::Dns| (d.use_cache, d.cache_max_age);
    assert_eq!(cache(&loaded.config.dns), (true, Duration::from_secs(1)));
    // config.md §5.5
    assert_eq!(cache(&dns("")), (false, Duration::ZERO));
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

fn recursors(list: &str) -> String {
    format!("recursors = [{list}]\n")
}

// req: DNSS-003
#[test]
fn recursors_and_their_defaults() {
    let d = dns("");
    // config.md §5.5
    let default = (vec![], RecursorStrategy::Sequential, Duration::from_secs(2));
    assert_eq!(
        (d.recursors, d.recursor_strategy, d.recursor_timeout),
        default
    );

    let list = "\"192.0.2.1\", \"192.0.2.2:5300\", \"2001:db8::1\", \"[2001:db8::2]:54\", \
                \"[2001:db8::3]\", \"192.0.2.1:53\", \"::ffff:192.0.2.1\"";
    let keys = "dns_config { recursor_strategy = \"random\" recursor_timeout = \"500ms\" }";
    let loaded = load(&hcl(&(recursors(list) + keys))).unwrap();
    assert_eq!((loaded.ignored, loaded.warnings), (vec![], vec![]));
    let d = loaded.config.dns;
    // dns.md §19.5; brackets without a port: ruling: REC-Q11
    let want = [
        "192.0.2.1:53",
        "192.0.2.2:5300",
        "[2001:db8::1]:53",
        "[2001:db8::2]:54",
        "[2001:db8::3]:53",
    ];
    let want: Vec<SocketAddr> = want.iter().map(|a| a.parse().unwrap()).collect();
    assert_eq!(d.recursors, want);
    assert_eq!(d.recursor_strategy, RecursorStrategy::Random);
    assert_eq!(d.recursor_timeout, Duration::from_millis(500));
}

// req: DNSS-003
#[test]
fn bad_recursors_are_refused() {
    // dns.md §19.5; ruling: REC-Q11 for those that Consul takes.
    for bad in [
        "resolver.test",
        "resolver.test:53",
        "",
        "192.0.2.1:0",
        "192.0.2.1:99999",
        "[192.0.2.1]",
        "0.0.0.0",
        "[::]:53",
        "::ffff:0.0.0.0",
        "224.0.0.1",
        "ff02::1",
        "255.255.255.255",
        "::ffff:255.255.255.255",
        "fe80::1",
        "[febf::1]:54",
    ] {
        let text = err(&hcl(&recursors(&format!("\"192.0.2.1\", \"{bad}\""))));
        let start = format!("Invalid recursor address: \"{bad}\"");
        assert!(text.starts_with(&start), "{text}");
        let is_link_local = bad.contains("fe");
        assert_eq!(text.contains("[fe80::1%2]:53"), is_link_local, "{text}");
    }
    // unsu text
    assert_eq!(
        err(&hcl("dns_config { recursor_strategy = \"other\" }")),
        "dns_config.recursor_strategy must be one of 'sequential' or 'random', got \"other\""
    );
    for time in ["0s", "-1s"] {
        assert_eq!(
            err(&hcl(&format!(
                "dns_config {{ recursor_timeout = \"{time}\" }}"
            ))),
            format!("dns_config.recursor_timeout: duration must be positive: \"{time}\"")
        );
    }
}

// req: DNSS-003, SEC-007
#[test]
fn an_agent_is_not_its_own_recursor() {
    // ruling: REC-Q6
    let any = "addresses { dns = \"0.0.0.0\" }\nbind_addr = \"192.0.2.7\"\n\
               advertise_addr = \"198.51.100.7\"";
    let any6 = "addresses { dns = \"::\" }";
    let both = "addresses { dns = \"127.0.0.2 ::\" }";
    let own = "addresses { dns = \"192.0.2.7\" }";
    let off = &format!("{any}\nports {{ dns = -1 }}");
    let other = &format!("{any}\nports {{ dns = 53 }}");
    for (hcl, recursor, is_own) in [
        ("", "127.0.0.1:8600", true),
        ("", "[::ffff:127.0.0.1]:8600", true),
        ("", "127.0.0.1:8601", false),
        ("", "127.0.0.2:8600", false),
        (own, "192.0.2.7:8600", true),
        (own, "127.0.0.1:8600", false),
        (any, "127.0.0.2:8600", true),
        (any, "192.0.2.7:8600", true),
        (any, "198.51.100.7:8600", true),
        (any, "192.0.2.8:8600", false),
        (any, "192.0.2.7", false),
        (any6, "[::1]:8600", true),
        (any6, "127.0.0.1:8600", true),
        // Nothing of the agent listens there: `0.0.0.0` has no IPv6, and `::` beside an IPv4
        // address no IPv4.
        (any, "[::1]:8600", false),
        (both, "127.0.0.1:8600", false),
        (both, "127.0.0.2:8600", true),
        (both, "[::1]:8600", true),
        ("addresses { dns = \"0.0.0.0 ::\" }", "127.0.0.1:8600", true),
        (other, "192.0.2.7", true),
        (off, "127.0.0.1:8600", false),
        (off, "192.0.2.7:8600", false),
    ] {
        // Another one before it does not hide it.
        let list = recursors(&format!("\"192.0.2.99\", \"{recursor}\""));
        let got = load(&server_hcl(&(list + hcl)));
        let got = got.map(drop).map_err(|e| e.to_string());
        let what = format!("{hcl}: {recursor}: {got:?}");
        assert_eq!(got.is_err(), is_own, "{what}");
        if let Err(text) = got {
            assert!(text.starts_with("Invalid recursor address: "), "{what}");
        }
    }

    // The address that the agent finds by itself, too.
    let hcl = recursors("\"10.89.250.60:8600\"") + any6 + "\nbind_addr = \"0.0.0.0\"";
    let mut config = load(&server_hcl(&hcl)).unwrap().config;
    let text = resolve_advertise(&mut config, &[Ipv4Addr::new(10, 89, 250, 60)]);
    let text = text.unwrap_err().to_string();
    assert!(text.starts_with("Invalid recursor address: "), "{text}");
}

// req: DNSS-003
#[test]
fn recursors_that_take_too_long_are_warned_about() {
    // ruling: REC-Q4, 10 s for all
    let three = "\"192.0.2.1\", \"192.0.2.2\", \"192.0.2.3\"";
    for (list, timeout, warns) in [
        (three, "3333ms", false),
        ("\"192.0.2.1\"", "10s", false),
        (three, "3334ms", true),
        ("\"192.0.2.1\"", "2562047h", true),
        // Nobody is asked.
        ("", "11s", false),
    ] {
        let timeout = format!("dns_config {{ recursor_timeout = \"{timeout}\" }}");
        let warnings = load(&hcl(&(recursors(list) + &timeout))).unwrap().warnings;
        assert_eq!(warnings.len(), usize::from(warns), "{warnings:?}");
        let last = warnings.iter().any(|w| w.contains("the last ones"));
        assert_eq!(last, warns && list == three, "{warnings:?}");
        let text = "dns_config.recursor_timeout: ";
        assert!(warnings.iter().all(|w| w.starts_with(text)), "{warnings:?}");
    }
}
