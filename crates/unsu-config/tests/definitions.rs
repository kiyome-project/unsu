//! The services and checks of config files (AE-002, config.md §6, agent.md §6).

#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only crate

use unsu_config::{Definition, Flags, InFile, Source, Sources, load};
use unsu_structs::{CheckType, ServiceDefinition};

/// What `files` define, by name and text, and then `-hcl` with `hcl`.
fn defined(files: &[(&str, &str)], hcl: &str) -> Result<Vec<InFile>, String> {
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in files {
        std::fs::write(dir.path().join(name), text).unwrap();
    }
    let sources = vec![
        Source::Dir(dir.path().to_owned()),
        Source::Hcl(hcl.to_owned()),
    ];
    let loaded = load(&Sources {
        sources,
        flags: Flags {
            data_dir: Some("/tmp/d".to_owned()),
            bind: Some("127.0.0.1".to_owned()),
            ..Flags::default()
        },
        ..Sources::default()
    });
    let mut loaded = loaded.map_err(|e| e.to_string())?;
    assert!(loaded.ignored.is_empty(), "{:?}", loaded.ignored);
    let place = format!("{}/", dir.path().display());
    for def in &mut loaded.definitions {
        def.file = def.file.replace(&place, "");
    }
    Ok(loaded.definitions)
}

fn names(all: &[InFile]) -> Vec<String> {
    all.iter().map(ToString::to_string).collect()
}

fn service(def: &InFile) -> &ServiceDefinition {
    let Definition::Service(service) = &def.def else {
        panic!("{def}");
    };
    service
}

fn error(hcl: &str) -> String {
    defined(&[], hcl).err().unwrap()
}

// req: AE-002
#[test]
fn every_block_of_every_file_counts_in_the_order_of_the_files() {
    let files = [
        (
            "b.json",
            r#"{"service": {"name": "web"}, "check": {"name": "k", "ttl": "1m"}}"#,
        ),
        (
            "a.hcl",
            "service { name = \"last\" }\nservices { name = \"x\" }\nservices { name = \"y\", id = \"y1\" }\n\
             check { id = \"c2\", ttl = \"1m\" }\nchecks = [{ id = \"c1\", ttl = \"1m\" }]",
        ),
    ];
    let all = defined(&files, "service { name = \"web\" }").unwrap();
    assert_eq!(
        names(&all),
        [
            "a.hcl: service \"x\"",
            "a.hcl: service \"y1\"",
            "a.hcl: service \"last\"",
            "a.hcl: check \"c1\"",
            "a.hcl: check \"c2\"",
            "b.json: service \"web\"",
            "b.json: check \"k\"",
            "-hcl: service \"web\"",
        ]
    );
}

// req: AE-002 (ruling M9-Q14)
#[test]
fn a_definition_is_read_whole_and_its_token_never_shown() {
    let hcl = r#"
service {
  name = "web"
  port = 80
  tags = ["a"]
  token = "s3cret-1"
  enable_tag_override = true
  tagged_addresses { lan { address = "10.0.0.1", port = 81 } }
  check { ttl = "1m30s", deregister_critical_service_after = "5m" }
  checks = [{ id = "c", http = "http://x", interval = "10s", timeout = "1s", status = "passing" }]
}
check {
  name = "k"
  service_id = "web"
  token = "s3cret-2"
  notes = "n"
  ttl = "1h"
}
"#;
    let all = defined(&[], hcl).unwrap();
    let web = service(&all[0]);
    assert_eq!((&*web.token, web.port), ("s3cret-1", 80));
    assert!(web.enable_tag_override);
    assert_eq!(web.tagged_addresses.as_ref().unwrap()["lan"].port, 81);
    let weights = web.weights.as_ref().unwrap();
    assert_eq!((weights.passing, weights.warning), (1, 1));
    assert_eq!(web.check, CheckType::default());
    // agent.md §6, "check and checks in a service"
    let checks = web.checks.as_ref().unwrap();
    assert_eq!((&*checks[0].check_id, &*checks[0].http), ("c", "http://x"));
    assert_eq!(
        (checks[0].interval, checks[0].timeout),
        (10_000_000_000, 1_000_000_000)
    );
    assert_eq!(checks[1].ttl, 90_000_000_000);
    assert_eq!(checks[1].deregister_critical_service_after, 300_000_000_000);
    let Definition::Check(k) = &all[1].def else {
        panic!("{}", all[1]);
    };
    assert_eq!((&*k.service_id, &*k.token), ("web", "s3cret-2"));
    assert_eq!((&*k.check.notes, k.check.ttl), ("n", 3_600_000_000_000));
    let shown = format!("{all:?}");
    assert!(
        shown.contains("service \"web\"") && !shown.contains("s3cret"),
        "{shown}"
    );
}

// req: CHK-001 (checks.md §5.4)
#[test]
fn h2ping_has_tls_unless_it_is_turned_off() {
    let hcl = "service { name = \"a\", checks = [{ h2ping = \"h:1\" }, { http = \"h\" }] }\n\
               checks = [{ name = \"b\", h2ping = \"h:1\", h2ping_use_tls = false }, \
               { name = \"c\", h2ping = \"h:1\", h2ping_use_tls = true }, { name = \"d\", h2ping = \"\" }]";
    let all = defined(&[], hcl).unwrap();
    let mut tls: Vec<_> = service(&all[0]).checks.iter().flatten().collect();
    tls.extend(all[1..].iter().map(|def| match &def.def {
        Definition::Check(def) => &def.check,
        Definition::Service(_) => panic!("{def}"),
    }));
    let tls: Vec<_> = tls.iter().map(|c| c.h2_ping_use_tls).collect();
    assert_eq!(tls, [true, false, false, true, false]);
}

// req: AE-002
#[test]
fn a_wrong_definition_is_refused_with_its_place() {
    for (hcl, why) in [
        (
            "service { name = \"a\", nope = 1 }",
            "invalid config key service.nope",
        ),
        (
            "services = [{ name = \"a\" }, { port = \"x\" }]",
            "services[1].port",
        ),
        (
            "check { name = \"a\", nope = 1 }",
            "invalid config key check.nope",
        ),
        ("check { name = \"a\", ttl = \"x\" }", "check.ttl"),
        ("service { name = \"a\", token = 5 }", "service.token"),
        (
            "service { token = \"s3cret\", Token = \"s3cret\" }",
            "is there twice",
        ),
        (
            "service { name = \"a\", proxy { config = \"s3cret\" } }",
            "'service.proxy.config' expected a map or struct, got \"string\"",
        ),
        (
            "service { name = \"a\", proxy { upstreams = [{ config = \"s3cret\" }] } }",
            "'service.proxy.upstreams[0].config' expected a map or struct, got \"string\"",
        ),
        (
            "service { name = \"a\", proxy { envoy_extensions = [{ arguments = \"s3cret\" }] } }",
            "'service.proxy.envoy_extensions[0].arguments' expected a map or struct",
        ),
        // Too large for its field, of which the parser quotes the value.
        ("service { name = \"a\", port = 1e30 }", "service.port"),
        // The recorded texts of `unsu services`, for which it is the same code.
        (
            "service { name = \"a\", kind = \"connect-proxy\" }",
            "Port or SocketPath must be set for a connect-proxy",
        ),
    ] {
        let error = error(hcl);
        assert!(
            error.contains(why) && !error.contains("s3cret"),
            "{hcl}: {error}"
        );
    }
}
