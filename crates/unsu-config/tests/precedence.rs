//! Sources, merge order and flag precedence (config.md §3, §9.4).
#![allow(clippy::panic)] // test-only helper

mod common;

use std::time::Duration;

use common::{golden, sources_from_cmd};
use kiyome_gotypes::duration::format_go;
use serde_json::{Value, json};
use unsu_config::{Config, Format, Source, Sources, load};

/// The `DebugConfig` field `name` of `c`, as in a `.fields` file.
fn field(c: &Config, name: &str) -> Value {
    match name {
        "Datacenter" => json!(c.datacenter),
        "NodeName" => json!(c.node_name),
        "RetryJoinLAN" => json!(c.retry_join),
        "ServerPort" => json!(c.ports.server),
        "DNSPort" => json!(c.ports.dns),
        "SerfPortLAN" => json!(c.ports.serf_lan),
        "NodeMeta" => json!(c.node_meta),
        "LeaveOnTerm" => json!(c.leave_on_terminate),
        "SessionTTLMin" => json!(format_go(c.session_ttl_min.unwrap_or(Duration::ZERO))),
        "RetryJoinIntervalLAN" => json!(format_go(c.retry_interval)),
        "RetryJoinMaxAttemptsLAN" => json!(c.retry_max),
        other => panic!("field {other} is not mapped"),
    }
}

// req: AGT-001
#[test]
fn flags_override_files() {
    let dir = common::fixtures().join("golden");
    let mut cases: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter_map(|n| Some(n.strip_prefix("prec-")?.strip_suffix(".cmd")?.to_owned()))
        .map(|n| format!("prec-{n}"))
        .collect();
    cases.sort();
    assert_eq!(cases.len(), 8);
    for case in cases {
        let s = sources_from_cmd(&golden(&format!("{case}.cmd")));
        let c = load(&s).unwrap_or_else(|e| panic!("{case}: {e}")).config;
        for line in golden(&format!("{case}.fields")).lines() {
            let (name, value) = line.split_once(" = ").unwrap();
            let want: Value = serde_json::from_str(value).unwrap();
            assert_eq!(field(&c, name), want, "{case}: {name}");
        }
    }
}

// req: AGT-001
#[test]
fn dir_sources_read_hcl_and_json_in_name_order_and_skip_others() {
    let dir = common::fixtures().join("cfg/dir");
    let mut s = Sources {
        sources: vec![Source::Dir(dir.clone())],
        ..Sources::default()
    };
    s.flags.data_dir = Some("/x".to_owned());
    let loaded = load(&s).unwrap();
    assert_eq!(loaded.config.datacenter, "hclfile");
    assert_eq!(loaded.config.retry_join, ["10.0.0.2", "10.0.0.3"]);
    let skipped = format!(
        "skipping file {}, extension must be .hcl or .json, or config format must be set",
        dir.join("d.txt").display()
    );
    assert!(loaded.warnings.contains(&skipped), "{:?}", loaded.warnings);
}

// req: AGT-001
#[test]
fn extensionless_file_needs_a_format() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("noext");
    std::fs::write(&path, "datacenter = \"x\"\ndata_dir = \"/x\"\n").unwrap();
    let mut s = Sources {
        sources: vec![Source::File(path.clone())],
        ..Sources::default()
    };
    assert_eq!(
        load(&s).unwrap_err().to_string(),
        format!(
            "file {} has unknown extension; must be .hcl or .json, or config format must be set",
            path.display()
        )
    );
    s.format = Some(Format::Hcl);
    assert_eq!(load(&s).unwrap().config.datacenter, "x");
}

// req: AGT-001, ARC-6
#[test]
fn unreadable_and_malformed_sources_fail() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.json");
    let s = Sources {
        sources: vec![Source::File(missing.clone())],
        ..Sources::default()
    };
    let e = load(&s).unwrap_err().to_string();
    assert!(
        e.starts_with(&format!("Error reading {}: ", missing.display())),
        "{e}"
    );

    let bad = dir.path().join("bad.json");
    std::fs::write(&bad, "{\"encrypt\": \"unsu-test-key-not-a-secret-00002\" ").unwrap();
    let s = Sources {
        sources: vec![Source::File(bad.clone())],
        ..Sources::default()
    };
    let e = load(&s).unwrap_err().to_string();
    assert!(
        e.starts_with(&format!("failed to parse {}: ", bad.display())),
        "{e}"
    );
    assert!(!e.contains("unsu-test-key"), "{e}");

    let e = common::err(&common::hcl("encrypt = \"unsu-test-key-not-a-secret-00002"));
    assert!(e.starts_with("failed to parse -hcl: "), "{e}");
    assert!(!e.contains("unsu-test-key"), "{e}");

    let s = Sources {
        sources: vec![Source::File(dir.path().join("x.json"))],
        format: Some(Format::Json),
        ..Sources::default()
    };
    std::fs::write(dir.path().join("x.json"), "[1]").unwrap();
    assert_eq!(
        load(&s).unwrap_err().to_string(),
        format!(
            "failed to parse {}: not an object",
            dir.path().join("x.json").display()
        )
    );
}

// req: AGT-001
#[test]
fn files_merge_maps_and_append_lists() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("a.hcl"),
        "data_dir = \"/x\"\nretry_join = [\"a\"]\nports {\n  grpc = 1\n}\nports {\n  http = 2\n}\nnode_meta {\n  k = \"1\"\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("b.json"),
        "{\"retry_join\":[\"b\"],\"ports\":{\"dns\":3},\"datacenter\":null}",
    )
    .unwrap();
    std::fs::create_dir(dir.path().join("sub.json")).unwrap();
    let s = Sources {
        sources: vec![Source::Dir(dir.path().to_owned())],
        ..Sources::default()
    };
    let loaded = load(&s).unwrap();
    let c = loaded.config;
    assert_eq!(c.retry_join, ["a", "b"]);
    assert_eq!((c.ports.grpc, c.ports.http, c.ports.dns), (1, 2, 3));
    assert_eq!(c.datacenter, "dc1");
    assert_eq!(c.node_meta.get("k").map(String::as_str), Some("1"));
}

// req: SEC-004
#[test]
fn source_debug_redacts_hcl() {
    let fragment = "encrypt = \"dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=\"";
    let s = Sources {
        sources: vec![Source::Hcl(fragment.to_owned())],
        ..Sources::default()
    };
    let text = format!("{s:?}");
    assert!(!text.contains("dW5zdS10"), "{text}");
    assert!(
        text.contains(&format!("Hcl(<{} bytes>)", fragment.len())),
        "{text}"
    );
}

// req: ARC-6
#[test]
fn deep_label_nesting_is_refused() {
    let labels = "\"a\" ".repeat(30_000);
    let e = common::err(&common::hcl(&format!("service {labels}{{\n}}\n")));
    assert_eq!(e, "failed to parse -hcl: nesting deeper than 64 levels");
    // Nested blocks count too.
    let e = common::err(&common::hcl(&format!(
        "service \"a\" \"b\" {}{}",
        "x \"l\" \"l\" {\n".repeat(30),
        "}\n".repeat(30)
    )));
    assert_eq!(e, "failed to parse -hcl: nesting deeper than 64 levels");
}

// req: AGT-001
#[test]
fn symlinked_file_in_dir_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    std::fs::write(target.path().join("real.hcl"), "datacenter = \"linked\"\n").unwrap();
    std::os::unix::fs::symlink(target.path().join("real.hcl"), dir.path().join("l.hcl")).unwrap();
    let mut s = common::hcl("");
    s.sources = vec![Source::Dir(dir.path().to_owned())];
    let loaded = load(&s).unwrap();
    assert_eq!(loaded.config.datacenter, "linked");
    assert!(loaded.warnings.is_empty(), "{:?}", loaded.warnings);
}

// req: ARC-6
#[test]
fn non_regular_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    for path in [std::path::PathBuf::from("/dev/null"), dir.path().to_owned()] {
        let s = Sources {
            sources: vec![Source::File(path.clone())],
            format: Some(Format::Json),
            ..Sources::default()
        };
        assert_eq!(
            load(&s).unwrap_err().to_string(),
            format!("Error reading {}: not a regular file", path.display())
        );
    }
}

// req: ARC-6
#[test]
fn oversized_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.json");
    let cap = 16 << 20;
    let mut text = " ".repeat(cap - 1);
    text.insert(0, '{');
    text.push('}');
    std::fs::write(&path, &text).unwrap();
    let s = Sources {
        sources: vec![Source::File(path.clone())],
        ..Sources::default()
    };
    assert_eq!(
        load(&s).unwrap_err().to_string(),
        format!(
            "Error reading {}: larger than 16777216 bytes",
            path.display()
        )
    );
    // A file of exactly the cap is read.
    text.pop();
    text.pop();
    text.push('}');
    assert_eq!(text.len(), cap);
    std::fs::write(&path, &text).unwrap();
    assert_eq!(
        load(&s).unwrap_err().to_string(),
        "data_dir cannot be empty"
    );
}

// req: ARC-6, AGT-001
#[test]
fn hcl_expressions_are_refused() {
    // ruling: M4c-Q52, HCL1 has no expressions; HCL2 evaluation was unbounded.
    let list = format!("[{}]", vec!["1"; 40].join(","));
    let nested_for = format!(
        "x = [for a in {list}: [for b in {list}: [for c in {list}: [for d in {list}: 1]]]]"
    );
    for (fragment, path) in [
        (nested_for.as_str(), "x"),
        ("x = [for a in [1]: a]", "x"),
        ("x = {for a in [1]: \"k\" => a}", "x"),
        ("x = true ? 1 : 2", "x"),
        ("ports {\n  dns = 1 + 2\n}", "ports.dns"),
        ("x = !true", "x"),
        ("x = upper(\"a\")", "x"),
        ("datacenter = \"dc${1}\"", "datacenter"),
        ("x = \"%{for a in [1]}a%{endfor}\"", "x"),
        ("x = <<EOT\n${1}\nEOT\n", "x"),
        ("datacenter = foo", "datacenter"),
        ("datacenter = foo.bar", "datacenter"),
        ("x = [1, (2)]", "x"),
        ("service \"a\" {\n  meta = { (k) = 1 }\n}", "service.a.meta"),
    ] {
        let start = std::time::Instant::now();
        let e = common::err(&common::hcl(fragment));
        assert_eq!(
            e,
            format!("failed to parse -hcl: {path}: expressions are not supported"),
            "{fragment}"
        );
        assert!(
            start.elapsed() < std::time::Duration::from_secs(1),
            "{fragment}"
        );
    }
    // Literals still load: a negative number, an escaped `$${`, a plain heredoc.
    let loaded = load(&common::hcl(
        "ports {\n  dns = -1\n}\nnode_name = \"n$${x}\"\nnode_meta = {\n  a = <<EOT\nb\nEOT\n}\n",
    ))
    .unwrap();
    assert_eq!(loaded.config.ports.dns, -1);
}
