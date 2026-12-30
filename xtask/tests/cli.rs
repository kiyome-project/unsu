//! Runs the xtask binary end to end against this workspace.

#![allow(clippy::unwrap_used)] // test-only crate

use assert_cmd::Command;
use predicates::prelude::*;

fn xtask() -> Command {
    Command::cargo_bin("xtask").unwrap()
}

#[test]
fn layers_pass_on_workspace() {
    xtask()
        .arg("layers")
        .assert()
        .success()
        .stdout(predicate::str::contains("layers: ok"));
}

#[test]
fn exemptions_register_is_current() {
    xtask().args(["exemptions", "--check"]).assert().success();
}

#[test]
fn trace_titles_the_report_with_the_product() {
    let out = tempfile::tempdir().unwrap();
    xtask()
        .args(["trace", "--out"])
        .arg(out.path())
        .assert()
        .success();
    let html = std::fs::read_to_string(out.path().join("trace.html")).unwrap();
    assert!(html.contains("unsu traceability"));
}

#[test]
fn unknown_command_is_usage_error() {
    xtask().arg("nope").assert().code(2);
}

// req: API-001
#[test]
fn fixtures_compat_is_a_command_of_unsu() {
    let compat = || {
        let mut cmd = xtask();
        cmd.args(["fixtures", "compat"]);
        cmd
    };
    compat().arg("--help").assert().success();
    compat()
        .args(["--recorded=r", "--actual=a", "--known=/nope", "kv"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("reading /nope"));
}

// req: DNS-001
#[test]
fn fixtures_compat_dns_is_a_command_of_unsu() {
    for (known, missing) in [("/nope", "reading /nope"), ("/dev/null", "reading /nodir")] {
        xtask()
            .args(["fixtures", "compat-dns", "--recorded=/nodir", "--actual=a"])
            .args(["--known", known])
            .assert()
            .code(1)
            .stderr(predicate::str::contains(missing));
    }
}

// req: CLI-003
#[test]
fn fixtures_compat_cli_is_a_command_of_unsu() {
    for (known, missing) in [("/nope", "reading /nope"), ("/dev/null", "reading /nodir")] {
        xtask()
            .args(["fixtures", "compat-cli", "--recorded=/nodir", "--actual=a"])
            .args(["--least=85", "--known", known])
            .assert()
            .code(1)
            .stderr(predicate::str::contains(missing));
    }
}

// req: SNAP-004
#[test]
fn fixtures_compat_snapshot_and_snapshot_records_are_commands_of_unsu() {
    for (known, missing) in [("/nope", "reading /nope"), ("/dev/null", "reading /nofile")] {
        xtask()
            .args(["fixtures", "compat-snapshot", "--recorded=/nofile"])
            .args(["--actual=a", "--known", known])
            .assert()
            .code(1)
            .stderr(predicate::str::contains(missing));
    }
    xtask()
        .args(["fixtures", "snapshot-records", "/nofile"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("reading /nofile"));
}

// req: DNS-001
#[test]
fn other_fixtures_commands_go_to_kiyome_xtask() {
    let mut cmd = xtask();
    cmd.args(["fixtures", "record", "--help"]);
    cmd.assert()
        .success()
        .stdout(predicate::str::contains("--target"));
}
