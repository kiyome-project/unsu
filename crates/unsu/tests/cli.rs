//! CLI behaviour of the `unsu` binary.

#![allow(clippy::unwrap_used)] // test-only

use assert_cmd::Command;
use predicates::prelude::*;

#[test]
// req: CLI-001
fn version_prints_unsu_and_consul_versions() {
    Command::cargo_bin("unsu")
        .unwrap()
        .arg("version")
        .assert()
        .success()
        .stdout("unsu v0.1.0\nCompatible with Consul 2.1.1\n");
}

#[test]
// req: CLI-001
fn unknown_commands_fail() {
    Command::cargo_bin("unsu")
        .unwrap()
        .arg("no-such-command")
        .assert()
        .code(1)
        .stderr(predicate::str::is_empty().not());
}

#[test]
// req: CLI-001
fn help_exits_zero() {
    Command::cargo_bin("unsu")
        .unwrap()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("version"));
}

#[test]
// req: CLI-001
fn help_of_a_command_works_both_ways() {
    for args in [["help", "agent"], ["agent", "-help"]] {
        Command::cargo_bin("unsu")
            .unwrap()
            .args(args)
            .assert()
            .success()
            .stdout(predicate::str::contains("-serf-lan-port"));
    }
}
