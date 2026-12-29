//! CLI behaviour of the `unsu` binary.

#![allow(clippy::unwrap_used)] // test-only

use assert_cmd::Command;
use predicates::prelude::*;
use std::fs::File;
use std::process::Stdio;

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
        .code(127)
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

/// The exit code and standard error of `unsu` with this standard output.
fn with_stdout(stdout: impl Into<Stdio>, args: &[&str]) -> (Option<i32>, String) {
    let mut cmd = std::process::Command::new(assert_cmd::cargo::cargo_bin("unsu"));
    let out = cmd.args(args).stdout(stdout).output().unwrap();
    (out.status.code(), String::from_utf8(out.stderr).unwrap())
}

#[test]
// req: CLI-002 (ruling M7-Q15; `fixtures/cli/more/f10-output.txt`)
fn an_output_that_nobody_reads() {
    for args in [
        &["version"][..],
        &["-h"],
        &["version", "-h"],
        &["agent", "-h"],
    ] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        assert_eq!(with_stdout(writer, args), (Some(141), String::new()));
        let full = File::create("/dev/full").unwrap();
        // unsu text
        let want = "cannot write to standard output: no space left on device\n";
        assert_eq!(with_stdout(full, args), (Some(1), want.to_owned()));
    }
}

#[test]
// req: CLI-001 (cli.md §4)
fn no_command_shows_the_usage() {
    let mut cmd = Command::cargo_bin("unsu").unwrap();
    cmd.assert()
        .code(127)
        .stdout("")
        .stderr(predicate::str::starts_with("Usage: unsu"));
}
