//! Smoke test for the skeleton binary; replaced when argument dispatch lands.

#![allow(clippy::unwrap_used)] // test-only

use assert_cmd::Command;

#[test]
fn skeleton_binary_exits_cleanly() {
    Command::cargo_bin("unsu").unwrap().assert().success();
}
