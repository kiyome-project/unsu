//! Raft timings (ruling M4c-Q13, Q29, Q34) and restore settings (M4c-Q10).
#![allow(clippy::unwrap_used)] // test-only helper

mod common;

use common::server_hcl;
use unsu_config::{Config, RaftTimings, RestoreSettings, Sources, load, raft_timings};

fn config(s: &Sources) -> Config {
    load(s).unwrap().config
}

fn multiplier(n: u8) -> Config {
    config(&server_hcl(&format!(
        "performance {{\n  raft_multiplier = {n}\n}}"
    )))
}

// req: RFT-006
#[test]
fn raft_timings_follow_the_multiplier() {
    // config.md §9.7: the election timeout is N seconds; heartbeat N x 100 ms,
    // max 2 x min and the 1 MiB chunk are M4c-Q13 (kept by M4d-Q69); the contact
    // tick min(N x 20 ms, 100 ms) is M4d-Q69; the snapshot timeout
    // max(N x 200 ms, 1 s) is M4c-Q29. Threshold and trailing logs are the
    // §9.2 defaults.
    let at = |heartbeat_ms, election_min_ms, install_snapshot_timeout_ms| RaftTimings {
        heartbeat_ms,
        contact_tick_ms: (heartbeat_ms / 5).min(100),
        election_min_ms,
        election_max_ms: 2 * election_min_ms,
        install_snapshot_timeout_ms,
        snapshot_threshold: 16384,
        trailing_logs: 10240,
        chunk_bytes: 1 << 20,
    };
    let unset = config(&server_hcl(""));
    assert_eq!(raft_timings(&unset), (at(500, 5000, 1000), vec![]));
    assert_eq!(raft_timings(&multiplier(1)).0, at(100, 1000, 1000));
    assert_eq!(raft_timings(&multiplier(5)).0, at(500, 5000, 1000));
    assert_eq!(raft_timings(&multiplier(10)).0, at(1000, 10000, 2000));
    let tick = |n| raft_timings(&multiplier(n)).0.contact_tick_ms;
    assert_eq!([1, 4, 5, 10].map(tick), [20, 80, 100, 100]);

    // M4c-Q34: `-dev` uses multiplier 1, whatever the config says.
    let mut dev = Sources::default();
    dev.flags.dev = true;
    assert_eq!(raft_timings(&config(&dev)).0, at(100, 1000, 1000));
    let mut dev10 = server_hcl("performance {\n  raft_multiplier = 10\n}");
    dev10.flags.dev = true;
    assert_eq!(raft_timings(&config(&dev10)).0, at(100, 1000, 1000));

    let tuned = config(&server_hcl(
        "raft_snapshot_threshold = 100\nraft_trailing_logs = 50\nraft_snapshot_interval = \"30s\"",
    ));
    let (t, info) = raft_timings(&tuned);
    assert_eq!((t.snapshot_threshold, t.trailing_logs), (100, 50));
    assert_eq!(
        info,
        ["raft_snapshot_interval: no openraft counterpart, ignored (RFT-006)"]
    );
}

// req: ARC-6
#[test]
fn restore_settings_come_from_limits() {
    // rulings: M4c-Q10, M5-Q91: defaults 1 << 30 and 1 << 26.
    assert_eq!(
        config(&server_hcl("")).restore(),
        RestoreSettings {
            max_bytes: 1 << 30,
            max_elements: 1 << 26,
        }
    );
    assert_eq!(
        config(&server_hcl(
            "limits {\n  restore_max_bytes = 4096\n  restore_max_elements = 7\n}"
        ))
        .restore(),
        RestoreSettings {
            max_bytes: 4096,
            max_elements: 7,
        }
    );
}
