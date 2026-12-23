//! Settings derived from the config for the Raft node: the timings of
//! ruling M4c-Q13, Q29 and Q34, and the restore limits of M4c-Q10.

use crate::config::Config;

/// The openraft timings and snapshot settings (RFT-006).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftTimings {
    /// `N × 100 ms` (rulings M4c-Q13, M4d-Q69): openraft's heartbeat, which is also the
    /// deadline of each `AppendEntries`, so a 4 MiB frame (M4c-Q29) has at least 100 ms.
    pub heartbeat_ms: u64,
    /// `min(N × 20 ms, 100 ms)` (ruling M4d-Q69): the leader's contact ticker, which keeps a
    /// quiet follower's last contact under the 200 ms autopilot threshold at every N.
    pub contact_tick_ms: u64,
    /// `N × 1000 ms`, the election timeout of config.md §9.7.
    pub election_min_ms: u64,
    /// `2 × election_min_ms` (ruling M4c-Q13).
    pub election_max_ms: u64,
    /// `max(N × 200 ms, 1 s)` (ruling M4c-Q29).
    pub install_snapshot_timeout_ms: u64,
    /// `raft_snapshot_threshold` (§9.2): the entries between snapshot builds (ruling M4d-Q77).
    pub snapshot_threshold: u64,
    /// `raft_trailing_logs` (§9.2), for `max_in_snapshot_log_to_keep`.
    pub trailing_logs: u64,
    /// `snapshot_max_chunk_size`, 1 MiB (ruling M4c-Q13).
    pub chunk_bytes: u64,
}

/// The Raft timings of `c`, with `N = performance.raft_multiplier` (1 with
/// `-dev`, ruling M4c-Q34), and one info line per key that has no openraft
/// counterpart. The `raft_logstore.*` keys are already in `Loaded::ignored`.
#[must_use]
pub fn raft_timings(c: &Config) -> (RaftTimings, Vec<String>) {
    let n = if c.dev {
        1
    } else {
        u64::from(c.performance.raft_multiplier)
    };
    let timings = RaftTimings {
        // ruling: M4d-Q69 (M4c-Q13)
        heartbeat_ms: n * 100,
        // ruling: M4d-Q69
        contact_tick_ms: (n * 20).min(100),
        election_min_ms: n * 1000,
        election_max_ms: n * 2000,
        install_snapshot_timeout_ms: (n * 200).max(1000),
        snapshot_threshold: c.raft_snapshot_threshold,
        trailing_logs: c.raft_trailing_logs,
        chunk_bytes: 1 << 20,
    };
    let mut info = Vec::new();
    if c.raft_snapshot_interval.is_some() {
        // unsu text
        info.push("raft_snapshot_interval: no openraft counterpart, ignored (RFT-006)".to_owned());
    }
    (timings, info)
}

/// The snapshot restore limits (ruling M4c-Q10); the server builds the
/// FSM's `RestoreLimits` from them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoreSettings {
    /// `limits.restore_max_bytes`, the `state.bin` limit.
    pub max_bytes: u64,
    /// `limits.restore_max_elements`.
    pub max_elements: u64,
}

impl Config {
    /// The restore limits of `limits` (ruling M4c-Q10).
    #[must_use]
    pub fn restore(&self) -> RestoreSettings {
        RestoreSettings {
            max_bytes: self.limits.restore_max_bytes,
            max_elements: self.limits.restore_max_elements,
        }
    }
}
