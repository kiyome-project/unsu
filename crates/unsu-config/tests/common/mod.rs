//! Shared helpers: a recorded `consul agent` command line (`fixtures/config/golden/*.cmd`)
//! as `Sources`, and the golden files.
#![allow(dead_code, clippy::unwrap_used, clippy::panic)] // test-only helpers

use std::path::{Path, PathBuf};
use std::time::Duration;

use kiyome_gotypes::duration::format_go;
use serde_json::{Value, json};
use unsu_config::{Config, Secret, Source, Sources, raft_timings};

/// `fixtures/config`.
pub fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/config")
}

/// `golden/NAME`, as text.
pub fn golden(name: &str) -> String {
    std::fs::read_to_string(fixtures().join("golden").join(name)).unwrap()
}

/// `line` split into words by the shell's quoting rules that the `.cmd`
/// files use: backslash escapes, single and double quotes.
pub fn shell_split(line: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut in_word = false;
    let mut chars = line.trim_end().chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                word.extend(chars.next());
                in_word = true;
            }
            '\'' => {
                word.extend(chars.by_ref().take_while(|&n| n != '\''));
                in_word = true;
            }
            '"' => {
                while let Some(n) = chars.next() {
                    match n {
                        '"' => break,
                        '\\' => match chars.next() {
                            Some(m @ ('"' | '\\' | '$' | '`')) => word.push(m),
                            Some(m) => {
                                word.push('\\');
                                word.push(m);
                            }
                            None => word.push('\\'),
                        },
                        _ => word.push(n),
                    }
                }
                in_word = true;
            }
            c if c.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut word));
                    in_word = false;
                }
            }
            c => {
                word.push(c);
                in_word = true;
            }
        }
    }
    if in_word {
        words.push(word);
    }
    words
}

/// A path of the recording containers in this checkout: `/cfg/` is
/// `fixtures/config/cfg/`, `/c/` is `fixtures/config/cfg/validate/`.
pub fn map_path(p: &str) -> PathBuf {
    if let Some(rest) = p.strip_prefix("/cfg/") {
        fixtures().join("cfg").join(rest)
    } else if let Some(rest) = p.strip_prefix("/c/") {
        fixtures().join("cfg/validate").join(rest)
    } else {
        PathBuf::from(p)
    }
}

/// The arguments after `consul agent` of a `.cmd` file as `Sources`.
pub fn sources_from_cmd(cmd: &str) -> Sources {
    let mut s = Sources::default();
    let words = shell_split(cmd);
    let args = words.iter().skip_while(|w| *w != "agent").skip(1);
    for arg in args {
        let arg = arg.strip_prefix('-').unwrap();
        let (name, value) = match arg.split_once('=') {
            Some((n, v)) => (n, Some(v.to_owned())),
            None => (arg, None),
        };
        let text = || value.clone().unwrap();
        let int = || text().parse::<i64>().unwrap();
        let flag = || value.as_deref().is_none_or(|v| v.parse::<bool>().unwrap());
        let f = &mut s.flags;
        match name {
            "dev" => f.dev = flag(),
            "server" => f.server = Some(flag()),
            "bootstrap" => f.bootstrap = Some(flag()),
            "bootstrap-expect" => f.bootstrap_expect = Some(int()),
            "retry-join" => f.retry_join.push(text()),
            "retry-interval" => f.retry_interval = Some(text()),
            "retry-max" => f.retry_max = Some(int()),
            "data-dir" => f.data_dir = Some(text()),
            "node" => f.node = Some(text()),
            "node-id" => f.node_id = Some(text()),
            "node-meta" => f.node_meta.push(text()),
            "bind" => f.bind = Some(text()),
            "advertise" => f.advertise = Some(text()),
            "advertise-wan" => f.advertise_wan = Some(text()),
            "serf-lan-bind" => f.serf_lan_bind = Some(text()),
            "serf-wan-bind" => f.serf_wan_bind = Some(text()),
            "serf-lan-port" => f.serf_lan_port = Some(int()),
            "serf-wan-port" => f.serf_wan_port = Some(int()),
            "server-port" => f.server_port = Some(int()),
            "client" => f.client = Some(text()),
            "datacenter" => f.datacenter = Some(text()),
            "encrypt" => f.encrypt = Some(Secret::new(text())),
            "raft-protocol" => f.raft_protocol = Some(int()),
            "ui" => f.ui = Some(flag()),
            "config-file" => s.sources.push(Source::File(map_path(&text()))),
            "config-dir" => s.sources.push(Source::Dir(map_path(&text()))),
            "hcl" => s.sources.push(Source::Hcl(text())),
            other => panic!("flag -{other} is not mapped"),
        }
    }
    s
}

/// Sources with one `-hcl` fragment and `-data-dir=/x`.
pub fn hcl(fragment: &str) -> Sources {
    let mut s = Sources::default();
    s.flags.data_dir = Some("/x".to_owned());
    s.sources.push(Source::Hcl(fragment.to_owned()));
    s
}

/// A server with `-data-dir=/x` and one `-hcl` fragment.
pub fn server_hcl(fragment: &str) -> Sources {
    let mut s = hcl(fragment);
    s.flags.server = Some(true);
    s
}

/// The error text of loading `s`.
pub fn err(s: &Sources) -> String {
    match unsu_config::load(s) {
        Ok(l) => panic!("expected an error, loaded {:?}", l.config),
        Err(e) => e.to_string(),
    }
}

/// The `DebugConfig` field `name` of `c`, as in a `.fields` file.
pub fn field(c: &Config, name: &str) -> Value {
    let dur = |d: Option<Duration>| json!(format_go(d.unwrap_or(Duration::ZERO)));
    match name {
        "Datacenter" => json!(c.datacenter),
        "NodeName" => json!(c.node_name),
        "RetryJoinLAN" => json!(c.retry_join),
        "ServerPort" => json!(c.ports.server),
        "DNSPort" => json!(c.ports.dns),
        "SerfPortLAN" => json!(c.ports.serf_lan),
        "NodeMeta" => json!(c.node_meta),
        "LeaveOnTerm" => json!(c.leave_on_terminate),
        "SkipLeaveOnInt" => json!(c.skip_leave_on_interrupt),
        "SessionTTLMin" => dur(c.session_ttl_min),
        "RetryJoinIntervalLAN" => dur(Some(c.retry_interval)),
        "RetryJoinMaxAttemptsLAN" => json!(c.retry_max),
        "ReconnectTimeoutLAN" => dur(c.reconnect_timeout),
        "ReconnectTimeoutWAN" => dur(c.reconnect_timeout_wan),
        "RaftProtocol" => json!(c.raft_protocol),
        "RaftSnapshotThreshold" => json!(c.raft_snapshot_threshold),
        "RaftSnapshotInterval" => dur(c.raft_snapshot_interval),
        "RaftTrailingLogs" => json!(c.raft_trailing_logs),
        "ConsulRaftElectionTimeout" => dur(Some(Duration::from_millis(
            raft_timings(c).0.election_min_ms,
        ))),
        other => panic!("field {other} is not mapped"),
    }
}
