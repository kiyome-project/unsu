//! The `consul agent` flags of the server subset (cli.md §5.1).

use crate::secret::Secret;
use crate::tree::{Map, Node};

/// Agent flags. `None` means the flag was not given. Values stay as typed
/// on the command line so that `load` gives the same errors as for files.
#[derive(Debug, Clone, Default)]
#[allow(clippy::struct_excessive_bools)]
pub struct Flags {
    /// `-dev`.
    pub dev: bool,
    /// `-server`.
    pub server: Option<bool>,
    /// `-bootstrap`.
    pub bootstrap: Option<bool>,
    /// `-bootstrap-expect`.
    pub bootstrap_expect: Option<i64>,
    /// `-allow-write-http-from`, repeatable.
    pub allow_write_http_from: Vec<String>,
    /// `-enable-script-checks`.
    pub enable_script_checks: Option<bool>,
    /// `-enable-local-script-checks`.
    pub enable_local_script_checks: Option<bool>,
    /// `-retry-join`, repeatable.
    pub retry_join: Vec<String>,
    /// `-retry-interval`, a Go duration.
    pub retry_interval: Option<String>,
    /// `-retry-max`.
    pub retry_max: Option<i64>,
    /// `-data-dir`.
    pub data_dir: Option<String>,
    /// `-node`.
    pub node: Option<String>,
    /// `-node-id`.
    pub node_id: Option<String>,
    /// `-bind`.
    pub bind: Option<String>,
    /// `-advertise`.
    pub advertise: Option<String>,
    /// `-advertise-wan`.
    pub advertise_wan: Option<String>,
    /// `-serf-lan-bind`.
    pub serf_lan_bind: Option<String>,
    /// `-serf-wan-bind`.
    pub serf_wan_bind: Option<String>,
    /// `-serf-lan-port`.
    pub serf_lan_port: Option<i64>,
    /// `-serf-wan-port`.
    pub serf_wan_port: Option<i64>,
    /// `-server-port`.
    pub server_port: Option<i64>,
    /// `-http-port`.
    pub http_port: Option<i64>,
    /// `-https-port`.
    pub https_port: Option<i64>,
    /// `-dns-port`.
    pub dns_port: Option<i64>,
    /// `-domain`.
    pub domain: Option<String>,
    /// `-alt-domain`.
    pub alt_domain: Option<String>,
    /// `-recursor`, repeatable.
    pub recursors: Vec<String>,
    /// `-client`.
    pub client: Option<String>,
    /// `-datacenter`.
    pub datacenter: Option<String>,
    /// `-encrypt`.
    pub encrypt: Option<Secret>,
    /// `-disable-keyring-file`.
    pub disable_keyring_file: Option<bool>,
    /// `-raft-protocol`.
    pub raft_protocol: Option<i64>,
    /// `-ui`.
    pub ui: Option<bool>,
    /// `-rejoin`.
    pub rejoin: Option<bool>,
    /// `-node-meta=<key>:<value>`, repeatable.
    pub node_meta: Vec<String>,
    /// `-log-level`.
    pub log_level: Option<String>,
    /// `-log-json`.
    pub log_json: Option<bool>,
    /// `-log-file`.
    pub log_file: Option<String>,
    /// `-log-rotate-bytes`.
    pub log_rotate_bytes: Option<i64>,
    /// `-log-rotate-duration`, a Go duration.
    pub log_rotate_duration: Option<String>,
    /// `-log-rotate-max-files`.
    pub log_rotate_max_files: Option<i64>,
    /// `-check_output_max_size`.
    pub check_output_max_size: Option<i64>,
}

impl Flags {
    /// The flags as a config tree, under the keys they set (cli.md §5.1).
    pub(crate) fn tree(&self) -> Map {
        let mut t = Map::new();
        let mut put = |path: &str, node: Option<Node>| {
            if let Some(node) = node {
                insert(&mut t, path, node);
            }
        };
        let text = |v: &Option<String>| v.as_ref().map(|s| Node::str(s.as_str()));
        put("server", self.server.map(Node::Bool));
        put("bootstrap", self.bootstrap.map(Node::Bool));
        put(
            "enable_script_checks",
            self.enable_script_checks.map(Node::Bool),
        );
        put(
            "enable_local_script_checks",
            self.enable_local_script_checks.map(Node::Bool),
        );
        put("bootstrap_expect", self.bootstrap_expect.map(Node::Int));
        put("retry_interval", text(&self.retry_interval));
        put("retry_max", self.retry_max.map(Node::Int));
        put("data_dir", text(&self.data_dir));
        put("node_name", text(&self.node));
        put("node_id", text(&self.node_id));
        put("bind_addr", text(&self.bind));
        put("advertise_addr", text(&self.advertise));
        put("advertise_addr_wan", text(&self.advertise_wan));
        put("serf_lan", text(&self.serf_lan_bind));
        put("serf_wan", text(&self.serf_wan_bind));
        put("ports.serf_lan", self.serf_lan_port.map(Node::Int));
        put("ports.serf_wan", self.serf_wan_port.map(Node::Int));
        put("ports.server", self.server_port.map(Node::Int));
        put("ports.http", self.http_port.map(Node::Int));
        put("ports.https", self.https_port.map(Node::Int));
        put("ports.dns", self.dns_port.map(Node::Int));
        put("domain", text(&self.domain));
        put("alt_domain", text(&self.alt_domain));
        put("client_addr", text(&self.client));
        put("datacenter", text(&self.datacenter));
        put(
            "encrypt",
            self.encrypt.as_ref().map(|k| Node::str(k.expose())),
        );
        put(
            "disable_keyring_file",
            self.disable_keyring_file.map(Node::Bool),
        );
        put("raft_protocol", self.raft_protocol.map(Node::Int));
        put("ui_config.enabled", self.ui.map(Node::Bool));
        put("rejoin_after_leave", self.rejoin.map(Node::Bool));
        put("log_level", text(&self.log_level));
        put("log_json", self.log_json.map(Node::Bool));
        put("log_file", text(&self.log_file));
        put("log_rotate_bytes", self.log_rotate_bytes.map(Node::Int));
        put("log_rotate_duration", text(&self.log_rotate_duration));
        put(
            "log_rotate_max_files",
            self.log_rotate_max_files.map(Node::Int),
        );
        put(
            "check_output_max_size",
            self.check_output_max_size.map(Node::Int),
        );
        for (path, all) in [
            ("retry_join", &self.retry_join),
            ("recursors", &self.recursors),
            (
                "http_config.allow_write_http_from",
                &self.allow_write_http_from,
            ),
        ] {
            if !all.is_empty() {
                let all = all.iter().map(|s| Node::str(s.as_str()));
                put(path, Some(Node::List(all.collect())));
            }
        }
        if !self.node_meta.is_empty() {
            // shortcut: a pair without `:` is a key with an empty value; the
            // flag's own error for it is not recorded (cli.md §5.1).
            let meta = self
                .node_meta
                .iter()
                .map(|kv| {
                    let (k, v) = kv.split_once(':').unwrap_or((kv, ""));
                    (k.to_owned(), Node::str(v))
                })
                .collect();
            put("node_meta", Some(Node::Map(meta)));
        }
        t
    }
}

/// What `-dev` sets, below every file and flag (config.md §9.5).
pub(crate) fn dev_defaults() -> Map {
    let mut t = Map::new();
    insert(&mut t, "server", Node::Bool(true));
    for key in [
        "bind_addr",
        "advertise_addr",
        "advertise_addr_wan",
        "client_addr",
    ] {
        insert(&mut t, key, Node::str("127.0.0.1"));
    }
    insert(&mut t, "ports.grpc", Node::Int(8502));
    insert(&mut t, "ui_config.enabled", Node::Bool(true));
    insert(&mut t, "disable_keyring_file", Node::Bool(true));
    insert(&mut t, "log_level", Node::str("DEBUG"));
    t
}

/// Sets the dotted `path` of `t` to `node`.
fn insert(t: &mut Map, path: &str, node: Node) {
    match path.split_once('.') {
        None => {
            t.insert(path.to_owned(), node);
        }
        Some((head, rest)) => {
            let entry = t
                .entry(head.to_owned())
                .or_insert_with(|| Node::Map(Map::new()));
            if let Node::Map(inner) = entry {
                insert(inner, rest, node);
            }
        }
    }
}
