//! The known-key table (ruling M4c-Q23): the keys of config.md §4, §5.1 to
//! §5.7 and §9.2, and the block names of §6. A key in `used` is read into
//! [`crate::Config`]; the others are accepted and listed as ignored.

use std::collections::BTreeSet;

use crate::config::parse_duration;
use crate::error::ConfigError;
use crate::tree::{Map, Node};

/// The value a key takes. `Any` is a key with no stated type. The type names
/// in errors beyond `string`, `int` and `bool` (config.md §2) are unsu text.
#[derive(Clone, Copy)]
enum Ty {
    Any,
    Bool,
    Int,
    Str,
    /// A Go duration string.
    Dur,
    /// A list of strings.
    List,
    /// A map of strings.
    StrMap,
}

/// A known key: its dotted path, its type and whether unsu reads it.
struct Key(&'static str, Ty, bool);

const U: bool = true;
const I: bool = false;

#[rustfmt::skip]
const KEYS: &[Key] = &[
    // §4: keys of the reference and capture configs
    Key("datacenter", Ty::Str, U),
    Key("data_dir", Ty::Str, U),
    Key("server", Ty::Bool, U),
    Key("bootstrap_expect", Ty::Int, U),
    Key("bind_addr", Ty::Str, U),
    Key("client_addr", Ty::Str, U),
    Key("retry_join", Ty::List, U),
    Key("log_level", Ty::Str, U),
    Key("enable_script_checks", Ty::Bool, I),
    Key("enable_local_script_checks", Ty::Bool, I),
    // §5.1: general, node, join, bootstrap, log
    Key("node_name", Ty::Str, U),
    Key("node_id", Ty::Str, U),
    Key("node_meta", Ty::StrMap, U),
    Key("disable_host_node_id", Ty::Bool, I),
    Key("primary_datacenter", Ty::Str, I),
    Key("domain", Ty::Str, U),
    Key("alt_domain", Ty::Str, I),
    Key("advertise_addr", Ty::Str, U),
    Key("advertise_addr_ipv4", Ty::Str, I),
    Key("advertise_addr_ipv6", Ty::Str, I),
    Key("advertise_addr_wan", Ty::Str, U),
    Key("advertise_addr_wan_ipv4", Ty::Str, I),
    Key("advertise_addr_wan_ipv6", Ty::Str, I),
    Key("advertise_reconnect_timeout", Ty::Dur, I),
    Key("retry_interval", Ty::Dur, U),
    Key("retry_max", Ty::Int, U),
    Key("retry_join_wan", Ty::List, I),
    Key("retry_interval_wan", Ty::Dur, I),
    Key("rejoin_after_leave", Ty::Bool, U),
    Key("bootstrap", Ty::Bool, U),
    Key("autopilot.cleanup_dead_servers", Ty::Bool, U),
    Key("autopilot.last_contact_threshold", Ty::Dur, U),
    Key("autopilot.max_trailing_logs", Ty::Int, U),
    Key("autopilot.min_quorum", Ty::Int, U),
    Key("autopilot.server_stabilization_time", Ty::Dur, U),
    Key("encrypt", Ty::Str, U),
    Key("encrypt_verify_incoming", Ty::Bool, U),
    Key("encrypt_verify_outgoing", Ty::Bool, U),
    Key("log_file", Ty::Any, I),
    Key("log_rotate_duration", Ty::Any, I),
    Key("log_rotate_bytes", Ty::Any, I),
    Key("log_rotate_max_files", Ty::Any, I),
    Key("log_json", Ty::Any, I),
    Key("enable_syslog", Ty::Any, I),
    Key("syslog_facility", Ty::Any, I),
    Key("disable_update_check", Ty::Bool, I),
    Key("enable_debug", Ty::Bool, I),
    // §5.2: ports and addresses
    Key("ports.dns", Ty::Int, U),
    Key("ports.http", Ty::Int, U),
    Key("ports.https", Ty::Int, U),
    Key("ports.grpc", Ty::Int, U),
    Key("ports.grpc_tls", Ty::Int, U),
    Key("ports.serf_lan", Ty::Int, U),
    Key("ports.serf_wan", Ty::Int, U),
    Key("ports.server", Ty::Int, U),
    Key("ports.sidecar_min_port", Ty::Int, I),
    Key("ports.sidecar_max_port", Ty::Int, I),
    Key("ports.expose_min_port", Ty::Int, I),
    Key("ports.expose_max_port", Ty::Int, I),
    Key("addresses.dns", Ty::Any, I),
    Key("addresses.http", Ty::Any, I),
    Key("addresses.https", Ty::Any, I),
    Key("addresses.grpc", Ty::Any, I),
    Key("addresses.grpc_tls", Ty::Any, I),
    // §5.3: acl
    Key("acl.enabled", Ty::Bool, U),
    Key("acl.default_policy", Ty::Str, U),
    Key("acl.down_policy", Ty::Str, I),
    Key("acl.policy_ttl", Ty::Dur, I),
    Key("acl.role_ttl", Ty::Dur, I),
    Key("acl.token_ttl", Ty::Dur, I),
    Key("acl.enable_key_list_policy", Ty::Bool, I),
    Key("acl.enable_token_replication", Ty::Bool, I),
    Key("acl.enable_token_persistence", Ty::Bool, I),
    Key("acl.tokens.initial_management", Ty::Str, I),
    Key("acl.tokens.default", Ty::Str, I),
    Key("acl.tokens.agent", Ty::Str, I),
    Key("acl.tokens.agent_recovery", Ty::Str, I),
    Key("acl.tokens.config_file_service_registration", Ty::Str, I),
    Key("acl.tokens.dns", Ty::Str, I),
    Key("acl.tokens.replication", Ty::Str, I),
    Key("acl.tokens.master", Ty::Str, I),
    Key("acl.tokens.agent_master", Ty::Str, I),
    // §5.4: tls; `defaults` and `internal_rpc` are read, `https` and `grpc` not
    Key("tls.defaults.ca_file", Ty::Str, U),
    Key("tls.defaults.ca_path", Ty::Str, U),
    Key("tls.defaults.cert_file", Ty::Str, U),
    Key("tls.defaults.key_file", Ty::Str, U),
    Key("tls.defaults.tls_min_version", Ty::Str, U),
    Key("tls.defaults.tls_cipher_suites", Ty::Any, I),
    Key("tls.defaults.tls_ecdh_curves", Ty::Any, I),
    Key("tls.defaults.verify_incoming", Ty::Bool, U),
    Key("tls.defaults.verify_outgoing", Ty::Bool, U),
    Key("tls.defaults.verify_server_hostname", Ty::Bool, U),
    Key("tls.internal_rpc.ca_file", Ty::Str, U),
    Key("tls.internal_rpc.ca_path", Ty::Str, U),
    Key("tls.internal_rpc.cert_file", Ty::Str, U),
    Key("tls.internal_rpc.key_file", Ty::Str, U),
    Key("tls.internal_rpc.tls_min_version", Ty::Str, U),
    Key("tls.internal_rpc.tls_cipher_suites", Ty::Any, I),
    Key("tls.internal_rpc.tls_ecdh_curves", Ty::Any, I),
    Key("tls.internal_rpc.verify_incoming", Ty::Bool, U),
    Key("tls.internal_rpc.verify_outgoing", Ty::Bool, U),
    Key("tls.internal_rpc.verify_server_hostname", Ty::Bool, U),
    Key("tls.https.ca_file", Ty::Any, I),
    Key("tls.https.ca_path", Ty::Any, I),
    Key("tls.https.cert_file", Ty::Any, I),
    Key("tls.https.key_file", Ty::Any, I),
    Key("tls.https.tls_min_version", Ty::Any, I),
    Key("tls.https.tls_cipher_suites", Ty::Any, I),
    Key("tls.https.tls_ecdh_curves", Ty::Any, I),
    Key("tls.https.verify_incoming", Ty::Any, I),
    Key("tls.https.verify_outgoing", Ty::Any, I),
    Key("tls.grpc.ca_file", Ty::Any, I),
    Key("tls.grpc.ca_path", Ty::Any, I),
    Key("tls.grpc.cert_file", Ty::Any, I),
    Key("tls.grpc.key_file", Ty::Any, I),
    Key("tls.grpc.tls_min_version", Ty::Any, I),
    Key("tls.grpc.tls_cipher_suites", Ty::Any, I),
    Key("tls.grpc.tls_ecdh_curves", Ty::Any, I),
    Key("tls.grpc.verify_incoming", Ty::Any, I),
    Key("tls.grpc.use_auto_cert", Ty::Any, I),
    Key("server_name", Ty::Any, I),
    Key("ca_file", Ty::Str, U),
    Key("cert_file", Ty::Str, U),
    Key("key_file", Ty::Str, U),
    Key("verify_incoming", Ty::Bool, U),
    Key("verify_outgoing", Ty::Bool, U),
    Key("verify_server_hostname", Ty::Bool, U),
    Key("verify_incoming_rpc", Ty::Bool, U),
    Key("verify_incoming_https", Ty::Any, I),
    Key("tls_min_version", Ty::Str, U),
    Key("tls_cipher_suites", Ty::Any, I),
    Key("tls_prefer_server_cipher_suites", Ty::Any, I),
    // §5.5: dns_config
    Key("dns_config.allow_stale", Ty::Bool, I),
    Key("dns_config.max_stale", Ty::Dur, I),
    Key("dns_config.node_ttl", Ty::Dur, I),
    Key("dns_config.service_ttl", Ty::Any, I),
    Key("dns_config.enable_truncate", Ty::Bool, I),
    Key("dns_config.only_passing", Ty::Bool, I),
    Key("dns_config.recursor_strategy", Ty::Str, I),
    Key("dns_config.recursor_timeout", Ty::Dur, I),
    Key("dns_config.disable_compression", Ty::Bool, I),
    Key("dns_config.udp_answer_limit", Ty::Int, I),
    Key("dns_config.a_record_limit", Ty::Int, I),
    Key("dns_config.enable_additional_node_meta_txt", Ty::Bool, I),
    Key("dns_config.soa.expire", Ty::Int, I),
    Key("dns_config.soa.refresh", Ty::Int, I),
    Key("dns_config.soa.retry", Ty::Int, I),
    Key("dns_config.soa.min_ttl", Ty::Int, I),
    Key("dns_config.use_cache", Ty::Bool, I),
    Key("dns_config.cache_max_age", Ty::Dur, I),
    Key("dns_config.prefer_namespace", Ty::Bool, I),
    Key("recursors", Ty::Any, I),
    // §5.6: connect, ui_config, auto_encrypt, auto_config, telemetry
    Key("connect.enabled", Ty::Bool, I),
    Key("connect.enable_mesh_gateway_wan_federation", Ty::Bool, I),
    Key("connect.ca_provider", Ty::Str, I),
    Key("connect.ca_config", Ty::Any, I),
    Key("ui_config.enabled", Ty::Bool, U),
    Key("ui_config.dir", Ty::Str, I),
    Key("ui_config.content_path", Ty::Str, I),
    Key("ui_config.metrics_provider", Ty::Any, I),
    Key("ui_config.metrics_provider_files", Ty::Any, I),
    Key("ui_config.metrics_provider_options_json", Ty::Any, I),
    Key("ui_config.metrics_proxy.base_url", Ty::Any, I),
    Key("ui_config.metrics_proxy.path_allowlist", Ty::Any, I),
    Key("ui_config.metrics_proxy.add_headers", Ty::Any, I),
    Key("ui_config.dashboard_url_templates.service", Ty::Any, I),
    Key("auto_encrypt.allow_tls", Ty::Bool, I),
    Key("auto_encrypt.tls", Ty::Bool, I),
    Key("auto_encrypt.dns_san", Ty::List, I),
    Key("auto_encrypt.ip_san", Ty::List, I),
    Key("auto_config.enabled", Ty::Bool, I),
    Key("auto_config.intro_token", Ty::Str, I),
    Key("auto_config.intro_token_file", Ty::Str, I),
    Key("auto_config.server_addresses", Ty::List, I),
    Key("auto_config.dns_sans", Ty::List, I),
    Key("auto_config.ip_sans", Ty::List, I),
    Key("auto_config.authorization.enabled", Ty::Bool, I),
    Key("auto_config.authorization.static", Ty::Any, I),
    // shortcut: §5.6 lists telemetry keys with a `circonus_*` family, so the
    // whole block is accepted; list its keys when unsu reads telemetry.
    Key("telemetry", Ty::Any, I),
    // §5.7: limits and performance
    Key("limits.http_max_conns_per_client", Ty::Int, I),
    Key("limits.https_handshake_timeout", Ty::Dur, I),
    Key("limits.rpc_handshake_timeout", Ty::Dur, U),
    Key("limits.rpc_client_timeout", Ty::Dur, U),
    Key("limits.rpc_max_conns_per_client", Ty::Int, U),
    Key("limits.rpc_rate", Ty::Any, I),
    Key("limits.rpc_max_burst", Ty::Int, I),
    Key("limits.request_limits.mode", Ty::Str, I),
    Key("limits.request_limits.read_rate", Ty::Any, I),
    Key("limits.request_limits.write_rate", Ty::Any, I),
    Key("limits.kv_max_value_size", Ty::Int, U),
    Key("limits.txn_max_req_len", Ty::Int, U),
    // ruling: M4c-Q10 (unsu only)
    Key("limits.restore_max_bytes", Ty::Int, U),
    Key("limits.restore_max_elements", Ty::Int, U),
    Key("performance.leave_drain_time", Ty::Dur, U),
    Key("performance.raft_multiplier", Ty::Int, U),
    Key("performance.rpc_hold_timeout", Ty::Dur, U),
    Key("performance.grpc_keepalive_interval", Ty::Dur, I),
    Key("performance.grpc_keepalive_timeout", Ty::Dur, I),
    Key("performance.enable_xds_load_balancing", Ty::Bool, I),
    Key("ui", Ty::Bool, U),
    // §6: service, check and watch definitions
    Key("service", Ty::Any, I),
    Key("services", Ty::Any, I),
    Key("check", Ty::Any, I),
    Key("checks", Ty::Any, I),
    Key("watches", Ty::Any, I),
    // §9.2: server subset
    Key("raft_protocol", Ty::Int, U),
    Key("raft_snapshot_threshold", Ty::Int, U),
    Key("raft_snapshot_interval", Ty::Dur, U),
    Key("raft_trailing_logs", Ty::Int, U),
    // ruling: M4c-Q13, raft_logstore has no openraft counterpart
    Key("raft_logstore.backend", Ty::Str, I),
    Key("raft_logstore.disable_log_cache", Ty::Bool, I),
    Key("raft_logstore.verification.enabled", Ty::Bool, I),
    Key("raft_logstore.verification.interval", Ty::Dur, I),
    Key("raft_logstore.boltdb.no_freelist_sync", Ty::Bool, I),
    Key("raft_logstore.wal.segment_size_mb", Ty::Int, I),
    Key("session_ttl_min", Ty::Dur, U),
    Key("reconnect_timeout", Ty::Dur, U),
    Key("reconnect_timeout_wan", Ty::Dur, U),
    Key("serf_lan", Ty::Str, U),
    Key("serf_wan", Ty::Str, U),
    Key("serf_lan_allowed_cidrs", Ty::List, I),
    Key("serf_wan_allowed_cidrs", Ty::List, I),
    Key("leave_on_terminate", Ty::Bool, U),
    Key("skip_leave_on_interrupt", Ty::Bool, U),
    Key("server_rejoin_age_max", Ty::Dur, I),
    Key("retry_max_wan", Ty::Int, I),
    Key("disable_keyring_file", Ty::Bool, U),
];

/// What a check found besides errors.
#[derive(Default)]
pub(crate) struct Report {
    pub(crate) warnings: Vec<String>,
    pub(crate) ignored: BTreeSet<String>,
}

/// Checks every key of `map` (below `prefix`) against the table: an unknown
/// key fails, a value of the wrong type fails, and a key that is known only
/// when case is ignored fails if it is a security key and is otherwise
/// removed with a warning.
pub(crate) fn check(map: &mut Map, prefix: &str, report: &mut Report) -> Result<(), ConfigError> {
    let keys: Vec<String> = map.keys().cloned().collect();
    for key in keys {
        let path = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };
        // A key with a dot would pass as a dotted path and then never be read.
        if key.contains('.') {
            return Err(ConfigError::UnknownKey(path));
        }
        if let Some(Key(_, ty, used)) = KEYS.iter().find(|k| k.0 == path) {
            if let Some(node) = map.get(&key) {
                check_type(&path, *ty, node)?;
            }
            if !used {
                report.ignored.insert(path);
            }
        } else if KEYS.iter().any(|k| is_under(k.0, &path, false)) {
            match map.get_mut(&key) {
                Some(Node::Map(inner)) => check(inner, &path, report)?,
                Some(other) => return Err(wrong_type(path, "map", other)),
                None => {}
            }
        } else if KEYS.iter().any(|k| is_under(k.0, &path, true)) {
            // ruling: M4c-Q23 (amended). A security key is never dropped with a warning.
            if path.split('.').any(is_security) {
                // unsu text
                return Err(ConfigError::Invalid(format!(
                    "config key {path} is refused: security keys are case-sensitive"
                )));
            }
            // ruling: M4c-Q23, config.md §2 observed `DataCenter` is not rejected.
            // unsu text: Consul prints no warning that was recorded.
            report.warnings.push(format!(
                "config key {path} is ignored: keys are case-sensitive"
            ));
            map.remove(&key);
        } else {
            return Err(ConfigError::UnknownKey(path));
        }
    }
    Ok(())
}

/// Whether a key segment names a security setting, case ignored: `tls`, `acl`,
/// `encrypt*`, `verify_*` or a TLS file (rulings M4c-Q23, amended; M4c-Q75, amended).
fn is_security(segment: &str) -> bool {
    let s = segment.to_ascii_lowercase();
    matches!(
        s.as_str(),
        "tls" | "acl" | "ca_file" | "ca_path" | "cert_file" | "key_file"
    ) || s.starts_with("encrypt")
        || s.starts_with("verify_")
}

/// Whether `known` is `path` or lies below it.
fn is_under(known: &str, path: &str, ignore_case: bool) -> bool {
    let Some(head) = known.get(..path.len()) else {
        return false;
    };
    let same = if ignore_case {
        head.eq_ignore_ascii_case(path)
    } else {
        head == path
    };
    same && matches!(known.as_bytes().get(path.len()), None | Some(b'.'))
}

fn wrong_type(path: String, want: &'static str, node: &Node) -> ConfigError {
    ConfigError::WrongType {
        path,
        want,
        got: node.go_type(),
    }
}

fn check_type(path: &str, ty: Ty, node: &Node) -> Result<(), ConfigError> {
    match (ty, node) {
        (Ty::Any, _)
        | (Ty::Bool, Node::Bool(_))
        | (Ty::Int, Node::Int(_))
        | (Ty::Str, Node::Str(_)) => Ok(()),
        (Ty::Dur, Node::Str(s)) => parse_duration(path, s).map(drop),
        (Ty::List, Node::List(items)) => {
            for (i, item) in items.iter().enumerate() {
                // unsu text: the `[i]` path form; Consul's was not recorded.
                check_type(&format!("{path}[{i}]"), Ty::Str, item)?;
            }
            Ok(())
        }
        (Ty::StrMap, Node::Map(m)) => {
            for (k, v) in m {
                check_type(&format!("{path}.{k}"), Ty::Str, v)?;
            }
            Ok(())
        }
        (Ty::Bool, _) => Err(wrong_type(path.to_owned(), "bool", node)),
        (Ty::Int, _) => Err(wrong_type(path.to_owned(), "int", node)),
        (Ty::Str | Ty::Dur, _) => Err(wrong_type(path.to_owned(), "string", node)),
        (Ty::List, _) => Err(wrong_type(path.to_owned(), "slice", node)),
        (Ty::StrMap, _) => Err(wrong_type(path.to_owned(), "map", node)),
    }
}

#[cfg(test)]
mod tests {
    use super::{KEYS, is_under};

    // req: AGT-001
    #[test]
    fn table_has_no_duplicates_and_no_key_inside_a_typed_key() {
        for (i, a) in KEYS.iter().enumerate() {
            for b in KEYS.iter().skip(i + 1) {
                assert_ne!(a.0, b.0);
                assert!(
                    !is_under(a.0, b.0, false) && !is_under(b.0, a.0, false),
                    "{} {}",
                    a.0,
                    b.0
                );
            }
        }
    }
}
