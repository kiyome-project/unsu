//! The known-key table (ruling M4c-Q23): the keys of config.md §4, §5.1 to
//! §5.8 and §9.2, and the block names of §6. A key marked `U` has an
//! effect; the others are accepted and listed as ignored, though
//! [`crate::Config`] holds some of them already.

use std::collections::BTreeSet;

use crate::config::parse_duration;
use crate::error::ConfigError;
use crate::services::{InFile, WatchInFile};
use crate::tree::{Map, Node};

/// The value a key takes. `Any` is a key with no stated type. The type names
/// in errors beyond `string`, `int` and `bool` (config.md §2) are unsu text.
#[derive(Clone, Copy)]
pub(crate) enum Ty {
    Any,
    Bool,
    Int,
    Float,
    Str,
    /// A Go duration string.
    Dur,
    /// A list of strings.
    List,
    /// A map of strings.
    StrMap,
    /// One object, whose keys unsu does not check.
    Obj,
    /// A list of such objects, or one of them.
    Objs,
}

/// A known key: its dotted path, its type and whether it has an effect in unsu.
pub(crate) struct Key(pub(crate) &'static str, pub(crate) Ty, pub(crate) bool);

const U: bool = true;
const I: bool = false;

#[rustfmt::skip]
pub(crate) const KEYS: &[Key] = &[
    // §4: keys of the reference and capture configs
    Key("datacenter", Ty::Str, U),
    Key("data_dir", Ty::Str, U),
    Key("server", Ty::Bool, U),
    Key("bootstrap_expect", Ty::Int, U),
    Key("bind_addr", Ty::Str, U),
    Key("client_addr", Ty::Str, U),
    Key("retry_join", Ty::List, U),
    Key("log_level", Ty::Str, U),
    Key("enable_script_checks", Ty::Bool, U),
    Key("enable_local_script_checks", Ty::Bool, U),
    Key("enable_agent_tls_for_checks", Ty::Bool, U),
    // §5.1: general, node, join, bootstrap, log
    Key("node_name", Ty::Str, U),
    Key("node_id", Ty::Str, U),
    Key("node_meta", Ty::StrMap, U),
    Key("tagged_addresses", Ty::StrMap, U),
    Key("disable_host_node_id", Ty::Bool, I),
    Key("primary_datacenter", Ty::Str, I),
    Key("domain", Ty::Str, U),
    Key("alt_domain", Ty::Str, U),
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
    Key("log_file", Ty::Str, U),
    Key("log_rotate_duration", Ty::Dur, U),
    Key("log_rotate_bytes", Ty::Int, U),
    Key("log_rotate_max_files", Ty::Int, U),
    Key("log_json", Ty::Bool, U),
    Key("enable_syslog", Ty::Any, I),
    Key("syslog_facility", Ty::Str, I),
    // Marked as if it had an effect, so nothing is said of it (cli.md §6.10).
    Key("disable_coordinates", Ty::Bool, U),
    Key("disable_update_check", Ty::Bool, I),
    Key("enable_debug", Ty::Bool, I),
    Key("version", Ty::Str, I),
    Key("peering.enabled", Ty::Bool, I),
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
    Key("addresses.dns", Ty::Str, U),
    Key("addresses.http", Ty::Str, U),
    Key("addresses.https", Ty::Str, U),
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
    // §5.4: tls; `grpc` is not read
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
    Key("tls.https.ca_file", Ty::Str, U),
    Key("tls.https.ca_path", Ty::Str, U),
    Key("tls.https.cert_file", Ty::Str, U),
    Key("tls.https.key_file", Ty::Str, U),
    Key("tls.https.tls_min_version", Ty::Str, U),
    Key("tls.https.tls_cipher_suites", Ty::Any, I),
    Key("tls.https.tls_ecdh_curves", Ty::Any, I),
    Key("tls.https.verify_incoming", Ty::Bool, U),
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
    Key("verify_incoming_https", Ty::Bool, U),
    Key("tls_min_version", Ty::Str, U),
    Key("tls_cipher_suites", Ty::Any, I),
    Key("tls_prefer_server_cipher_suites", Ty::Any, I),
    // §5.5: dns_config
    Key("dns_config.allow_stale", Ty::Bool, U),
    Key("dns_config.max_stale", Ty::Dur, U),
    Key("dns_config.node_ttl", Ty::Dur, U),
    Key("dns_config.service_ttl", Ty::StrMap, U),
    Key("dns_config.enable_truncate", Ty::Bool, U),
    Key("dns_config.only_passing", Ty::Bool, U),
    Key("dns_config.recursor_strategy", Ty::Str, U),
    Key("dns_config.recursor_timeout", Ty::Dur, U),
    Key("dns_config.disable_compression", Ty::Bool, U),
    Key("dns_config.udp_answer_limit", Ty::Int, U),
    Key("dns_config.a_record_limit", Ty::Int, U),
    Key("dns_config.enable_additional_node_meta_txt", Ty::Bool, U),
    Key("dns_config.soa.expire", Ty::Int, U),
    Key("dns_config.soa.refresh", Ty::Int, U),
    Key("dns_config.soa.retry", Ty::Int, U),
    Key("dns_config.soa.min_ttl", Ty::Int, U),
    Key("dns_config.use_cache", Ty::Bool, U),
    Key("dns_config.cache_max_age", Ty::Dur, U),
    Key("dns_config.prefer_namespace", Ty::Bool, I),
    Key("recursors", Ty::List, U),
    // §5.6: connect, ui_config, auto_encrypt, auto_config, telemetry
    Key("connect.enabled", Ty::Bool, I),
    Key("connect.enable_mesh_gateway_wan_federation", Ty::Bool, I),
    Key("connect.ca_provider", Ty::Str, I),
    Key("connect.ca_config", Ty::Obj, I),
    Key("ui_config.enabled", Ty::Bool, I),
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
    // All others of the block are accepted, see `OPEN`.
    Key("telemetry.prometheus_retention_time", Ty::Dur, U),
    Key("telemetry.disable_hostname", Ty::Bool, U),
    // §5.7: limits and performance
    Key("limits.http_max_conns_per_client", Ty::Int, U),
    Key("limits.https_handshake_timeout", Ty::Dur, U),
    Key("limits.http_max_request_body_size", Ty::Int, U),
    Key("limits.rpc_handshake_timeout", Ty::Dur, U),
    Key("limits.rpc_client_timeout", Ty::Dur, U),
    Key("limits.rpc_max_conns_per_client", Ty::Int, U),
    Key("limits.rpc_rate", Ty::Float, I),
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
    Key("ui", Ty::Bool, I),
    // §6: service, check and watch definitions
    Key("service", Ty::Obj, U),
    Key("services", Ty::Objs, U),
    Key("check", Ty::Obj, U),
    Key("checks", Ty::Objs, U),
    Key("watches", Ty::Objs, U),
    // §5.8: http_config
    Key("http_config.allow_write_http_from", Ty::List, U),
    Key("http_config.block_endpoints", Ty::List, U),
    Key("http_config.response_headers", Ty::StrMap, U),
    Key("http_config.use_cache", Ty::Bool, U),
    Key("http_config.max_header_bytes", Ty::Int, I),
    Key("http_config.read_timeout", Ty::Dur, I),
    Key("http_config.write_timeout", Ty::Dur, I),
    Key("http_config.read_header_timeout", Ty::Dur, I),
    Key("http_config.idle_timeout", Ty::Dur, I),
    // http-api.md §9.10
    Key("discovery_max_stale", Ty::Dur, U),
    // rpc.md §9.21
    Key("use_streaming_backend", Ty::Bool, U),
    // http-api.md §9.3
    Key("disable_http_unprintable_char_filter", Ty::Bool, U),
    // ruling: M5-Q11 (unsu only)
    Key("compat_mode", Ty::Bool, U),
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
    Key("check_update_interval", Ty::Dur, U),
    Key("check_output_max_size", Ty::Int, U),
    Key("discard_check_output", Ty::Bool, U),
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
    // fixtures/server/m13/e2keys.py: Consul starts with them
    Key("cache.entry_fetch_max_burst", Ty::Int, I),
    Key("cache.entry_fetch_rate", Ty::Float, I),
    Key("config_entries.bootstrap", Ty::Objs, I),
    Key("default_query_time", Ty::Dur, I),
    Key("max_query_time", Ty::Dur, I),
    Key("disable_remote_exec", Ty::Bool, U),
    Key("translate_wan_addrs", Ty::Bool, I),
];

/// The block whose other keys count as ignored, whatever they are: §5.6 has them with a `circonus_*` family.
const OPEN: &str = "telemetry";

/// What a check found besides errors.
#[derive(Default)]
pub(crate) struct Report {
    pub(crate) warnings: Vec<String>,
    pub(crate) ignored: BTreeSet<String>,
    pub(crate) exposed: Vec<String>,
    /// The services and checks, which are in no tree.
    pub(crate) definitions: Vec<InFile>,
    /// The watches, which are in no tree either.
    pub(crate) watches: Vec<WatchInFile>,
}

/// Checks every key of `map` (below `prefix`) against the table and gives it the form that
/// [`crate::config::build`] reads: names in lower case, and no list of one in place of its
/// element. An unknown key fails, and so does a value of the wrong type.
pub(crate) fn check(map: &mut Map, prefix: &str, report: &mut Report) -> Result<(), ConfigError> {
    let keys: Vec<String> = map.keys().cloned().collect();
    for key in keys {
        let below = |key: &str| {
            if prefix.is_empty() {
                key.to_owned()
            } else {
                format!("{prefix}.{key}")
            }
        };
        // ruling: M4d-Q121. A name counts in any case, but not beside its lower-case spelling
        // (config.md §3.1, "Upper and lower case of names").
        let name = key.to_ascii_lowercase();
        let path = below(&name);
        // A key with a dot would pass as a dotted path and then never be read.
        if key.contains('.')
            || (prefix != OPEN && !KEYS.iter().any(|k| is_under(k.0, &path)))
            || (key != name && map.contains_key(&name))
        {
            return Err(ConfigError::UnknownKey(below(&key)));
        }
        let Some(mut node) = map.remove(&key) else {
            continue;
        };
        if let Some(Key(_, ty, used)) = KEYS.iter().find(|k| k.0 == path) {
            check_type(&path, *ty, &mut node)?;
            if !used {
                report.ignored.insert(path);
            }
        } else if prefix == OPEN {
            report.ignored.insert(path);
        } else {
            unwrap(&mut node, 1);
            match &mut node {
                Node::Map(inner) => check(inner, &path, report)?,
                other => return Err(no_block(&path, other)),
            }
        }
        map.insert(name, node);
    }
    Ok(())
}

/// Whether `known` is `path` or lies below it.
fn is_under(known: &str, path: &str) -> bool {
    known
        .strip_prefix(path)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

/// Takes a list of one off its element, up to `levels` times (config.md §3.2, "A list with one
/// element in place of its element").
fn unwrap(node: &mut Node, levels: usize) {
    for _ in 0..levels {
        if let Node::List(items) = node
            && items.len() == 1
            && let Some(item) = items.pop()
        {
            *node = item;
        }
    }
}

fn wrong_type(path: String, want: &'static str, node: &Node) -> ConfigError {
    ConfigError::WrongType {
        path,
        want,
        got: node.go_type(),
    }
}

/// config.md §3.1, §3.2
fn no_block(path: &str, node: &Node) -> ConfigError {
    ConfigError::WrongShape {
        path: path.to_owned(),
        why: format!("expected a map or struct, got \"{}\"", node.go_type()),
    }
}

pub(crate) fn check_type(path: &str, ty: Ty, node: &mut Node) -> Result<(), ConfigError> {
    unwrap(
        node,
        match ty {
            Ty::Any | Ty::List | Ty::Objs => 0,
            Ty::StrMap | Ty::Obj => 1,
            Ty::Bool | Ty::Int | Ty::Float | Ty::Str | Ty::Dur => 2,
        },
    );
    match (ty, &mut *node) {
        (Ty::Any, _)
        | (Ty::Bool, Node::Bool(_))
        | (Ty::Int, Node::Int(_))
        | (Ty::Float, Node::Int(_) | Node::Float(_))
        | (Ty::Str, Node::Str(_))
        | (Ty::Obj, Node::Map(_)) => Ok(()),
        (Ty::Int, Node::Float(f)) => {
            // ruling: M4d-Q121, `1e3` is an integer; Consul cuts a fraction off and wraps.
            // Without a fraction `f64` prints its digits alone.
            let Ok(i) = f.to_string().parse() else {
                return Err(wrong_type(path.to_owned(), "int", node));
            };
            *node = Node::Int(i);
            Ok(())
        }
        (Ty::Dur, Node::Str(s)) => parse_duration(path, s).map(drop),
        (Ty::List, Node::List(items)) => {
            for (i, item) in items.iter_mut().enumerate() {
                // unsu text: the `[i]` path form; Consul's was not recorded.
                check_item(&format!("{path}[{i}]"), Ty::Str, item)?;
            }
            Ok(())
        }
        (Ty::StrMap, Node::Map(m)) => {
            for (k, v) in m {
                check_item(&format!("{path}.{k}"), Ty::Str, v)?;
            }
            Ok(())
        }
        (Ty::Objs, Node::List(items)) => {
            for (i, item) in items.iter_mut().enumerate() {
                check_item(&format!("{path}[{i}]"), Ty::Obj, item)?;
            }
            Ok(())
        }
        // As a list, so that another source's appends to it.
        (Ty::Objs, Node::Map(m)) => {
            *node = Node::List(vec![Node::Map(std::mem::take(m))]);
            Ok(())
        }
        (Ty::Bool, _) => Err(wrong_type(path.to_owned(), "bool", node)),
        (Ty::Int, _) => Err(wrong_type(path.to_owned(), "int", node)),
        (Ty::Float, _) => Err(wrong_type(path.to_owned(), "float64", node)),
        (Ty::Str | Ty::Dur, _) => Err(wrong_type(path.to_owned(), "string", node)),
        // config.md §3.1 and §3.2
        (Ty::List, Node::Map(_)) => Err(wrong_type(format!("{path}[0]"), "string", node)),
        (Ty::List, _) => Err(ConfigError::WrongShape {
            path: path.to_owned(),
            why: format!(
                "source data must be an array or slice, got {}",
                node.go_type()
            ),
        }),
        (Ty::Obj, _) => Err(no_block(path, node)),
        (Ty::Objs, _) => Err(wrong_type(path.to_owned(), "slice", node)),
        (Ty::StrMap, _) => Err(wrong_type(path.to_owned(), "map", node)),
    }
}

/// A value inside a list or a map: only one list of one stands for it.
fn check_item(path: &str, ty: Ty, item: &mut Node) -> Result<(), ConfigError> {
    unwrap(item, 1);
    match (ty, &*item) {
        // A null is there only in a map of a service that is sent on.
        (Ty::Str, Node::Str(_) | Node::Null) | (Ty::Obj, Node::Map(_)) => Ok(()),
        (Ty::Str, _) => Err(wrong_type(path.to_owned(), "string", item)),
        _ => Err(wrong_type(path.to_owned(), "map", item)),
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
                    !is_under(a.0, b.0) && !is_under(b.0, a.0),
                    "{} {}",
                    a.0,
                    b.0
                );
            }
        }
    }
}
