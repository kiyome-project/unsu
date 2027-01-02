//! What a reload changes while the agent runs (rulings M13-Q4, Q13).

use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

use crate::Secret;
use crate::config::{
    Addresses, Autopilot, Config, HttpConfig, Limits, LogFileKeys, Performance, Ports, Telemetry,
    Tls, TlsKeys,
};
use crate::tls::has_rpc_tls;

/// A value that a reload replaces. Clones share it. Who needs it takes it with [`Live::now`] for one
/// request or connection, and keeps no copy for the next.
pub struct Live<T>(Arc<RwLock<Arc<T>>>);

impl<T> Live<T> {
    /// What is in effect, for as long as the caller holds it.
    #[must_use]
    pub fn now(&self) -> Arc<T> {
        Arc::clone(&self.0.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Puts `new` into effect for all who ask from now on.
    pub fn set(&self, new: impl Into<Arc<T>>) {
        let new = new.into();
        let old = {
            let mut now = self.0.write().unwrap_or_else(PoisonError::into_inner);
            std::mem::replace(&mut *now, new)
        };
        // Outside of the lock.
        drop(old);
    }
}

impl<T> Clone for Live<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T, A: Into<Arc<T>>> From<A> for Live<T> {
    fn from(value: A) -> Self {
        Self(Arc::new(RwLock::new(value.into())))
    }
}

impl<T> fmt::Debug for Live<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Live")
    }
}

/// The names of the keys that differ and stay as they are.
#[derive(Default)]
struct Kept(Vec<&'static str>);

impl Kept {
    fn old<T: PartialEq + Clone>(&mut self, name: &'static str, old: &T, new: &T) -> T {
        if old != new {
            self.0.push(name);
        }
        old.clone()
    }
}

impl Config {
    /// What is in effect after a reload of `new` over `self`: what a reload can change comes from
    /// `new`, the rest stays. Beside it the names of the keys that differ and need a restart.
    ///
    /// Each struct is written out without `..`: a new field does not build until somebody has
    /// decided where it belongs.
    #[must_use]
    #[expect(clippy::too_many_lines, reason = "one key after the other")]
    pub fn reloaded(&self, new: &Self) -> (Self, Vec<&'static str>) {
        let old = self;
        let mut kept = Kept::default();
        macro_rules! keep {
            ($field:ident) => {
                kept.old(stringify!($field), &old.$field, &new.$field)
            };
            ($name:literal, $($path:ident).+) => {
                kept.old($name, &old.$($path).+, &new.$($path).+)
            };
        }
        let config = Self {
            dev: keep!(dev),
            datacenter: keep!(datacenter),
            data_dir: keep!(data_dir),
            server: keep!(server),
            bootstrap: keep!(bootstrap),
            bootstrap_expect: keep!(bootstrap_expect),
            node_name: keep!(node_name),
            node_id: keep!(node_id),
            node_meta: new.node_meta.clone(),
            tagged_addresses: keep!(tagged_addresses),
            bind_addr: keep!(bind_addr),
            advertise_addr: keep!(advertise_addr),
            advertise_addr_wan: keep!(advertise_addr_wan),
            client_addr: keep!(client_addr),
            serf_lan: keep!(serf_lan),
            serf_wan: keep!(serf_wan),
            domain: keep!(domain),
            alt_domain: keep!(alt_domain),
            ports: Ports {
                server: keep!("ports.server", ports.server),
                serf_lan: keep!("ports.serf_lan", ports.serf_lan),
                serf_wan: keep!("ports.serf_wan", ports.serf_wan),
                http: keep!("ports.http", ports.http),
                https: keep!("ports.https", ports.https),
                dns: keep!("ports.dns", ports.dns),
                grpc: keep!("ports.grpc", ports.grpc),
                grpc_tls: keep!("ports.grpc_tls", ports.grpc_tls),
            },
            addresses: Addresses {
                dns: keep!("addresses.dns", addresses.dns),
                http: keep!("addresses.http", addresses.http),
                https: keep!("addresses.https", addresses.https),
            },
            dns: new.dns.clone(),
            http_config: HttpConfig {
                response_headers: keep!(
                    "http_config.response_headers",
                    http_config.response_headers
                ),
                allow_write_http_from: keep!(
                    "http_config.allow_write_http_from",
                    http_config.allow_write_http_from
                ),
                block_endpoints: keep!("http_config.block_endpoints", http_config.block_endpoints),
                use_cache: keep!("http_config.use_cache", http_config.use_cache),
            },
            enable_script_checks: keep!(enable_script_checks),
            enable_local_script_checks: keep!(enable_local_script_checks),
            enable_agent_tls_for_checks: keep!(enable_agent_tls_for_checks),
            disable_http_unprintable_char_filter: keep!(disable_http_unprintable_char_filter),
            discovery_max_stale: keep!(discovery_max_stale),
            use_streaming_backend: keep!(use_streaming_backend),
            compat_mode: keep!(compat_mode),
            retry_join: keep!(retry_join),
            retry_interval: keep!(retry_interval),
            retry_max: keep!(retry_max),
            rejoin_after_leave: keep!(rejoin_after_leave),
            raft_protocol: keep!(raft_protocol),
            raft_snapshot_threshold: keep!(raft_snapshot_threshold),
            raft_snapshot_interval: keep!(raft_snapshot_interval),
            raft_trailing_logs: keep!(raft_trailing_logs),
            performance: Performance {
                raft_multiplier: keep!("performance.raft_multiplier", performance.raft_multiplier),
                rpc_hold_timeout: keep!(
                    "performance.rpc_hold_timeout",
                    performance.rpc_hold_timeout
                ),
                leave_drain_time: keep!(
                    "performance.leave_drain_time",
                    performance.leave_drain_time
                ),
            },
            limits: limits(&old.limits, &new.limits, &mut kept),
            check_update_interval: keep!(check_update_interval),
            check_output_max_size: keep!(check_output_max_size),
            discard_check_output: new.discard_check_output,
            disable_remote_exec: keep!(disable_remote_exec),
            session_ttl_min: keep!(session_ttl_min),
            reconnect_timeout: keep!(reconnect_timeout),
            reconnect_timeout_wan: keep!(reconnect_timeout_wan),
            leave_on_terminate: keep!(leave_on_terminate),
            skip_leave_on_interrupt: keep!(skip_leave_on_interrupt),
            encrypt: {
                let text = |c: &Self| c.encrypt.as_ref().map(|s| s.expose().to_owned());
                let text = [text(old), text(new)].map(|t| t.map(zeroize::Zeroizing::new));
                kept.old("encrypt", &text[0], &text[1]);
                old.encrypt.as_ref().map(|s| Secret::new(s.expose()))
            },
            encrypt_verify_incoming: keep!(encrypt_verify_incoming),
            encrypt_verify_outgoing: keep!(encrypt_verify_outgoing),
            disable_keyring_file: keep!(disable_keyring_file),
            tls: tls(old, new, &mut kept),
            autopilot: autopilot(&old.autopilot, &new.autopilot, &mut kept),
            log_level: new.log_level.clone(),
            log: LogFileKeys {
                json: keep!("log_json", log.json),
                file: keep!("log_file", log.file),
                rotate_bytes: keep!("log_rotate_bytes", log.rotate_bytes),
                rotate_duration: keep!("log_rotate_duration", log.rotate_duration),
                rotate_max_files: keep!("log_rotate_max_files", log.rotate_max_files),
            },
            telemetry: Telemetry {
                prometheus_retention_time: keep!(
                    "telemetry.prometheus_retention_time",
                    telemetry.prometheus_retention_time
                ),
                disable_hostname: keep!("telemetry.disable_hostname", telemetry.disable_hostname),
            },
            // No effect in unsu.
            ui: new.ui,
            acl_enabled: keep!("acl.enabled", acl_enabled),
            acl_default_policy: keep!("acl.default_policy", acl_default_policy),
        };
        (config, kept.0)
    }
}

fn limits(old: &Limits, new: &Limits, kept: &mut Kept) -> Limits {
    macro_rules! keep {
        ($name:literal, $field:ident) => {
            kept.old($name, &old.$field, &new.$field)
        };
    }
    Limits {
        http_max_conns_per_client: new.http_max_conns_per_client,
        https_handshake_timeout: keep!("limits.https_handshake_timeout", https_handshake_timeout),
        http_max_request_body_size: keep!(
            "limits.http_max_request_body_size",
            http_max_request_body_size
        ),
        rpc_handshake_timeout: keep!("limits.rpc_handshake_timeout", rpc_handshake_timeout),
        rpc_client_timeout: keep!("limits.rpc_client_timeout", rpc_client_timeout),
        rpc_max_conns_per_client: keep!(
            "limits.rpc_max_conns_per_client",
            rpc_max_conns_per_client
        ),
        kv_max_value_size: keep!("limits.kv_max_value_size", kv_max_value_size),
        txn_max_req_len: keep!("limits.txn_max_req_len", txn_max_req_len),
        restore_max_bytes: keep!("limits.restore_max_bytes", restore_max_bytes),
        restore_max_elements: keep!("limits.restore_max_elements", restore_max_elements),
    }
}

fn autopilot(old: &Autopilot, new: &Autopilot, kept: &mut Kept) -> Autopilot {
    macro_rules! keep {
        ($name:literal, $field:ident) => {
            kept.old($name, &old.$field, &new.$field)
        };
    }
    Autopilot {
        cleanup_dead_servers: keep!("autopilot.cleanup_dead_servers", cleanup_dead_servers),
        last_contact_threshold: keep!("autopilot.last_contact_threshold", last_contact_threshold),
        max_trailing_logs: keep!("autopilot.max_trailing_logs", max_trailing_logs),
        min_quorum: keep!("autopilot.min_quorum", min_quorum),
        server_stabilization_time: keep!(
            "autopilot.server_stabilization_time",
            server_stabilization_time
        ),
    }
}

/// The files and `verify_incoming` of `new`, for the rest `old`.
fn files_of(new: &Tls, old: &Tls) -> Tls {
    Tls {
        ca_file: new.ca_file.clone(),
        ca_path: new.ca_path.clone(),
        cert_file: new.cert_file.clone(),
        key_file: new.key_file.clone(),
        verify_incoming: new.verify_incoming,
        verify_outgoing: old.verify_outgoing,
        verify_server_hostname: old.verify_server_hostname,
        tls_min_version: old.tls_min_version.clone(),
    }
}

/// The TLS keys: of each block the files and `verify_incoming` change, but TLS of the RPC port does
/// not come or go (ruling M13-Q13); that of HTTPS goes with its port.
fn tls(old: &Config, new: &Config, kept: &mut Kept) -> TlsKeys {
    macro_rules! keep {
        ($name:literal, $($path:ident).+) => {
            kept.old($name, &old.tls.$($path).+, &new.tls.$($path).+)
        };
    }
    keep!(
        "tls.internal_rpc.verify_outgoing",
        internal_rpc.verify_outgoing
    );
    keep!(
        "tls.internal_rpc.verify_server_hostname",
        internal_rpc.verify_server_hostname
    );
    keep!(
        "tls.internal_rpc.tls_min_version",
        internal_rpc.tls_min_version
    );
    keep!("tls.https.tls_min_version", https.tls_min_version);
    let (o, n) = (&old.tls, &new.tls);
    let mut internal_rpc = files_of(&n.internal_rpc, &o.internal_rpc);
    if has_rpc_tls(old.server, &internal_rpc) != has_rpc_tls(old.server, &o.internal_rpc) {
        keep!("tls.internal_rpc.ca_file", internal_rpc.ca_file);
        keep!("tls.internal_rpc.ca_path", internal_rpc.ca_path);
        keep!("tls.internal_rpc.cert_file", internal_rpc.cert_file);
        keep!("tls.internal_rpc.key_file", internal_rpc.key_file);
        keep!(
            "tls.internal_rpc.verify_incoming",
            internal_rpc.verify_incoming
        );
        internal_rpc = o.internal_rpc.clone();
    }
    TlsKeys {
        // Only its files have an effect of their own, for checks; the other keys come into the
        // blocks, which are compared above.
        defaults: files_of(&n.defaults, &o.defaults),
        internal_rpc,
        https: files_of(&n.https, &o.https),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::keys::{KEYS, Ty};
    use crate::{Source, Sources};

    // req: SEC-004
    #[test]
    fn debug_shows_no_value() {
        assert_eq!(format!("{:?}", Live::<u32>::from(7)), "Live");
    }

    /// The config of `hcl` over a server, without the checks that look at files.
    fn config(hcl: &str) -> Config {
        let mut s = Sources::default();
        for text in [r#"server = true data_dir = "/x""#, hcl] {
            s.sources.push(Source::Hcl(text.to_owned()));
        }
        let (tree, _) = crate::merged(&s).unwrap();
        crate::config::build(tree, false, &mut Vec::new()).unwrap()
    }

    fn hcl(key: &str, value: &str) -> String {
        let mut parts = key.rsplit('.');
        let last = format!("{} = {value}", parts.next().unwrap());
        parts.fold(last, |inner, block| format!("{block} {{ {inner} }}"))
    }

    /// The values to try for `key`; one of them is another than that of [`config`].
    fn values(key: &str, ty: Ty) -> &'static [&'static str] {
        match key {
            "client_addr" | "serf_lan" | "serf_wan" | "bind_addr" | "advertise_addr"
            | "advertise_addr_wan" | "addresses.dns" | "addresses.http" | "addresses.https" => {
                &[r#""127.0.0.7""#]
            }
            "tagged_addresses" => &[r#"{ vip = "127.0.0.7" }"#],
            "recursors" => &[r#"["127.0.0.7"]"#],
            "dns_config.service_ttl" => &[r#"{ web = "7s" }"#],
            "dns_config.recursor_strategy" => &[r#""random""#],
            "http_config.allow_write_http_from" => &[r#"["127.0.0.7/32"]"#],
            "encrypt" => &[r#""dGVzdHRlc3R0ZXN0dGVzdA==""#],
            key if key.ends_with("tls_min_version") => &[r#""TLSv1_3""#],
            _ => match ty {
                Ty::Bool => &["true", "false"],
                Ty::Int => &["7"],
                Ty::Dur => &[r#""77s""#],
                Ty::List => &[r#"["test"]"#],
                Ty::StrMap => &[r#"{ test = "test" }"#],
                _ => &[r#""test""#],
            },
        }
    }

    // req: SEC-001
    // ruling: M13-Q4, M13-Q13
    #[test]
    fn every_key_has_its_place() {
        // Definitions, which are in no `Config`; only one value is taken; no effect in unsu.
        const NONE: &[&str] = &[
            "service",
            "services",
            "check",
            "checks",
            "watches",
            "raft_protocol",
            "disable_coordinates",
        ];
        let old = config("");
        let text = |c: &Config| format!("{c:?}");
        for &crate::keys::Key(key, ty, used) in KEYS {
            if !used || NONE.contains(&key) {
                continue;
            }
            let changed = |value: &&str| {
                let new = config(&hcl(key, value));
                let differs = text(&new) != text(&old);
                differs.then_some(new)
            };
            let new = values(key, ty).iter().find_map(changed);
            let Some(new) = new else {
                unreachable!("{key} changes nothing in the config");
            };
            let (now, kept) = old.reloaded(&new);
            if kept.is_empty() {
                assert_eq!(text(&now), text(&new), "{key} is neither");
            } else {
                assert_eq!(text(&now), text(&old), "{key}: {kept:?}");
                let last = |k: &str| k.rsplit('.').next().unwrap_or(k).to_owned();
                assert!(kept.iter().any(|k| last(k) == last(key)), "{key}: {kept:?}");
            }
            // The row of M13-Q13.
            let live = key.starts_with("dns_config.")
                || [
                    "node_meta",
                    "log_level",
                    "recursors",
                    "discard_check_output",
                ]
                .contains(&key)
                || key == "limits.http_max_conns_per_client"
                || ["ca_file", "ca_path", "cert_file", "key_file"]
                    .contains(&key.rsplit('.').next().unwrap())
                || (key.contains("verify_incoming") && !key.starts_with("encrypt"));
            assert_eq!(kept.is_empty(), live, "{key}: {kept:?}");
        }
    }

    // req: SEC-001
    // ruling: M13-Q4
    #[test]
    fn a_warning_has_names_no_values() {
        let (_, kept) = config("").reloaded(&config(
            r#"encrypt = "dGVzdHRlc3R0ZXN0dGVzdA==" node_name = "test-b" ports { http = 7 }"#,
        ));
        assert_eq!(kept, ["node_name", "ports.http", "encrypt"]);
    }

    // req: SEC-001
    // ruling: M13-Q13
    #[test]
    fn tls_cannot_come_or_go() {
        let with = |more: &str| {
            config(&format!(
                r#"tls {{ internal_rpc {{ cert_file = "/c" key_file = "/k" {more} }} }}"#
            ))
        };
        let (none, one) = (config(""), with(r#"ca_file = "/a""#));
        let pair = ["tls.internal_rpc.cert_file", "tls.internal_rpc.key_file"];
        for (old, new) in [(&none, &one), (&one, &none)] {
            let (now, kept) = old.reloaded(new);
            assert_eq!(now.tls, old.tls);
            assert!(pair.iter().all(|k| kept.contains(k)), "{kept:?}");
        }
        let new = with(r#"ca_file = "/b" verify_incoming = true"#);
        let (now, kept) = one.reloaded(&new);
        assert!(now.tls == new.tls && kept.is_empty(), "{kept:?}");
    }
}
