//! `DebugConfig` of `/v1/agent/self` (rulings M5-Q82, Q83).

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use kiyome_gotypes::duration::format_go;
use serde_json::{Map, Value, json};
use unsu_config::{
    Addresses, Autopilot, Config, Dns, HttpConfig, Limits, Performance, Ports, Soa, Tls, TlsKeys,
};

/// In place of a secret and of the path of a private key, set or not (SEC-004).
const HIDDEN: &str = "hidden";

/// `config` under the names of `fixtures/config/golden/server.json` and in its forms, without the
/// keys that only unsu has. Everybody who can connect reads this, so the config is taken apart
/// without `..`: a new key does not build until somebody has decided whether it belongs here.
#[expect(clippy::too_many_lines, reason = "one key after the other")]
#[expect(clippy::similar_names, reason = "the names of the config")]
pub(crate) fn debug_config(config: &Config) -> Map<String, Value> {
    let Config {
        dev,
        datacenter,
        data_dir,
        server,
        bootstrap,
        bootstrap_expect,
        node_name,
        // The route adds the one in use.
        node_id: _,
        node_meta,
        tagged_addresses: _,
        check_update_interval,
        check_output_max_size,
        discard_check_output,
        disable_remote_exec,
        bind_addr,
        advertise_addr,
        advertise_addr_wan,
        client_addr,
        serf_lan,
        serf_wan,
        domain,
        alt_domain,
        ports,
        addresses:
            Addresses {
                dns: dns_addrs,
                http,
                https,
            },
        dns:
            Dns {
                allow_stale,
                max_stale,
                node_ttl,
                service_ttl,
                enable_truncate,
                only_passing,
                disable_compression,
                udp_answer_limit,
                a_record_limit,
                node_meta_txt,
                soa:
                    Soa {
                        expire,
                        refresh,
                        retry,
                        min_ttl,
                    },
                recursors,
                recursor_strategy,
                recursor_timeout,
                use_cache: dns_use_cache,
                cache_max_age,
            },
        http_config:
            HttpConfig {
                response_headers,
                allow_write_http_from,
                block_endpoints,
                use_cache,
            },
        enable_script_checks,
        enable_local_script_checks,
        enable_agent_tls_for_checks,
        disable_http_unprintable_char_filter,
        discovery_max_stale,
        use_streaming_backend,
        // unsu's own.
        compat_mode: _,
        // No entry holds credentials: the server does not start with one that could (ruling
        // M4d-Q26).
        retry_join,
        retry_interval,
        retry_max,
        rejoin_after_leave,
        raft_protocol,
        raft_snapshot_threshold,
        raft_snapshot_interval,
        raft_trailing_logs,
        performance:
            Performance {
                raft_multiplier,
                rpc_hold_timeout,
                leave_drain_time,
            },
        limits:
            Limits {
                http_max_conns_per_client,
                https_handshake_timeout,
                http_max_request_body_size,
                rpc_handshake_timeout,
                rpc_client_timeout,
                rpc_max_conns_per_client,
                kv_max_value_size,
                txn_max_req_len,
                // unsu's own.
                restore_max_bytes: _,
                restore_max_elements: _,
            },
        session_ttl_min,
        reconnect_timeout,
        reconnect_timeout_wan,
        leave_on_terminate,
        skip_leave_on_interrupt,
        encrypt: _,
        encrypt_verify_incoming,
        encrypt_verify_outgoing,
        disable_keyring_file,
        tls:
            TlsKeys {
                // In the two others.
                defaults: _,
                internal_rpc,
                https: https_tls,
            },
        autopilot:
            Autopilot {
                cleanup_dead_servers,
                last_contact_threshold,
                max_trailing_logs,
                min_quorum,
                server_stabilization_time,
            },
        log_level,
        log,
        telemetry,
        ui,
        acl_enabled,
        acl_default_policy,
    } = config;
    let Ports {
        server: server_port,
        serf_lan: serf_lan_port,
        serf_wan: serf_wan_port,
        http: http_port,
        https: https_port,
        dns: dns_port,
        grpc,
        grpc_tls,
    } = *ports;
    let multiplier = u32::from(*raft_multiplier);
    let election = Duration::from_secs(1) * multiplier; // config.md §9.7
    let lease = Duration::from_millis(500) * multiplier; // config.md §9.7
    let advertise = advertise_addr.unwrap_or(*bind_addr);
    let allowed: Vec<_> = allow_write_http_from
        .iter()
        .map(ToString::to_string)
        .collect();
    let ttls = service_ttl
        .iter()
        .map(|(name, ttl)| (name.clone(), duration(*ttl)));
    let values = [
        ("ACLsEnabled", json!(acl_enabled)),
        (
            "ACLResolverSettings",
            json!({ "ACLsEnabled": acl_enabled, "ACLDefaultPolicy": acl_default_policy }),
        ),
        ("AdvertiseAddrLAN", json!(advertise)),
        (
            "AdvertiseAddrWAN",
            json!(advertise_addr_wan.unwrap_or(advertise)),
        ),
        ("AllowWriteHTTPFrom", json!(allowed)),
        ("AutopilotCleanupDeadServers", json!(cleanup_dead_servers)),
        (
            "AutopilotLastContactThreshold",
            duration(*last_contact_threshold),
        ),
        ("AutopilotMaxTrailingLogs", json!(max_trailing_logs)),
        ("AutopilotMinQuorum", json!(min_quorum)),
        (
            "AutopilotServerStabilizationTime",
            duration(*server_stabilization_time),
        ),
        ("BindAddr", json!(bind_addr)),
        ("Bootstrap", json!(bootstrap)),
        ("BootstrapExpect", json!(bootstrap_expect)),
        ("CheckOutputMaxSize", json!(check_output_max_size)),
        ("CheckUpdateInterval", duration(*check_update_interval)),
        ("ClientAddrs", json!(client_addr)),
        ("DisableRemoteExec", json!(disable_remote_exec)),
        ("DiscardCheckOutput", json!(discard_check_output)),
        ("ConsulRaftElectionTimeout", duration(election)),
        ("ConsulRaftHeartbeatTimeout", duration(election)),
        ("ConsulRaftLeaderLeaseTimeout", duration(lease)),
        ("DNSARecordLimit", json!(a_record_limit)),
        (
            "DNSAddrs",
            json!(
                [
                    urls("tcp", dns_addrs, dns_port),
                    urls("udp", dns_addrs, dns_port)
                ]
                .concat()
            ),
        ),
        ("DNSAllowStale", json!(allow_stale)),
        ("DNSAltDomain", json!(alt_domain)),
        ("DNSDisableCompression", json!(disable_compression)),
        ("DNSDomain", json!(domain)),
        ("DNSEnableTruncate", json!(enable_truncate)),
        ("DNSMaxStale", duration(*max_stale)),
        ("DNSNodeMetaTXT", json!(node_meta_txt)),
        ("DNSNodeTTL", duration(*node_ttl)),
        ("DNSOnlyPassing", json!(only_passing)),
        ("DNSPort", json!(dns_port)),
        ("DNSRecursorStrategy", json!(recursor_strategy.as_str())),
        ("DNSRecursorTimeout", duration(*recursor_timeout)),
        ("DNSUseCache", json!(dns_use_cache)),
        ("DNSCacheMaxAge", duration(*cache_max_age)),
        ("DNSRecursors", recursors.iter().map(recursor).collect()),
        (
            "DNSSOA",
            json!({ "Expire": expire, "Minttl": min_ttl, "Refresh": refresh, "Retry": retry }),
        ),
        ("DNSServiceTTL", ttls.collect()),
        ("DNSUDPAnswerLimit", json!(udp_answer_limit)),
        (
            "DataDir",
            json!(data_dir.as_deref().unwrap_or("".as_ref()).to_string_lossy()),
        ),
        ("Datacenter", json!(datacenter)),
        ("DevMode", json!(dev)),
        (
            "DisableHTTPUnprintableCharFilter",
            json!(disable_http_unprintable_char_filter),
        ),
        ("DisableKeyringFile", json!(disable_keyring_file)),
        ("DiscoveryMaxStale", duration(*discovery_max_stale)),
        (
            "EnableAgentTLSForChecks",
            json!(enable_agent_tls_for_checks),
        ),
        ("EnableLocalScriptChecks", json!(enable_local_script_checks)),
        ("EnableRemoteScriptChecks", json!(enable_script_checks)),
        ("EncryptKey", json!(HIDDEN)),
        ("GRPCPort", json!(grpc)),
        ("GRPCTLSPort", json!(grpc_tls)),
        ("HTTPAddrs", json!(urls("tcp", http, http_port))),
        ("HTTPBlockEndpoints", json!(block_endpoints)),
        ("HTTPMaxConnsPerClient", json!(http_max_conns_per_client)),
        ("HTTPMaxRequestBodySize", json!(http_max_request_body_size)),
        ("HTTPPort", json!(http_port)),
        ("HTTPResponseHeaders", json!(response_headers)),
        ("HTTPUseCache", json!(use_cache)),
        ("HTTPSAddrs", json!(urls("tcp", https, https_port))),
        ("HTTPSHandshakeTimeout", duration(*https_handshake_timeout)),
        ("HTTPSPort", json!(https_port)),
        ("KVMaxValueSize", json!(kv_max_value_size)),
        ("LeaveDrainTime", duration(*leave_drain_time)),
        ("LeaveOnTerm", json!(leave_on_terminate)),
        (
            "Logging",
            json!({
                "LogFilePath": log.file,
                "LogJSON": log.json,
                "LogLevel": log_level.to_uppercase(),
                "LogRotateBytes": log.rotate_bytes,
                "LogRotateDuration": duration(log.rotate_duration),
                "LogRotateMaxFiles": log.rotate_max_files,
            }),
        ),
        ("NodeMeta", json!(node_meta)),
        ("NodeName", json!(node_name)),
        ("PrimaryDatacenter", json!(datacenter)),
        ("RPCClientTimeout", duration(*rpc_client_timeout)),
        ("RPCHandshakeTimeout", duration(*rpc_handshake_timeout)),
        ("RPCHoldTimeout", duration(*rpc_hold_timeout)),
        ("RPCMaxConnsPerClient", json!(rpc_max_conns_per_client)),
        ("RaftProtocol", json!(raft_protocol)),
        (
            "RaftSnapshotInterval",
            // config.md §9.2
            duration(raft_snapshot_interval.unwrap_or(Duration::from_secs(30))),
        ),
        ("RaftSnapshotThreshold", json!(raft_snapshot_threshold)),
        ("RaftTrailingLogs", json!(raft_trailing_logs)),
        (
            "ReconnectTimeoutLAN",
            duration(reconnect_timeout.unwrap_or_default()),
        ),
        (
            "ReconnectTimeoutWAN",
            duration(reconnect_timeout_wan.unwrap_or_default()),
        ),
        ("RejoinAfterLeave", json!(rejoin_after_leave)),
        ("RetryJoinIntervalLAN", duration(*retry_interval)),
        ("RetryJoinLAN", json!(retry_join)),
        ("RetryJoinMaxAttemptsLAN", json!(retry_max)),
        (
            "SerfAdvertiseAddrLAN",
            json!(url("tcp", advertise, serf_lan_port).unwrap_or_default()),
        ),
        (
            "SerfAdvertiseAddrWAN",
            json!(
                url(
                    "tcp",
                    advertise_addr_wan.unwrap_or(advertise),
                    serf_wan_port
                )
                .unwrap_or_default()
            ),
        ),
        (
            "SerfBindAddrLAN",
            json!(url("tcp", serf_lan.unwrap_or(*bind_addr), serf_lan_port).unwrap_or_default()),
        ),
        (
            "SerfBindAddrWAN",
            json!(url("tcp", serf_wan.unwrap_or(*bind_addr), serf_wan_port).unwrap_or_default()),
        ),
        ("SerfPortLAN", json!(serf_lan_port)),
        ("SerfPortWAN", json!(serf_wan_port)),
        ("ServerMode", json!(server)),
        ("ServerPort", json!(server_port)),
        (
            "SessionTTLMin",
            duration(session_ttl_min.unwrap_or_default()),
        ),
        ("SkipLeaveOnInt", json!(skip_leave_on_interrupt)),
        (
            "StaticRuntimeConfig",
            json!({
                "EncryptVerifyIncoming": encrypt_verify_incoming,
                "EncryptVerifyOutgoing": encrypt_verify_outgoing,
            }),
        ),
        (
            "TLS",
            json!({ "InternalRPC": tls(internal_rpc), "HTTPS": tls(https_tls) }),
        ),
        (
            "Telemetry",
            json!({
                "DisableHostname": telemetry.disable_hostname,
                "PrometheusOpts": {
                    "Expiration": duration(telemetry.prometheus_retention_time),
                },
            }),
        ),
        ("TxnMaxReqLen", json!(txn_max_req_len)),
        ("UIConfig", json!({ "Enabled": ui })),
        ("UseStreamingBackend", json!(use_streaming_backend)),
    ];
    let named = values.into_iter().map(|(name, v)| (name.to_owned(), v));
    named.collect()
}

fn duration(d: Duration) -> Value {
    json!(format_go(d))
}

/// Without the port of DNS, as recorded; but with it where a scope is, which takes the long form.
fn recursor(addr: &SocketAddr) -> Value {
    if *addr == SocketAddr::new(addr.ip(), 53) {
        json!(addr.ip())
    } else {
        json!(addr)
    }
}

/// `None` for a port that is off.
fn url(net: &str, ip: IpAddr, port: i32) -> Option<String> {
    let port = u16::try_from(port).ok().filter(|port| *port > 0)?;
    Some(format!("{net}://{}", SocketAddr::new(ip, port)))
}

fn urls(net: &str, ips: &[IpAddr], port: i32) -> Vec<String> {
    let urls = ips.iter().filter_map(|ip| url(net, *ip, port));
    urls.collect()
}

fn tls(tls: &Tls) -> Value {
    let Tls {
        ca_file,
        ca_path,
        cert_file,
        key_file: _,
        verify_incoming,
        verify_outgoing,
        verify_server_hostname,
        tls_min_version,
    } = tls;
    let [ca_file, ca_path, cert_file] = [ca_file, ca_path, cert_file]
        .map(|path| path.as_deref().unwrap_or("".as_ref()).to_string_lossy());
    json!({
        "CAFile": ca_file,
        "CAPath": ca_path,
        "CertFile": cert_file,
        "KeyFile": HIDDEN,
        "TLSMinVersion": tls_min_version,
        "VerifyIncoming": verify_incoming,
        "VerifyOutgoing": verify_outgoing,
        "VerifyServerHostname": verify_server_hostname,
    })
}

#[cfg(test)]
mod tests {
    use std::mem::discriminant;
    use std::path::Path;

    use unsu_config::{Source, Sources, load};

    use super::*;

    /// The names of `got`, which `recorded` has with the same types; what differs goes to `other`.
    fn compare(recorded: &Value, got: &Value, name: &str, other: &mut Vec<String>) {
        assert_eq!(discriminant(recorded), discriminant(got), "{name}");
        match (recorded, got) {
            // The names in an empty one are the operator's.
            (Value::Object(recorded), Value::Object(got)) if !recorded.is_empty() => {
                for (key, got) in got {
                    let name = format!("{name}.{key}");
                    let recorded = recorded.get(key).unwrap_or_else(|| panic!("{name}"));
                    compare(recorded, got, &name, other);
                }
            }
            _ if recorded == got => {}
            _ => other.push(name.to_owned()),
        }
    }

    fn golden() -> Value {
        let golden = include_str!("../../../fixtures/config/golden/server.json");
        serde_json::from_str(golden).unwrap()
    }

    fn with(hcl: &str) -> Value {
        let mut sources = Sources::default();
        let least = "server = true\ndata_dir = \"/x\"\nbind_addr = \"192.0.2.1\"\n";
        let hcl = format!("{least}{hcl}");
        sources.sources.push(Source::Hcl(hcl));
        Value::Object(debug_config(&load(&sources).unwrap().config))
    }

    // req: API-009, SEC-004
    #[test]
    fn debug_config_names_every_key() {
        // `fixtures/config/golden/server.cmd`
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/config");
        let mut sources = Sources::default();
        sources
            .sources
            .push(Source::File(dir.join("cfg/server.hcl")));
        sources.flags.node = Some("n1".into());
        sources.flags.data_dir = Some("/tmp/d".into());
        sources.flags.retry_join = vec!["10.89.241.12".into(), "10.89.241.13".into()];
        // What the agent finds out by itself.
        sources.flags.advertise = Some("10.89.241.11".into());
        let config = load(&sources).unwrap().config;
        let mut other = Vec::new();
        let got = Value::Object(debug_config(&config));
        compare(&golden(), &got, "DebugConfig", &mut other);
        assert!(other.is_empty(), "{other:?}");
    }

    // req: API-009
    #[test]
    fn a_config_of_its_own_has_the_same_types() {
        let got = with(
            r#"serf_wan = "::1"
            enable_agent_tls_for_checks = true
            node_meta { rack = "r1" }
            retry_join = ["192.0.2.2"]
            reconnect_timeout = "8h"
            session_ttl_min = "11s"
            raft_snapshot_interval = "5s"
            advertise_addr_wan = "192.0.2.9"
            performance { raft_multiplier = 1 }
            ports { https = 8501 serf_lan = 9301 }
            addresses { https = "192.0.2.3 ::1" dns = "192.0.2.3 ::1" }
            http_config {
                allow_write_http_from = ["10.1.2.3/8"]
                block_endpoints = ["/v1/txn"]
                use_cache = false
                response_headers { "X-Own" = "1" }
            }
            dns_config {
                allow_stale = false
                max_stale = "1s"
                node_ttl = "5s"
                service_ttl = { "*" = "10s" }
                enable_truncate = true
                only_passing = true
                disable_compression = true
                udp_answer_limit = 5
                a_record_limit = 4
                use_cache = true
                cache_max_age = "4s"
                enable_additional_node_meta_txt = false
                soa { expire = 333 refresh = 111 retry = 222 min_ttl = 30 }
            }
            telemetry { disable_hostname = true prometheus_retention_time = "60s" }
            tls {
                internal_rpc { ca_file = "/ca.pem" verify_incoming = true }
                https { cert_file = "/c.pem" key_file = "/k.pem" }
            }"#,
        );
        compare(&golden(), &got, "DebugConfig", &mut Vec::new());
        for (pointer, want) in [
            ("/SerfAdvertiseAddrLAN", json!("tcp://192.0.2.1:9301")),
            ("/SerfAdvertiseAddrWAN", json!("tcp://192.0.2.9:8302")),
            ("/SerfBindAddrLAN", json!("tcp://192.0.2.1:9301")),
            ("/SerfBindAddrWAN", json!("tcp://[::1]:8302")),
            ("/AdvertiseAddrLAN", json!("192.0.2.1")),
            ("/AdvertiseAddrWAN", json!("192.0.2.9")),
            ("/NodeMeta/rack", json!("r1")),
            ("/ReconnectTimeoutLAN", json!("8h0m0s")),
            ("/SessionTTLMin", json!("11s")),
            ("/RaftSnapshotInterval", json!("5s")),
            ("/ConsulRaftElectionTimeout", json!("1s")),
            ("/ConsulRaftLeaderLeaseTimeout", json!("500ms")),
            (
                "/HTTPSAddrs",
                json!(["tcp://192.0.2.3:8501", "tcp://[::1]:8501"]),
            ),
            // `fixtures/config/hcl1/golden/`, two addresses: TCP before UDP
            (
                "/DNSAddrs",
                json!([
                    "tcp://192.0.2.3:8600",
                    "tcp://[::1]:8600",
                    "udp://192.0.2.3:8600",
                    "udp://[::1]:8600"
                ]),
            ),
            ("/EnableAgentTLSForChecks", json!(true)),
            ("/DNSAllowStale", json!(false)),
            ("/DNSMaxStale", json!("1s")),
            ("/DNSNodeTTL", json!("5s")),
            ("/DNSServiceTTL", json!({ "*": "10s" })),
            ("/DNSEnableTruncate", json!(true)),
            ("/DNSOnlyPassing", json!(true)),
            ("/DNSDisableCompression", json!(true)),
            ("/DNSUDPAnswerLimit", json!(5)),
            ("/DNSARecordLimit", json!(4)),
            ("/DNSUseCache", json!(true)),
            ("/DNSCacheMaxAge", json!("4s")),
            ("/DNSNodeMetaTXT", json!(false)),
            (
                "/DNSSOA",
                json!({ "Expire": 333, "Minttl": 30, "Refresh": 111, "Retry": 222 }),
            ),
            // `fixtures/api/server-agent/logs/w21-2.txt`
            ("/AllowWriteHTTPFrom", json!(["10.0.0.0/8"])),
            ("/HTTPBlockEndpoints", json!(["/v1/txn"])),
            ("/HTTPUseCache", json!(false)),
            ("/HTTPResponseHeaders/X-Own", json!("1")),
            ("/Telemetry/DisableHostname", json!(true)),
            ("/Telemetry/PrometheusOpts/Expiration", json!("1m0s")),
            ("/TLS/InternalRPC/CAFile", json!("/ca.pem")),
            ("/TLS/InternalRPC/VerifyIncoming", json!(true)),
            ("/TLS/HTTPS/CAFile", json!("")),
        ] {
            assert_eq!(got.pointer(pointer), Some(&want), "{pointer}");
        }
        let off = with("ports { dns = 0 http = -1 serf_wan = -1 }");
        assert_eq!(off["HTTPAddrs"], json!([]));
        assert_eq!(off["DNSAddrs"], json!([]));
        assert_eq!(off["SerfBindAddrWAN"], "");
        assert_eq!(off["SerfAdvertiseAddrWAN"], "");
    }

    // req: API-007, API-009
    #[test]
    fn self_has_the_advertised_gossip_addresses() {
        // `fixtures/config/golden/addr-flags.cmd`
        let golden = include_str!("../../../fixtures/config/golden/addr-flags.fields");
        let got = with(
            r#"advertise_addr = "10.1.1.1"
            advertise_addr_wan = "10.2.2.2"
            serf_lan = "127.0.0.2"
            serf_wan = "127.0.0.3"
            ports { server = 9300 serf_lan = 9301 serf_wan = 9302 }"#,
        );
        for name in [
            "SerfBindAddrLAN",
            "SerfBindAddrWAN",
            "SerfAdvertiseAddrLAN",
            "SerfAdvertiseAddrWAN",
        ] {
            let line = format!("{name} = {}", got[name]);
            assert!(golden.lines().any(|l| l == line), "{line}");
        }
    }

    // req: API-009, DNSS-003
    #[test]
    fn recursors_are_shown_as_recorded() {
        let shown = |hcl: &str| {
            ["DNSRecursors", "DNSRecursorStrategy", "DNSRecursorTimeout"]
                .map(|name| with(hcl)[name].clone())
        };
        // `fixtures/config/golden/server.json`
        assert_eq!(shown(""), [json!([]), json!("sequential"), json!("2s")]);
        // `fixtures/config/hcl1/golden/list-recursors.txt`, without the port of DNS
        let got = shown(
            r#"recursors = ["192.0.2.1", "192.0.2.2:53", "192.0.2.2:5300", "::1", "[::1]:54",
                "[fe80::1%2]:53", "[fe80::1%2]:54"]
            dns_config { recursor_strategy = "random" recursor_timeout = "500ms" }"#,
        );
        let list = json!([
            "192.0.2.1",
            "192.0.2.2",
            "192.0.2.2:5300",
            "::1",
            "[::1]:54",
            "[fe80::1%2]:53",
            "[fe80::1%2]:54"
        ]);
        assert_eq!(got, [list, json!("random"), json!("500ms")]);
    }
}
