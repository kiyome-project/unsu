//! Every case of `fixtures/config/hcl1/` (config.md §3.1, §3.2) against its golden.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};

use kiyome_gotypes::duration::format_go;
use serde_json::{Value, json};

use crate::tree::{Map, Node};
use crate::{Config, Definition, Dns, Flags, InFile, Source, Sources, WatchInFile, config, merged};

/// Recorded fields that say nothing about the file which another field does not say.
const NOT_READ: [&str; 9] = [
    // Follow `datacenter`.
    "ACLResolverSettings.Datacenter",
    "PrimaryDatacenter",
    // Follow `ports` and `client_addr`.
    "GRPCAddrs",
    "GRPCTLSAddrs",
    // Follow `tls_min_version`.
    "TLS.GRPC.ECDHCurves",
    "TLS.HTTPS.ECDHCurves",
    "TLS.InternalRPC.ECDHCurves",
    // Follow `telemetry.metrics_prefix`.
    "Telemetry.BlockedPrefixes",
    "Telemetry.PrometheusOpts.Name",
];

/// What unsu does with a case where it differs from Consul.
enum Unsu {
    Refused,
    /// Read without a look at the part that Consul refuses.
    Accepted,
    /// Read as these fields, a JSON object in the form of [`fields`].
    Fields(&'static str),
}
use Unsu::{Accepted, Fields, Refused};

/// The cases where unsu differs on purpose, by reason. Each must differ.
const DIFFERENT: &[(&str, Unsu, &[&str])] = &[
    (
        "Q121: HCL that starts with `{` is strict JSON, without `null` and repeated names",
        Refused,
        &[
            "braces-close-twice",
            "braces-comma-list-last",
            "braces-no-colon",
            "braces-no-comma-list",
            "braces-no-comma-nested",
            "braces-no-value",
            "braces-scalar-dup",
            "braces-second-object",
            "braces-string-a",
            "braces-string-x",
            "braces-text-after-illegal",
            "braces-unclosed",
            "braces-zero-first-float",
            "file-braces-json-lines",
            "file-json-no-comma",
            "file-json-text-after",
            "form-json-text-list",
        ],
    ),
    (
        "The same: a surrogate pair is JSON, although Consul refuses it there",
        Fields(r#"{"Logging.SyslogFacility": "\ud83d\ude00"}"#),
        &["braces-string-surrogate"],
    ),
    (
        "The same: `\\/` is JSON, although Consul refuses it there",
        Fields(r#"{"Logging.SyslogFacility": "a/b\u00e9"}"#),
        &["file-json-escape"],
    ),
    (
        "Q121: nothing after the last `=` of a file",
        Refused,
        &["form-no-value", "form-no-value-dup", "form-no-value-last"],
    ),
    (
        "Q121: two scalars of another kind",
        Refused,
        &[
            "mixed-float-int",
            "mixed-int-number-string",
            "mixed-string-int",
            "opaque-dup-int-string",
            "opaque-dup-string-hex",
            "opaque-dup-string-int",
        ],
    ),
    (
        "Q121: a fraction or an overflow for an integer key",
        Refused,
        &[
            "braces-float",
            "form-float-fraction",
            "json-float-fraction",
            "json-num-int64-over",
            "num-int-dot-first",
            "num-int-exp-minus",
            "num-int-float-over-int",
            "num-int-negative-float",
            "num-int-zero-9-float",
            "num-int-zero-dot",
            "num-int-zero-float",
        ],
    ),
    (
        "Q121: the depth limit, 64 and in JSON 128. Consul refuses the name",
        Refused,
        &[
            "braces-nested-lists",
            "json-nest-lists-9999",
            "nest-blocks-100",
            "nest-blocks-10000",
            "nest-lists-100",
            "nest-lists-10000",
            "nest-objects-100",
            "nest-objects-10000",
        ],
    ),
    (
        "Keys that unsu does not know",
        Refused,
        &["list-start-join", "list-start-join-once"],
    ),
    (
        "A key without an effect yet, whose value is not kept",
        Accepted,
        &["twice-config-entries-bootstrap"],
    ),
    (
        "Own: a block with and without a label gives two objects, which no key that unsu reads takes",
        Accepted,
        &["opaque-label-then-plain", "opaque-plain-then-label"],
    ),
    (
        "Own: in `proxy.config` a list of one stays a list, and an object an object",
        Fields(
            r#"{"Services": {"kind": "connect-proxy", "name": "a", "port": 1001, "proxy": {"destinationservicename": "b", "config": {"a": [1], "b": [], "c": [[1], 2], "d": [{"a": 1}, {"b": 2}], "e": [{"a": 1}, {"b": 2}], "f": [{"a": 1}, {}]}}}}"#,
        ),
        &["opaque-dup-lists"],
    ),
    (
        "The same",
        Fields(
            r#"{"Services": {"kind": "connect-proxy", "name": "a", "port": 1001, "proxy": {"destinationservicename": "b", "config": {"a": [{"x": 1}, {"y": 2}, {"z": 3}], "b": [{"l": {"x": 1}}, {"l": {"y": 2}}]}}}}"#,
        ),
        &["opaque-dup-three"],
    ),
    (
        "The same",
        Fields(
            r#"{"Services": {"kind": "connect-proxy", "name": "a", "port": 1001, "proxy": {"destinationservicename": "b", "config": {"a": [{"l": {"x": 1}}, {"m": {"x": 2}}], "b": 1}}}}"#,
        ),
        &["opaque-label-same-name"],
    ),
    (
        "The same",
        Fields(
            r#"{"Services": {"kind": "connect-proxy", "name": "a", "port": 1001, "proxy": {"destinationservicename": "b", "config": {"a": [], "b": [1], "c": ["x"], "d": [[1]], "e": [[]], "f": [{"a": 1}], "g": [{}], "h": [[{"a": 1}]], "i": [{"a": 1}, 5]}}}}"#,
        ),
        &["opaque-lists"],
    ),
    (
        "The same",
        Fields(
            r#"{"Services": {"kind": "connect-proxy", "name": "a", "port": 1001, "proxy": {"destinationservicename": "b", "config": {"a": {}, "b": {}, "c": {"d": {"e": 1}}, "f": {"g": {"h": 1}}, "i": {"j": {"k": {"l": 1}}}, "m": [{"n": {"o": 1}}, {"p": {"q": 1}}]}}}}"#,
        ),
        &["opaque-objects"],
    ),
    (
        "Own: a negative count of logs is out of range",
        Refused,
        &[
            "braces-minus",
            "file-json-true",
            "form-minus",
            "num-int-int64-min",
            "num-int-minus-hex",
            "num-int-minus-octal",
        ],
    ),
    (
        "Own: a negative `session_ttl_min` counts as unset",
        Fields("{}"),
        &["dur-string-negative"],
    ),
    (
        "Own: an escape for a byte above 0x7f is refused, as §3.2 leaves its value open",
        Refused,
        &["str-esc-octal-high", "str-esc-x-high"],
    ),
    (
        "Own: a JSON file with a byte that is not UTF-8 or half a surrogate pair is refused; Consul reads U+FFFD",
        Refused,
        &["json-string-escapes-all", "json-string-invalid-utf8"],
    ),
    (
        "Own: an integer in a JSON file is exact, not rounded to a float",
        Fields(r#"{"RaftTrailingLogs": 9007199254740993}"#),
        &["json-num-large-int"],
    ),
];

/// The cases whose error names another position, by reason. Each must differ.
const ELSEWHERE: &[(&str, &[&str])] = &[
    (
        "Consul counts one column or more behind a text that ends without a line end",
        &[
            "dur-bare",
            "form-name-only",
            "lst-comment-swallow",
            "num-int-binary",
            "num-int-octal-o",
            "num-int-suffix",
            "num-int-underscore",
            "obj-unclosed",
            "obj-unclosed-attr",
        ],
    ),
    (
        "Consul reads on behind an unclosed string and may name a later place",
        &[
            "file-crlf-string",
            "hd-quoted-delimiter",
            "name-quoted-newline",
            "pos-two-unclosed",
            "pos-unclosed-and-illegal",
            "str-newline",
            "str-nul",
        ],
    ),
    (
        "Consul names the end of the heredoc or number, unsu the character or the start",
        &["hd-private-use", "num-int-zero-9-digits"],
    ),
    (
        "Consul names the first element of the second value, unsu the value",
        &["mixed-object-list", "opaque-dup-object-list"],
    ),
    (
        "unsu stops at the first error of any kind",
        &["pos-mixed-and-syntax"],
    ),
    (
        "A file that is not UTF-8 is refused before it is read as HCL",
        &[
            "cmt-block-invalid-utf8",
            "cmt-invalid-utf8",
            "file-invalid-utf8",
            "file-utf16",
            "hd-dash-invalid-utf8",
            "hd-invalid-utf8",
            "str-invalid-utf8",
        ],
    ),
];

/// One start of the agent as recorded: how it ended and its output.
struct Run {
    title: String,
    status: String,
    lines: Vec<String>,
}

fn runs(golden: &str) -> Vec<Run> {
    golden
        .split("## ")
        .skip(1)
        .map(|part| {
            let mut lines = part.lines().map(str::to_owned);
            Run {
                title: lines.next().unwrap(),
                status: lines.next().unwrap(),
                lines: lines.collect(),
            }
        })
        .collect()
}

/// The recorder's command line with `sources` (`start` in `record.sh`).
fn load_all(sources: Vec<Source>) -> Result<BTreeMap<String, Value>, String> {
    let s = Sources {
        flags: Flags {
            server: Some(true),
            bootstrap: Some(true),
            bind: Some("127.0.0.1".to_owned()),
            data_dir: Some("/tmp/d".to_owned()),
            node: Some("n1".to_owned()),
            node_id: Some("00000000-0000-4000-8000-0000000000a1".to_owned()),
            ..Flags::default()
        },
        sources,
        ..Sources::default()
    };
    let (tree, mut report) = merged(&s).map_err(|e| e.to_string())?;
    // Without the check of `load` for headers (M5-Q19): Consul takes the names of these cases,
    // which are there to test how HCL reads a name.
    let config = config::build(tree.clone(), false, &mut report.warnings);
    Ok(fields(
        &config.map_err(|e| e.to_string())?,
        &tree,
        (&report.definitions, &report.watches),
    ))
}

/// As [`load_all`], but the fields alone that differ from `base`.
fn load(
    sources: Vec<Source>,
    base: &BTreeMap<String, Value>,
) -> Result<BTreeMap<String, Value>, String> {
    let mut fields = load_all(sources)?;
    fields.retain(|k, v| base.get(k) != Some(v));
    Ok(fields)
}

fn at<'a>(tree: &'a Map, path: &str) -> Option<&'a Node> {
    let mut parts = path.split('.');
    let mut node = tree.get(parts.next()?)?;
    for part in parts {
        let Node::Map(m) = node else { return None };
        node = m.get(part)?;
    }
    Some(node)
}

/// `node`, which is no map, as the recorder writes a value.
fn value(node: &Node) -> Value {
    match node {
        Node::Int(i) => json!(i),
        // JSON does not tell 5 from 5.0.
        Node::Float(f) => (f.to_string().parse::<i64>()).map_or_else(|_| json!(f), |i| json!(i)),
        Node::Str(s) => json!(s.as_str()),
        Node::List(items) => items.iter().map(value).collect(),
        _ => panic!("{}", node.go_type()),
    }
}

/// A service or check, recorded or read, in one form: names in lower case without `_`, without
/// Consul's defaults and what is zero, and a list of one as its element. `config` has no schema and
/// stays.
fn plain(v: Value) -> Value {
    match v {
        Value::Object(o) => o
            .into_iter()
            .map(|(k, v)| (k.to_lowercase().replace('_', ""), v))
            .filter(|(k, _)| !["weights", "outputmaxsize", "destinationtype"].contains(&&**k))
            .map(|(k, v)| match v {
                v if k == "config" => (k, whole(v)),
                Value::Number(ns) if k == "ttl" => {
                    let ttl = std::time::Duration::from_nanos(ns.as_u64().unwrap());
                    (k, json!(format_go(ttl)))
                }
                v => (k, plain(v)),
            })
            .filter(|(_, v)| {
                let zero = [
                    json!(null),
                    json!(""),
                    json!("0s"),
                    json!(0),
                    json!(false),
                    json!([]),
                    json!({}),
                ];
                !zero.contains(v)
            })
            .collect(),
        Value::Array(mut a) if a.len() == 1 => plain(a.remove(0)),
        Value::Array(a) => a.into_iter().map(plain).collect(),
        v => v,
    }
}

/// JSON does not tell 5 from 5.0.
fn whole(v: Value) -> Value {
    match v {
        Value::Object(o) => o.into_iter().map(|(k, v)| (k, whole(v))).collect(),
        Value::Array(a) => a.into_iter().map(whole).collect(),
        Value::Number(n) if n.is_f64() => {
            let int = n.as_f64().unwrap().to_string().parse::<i64>();
            int.map_or(Value::Number(n), |i| json!(i))
        }
        v => v,
    }
}

/// The recorded fields that unsu can name, from the config and the checked tree.
#[allow(clippy::too_many_lines)]
fn fields(
    c: &Config,
    tree: &Map,
    (definitions, watches): (&[InFile], &[WatchInFile]),
) -> BTreeMap<String, Value> {
    let mut f = BTreeMap::new();
    let mut set = |name: &str, v: Value| f.insert(name.to_owned(), v);
    set("Datacenter", json!(c.datacenter));
    set("RaftTrailingLogs", json!(c.raft_trailing_logs));
    set("RetryJoinLAN", json!(c.retry_join));
    set("ClientAddrs", json!(c.client_addr));
    set("DNSPort", json!(c.ports.dns));
    set("GRPCPort", json!(c.ports.grpc));
    let url = |ip: &IpAddr| {
        let port = u16::try_from(c.ports.http).unwrap();
        format!("tcp://{}", SocketAddr::new(*ip, port))
    };
    set("HTTPAddrs", c.addresses.http.iter().map(url).collect());
    let dns = ["tcp", "udp"].into_iter().flat_map(|net| {
        let port = u16::try_from(c.ports.dns).unwrap();
        let url = move |ip: &IpAddr| json!(format!("{net}://{}", SocketAddr::new(*ip, port)));
        c.addresses.dns.iter().map(url)
    });
    set("DNSAddrs", dns.collect());
    let Dns {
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
        soa,
        recursors,
        recursor_strategy,
        recursor_timeout,
        use_cache,
        cache_max_age,
    } = &c.dns;
    // As written: no recorded case has a port.
    set(
        "DNSRecursors",
        recursors.iter().map(|r| json!(r.ip())).collect(),
    );
    set("DNSRecursorStrategy", json!(recursor_strategy.as_str()));
    set("DNSRecursorTimeout", json!(format_go(*recursor_timeout)));
    set("DNSUseCache", json!(use_cache));
    set("DNSCacheMaxAge", json!(format_go(*cache_max_age)));
    set("DNSAllowStale", json!(allow_stale));
    set("DNSMaxStale", json!(format_go(*max_stale)));
    set("DNSNodeTTL", json!(format_go(*node_ttl)));
    let ttls = service_ttl
        .iter()
        .map(|(k, v)| (k.clone(), json!(format_go(*v))));
    set("DNSServiceTTL", ttls.collect());
    set("DNSEnableTruncate", json!(enable_truncate));
    set("DNSOnlyPassing", json!(only_passing));
    set("DNSDisableCompression", json!(disable_compression));
    set("DNSUDPAnswerLimit", json!(udp_answer_limit));
    set("DNSARecordLimit", json!(a_record_limit));
    set("DNSNodeMetaTXT", json!(node_meta_txt));
    set(
        "DNSSOA",
        json!({
            "Expire": soa.expire,
            "Minttl": soa.min_ttl,
            "Refresh": soa.refresh,
            "Retry": soa.retry,
        }),
    );
    set("HTTPPort", json!(c.ports.http));
    set("HTTPSPort", json!(c.ports.https));
    set(
        "HTTPMaxConnsPerClient",
        json!(c.limits.http_max_conns_per_client),
    );
    set(
        "HTTPSHandshakeTimeout",
        json!(format_go(c.limits.https_handshake_timeout)),
    );
    set(
        "DisableHTTPUnprintableCharFilter",
        json!(c.disable_http_unprintable_char_filter),
    );
    set("DiscoveryMaxStale", json!(format_go(c.discovery_max_stale)));
    set("UseStreamingBackend", json!(c.use_streaming_backend));
    set("LeaveOnTerm", json!(c.leave_on_terminate));
    set(
        "RPCMaxConnsPerClient",
        json!(c.limits.rpc_max_conns_per_client),
    );
    set(
        "SessionTTLMin",
        json!(format_go(c.session_ttl_min.unwrap_or_default())),
    );
    set(
        "TLS.InternalRPC.TLSMinVersion",
        json!(c.tls.internal_rpc.tls_min_version),
    );
    set(
        "TLS.HTTPS.TLSMinVersion",
        json!(c.tls.https.tls_min_version),
    );
    for (k, v) in &c.node_meta {
        set(&format!("NodeMeta.{k}"), json!(v));
    }
    for (name, node) in [
        ("Logging.SyslogFacility", at(tree, "syslog_facility")),
        ("RPCRateLimit", at(tree, "limits.rpc_rate")),
        ("SerfAllowedCIDRsLAN", at(tree, "serf_lan_allowed_cidrs")),
        (
            "Telemetry.MetricsPrefix",
            at(tree, "telemetry.metrics_prefix"),
        ),
        (
            "TLS.GRPC.TLSMinVersion",
            at(tree, "tls.grpc.tls_min_version").or(at(tree, "tls.defaults.tls_min_version")),
        ),
        (
            "AutoConfig.Authorizer.AuthMethod.Config.BoundIssuer",
            at(tree, "auto_config.authorization.static.bound_issuer"),
        ),
        (
            "ConnectCAConfig.LeafCertTTL",
            at(tree, "connect.ca_config.leaf_cert_ttl"),
        ),
        (
            "ConnectCAConfig.CSRMaxPerSecond",
            at(tree, "connect.ca_config.csr_max_per_second"),
        ),
    ] {
        // A negative rate is no limit, as without the key.
        if let Some(node) = node
            && !matches!(node, Node::Float(f) if *f < 0.0)
        {
            set(name, value(node));
        }
    }
    for (k, v) in &c.http_config.response_headers {
        // As the recorder prints NUL.
        let k = k.replace('\0', "\\x00");
        set(&format!("HTTPResponseHeaders.{k}"), json!(v));
    }
    if let Some(Node::List(l)) = at(tree, "telemetry.prefix_filter") {
        let allowed = l.iter().filter_map(|n| match n {
            Node::Str(s) => s.strip_prefix('+').map(|s| json!(s)),
            _ => None,
        });
        set("Telemetry.AllowedPrefixes", allowed.collect());
    }
    if !watches.is_empty() {
        set("Watches", watches.iter().map(|_| json!({})).collect());
    }
    let (mut services, mut checks) = (Vec::new(), Vec::new());
    for d in definitions {
        match &d.def {
            Definition::Service(s) => services.push(json!(s)),
            Definition::Check(c) => checks.push(json!(c.check)),
        }
    }
    for (name, all) in [("Services", services), ("Checks", checks)] {
        if !all.is_empty() {
            set(name, plain(json!(all)));
        }
    }
    f
}

/// How `got` differs from what Consul did, if it does; and whether only the position does.
fn difference(
    run: &Run,
    got: &Result<BTreeMap<String, Value>, String>,
    unread: &mut BTreeSet<String>,
) -> Option<(String, bool)> {
    match (run.status.as_str(), got) {
        ("running", Err(e)) => Some((format!("refused: {e}"), false)),
        ("running", Ok(got)) => {
            let mut want = BTreeMap::new();
            for line in &run.lines {
                let Some((name, v)) = line.split_once(" = ") else {
                    continue; // a warning
                };
                if NOT_READ.contains(&name) {
                    unread.insert(name.to_owned());
                } else if v != "absent" {
                    let v = serde_json::from_str(v).unwrap();
                    let services = ["Services", "Checks"].contains(&name);
                    want.insert(name.to_owned(), if services { plain(v) } else { v });
                }
            }
            (*got != want).then(|| (format!("got {got:?}, want {want:?}"), false))
        }
        (_, Ok(_)) => Some(("accepted".to_owned(), false)),
        (_, Err(e)) => {
            let text = run.lines.join("\n");
            if text.contains("invalid config key") && !text.contains(e.trim_end()) {
                return Some((format!("{e:?}, want {text}"), false));
            }
            let (_, position) = text.split_once(": At ")?;
            let (line, rest) = position.split_once(':')?;
            let (column, _) = rest.split_once(':')?;
            line.parse::<u32>().ok()?; // `At -` has no position
            (!e.ends_with(&format!(" at line {line}, column {column}")))
                .then(|| (format!("{e:?}, want {line}:{column}"), true))
        }
    }
}

/// `found` against the cases of a table: one missing in it, and one that is not needed.
fn compare(found: &BTreeMap<String, String>, known: BTreeSet<&str>, problems: &mut String) {
    for (case, how) in found {
        if !known.contains(case.as_str()) {
            problems.extend([case, ": ", how, "\n"]);
        }
    }
    for case in known {
        if !found.contains_key(case) {
            problems.extend([case, ": in the table, but it agrees\n"]);
        }
    }
}

/// `names` as unsu reads `cfg/server.hcl`, against `golden/server.json`.
fn agree_with_the_recorded_server(names: &[&str]) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/config");
    // The file has `bootstrap_expect`, which `-bootstrap` excludes.
    let alone = Source::Hcl("bootstrap = false".to_owned());
    let got = load_all(vec![Source::File(dir.join("cfg/server.hcl")), alone]).unwrap();
    let golden = std::fs::read_to_string(dir.join("golden/server.json")).unwrap();
    let golden: Value = serde_json::from_str(&golden).unwrap();
    for name in names {
        assert_eq!(got[*name], golden[*name], "{name}");
    }
}

// req: AGT-001
#[test]
fn http_settings_agree_with_the_recorded_server() {
    agree_with_the_recorded_server(&[
        "HTTPAddrs",
        "HTTPPort",
        "HTTPSPort",
        "HTTPMaxConnsPerClient",
        "HTTPSHandshakeTimeout",
        "DisableHTTPUnprintableCharFilter",
        "DiscoveryMaxStale",
    ]);
}

// req: DNS-003, DNS-006
#[test]
fn dns_defaults_are_the_recorded_ones() {
    agree_with_the_recorded_server(&[
        "DNSAllowStale",
        "DNSMaxStale",
        "DNSNodeTTL",
        "DNSServiceTTL",
        "DNSEnableTruncate",
        "DNSOnlyPassing",
        "DNSDisableCompression",
        "DNSUDPAnswerLimit",
        "DNSARecordLimit",
        "DNSNodeMetaTXT",
        "DNSSOA",
        "DNSAddrs",
        "DNSRecursors",
        "DNSRecursorStrategy",
        "DNSRecursorTimeout",
    ]);
}

// req: AGT-001
#[test]
fn every_recorded_case_agrees() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/config/hcl1");
    let base = load_all(Vec::new()).unwrap();
    let (mut different, mut elsewhere) = (BTreeMap::new(), BTreeMap::new());
    let mut unread = BTreeSet::new();
    let mut problems = String::new();
    let mut cases = 0;
    for entry in std::fs::read_dir(dir.join("golden")).unwrap() {
        let golden = entry.unwrap().path();
        let case = golden.file_stem().unwrap().to_str().unwrap();
        cases += 1;
        let files: Vec<PathBuf> = [".hcl", ".json", "/1.hcl", "/2.hcl"]
            .iter()
            .map(|end| dir.join(format!("cfg/{case}{end}")))
            .filter(|p| p.is_file())
            .collect();
        assert!(!files.is_empty(), "{case}");
        for run in runs(&std::fs::read_to_string(&golden).unwrap()) {
            let sources = match run.title.as_str() {
                // The agent has the same verdict and text (§3.1).
                "validate" => continue,
                "agent, file" => files.iter().cloned().map(Source::File).collect(),
                "agent, -hcl" => {
                    let texts = files.iter().map(|p| std::fs::read_to_string(p).ok());
                    // `Source::Hcl` cannot hold bytes that are not UTF-8.
                    let Some(texts) = texts.collect::<Option<Vec<_>>>() else {
                        continue;
                    };
                    let text = |t: String| Source::Hcl(t.trim_end_matches('\n').to_owned());
                    texts.into_iter().map(text).collect()
                }
                other => panic!("{case}: {other}"),
            };
            let got = load(sources, &base);
            if let Some((_, unsu, _)) = DIFFERENT.iter().find(|(.., c)| c.contains(&case)) {
                let as_stated = match (unsu, &got) {
                    (Refused, Err(_)) | (Accepted, Ok(_)) => true,
                    (Fields(f), Ok(got)) => {
                        *got == serde_json::from_str::<BTreeMap<_, _>>(f).unwrap()
                    }
                    _ => false,
                };
                if !as_stated {
                    let got = format!("{got:?}");
                    problems.extend([case, ": the table states another outcome than ", &got, "\n"]);
                }
            }
            if let Some((how, position)) = difference(&run, &got, &mut unread) {
                let list = if position {
                    &mut elsewhere
                } else {
                    &mut different
                };
                list.insert(case.to_owned(), format!("{}: {how}", run.title));
            }
        }
    }
    assert_eq!(cases, 872);
    let known = DIFFERENT.iter().flat_map(|(.., cases)| *cases).copied();
    compare(&different, known.collect(), &mut problems);
    problems += "-- positions\n";
    let known = ELSEWHERE.iter().flat_map(|(_, cases)| *cases).copied();
    compare(&elsewhere, known.collect(), &mut problems);
    assert_eq!(problems, "-- positions\n", "{problems}");
    assert_eq!(unread, NOT_READ.map(str::to_owned).into());
}
