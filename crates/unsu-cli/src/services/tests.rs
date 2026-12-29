use std::ffi::OsStr;
use std::fs;
use std::path::Path;

use super::*;
use crate::command::tests::{Ran, golden, talk, unsu};
use crate::io::Exit;
use crate::kv::tests::{Broken, ok, python, words};

/// The files of `fixtures/cli/more_f4.py`.
fn files(dir: &Path) {
    for (name, text) in [
        ("one.hcl", r#"service { name = "file" port = 1 }"#),
        (
            "full.hcl",
            r#"service {
  name = "web"
  id = "web-1"
  port = 80
  address = "10.0.0.1"
  tags = ["b", "a"]
  meta { k = "v" }
  enable_tag_override = true
  weights { passing = 5 warning = 2 }
  tagged_addresses { lan { address = "10.0.0.2" port = 81 } }
  check { ttl = "10s" status = "passing" }
  checks = [ { id = "t" tcp = "127.0.0.1:1" interval = "10s" timeout = "1s" } ]
}"#,
        ),
        (
            "two.hcl",
            "services { name = \"s1\" }\nservices { name = \"s2\" }",
        ),
        (
            "mix.json",
            r#"{"service":{"name":"s0"},"services":[{"name":"s1"},{"name":"s2"}]}"#,
        ),
        ("three.json", r#"{"service":{"name":"s3"}}"#),
        ("bad.hcl", "service { name = "),
        (
            "refused.json",
            r#"{"service":{"name":"s9","check":{"ttl":"x"}}}"#,
        ),
        (
            "refused2.json",
            r#"{"service":{"name":"s9","kind":"connect-proxy"}}"#,
        ),
        ("four.json", r#"{"service":{"name":"s4"}}"#),
        ("other.hcl", "datacenter = \"x\"\nservice { name = \"s1\" }"),
        ("unknown.hcl", r#"service { name = "s1" bogus = 1 }"#),
        ("none.hcl", r#"datacenter = "x""#),
        ("empty.json", ""),
        ("noname.json", r#"{"service":{"id":"x"}}"#),
        ("dir/a.hcl", r#"service { name = "in-a" }"#),
        ("noext", r#"{"service":{"name":"s1"}}"#),
        ("token.hcl", r#"service { name = "s1" token = "tok" }"#),
    ] {
        let path = dir.join(name);
        fs::create_dir_all(path.parent().expect("a directory")).expect("made");
        fs::write(path, text).expect("written");
    }
}

/// The recorded cases with another text on standard error, and why.
const DIFFER: &[(&str, &str, &str)] = &[
    (
        "-kind and -socket",
        "line breaks of a server are escapes",
        r"(Validation failed: 1 error occurred:\n\t* Proxy.DestinationServiceName must be",
    ),
    (
        "two files, the second does not parse",
        "a place only, as the text of a parser can quote a secret",
        "Error: failed to parse /tmp/w/bad.hcl: ",
    ),
    (
        "two files, the second has a wrong duration",
        "the file is named too",
        "* service.check.ttl: invalid duration: \"x\": time: invalid duration \"x\"",
    ),
    (
        "a file without a service",
        "Consul is silent",
        "[WARN] there is no service in these files: nothing was done",
    ),
    (
        "an empty file",
        "Consul is silent",
        "[WARN] there is no service in these files: nothing was done",
    ),
];

// req: CLI-001, CLI-003 (`fixtures/cli/more/f12-services.txt`)
#[test]
fn as_recorded() {
    let dir = tempfile::tempdir().expect("a directory");
    files(dir.path());
    let base = dir.path().to_str().expect("UTF-8");
    let more = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/more");
    let text = fs::read_to_string(format!("{more}/f12-services.txt")).expect("a recording");
    let blocks: Vec<_> = text.split("\n## ").collect();
    let (mut count, mut differ) = (0, Vec::new());
    for (at, block) in blocks.iter().enumerate() {
        let (head, rest) = block.split_once('\n').unwrap_or((block, ""));
        let Some((title, line)) = head.trim_start_matches("## ").split_once(": consul ") else {
            continue;
        };
        let requests = blocks[at + 1].split_once('\n').expect("requests").1;
        let (mut want, mut answers) = (Vec::new(), Vec::new());
        // The answer of a server can have lines of its own.
        for request in requests.split("PUT ").skip(1) {
            let (sent, got) = request.split_once(" -> ").expect("an answer");
            let (path, body) = match sent.split_once(" body='") {
                Some((path, body)) => (path, python(body.strip_suffix('\'').expect("its end"))),
                None => (sent, Vec::new()),
            };
            let body: Option<Value> = serde_json::from_slice(&body).ok();
            want.push((format!("PUT {path}"), body));
            let (status, text) = got
                .trim_end()
                .split_once(' ')
                .unwrap_or((got.trim_end(), ""));
            answers.push(Some((status.parse().expect("a status"), text.to_owned())));
        }
        let of = |stream: &str| {
            let lines = rest.lines().filter_map(|l| l.strip_prefix(stream));
            let lines = lines.collect::<Vec<_>>().join("\n");
            lines.trim_end().to_owned()
        };
        // A second `full.hcl` was recorded with `deregister`; its ID is the same.
        let args = words(&line.replace("/tmp/w/", &format!("{base}/")));
        let args: Vec<&OsStr> = args.iter().map(AsRef::as_ref).collect();
        let mut out = Vec::new();
        let ran = talk(&args, b"", &mut out, answers);
        let mut err = ran.err.replace(base, "/tmp/w").trim_end().to_owned();
        if of("stderr: ").ends_with("(usage, not kept)") {
            err = format!("{}\n(usage, not kept)", err.lines().next().expect("a line"));
        }
        let code = if ran.exit == Exit::Ok {
            "exit 0"
        } else {
            "exit 1"
        };
        let out = String::from_utf8(out).expect("UTF-8");
        let got = (code, out.trim_end().to_owned());
        assert_eq!(
            got,
            (rest.lines().next().expect("a code"), of("stdout: ")),
            "{title}"
        );
        let requests = ran.requests.into_iter();
        let requests: Vec<_> = requests
            .map(|(line, body)| (line, serde_json::from_slice(&body).ok()))
            .collect();
        assert_eq!(requests, want, "{title}");
        if let Some((name, _, text)) = DIFFER.iter().find(|(name, ..)| *name == title) {
            assert_ne!(err, of("stderr: "), "{name} does not differ");
            assert!(err.contains(text), "{name}: {err}");
            differ.push(*name);
        } else {
            assert_eq!(err, of("stderr: "), "{title}");
        }
        count += 1;
    }
    assert_eq!(count, 38);
    assert_eq!(differ, DIFFER.iter().map(|d| d.0).collect::<Vec<_>>());
}

fn services(args: &[&str], answers: Vec<Option<(u16, String)>>) -> (Ran, String) {
    let args: Vec<_> = ["services"].iter().chain(args).map(OsStr::new).collect();
    let mut out = Vec::new();
    let ran = talk(&args, b"", &mut out, answers);
    (ran, String::from_utf8(out).expect("UTF-8"))
}

// req: CLI-001, CLI-003 (`fixtures/cli/golden/services-*`)
#[test]
fn golden_cases() {
    let config = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/config");
    let unknown = "Unknown service ID \"web-1\". Ensure that the service ID is passed, not the service \
                   name.";
    for (case, answer, path, body) in [
        (
            "services-register-args",
            ok(""),
            "register",
            json!({"Name": "web", "Port": 80, "Tags": ["a", "b"], "Meta": {"k": "v"},
                   "ID": "web-1", "Address": "10.0.0.1", "Check": null, "Checks": null}),
        ),
        (
            "services-register-file",
            ok(""),
            "register",
            json!({"Name": "fweb", "Port": 81, "Tags": ["f"], "Check": null, "Checks": null,
                   "Weights": {"Passing": 1, "Warning": 1}}),
        ),
        ("services-register-missing-file", None, "", Value::Null),
        ("services-register-none", None, "", Value::Null),
        ("services-register-id-only", None, "", Value::Null),
        (
            "services-deregister-id",
            ok(""),
            "deregister/web-1",
            Value::Null,
        ),
        (
            "services-deregister-file",
            ok(""),
            "deregister/fweb",
            Value::Null,
        ),
        (
            "services-deregister-again",
            Some((404, unknown.to_owned())),
            "deregister/web-1",
            Value::Null,
        ),
        ("services-deregister-none", None, "", Value::Null),
    ] {
        let read = |what| golden(&format!("{case}.{what}"));
        let line = read("cmd").replace("/tmp/service.json", &format!("{config}/service.json"));
        let args: Vec<_> = line.split_whitespace().skip(2).collect();
        let (ran, out) = services(&args, vec![answer]);
        let code = if ran.exit == Exit::Ok { "0" } else { "1" };
        let got = (code, &*out, &*ran.err);
        assert_eq!(
            got,
            (read("code").trim(), &*read("stdout"), &*read("stderr")),
            "{case}"
        );
        let sent = ran.requests.first();
        let sent = sent.map(|(line, body)| (&**line, serde_json::from_slice(body).ok()));
        let want = format!("PUT /v1/agent/service/{path}");
        let body = Some(body).filter(|b| !b.is_null());
        assert_eq!(sent, (!path.is_empty()).then_some((&*want, body)), "{case}");
    }
}

// req: CLI-003 (ruling M7-Q19): an unsu server has no such route.
#[test]
fn an_unsu_server_does_not_take_services() {
    let body = "Invalid URL path: not a recognized HTTP API endpoint\n";
    let answer = || vec![Some((404, body.to_owned()))];
    for (args, instead) in [
        (&["register", "-name=a"][..], "/v1/catalog/register"),
        (&["deregister", "-id=a"], "/v1/catalog/deregister"),
    ] {
        let (ran, out) = services(args, answer());
        assert_eq!((ran.exit, &*out), (Exit::Error, ""));
        let want = format!(
            "unsu servers do not take services of an agent yet: ask a Consul agent, or use {instead}"
        );
        assert_eq!(ran.err.lines().nth(1), Some(&*want), "{}", ran.err);
        assert_eq!(ran.err.lines().count(), 2);
    }
}

// req: CLI-003 (rulings M7-Q12 and Q15)
#[test]
fn a_write_whose_end_nobody_sees() {
    for args in [&["register", "-name=a"][..], &["deregister", "-id=a"]] {
        let (ran, _) = services(args, vec![None]);
        let maybe = "The write may have been done: read before you write again.\n";
        assert!(ran.err.ends_with(maybe), "{}", ran.err);
    }
    let dir = tempfile::tempdir().expect("a directory");
    files(dir.path());
    let file = dir.path().join("two.hcl");
    let file = file.to_str().expect("UTF-8");
    for (word, done) in [("register", "registered"), ("deregister", "deregistered")] {
        let args = ["services", word, file].map(OsStr::new);
        let full = &mut Broken(std::io::ErrorKind::StorageFull);
        let ran = talk(&args, b"", full, vec![ok(""), ok("")]);
        assert_eq!((ran.exit, ran.requests.len()), (Exit::Error, 2));
        let want = format!("2 of 2 services were {done}");
        assert_eq!(ran.err.lines().nth(1), Some(&*want));

        // The second one fails, and nobody saw what was said of the first.
        for kind in [
            std::io::ErrorKind::StorageFull,
            std::io::ErrorKind::BrokenPipe,
        ] {
            let answers = vec![ok(""), Some((400, "no".to_owned()))];
            let ran = talk(&args, b"", &mut Broken(kind), answers);
            assert_eq!((ran.exit, ran.requests.len()), (Exit::Error, 2));
            let want = format!("1 of 2 services were {done}");
            assert!(ran.err.starts_with("Error "), "{}", ran.err);
            assert_eq!(ran.err.lines().last(), Some(&*want), "{}", ran.err);
        }
        // Who could read it is not told twice.
        let (ran, out) = services(&[word, file], vec![ok(""), Some((400, "no".to_owned()))]);
        assert!(out.ends_with(" service: s1\n"), "{out}");
        assert_eq!(ran.err.lines().count(), 1, "{}", ran.err);
    }
}

// req: CLI-003 (cli.md §6.3): a template that came out empty is a success, as in Consul, but no silent one.
#[test]
fn files_without_a_service() {
    let dir = tempfile::tempdir().expect("a directory");
    let empty = dir.path().join("empty.json");
    fs::write(&empty, "{}").expect("written");
    for word in ["register", "deregister"] {
        for path in [&*empty, dir.path()] {
            let (ran, out) = services(&[word, path.to_str().expect("UTF-8")], vec![]);
            let want = "[WARN] there is no service in these files: nothing was done\n";
            assert_eq!((ran.exit, &*out, &*ran.err), (Exit::Ok, "", want));
        }
    }
}

// req: CLI-003: a gateway, or a wrong address (`http-api.md` §4.2: the true answers are empty).
#[test]
fn the_answer_of_somebody_else_is_no_success() {
    for args in [&["register", "-name=a"][..], &["deregister", "-id=a"]] {
        let (ran, out) = services(args, vec![ok("<html>")]);
        assert_eq!((ran.exit, &*out), (Exit::Error, ""));
        assert!(ran.err.contains(NO_AGENT), "{}", ran.err);
        let maybe = "The write may have been done: read before you write again.\n";
        assert!(ran.err.ends_with(maybe), "{}", ran.err);
    }
}
/// Of `unsu-api`.
const NO_AGENT: &str = ": this is not the answer of an agent, which is empty\n";

// req: CLI-003 (ruling M7-Q19): all of them before the first request.
#[test]
fn deregister_checks_every_id_first() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.json");
    let path = file.to_str().expect("UTF-8");
    for (bad, shown) in [(r#"{"port":1}"#, "\"\""), (r#"{"name":".."}"#, "\"..\"")] {
        let text = format!(r#"{{"services":[{{"name":"a"}},{bad},{{"name":"c"}}]}}"#);
        fs::write(&file, text).expect("written");
        let (ran, out) = services(&["deregister", path], vec![ok(""), ok("")]);
        assert_eq!((ran.exit, &*out, ran.requests.len()), (Exit::Error, "", 0));
        let want = format!("{shown} cannot be used as a name\n");
        assert!(ran.err.ends_with(&want), "{}", ran.err);
    }
}

// req: CLI-003 (config.md §6): such a check belongs to the agent's config.
#[test]
fn a_check_beside_the_service_is_named() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.hcl");
    let path = file.to_str().expect("UTF-8");
    for name in ["check", "checks"] {
        let text = format!("{name} {{ name = \"top\" ttl = \"5s\" }}\nservice {{ name = \"a\" }}");
        fs::write(&file, text).expect("written");
        let (ran, out) = services(&["register", path], vec![ok("")]);
        assert_eq!((ran.exit, &*out), (Exit::Ok, "Registered service: a\n"));
        let want = format!("[WARN] {path}: `{name}` beside the services is not registered\n");
        assert_eq!(ran.err, want);
        // Nothing of the kind is to be said there.
        let (ran, _) = services(&["deregister", path], vec![ok("")]);
        assert_eq!((ran.exit, &*ran.err), (Exit::Ok, ""));
    }
}

/// The body that `text`, a file with this extension, leads to.
fn sent(extension: &str, text: &str) -> Value {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join(format!("a.{extension}"));
    fs::write(&file, text).expect("written");
    let (ran, _) = services(&["register", file.to_str().expect("UTF-8")], vec![ok("")]);
    assert_eq!(ran.exit, Exit::Ok, "{}", ran.err);
    serde_json::from_slice(&ran.requests[0].1).expect("JSON")
}

// req: CLI-003 (config.md §6: 1 and 1; over HTTP a missing one is 0, `http-api.md` §9.20)
#[test]
fn weights_are_whole() {
    let got = sent(
        "hcl",
        r#"service {
  name = "a"
  weights { warning = 3 }
  connect { sidecar_service {
    weights { passing = 2 }
    connect { sidecar_service { weights {} } }
  } }
}"#,
    );
    assert_eq!(got["Weights"], json!({"Passing": 1, "Warning": 3}));
    let sidecar = &got["Connect"]["SidecarService"];
    assert_eq!(sidecar["Weights"], json!({"Passing": 2, "Warning": 1}));
    let inner = &sidecar["Connect"]["SidecarService"];
    assert_eq!(inner["Weights"], json!({"Passing": 1, "Warning": 1}));
}

// req: CLI-003: what is free in form is sent as it stands.
#[test]
fn null_stays() {
    let got = sent(
        "json",
        r#"{"service": {"name": "a", "port": null, "tags": ["x", null], "meta": {"n": null, "k": "v"},
            "proxy": {"config": {"a": null, "b": [null, 1], "c": {"d": null}},
                      "upstreams": [{"config": {"e": null}}],
                      "envoy_extensions": [{"arguments": {"f": null}}]}},
            "datacenter": null, "retry_join": [null], "check": null}"#,
    );
    let want = json!({
        "Name": "a", "Tags": ["x", ""], "Meta": {"n": null, "k": "v"},
        "Proxy": {"Config": {"a": null, "b": [null, 1], "c": {"d": null}},
                  "Upstreams": [{"Config": {"e": null}}],
                  "EnvoyExtensions": [{"Arguments": {"f": null}}]},
        "Weights": {"Passing": 1, "Warning": 1}, "Check": null, "Checks": null,
    });
    assert_eq!(got, want);
    // What has a form of its own cannot hold one.
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.json");
    for (field, at) in [
        (
            r#""tagged_addresses":{"lan":null}"#,
            "service.tagged_addresses.lan",
        ),
        (r#""check":{"header":{"X":null}}"#, "service.check.header.X"),
        (r#""checks":[null]"#, "service.checks[0]"),
    ] {
        fs::write(&file, format!(r#"{{"service":{{"name":"a",{field}}}}}"#)).expect("written");
        let path = file.to_str().expect("UTF-8");
        let (exit, _, err) = unsu(&["services", "register", path]);
        assert!(exit == Exit::Error && err.contains(at), "{err}");
    }
}

// req: CLI-001 (rulings M7-Q8 and Q19): refused before anything is sent.
#[test]
fn what_would_be_lost_is_refused() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.json");
    let path = file.to_str().expect("UTF-8");
    for (args, want) in [
        (
            &["register", "-port=1", path][..],
            "arguments or -id, not both",
        ),
        (
            &["register", "-name=a", "-namespace=x"],
            "-namespace needs Consul Enterprise",
        ),
        (
            &["deregister", "-id=a", "-partition=x"],
            "-partition needs Consul Enterprise",
        ),
        (
            &["register", "-name=a", "-port=x"],
            "invalid value \"x\" for flag -port: parse error",
        ),
        (
            &["register", "-name=a", "-tagged-address=lan=[::1]"],
            "address [::1]: missing port in address",
        ),
    ] {
        fs::write(&file, "{}").expect("written");
        let (ran, out) = services(args, vec![]);
        assert_eq!((ran.exit, &*out, ran.requests.len()), (Exit::Error, "", 0));
        assert!(ran.err.contains(want), "{}", ran.err);
    }
    for (service, want) in [
        (
            r#"{"name":"a","prot":80}"#,
            "invalid config key service.prot",
        ),
        (
            r#"{"name":"a","namespace":"x"}"#,
            "service.namespace needs Consul Enterprise",
        ),
        (
            r#"{"name":"a","port":"80"}"#,
            "'service.port' expected type 'int'",
        ),
        (r#"{"name":"a","ID":"b","id":"c"}"#, "is there twice"),
        (
            r#"{"name":"a","proxy":{"upstreams":[{"local_bind_prot":1}]}}"#,
            "service.proxy.upstreams[0].local_bind_prot",
        ),
        (
            r#"{"name":"a","tagged_addresses":{"lan":{"prot":1}}}"#,
            "service.tagged_addresses.lan.prot",
        ),
        (
            r#"{"name":"a","kind":"connect-proxy","socket_path":"/s"}"#,
            "Error: service \"a\": 1 error occurred:\n\t* Proxy.DestinationServiceName must be",
        ),
        (
            r#"{"name":"a","kind":"connect-proxy","port":0,"proxy":{"destination_service_name":"b"}}"#,
            "1 error occurred:\n\t* Port or SocketPath must be set for a connect-proxy\n",
        ),
        (r#"{"name":"a","bad\nError":1}"#, "service.bad\\nError"),
        (
            r#"{"name":"a","check":{"header":{"X":"1"}}}"#,
            "'service.check.header.X' source data must be an array or slice, got string",
        ),
    ] {
        fs::write(&file, format!("{{\"service\":{service}}}")).expect("written");
        let (exit, _, err) = unsu(&["services", "register", path]);
        assert_eq!(exit, Exit::Error);
        assert!(err.contains(want), "{service}: {err}");
    }
}

// req: CLI-003 (config.md §6, http-api.md §9.20)
#[test]
fn a_file_keeps_what_it_says() {
    let dir = tempfile::tempdir().expect("a directory");
    let file = dir.path().join("a.hcl");
    let text = r#"service {
  name = "web"
  namespace = ""
  kind = "connect-proxy"
  ports = [ { name = "a" port = 1 default = true } ]
  proxy {
    destination_service_name = "db"
    config { any_name = { b = [1.5, true] } }
    upstreams { destination_name = "x" local_bind_port = 9 }
    expose { paths = [ { path = "/h" local_path_port = 2 } ] }
  }
  connect { sidecar_service { port = 3 } }
  check { http = "http://x" header { X-A = ["1", "2"] } args = ["a"] tls_skip_verify = true }
}"#;
    fs::write(&file, text).expect("written");
    let args = ["register", file.to_str().expect("UTF-8")];
    let (ran, _) = services(&args, vec![ok("")]);
    assert_eq!(ran.exit, Exit::Ok, "{}", ran.err);
    let got: Value = serde_json::from_slice(&ran.requests[0].1).expect("JSON");
    let want = json!({
        "Name": "web", "Kind": "connect-proxy", "Ports": [{"Name": "a", "Port": 1, "Default": true}],
        "Proxy": {
            "DestinationServiceName": "db",
            "Config": {"any_name": {"b": [1.5, true]}},
            "Upstreams": [{"DestinationName": "x", "LocalBindPort": 9}],
            "Expose": {"Paths": [{"Path": "/h", "LocalPathPort": 2}]},
        },
        "Connect": {"SidecarService": {"Port": 3}},
        "Weights": {"Passing": 1, "Warning": 1},
        "Check": null,
        "Checks": [{"HTTP": "http://x", "Header": {"X-A": ["1", "2"]}, "ScriptArgs": ["a"],
                    "TLSSkipVerify": true}],
    });
    assert_eq!(got, want);
}
