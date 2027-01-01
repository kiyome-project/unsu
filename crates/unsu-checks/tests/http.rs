//! HTTP checks against the recording (`checks.md` §3, §4), over a network in memory.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

use common::{
    Fake, Output, Pki, Port, Request, Row, S, Step, T, answer, plan, recorded, run, runner,
    runner_with, send, without,
};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::{Value, json};
use tokio::time::Instant;
use unsu_checks::{Connector, Plan, Status, TlsFiles};

const MS: Duration = Duration::from_millis(1);

/// 8000 bytes that say where they are.
fn big() -> String {
    (0..1000)
        .flat_map(|i| [format!("{i:07}"), "\n".to_owned()])
        .collect()
}

/// What `c1.py` lets the target answer to its request number `n` for `name`.
fn c1(name: &str, n: usize) -> Vec<Step> {
    let ok = |body: &str| vec![answer("200 OK", body, "")];
    let found = |to: &str| vec![answer("302 Found", "", &format!("Location: {to}\r\n"))];
    let head = |length: usize, rest: &str| {
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n{rest}");
        send(&head)
    };
    let code = |code: &str| {
        let has_none = ["204", "304"].contains(&&code[..3]);
        vec![answer(code, if has_none { "" } else { "body\n" }, "")]
    };
    let turns = [
        ok("one"),
        vec![answer("500 Internal Server Error", "two", "")],
        ok("three"),
        vec![Step::Close],
        ok("five"),
    ];
    match name {
        "code-200" => code("200 OK"),
        "code-201" => code("201 Created"),
        "code-204" => code("204 No Content"),
        "code-206" => code("206 Partial Content"),
        "code-300" => code("300 Multiple Choices"),
        "code-302" => code("302 Found"),
        "code-304" => code("304 Not Modified"),
        "code-400" => code("400 Bad Request"),
        "code-401" => code("401 Unauthorized"),
        "code-404" => code("404 Not Found"),
        "code-418" => code("418 Teapot"),
        "code-428" => code("428 Precondition Required"),
        "code-429" => code("429 Too Many Requests"),
        "code-500" => code("500 Internal Server Error"),
        "code-503" => code("503 Service Unavailable"),
        // 299, 430, 499, 600, 99
        _ if name.starts_with("code-") => code(&format!("{} Odd", &name[5..])),
        "empty" => ok(""),
        "no-reason" => vec![answer("200 ", "x", "")],
        "own-reason" => vec![answer("200 Fine by me", "x", "")],
        "big" | "output-max-10" | "output-max-0" => ok(&big()),
        "output-max-9000" => ok(&big().repeat(2)),
        "big-500" => vec![answer("500 Internal Server Error", &big(), "")],
        "exact-4096" => ok(&big()[..4096]),
        "one-more-4097" => ok(&big()[..4097]),
        "umlauts" => ok(&format!("x{}", "\u{e4}".repeat(4000))),
        "bytes" => vec![head(5, ""), Step::Send(b"a\xff\x00\xfeb".to_vec())],
        "chunked" => vec![send(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n",
        )],
        "gzip" => vec![answer("200 OK", "abcd", "Content-Encoding: gzip\r\n")],
        "late-1" => [vec![Step::Wait(S)], ok("late")].concat(),
        "late-3" => [vec![Step::Wait(3 * S)], ok("late")].concat(),
        "silent" => vec![Step::Wait(600 * S)],
        "head-then-silent" => vec![head(100, "start"), Step::Wait(600 * S)],
        "drip" => {
            let drop = [send("ab"), Step::Wait(300 * MS)];
            [vec![head(40, "")], vec![drop; 20].concat()].concat()
        }
        "cut" => vec![head(100, "only this"), Step::Close],
        "closes" => vec![Step::Close],
        "resets" => vec![Step::Reset],
        "no-http" => vec![send("hello\r\n\r\n"), Step::Close],
        "http-1.0" => vec![send("HTTP/1.0 200 OK\r\n\r\nold"), Step::Close],
        "with-100" => [vec![send("HTTP/1.1 100 Continue\r\n\r\n")], ok("x")].concat(),
        "redirect" => found("/code-200"),
        "redirect-off" => vec![answer("302 Found", "moved", "Location: /code-200\r\n")],
        "redirect-500" => {
            let to = "Location: /code-500\r\n";
            vec![answer("301 Moved Permanently", "", to)]
        }
        "redirect-loop" => found("/redirect-loop"),
        "redirect-307" => {
            let to = "Location: /seen-307\r\n";
            vec![answer("307 Temporary Redirect", "", to)]
        }
        "redirect-post" => found("/seen-302"),
        "redirect-nowhere" => vec![answer("302 Found", "x", "")],
        "redirect-closed" => found(&format!("http://{T}:8009/")),
        "turns" => turns[n].clone(),
        "same-code-other-body" => ok(&format!("beat {n}")),
        "head" => vec![head(7, "")],
        // `url-only-host`, and what is on port 8001 for `https`
        "" => vec![send("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")],
        _ => ok("x"),
    }
}

/// The ports of `target.py`.
fn target(pki: &Pki) -> Arc<Fake> {
    let https = pki.server(&["http/1.1"]);
    // Python's TLS goes on when it has no protocol in common with the client.
    let h2 = pki.server(&[]);
    let ports = move |port| match port {
        8001 => (Port::Http, None),
        8002 => (Port::Http, Some(Arc::clone(&https))),
        8003 => (Port::Does(vec![Step::Wait(600 * S)]), None),
        8005 => (Port::Does(vec![Step::Reset]), None),
        8007 => (
            Port::Does(vec![send("rubbish\r\n\r\n"), Step::Wait(S)]),
            None,
        ),
        8009 => (Port::Refuses, None),
        8011 => {
            let settings = Step::Send(vec![0, 0, 0, 4, 0, 0, 0, 0, 0]);
            let steps = vec![settings, Step::Wait(600 * S)];
            (Port::Does(steps), Some(Arc::clone(&h2)))
        }
        // 8099, and the machine that is none
        _ => (Port::Drops, None),
    };
    Fake::new(ports, |request, n| {
        let name = request.path().trim_start_matches('/');
        c1(name.split(['/', '?']).next().unwrap(), n)
    })
}

fn http_rows(log: &str, after: &str) -> Vec<Row> {
    let mut rows = recorded(log, after);
    rows.retain(|r| r.definition.get("HTTP").is_some());
    rows
}

fn c1_rows() -> Vec<Row> {
    let rows = http_rows("c1-1.txt", "a sleep of 100 ms late by up to 9 ms");
    assert_eq!(rows.len(), 87);
    rows
}

/// Those of `rows` that `unsu` answers otherwise, with its answer and why; the rest is what
/// [`without`] does.
const OTHERWISE: [(&str, &str, &str); 2] = [
    (
        "tls-to-h2",
        "Get \"https://10.92.131.1:8011/x\": net/http: HTTP/1.x transport connection broken: malformed HTTP response \"\\0\\0\\0\\u{4}\\0\\0\\0\\0\\0\"",
        "Consul waits for the end of the line until the timeout; hyper sees that it is none",
    ),
    (
        "url-plain-to-tls",
        "Get \"http://10.92.131.1:8002/x\": net/http: HTTP/1.x transport connection broken: malformed HTTP response \"\\u{15}\\u{3}\\u{3}\\0\\u{2}\\u{2}2\"",
        "the server of this test sends its TLS alert; the recorded one reset the connection before",
    ),
];

// req: CHK-001 (checks.md §3.2, §4; rulings M11-Q7, M11-Q12)
#[tokio::test(start_paused = true)]
async fn results_are_the_recorded_ones() {
    let net = target(&Pki::new(T));
    let runner = runner(&net);
    for row in c1_rows() {
        // The others say the same in each run, but for the port.
        let changes = ["turns", "same-code-other-body"].contains(&&*row.name);
        let results = if changes {
            &row.results
        } else {
            &row.results[..1]
        };
        let plan = plan(&row.definition);
        for (status, output) in results {
            let (got, text) = run(&runner, &plan).await;
            assert_eq!(got.as_str(), status, "{}: {text}", row.name);
            let otherwise = OTHERWISE.iter().find(|o| o.0 == row.name);
            let output = match (otherwise, output) {
                (Some((_, ours, _)), _) => Output::of(ours),
                (None, Output::Whole(text)) => Output::Whole(without(text)),
                (None, Output::Long(bytes, first, last)) => {
                    Output::Long(*bytes, first.clone(), last.clone())
                }
            };
            assert_eq!(Output::of(&text), output, "{}", row.name);
        }
    }
}

// req: CHK-001 (checks.md §3.2)
#[tokio::test(start_paused = true)]
async fn status_by_code() {
    let net = Fake::http(|r| vec![answer(&r.path()[1..], "", "")]);
    let runner = runner(&net);
    for code in 200..1000 {
        let definition =
            json!({"HTTP": format!("http://{T}/{code}"), "Interval": "5s", "Timeout": "2s"});
        let want = match code {
            200..=299 => Status::Passing,
            429 => Status::Warning,
            _ => Status::Critical,
        };
        assert_eq!(run(&runner, &plan(&definition)).await.0, want, "{code}");
    }
}

/// The lines of a request without the case of their names; the first one stays in front.
fn canon(head: &[String]) -> Vec<String> {
    let mut lines = head.to_vec();
    for line in &mut lines[1..] {
        let (name, value) = line.split_once(": ").unwrap();
        *line = format!("{}: {value}", name.to_ascii_lowercase());
    }
    lines[1..].sort();
    lines
}

// req: CHK-001 (checks.md §3.1; ruling M11-Q12)
#[tokio::test(start_paused = true)]
async fn requests_are_the_recorded_ones() {
    let net = target(&Pki::new(T));
    let runner = runner(&net);
    let mut compared = 0;
    for row in c1_rows() {
        net.requests.lock().unwrap().clear();
        run(&runner, &plan(&row.definition)).await;
        let seen = net.seen();
        let Some(want) = row.requests.iter().find(|r| {
            // The name of the check is that of the path; a row has the requests of redirects too.
            !r["head"].to_string().contains("Referer")
        }) else {
            continue;
        };
        let got = seen.first().unwrap();
        let mut want_head: Vec<String> = serde_json::from_value(want["head"].clone()).unwrap();
        if row.name == "small-header" {
            // There is one `Host`: a second one is a request that many servers refuse (RFC 9112 §3.2).
            want_head.retain(|l| *l != format!("Host: {T}:8001"));
            assert!(got.head.contains(&"X-Lower: a".to_owned()));
        }
        assert_eq!(canon(&got.head), canon(&want_head), "{}", row.name);
        // What hyper puts in order by itself: the same as recorded.
        assert!(got.head[1].starts_with("Host: "), "{}", row.name);
        assert_eq!(got.body, want["body"], "{}", row.name);
        assert_eq!(got.port, want["port"], "{}", row.name);
        assert_eq!(got.tls.as_deref(), want["sni"].as_str(), "{}", row.name);
        compared += 1;
    }
    assert_eq!(compared, 67);
}

fn definition(url: &str, more: &Value) -> Plan {
    let mut all = json!({"HTTP": url, "Interval": "5s", "Timeout": "2s"});
    for (key, value) in more.as_object().unwrap() {
        all[key] = value.clone();
    }
    plan(&all)
}

// req: CHK-001 (checks.md §3.1)
#[tokio::test(start_paused = true)]
#[allow(clippy::too_many_lines, reason = "one row per definition")]
async fn what_a_definition_can_ask() {
    let net = Fake::always(vec![answer("200 OK", "x", "")]);
    let runner = runner(&net);
    let secret = "gehe\nim";
    for (url, more, want) in [
        // RFC 9110 §8.6: a length for those that have a body by their meaning.
        (
            "http://h/",
            json!({"Method": "POST"}),
            Ok("Content-Length: 0"),
        ),
        // The user's own length would be a second one.
        (
            "http://h/",
            json!({"Body": "abc", "Header": {"content-length": ["9"], "Transfer-Encoding": ["chunked"]}}),
            Ok("Content-Length: 3"),
        ),
        (
            "http://h/",
            json!({"Header": {"User-Agent": ["a", "b"]}}),
            Ok("User-Agent: b"),
        ),
        (
            "http://h/",
            json!({"Header": {"Accept-Encoding": ["br"]}}),
            Ok("Accept-Encoding: br"),
        ),
        // The definition's own counts more than the URL's.
        (
            "http://me:pw@h/",
            json!({"Header": {"Authorization": ["Bearer t"]}}),
            Ok("Authorization: Bearer t"),
        ),
        // `m%40e:p%3aw`: RFC 7617 §2, RFC 4648 §4
        (
            "http://m%40e:p%3aw@h/",
            json!({}),
            Ok("Authorization: Basic bUBlOnA6dw=="),
        ),
        ("http://a@h/", json!({}), Ok("Authorization: Basic YTo=")),
        ("HTTP://h:/", json!({}), Ok("Host: h:")),
        ("http://[::1]:7/", json!({}), Ok("Host: [::1]:7")),
        ("http://h?q", json!({}), Ok("GET /?q HTTP/1.1")),
        (
            "http://h/\u{e4} b",
            json!({}),
            Ok("GET /%C3%A4%20b HTTP/1.1"),
        ),
        (
            "http://h/\r\nX: y",
            json!({}),
            Ok("GET /%0D%0AX:%20y HTTP/1.1"),
        ),
        (
            "http://h/",
            json!({"Header": {"X-Key": [secret]}}),
            Err("Get \"http://h/\": the header x-key has an invalid value"),
        ),
        (
            "http://h:x/",
            json!({}),
            Err("parse \"http://h:x/\": invalid port after host"),
        ),
        (
            "http://h:+80/",
            json!({}),
            Err("parse \"http://h:+80/\": invalid port after host"),
        ),
        (
            "http://[::1]80/",
            json!({}),
            Err("parse \"http://[::1]80/\": invalid port after host"),
        ),
        (
            "http://a:%3E%3E%3E@h/",
            json!({}),
            Ok("Authorization: Basic YTo+Pj4="),
        ),
        (
            "http://h/",
            json!({"Header": {"X-Empty": [""]}}),
            Ok("X-Empty: "),
        ),
        (
            "http://h:70000/",
            json!({}),
            Err("parse \"http://h:70000/\": invalid port after host"),
        ),
        (
            "http://a b/",
            json!({}),
            Err("parse \"http://a b/\": invalid character in host name"),
        ),
        (
            "/x",
            json!({}),
            Err("Get \"/x\": unsupported protocol scheme \"\""),
        ),
        (
            "",
            json!({}),
            Err("Get \"\": unsupported protocol scheme \"\""),
        ),
        (
            "http:x",
            json!({}),
            Err("Get \"http:x\": http: no Host in request URL"),
        ),
        (
            "http://",
            json!({}),
            Err("Get \"http://\": http: no Host in request URL"),
        ),
    ] {
        net.requests.lock().unwrap().clear();
        let (status, output) = run(&runner, &definition(url, &more)).await;
        match want {
            Ok(line) => {
                assert_eq!(status, Status::Passing, "{url}: {output}");
                let head = &net.seen()[0].head;
                assert!(head.iter().any(|l| l == line), "{url}: {head:?}");
                let name = line.split_once(": ").map(|l| format!("{}: ", l.0));
                if let Some(name) = name.filter(|n| n != "User-Agent: ") {
                    let same = head.iter().filter(|l| l.starts_with(&name));
                    assert_eq!(same.count(), 1, "{head:?}");
                }
                assert!(!net.seen()[0].has("transfer-encoding"));
            }
            Err(why) => {
                assert_eq!((status, &*output), (Status::Critical, why));
                assert!(net.seen().is_empty());
            }
        }
    }
    // A name in two spellings
    net.requests.lock().unwrap().clear();
    let two = json!({"Header": {"X-Two": ["a"], "x-two": ["b"]}});
    run(&runner, &definition("http://h/", &two)).await;
    let head = &net.seen()[0].head;
    for line in ["X-Two: a", "X-Two: b"] {
        assert!(head.iter().any(|l| l == line), "{head:?}");
    }
    // Without the brackets, and the port of the scheme.
    let hosts = net.hosts.lock().unwrap();
    assert!(hosts.contains(&"::1".to_owned()), "{hosts:?}");
}

// req: CHK-001 (checks.md §3.2)
#[tokio::test(start_paused = true)]
async fn the_last_4096_bytes() {
    let body = big();
    let long = body.repeat(2);
    let two = "\u{e4}".repeat(3000);
    // `x` moves the cut into a character: it is left out.
    let odd = format!("{two}x");
    for (body, max, want) in [
        (&body, 0, &body[8000 - 4096..]),
        (&body, 10, "8\n0000999\n"),
        (&body, 9000, &body[8000 - 4096..]),
        (&long, 9000, &long[16000 - 4096..]),
        (&two, 0, &two[6000 - 4096..]),
        (&odd, 0, &odd[6001 - 4095..]),
    ] {
        let net = Fake::always(vec![answer("200 OK", body, "")]);
        let plan = definition("http://h/", &json!({"OutputMaxSize": max}));
        let (_, output) = run(&runner(&net), &plan).await;
        assert_eq!(output, format!("HTTP GET http://h/: 200 OK Output: {want}"));
    }
    // agent-operations.md §14
    for (max, kept) in [(0, 8000), (9000, 8000), (5000, 5000)] {
        let net = Fake::always(vec![answer("200 OK", &long, "")]);
        let plan = definition("http://h/", &json!({"OutputMaxSize": max}));
        let (_, output) = run(&runner(&net).output_max(8000), &plan).await;
        let want = &long[16000 - kept..];
        assert_eq!(output, format!("HTTP GET http://h/: 200 OK Output: {want}"));
    }
}

fn gzip(text: &[u8]) -> Vec<u8> {
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(text).unwrap();
    gzip.finish().unwrap()
}

// req: CHK-001 (checks.md §3.2; ruling M11-Q7)
#[tokio::test(start_paused = true)]
async fn a_body_that_hangs_passes_and_so_does_a_gzip_that_is_none() {
    let packed = gzip(big().as_bytes());
    let whole = big();
    let end = &whole[8000 - 4096..];
    let head = |name: &str, length| {
        let coding = format!("Content-Encoding: {name}\r\nContent-Length: {length}\r\n\r\n");
        send(&format!("HTTP/1.1 200 OK\r\n{coding}"))
    };
    let half = packed.len() / 2;
    let second = gzip(b"second");
    let whole_and_second = format!("{whole}second");
    for (steps, want, time) in [
        (
            vec![head("gzip", packed.len()), Step::Send(packed.clone())],
            Some(end),
            Duration::ZERO,
        ),
        (
            vec![head("GZIP", packed.len()), Step::Send(packed.clone())],
            Some(end),
            Duration::ZERO,
        ),
        (
            vec![
                head("gzip", packed.len() + second.len()),
                Step::Send([&packed[..], &second].concat()),
            ],
            Some(&whole_and_second[8006 - 4096..]),
            Duration::ZERO,
        ),
        // A part of it, and what follows is something else.
        (
            vec![head("gzip", 99_999), Step::Send(packed[..half].to_vec())],
            None,
            2 * S,
        ),
        (
            vec![
                head("gzip", 99_999),
                Step::Send(packed[..half].to_vec()),
                Step::Close,
            ],
            None,
            Duration::ZERO,
        ),
        (
            vec![head("br", 4), send("abcd")],
            Some("abcd"),
            Duration::ZERO,
        ),
        (vec![head("gzip", 100)], Some(""), 2 * S),
    ] {
        let net = Fake::always(steps);
        let start = Instant::now();
        let (status, output) = run(&runner(&net), &definition("http://h/", &json!({}))).await;
        assert_eq!(status, Status::Passing);
        let text = output
            .strip_prefix("HTTP GET http://h/: 200 OK Output: ")
            .unwrap();
        match want {
            Some(want) => assert_eq!(text, want),
            None => assert!(text.len() > 1000 && whole.contains(text)),
        }
        assert!(start.elapsed() < time + 10 * MS && start.elapsed() >= time);
    }
}

/// Redirects by the path: `/CODE/N` goes on N times, and then `/end`.
fn hops(request: &Request) -> Vec<Step> {
    let mut path = request.path()[1..].split('/');
    let (Some(code), Some(n)) = (path.next(), path.next()) else {
        return vec![answer("200 OK", "end", "")];
    };
    let to = match n.parse::<usize>().unwrap() {
        1 => "/end".to_owned(),
        n => format!("/{code}/{}", n - 1),
    };
    let head = format!("Location: {to}\r\n");
    vec![answer(&format!("{code} Moved"), "no", &head)]
}

// req: CHK-001 (checks.md §3.1)
#[tokio::test(start_paused = true)]
async fn redirects() {
    let net = Fake::http(hops);
    let runner = runner(&net);
    let post = json!({"Method": "POST", "Body": "again", "Header": {"X-Own": ["1"]}});
    for (code, more, method, body) in [
        (301, json!({}), "GET", ""),
        (301, post.clone(), "GET", ""),
        (302, post.clone(), "GET", ""),
        (303, post.clone(), "GET", ""),
        (307, post.clone(), "POST", "again"),
        (308, post, "POST", "again"),
        (302, json!({"Method": "HEAD"}), "HEAD", ""),
    ] {
        net.requests.lock().unwrap().clear();
        let url = format!("http://h/{code}/1#part");
        let (status, _) = run(&runner, &definition(&url, &more)).await;
        assert_eq!(status, Status::Passing);
        let [first, second] = &net.seen()[..] else {
            unreachable!("two requests");
        };
        assert!(!first.has("referer"));
        assert_eq!(second.head[0], format!("{method} /end HTTP/1.1"));
        assert_eq!(second.body, body);
        let referer = format!("Referer: http://h/{code}/1");
        assert!(second.head.contains(&referer), "{:?}", second.head);
        assert_eq!(second.has("x-own"), first.has("x-own"));
    }
    // Ten are followed, the eleventh is not.
    let ten = definition("http://h/302/10", &json!({}));
    let want = "HTTP GET http://h/302/10: 200 OK Output: end";
    assert_eq!(run(&runner, &ten).await, (Status::Passing, want.to_owned()));
    let eleven = definition("http://h/302/11", &json!({"Method": "PURGE"}));
    let want = "Purge \"/end\": stopped after 10 redirects";
    assert_eq!(
        run(&runner, &eleven).await,
        (Status::Critical, want.to_owned())
    );
    // Those that say nothing of where to go.
    for code in [300, 304, 305] {
        let url = format!("http://h/{code}/1");
        assert_eq!(
            run(&runner, &definition(&url, &json!({}))).await.0,
            Status::Critical
        );
    }
    let off = definition("http://h/302/1", &json!({"DisableRedirects": true}));
    let want = "HTTP GET http://h/302/1: 302 Moved Output: no";
    assert_eq!(
        run(&runner, &off).await,
        (Status::Critical, want.to_owned())
    );
}

/// The first request gets a redirect to `to`.
fn once_to(to: &'static str) -> Arc<Fake> {
    let answers = move |r: &Request, _| {
        vec![if r.path() == "/start" {
            answer("302 Found", "", &format!("Location: {to}\r\n"))
        } else {
            answer("200 OK", "end", "")
        }]
    };
    Fake::new(
        |port| {
            (
                if port == 8009 {
                    Port::Refuses
                } else {
                    Port::Http
                },
                None,
            )
        },
        answers,
    )
}

// req: CHK-001 (ruling M11-Q12)
#[tokio::test(start_paused = true)]
async fn secrets_stay_with_their_host() {
    let own = json!({"Header": {"Authorization": ["Bearer t"], "Cookie": ["c=1"], "Host": ["own.test"], "X-Api-Key": ["k"], "Proxy-Authorization": ["p"], "Acceptance": ["a"], "Referer": ["r"], "Accept": ["x/y"], "Accept-Language": ["de"], "User-Agent": ["mine"]}});
    for (to, stays) in [
        ("/end", true),
        ("http://h:7/end", true),
        ("//H:7/end", true),
        ("http://h:8/end", false),
        ("http://h/end", false),
        ("http://other:7/end", false),
        ("http://h.other:7/end", false),
    ] {
        for (url, more) in [
            ("http://h:7/start", &own),
            ("http://me:pw@h:7/start", &json!({})),
        ] {
            let net = once_to(to);
            let (status, output) = run(&runner(&net), &definition(url, more)).await;
            assert_eq!(status, Status::Passing, "{output}");
            let [first, second] = &net.seen()[..] else {
                unreachable!("two requests");
            };
            assert!(first.has("authorization"));
            assert_eq!(second.has("authorization"), stays, "{to}");
            assert_eq!(second.has("cookie"), stays && first.has("cookie"), "{to}");
            let host = second.head.contains(&"Host: own.test".to_owned());
            assert_eq!(host, stays && first.has("cookie"), "{to}");
            for name in ["x-api-key", "proxy-authorization", "acceptance"] {
                assert_eq!(second.has(name), stays && first.has(name), "{to}: {name}");
            }
            for line in ["Accept: x/y", "Accept-Language: de", "User-Agent: mine"] {
                let has = |r: &Request| r.head.contains(&line.to_owned());
                assert_eq!(has(second), has(first), "{to}: {line}");
            }
            assert!(!second.head.iter().any(|l| l.contains("me:pw")));
            // The URL can have a secret too.
            assert_eq!(second.has("referer"), stays, "{to}");
        }
    }
    // There and back: they do not come again.
    let net = Fake::http(|r| {
        let to = match (r.path(), r.port) {
            ("/start", _) => "http://h:8/there",
            ("/there", _) => "http://h:7/back",
            _ => return vec![answer("200 OK", "end", "")],
        };
        vec![answer("302 Found", "", &format!("Location: {to}\r\n"))]
    });
    run(&runner(&net), &definition("http://h:7/start", &own)).await;
    for name in [
        "authorization",
        "cookie",
        "x-api-key",
        "proxy-authorization",
    ] {
        let has: Vec<_> = net.seen().iter().map(|r| r.has(name)).collect();
        assert_eq!(has, [true, false, false], "{name}");
    }
    // The user of a redirect's own URL is for that one.
    let net = once_to("http://he:pw@other/end");
    run(&runner(&net), &definition("http://h:7/start", &json!({}))).await;
    // he:pw
    let line = "Authorization: Basic aGU6cHc=".to_owned();
    assert!(net.seen()[1].head.contains(&line));
}

// req: CHK-001 (ruling M11-Q12)
#[tokio::test(start_paused = true)]
async fn a_body_stays_with_its_host() {
    let more = json!({"Method": "POST", "Body": "password=geheim"});
    let url = "http://h:7/start?token=geheim";
    for (code, to, is_followed) in [
        (307, "http://evil:9/end", false),
        (308, "https://h:7/end", false),
        (307, "http://h:7/end", true),
        // Without its body it can go there.
        (302, "http://evil:9/end", true),
    ] {
        let net = Fake::http(move |r| {
            vec![if r.path().starts_with("/start") {
                answer(
                    &format!("{code} Moved"),
                    "over there",
                    &format!("Location: {to}\r\n"),
                )
            } else {
                answer("200 OK", "end", "")
            }]
        });
        let (status, output) = run(&runner(&net), &definition(url, &more)).await;
        let seen = net.seen();
        if is_followed {
            assert_eq!(status, Status::Passing, "{output}");
            let has = seen[1].body == "password=geheim";
            assert_eq!(has, code == 307);
        } else {
            let want = format!(
                "HTTP POST {url}: {code} Moved (not followed: the body would go to another host) Output: over there"
            );
            assert_eq!((status, output), (Status::Critical, want));
            assert_eq!(seen.len(), 1);
        }
    }
    // Without a body there is nothing to keep.
    let net = Fake::http(|r| {
        let to = "Location: http://evil:9/end\r\n";
        vec![if r.path() == "/start" {
            answer("307 Moved", "", to)
        } else {
            answer("200 OK", "end", "")
        }]
    });
    let (status, _) = run(
        &runner(&net),
        &definition("http://h:7/start", &json!({"Method": "PUT"})),
    )
    .await;
    assert_eq!(status, Status::Passing);
}

// req: CHK-001 (rulings M11-Q12, M11-Q16)
#[tokio::test(start_paused = true)]
async fn the_agents_certificate_stays_with_its_host() {
    let pki = Pki::new(T);
    for (to, shown) in [
        ("https://target.test:7/end", [true, true]),
        ("https://target.test:9/end", [true, false]),
        (&*format!("https://{T}:7/end"), [true, false]),
    ] {
        for more in [
            json!({}),
            json!({"TLSSkipVerify": true}),
            json!({"TLSServerName": "target.test"}),
        ] {
            let server = pki.server(&[]);
            let head = format!("Location: {to}\r\n");
            let net = Fake::new(
                move |_| (Port::Http, Some(Arc::clone(&server))),
                move |r, _| {
                    vec![match r.path() {
                        "/start" => answer("302 Found", "", &head),
                        _ => answer("200 OK", "end", ""),
                    }]
                },
            );
            let plan = definition("https://target.test:7/start", &more);
            let (status, output) = run(&runner_with(&net, pki.files(true)), &plan).await;
            assert_eq!(status, Status::Passing, "{output}");
            let has = |r: &Request| r.tls.as_ref().unwrap().contains("shows a certificate");
            assert_eq!(
                net.seen().iter().map(has).collect::<Vec<_>>(),
                shown,
                "{to}"
            );
        }
    }
    // https to http on the same host is another one.
    let server = pki.server(&[]);
    let net = Fake::new(
        move |port| (Port::Http, (port == 443).then(|| Arc::clone(&server))),
        |r, _| {
            vec![match r.path() {
                "/start" => answer("302 Found", "", "Location: http://target.test:80/end\r\n"),
                _ => answer("200 OK", "end", ""),
            }]
        },
    );
    let own = json!({"Header": {"X-Token": ["t"]}});
    run(
        &runner_with(&net, pki.files(true)),
        &definition("https://target.test/start", &own),
    )
    .await;
    let seen = net.seen();
    assert!(seen[0].has("x-token") && !seen[1].has("x-token") && !seen[1].has("referer"));
}

// req: CHK-001 (ruling M11-Q12)
#[tokio::test(start_paused = true)]
async fn no_output_has_the_password() {
    let pki = Pki::new(T);
    let net = target(&pki);
    let runner = runner(&net);
    for row in c1_rows() {
        let Some(url) = row.definition["HTTP"].as_str() else {
            continue;
        };
        let url = url.replacen("://", "://me:geheim@", 1);
        let mut definition = row.definition.clone();
        definition["HTTP"] = json!(url);
        let (_, output) = run(&runner, &plan(&definition)).await;
        assert!(!output.contains("geheim"), "{output}");
        // It is there and gone, but where the output has no URL or that of a redirect.
        let has_none = [
            "url-no-scheme",
            "redirect-loop",
            "redirect-closed",
            "bad-method",
        ];
        let has = output.contains("me:***@");
        assert_eq!(
            has,
            !has_none.contains(&&*row.name),
            "{}: {output}",
            row.name
        );
    }
    for url in [
        "me:geheim@h/x",
        "http://me:geheim@h:x/",
        "http://me:ge/geheim@h/",
        "http://me:geheim@[::1/x",
        "ftp://me:geheim@h",
        "http://me:geheim@a b/",
        "http://me:geheim@/",
        "//me:geheim@h/",
        "http:/me:geheim@h/",
        "http://me:12#geheim@h/",
        "http://me:12/geheim@h/",
        "http://me:12?geheim@h/",
        "http://me:#geheim@h/",
        "http://geheim@h/",
        "http:me:geheim@h/",
    ] {
        let (status, output) = run(&runner, &definition(url, &json!({}))).await;
        assert_eq!(status, Status::Critical);
        assert!(!output.contains("geheim"), "{output}");
    }
    for to in [
        "http://me:geheim@h:8009/",
        "http://me:geheim@h:x/",
        "ftp://me:geheim@h/",
        "http://me:geheim@[::1/",
        "//me:geheim@h:8009",
        "http://me:ge/geheim@h/",
        "http://me:geheim@/start",
        "http://me:8009#geheim@h/",
        "http://me:8009/geheim@h/",
        "http://me:80/geheim@h/",
        // No TLS there: the output has this URL, and that without its port.
        "https://me:443/geheim@h/",
        "http://geheim@h:8009/",
    ] {
        let url = definition("http://h/start", &json!({}));
        let (_, output) = run(&common::runner(&once_to(to)), &url).await;
        assert!(!output.contains("geheim"), "{to}: {output}");
    }
    // One without a secret stays whole.
    let url = definition("http://h/start", &json!({}));
    let (_, output) = run(&common::runner(&once_to("https://h/x@y")), &url).await;
    assert!(output.starts_with("Get \"https://h/x@y\": "), "{output}");
    // As often as it goes: the eleventh says where it would have led.
    let net = Fake::always(vec![answer(
        "302 Found",
        "",
        "Location: http://me:geheim@h/start\r\n",
    )]);
    let (_, output) = run(
        &common::runner(&net),
        &definition("http://h/start", &json!({})),
    )
    .await;
    assert!(
        output.starts_with("Get \"http://me:***@h/start\": stopped"),
        "{output}"
    );
}

// req: CHK-001 (ruling M11-Q13)
#[tokio::test(start_paused = true)]
async fn silence_at_each_byte() {
    let whole = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX: y\r\n\r\nstart";
    let head = whole.len() - 5;
    let late = "Get \"http://h/\": context deadline exceeded (Client.Timeout exceeded while awaiting headers)";
    for sent in 0..whole.len() {
        for drips in [false, true] {
            let steps = if drips {
                // The last bytes come 1 ms apart, so that the whole run cannot take longer by them.
                let one = |b: char| [send(&b.to_string()), Step::Wait(MS)];
                whole[..sent].chars().flat_map(one).collect()
            } else {
                vec![send(&whole[..sent])]
            };
            let net = Fake::always([steps, vec![Step::Wait(600 * S)]].concat());
            let start = Instant::now();
            let (status, output) = run(&runner(&net), &definition("http://h/", &json!({}))).await;
            assert!(start.elapsed() >= 2 * S && start.elapsed() < 2 * S + 5 * MS);
            if sent < head {
                assert_eq!((status, &*output), (Status::Critical, late), "{sent}");
            } else {
                let want = format!("HTTP GET http://h/: 200 OK Output: {}", &whole[head..sent]);
                assert_eq!((status, output), (Status::Passing, want));
            }
            // Its connection is closed.
            tokio::time::sleep(601 * S).await;
            assert_eq!(Arc::strong_count(&net.open), 1);
        }
    }
}

// req: CHK-001 (checks.md §4; ruling M11-Q16)
#[tokio::test(start_paused = true)]
async fn tls_is_the_recorded_one() {
    let pki = Pki::new("10.92.134.1");
    for (agent, files) in [
        ("== agent on", pki.files(true)),
        ("== agent off", TlsFiles::default()),
        ("== agent ca", pki.files(false)),
    ] {
        let net = target(&pki);
        // ruling: M13-Q13: another agent's until a reload.
        let runner = runner_with(&net, Pki::new("10.0.0.9").files(true));
        runner.replace_tls(Connector::new(files).unwrap());
        let rows = http_rows("c1tls-1.txt", agent);
        assert_eq!(rows.len(), 4);
        let seen = recorded_tls(agent);
        for row in rows {
            net.requests.lock().unwrap().clear();
            let (status, output) = run(&runner, &plan(&row.definition)).await;
            let (want, text) = &row.results[0];
            assert_eq!(status.as_str(), want);
            assert_eq!(&Output::of(&output), text, "{agent}, {}", row.name);
            let got = net.seen().first().and_then(|r| r.tls.clone());
            let want = seen.iter().find(|s| s.0 == row.name).unwrap();
            assert_eq!(got, want.1, "{agent}, {}", row.name);
        }
    }
}

/// What the target saw of each check's TLS.
fn recorded_tls(agent: &str) -> Vec<(String, Option<String>)> {
    let log = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/server/m11/logs/c1tls-1.txt"
    );
    let text = std::fs::read_to_string(log).unwrap();
    let mut seen: Vec<(String, Option<String>)> = Vec::new();
    for line in text[text.find(agent).unwrap()..].lines().skip(1) {
        if line.contains(" == ") {
            break;
        }
        if let Some((_, rest)) = line.split_once("## ") {
            seen.push((rest.split(' ').next().unwrap().to_owned(), None));
        } else if let Some((_, tls)) = line.split_once("target: ") {
            seen.last_mut().unwrap().1 = Some(tls.to_owned());
        }
    }
    seen
}

// req: CHK-001 (checks.md §4)
#[tokio::test(start_paused = true)]
async fn names_of_certificates_and_tls_that_is_none() {
    let failed = "tls: failed to verify certificate: x509: certificate is";
    for (second, url, name, want) in [
        // An address looks for addresses, and a name for names.
        (
            "10.0.0.9",
            T,
            "",
            format!("{failed} valid for 10.0.0.9, not {T}"),
        ),
        ("other.test", T, "", format!("{failed} not valid for {T}")),
        (
            "other.test",
            "h",
            "",
            format!("{failed} valid for target.test, other.test, not h"),
        ),
        (
            T,
            T,
            "a b",
            "tls: \"a b\" is no name of a server".to_owned(),
        ),
    ] {
        let pki = Pki::new(second);
        let server = pki.server(&[]);
        let net = Fake::new(
            move |_| (Port::Http, Some(Arc::clone(&server))),
            |_, _| vec![answer("200 OK", "x", "")],
        );
        let plan = definition(&format!("https://{url}/"), &json!({"TLSServerName": name}));
        let (_, output) = run(&runner_with(&net, pki.files(false)), &plan).await;
        assert_eq!(output, format!("Get \"https://{url}/\": {want}"));
    }
    let bad = TlsFiles {
        ca: vec![vec![0].into()],
        own: None,
    };
    let net: Arc<dyn unsu_checks::Net> = Arc::new(unsu_checks::System::default());
    assert!(unsu_checks::Runner::new(net, bad).is_err());
    // A line of three words that is no answer, and one that ends in the header
    for (steps, want) in [
        (
            vec![send("220 smtp ready\r\n\r\n")],
            "net/http: HTTP/1.x transport connection broken: malformed HTTP response \"220 smtp ready\"",
        ),
        (
            vec![send("HTTP/1.1 200 OK\r\nX:"), Step::Close],
            "unexpected EOF",
        ),
    ] {
        let net = Fake::always(steps);
        let (_, output) = run(&runner(&net), &definition("http://h/", &json!({}))).await;
        assert_eq!(output, format!("Get \"http://h/\": {want}"));
    }
}
