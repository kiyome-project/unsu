//! For the route tests: a server on turmoil, requests to its router, and the comparison of an
//! answer with a recorded step (`fixtures/api/recorded-server/`).
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // each test crate uses a different part

use std::path::Path;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Request, StatusCode, header};
use kiyome_xtask::fixtures::Scenario;
use regex::Regex;
use serde_json::Value;
use tower::ServiceExt as _;
use unsu_http::{Api, ConnInfo, router};

#[path = "../../../unsu-server/tests/support/mod.rs"]
pub mod support;

pub const DC: &str = "datacenter = \"unsu-ref\"\nnode_name = \"node-1\"\n";

/// Runs `test` with the router of a single server that leads, with [`DC`] and `hcl`.
pub fn on_server<T: Future<Output = ()> + 'static>(
    hcl: &str,
    test: impl FnOnce(Router) -> T + 'static,
) {
    let hcl = format!("{DC}{hcl}");
    let mut sim = support::sim(60);
    let opts = support::Opts {
        hcl: hcl.clone(),
        ..support::Opts::default()
    };
    let c = support::Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let config = support::config(&c.dir(1), "", &hcl);
        test(router(Api::new(c.server(1).unwrap(), config))).await;
        Ok(())
    });
    sim.run().unwrap();
}

/// An HTTP/1.1 request to `127.0.0.1:8500`, from there.
pub fn request(method: &str, path: &str) -> Request<Body> {
    let local = "127.0.0.1:8500".parse().unwrap();
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "127.0.0.1:8500")
        .extension(ConnInfo::new("127.0.0.1:40000".parse().unwrap(), local))
        .body(Body::empty())
        .unwrap()
}

#[derive(Debug)]
pub struct Answer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Answer {
    pub fn text(&self) -> &str {
        std::str::from_utf8(&self.body).unwrap()
    }

    /// The header's only value; `None` without the header.
    pub fn header(&self, name: &str) -> Option<&str> {
        let mut values = self.headers.get_all(name).iter();
        let value = values.next().map(|v| v.to_str().unwrap());
        assert_eq!(values.next(), None, "{name}");
        value
    }
}

pub async fn send(app: &Router, request: Request<Body>) -> Answer {
    let (parts, body) = app.clone().oneshot(request).await.unwrap().into_parts();
    Answer {
        status: parts.status,
        headers: parts.headers,
        body: to_bytes(body, usize::MAX).await.unwrap(),
    }
}

pub async fn get(app: &Router, path: &str) -> Answer {
    send(app, request("GET", path)).await
}

/// One step of a scenario against a server that leads (http-api.md §9.13).
pub struct Step {
    pub name: String,
    method: String,
    path: String,
    headers: HeaderMap,
    /// The headers the scenario records.
    recorded: Vec<String>,
    response: Value,
}

impl Step {
    pub fn request(&self) -> Request<Body> {
        let mut r = request(&self.method, &self.path);
        r.headers_mut().extend(self.headers.clone());
        r
    }
}

pub fn recorded(scenario: &str, step: &str) -> Step {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/api");
    let toml = Scenario::load(&dir.join(format!("scenarios/{scenario}.toml"))).unwrap();
    let json = std::fs::read(dir.join(format!("recorded-server/{scenario}.json"))).unwrap();
    let json: Value = serde_json::from_slice(&json).unwrap();
    let sent = toml.steps.into_iter().find(|s| s.name == step).unwrap();
    let steps = json["steps"].as_array().unwrap();
    let got = steps.iter().find(|s| s["name"] == step).unwrap();
    let header = |(k, v): (String, String)| {
        let name = HeaderName::from_bytes(k.as_bytes()).unwrap();
        (name, HeaderValue::from_str(&v).unwrap())
    };
    Step {
        name: format!("{scenario} {step}"),
        method: sent.method,
        path: sent.path,
        headers: sent.headers.into_iter().map(header).collect(),
        recorded: toml.normalize.headers,
        response: got["response"].clone(),
    }
}

/// Whether `got` is the recorded `want`, whose masks stand for what varies.
fn fits(want: &str, got: &str) -> bool {
    let mut re = regex::escape(want);
    for (mask, any) in [
        (r"<index:\d+>", r"[1-9]\d*"),
        (r"<uuid:\d+>", "[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"),
        ("<volatile>|<addr>", ".*"),
    ] {
        re = Regex::new(mask).unwrap().replace_all(&re, any).into_owned();
    }
    Regex::new(&format!("(?s)^{re}$")).unwrap().is_match(got)
}

/// Whether the JSON `got` is the recorded `want`.
pub fn same(want: &Value, got: &Value) -> bool {
    match (want, got) {
        (Value::String(w), _) if w == "<volatile>" => true,
        // No recording has an index in a string.
        (Value::String(w), g) if w.starts_with("<index:") => {
            g.is_number() && fits(w, &g.to_string())
        }
        (Value::String(w), Value::String(g)) => fits(w, g),
        (Value::Array(w), Value::Array(g)) => {
            w.len() == g.len() && w.iter().zip(g).all(|(w, g)| same(w, g))
        }
        (Value::Object(w), Value::Object(g)) => {
            w.len() == g.len() && w.iter().all(|(k, w)| g.get(k).is_some_and(|g| same(w, g)))
        }
        _ => want == got,
    }
}

/// Whether `body` is the recorded one.
pub fn same_body(step: &Step, body: &[u8]) -> bool {
    let want = &step.response["body"];
    let text = want.get("raw").or_else(|| want.get("text"));
    match text.and_then(Value::as_str) {
        Some(text) => fits(text, &String::from_utf8_lossy(body)),
        // The recorder writes `null` for an empty body and for the text `null`.
        None if want.is_null() => {
            let json = step.response["headers"]["content-type"] == "application/json";
            body == if json { &b"null"[..] } else { b"" }
        }
        None => serde_json::from_slice(body).is_ok_and(|got| same(want, &got)),
    }
}

/// The status, every header the scenario records and the body are as recorded.
pub fn assert_step(step: &Step, status: StatusCode, headers: &HeaderMap, body: &[u8]) {
    let (name, want) = (&step.name, &step.response);
    let shown = String::from_utf8_lossy(body);
    assert_eq!(want["status"], status.as_u16(), "{name}: {shown}");
    for header in &step.recorded {
        let want = want["headers"].get(header).map(|v| v.as_str().unwrap());
        let got = headers.get(header).map(|v| v.to_str().unwrap());
        let same = match (want, got) {
            (Some(w), Some(g)) => fits(w, g),
            _ => want == got,
        };
        assert!(same, "{name}: {header}: want {want:?}, got {got:?}");
    }
    let want = &want["body"];
    assert!(same_body(step, body), "{name}: want {want}, got {shown}");
}

/// Sends each step of `scenario` named in `steps` and compares its answer.
pub async fn assert_steps(app: &Router, scenario: &str, steps: &[&str]) {
    for step in steps {
        let step = recorded(scenario, step);
        let a = send(app, step.request()).await;
        assert_step(&step, a.status, &a.headers, &a.body);
    }
}
