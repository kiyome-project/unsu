//! A [`Client`] as the one that a watch asks.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "tests"
)]

mod support;

use support::{Act, Server, answer, ok};
use unsu_api::watch::{ANSWER_MAX, Answer, Asks};
use unsu_api::{Client, Secret, Settings};

async fn ask(server: &Server, path: &str, token: &str) -> Result<Answer, String> {
    let settings = Settings {
        address: server.addr.to_string(),
        token: Some(Secret::new("of-the-client")),
        ..Settings::default()
    };
    let client: &dyn Asks = &Client::new(settings).expect("a client");
    client.get(path.to_owned(), &Secret::new(token)).await
}

// req: WCH-001, SEC-004
#[tokio::test]
async fn an_answer_with_its_index() {
    let server = Server::start(|seen, _| {
        Act::Keep(match &*seen.line {
            "GET /v1/kv/none" => answer(404, "X-Consul-Index: 9\r\n", b""),
            "GET /v1/agent/service/none" => answer(404, "", b"unknown service ID: none"),
            "GET /v1/agent/service/a" => answer(200, "X-Consul-ContentHash: 1d5d\r\n", b"{}"),
            _ => ok("[]"),
        })
    });
    let path = "/v1/health/service/a%2Fb?tag=x%20y&index=7&wait=300s";
    let got = ask(&server, path, "").await.expect("an answer");
    assert_eq!(
        (got.body.as_deref(), got.index, got.hash),
        (Some(&b"[]"[..]), 7, None)
    );
    let seen = server.seen();
    assert_eq!(seen[0].line, format!("GET {path}"));
    assert_eq!(seen[0].header("x-consul-token"), Some("of-the-client"));

    let got = ask(&server, "/v1/kv/none", "").await.expect("an answer");
    assert_eq!((got.body, got.index), (None, 9));
    let got = ask(&server, "/v1/agent/service/a", "")
        .await
        .expect("an answer");
    assert_eq!((got.index, got.hash.as_deref()), (0, Some("1d5d")));
    let why = ask(&server, "/v1/agent/service/none", "").await.err();
    assert_eq!(
        why.as_deref(),
        Some("Unexpected response code: 404 (unknown service ID: none)")
    );
    // Not with another token than the one meant.
    let asked = server.seen().len();
    let why = ask(&server, path, "s3cr3t").await.err().expect("refused");
    assert!(
        !why.contains("s3cr3t") && server.seen().len() == asked,
        "{why}"
    );
}

// req: WCH-001
#[tokio::test]
async fn an_answer_without_an_end_is_an_error() {
    // As long as allowed, and a byte more; the rest would never come.
    for (length, is_read) in [(ANSWER_MAX, true), (ANSWER_MAX + 1, false)] {
        let server = Server::start(move |_, _| {
            let said = if is_read { length } else { usize::MAX >> 1 };
            let head = format!("HTTP/1.1 200 X\r\nContent-Length: {said}\r\n\r\n");
            Act::Keep([head.as_bytes(), &vec![b' '; length]].concat())
        });
        let got = ask(&server, "/v1/kv/a", "").await;
        assert_eq!(got.is_ok(), is_read);
        if let Err(why) = got {
            assert_eq!(why, "the answer is longer than 33554432 bytes");
        }
    }
}
