//! What every route shares: the checks of `Host` and the path, methods, the standard headers,
//! `?pretty`, compression and `response_headers`.

use std::io;

use axum::Router;
use axum::body::{Bytes, HttpBody as _, to_bytes};
use axum::extract::Request;
use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version, header};
use axum::middleware::{Next, from_fn};
use axum::response::{Html, IntoResponse as _, Response};
use axum::routing::MethodRouter;
use hyper::ext::ReasonPhrase;
use kiyome_http::{Coding, indent};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use serde::Serialize;
use serde_json::ser::{CompactFormatter, Formatter, Serializer};
use tokio::sync::Semaphore;
use unsu_config::{Config, HttpConfig};
use unsu_server::{LARGE, offload};

use crate::Api;
use crate::params::{Query, decode};

/// 200 with `body` as JSON (http-api.md §3.1); that of a large reply, of `size` bytes, is made off
/// the runtime's threads (ruling M5-Q40).
pub(crate) async fn json<T: Serialize>(body: T, size: usize) -> Response {
    // Dropped there too.
    let encoded = offload(size >= LARGE, move || {
        let mut out = Vec::new();
        let mut encoder = Serializer::with_formatter(&mut out, Numbers);
        body.serialize(&mut encoder).map(|()| out)
    });
    match encoded.await {
        Ok(out) => ([(header::CONTENT_TYPE, "application/json")], out).into_response(),
        // unsu text
        Err(_) => text(
            StatusCode::INTERNAL_SERVER_ERROR,
            "unsu: cannot encode the answer",
        ),
    }
}

/// JSON whose floats are written as recorded, `0` and `0.0001`, where `serde_json` writes `0.0`
/// (http-api.md §7.1; `fixtures/api/recorded-server/coordinate.json`). No `f32` is recorded; that
/// it looks the same is unsu's choice.
struct Numbers;

/// Whether `Display` writes `value` in few digits; for others it writes up to 300 zeros (unsu
/// value).
fn is_short(value: f64) -> bool {
    value == 0.0 || (1e-6..1e21).contains(&value.abs())
}

impl Formatter for Numbers {
    fn write_f32<W: ?Sized + io::Write>(&mut self, out: &mut W, value: f32) -> io::Result<()> {
        if is_short(value.into()) {
            write!(out, "{value}")
        } else {
            CompactFormatter.write_f32(out, value)
        }
    }

    fn write_f64<W: ?Sized + io::Write>(&mut self, out: &mut W, value: f64) -> io::Result<()> {
        if is_short(value) {
            write!(out, "{value}")
        } else {
            CompactFormatter.write_f64(out, value)
        }
    }
}

/// `text` as `text/plain; charset=utf-8`, which axum sets for a string (http-api.md §3.1).
pub(crate) fn text(status: StatusCode, text: impl Into<String>) -> Response {
    (status, text.into()).into_response()
}

/// What follows `prefix` in the path as sent, decoded once and not cleaned (http-api.md §9.3);
/// may be empty.
///
/// # Errors
/// 400 when it is not UTF-8 (ruling M5-Q16).
pub(crate) fn rest(uri: &Uri, prefix: &str) -> Result<String, Response> {
    let sent = uri.path().strip_prefix(prefix).unwrap_or_default();
    let decoded = decode(sent).and_then(|bytes| String::from_utf8(bytes).ok());
    // unsu text
    decoded.ok_or_else(|| text(StatusCode::BAD_REQUEST, "The path must be valid UTF-8"))
}

/// [`rest`] as the one parameter of a route. Handlers read it before the query's parameters,
/// so of two faults this one is named; that order is unsu's choice.
///
/// # Errors
/// Its 400, or one with `missing` when it is empty (http-api.md §9.3).
pub(crate) fn param(uri: &Uri, prefix: &str, missing: &'static str) -> Result<String, Response> {
    let param = rest(uri, prefix)?;
    if param.is_empty() {
        return Err(text(StatusCode::BAD_REQUEST, missing));
    }
    Ok(param)
}

/// A 400 after which the connection closes; its text is the end of the status line too
/// (http-api.md §9.3, §9.9; `fixtures/api/server-agent/logs/f10-1.txt`).
fn bad_request(problem: &'static str) -> Response {
    let mut res = text(StatusCode::BAD_REQUEST, problem);
    let close = HeaderValue::from_static("close");
    res.headers_mut().insert(header::CONNECTION, close);
    let reason = problem.trim_start_matches("400 ");
    if let Ok(reason) = ReasonPhrase::try_from(reason.as_bytes()) {
        res.extensions_mut().insert(reason);
    }
    res
}

/// The 400 for a raw `#` in the target, which the router cannot see: `http::Uri` ends there, so
/// `PUT /v1/kv/config#1` would write `config` (ruling M5-Q16).
pub(crate) fn number_sign() -> Response {
    // unsu text
    bad_request("400 Bad Request: a # in the URL must be sent as %23")
}

/// The 400 for a missing or malformed `Host`, with `compat_mode` too (http-api.md §9.9, §9.12;
/// ruling M5-Q10). An empty one passes.
pub(crate) fn check_host(req: &Request) -> Result<(), Response> {
    let mut hosts = req.headers().get_all(header::HOST).iter();
    match (hosts.next(), hosts.next()) {
        (None, _) if req.version() == Version::HTTP_11 => {
            Err(bad_request("400 Bad Request: missing required Host header"))
        }
        (Some(_), Some(_)) => Err(bad_request("400 Bad Request")),
        (Some(host), None) if !host.is_empty() && Authority::try_from(host.as_bytes()).is_err() => {
            Err(bad_request("400 Bad Request: malformed Host header"))
        }
        _ => Ok(()),
    }
}

/// The first three steps of http-api.md §9.3 for the path as sent: its percent signs, characters
/// that do not print, and `//`, `/./` and `/../`.
pub(crate) fn check_path(config: &Config, req: &Request) -> Result<(), Response> {
    let path = req.uri().path();
    let decoded = decode(path).ok_or_else(|| bad_request("400 Bad Request"))?;
    let filter = !config.disable_http_unprintable_char_filter;
    if filter && String::from_utf8_lossy(&decoded).contains(unprintable) {
        return Err(StatusCode::BAD_REQUEST.into_response());
    }
    let clean = clean(path);
    // `*` and an empty path are no paths.
    if clean == path || !path.starts_with('/') {
        return Ok(());
    }
    Err(redirect(req, clean))
}

// ruling: M5-Q33
fn unprintable(c: char) -> bool {
    c.is_control()
        || (c.is_whitespace() && c != ' ')
        || matches!(c, '\u{ad}' | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}')
        || matches!(c, '\u{2060}'..='\u{206f}' | '\u{feff}')
}

/// `path` without empty, `.` and `..` segments; a slash at the end stays.
fn clean(path: &str) -> String {
    let mut segments = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            segment => segments.push(segment),
        }
    }
    let mut clean = format!("/{}", segments.join("/"));
    if path.ends_with('/') && clean.len() > 1 {
        clean.push('/');
    }
    clean
}

/// The 307 to `path`, whose encoding stays as sent (ruling M5-Q16), but for what a browser or
/// the link in the body would read as something else: `/\host` is another host to a browser.
fn redirect(req: &Request, path: String) -> Response {
    const ENCODED: &AsciiSet = &CONTROLS.add(b'\\').add(b'"').add(b'<').add(b'>');
    let mut to = path;
    if let Some(query) = req.uri().query() {
        to = format!("{to}?{query}");
    }
    let to = utf8_percent_encode(&to, ENCODED).to_string();
    let mut res = StatusCode::TEMPORARY_REDIRECT.into_response();
    if req.method() == Method::GET {
        let link = to.replace('&', "&amp;");
        let body = format!("<a href=\"{link}\">Temporary Redirect</a>.\n\n");
        res = (StatusCode::TEMPORARY_REDIRECT, Html(body)).into_response();
    }
    if let Ok(to) = HeaderValue::from_str(&to) {
        res.headers_mut().insert(header::LOCATION, to);
    }
    res
}

/// `http_config.response_headers`. The config has checked names and values; of names that differ
/// only in case the last counts.
pub(crate) fn own_headers(config: &HttpConfig) -> HeaderMap {
    let mut own = HeaderMap::new();
    for (name, value) in &config.response_headers {
        let name = HeaderName::from_bytes(name.as_bytes());
        if let (Ok(name), Ok(value)) = (name, HeaderValue::from_bytes(value.as_bytes())) {
            own.insert(name, value);
        }
    }
    own
}

/// Adds `own` to an answer. What the route has set itself wins, but for `Vary` (http-api.md
/// §9.12).
pub(crate) fn add_own_headers(headers: &mut HeaderMap, own: &HeaderMap) {
    for (name, value) in own {
        if name == header::VARY || !headers.contains_key(name) {
            headers.insert(name, value.clone());
        }
    }
}

/// The answer to a path that is no route (http-api.md §3.6).
pub(crate) async fn unknown_path(uri: Uri) -> Response {
    let (status, body) = match uri.path() {
        "/" => (
            StatusCode::OK,
            "Consul Agent: UI disabled. To enable, set ui_config.enabled=true in the agent configuration and restart.",
        ),
        path if path.starts_with("/v1/") => (
            StatusCode::NOT_FOUND,
            "Invalid URL path: not a recognized HTTP API endpoint\n",
        ),
        _ => (
            StatusCode::NOT_FOUND,
            "Invalid URL path: if attempting to use the HTTP API, ensure the path starts with '/v1/'\n",
        ),
    };
    text(status, body)
}

/// A known route: `handler` for `methods`, which `Allow` lists in this order, with the standard
/// headers, a parsed [`Query`] in the extensions, `?pretty` and compression. The one way to add
/// a route; `clippy.toml` refuses `Router::route`.
///
/// A layer, since axum by itself answers HEAD with the GET handler.
pub(crate) fn route(
    path: &str,
    methods: &'static [Method],
    handler: MethodRouter<Api>,
) -> Router<Api> {
    let handler = handler.layer(from_fn(move |req, next| known(methods, req, next)));
    #[expect(clippy::disallowed_methods, reason = "with what every route shares")]
    Router::new().route(path, handler)
}

/// [`route`] for `prefix`, which ends in a slash, and every path below it; [`param`] or [`rest`]
/// reads what follows.
pub(crate) fn route_below(
    prefix: &str,
    methods: &'static [Method],
    handler: MethodRouter<Api>,
) -> Router<Api> {
    let below = route(&format!("{prefix}{{*rest}}"), methods, handler.clone());
    route(prefix, methods, handler).merge(below)
}

async fn known(methods: &[Method], mut req: Request, next: Next) -> Response {
    let gzip = accepts_gzip(req.headers());
    let (res, pretty) = match admit(methods, &req) {
        Ok(query) => {
            let pretty = query.flag("pretty");
            req.extensions_mut().insert(query);
            (next.run(req).await, pretty)
        }
        Err(answer) => (answer, false),
    };
    let mut res = finish(res, pretty, gzip).await;
    let headers = res.headers_mut();
    // http-api.md §3.1.
    let accept_encoding = HeaderValue::from_static("Accept-Encoding");
    headers.insert(header::VARY, accept_encoding);
    let policy = HeaderName::from_static("x-consul-default-acl-policy");
    headers.insert(policy, HeaderValue::from_static("allow"));
    res
}

/// The request's query, or the answer that needs no handler.
fn admit(methods: &[Method], req: &Request) -> Result<Query, Response> {
    let method = req.method();
    if !methods.contains(method) {
        // http-api.md §3.5.
        let mut res = if method == Method::OPTIONS {
            let empty = "application/json; charset=utf-8";
            [(header::CONTENT_TYPE, empty)].into_response()
        } else {
            let problem = format!("method {method} not allowed");
            text(StatusCode::METHOD_NOT_ALLOWED, problem)
        };
        let names = std::iter::once("OPTIONS").chain(methods.iter().map(Method::as_str));
        let allow = names.collect::<Vec<_>>().join(",");
        if let Ok(allow) = HeaderValue::from_str(&allow) {
            res.headers_mut().insert(header::ALLOW, allow);
        }
        return Err(res);
    }
    // http-api.md §9.10.
    let query = Query::parse(req.uri().query())
        .ok_or_else(|| text(StatusCode::INTERNAL_SERVER_ERROR, ""))?;
    refuse_enterprise(req.uri().path(), &query)?;
    Ok(query)
}

/// `ns` and `partition` may be empty only, but the status routes ignore them (http-api.md §3.3,
/// §9.10).
fn refuse_enterprise(path: &str, query: &Query) -> Result<(), Response> {
    if path.starts_with("/v1/status/") {
        return Ok(());
    }
    for (key, feature) in [("ns", "Namespaces are"), ("partition", "Partitions are")] {
        if query.get(key).is_some_and(|v| !v.is_empty()) {
            return Err(text(
                StatusCode::BAD_REQUEST,
                format!(
                    "Invalid query parameter: \"{key}\" - {feature} a Consul Enterprise feature"
                ),
            ));
        }
    }
    Ok(())
}

/// The shortest body that is compressed (http-api.md §9.2).
const GZIP_FROM: usize = 1_400;
/// How many [`LARGE`] bodies are compressed at once, each in a job off the runtime's threads
/// (ARC-3). A job goes on when its client is gone, so without a limit abandoned requests would pile
/// up jobs, each with its body (unsu value).
static ENCODERS: Semaphore = Semaphore::const_new(4);

/// `?pretty` for JSON, then gzip (http-api.md §3.1, §9.2), for a body that is held in memory;
/// another goes out as it is.
async fn finish(res: Response, pretty: bool, gzip: bool) -> Response {
    let (mut parts, body) = res.into_parts();
    let kind = parts.headers.get(header::CONTENT_TYPE);
    let pretty = pretty && kind.is_some_and(|t| t.as_bytes().starts_with(b"application/json"));
    let in_memory = body.size_hint().exact().is_some_and(|n| n > 0);
    if !in_memory || !(pretty || gzip) {
        return Response::from_parts(parts, body);
    }
    let Ok(mut body) = to_bytes(body, usize::MAX).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if pretty {
        // ruling: M5-Q31
        let max = 8 * body.len() + 65_536;
        body = offload(body.len() > LARGE, move || {
            indent(&body, max).map_or(body, Bytes::from)
        })
        .await;
    }
    let mut zipped = None;
    if gzip && body.len() > LARGE {
        let plain = body.clone();
        if let Ok(slot) = ENCODERS.acquire().await {
            let job = tokio::task::spawn_blocking(move || {
                let _slot = slot;
                Coding::Gzip.encode(&plain).ok()
            });
            zipped = job.await.ok().flatten();
        }
    } else if gzip && body.len() >= GZIP_FROM {
        zipped = Coding::Gzip.encode(&body).ok();
    }
    if let Some(zipped) = zipped {
        let gzip = HeaderValue::from_static(Coding::Gzip.name());
        parts.headers.insert(header::CONTENT_ENCODING, gzip);
        body = zipped.into();
    }
    parts
        .headers
        .insert(header::CONTENT_LENGTH, body.len().into());
    Response::from_parts(parts, body.into())
}

/// Whether the first `Accept-Encoding` line names `gzip` with a `q` above 0; an unreadable `q`
/// counts as 0 (http-api.md §9.2). That `Q` is `q` is unsu's choice.
fn accepts_gzip(headers: &HeaderMap) -> bool {
    let accepted = headers.get(header::ACCEPT_ENCODING);
    let accepted = accepted.and_then(|v| v.to_str().ok()).unwrap_or_default();
    accepted.split(',').any(|element| {
        let mut parts = element.split(';').map(str::trim);
        let named = parts.next().is_some_and(|n| n.eq_ignore_ascii_case("gzip"));
        let mut parameters = parts.filter_map(|p| p.split_once('='));
        let q = parameters.find(|(name, _)| name.eq_ignore_ascii_case("q"));
        named && q.is_none_or(|(_, q)| q.parse::<f64>().is_ok_and(|q| q > 0.0))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::body::Body;

    use super::*;

    async fn body(res: Response) -> Vec<u8> {
        to_bytes(res.into_body(), usize::MAX).await.unwrap().into()
    }

    // req: API-002
    #[tokio::test]
    async fn floats_are_written_as_recorded() {
        let res = json(
            [0.0, 1.0, 1.5, 0.0001, -0.25, 0.1 + 0.2, 1e300, f64::NAN],
            0,
        )
        .await;
        let want = "[0,1,1.5,0.0001,-0.25,0.30000000000000004,1e+300,null]";
        assert_eq!(body(res).await, want.as_bytes());
        // Not recorded; unsu's choice, `-0` too.
        let res = json([-0.0, 1e-6, 1e-7, 1e20, 1e21], 0).await;
        let want = "[-0,0.000001,1e-7,100000000000000000000,1e+21]";
        assert_eq!(body(res).await, want.as_bytes());
        let res = json([0.0, 1.0, 0.1, -0.0, 1e-7, 1e21, f32::NAN], 0).await;
        assert_eq!(body(res).await, b"[0,1,0.1,-0,1e-7,1e+21,null]");
    }

    // req: API-001, API-004
    #[tokio::test]
    async fn enterprise_parameters_are_refused() {
        let check = |path: &str, q: &str| refuse_enterprise(path, &Query::parse(Some(q)).unwrap());
        for (q, want) in [
            (
                "ns=default",
                "Invalid query parameter: \"ns\" - Namespaces are a Consul Enterprise feature",
            ),
            (
                "partition=x",
                "Invalid query parameter: \"partition\" - Partitions are a Consul Enterprise feature",
            ),
        ] {
            let res = check("/v1/kv/a", q).unwrap_err();
            assert_eq!(res.status(), StatusCode::BAD_REQUEST);
            assert_eq!(body(res).await, want.as_bytes());
            assert!(check("/v1/status/leader", q).is_ok());
        }
        assert!(check("/v1/kv/a", "ns=&partition=").is_ok());
    }

    // req: ARC-6, API-004
    #[tokio::test]
    async fn over_the_cap_the_body_stays_plain() {
        let nested = ["[".repeat(1_000), "]".repeat(1_000)].concat();
        let res = || ([(header::CONTENT_TYPE, "application/json")], nested.clone());
        let got = finish(res().into_response(), true, false).await;
        assert_eq!(got.headers()[header::CONTENT_LENGTH], "2000");
        assert_eq!(body(got).await, nested.as_bytes());
    }

    // req: API-003
    #[tokio::test]
    async fn the_rest_of_a_path_is_decoded_once() {
        let rest = |path: &str| rest(&path.parse().unwrap(), "/v1/catalog/node/");
        for (sent, want) in [
            ("", ""),
            ("a%2Fb", "a/b"),
            ("a/b/", "a/b/"),
            ("%2E%2E", ".."),
            ("a%252Fb", "a%2Fb"),
            ("a+b%20c", "a+b c"),
        ] {
            let got = rest(&format!("/v1/catalog/node/{sent}?x=y")).unwrap();
            assert_eq!(got, want, "{sent}");
        }
        let res = rest("/v1/catalog/node/%ff").unwrap_err();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(body(res).await, b"The path must be valid UTF-8");
    }

    // req: ARC-3, API-002, API-004
    #[tokio::test(flavor = "multi_thread")]
    async fn large_json_waits_for_a_permit() {
        use std::sync::mpsc::channel;

        // ruling: M5-Q40: all four are taken.
        let (started, running) = channel();
        let release: Vec<_> = (0..4)
            .map(|_| {
                let (release, released) = channel::<()>();
                let started = started.clone();
                tokio::spawn(offload(true, move || {
                    started.send(()).unwrap();
                    // Ends when `release` is dropped.
                    let _ = released.recv();
                }));
                release
            })
            .collect();
        for _ in 0..4 {
            running.recv().unwrap();
        }
        let list = || vec![0_u8; LARGE];
        let pretty = |len: usize| {
            let kind = [(header::CONTENT_TYPE, "application/json")];
            finish((kind, "1".repeat(len)).into_response(), true, false)
        };
        let short = Duration::from_millis(100);
        let small = json(list(), LARGE - 1).await;
        assert_eq!(small.status(), StatusCode::OK);
        assert_eq!(pretty(LARGE).await.status(), StatusCode::OK);
        let (large, large_pretty) = (json(list(), LARGE), pretty(LARGE + 1));
        tokio::pin!(large, large_pretty);
        assert!(tokio::time::timeout(short, &mut large).await.is_err());
        assert!(
            tokio::time::timeout(short, &mut large_pretty)
                .await
                .is_err()
        );
        drop(release);
        assert_eq!(body(large.await).await, body(small).await);
        assert_eq!(large_pretty.await.status(), StatusCode::OK);
    }

    // req: API-008
    #[test]
    fn accept_encoding_values_as_recorded() {
        let accepts = |values: &[&'static str]| {
            let values = values.iter().map(|v| HeaderValue::from_static(v));
            accepts_gzip(&values.map(|v| (header::ACCEPT_ENCODING, v)).collect())
        };
        for value in [
            "gzip",
            "GZIP",
            "gzip;q=1",
            "gzip; q=0.5",
            "gzip;q=0.001",
            "gzip;q=1.5",
            "gzip;level=1",
            "deflate, gzip",
            "gzip, deflate, br",
            "gzip;q=0.1, identity;q=1",
            "gzip,",
            "  gzip  ",
        ] {
            assert!(accepts(&[value]), "{value:?}");
        }
        for value in [
            "",
            "identity",
            "deflate",
            "br",
            "zstd",
            "x-gzip",
            "*",
            "*;q=0",
            "gzip;q=0",
            "gzip;q=0.0",
            "gzip;q=0.000",
            "gzip;q=-1",
            "gzip;q=abc",
            "gzip;q=",
            "gzip;q=0, *",
            "identity;q=0",
            "gzip;q=0, identity;q=0",
        ] {
            assert!(!accepts(&[value]), "{value:?}");
        }
        // Not recorded; unsu's choice.
        assert!(!accepts(&["gzip;Q=0"]) && accepts(&["gzip;Q=1"]));
        assert!(!accepts(&[]));
        assert!(!accepts(&["deflate", "gzip"]));
        assert!(accepts(&["gzip", "deflate"]));
    }

    /// The answer to a client that accepts gzip, and its body, decoded when it is encoded.
    async fn zipped(res: Response, pretty: bool) -> (bool, Vec<u8>) {
        use std::io::Read as _;
        let kind = res.headers()[header::CONTENT_TYPE].clone();
        let res = finish(res, pretty, true).await;
        assert_eq!(res.headers()[header::CONTENT_TYPE], kind);
        let length = res.headers()[header::CONTENT_LENGTH].clone();
        let encoding = res.headers().get(header::CONTENT_ENCODING).cloned();
        let sent = body(res).await;
        assert_eq!(length, sent.len().to_string());
        let Some(encoding) = encoding else {
            return (false, sent);
        };
        assert_eq!(encoding, "gzip");
        let mut plain = Vec::new();
        let mut gz = flate2::read::GzDecoder::new(&*sent);
        gz.read_to_end(&mut plain).unwrap();
        (true, plain)
    }

    // req: API-008
    #[tokio::test]
    async fn gzip_starts_at_1400_bytes() {
        for (len, gzip) in [(1_399, false), (1_400, true)] {
            let body = "x".repeat(len);
            let got = zipped(text(StatusCode::OK, body.clone()), false).await;
            assert_eq!(got, (gzip, body.into_bytes()), "{len}");
            // Two bytes are the quotes.
            let got = zipped(json("x".repeat(len - 2), 0).await, false).await;
            assert_eq!((got.0, got.1.len()), (gzip, len));
        }
    }

    // req: API-008, ARC-3
    #[tokio::test]
    async fn gzip_decodes_to_the_plain_body() {
        // 100 000 numbers are encoded on a thread of their own.
        for n in [500, 100_000] {
            let list: Vec<u32> = (0..n).collect();
            let plain = serde_json::to_vec(&list).unwrap();
            assert_eq!(
                zipped(json(&list, plain.len()).await, false).await,
                (true, plain.clone())
            );
            let pretty = indent(&plain, usize::MAX).unwrap();
            assert_eq!(
                zipped(json(&list, plain.len()).await, true).await,
                (true, pretty)
            );
            let error = "e".repeat(plain.len());
            let res = text(StatusCode::BAD_REQUEST, error.clone());
            assert_eq!(zipped(res, true).await, (true, error.into_bytes()));
        }
    }

    /// A body that counts itself while something holds it.
    struct Held(Arc<AtomicUsize>, Vec<u8>);

    impl AsRef<[u8]> for Held {
        fn as_ref(&self) -> &[u8] {
            &self.1
        }
    }

    impl Drop for Held {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    // req: ARC-6, API-008
    #[tokio::test]
    async fn dropped_requests_leave_few_jobs_behind() {
        let held = Arc::new(AtomicUsize::new(0));
        let list = serde_json::to_vec(&(0..200_000).collect::<Vec<u32>>()).unwrap();
        let answer = || {
            held.fetch_add(1, Ordering::SeqCst);
            let body = Bytes::from_owner(Held(Arc::clone(&held), list.clone()));
            let json = [(header::CONTENT_TYPE, "application/json")];
            finish((json, body).into_response(), true, true)
        };
        for _ in 0..50 {
            // Polled once, then dropped, as when the client goes away.
            let gone = tokio::time::timeout(Duration::ZERO, answer()).await;
            assert!(gone.is_err());
        }
        // Only a job that runs still holds a body.
        assert!(held.load(Ordering::SeqCst) <= 4, "{held:?}");
        // They give their places back.
        for _ in 0..5 {
            let res = answer().await;
            assert_eq!(res.headers()[header::CONTENT_ENCODING], "gzip");
        }
        while held.load(Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    // req: API-008, ARC-6
    #[tokio::test]
    async fn a_body_that_is_not_in_memory_goes_out_as_it_is() {
        use http_body_util::{BodyExt as _, Full};
        // `MapFrame` does not know its length.
        let streamed = Full::new(Bytes::from(vec![b'x'; 2_000])).map_frame(|f| f);
        let res = finish(Body::new(streamed).into_response(), true, true).await;
        assert_eq!(res.headers().len(), 0);
        assert_eq!(body(res).await, [b'x'; 2_000]);
    }

    // req: ARC-6
    #[tokio::test]
    async fn what_is_no_json_is_a_500() {
        let res = json(std::collections::BTreeMap::from([((1, 2), 3)]), 0).await;
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body(res).await, b"unsu: cannot encode the answer");
    }
}
