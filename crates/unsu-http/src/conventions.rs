//! What every route shares: the checks of `Host` and the path, methods, the standard headers,
//! `?pretty`, compression and `response_headers`.

use std::io;
use std::sync::Arc;
use std::time::Instant;

use axum::Router;
use axum::body::{Body, Bytes, HttpBody as _, to_bytes};
use axum::extract::Request;
use axum::http::response::Parts;
use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version, header};
use axum::middleware::{Next, from_fn};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{MethodRouter, any};
use hyper::ext::ReasonPhrase;
use kiyome_http::{Coding, indent};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use serde::Serialize;
use serde_json::ser::{CompactFormatter, Formatter, Serializer};
use tokio::sync::Semaphore;
use unsu_config::{Config, HttpConfig};
use unsu_server::{LARGE, Permit};
use unsu_structs::unprintable;
use unsu_telemetry::metrics;

use crate::budget::Charge;
use crate::params::{Query, decode};
use crate::routes::event::FIRE;
use crate::{Api, ConnInfo};

/// `body` as JSON with Go's numbers.
pub(crate) fn encode<T: Serialize>(body: &T) -> serde_json::Result<Vec<u8>> {
    let mut out = Vec::new();
    body.serialize(&mut Serializer::with_formatter(&mut out, Numbers))?;
    Ok(out)
}

/// 200 with `body` as JSON (http-api.md §3.1), made under the permit of `charge`, which goes on
/// with the answer.
pub(crate) fn json<T: Serialize>(body: T, charge: Charge) -> Response {
    let encoded = charge.permit.run(|| {
        // Dropped there too.
        let body = body;
        encode(&body)
    });
    match encoded {
        Ok(out) => charge.on(([(header::CONTENT_TYPE, "application/json")], out).into_response()),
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

/// 200 with an empty body (http-api.md §3.1).
pub(crate) fn no_content() -> Response {
    let empty = "application/json; charset=utf-8";
    [(header::CONTENT_TYPE, empty)].into_response()
}

/// `text` as `text/plain; charset=utf-8`, which axum sets for a string (http-api.md §3.1).
pub(crate) fn text(status: StatusCode, text: impl Into<String>) -> Response {
    (status, text.into()).into_response()
}

/// A 413 whose status line is Consul's (http-api.md §9.14).
pub(crate) fn too_large(problem: impl Into<String>) -> Response {
    const REASON: ReasonPhrase = ReasonPhrase::from_static(b"Request Entity Too Large");
    let mut res = text(StatusCode::PAYLOAD_TOO_LARGE, problem);
    res.extensions_mut().insert(REASON);
    res
}

/// The answer in place of that of a write which was applied, when there is no room for it (ruling
/// M5-Q68). Not the 503: that asks for a second try, which would write again.
pub(crate) fn applied() -> Response {
    // unsu text
    let problem = "unsu: the transaction was applied, only its answer is missing: other large \
                   answers take all the memory there is for them; do not send it again";
    text(StatusCode::INTERNAL_SERVER_ERROR, problem)
}

/// In the extensions of an answer: without room for it, it becomes [`applied`].
#[derive(Clone)]
pub(crate) struct Applied;

/// In the extensions of an answer: it goes out without the ACL header (http-api.md §9.14).
#[derive(Clone)]
pub(crate) struct NoPolicy;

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
fn bad_request_close(problem: &'static str) -> Response {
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
    bad_request_close("400 Bad Request: a # in the URL must be sent as %23")
}

/// The 501 for a `Transfer-Encoding` that is not `chunked` alone (http-api.md §9.23). hyper looks
/// at its last word only and would hand out the rest as the body.
pub(crate) fn check_transfer_encoding(headers: &HeaderMap) -> Result<(), Response> {
    let mut values = headers.get_all(header::TRANSFER_ENCODING).iter();
    let chunked = |v: &HeaderValue| v.as_bytes().trim_ascii().eq_ignore_ascii_case(b"chunked");
    if values.next().is_none_or(chunked) && values.next().is_none() {
        return Ok(());
    }
    let mut res = text(StatusCode::NOT_IMPLEMENTED, "Unsupported transfer encoding");
    let close = HeaderValue::from_static("close");
    res.headers_mut().insert(header::CONNECTION, close);
    Err(res)
}

/// The 400 for a missing or malformed `Host`, with `compat_mode` too (http-api.md §9.9, §9.12;
/// ruling M5-Q10). An empty one passes.
pub(crate) fn check_host(req: &Request) -> Result<(), Response> {
    let mut hosts = req.headers().get_all(header::HOST).iter();
    match (hosts.next(), hosts.next()) {
        (None, _) if req.version() == Version::HTTP_11 => Err(bad_request_close(
            "400 Bad Request: missing required Host header",
        )),
        (Some(_), Some(_)) => Err(bad_request_close("400 Bad Request")),
        (Some(host), None) if !host.is_empty() && Authority::try_from(host.as_bytes()).is_err() => {
            Err(bad_request_close("400 Bad Request: malformed Host header"))
        }
        _ => Ok(()),
    }
}

/// The first three steps of http-api.md §9.3 for the path as sent: its percent signs, characters
/// that do not print, and `//`, `/./` and `/../`.
pub(crate) fn check_path(config: &Config, req: &Request) -> Result<(), Response> {
    let path = req.uri().path();
    let decoded = decode(path).ok_or_else(|| bad_request_close("400 Bad Request"))?;
    let filter = !config.disable_http_unprintable_char_filter;
    if filter && String::from_utf8_lossy(&decoded).contains(unprintable) {
        return Err(StatusCode::BAD_REQUEST.into_response());
    }
    // agent-operations.md §3.
    if path == FIRE.trim_end_matches('/') {
        return Err(redirect(req, FIRE.to_owned()));
    }
    let clean = clean(path);
    // `*` and an empty path are no paths.
    if clean == path || !path.starts_with('/') {
        return Ok(());
    }
    Err(redirect(req, clean))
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
    path: &'static str,
    methods: &'static [Method],
    handler: MethodRouter<Api>,
) -> Router<Api> {
    add(path, path, move |_| methods, handler)
}

/// [`route_below`] where the path decides on the methods: `methods` gives them for a request's.
pub(crate) fn route_by(
    prefix: &'static str,
    methods: impl Fn(&Uri) -> &'static [Method] + Copy + Send + Sync + 'static,
    handler: MethodRouter<Api>,
) -> Router<Api> {
    let below = add(
        &format!("{prefix}{{*rest}}"),
        prefix,
        methods,
        handler.clone(),
    );
    add(prefix, prefix, methods, handler).merge(below)
}

/// `name` is the path in the metrics, without what a request chose.
fn add(
    path: &str,
    name: &'static str,
    methods: impl Fn(&Uri) -> &'static [Method] + Copy + Send + Sync + 'static,
    handler: MethodRouter<Api>,
) -> Router<Api> {
    // Never asked, since `known` refuses what is not listed. But with it axum adds no `Allow` of
    // its own to that refusal.
    let no_handler = any(async move |method: Method, uri: Uri| {
        debug_assert!(!methods(&uri).contains(&method), "{method} has no handler");
        // unsu text
        let problem = "unsu: this method has no handler";
        text(StatusCode::INTERNAL_SERVER_ERROR, problem)
    });
    let handler = no_handler.merge(handler);
    let handler = handler.layer(from_fn(move |req: Request, next| {
        known(name, methods(req.uri()), req, next)
    }));
    #[expect(clippy::disallowed_methods, reason = "with what every route shares")]
    Router::new().route(path, handler)
}

/// [`route`] for `prefix`, which ends in a slash, and every path below it; [`param`] or [`rest`]
/// reads what follows.
pub(crate) fn route_below(
    prefix: &'static str,
    methods: &'static [Method],
    handler: MethodRouter<Api>,
) -> Router<Api> {
    route_by(prefix, move |_| methods, handler)
}

/// The 307 from `prefix` without its slash (http-api.md §9.3; agent-operations.md §3), bare as recorded.
pub(crate) fn slash_missing(prefix: &'static str) -> Router<Api> {
    let to = any(async move |req: Request| redirect(&req, prefix.to_owned()));
    #[expect(clippy::disallowed_methods, reason = "no route, only the way to one")]
    Router::new().route(prefix.trim_end_matches('/'), to)
}

async fn known(name: &'static str, methods: &[Method], mut req: Request, next: Next) -> Response {
    let (start, method) = (Instant::now(), method_name(req.method()));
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
    let no_policy = res.extensions_mut().remove::<NoPolicy>().is_some();
    let headers = res.headers_mut();
    // http-api.md §3.1.
    let accept_encoding = HeaderValue::from_static("Accept-Encoding");
    headers.insert(header::VARY, accept_encoding);
    if !no_policy {
        let policy = HeaderName::from_static("x-consul-default-acl-policy");
        headers.insert(policy, HeaderValue::from_static("allow"));
    }
    // ruling: M13-Q14
    let labels = [("method", method), ("path", name)];
    metrics::sample("api.http", labels, start.elapsed().as_secs_f64() * 1000.0);
    res
}

/// `method` for a metric: a client can send any word.
fn method_name(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::PUT => "PUT",
        Method::POST => "POST",
        Method::DELETE => "DELETE",
        Method::PATCH => "PATCH",
        Method::OPTIONS => "OPTIONS",
        _ => "OTHER",
    }
}

/// The request's query, or the answer that needs no handler. The order of the checks is that of
/// http-api.md §9.12.
fn admit(methods: &[Method], req: &Request) -> Result<Query, Response> {
    // http-api.md §9.10, §9.12: before the method.
    let query = Query::parse(req.uri().query())
        .ok_or_else(|| text(StatusCode::INTERNAL_SERVER_ERROR, ""))?;
    let Some(config) = req.extensions().get::<Arc<Config>>() else {
        // unsu text
        let problem = "unsu: nothing says who may send this request";
        return Err(text(StatusCode::INTERNAL_SERVER_ERROR, problem));
    };
    let rules = &config.http_config;
    if is_blocked(rules, req.uri().path()) {
        let problem = "Endpoint is blocked by agent configuration";
        return Err(text(StatusCode::FORBIDDEN, problem));
    }
    let method = req.method();
    if !methods.contains(method) {
        // http-api.md §3.5; below `/v1/query/` §9.24.
        let is_below_query = req.uri().path().starts_with("/v1/query/");
        let mut names: Vec<_> = methods.iter().map(Method::as_str).collect();
        if method == Method::OPTIONS || !is_below_query {
            names.insert(0, "OPTIONS");
        }
        let mut res = if method != Method::OPTIONS {
            let problem = format!("method {method} not allowed");
            text(StatusCode::METHOD_NOT_ALLOWED, problem)
        } else if is_below_query {
            // Its type is not recorded.
            ([(header::CONTENT_TYPE, "application/json")], "{}").into_response()
        } else {
            no_content()
        };
        let allow = names.join(",");
        if let Ok(allow) = HeaderValue::from_str(&allow) {
            res.headers_mut().insert(header::ALLOW, allow);
        }
        return Err(res);
    }
    if method != Method::GET && !may_write(rules, req.extensions().get()) {
        return Err(text(StatusCode::FORBIDDEN, RESTRICTED));
    }
    refuse_enterprise(method, req.uri().path(), &query)?;
    Ok(query)
}

/// Whether an entry of `block_endpoints` is the beginning of the decoded path, not of the key that
/// the path is cleaned to (http-api.md §9.12; ruling M5-Q57).
fn is_blocked(rules: &HttpConfig, path: &str) -> bool {
    let mut entries = rules.block_endpoints.iter();
    decode(path).is_none_or(|path| entries.any(|entry| path.starts_with(entry.as_bytes())))
}

/// http-api.md §9.12
pub(crate) const RESTRICTED: &str = "Access is restricted";

/// Whether `allow_write_http_from` lets in the other end of the connection; no header counts
/// (http-api.md §9.12).
pub(crate) fn may_write(rules: &HttpConfig, conn: Option<&ConnInfo>) -> bool {
    let allowed = &rules.allow_write_http_from;
    allowed.is_empty()
        || conn.is_some_and(|c| allowed.iter().any(|cidr| cidr.contains(c.client().ip())))
}

/// `ns` and `partition` may be empty only, but the status routes, a transaction, a snapshot, the
/// routes of queries and of the operator, and three of the agent ignore them, but for `partition` on
/// two (agent.md §4.5; http-api.md §3.3, §9.10, §9.18, §9.26; rulings M5-Q52, Q81;
/// `fixtures/api/server-agent/logs/w20-1.txt`).
fn refuse_enterprise(method: &Method, path: &str, query: &Query) -> Result<(), Response> {
    const IGNORED_BELOW: [&str; 4] = [
        "/v1/status/",
        "/v1/query/",
        "/v1/operator/raft/",
        "/v1/operator/autopilot/",
    ];
    let ignored = match path {
        "/v1/txn" => method != Method::GET,
        "/v1/query" | "/v1/snapshot" | "/v1/agent/self" | "/v1/agent/members"
        | "/v1/agent/host" => true,
        _ => IGNORED_BELOW.iter().any(|below| path.starts_with(below)),
    };
    let reads_partition = matches!(
        path,
        "/v1/operator/raft/transfer-leader" | "/v1/agent/members"
    );
    for (key, feature) in [("ns", "Namespaces are"), ("partition", "Partitions are")] {
        let ignored = ignored && !(key == "partition" && reads_partition);
        if !ignored && query.get(key).is_some_and(|v| !v.is_empty()) {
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
/// (ARC-3); beside them such a body goes out plain (ruling M5-Q43). A job goes on when its client
/// is gone, so without a limit abandoned requests would pile up jobs, each with its body (unsu
/// value).
static ENCODERS: Semaphore = Semaphore::const_new(4);

/// `?pretty` for JSON, then gzip (http-api.md §3.1, §9.2), for a body that is held in memory;
/// another goes out as it is. A large one is charged with the size it has, until it is sent, and
/// is a 503 where there is no room for it (ruling M5-Q43), or [`applied`].
async fn finish(mut res: Response, pretty: bool, gzip: bool) -> Response {
    let charge = Charge::of(&mut res);
    let is_applied = res.extensions_mut().remove::<Applied>().is_some();
    let (parts, body) = res.into_parts();
    let kind = parts.headers.get(header::CONTENT_TYPE);
    let pretty = pretty && kind.is_some_and(|t| t.as_bytes().starts_with(b"application/json"));
    let in_memory = |n| n > 0 && (pretty || gzip || n > LARGE as u64);
    if !body.size_hint().exact().is_some_and(in_memory) {
        return Response::from_parts(parts, body);
    }
    finish_charged(parts, body, charge, pretty, gzip)
        .await
        .unwrap_or_else(|refusal| if is_applied { applied() } else { refusal })
}

async fn finish_charged(
    mut parts: Parts,
    body: Body,
    charge: Option<Charge>,
    pretty: bool,
    gzip: bool,
) -> Result<Response, Response> {
    let body = to_bytes(body, usize::MAX).await;
    let mut body = body.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    let mut charge = charge.map_or_else(|| Charge::new(0), Ok)?;
    charge.resize(body.len())?;
    if pretty {
        // ruling: M5-Q31
        let max = 8 * body.len() + 65_536;
        if !charge.permit.is_long() {
            charge.permit = Permit::acquire(body.len() > LARGE).await;
        }
        let indented = move || indent(&body, max).map_or(body, Bytes::from);
        body = charge.permit.run(indented);
        charge.resize(body.len())?;
    }
    // Made; from here on it waits for an encoder or for its client.
    charge.permit = Permit::default();
    charge.place = None;
    let mut zipped = None;
    if gzip && body.len() > LARGE {
        // ruling: M5-Q43: no queue.
        if let Ok(slot) = ENCODERS.try_acquire() {
            let plain = body.clone();
            // The job goes on without its client, and holds the charge for as long.
            let job = tokio::task::spawn_blocking(move || {
                let _slot = slot;
                (Coding::Gzip.encode(&plain).ok(), charge)
            });
            let done = job.await;
            // Only a job that panics fails.
            (zipped, charge) =
                done.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
        }
    } else if gzip && body.len() >= GZIP_FROM {
        zipped = Coding::Gzip.encode(&body).ok();
    }
    if let Some(zipped) = zipped {
        let gzip = HeaderValue::from_static(Coding::Gzip.name());
        parts.headers.insert(header::CONTENT_ENCODING, gzip);
        body = zipped.into();
        charge.resize(body.len())?;
    }
    let length = body.len().into();
    parts.headers.insert(header::CONTENT_LENGTH, length);
    Ok(Response::from_parts(parts, charge.hold(body).into()))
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::extract::State;
    use axum::routing::put;
    use tower::ServiceExt as _;

    use super::*;

    fn charge(size: usize) -> Charge {
        Charge::new(size).unwrap_or_else(|_| panic!("no room"))
    }

    async fn body(res: Response) -> Vec<u8> {
        to_bytes(res.into_body(), usize::MAX).await.unwrap().into()
    }

    // req: API-002
    #[tokio::test]
    async fn floats_are_written_as_recorded() {
        let res = json(
            [0.0, 1.0, 1.5, 0.0001, -0.25, 0.1 + 0.2, 1e300, f64::NAN],
            charge(0),
        );
        let want = "[0,1,1.5,0.0001,-0.25,0.30000000000000004,1e+300,null]";
        assert_eq!(body(res).await, want.as_bytes());
        // Not recorded; unsu's choice, `-0` too.
        let res = json([-0.0, 1e-6, 1e-7, 1e20, 1e21], charge(0));
        let want = "[-0,0.000001,1e-7,100000000000000000000,1e+21]";
        assert_eq!(body(res).await, want.as_bytes());
        let res = json([0.0, 1.0, 0.1, -0.0, 1e-7, 1e21, f32::NAN], charge(0));
        assert_eq!(body(res).await, b"[0,1,0.1,-0,1e-7,1e+21,null]");
    }

    // req: API-001, API-004
    #[tokio::test]
    async fn enterprise_parameters_are_refused() {
        let check = |method: &str, path: &str, q: &str| {
            let method = method.parse().unwrap();
            refuse_enterprise(&method, path, &Query::parse(Some(q)).unwrap())
        };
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
            // http-api.md §9.18.
            for (method, path) in [
                ("GET", "/v1/kv/a"),
                ("PUT", "/v1/kv/a"),
                ("DELETE", "/v1/kv/a"),
                ("PUT", "/v1/kv/v1/txn"),
                ("PUT", "/v1/session/renew/x"),
                ("PUT", "/v1/session/create"),
                ("PUT", "/v1/session/destroy/x"),
                ("PUT", "/v1/catalog/register"),
                ("PUT", "/v1/catalog/deregister"),
                ("PUT", "/v1/coordinate/update"),
            ] {
                let res = check(method, path, q).expect_err(path);
                assert_eq!(res.status(), StatusCode::BAD_REQUEST);
                assert_eq!(body(res).await, want.as_bytes());
            }
            for (method, path) in [
                ("GET", "/v1/status/leader"),
                ("PUT", "/v1/txn"),
                // `fixtures/api/server-agent/logs/w20-1.txt`
                ("GET", "/v1/query"),
                ("GET", "/v1/query/x/execute"),
                ("POST", "/v1/query"),
                ("PUT", "/v1/query/x"),
                ("DELETE", "/v1/query/x"),
                ("PUT", "/v1/operator/autopilot/configuration"),
                ("DELETE", "/v1/operator/raft/peer"),
            ] {
                assert!(check(method, path, q).is_ok(), "{method} {path}");
            }
        }
        // http-api.md §9.26
        let transfer = "/v1/operator/raft/transfer-leader";
        assert!(check("POST", transfer, "ns=x&partition=").is_ok());
        assert!(check("POST", transfer, "partition=x").is_err());
        assert!(check("PUT", "/v1/kv/a", "ns=&partition=").is_ok());
        let both = check("PUT", "/v1/kv/a", "partition=x&ns=x").unwrap_err();
        assert!(
            body(both)
                .await
                .starts_with(b"Invalid query parameter: \"ns\"")
        );
    }

    // req: API-003, API-008
    #[test]
    fn the_general_413_has_no_acl_header() {
        use crate::body::{Cap, bytes};
        use crate::routes::WriteArgs;
        use crate::support::{Cluster, Opts, config, sim};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let api = Api::new(
                c.server(1).unwrap(),
                config(&c.dir(1), "", ""),
                unsu_server::Gossip::default(),
            );
            for (cap, policy) in [(Cap::General, None), (Cap::Kv, Some("allow"))] {
                let handler = async move |(State(api), .., sent): WriteArgs| {
                    let read = bytes(&api.config.limits, sent, cap).await;
                    read.map_or_else(|refusal| refusal, IntoResponse::into_response)
                };
                let app = route("/", &[Method::PUT], put(handler)).with_state(api.clone());
                for (len, status) in [(524_288, 200), (524_289, 413)] {
                    let addr = "127.0.0.1:1".parse()?;
                    let request = Request::put("/")
                        .extension(ConnInfo::new(addr, addr))
                        .extension(Arc::clone(&api.config));
                    let request = request.body(Body::from(vec![b'x'; len])).unwrap();
                    let res = app.clone().oneshot(request).await.unwrap();
                    assert_eq!(res.status().as_u16(), status);
                    let header = |name| Some(res.headers().get(name)?.to_str().unwrap());
                    assert_eq!(header("vary"), Some("Accept-Encoding"));
                    let policy = if status == 200 { Some("allow") } else { policy };
                    // http-api.md §9.14.
                    assert_eq!(header("x-consul-default-acl-policy"), policy);
                }
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: API-004, ARC-6
    #[test]
    fn a_listed_method_without_a_handler_is_no_success() {
        use crate::support::{Cluster, Opts, config, sim};

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let api = Api::new(
                c.server(1).unwrap(),
                config(&c.dir(1), "", ""),
                unsu_server::Gossip::default(),
            );
            let config = Arc::clone(&api.config);
            let app = route("/", &[Method::GET, Method::PUT], put(async || "put")).with_state(api);
            let ask = |method| {
                let request = Request::builder().method(method).uri("/");
                let request = request.extension(Arc::clone(&config));
                tokio::spawn(app.clone().oneshot(request.body(Body::empty()).unwrap()))
            };
            // Without the config nobody gets in.
            let Ok(res) = app.clone().oneshot(Request::new(Body::empty())).await;
            assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let text = body(res).await;
            assert_eq!(text, b"unsu: nothing says who may send this request");
            let Ok(res) = ask(Method::PUT).await.unwrap();
            assert_eq!(body(res).await, b"put");
            let got = ask(Method::GET).await;
            if cfg!(debug_assertions) {
                assert!(got.unwrap_err().is_panic());
            } else {
                let Ok(res) = got.unwrap();
                assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
                assert_eq!(body(res).await, b"unsu: this method has no handler");
            }
            Ok(())
        });
        sim.run().unwrap();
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

    // req: ARC-3, ARC-6, API-002, API-004
    #[tokio::test(start_paused = true)]
    async fn a_large_answer_is_made_under_one_permit() {
        // ruling: M5-Q40, Q43: none of the four is free.
        let mut permits = Vec::new();
        for _ in 0..4 {
            permits.push(Permit::acquire(true).await);
        }
        let second = Duration::from_secs(1);
        let free = || async {
            let permit = Permit::acquire(true);
            tokio::time::timeout(second, permit).await.is_ok()
        };
        let list = vec![1_u8; LARGE];
        let mut reply = charge(LARGE + 1);
        reply.permit = permits.pop().unwrap();
        let made = json(&list, reply);
        assert!(!free().await);
        // `?pretty` waits for no second one, and what is made holds none.
        let done = tokio::time::timeout(second, finish(made, true, true)).await;
        assert!(free().await);
        assert_eq!(done.unwrap().status(), StatusCode::OK);
        // The JSON of a small reply that is large has to wait.
        permits.push(Permit::acquire(true).await);
        for (len, waits) in [(LARGE, false), (LARGE + 1, true)] {
            let kind = [(header::CONTENT_TYPE, "application/json")];
            let pretty = finish((kind, "1".repeat(len)).into_response(), true, false);
            let done = tokio::time::timeout(second, pretty).await;
            assert_eq!(done.is_err(), waits, "{len}");
        }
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
            let got = zipped(json("x".repeat(len - 2), charge(0)), false).await;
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
                zipped(json(&list, charge(plain.len())), false).await,
                (true, plain.clone())
            );
            let pretty = indent(&plain, usize::MAX).unwrap();
            assert_eq!(
                zipped(json(&list, charge(plain.len())), true).await,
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
    async fn a_large_answer_is_charged_until_it_is_dropped() {
        use crate::budget::{ALL, room};

        // ruling: M5-Q43: with the size it has at each step, in KiB.
        let used = || ALL - room();
        let kib = |res: &Response| {
            let len = res.headers()[header::CONTENT_LENGTH].to_str().unwrap();
            len.parse::<usize>().unwrap().div_ceil(1_024)
        };
        let list: Vec<u32> = (0..100_000).collect();
        let reply = charge(200 << 10);
        assert_eq!(used(), 200);
        let made = json(&list, reply);
        assert_eq!(used(), 200);
        let plain = finish(made, false, false).await;
        assert_eq!((used(), kib(&plain)), (576, 576));
        let pretty = finish(json(&list, charge(0)), true, false).await;
        assert_eq!(used(), 576 + kib(&pretty));
        drop(plain);
        assert_eq!(used(), kib(&pretty));
        let zipped = finish(json(&list, charge(0)), true, true).await;
        assert!(kib(&zipped) > 64 && kib(&zipped) < 576);
        assert_eq!(used(), kib(&pretty) + kib(&zipped));
        drop(pretty);
        // hyper holds the body, or a part of it.
        let sent = to_bytes(zipped.into_body(), usize::MAX).await.unwrap();
        let end = sent.slice(sent.len() - 1..);
        drop(sent);
        assert!(used() > 64);
        drop(end);
        assert_eq!(used(), 0);

        // No room: the 503 of a small answer.
        let others = charge((ALL - 300) << 10);
        for (pretty, gzip) in [(false, false), (true, true)] {
            let res = finish(json(&list, charge(0)), pretty, gzip).await;
            assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(res.headers().get(header::CONNECTION), None);
            assert!(body(res).await.starts_with(b"unsu: "));
            assert_eq!(room(), 300);
        }
        let small = finish(json(&list[..1_000], charge(0)), true, true).await;
        assert_eq!(small.status(), StatusCode::OK);
        drop(others);
    }

    // req: API-008, ARC-6
    #[tokio::test]
    async fn with_all_encoders_busy_a_large_body_goes_out_plain() {
        // ruling: M5-Q43
        let busy = ENCODERS.try_acquire_many(4).unwrap();
        for (len, gzip) in [(LARGE, true), (LARGE + 1, false)] {
            let text = text(StatusCode::OK, "x".repeat(len));
            assert_eq!(zipped(text, false).await, (gzip, vec![b'x'; len]), "{len}");
        }
        drop(busy);
        let text = text(StatusCode::OK, "x".repeat(LARGE + 1));
        assert!(zipped(text, false).await.0);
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
            finish((json, body).into_response(), false, true)
        };
        for i in 0..50 {
            // Polled once, then dropped, as when the client goes away.
            let gone = tokio::time::timeout(Duration::ZERO, answer()).await;
            // The fifth and later may go out plain at once.
            assert!(gone.is_err() || i >= 4);
        }
        // Only a job that runs still holds a body, and its charge.
        let jobs = held.load(Ordering::SeqCst);
        assert!((1..=4).contains(&jobs), "{jobs}");
        assert!(crate::budget::room() < crate::budget::ALL);
        let all_done = async || {
            while held.load(Ordering::SeqCst) > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        all_done().await;
        // They give their places back.
        for _ in 0..5 {
            let res = answer().await;
            assert_eq!(res.headers()[header::CONTENT_ENCODING], "gzip");
        }
        all_done().await;
        assert_eq!(crate::budget::room(), crate::budget::ALL);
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
        let res = json(std::collections::BTreeMap::from([((1, 2), 3)]), charge(0));
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body(res).await, b"unsu: cannot encode the answer");
    }
}
