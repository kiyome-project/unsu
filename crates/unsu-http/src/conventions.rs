//! What every route shares: the check of `Host`, methods, the standard headers, `?pretty` and
//! `response_headers`.

use axum::body::{HttpBody as _, to_bytes};
use axum::extract::Request;
use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version, header};
use axum::middleware::{Next, from_fn};
use axum::response::{IntoResponse as _, Response};
use axum::routing::MethodRouter;
use kiyome_http::indent;
use serde::Serialize;
use unsu_config::HttpConfig;

use crate::Api;
use crate::params::{Query, decode};

/// 200 with `body` as JSON (http-api.md §3.1).
pub(crate) fn json<T: Serialize>(body: &T) -> Response {
    match serde_json::to_vec(body) {
        Ok(body) => ([(header::CONTENT_TYPE, "application/json")], body).into_response(),
        // unsu text
        Err(_) => text(
            StatusCode::INTERNAL_SERVER_ERROR,
            "unsu: cannot encode the answer",
        ),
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
#[allow(dead_code, reason = "Task 6")]
pub(crate) fn rest(uri: &Uri, prefix: &str) -> Result<String, Response> {
    let sent = uri.path().strip_prefix(prefix).unwrap_or_default();
    let decoded = decode(sent).and_then(|bytes| String::from_utf8(bytes).ok());
    // unsu text
    decoded.ok_or_else(|| text(StatusCode::BAD_REQUEST, "The path must be valid UTF-8"))
}

/// A 400 after which the connection closes (http-api.md §9.3, §9.9).
fn bad_request(problem: &'static str) -> Response {
    let mut res = text(StatusCode::BAD_REQUEST, problem);
    let close = HeaderValue::from_static("close");
    res.headers_mut().insert(header::CONNECTION, close);
    res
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
/// headers, a parsed [`Query`] in the extensions and `?pretty`.
///
/// A layer, since axum by itself answers HEAD with the GET handler.
pub(crate) fn only(methods: &'static [Method], handler: MethodRouter<Api>) -> MethodRouter<Api> {
    handler.layer(from_fn(move |req, next| known(methods, req, next)))
}

async fn known(methods: &[Method], mut req: Request, next: Next) -> Response {
    let mut res = match admit(methods, &req) {
        Ok(query) => {
            let pretty = query.flag("pretty");
            req.extensions_mut().insert(query);
            finish(next.run(req).await, pretty).await
        }
        Err(answer) => answer,
    };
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

/// Indents a JSON body that is held in memory (http-api.md §3.1).
async fn finish(res: Response, pretty: bool) -> Response {
    let (mut parts, body) = res.into_parts();
    let kind = parts.headers.get(header::CONTENT_TYPE);
    let json = kind.is_some_and(|t| t.as_bytes().starts_with(b"application/json"));
    let in_memory = body.size_hint().exact().is_some_and(|n| n > 0);
    if !(pretty && json && in_memory) {
        return Response::from_parts(parts, body);
    }
    let Ok(body) = to_bytes(body, usize::MAX).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    // ruling: M5-Q31
    let body = indent(&body, 8 * body.len() + 65_536).map_or(body, Into::into);
    parts
        .headers
        .insert(header::CONTENT_LENGTH, body.len().into());
    Response::from_parts(parts, body.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn body(res: Response) -> Vec<u8> {
        to_bytes(res.into_body(), usize::MAX).await.unwrap().into()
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
        let got = finish(res().into_response(), true).await;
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

    // req: ARC-6
    #[tokio::test]
    async fn what_is_no_json_is_a_500() {
        let res = json(&std::collections::BTreeMap::from([((1, 2), 3)]));
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body(res).await, b"unsu: cannot encode the answer");
    }
}
