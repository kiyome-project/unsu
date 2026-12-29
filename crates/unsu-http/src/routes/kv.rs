//! `/v1/kv/*` (http-api.md §3.1, §4.5, §9.2, §9.3, §9.10, §9.18, §9.24).

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use kiyome_http::gojson::parse_uint;
use unsu_rpc::Request;
use unsu_structs::go::Bytes;
use unsu_structs::{DirEntry, IndexedDirEntries, IndexedKeyList, KVSRequest};

use super::{Args, WriteArgs};
use crate::body::{Cap, bytes};
use crate::conventions::{json, rest, route_below, text};
use crate::params::{Query, ReadParams};
use crate::read::{Kind, query_options, read};
use crate::{Api, ConnInfo};

const KV: &str = "/v1/kv/";
const METHODS: &[Method] = &[Method::GET, Method::PUT, Method::DELETE];
/// The longest `?separator=`, in bytes: every key is searched for it (unsu value).
// ruling: M5-Q40
const SEPARATOR_MAX: usize = 512;
/// http-api.md §9.3, also for the keys of a transaction.
pub(super) const ABSOLUTE: &str = "invalid key name, must not begin with '/'";
pub(super) const TRAVERSAL: &str = "invalid key name, path traversal is not allowed";
/// `fixtures/cli/more/f8-keys.txt`, `f17-txn.txt`.
pub(super) const BLANK: &str = "invalid key name, leading/trailing spaces are not allowed";

pub(super) fn router() -> Router<Api> {
    route_below(KV, METHODS, get(entries).put(put).delete(delete))
}

/// The key of a KV path: what follows `/v1/kv/`, decoded once and cleaned; empty without one.
///
/// # Errors
/// The 400 of [`rest`], or the 500 of a key that is not allowed (http-api.md §9.3).
pub(crate) fn key(uri: &Uri) -> Result<String, Response> {
    let sent = rest(uri, KV)?;
    cleaned(&sent).map_err(|problem| text(StatusCode::INTERNAL_SERVER_ERROR, problem))
}

/// Whether `key` has a blank in front or behind. The routes refuse such a key and the store does not:
/// an old log or a snapshot can have one.
pub(super) fn has_blank_end(key: &str) -> bool {
    key.starts_with(' ') || key.ends_with(' ')
}

/// Refuses a `key` that [`has_blank_end`]. Not for a prefix, which is not recorded: only so can a
/// stored key of this kind be read and deleted.
fn refuse_blank_end(key: &str) -> Result<(), Response> {
    if has_blank_end(key) {
        return Err(text(StatusCode::INTERNAL_SERVER_ERROR, BLANK));
    }
    Ok(())
}

/// http-api.md §3.7, §9.10.
fn missing_key() -> Response {
    text(StatusCode::BAD_REQUEST, "Missing key name")
}

/// Step 4 of http-api.md §9.3.
fn cleaned(sent: &str) -> Result<String, &'static str> {
    if sent.is_empty() {
        return Ok(String::new());
    }
    if sent.starts_with('/') {
        return Err(ABSOLUTE);
    }
    let mut segments = Vec::new();
    for segment in sent.split('/') {
        match segment {
            "" | "." => {}
            // One that has nothing to take away would stay at the front.
            ".." => {
                let above = segments.pop();
                above.ok_or(TRAVERSAL)?;
            }
            segment => segments.push(segment),
        }
    }
    if segments.is_empty() {
        segments.push(".");
    }
    let mut key = segments.join("/");
    if sent.ends_with('/') {
        key.push('/');
    }
    Ok(key)
}

/// `keys` wins over `recurse` and `raw`, `recurse` over `raw` (http-api.md §9.10).
async fn entries(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let key = key(&uri)?;
    let (keys, recurse) = (query.flag("keys"), query.flag("recurse"));
    if !keys && !recurse {
        if key.is_empty() {
            return Err(missing_key());
        }
        refuse_blank_end(&key)?;
    }
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    if keys {
        let separator = query.get("separator").unwrap_or_default();
        if separator.len() > SEPARATOR_MAX {
            // unsu text
            let problem = format!("Invalid separator: it is longer than {SEPARATOR_MAX} bytes");
            return Err(text(StatusCode::BAD_REQUEST, problem));
        }
        let read = read::<IndexedKeyList>(&api, conn, &p, Kind::Kv, |p| {
            Request::KvsListKeys(Box::new(query_options!(KeyListRequest, p, {
                prefix: key.clone(),
                seperator: separator.to_owned(),
            })))
        });
        let (headers, reply, charge) = read.await?;
        let names = reply.keys.unwrap_or_default();
        // `fixtures/api/server-agent/logs/f11-1.txt`: without a prefix the list may be empty.
        if names.is_empty() && !key.is_empty() {
            return Ok(missing(headers));
        }
        return Ok((headers, json(names, charge)).into_response());
    }
    let read = read::<IndexedDirEntries>(&api, conn, &p, Kind::Kv, |p| {
        let request = Box::new(query_options!(KeyRequest, p, { key: key.clone() }));
        if recurse {
            Request::KvsList(request)
        } else {
            Request::KvsGet(request)
        }
    });
    let (headers, reply, charge) = read.await?;
    let mut entries = reply.entries.unwrap_or_default();
    if entries.is_empty() {
        return Ok(missing(headers));
    }
    if query.flag("raw") && !recurse {
        let value = entries.pop().and_then(|entry| entry.value);
        return Ok(charge.on(raw(headers, value.unwrap_or_default().0)));
    }
    Ok((headers, json(entries, charge)).into_response())
}

/// The order of the checks is that of http-api.md §9.18.
async fn put(
    (State(api), Extension(conn), Extension(query), headers, uri, body): WriteArgs,
) -> Result<Response, Response> {
    let key = key(&uri)?;
    if key.is_empty() {
        return Err(missing_key());
    }
    refuse_blank_end(&key)?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    refuse_two_of(&query, &["cas", "acquire", "release"])?;
    let flags = number(&query, "flags")?.unwrap_or_default();
    let cas = number(&query, "cas")?;
    let (op, session) = match (query.get("acquire"), query.get("release")) {
        (Some(id), _) => ("lock", id),
        (_, Some(id)) => ("unlock", id),
        _ if cas.is_some() => ("cas", ""),
        _ => ("set", ""),
    };
    // Kept to the end, see [`WriteArgs`].
    let body = bytes(&api.config.limits, body, Cap::Kv).await?;
    let entry = DirEntry {
        key,
        flags,
        // An empty value is stored as none (http-api.md §4.5).
        value: (!body.is_empty()).then(|| Bytes(body.to_vec())),
        session: session.to_owned(),
        modify_index: cas.unwrap_or_default(),
        ..DirEntry::default()
    };
    apply(&api, conn, p, op, entry).await
}

/// Does not read a body (http-api.md §9.24). One that is chunked, or that arrives after the header,
/// closes the connection behind the answer (ruling M5-Q49); Consul keeps it.
async fn delete(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let key = key(&uri)?;
    let recurse = query.flag("recurse");
    if !recurse {
        if key.is_empty() {
            return Err(missing_key());
        }
        refuse_blank_end(&key)?;
    }
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    refuse_two_of(&query, &["cas", "recurse"])?;
    let cas = number(&query, "cas")?;
    let op = match cas {
        Some(_) => "delete-cas",
        None if recurse => "delete-tree",
        None => "delete",
    };
    let entry = DirEntry {
        key,
        modify_index: cas.unwrap_or_default(),
        ..DirEntry::default()
    };
    apply(&api, conn, p, op, entry).await
}

/// Refuses a query with more than one of `names` (http-api.md §9.10).
fn refuse_two_of(query: &Query, names: &[&str]) -> Result<(), Response> {
    if names.iter().filter(|name| query.flag(name)).count() < 2 {
        return Ok(());
    }
    let problem = format!("Conflicting flags: {}\n", query.sorted());
    Err(text(StatusCode::BAD_REQUEST, problem))
}

/// The parameter `name`, a 500 when it is there and no number (http-api.md §9.10).
fn number(query: &Query, name: &str) -> Result<Option<u64>, Response> {
    let number = query.get(name).map(parse_uint).transpose();
    number.map_err(|problem| text(StatusCode::INTERNAL_SERVER_ERROR, problem))
}

/// Whether `op` was carried out. The reply to a `set`, `delete` and `delete-tree` is always
/// `false`, the answer always `true` (http-api.md §4.5).
async fn apply(
    api: &Api,
    conn: ConnInfo,
    p: ReadParams,
    op: &str,
    dir_ent: DirEntry,
) -> Result<Response, Response> {
    let request = Request::KvsApply(Box::new(KVSRequest {
        datacenter: p.dc,
        op: op.to_owned(),
        dir_ent,
        token: p.token,
    }));
    let (done, charge) = api.call::<bool>(request, conn).await?;
    let always = matches!(op, "set" | "delete" | "delete-tree");
    Ok(json(always || done, charge))
}

/// A 404 that a client can wait on: with the index headers (http-api.md §3.1).
fn missing(headers: HeaderMap) -> Response {
    (StatusCode::NOT_FOUND, headers).into_response()
}

/// The bytes of `?raw`, which no browser runs (http-api.md §9.2).
fn raw(mut headers: HeaderMap, value: Vec<u8>) -> Response {
    let kind = if value.is_empty() {
        "application/json; charset=utf-8"
    } else {
        "text/plain; charset=utf-8"
    };
    for (name, value) in [
        (header::CONTENT_TYPE, kind),
        (header::CONTENT_SECURITY_POLICY, "sandbox"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    (headers, value).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-003, KV-001
    #[test]
    fn keys_are_cleaned() {
        // http-api.md §9.3; the last two follow its rules, but nothing shows them.
        for (sent, want) in [
            ("", ""),
            ("a/b", "a/b"),
            ("a/", "a/"),
            ("a//", "a/"),
            ("a//b", "a/b"),
            ("a/./b", "a/b"),
            ("a/../b", "b"),
            ("./a", "a"),
            ("a/..", "."),
            (".", "."),
            ("..a", "..a"),
            ("a/..b", "a/..b"),
            ("...", "..."),
            ("a/b/../../c/", "c/"),
            ("./", "./"),
        ] {
            assert_eq!(cleaned(sent), Ok(want.to_owned()), "{sent}");
        }
    }

    // req: API-003, KV-001
    #[test]
    fn some_keys_are_refused() {
        for sent in ["/", "/a", "/../b"] {
            let want = "invalid key name, must not begin with '/'";
            assert_eq!(cleaned(sent), Err(want), "{sent}");
        }
        for sent in ["..", "../b", "a/../../b", "../"] {
            let want = "invalid key name, path traversal is not allowed";
            assert_eq!(cleaned(sent), Err(want), "{sent}");
        }
    }

    // req: API-003, KV-001
    #[test]
    fn a_key_is_decoded_once() {
        let key = |path: &str| key(&path.parse().unwrap()).map_err(|r| r.status().as_u16());
        assert_eq!(key("/v1/kv/a%2Fb?raw"), Ok("a/b".into()));
        assert_eq!(key("/v1/kv/a%252Fb"), Ok("a%2Fb".into()));
        assert_eq!(key("/v1/kv/a+b"), Ok("a+b".into()));
        assert_eq!(key("/v1/kv/"), Ok(String::new()));
        assert_eq!(key("/v1/kv/%2Fa"), Err(500));
        assert_eq!(key("/v1/kv/%ff"), Err(400)); // ruling: M5-Q16
    }
}
