//! `/v1/session/*` (http-api.md §4.6, §9.14, §9.18).

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse as _, Response};
use axum::routing::{get, put};
use axum::{Extension, Router};
use kiyome_http::gojson::Node;
use unsu_rpc::Request;
use unsu_structs::{IndexedSessions, Session, SessionRequest, SessionSpecificRequest};

use super::{Args, GET, PUT, WriteArgs};
use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, param, route, route_below, text};
use crate::decode::{self, Shape, cut, duration, from_node, same};
use crate::params::{Query, ReadParams, dc, token};
use crate::read::{Kind, query_options, read};
use crate::{Api, ConnInfo};

const DESTROY: &str = "/v1/session/destroy/";
const RENEW: &str = "/v1/session/renew/";
const INFO: &str = "/v1/session/info/";
const NODE: &str = "/v1/session/node/";

const CREATE: Shape = Shape {
    is_alias: true,
    is_lenient: true,
    ..Shape::new("struct { LockDelay interface {}; *structs.Alias }")
};
const SECOND: i64 = 1_000_000_000;

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/session/create", PUT, put(create)))
        .merge(route_below(DESTROY, PUT, put(destroy)))
        .merge(route_below(RENEW, PUT, put(renew)))
        .merge(route_below(INFO, GET, get(info)))
        .merge(route("/v1/session/list", GET, get(list)))
        .merge(route_below(NODE, GET, get(node)))
}

/// The session that `body` asks for (http-api.md §9.14). Its lists of checks are made here: the
/// leader stores what it gets.
fn asked(body: &[u8]) -> Result<Session, Response> {
    let mut sent = if body.is_empty() {
        Node::Null
    } else {
        decode::node(body, &CREATE)?
    };
    let (mut delay, mut has_node_checks, mut has_checks) = (None, false, false);
    if let Node::Object(members) = &mut sent {
        let has = |field| members.iter().any(|(key, _)| same(key, field));
        (has_node_checks, has_checks) = (has("NodeChecks"), has("Checks"));
        // Go reads it as an `interface {}` (§9.19), so that of several only the last one counts.
        let delays = members.extract_if(.., |(key, _)| same(key, "LockDelay"));
        delay = delays.last().map(|(_, delay)| delay);
    }
    let mut session: Session = from_node(sent, &CREATE)?;
    session.lock_delay = lock_delay(delay).map_err(|problem| CREATE.refuse(&problem))?;
    // The server draws one.
    session.id.clear();
    let default = Some(vec!["serfHealth".to_owned()]);
    if !has_checks {
        session.checks.clone_from(&default);
    }
    if !has_node_checks {
        session.node_checks.clone_from(&default);
    }
    let is_empty = |list: &Option<Vec<String>>| list.as_ref().is_none_or(Vec::is_empty);
    if is_empty(&session.checks) {
        session.node_checks = Some(Vec::new());
    } else if is_empty(&session.node_checks) || session.checks == default {
        session.checks = None;
    }
    Ok(session)
}

/// http-api.md §9.14: a Go duration or a number, in seconds when below 1000; absent or null: 15 s.
fn lock_delay(sent: Option<Node>) -> Result<i64, String> {
    let delay = match sent {
        None | Some(Node::Null) => return Ok(15 * SECOND),
        Some(Node::String(text)) => duration(text)?,
        Some(Node::Number(n)) => {
            let float = n.parse().ok().filter(|f: &f64| f.is_finite());
            #[expect(clippy::cast_possible_truncation, reason = "a fraction is cut")]
            let whole = float.map(|f| f as i64);
            whole.ok_or_else(|| {
                let problem = "into Go struct field .LockDelay of type float64";
                format!("json: cannot unmarshal number {} {problem}", cut(n))
            })?
        }
        Some(_) => 0,
    };
    // A text as well: `"-1s"` is -1 000 000 000 s.
    Ok(if delay < 1_000 {
        delay.saturating_mul(SECOND)
    } else {
        delay
    })
}

/// `?dc=` alone names the datacenter (http-api.md §9.14).
async fn create(
    (State(api), Extension(conn), Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    // Kept to the end, see [`WriteArgs`].
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let mut session = asked(&body)?;
    if session.node.is_empty() {
        session.node.clone_from(&api.config.node_name);
    }
    let (id, charge) = apply(&api, conn, &query, &headers, "create", session).await?;
    Ok(json(serde_json::json!({ "ID": id }), charge))
}

/// `true` for an unknown session too. Of the body only the size counts (http-api.md §9.14).
async fn destroy(
    (State(api), Extension(conn), Extension(query), headers, uri, body): WriteArgs,
) -> Result<Response, Response> {
    let id = param(&uri, DESTROY, "Missing session")?;
    let _body = bytes(&api.config.limits, body, Cap::General).await?;
    let session = Session {
        id,
        ..Session::default()
    };
    let (_, charge) = apply(&api, conn, &query, &headers, "destroy", session).await?;
    Ok(json(true, charge))
}

/// The ID that a create gives.
async fn apply(
    api: &Api,
    conn: ConnInfo,
    query: &Query,
    headers: &HeaderMap,
    op: &str,
    session: Session,
) -> Result<(String, Charge), Response> {
    let request = Request::SessionApply(Box::new(SessionRequest {
        datacenter: dc(query),
        op: op.to_owned(),
        session,
        token: token(query, headers),
    }));
    api.call(request, conn).await
}

/// A request for the session `id`.
fn by_id(p: &ReadParams, id: &str) -> SessionSpecificRequest {
    // rpc.md §5.1: the ID in both.
    query_options!(SessionSpecificRequest, p, {
        session: id.to_owned(),
        session_id: id.to_owned(),
    })
}

/// Without index headers. Checks the parameters of a read (http-api.md §9.18); of the body only the
/// size counts (§9.14).
async fn renew(
    (State(api), Extension(conn), Extension(query), headers, uri, body): WriteArgs,
) -> Result<Response, Response> {
    let id = param(&uri, RENEW, "Missing session")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let _body = bytes(&api.config.limits, body, Cap::General).await?;
    let request = Request::SessionRenew(Box::new(by_id(&p, &id)));
    let (reply, charge) = api.call::<IndexedSessions>(request, conn).await?;
    let sessions = reply.sessions.unwrap_or_default();
    if sessions.is_empty() {
        // http-api.md §3.7
        let problem = format!("Session id '{id}' not found");
        return Err(text(StatusCode::NOT_FOUND, problem));
    }
    Ok(json(sessions, charge))
}

async fn info(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let id = param(&uri, INFO, "Missing session")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Plain, |p| {
        Request::SessionGet(Box::new(by_id(p, &id)))
    });
    Ok(answer(read.await?))
}

async fn list(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Plain, |p| {
        Request::SessionList(Box::new(query_options!(SessionSpecificRequest, p, {})))
    });
    Ok(answer(read.await?))
}

async fn node(
    (State(api), Extension(conn), Extension(query), headers, uri): Args,
) -> Result<Response, Response> {
    let name = param(&uri, NODE, "Missing node name")?;
    let p = ReadParams::parse(&query, &headers, &api.config.node_name)?;
    let read = read(&api, conn, &p, Kind::Plain, |p| {
        let request = query_options!(NodeSpecificRequest, p, { node: name.clone() });
        Request::SessionNodeSessions(Box::new(request))
    });
    Ok(answer(read.await?))
}

fn answer((headers, reply, charge): (HeaderMap, IndexedSessions, Charge)) -> Response {
    (headers, json(reply.sessions.unwrap_or_default(), charge)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-001
    #[test]
    fn a_session_is_asked_by_both_names() {
        // rpc.md §5.1, for `Session.Renew` and `Session.Get`.
        let query = Query::parse(None).unwrap();
        let p = ReadParams::parse(&query, &HeaderMap::new(), "node-1");
        let p = p.unwrap_or_else(|_| panic!("refused"));
        let request = by_id(&p, "s1");
        assert_eq!((&*request.session, &*request.session_id), ("s1", "s1"));
    }

    // req: API-003
    #[test]
    fn lock_delays() {
        // http-api.md §9.14
        assert_eq!(lock_delay(None), Ok(15 * SECOND));
        let delay = |sent: &str| {
            let sent = decode::node(sent.as_bytes(), &CREATE);
            lock_delay(Some(sent.unwrap_or_else(|_| panic!("not JSON"))))
        };
        for (sent, want) in [
            ("null", 15 * SECOND),
            (r#""5s""#, 5 * SECOND),
            ("5", 5 * SECOND),
            ("999", 999 * SECOND),
            ("1000", 1_000),
            ("1001", 1_001),
            ("1.5", SECOND),
            ("5e9", 5 * SECOND),
            ("0", 0),
            (r#""0""#, 0),
            ("-1", -SECOND),
            (r#""-1s""#, -SECOND * SECOND),
            (r#""61s""#, 61 * SECOND),
            ("true", 0),
            ("[1]", 0),
            ("[]", 0),
            // Not recorded: outside `i64`.
            (r#""-10s""#, i64::MIN),
            ("-1e300", i64::MIN),
            ("1e300", i64::MAX),
        ] {
            assert_eq!(delay(sent), Ok(want), "{sent}");
        }
        for (sent, want) in [
            (r#""5""#, r#"time: missing unit in duration "5""#),
            (r#""""#, r#"time: invalid duration """#),
            (r#""x""#, r#"time: invalid duration "x""#),
            // As http-api.md §9.22 and `.Address` in §9.19.
            (
                "1e400",
                "json: cannot unmarshal number 1e400 into Go struct field .LockDelay of type float64",
            ),
        ] {
            assert_eq!(delay(sent), Err(want.to_owned()), "{sent}");
        }
        // ruling: M5-Q62: what an error repeats is cut.
        let long = "1".repeat(100_000);
        for sent in [format!("\"{long}\""), long] {
            assert!(delay(&sent).unwrap_err().len() < 1_200);
        }
    }

    // req: API-003
    #[test]
    fn the_last_lock_delay_counts() {
        // http-api.md §9.14: as a duration in one `Definition`, both an `interface {}` (§9.19).
        for (sent, want) in [
            (r#"{"LockDelay":"x","lockdelay":"1s"}"#, SECOND),
            (r#"{"LockDelay":"1s","LockDelay":null}"#, 15 * SECOND),
        ] {
            let got = asked(sent.as_bytes()).unwrap_or_else(|_| panic!("{sent}"));
            assert_eq!(got.lock_delay, want, "{sent}");
        }
    }
}
