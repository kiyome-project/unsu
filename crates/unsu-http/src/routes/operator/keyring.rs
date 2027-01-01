//! `/v1/operator/keyring` (`agent-operations.md` §8.2, §8.3; `fixtures/server/m13/logs/e3-1.txt`).

use std::collections::BTreeMap;
use std::num::IntErrorKind;

use axum::extract::State;
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::Response;
use axum::routing::get;
use axum::{Extension, Router};
use kiyome_gotypes::quote;
use serde::{Deserialize, Serialize};
use unsu_rpc::{FORWARDED, KEYRING_BUSY, KEYRING_SILENT, Keyring, Request};
use unsu_structs::{KeyringRequest, KeyringResponse, KeyringResponses, unprintable};

use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, no_content, route, text};
use crate::decode::{Shape, decode};
use crate::guard::check_keys;
use crate::params::{Query, parse_bool, token};
use crate::routes::{Args, WriteArgs};
use crate::{Api, ConnInfo, refused};

const KEY: Shape = Shape::new("agent.keyringArgs");

pub(super) fn router() -> Router<Api> {
    let methods = &[Method::GET, Method::POST, Method::PUT, Method::DELETE];
    let keyring = get(list).post(change).put(change).delete(change);
    route("/v1/operator/keyring", methods, keyring)
}

/// What a change takes; the error texts name the struct. Not `Debug` (SEC-004).
#[derive(Default, Deserialize)]
#[serde(default, rename = "keyringArgs", rename_all = "PascalCase")]
struct KeyringArgs {
    key: String,
}

/// The keys of a pool, its fields in the order of the recorded one.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Ring {
    #[serde(rename = "WAN")]
    wan: bool,
    datacenter: String,
    segment: String,
    keys: BTreeMap<String, i64>,
    primary_keys: BTreeMap<String, i64>,
    num_nodes: i64,
    /// unsu's own, with `?partial` only.
    #[serde(flatten)]
    missing: Option<Missing>,
}

/// What went wrong in a pool.
#[derive(Default, Serialize)]
#[serde(rename_all = "PascalCase")]
struct Missing {
    /// As in the text of the 500.
    errors: Vec<String>,
    /// The nodes that did not answer.
    silent: Vec<String>,
}

impl Missing {
    fn of(row: &mut KeyringResponse) -> Self {
        let mut missing = Self::default();
        if !row.error.is_empty() {
            let (dc, error) = (&row.datacenter, &row.error);
            missing.errors.push(if row.wan {
                format!("WAN error: {error}")
            } else {
                format!("{dc} (LAN) error: {error}")
            });
        }
        for (node, message) in row.messages.take().into_iter().flatten() {
            if message == KEYRING_SILENT {
                missing.silent.push(node);
            } else {
                missing.errors.push(format!("{node}: {message}"));
            }
        }
        // Texts of other nodes: each is to stay one line.
        for text in missing.errors.iter_mut().chain(&mut missing.silent) {
            *text = text.replace(unprintable, " ");
        }
        missing
    }
}

/// The 500 (§8.2); behind the recorded lines are the nodes that did not answer (ruling M13-Q6).
fn failed(rows: &[Missing]) -> Response {
    let errors: Vec<_> = rows.iter().flat_map(|row| &row.errors).collect();
    let plural = if errors.len() == 1 { "" } else { "s" };
    let mut problem = format!("{} error{plural} occurred:", errors.len());
    for error in errors {
        problem.push_str("\n\t* ");
        problem.push_str(error);
    }
    let silent: Vec<_> = rows.iter().flat_map(|row| &row.silent).cloned().collect();
    if !silent.is_empty() {
        // unsu text
        problem.push_str("\nunsu: no answer from ");
        problem.push_str(&silent.join(", "));
        problem.push_str(" (an unsu agent gives none without encrypt_verify_incoming, encrypt_verify_outgoing and a data_dir)");
    }
    text(StatusCode::INTERNAL_SERVER_ERROR, problem)
}

/// `?relay-factor=`, 0 to 5.
fn relay_factor(query: &Query) -> Result<u8, Response> {
    let refuse = |problem: String| Err(text(StatusCode::BAD_REQUEST, problem));
    let Some(sent) = query.get("relay-factor").filter(|v| !v.is_empty()) else {
        return Ok(0);
    };
    match sent.parse::<i64>() {
        Ok(factor @ 0..=5) => Ok(u8::try_from(factor).unwrap_or_default()),
        Ok(_) => refuse("Invalid relay-factor: Relay factor must be in range: [0, 5]".to_owned()),
        Err(e) => {
            let why = match e.kind() {
                IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => "value out of range",
                _ => "invalid syntax",
            };
            let sent = quote(sent);
            refuse(format!(
                "Error parsing relay factor: strconv.Atoi: parsing {sent}: {why}"
            ))
        }
    }
}

/// `?local-only=`; a bare one is `false`.
fn local_only(query: &Query) -> Result<bool, Response> {
    let Some(sent) = query.get("local-only").filter(|v| !v.is_empty()) else {
        return Ok(false);
    };
    parse_bool(sent).ok_or_else(|| {
        let why = format!("strconv.ParseBool: parsing {}: invalid syntax", quote(sent));
        text(
            StatusCode::BAD_REQUEST,
            format!("Error parsing local-only: {why}"),
        )
    })
}

async fn ask(
    api: &Api,
    conn: ConnInfo,
    request: KeyringRequest,
) -> Result<(Vec<KeyringResponse>, Charge), Response> {
    let request = Request::InternalKeyringOperation(Keyring(Box::new(request)));
    let reply = api.ask::<KeyringResponses>(request, conn, |problem| {
        if problem.trim_start_matches(FORWARDED) == KEYRING_BUSY {
            return text(StatusCode::TOO_MANY_REQUESTS, KEYRING_BUSY);
        }
        refused(problem)
    });
    let (reply, charge) = reply.await?;
    Ok((reply.responses.unwrap_or_default(), charge))
}

async fn list(
    (State(api), Extension(conn), Extension(query), headers, _): Args,
) -> Result<Response, Response> {
    check_keys(&api.config, &headers, conn)?;
    let request = KeyringRequest {
        operation: "list".to_owned(),
        relay_factor: relay_factor(&query)?,
        local_only: local_only(&query)?,
        token: token(&query, &headers),
        ..KeyringRequest::default()
    };
    let (mut rows, charge) = ask(&api, conn, request).await?;
    let missing: Vec<_> = rows.iter_mut().map(Missing::of).collect();
    let is_known = rows
        .iter()
        .any(|r| r.keys.as_ref().is_some_and(|keys| !keys.is_empty()));
    // ruling: M13-Q6: the keys that are known, beside what is not.
    let partial = query.flag("partial") && is_known;
    if !partial && missing.iter().any(|m| !m.errors.is_empty()) {
        return Err(failed(&missing));
    }
    let rings = rows.into_iter().zip(missing).map(|(row, missing)| Ring {
        wan: row.wan,
        datacenter: row.datacenter,
        segment: row.segment,
        keys: row.keys.into_iter().flatten().collect(),
        primary_keys: row.primary_keys.into_iter().flatten().collect(),
        num_nodes: row.num_nodes,
        missing: partial.then_some(missing),
    });
    Ok(json(rings.collect::<Vec<_>>(), charge))
}

async fn change(
    method: Method,
    (State(api), Extension(conn), Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    check_keys(&api.config, &headers, conn)?;
    let relay_factor = relay_factor(&query)?;
    if local_only(&query)? {
        let problem = "Invalid use of local-only: local-only can only be set for list requests";
        return Err(text(StatusCode::BAD_REQUEST, problem));
    }
    // Kept to the end, see [`WriteArgs`].
    let body = bytes(&api.config.limits, body, Cap::General).await?;
    let args: KeyringArgs = decode(&body, &KEY)?;
    let operation = match method {
        Method::POST => "install",
        Method::PUT => "use",
        _ => "remove",
    };
    let request = KeyringRequest {
        operation: operation.to_owned(),
        key: args.key,
        relay_factor,
        token: token(&query, &headers),
        ..KeyringRequest::default()
    };
    let (mut rows, _) = ask(&api, conn, request).await?;
    let missing: Vec<_> = rows.iter_mut().map(Missing::of).collect();
    if missing.iter().any(|m| !m.errors.is_empty()) {
        return Err(failed(&missing));
    }
    let mut done = no_content();
    if method == Method::DELETE {
        // agent-operations.md §8.2
        let form = HeaderValue::from_static("application/x-www-form-urlencoded");
        done.headers_mut().insert(header::CONTENT_TYPE, form);
    }
    Ok(done)
}
