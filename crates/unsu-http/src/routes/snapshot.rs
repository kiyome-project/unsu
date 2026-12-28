//! `/v1/snapshot` (http-api.md §7.5, §9.26; rulings M5-Q79, Q80, Q81).

use std::io;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use http_body_util::BodyExt as _;
use tokio_util::io::{ReaderStream, StreamReader};
use unsu_structs::SnapshotRequest;

use super::{Args, WriteArgs};
use crate::Api;
use crate::conventions::{route, text};
use crate::params::{Query, dc, token};
use crate::read::{Meta, index_headers};
use crate::serve::NoDeadline;

/// The most bytes of an archive that are sent as one chunk (unsu value).
const CHUNK: usize = 64 << 10;

pub(super) fn router() -> Router<Api> {
    route(
        "/v1/snapshot",
        &[Method::GET, Method::PUT],
        get(save).put(restore),
    )
}

/// The only parameters that count (http-api.md §9.26); the server sets `op`.
fn request(query: &Query, headers: &HeaderMap) -> SnapshotRequest {
    SnapshotRequest {
        datacenter: dc(query),
        token: token(query, headers),
        allow_stale: query.flag("stale"),
        ..SnapshotRequest::default()
    }
}

fn failed(problem: String) -> Response {
    text(StatusCode::INTERNAL_SERVER_ERROR, problem)
}

/// Sends the archive while it is read. One that breaks off is an error of the body, so the
/// connection closes without the last chunk (ruling M5-Q77).
async fn save((State(api), _, Extension(query), headers, _): Args) -> Result<Response, Response> {
    let saved = api.server.save_snapshot(request(&query, &headers)).await;
    let (reply, archive) = saved.map_err(failed)?;
    let meta = Meta {
        index: reply.index,
        known_leader: reply.known_leader,
        last_contact: reply.last_contact,
    };
    let body = Body::from_stream(ReaderStream::with_capacity(archive, CHUNK));
    let gzip = [(header::CONTENT_TYPE, "application/x-gzip")];
    Ok((index_headers(meta, "blocking-query"), gzip, body).into_response())
}

/// Without the 900 s: the server ends a body that is silent for `limits.rpc_client_timeout`, and
/// has bounds of its own for the restore (ruling M5-Q79).
async fn restore(
    no_deadline: Option<Extension<NoDeadline>>,
    (State(api), _, Extension(query), headers, _, body): WriteArgs,
) -> Result<Response, Response> {
    if let Some(Extension(no_deadline)) = no_deadline {
        no_deadline.lift();
    }
    // Also behind a whole archive this is an error, which restores nothing (http-api.md §9.26,
    // ruling M5-Q48).
    let cut = |_| io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected EOF");
    let archive = StreamReader::new(body.map_err(cut).into_data_stream());
    let restored = api
        .server
        .restore_snapshot(request(&query, &headers), archive)
        .await;
    restored.map_err(failed)?;
    Ok([(header::CONTENT_TYPE, "application/octet-stream")].into_response())
}
