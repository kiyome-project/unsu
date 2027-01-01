//! `/v1/agent/metrics` and its stream (agent-operations.md §5; ruling M13-Q14).

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Router};
use kiyome_http::indent;
use tokio::sync::watch::Receiver;
use tokio::sync::{Semaphore, SemaphorePermit};
use unsu_telemetry::metrics;

use super::{Args, GET};
use crate::Api;
use crate::budget::Charge;
use crate::conventions::{encode, json, no_content, route, text};
use crate::operate::{Feed, endless};
use crate::serve::NoDeadline;

/// So many streams at once (ruling M13-Q14).
static STREAMS: Semaphore = Semaphore::const_new(16);

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/agent/metrics", GET, get(all)))
        .merge(route("/v1/agent/metrics/stream", GET, get(stream)))
}

/// What stands in the names of gauges: the name of the host, or nothing.
fn host(api: &Api) -> String {
    if api.config.telemetry.disable_hostname {
        String::new()
    } else {
        unsu_sys::host_name()
    }
}

async fn all(
    headers: HeaderMap,
    (State(api), _, Extension(query), ..): Args,
) -> Result<Response, Response> {
    let host = host(&api);
    let mut accepts = headers.get_all(header::ACCEPT).iter();
    let open = |v: &HeaderValue| {
        v.to_str()
            .is_ok_and(|v| v.contains("application/openmetrics-text"))
    };
    if query.get("format") != Some("prometheus") && !accepts.any(open) {
        return Ok(json(metrics::shown(&host), Charge::new(0)?));
    }
    if api.config.telemetry.prometheus_retention_time <= Duration::ZERO {
        let reason = "Prometheus is not enabled since its retention time is not positive";
        return Ok(([("x-consul-reason", reason)], no_content()).into_response());
    }
    let kind = "text/plain; version=0.0.4; charset=utf-8; escaping=underscores";
    Ok(([(header::CONTENT_TYPE, kind)], metrics::exposition(&host)).into_response())
}

/// Each interval once it is over. A slow reader gets the newest and misses those before it.
struct Intervals {
    next: Pin<Box<dyn Future<Output = Receiver<()>> + Send>>,
    host: String,
    _place: SemaphorePermit<'static>,
}

fn next(mut turns: Receiver<()>) -> Pin<Box<dyn Future<Output = Receiver<()>> + Send>> {
    Box::pin(async move {
        // The sender stays for as long as the process.
        let _ = turns.changed().await;
        turns
    })
}

impl Feed for Intervals {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Arc<[u8]>>> {
        let turns = ready!(self.next.as_mut().poll(cx));
        self.next = next(turns);
        let plain = encode(&metrics::shown(&self.host)).unwrap_or_default();
        let text = indent(&plain, usize::MAX).unwrap_or(plain);
        Poll::Ready(Some(text.into()))
    }
}

async fn stream(
    no_deadline: Option<Extension<NoDeadline>>,
    (State(api), ..): Args,
) -> Result<Response, Response> {
    let Ok(place) = STREAMS.try_acquire() else {
        // unsu text
        let problem = "unsu: too many read the metrics of this agent already";
        return Err(text(StatusCode::TOO_MANY_REQUESTS, problem));
    };
    let intervals = Intervals {
        next: next(metrics::turns()),
        host: host(&api),
        _place: place,
    };
    let no_deadline = no_deadline.as_ref().map(|Extension(n)| n);
    Ok(endless(Box::new(intervals), no_deadline, api.stopping()))
}
