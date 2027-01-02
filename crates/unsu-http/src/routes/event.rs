//! `/v1/event/*`: the events of users (`events.md` §2). Of the parameters of a read, `list` takes only
//! what is named here (ruling M5-Q81).

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse as _, Response};
use axum::routing::{get, put};
use axum::{Extension, Router};
use unsu_agent::{Event, PAYLOAD_MAX, TooLong, check_filters};

use super::agent::{failed, services};
use super::{Args, GET, PUT, WriteArgs};
use crate::Api;
use crate::body::{Cap, bytes};
use crate::budget::Charge;
use crate::conventions::{json, param, route, route_below, too_large};
use crate::params::{dc, index_and_wait, token};

/// The path of `fire` without a name leads here (`conventions::check_path`).
pub(crate) const FIRE: &str = "/v1/event/fire/";

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route("/v1/event/list", GET, get(list)))
        .merge(route_below(FIRE, PUT, put(fire)))
}

// ruling: M14-Q15: this agent makes the event and looks at it; no server does.
async fn fire(
    (State(api), Extension(conn), Extension(query), headers, uri, body): WriteArgs,
) -> Result<Response, Response> {
    let agent = services(&api)?;
    let filter = |name| query.get(name).unwrap_or_default().to_owned();
    let mut event = Event {
        name: param(&uri, FIRE, "Missing name")?,
        node: filter("node"),
        service: filter("service"),
        tag: filter("tag"),
        ..Event::default()
    };
    check_filters(&event).map_err(|e| failed(e.to_string()))?;
    let payload: Bytes = bytes(&api.config.limits, body, Cap::General).await?;
    if payload.len() > PAYLOAD_MAX {
        return Err(too_large(TooLong(payload.len()).to_string()));
    }
    event.payload = payload.into();
    let (dc, token) = (dc(&query), token(&query, &headers));
    let sent = agent.fire(&mut event, &dc, &token, conn.client()).await;
    sent.map_err(failed)?;
    Ok(json(event, Charge::new(0)?))
}

/// Another index than the current one, higher or lower, is answered at once (`events.md` §2.3).
async fn list((State(api), _, Extension(query), ..): Args) -> Result<Response, Response> {
    let agent = services(&api)?;
    let (index, wait) = index_and_wait(&query)?;
    let name = query.get("name").filter(|name| !name.is_empty());
    let list = tokio::select! {
        biased;
        list = agent.events_from(name, index, wait) => list,
        // As a blocked read (ruling M5-Q15).
        () = api.stopping.cancelled() => agent.events().list(name),
    };
    let body = list.json();
    let charge = Charge::new(body.len())?;
    let headers = [
        (header::CONTENT_TYPE.as_str(), "application/json"),
        ("x-consul-index", &list.index.to_string()),
    ];
    Ok(charge.on((headers, body).into_response()))
}
