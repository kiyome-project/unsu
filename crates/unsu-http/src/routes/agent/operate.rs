//! `/v1/agent/{join,leave,force-leave,monitor,reload}` (agent-operations.md §3, §4, §7).

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{get, put};
use axum::{Extension, Router};
use tokio::sync::Semaphore;

use super::{Args, GET, PUT, failed};
use crate::Api;
use crate::conventions::{no_content, rest, route, route_below, slash_missing, text};
use crate::decode::cut;
use crate::operate::{Operate, Refused, endless};
use crate::params::{Query, parse_bool};
use crate::serve::NoDeadline;

const JOIN: &str = "/v1/agent/join/";
const FORCE_LEAVE: &str = "/v1/agent/force-leave/";

/// So many joins at once (unsu value): each may wait for hosts that do not answer.
static JOINS: Semaphore = Semaphore::const_new(4);

pub(super) fn router() -> Router<Api> {
    Router::new()
        .merge(route_below(JOIN, PUT, put(join)))
        .merge(slash_missing(JOIN))
        .merge(route_below(FORCE_LEAVE, PUT, put(force_leave)))
        .merge(slash_missing(FORCE_LEAVE))
        .merge(route("/v1/agent/leave", PUT, put(leave)))
        .merge(route("/v1/agent/monitor", GET, get(monitor)))
        .merge(route("/v1/agent/reload", PUT, put(reload)))
}

/// `?wan`, or a 500 with `refusal` on a client, which has no such pool.
fn wan(api: &Api, query: &Query, refusal: &str) -> Result<bool, Response> {
    let wan = query.get("wan").is_some_and(|value| {
        if api.config.compat_mode {
            !value.is_empty()
        } else {
            // ruling: M13-Q10
            parse_bool(value) != Some(false)
        }
    });
    if wan && !api.config.server {
        return Err(failed(refusal.to_owned()));
    }
    Ok(wan)
}

async fn join((State(api), _, Extension(query), _, uri): Args) -> Result<Response, Response> {
    let address = cut(rest(&uri, JOIN)?);
    let wan = wan(&api, &query, "Must be a server to join WAN cluster")?;
    if address.is_empty() {
        // agent-operations.md §3
        let problem = "1 error occurred:\n\t* failed to resolve : lookup : no such host\n\n";
        return Err(failed(problem.to_owned()));
    }
    let Ok(_place) = JOINS.try_acquire() else {
        // unsu text
        let problem = "unsu: too many joins at once; try again";
        return Err(text(StatusCode::TOO_MANY_REQUESTS, problem));
    };
    api.gossip.join(wan, &address).await.map_err(failed)?;
    Ok(no_content())
}

async fn force_leave(
    (State(api), _, Extension(query), _, uri): Args,
) -> Result<Response, Response> {
    let node = cut(rest(&uri, FORCE_LEAVE)?);
    let refusal = "Must be a server to force-leave a node from the WAN cluster";
    let wan = wan(&api, &query, refusal)?;
    let left = api.gossip.force_leave(wan, &node, query.flag("prune"));
    left.await.map_err(failed)?;
    Ok(no_content())
}

fn operate(api: &Api) -> Result<&dyn Operate, Response> {
    // unsu text
    let none = || failed("unsu: this API has no process of its own".to_owned());
    api.operate.as_deref().ok_or_else(none)
}

/// What `done` gives, unless the API ends before.
async fn unless_it_ends<T>(api: &Api, done: impl Future<Output = T>) -> Result<T, Response> {
    tokio::select! {
        biased;
        done = done => Ok(done),
        // unsu text
        () = api.stopping().cancelled() => Err(failed("unsu: the agent ends already".to_owned())),
    }
}

// ruling: M13-Q9
async fn leave((State(api), ..): Args) -> Result<Response, Response> {
    unless_it_ends(&api, operate(&api)?.leave()).await?;
    Ok(no_content())
}

// rulings: M13-Q1, M13-Q3
async fn reload((State(api), ..): Args) -> Result<Response, Response> {
    let done = unless_it_ends(&api, operate(&api)?.reload()).await?;
    done.map_err(failed)?;
    Ok(no_content())
}

// ruling: M13-Q7
async fn monitor(
    no_deadline: Option<Extension<NoDeadline>>,
    (State(api), _, Extension(query), ..): Args,
) -> Result<Response, Response> {
    let operate = operate(&api)?;
    let given = |name| query.get(name).filter(|v: &&str| !v.is_empty());
    let level = given("loglevel").unwrap_or("info");
    let json = query
        .get("logjson")
        .is_some_and(|v| parse_bool(v) != Some(false));
    let feed = operate.monitor(level, json).map_err(|e| match e {
        Refused::Level => {
            let problem = format!("Unknown log level: {}", cut(level.to_owned()));
            text(StatusCode::BAD_REQUEST, problem)
        }
        // unsu text
        Refused::Busy => text(
            StatusCode::TOO_MANY_REQUESTS,
            "unsu: too many read the log of this agent already",
        ),
    })?;
    let no_deadline = no_deadline.as_ref().map(|Extension(n)| n);
    Ok(endless(feed, no_deadline, api.stopping()))
}
