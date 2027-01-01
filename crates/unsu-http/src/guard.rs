//! What a web page in a browser may not do (rulings M5-Q10, Q42). Consul has no such check
//! (http-api.md §9.12), so `compat_mode` turns it off. Without ACLs whoever reaches the port can
//! read and write everything, and a browser reaches the loopback address and the network of its
//! machine for any page it shows.
//!
//! Not defended: a page whose own name was pointed at an address that is not loopback can read,
//! since apart from its `Host` such a request looks like any client's. And over plain HTTP to such
//! an address browsers send no `Sec-Fetch-*`, so there any page can load an answer as a script and
//! learn whether it was a success. `Origin` and `Referer` are no help: a page can leave them out.
//! HTTPS closes the second.

use std::net::IpAddr;

use axum::extract::Request;
use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::Response;
use unsu_config::Config;

use crate::ConnInfo;
use crate::conventions::{RESTRICTED, may_write, text};

/// What no link of another site leads to.
const NO_LINK: [&str; 3] = [
    "/v1/snapshot",
    "/v1/agent/monitor",
    "/v1/agent/metrics/stream",
];

// unsu text
const FOREIGN_HOST: &str = "Host is no IP address, localhost or the node name, so a web page may have sent this request; compat_mode = true turns this check off";

/// Refuses whoever may not have the gossip keys, which stay good after the port is closed again: to read them
/// counts as a write, no web page gets them, whatever `response_headers` say, and no other machine, unless
/// `allow_write_http_from` names it. In addition to [`check`], and as there not in `compat_mode`.
///
/// # Errors
/// The 403.
// ruling: M13-Q5
pub(crate) fn check_keys(
    config: &Config,
    headers: &HeaderMap,
    conn: ConnInfo,
) -> Result<(), Response> {
    if config.compat_mode {
        return Ok(());
    }
    let refuse = |why: &str| Err(text(StatusCode::FORBIDDEN, why));
    let rules = &config.http_config;
    if !may_write(rules, Some(&conn)) {
        return refuse(RESTRICTED);
    }
    let client = conn.client().ip();
    let is_here = client.is_loopback() || client == conn.local().ip();
    if !is_here && rules.allow_write_http_from.is_empty() {
        // unsu text
        return refuse(
            "The gossip keys are for this machine only; http_config.allow_write_http_from names others that may have them, compat_mode = true turns this check off",
        );
    }
    let host = headers.get(header::HOST);
    let host = host.and_then(|h| Authority::try_from(h.as_bytes()).ok());
    // On every address: a page with a moved name has the one of this machine as well.
    if host.as_ref().is_some_and(|h| !is_local(h.host(), config)) {
        return refuse(FOREIGN_HOST);
    }
    let mut sites = headers.get_all("sec-fetch-site").iter();
    let is_foreign = sites.any(|s| s == "cross-site" || s == "same-site")
        || headers.contains_key(header::ORIGIN) && !is_same_origin(headers, host.as_ref());
    if is_foreign {
        // unsu text
        return refuse(
            "A web page of another site sent this request, and none gets the gossip keys; compat_mode = true turns this check off",
        );
    }
    Ok(())
}

/// Refuses a rebound name, on a listener that is not loopback for writes only, a cross-site write,
/// and what a page of another site loads, unless `own`, the `response_headers`, open the reads to
/// such pages.
///
/// # Errors
/// The 403.
pub(crate) fn check(config: &Config, own: &HeaderMap, req: &Request) -> Result<(), Response> {
    if config.compat_mode {
        return Ok(());
    }
    // `None` for an empty one too, as browsers always send a name; `check_host` has refused what
    // is neither. Only `Host` counts, which is enough for HTTP/1.1 (no `h2`, ruling M5-Q14); with
    // `h2` it would be the authority of the target.
    let host = req.headers().get(header::HOST);
    let host = host.and_then(|h| Authority::try_from(h.as_bytes()).ok());
    let conn = req.extensions().get::<ConnInfo>();
    let loopback = conn.is_none_or(|c| c.local().ip().is_loopback());
    let reads = [Method::GET, Method::HEAD, Method::OPTIONS];
    let writes = !reads.contains(req.method());
    // A rebound page names itself in `Origin` too, so that would pass as the same origin. Let
    // through is a UI behind a TLS proxy. `https` alone does not show one: a page there can move
    // its name and then send a form over plain HTTP, but the browser does not call that
    // `same-origin`, and no page can set the header.
    let mut sites = req.headers().get_all("sec-fetch-site").iter();
    let same_site = sites.next().is_some_and(|s| s == "same-origin") && sites.next().is_none();
    let mut origins = req.headers().get_all(header::ORIGIN).iter();
    let page_writes = writes && origins.any(|o| !(same_site && is_https(o)));
    if (loopback || page_writes) && host.as_ref().is_some_and(|h| !is_local(h.host(), config)) {
        // unsu text
        return Err(text(StatusCode::FORBIDDEN, FOREIGN_HOST));
    }
    if writes
        && req.headers().contains_key(header::ORIGIN)
        && !is_same_origin(req.headers(), host.as_ref())
    {
        // unsu text
        return Err(text(
            StatusCode::FORBIDDEN,
            "Origin is not this server, so another web page sent this write; compat_mode = true turns this check off",
        ));
    }
    // A page cannot read what it loads from another site, as a script say, but it learns whether
    // that loaded: whether a key exists, for one. Only browsers send these headers, and only to
    // HTTPS and loopback addresses. A link that a user follows is let through; not a frame, which
    // tells the page around it something about the answer, nor one to a backup, which the browser
    // would save with all its secrets, nor to what never ends, which takes one of its few places.
    let mut sites = req.headers().get_all("sec-fetch-site").iter();
    let foreign = sites.any(|s| s == "cross-site" || s == "same-site");
    let says = |name, value| req.headers().get(name).is_some_and(|v| v == value);
    let link = req.method() == Method::GET
        && !NO_LINK.contains(&req.uri().path())
        && says("sec-fetch-mode", "navigate")
        && says("sec-fetch-dest", "document");
    let opened = !writes && own.contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN);
    if foreign && !link && !opened {
        // unsu text, ruling M5-Q42
        return Err(text(
            StatusCode::FORBIDDEN,
            "A web page of another site sent this request; an Access-Control-Allow-Origin in http_config.response_headers lets such pages read, compat_mode = true turns this check off",
        ));
    }
    Ok(())
}

fn is_https(origin: &HeaderValue) -> bool {
    let scheme = origin.to_str().ok().and_then(|o| o.split_once("://"));
    scheme.is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("https"))
}

/// Whether no page of another site can have `host` as its own name.
fn is_local(host: &str, config: &Config) -> bool {
    let host = host.to_ascii_lowercase();
    let address = host.trim_start_matches('[').trim_end_matches(']');
    host == "localhost"
        || host.ends_with(".localhost")
        || host.eq_ignore_ascii_case(&config.node_name)
        || address.parse::<IpAddr>().is_ok()
}

/// Whether the one `Origin` names the host and port of `Host`.
fn is_same_origin(headers: &HeaderMap, host: Option<&Authority>) -> bool {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let (Some(origin), None, Some(host)) = (origins.next(), origins.next(), host) else {
        return false;
    };
    let origin = origin.to_str().unwrap_or_default();
    let Some((scheme, origin)) = origin.split_once("://") else {
        return false;
    };
    let default = match scheme.to_ascii_lowercase().as_str() {
        "http" => 80,
        "https" => 443,
        _ => return false,
    };
    let port = |a: &Authority| a.port_u16().unwrap_or(default);
    Authority::try_from(origin).is_ok_and(|origin| {
        origin.host().eq_ignore_ascii_case(host.host()) && port(&origin) == port(host)
    })
}
