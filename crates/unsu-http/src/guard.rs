//! What a web page in a browser may not do (ruling M5-Q10). Consul has no such check
//! (http-api.md §9.12), so `compat_mode` turns it off. Without ACLs whoever reaches the port can
//! read and write everything, and a browser reaches the loopback address for any page it shows.

use std::net::IpAddr;

use axum::extract::Request;
use axum::http::uri::Authority;
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::Response;
use unsu_config::Config;

use crate::ConnInfo;
use crate::conventions::text;

/// Refuses a rebound name and a cross-site write.
///
/// # Errors
/// The 403.
pub(crate) fn check(config: &Config, req: &Request) -> Result<(), Response> {
    if config.compat_mode {
        return Ok(());
    }
    // `None` for an empty one too, as browsers always send a name; `check_host` has refused what
    // is neither.
    let host = req.headers().get(header::HOST);
    let host = host.and_then(|h| Authority::try_from(h.as_bytes()).ok());
    let conn = req.extensions().get::<ConnInfo>();
    let loopback = conn.is_none_or(|c| c.local().ip().is_loopback());
    if loopback && host.as_ref().is_some_and(|h| !is_local(h.host(), config)) {
        // unsu text
        return Err(text(
            StatusCode::FORBIDDEN,
            "Host is no IP address, localhost or the node name, so a web page may have sent this request; compat_mode = true turns this check off",
        ));
    }
    let reads = [Method::GET, Method::HEAD, Method::OPTIONS];
    if !reads.contains(req.method())
        && req.headers().contains_key(header::ORIGIN)
        && !is_same_origin(req.headers(), host.as_ref())
    {
        // unsu text
        return Err(text(
            StatusCode::FORBIDDEN,
            "Origin is not this server, so another web page sent this write; compat_mode = true turns this check off",
        ));
    }
    Ok(())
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
    let default = match scheme {
        "http" => 80,
        "https" => 443,
        _ => return false,
    };
    let port = |a: &Authority| a.port_u16().unwrap_or(default);
    Authority::try_from(origin).is_ok_and(|origin| {
        origin.host().eq_ignore_ascii_case(host.host()) && port(&origin) == port(host)
    })
}
