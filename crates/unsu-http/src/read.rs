//! One read of the server, with its headers: blocking, stale and consistent reads (http-api.md
//! §3.2, §3.4, §9.5, §9.6, §9.10; rulings M5-Q8, Q9, Q15, Q17, Q30).

use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use serde::de::DeserializeOwned;
use unsu_agent::{Ask, Hit};
use unsu_rpc::{FORWARDED, Request, UNKNOWN_GATE};
use unsu_server::EVALUATOR;
use unsu_structs::{
    FeatureGateGetResponse, IndexedCheckServiceNodes, IndexedCoordinates, IndexedDirEntries,
    IndexedHealthChecks, IndexedKeyList, IndexedNodeServiceList, IndexedNodeServices, IndexedNodes,
    IndexedPreparedQueries, IndexedServiceNodes, IndexedServices, IndexedSessions,
    PreparedQueryExecuteResponse, PreparedQueryExplainResponse, ServiceSpecificRequest,
    UsageResponse,
};

use crate::budget::Charge;
use crate::conventions::text;
use crate::params::ReadParams;
use crate::{Api, ConnInfo};

/// How a read was answered (http-api.md §3.2).
pub(crate) const EFFECTIVE_CONSISTENCY: HeaderName =
    HeaderName::from_static("x-consul-effective-consistency");

/// The query meta that the headers of a read show.
#[derive(Clone, Copy)]
pub(crate) struct Meta {
    pub index: u64,
    pub known_leader: bool,
    /// Nanoseconds.
    pub last_contact: i64,
}

/// A reply that carries the query meta.
pub(crate) trait Indexed: DeserializeOwned {
    fn meta(&self) -> Meta;
}

macro_rules! indexed {
    ($($reply:ty),* $(,)?) => {$(
        impl Indexed for $reply {
            fn meta(&self) -> Meta {
                Meta {
                    index: self.index,
                    known_leader: self.known_leader,
                    last_contact: self.last_contact,
                }
            }
        }
    )*};
}

indexed!(
    FeatureGateGetResponse,
    IndexedCheckServiceNodes,
    IndexedCoordinates,
    IndexedDirEntries,
    IndexedHealthChecks,
    IndexedKeyList,
    IndexedNodeServiceList,
    IndexedNodeServices,
    IndexedNodes,
    IndexedPreparedQueries,
    IndexedServiceNodes,
    IndexedServices,
    IndexedSessions,
    PreparedQueryExecuteResponse,
    PreparedQueryExplainResponse,
    UsageResponse,
);

/// The route group, which decides the headers of an answer and whether a bound on the contact
/// age counts.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Kind {
    /// Catalog, `health/node`, `health/checks` and `health/state`.
    Catalog,
    /// `health/service`.
    Service,
    /// Prepared queries, and the usage.
    Query,
    /// The feature gates.
    Feature,
    Kv,
    /// Session and coordinate.
    Plain,
}

/// A request struct with the options of a read from `$p`, the [`ReadParams`], and the fields
/// given (rpc.md §5.1).
macro_rules! query_options {
    ($request:ident, $p:expr, { $($field:ident: $value:expr),* $(,)? }) => {
        ::unsu_structs::$request {
            allow_stale: $p.stale,
            require_consistent: $p.consistent,
            min_query_index: $p.index,
            max_query_time: $p.wait,
            max_stale_duration: $p.max_stale.unwrap_or_default(),
            datacenter: $p.dc.clone(),
            token: $p.token.clone(),
            filter: $p.filter.clone(),
            $($field: $value,)*
            ..::unsu_structs::$request::default()
        }
    };
}
pub(crate) use query_options;

/// Runs the read; `build` makes the request from the parameters it is given. Gives the headers, the
/// reply and its charge.
///
/// # Errors
/// The server's error text as a 500 (ruling M5-Q17), with the headers of `kind`.
pub(crate) async fn read<T: Indexed>(
    api: &Api,
    conn: ConnInfo,
    p: &ReadParams,
    kind: Kind,
    build: impl Fn(&ReadParams) -> Request,
) -> Result<(HeaderMap, T, Charge), Response> {
    let call = |p: &ReadParams| {
        let request = build(p);
        // http-api.md §9.5: no other read of a query takes `?cached`.
        let cached = p.cached && matches!(request, Request::PreparedQueryExecute(_));
        let read = api.read::<T>(request, p.cached(), conn, move |e| failed(kind, cached, e));
        async {
            let (reply, charge, hit) = read.await?;
            Ok((reply, charge, hit, false))
        }
    };
    read_by(api, p, kind, call).await
}

/// As [`read`], for `health/service`.
pub(crate) async fn read_service(
    api: &Api,
    conn: ConnInfo,
    p: &ReadParams,
    build: impl Fn(&ReadParams) -> ServiceSpecificRequest,
) -> Result<(HeaderMap, IndexedCheckServiceNodes, Charge), Response> {
    let aged = p.cached && api.config.http_config.use_cache;
    if !aged && p.index == 0 {
        let build = |p: &ReadParams| Request::HealthServiceNodes(Box::new(build(p)));
        return read(api, conn, p, Kind::Service, build).await;
    }
    let call = |p: &ReadParams| {
        let ask = p.cached().unwrap_or(Ask {
            index: p.index,
            wait: p.wait,
            ..Ask::default()
        });
        api.health(build(p), ask, aged, conn, |e| {
            // http-api.md §9.5
            let bare = e.trim_start_matches(FORWARDED).strip_prefix(EVALUATOR);
            failed(Kind::Service, aged, bare.map(str::to_owned).unwrap_or(e))
        })
    };
    read_by(api, p, Kind::Service, call).await
}

/// [`read`] with `call`, which says at the end whether the answer counts as one of a stream.
async fn read_by<T: Indexed, F>(
    api: &Api,
    p: &ReadParams,
    kind: Kind,
    call: impl Fn(&ReadParams) -> F,
) -> Result<(HeaderMap, T, Charge), Response>
where
    F: Future<Output = Result<(T, Charge, Option<Hit>, bool), Response>>,
{
    let mut p = p.clone();
    // http-api.md §9.12
    p.cached &= api.config.http_config.use_cache;
    let is_discovery = matches!(kind, Kind::Catalog | Kind::Service);
    let discovery = api.config.discovery_max_stale;
    if is_discovery && !discovery.is_zero() && !(p.stale || p.consistent || p.cached) {
        // http-api.md §9.10.
        p.stale = true;
        p.max_stale = Some(i64::try_from(discovery.as_nanos()).unwrap_or(i64::MAX));
    }
    let bound = bound(kind, &p);
    let mut consistency = match (p.consistent, p.stale) {
        (true, _) => "consistent",
        (false, true) => "stale",
        (false, false) => "leader",
    };

    // Boxed, as each route would have the size of both calls.
    let call = |p: &ReadParams| Box::pin(call(p));
    let first = call(&p);
    let first = if p.index > 0 {
        tokio::select! {
            biased;
            reply = first => reply,
            () = api.stopping.cancelled() => {
                // ruling: M5-Q15: what the blocked read would answer when its wait ends.
                p.index = 0;
                call(&p).await
            }
        }
    } else {
        first.await
    };
    let (mut reply, mut charge, mut hit, mut streamed) = first?;
    let age = reply.meta();
    // ruling: M5-Q9: without a leader since its start, a server does not know the age.
    let unknown = age.last_contact == 0 && !age.known_leader;
    if bound.is_some_and(|bound| unknown || age.last_contact > bound) {
        // Not kept beside the second one, nor its permit while that is waited for.
        drop((reply, charge));
        // ruling: M5-Q9: the first has waited already.
        p.index = 0;
        p.stale = false;
        p.max_stale = None;
        (reply, charge, hit, streamed) = call(&p).await?;
        // http-api.md §9.10: `health/service` still says `stale`.
        if kind != Kind::Service {
            consistency = "leader";
        }
    }

    let mut meta = reply.meta();
    let backend = if streamed {
        // http-api.md §3.2, §9.5.
        meta.known_leader = false;
        meta.last_contact = 0;
        "streaming"
    } else {
        "blocking-query"
    };
    let mut headers = index_headers(meta, backend);
    if is_discovery || kind == Kind::Query {
        headers.insert(EFFECTIVE_CONSISTENCY, HeaderValue::from_static(consistency));
    }
    add_cache_headers(&mut headers, hit);
    Ok((headers, reply, charge))
}

/// `X-Cache`, and `Age` in whole seconds for what was there; an error has neither (http-api.md §9.5).
pub(crate) fn add_cache_headers(headers: &mut HeaderMap, hit: Option<Hit>) {
    let (said, age) = match hit {
        None => return,
        Some(Hit::Miss) => ("MISS", None),
        Some(Hit::Hit { age }) => ("HIT", Some(age)),
    };
    let name = HeaderName::from_static("x-cache");
    headers.insert(name, HeaderValue::from_static(said));
    if let Some(age) = age {
        headers.insert(header::AGE, age.as_secs().into());
    }
}

/// The contact age, in nanoseconds, above which an answer is read again from the leader
/// (http-api.md §9.10; ruling M5-Q9).
fn bound(kind: Kind, p: &ReadParams) -> Option<i64> {
    let counts = match kind {
        Kind::Catalog | Kind::Service | Kind::Query => !p.cached && !streams(kind, p),
        Kind::Feature | Kind::Kv | Kind::Plain => false,
    };
    p.max_stale.filter(|_| counts)
}

/// Whether the reference answers from its streaming backend (http-api.md §9.5).
fn streams(kind: Kind, p: &ReadParams) -> bool {
    kind == Kind::Service && (p.cached || p.index > 0)
}

/// Whether a server's text, without [`FORWARDED`], says that it does not know a feature gate.
pub(crate) fn is_unknown_gate(problem: &str) -> bool {
    problem.starts_with(UNKNOWN_GATE)
}

/// A 500 with the server's text (http-api.md §9.6; rulings M5-Q17, Q30); a 404 for a prepared
/// query that is not there (§7.2), but not with `?cached` (`m12/logs/d1time-1.txt`, errors), and for a
/// feature gate.
fn failed(kind: Kind, cached: bool, problem: String) -> Response {
    let bare = problem.trim_start_matches(FORWARDED);
    let status = match kind {
        Kind::Query if !cached && bare == "Query not found" => StatusCode::NOT_FOUND,
        Kind::Feature if is_unknown_gate(bare) => StatusCode::NOT_FOUND,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let mut res = text(status, problem);
    if matches!(kind, Kind::Catalog | Kind::Query | Kind::Plain) {
        let meta = Meta {
            index: 1,
            known_leader: false,
            last_contact: 0,
        };
        res.headers_mut()
            .extend(index_headers(meta, "blocking-query"));
    }
    res
}

/// The four headers of a read of the server (http-api.md §3.1); the contact in whole
/// milliseconds (§3.2).
pub(crate) fn index_headers(meta: Meta, backend: &'static str) -> HeaderMap {
    let known = if meta.known_leader { "true" } else { "false" };
    [
        ("x-consul-index", meta.index.into()),
        ("x-consul-knownleader", HeaderValue::from_static(known)),
        (
            "x-consul-lastcontact",
            (meta.last_contact / 1_000_000).into(),
        ),
        ("x-consul-query-backend", HeaderValue::from_static(backend)),
    ]
    .into_iter()
    .map(|(name, value)| (HeaderName::from_static(name), value))
    .collect()
}

#[cfg(test)]
mod tests {
    use unsu_structs::DCSpecificRequest;

    use super::*;
    use crate::params::Query;

    // req: PQ-001
    #[test]
    fn an_unknown_query_is_a_404_through_every_agent() {
        // rpc.md §9.4: a client agent and the server it asks prefix the error of the leader.
        for prefixes in 0..3 {
            let problem = format!("{}Query not found", FORWARDED.repeat(prefixes));
            let status = |kind, cached| failed(kind, cached, problem.clone()).status();
            assert_eq!(status(Kind::Query, false), StatusCode::NOT_FOUND);
            for (kind, cached) in [(Kind::Query, true), (Kind::Plain, false)] {
                let status = status(kind, cached);
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{prefixes}");
            }
        }
    }

    // req: API-004
    #[test]
    fn a_contact_is_cut_to_milliseconds() {
        for (ns, want) in [(0, "0"), (999_999, "0"), (1_999_999, "1")] {
            let meta = Meta {
                index: u64::MAX,
                known_leader: true,
                last_contact: ns,
            };
            let headers = index_headers(meta, "blocking-query");
            assert_eq!(headers["x-consul-lastcontact"], want);
            assert_eq!(headers["x-consul-index"], "18446744073709551615");
        }
    }

    // req: API-004, API-006
    #[test]
    fn every_option_reaches_the_request() {
        let request = |query: &str| {
            let query = Query::parse(Some(query)).unwrap();
            let p = ReadParams::parse(&query, &HeaderMap::new(), "node-1").unwrap();
            query_options!(DCSpecificRequest, p, { peer_name: "own".into() })
        };
        // rpc.md §5.1.
        let all = "index=5&wait=1s&max_stale=7ns&dc=d&token=t&filter=f";
        let want = DCSpecificRequest {
            allow_stale: true,
            min_query_index: 5,
            max_query_time: 1_000_000_000,
            max_stale_duration: 7,
            datacenter: "d".into(),
            token: "t".into(),
            filter: "f".into(),
            peer_name: "own".into(),
            ..DCSpecificRequest::default()
        };
        assert_eq!(request(all), want);
        assert!(request("consistent").require_consistent);
    }

    // req: API-006
    #[test]
    fn the_bound_by_route() {
        const ALL: [Kind; 6] = [
            Kind::Catalog,
            Kind::Service,
            Kind::Query,
            Kind::Kv,
            Kind::Plain,
            Kind::Feature,
        ];
        // http-api.md §9.10; ruling: M5-Q9.
        for (query, want) in [
            (
                "max_stale=7ns",
                [Some(7), Some(7), Some(7), None, None, None],
            ),
            (
                "max_stale=7ns&index=1",
                [Some(7), None, Some(7), None, None, None],
            ),
            ("max_stale=7ns&cached", [None; 6]),
            ("stale", [None; 6]),
        ] {
            let query = Query::parse(Some(query)).unwrap();
            let p = ReadParams::parse(&query, &HeaderMap::new(), "node-1").unwrap();
            assert_eq!(ALL.map(|kind| bound(kind, &p)), want);
        }
    }
}
