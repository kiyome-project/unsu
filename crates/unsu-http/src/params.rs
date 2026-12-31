//! The query string, and what a read takes from it (http-api.md §3.2 to §3.4, §9.5, §9.10).

use std::time::Duration;

use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use indexmap::IndexMap;
use kiyome_gotypes::duration::parse_go_signed;
use kiyome_gotypes::quote;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use unsu_agent::{Ask, Control};

use crate::conventions::text;

/// `s` with its percent signs decoded once; `None` when one is not followed by two hex digits.
pub(crate) fn decode(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    let hex = |i: usize| bytes.get(i).is_some_and(u8::is_ascii_hexdigit);
    let mut signs = bytes.iter().enumerate().filter(|(_, b)| **b == b'%');
    signs
        .all(|(i, _)| hex(i + 1) && hex(i + 2))
        .then(|| percent_encoding::percent_decode(bytes).collect())
}

fn bad_request(problem: impl Into<String>) -> Response {
    text(StatusCode::BAD_REQUEST, problem)
}

/// The query string. A layer parses it once and puts it into the request's extensions; handlers
/// take `Extension<Query>`. Not `Debug`: it can hold a token (SEC-004).
#[derive(Clone)]
pub(crate) struct Query(Vec<(String, String)>);

impl Query {
    /// `None` for a string that does not parse (http-api.md §9.10).
    pub(crate) fn parse(raw: Option<&str>) -> Option<Self> {
        let raw = raw.unwrap_or_default();
        if raw.contains(';') {
            return None;
        }
        let value = |s: &str| {
            let bytes = decode(&s.replace('+', " "))?;
            // ruling: M5-Q16: bytes that are not UTF-8 match nothing.
            Some(String::from_utf8_lossy(&bytes).into_owned())
        };
        raw.split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                Some((value(k)?, value(v)?))
            })
            .collect::<Option<_>>()
            .map(Self)
    }

    /// The first value of `key`.
    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.all(key).next()
    }

    pub(crate) fn all(&self, key: &str) -> impl Iterator<Item = &str> {
        let of_key = self.0.iter().filter(move |(k, _)| k == key);
        of_key.map(|(_, v)| v.as_str())
    }

    /// Whether `key` is there, whatever its value (http-api.md §9.10).
    pub(crate) fn flag(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// All parameters sorted by name, each with a `=` (ruling M5-Q58), for an error text. Such a
    /// text can end up in a log, so `token` is left out (SEC-004); that is unsu's choice.
    pub(crate) fn sorted(&self) -> String {
        const ENCODED: &AsciiSet = &NON_ALPHANUMERIC
            .remove(b'-')
            .remove(b'.')
            .remove(b'_')
            .remove(b'~');
        let mut pairs: Vec<_> = self.0.iter().filter(|(k, _)| k != "token").collect();
        pairs.sort_by_key(|(k, _)| k);
        let encoded = |s| utf8_percent_encode(s, ENCODED);
        let pairs = pairs
            .iter()
            .map(|(k, v)| format!("{}={}", encoded(k), encoded(v)));
        // A space is a `+` (http-api.md §4.5, `w18`). No other `%20` is left, as `%` is encoded.
        pairs.collect::<Vec<_>>().join("&").replace("%20", "+")
    }

    /// `passing`, the one flag whose value counts (http-api.md §9.10).
    pub(crate) fn passing(&self) -> Result<bool, Response> {
        match self.get("passing") {
            None => Ok(false),
            Some("") => Ok(true),
            Some(v) => parse_bool(v).ok_or_else(|| bad_request("Invalid value for ?passing")),
        }
    }
}

/// `v` as Go reads a bool.
pub(crate) fn parse_bool(v: &str) -> Option<bool> {
    match v {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

/// The parameters of a read. Not `Debug`, for its token (SEC-004).
#[derive(Clone)]
pub(crate) struct ReadParams {
    pub dc: String,
    pub token: String,
    pub filter: String,
    pub stale: bool,
    pub consistent: bool,
    pub cached: bool,
    /// `Cache-Control`, which counts with `cached` only.
    pub control: Control,
    /// Nanoseconds, above 0 only; `Some` implies `stale`.
    pub max_stale: Option<i64>,
    pub index: u64,
    /// Nanoseconds; 0 and below: the default.
    pub wait: i64,
    pub near: String,
    pub node_meta: Option<IndexMap<String, String>>,
}

impl ReadParams {
    /// The parameters in `q` and `headers`, as this node, `node_name`, reads them. Of several bad
    /// ones the first in the order below is refused, which is unsu's choice.
    ///
    /// # Errors
    /// The 400 of http-api.md §3.2, §3.4, §9.5 and §9.10.
    pub(crate) fn parse(q: &Query, headers: &HeaderMap, node_name: &str) -> Result<Self, Response> {
        let own = |key: &str| q.get(key).unwrap_or_default().to_owned();
        let control =
            control(headers).ok_or_else(|| bad_request("Invalid Cache-Control header."))?;
        let (index, wait) = index_and_wait(q)?;
        let max_stale = match q.get("max_stale") {
            None | Some("") => None,
            Some(v) => {
                let bound = parse_go_signed(v)
                    .map_err(|_| bad_request(format!("Invalid max_stale value {}", quote(v))))?;
                Some(bound).filter(|n| *n > 0)
            }
        };
        let stale = q.flag("stale") || max_stale.is_some();
        let (consistent, cached) = (q.flag("consistent"), q.flag("cached"));
        for (other, name) in [(stale, "stale"), (cached, "cached")] {
            if consistent && other {
                return Err(bad_request(format!(
                    "Cannot specify ?{name} with ?consistent, conflicting semantics."
                )));
            }
        }
        let near = match q.get("near") {
            Some("_agent") => node_name.to_owned(),
            other => other.unwrap_or_default().to_owned(),
        };
        // A pair without a colon has an empty value, which no node has (http-api.md §7.7).
        let pairs = q.all("node-meta").map(|pair| {
            let (k, v) = pair.split_once(':').unwrap_or((pair, ""));
            (k.to_owned(), v.to_owned())
        });
        let node_meta: IndexMap<_, _> = pairs.collect();
        Ok(Self {
            dc: dc(q),
            token: token(q, headers),
            filter: own("filter"),
            stale,
            consistent,
            cached,
            control,
            max_stale,
            index,
            wait,
            near,
            node_meta: Some(node_meta).filter(|m| !m.is_empty()),
        })
    }
}

impl ReadParams {
    /// How it asks the cache; `None` without `?cached`.
    pub(crate) fn cached(&self) -> Option<Ask> {
        self.cached.then_some(Ask {
            index: self.index,
            wait: self.wait,
            control: self.control,
        })
    }
}

/// `?index=`, and `?wait=` in nanoseconds.
///
/// # Errors
/// The 400 for one that cannot be read.
pub(crate) fn index_and_wait(q: &Query) -> Result<(u64, i64), Response> {
    let index = match q.get("index") {
        None | Some("") => 0,
        // `u64::from_str` alone takes a plus.
        Some(v) if v.starts_with('+') => return Err(bad_request("Invalid index")),
        Some(v) => v.parse().map_err(|_| bad_request("Invalid index"))?,
    };
    let wait = match q.get("wait") {
        None | Some("") => 0,
        Some(v) => parse_go_signed(v).map_err(|_| bad_request("Invalid wait time"))?,
    };
    Ok((index, wait))
}

/// `?dc=`; empty for the server's own.
pub(crate) fn dc(q: &Query) -> String {
    q.get("dc").unwrap_or_default().to_owned()
}

/// The token of a request, from the first of its three places that has one (http-api.md §3.3).
/// The order is unsu's choice, and that an empty one is none.
pub(crate) fn token(q: &Query, headers: &HeaderMap) -> String {
    let header = |name| headers.get(name).and_then(|v| v.to_str().ok());
    let bearer = || header("authorization")?.strip_prefix("Bearer ");
    let places = [q.get("token"), header("x-consul-token"), bearer()];
    let mut given = places.into_iter().flatten().filter(|t| !t.is_empty());
    given.next().unwrap_or_default().to_owned()
}

/// `Cache-Control`; `None` if a `max-age=` or `stale-if-error=` has no whole number (http-api.md §9.5).
/// The last of two counts, and what is below 0 has no effect (cache.md §3). `must-revalidate` is
/// `max-age=0` (ruling M12-Q3).
fn control(headers: &HeaderMap) -> Option<Control> {
    let mut control = Control::default();
    let mut always = false;
    for line in headers.get_all(header::CACHE_CONTROL) {
        let line = String::from_utf8_lossy(line.as_bytes()).to_ascii_lowercase();
        for directive in line.split(',').map(str::trim) {
            always |= directive == "must-revalidate";
            let (field, n) = if let Some(n) = directive.strip_prefix("max-age=") {
                (&mut control.max_age, n)
            } else if let Some(n) = directive.strip_prefix("stale-if-error=") {
                (&mut control.stale_if_error, n)
            } else {
                continue;
            };
            let digits = n.strip_prefix('-').unwrap_or(n);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            if digits == n {
                *field = Some(Duration::from_secs(n.parse().unwrap_or(u64::MAX)));
            }
        }
    }
    if always {
        control.max_age = Some(Duration::ZERO);
    }
    Some(control)
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use axum::http::{HeaderValue, StatusCode, header};

    use super::*;

    fn query(raw: &str) -> Query {
        Query::parse(Some(raw)).unwrap()
    }

    fn read(raw: &str) -> ReadParams {
        ReadParams::parse(&query(raw), &HeaderMap::new(), "node-1").unwrap()
    }

    /// The text of a 400.
    async fn refused<T>(r: Result<T, Response>) -> String {
        let r = r.err().expect("a refusal");
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
        String::from_utf8(body.to_vec()).unwrap()
    }

    async fn refused_read(raw: &str) -> String {
        refused(ReadParams::parse(&query(raw), &HeaderMap::new(), "node-1")).await
    }

    // req: API-004
    #[test]
    fn flags_need_no_value() {
        for raw in ["stale", "stale=", "stale=false", "a=b&stale"] {
            assert!(query(raw).flag("stale") && read(raw).stale, "{raw}");
        }
        assert!(!query("Stale").flag("stale") && !read("Stale").stale);
        assert!(!Query::parse(None).unwrap().flag("stale"));
    }

    // req: API-004
    #[tokio::test]
    async fn passing_reads_its_value() {
        for raw in ["", "0", "f", "F", "FALSE", "false", "False"] {
            let raw = if raw.is_empty() {
                String::new()
            } else {
                format!("passing={raw}")
            };
            assert!(!query(&raw).passing().unwrap(), "{raw}");
        }
        for raw in ["", "=", "=1", "=t", "=T", "=TRUE", "=true", "=True"] {
            assert!(query(&format!("passing{raw}")).passing().unwrap(), "{raw}");
        }
        for raw in ["no", "abc", "x", "tRue"] {
            let got = refused(query(&format!("passing={raw}")).passing()).await;
            assert_eq!(got, "Invalid value for ?passing", "{raw}");
        }
    }

    // req: API-004
    #[test]
    fn first_value_counts() {
        let q = query("dc=a&tag=1&dc=b&tag=2&tag=");
        assert_eq!(q.get("dc"), Some("a"));
        assert_eq!(q.get("DC"), None);
        assert_eq!(q.all("tag").collect::<Vec<_>>(), ["1", "2", ""]);
    }

    // req: API-004
    #[test]
    fn plus_is_a_space() {
        assert_eq!(query("a+b=c+d%2B").get("a b"), Some("c d+"));
    }

    // req: API-004
    #[test]
    fn percent_decodes_once() {
        assert_eq!(query("k=a%2525&%6b2=x%3d%26").get("k"), Some("a%25"));
        assert_eq!(query("%6b2=x%3D%26").get("k2"), Some("x=&"));
        assert_eq!(query("a=b=c&&").get("a"), Some("b=c"));
    }

    // req: API-003
    #[test]
    fn bad_strings_do_not_parse() {
        for raw in ["a=%zz", "a=%2", "a;b", "%", "ok=1&a=%%41"] {
            assert!(Query::parse(Some(raw)).is_none(), "{raw}");
        }
    }

    // req: API-003
    #[test]
    fn other_bytes_are_replaced() {
        assert_eq!(query("dc=%ff").get("dc"), Some("\u{fffd}"));
    }

    // req: API-004, API-006
    #[tokio::test]
    async fn index_and_wait_texts() {
        for v in ["abc", "-1", "1.5", "0x10", "%2B1", "18446744073709551616"] {
            let got = refused_read(&format!("index={v}")).await;
            assert_eq!(got, "Invalid index", "{v}");
        }
        assert_eq!(read("index=18446744073709551615").index, u64::MAX);
        assert_eq!((read("index=").index, read("").index), (0, 0));
        for v in ["abc", "60", "+1s"] {
            let got = refused_read(&format!("wait={v}")).await;
            assert_eq!(got, "Invalid wait time", "{v}");
        }
        for (v, want) in [
            ("", 0),
            ("0", 0),
            ("1.5s", 1_500_000_000),
            ("%2B1s", 1_000_000_000),
            ("-1s", -1_000_000_000),
        ] {
            assert_eq!(read(&format!("wait={v}")).wait, want, "{v}");
        }
    }

    // req: API-006
    #[tokio::test]
    async fn modes_conflict() {
        const STALE: &str = "Cannot specify ?stale with ?consistent, conflicting semantics.";
        const CACHED: &str = "Cannot specify ?cached with ?consistent, conflicting semantics.";
        for (raw, want) in [
            ("stale&consistent", STALE),
            ("consistent&max_stale=1s", STALE),
            ("cached&consistent", CACHED),
        ] {
            assert_eq!(refused_read(raw).await, want, "{raw}");
        }
        let p = read("consistent&max_stale=0s");
        assert!(p.consistent && !p.stale && !p.cached);
        let p = read("cached&stale");
        assert!(p.cached && p.stale && !p.consistent);
    }

    // req: API-006
    #[tokio::test]
    async fn max_stale_above_zero_implies_stale() {
        let p = read("max_stale=10s");
        assert_eq!((p.stale, p.max_stale), (true, Some(10_000_000_000)));
        for raw in ["max_stale=0s", "max_stale=-1s", "max_stale="] {
            let p = read(raw);
            assert_eq!((p.stale, p.max_stale), (false, None), "{raw}");
        }
        for (v, want) in [
            ("abc", r#"Invalid max_stale value "abc""#),
            ("10", r#"Invalid max_stale value "10""#),
            ("%22", r#"Invalid max_stale value "\"""#),
        ] {
            assert_eq!(refused_read(&format!("max_stale={v}")).await, want);
        }
    }

    // req: API-006
    #[tokio::test]
    async fn cache_control_must_be_readable() {
        let read = |v: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_bytes(v.as_bytes()).unwrap(),
            );
            ReadParams::parse(&query(""), &headers, "node-1")
        };
        for v in ["max-age=abc", "Max-Age=", "max-age=1s", "stale-if-error=x"] {
            let got = refused(read(v)).await;
            assert_eq!(got, "Invalid Cache-Control header.", "{v}");
        }
        for v in [
            "max-age",
            "max-age=-1",
            "max-age=60, must-revalidate",
            "no-cache",
            "é",
        ] {
            assert!(read(v).is_ok(), "{v}");
        }
        let two = ["max-age=1", "max-age=x"].map(|v| {
            let value = HeaderValue::from_static(v);
            (header::CACHE_CONTROL, value)
        });
        let two = two.into_iter().collect();
        assert!(ReadParams::parse(&query(""), &two, "node-1").is_err());
    }

    // req: API-006, CACHE-001
    #[test]
    fn control_is_read() {
        let read = |lines: &[&'static str]| {
            let lines = lines.iter().map(|v| {
                let value = HeaderValue::from_static(v);
                (header::CACHE_CONTROL, value)
            });
            let p = ReadParams::parse(&query("cached"), &lines.collect(), "node-1");
            let secs = |d: Option<Duration>| d.map(|d| d.as_secs());
            let c = p.unwrap().control;
            (secs(c.max_age), secs(c.stale_if_error))
        };
        // cache.md §3; ruling: M12-Q3.
        for (lines, want) in [
            (&[][..], (None, None)),
            (&["max-age=60"], (Some(60), None)),
            (&["MAX-Age=60,Stale-If-Error=7"], (Some(60), Some(7))),
            (&["max-age=60, max-age=5"], (Some(5), None)),
            (&["max-age=5", "max-age=60"], (Some(60), None)),
            (&["stale-if-error=9", "max-age=1"], (Some(1), Some(9))),
            (&["max-age=60, must-revalidate"], (Some(0), None)),
            (&["Must-Revalidate , max-age=60"], (Some(0), None)),
            (&["max-age=60, max-age=-1"], (Some(60), None)),
            (&["max-age, no-cache, no-store, s-maxage=3"], (None, None)),
            (&["max-age=99999999999999999999"], (Some(u64::MAX), None)),
        ] {
            assert_eq!(read(lines), want, "{lines:?}");
        }
    }

    // req: API-004
    #[test]
    fn node_meta_pairs() {
        let meta = |raw: &str| {
            let pairs = read(raw).node_meta?;
            Some(pairs.into_iter().collect::<Vec<_>>())
        };
        let pair = |k: &str, v: &str| (k.to_owned(), v.to_owned());
        assert_eq!(
            meta("node-meta=rack:r1&node-meta=zone:z"),
            Some(vec![pair("rack", "r1"), pair("zone", "z")])
        );
        assert_eq!(meta("node-meta=bad"), Some(vec![pair("bad", "")]));
        assert_eq!(meta("node-meta=a:b:c"), Some(vec![pair("a", "b:c")]));
        assert_eq!(meta("dc=x"), None);
    }

    // req: API-004
    #[test]
    fn near_agent_is_this_node() {
        for (raw, want) in [
            ("near=_agent", "node-1"),
            ("near=_ip", "_ip"),
            ("near=n2", "n2"),
            ("", ""),
        ] {
            assert_eq!(read(raw).near, want, "{raw}");
        }
    }

    // req: API-004
    #[test]
    fn a_token_comes_from_any_of_its_three_places() {
        let token = |raw: &str, headers: &[(&'static str, &'static str)]| {
            let headers = headers.iter().map(|(k, v)| {
                let name = header::HeaderName::from_static(k);
                (name, HeaderValue::from_static(v))
            });
            let p = ReadParams::parse(&query(raw), &headers.collect(), "node-1");
            p.unwrap().token
        };
        assert_eq!(token("token=q", &[]), "q");
        assert_eq!(token("", &[("x-consul-token", "h")]), "h");
        assert_eq!(token("", &[("authorization", "Bearer b")]), "b");
        assert_eq!(token("", &[("authorization", "Basic b")]), "");
        assert_eq!(token("", &[]), "");
        let (header, bearer) = (("x-consul-token", "h"), ("authorization", "Bearer b"));
        assert_eq!(token("token=q", &[bearer, header]), "q");
        assert_eq!(token("", &[bearer, header]), "h");
        // An empty one is none.
        assert_eq!(token("token=", &[bearer, header]), "h");
        assert_eq!(token("token=", &[bearer, ("x-consul-token", "")]), "b");
        assert_eq!(token("token&token=q", &[]), "");
    }

    // req: API-004
    #[test]
    fn dc_and_filter_are_taken_as_they_are() {
        let p = read("dc=dc2&filter=Node+%3D%3D+%22a%22");
        assert_eq!(
            (p.dc.as_str(), p.filter.as_str()),
            ("dc2", r#"Node == "a""#)
        );
    }
}
