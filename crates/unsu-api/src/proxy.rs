//! The proxy variables (cli.md §3.5): `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`, in small letters
//! too, but not `ALL_PROXY`, which reqwest would read by itself.

use std::ffi::OsString;
use std::net::{IpAddr, Ipv6Addr};

use hyper_util::client::proxy::matcher::Matcher;
use percent_encoding::percent_decode_str;
use reqwest::Url;

use crate::error::escape;
use crate::{Error, Secret};

/// A proxy to use.
pub(crate) struct Found {
    pub url: Url,
    /// Its credentials in every form in which somebody could send them back.
    pub secrets: Vec<Secret>,
}

/// The proxy for `url`, if one is set for it. `env` gives a variable.
pub(crate) fn proxy(
    url: &Url,
    env: &dyn Fn(&str) -> Option<OsString>,
) -> Result<Option<Found>, Error> {
    let host = url.host_str().unwrap_or_default();
    let ip = host.trim_matches(['[', ']']).parse::<IpAddr>();
    let ip = ip.ok().map(|ip| ip.to_canonical());
    if host == "localhost" || ip.is_some_and(|ip| ip.is_loopback()) {
        return Ok(None);
    }
    let set = |large: &str, small: &str| {
        let given = |name| {
            // What is no UTF-8 becomes U+FFFD, which nothing below can read.
            let value = env(name)?.to_string_lossy().into_owned();
            Some(value).filter(|v| !v.is_empty())
        };
        // In a CGI script it is a header of whoever called it: he would get the token.
        let foreign = large == "HTTP_PROXY" && env("REQUEST_METHOD").is_some();
        let large = given(large).filter(|_| !foreign);
        large.or_else(|| given(small))
    };
    let (large, small) = if url.scheme() == "https" {
        ("HTTPS_PROXY", "https_proxy")
    } else {
        ("HTTP_PROXY", "http_proxy")
    };
    let Some(typed) = set(large, small) else {
        return Ok(None);
    };
    let no = set("NO_PROXY", "no_proxy").unwrap_or_default();
    let mut unread = None;
    for entry in no.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        match excepts(entry, url, ip) {
            Some(true) => return Ok(None),
            Some(false) => {}
            None => unread = Some(entry),
        }
    }
    if let Some(entry) = unread {
        // It may mean this agent, and the proxy reads the token. Without a user and a password.
        let entry = entry.rsplit('@').next().unwrap_or_default();
        return Err(Error::Settings(format!(
            "NO_PROXY holds an entry that cannot be read: {}",
            escape(entry)
        )));
    }
    let typed = if typed.contains("://") {
        typed
    } else {
        format!("http://{typed}")
    };
    match Url::parse(&typed) {
        Ok(proxy) if matches!(proxy.scheme(), "http" | "https") && !typed.contains('\u{fffd}') => {
            Ok(Some(Found {
                secrets: secrets(&typed, &proxy),
                url: proxy,
            }))
        }
        // Without the value: it may hold a password.
        _ => Err(Error::Settings(format!(
            "{large} is not the address of an HTTP proxy"
        ))),
    }
}

/// Whether `entry` of `NO_PROXY` means the agent at `url`, whose address is `ip`; `None` if it cannot
/// be read. The recordings (cli.md §3.5) have an address, a network and `*`. The rest is unsu's own:
/// a name with all below it, also as `.name` and `*.name`, and a port behind each.
fn excepts(entry: &str, url: &Url, ip: Option<IpAddr>) -> Option<bool> {
    let bare = |s: &str| {
        let inner = s.strip_prefix('[').and_then(|s| s.strip_suffix(']'));
        inner.unwrap_or(s).to_owned()
    };
    // The colons of an IPv6 address come before that of a port.
    if let Some(fits) = holds(&bare(entry), ip) {
        return Some(fits);
    }
    let (host, port) = match entry.rsplit_once(':') {
        Some((host, port)) => (host, Some(port.parse::<u16>().ok()?)),
        None => (entry, None),
    };
    let fits = if host == "*" {
        true
    } else {
        holds(&bare(host), ip).or_else(|| is_below(host, url))?
    };
    Some(fits && port.is_none_or(|port| url.port_or_known_default() == Some(port)))
}

/// Whether `ip` is the address `net` or in the network `net`; `None` if `net` is neither.
fn holds(net: &str, ip: Option<IpAddr>) -> Option<bool> {
    let (first, len) = match net.split_once('/') {
        Some((first, len)) => (first, Some(len.parse::<u32>().ok()?)),
        None => (net, None),
    };
    // An IPv4 address counts as `::ffff:a.b.c.d`.
    let bits = |ip| match ip {
        IpAddr::V4(ip) => ip.to_ipv6_mapped().to_bits(),
        IpAddr::V6(ip) => Ipv6Addr::to_bits(ip),
    };
    let first: IpAddr = first.parse().ok()?;
    let size: u32 = if first.is_ipv4() { 32 } else { 128 };
    let free = size.checked_sub(len.unwrap_or(size))?;
    let same = |ip| {
        let differ = bits(ip) ^ bits(first);
        differ.checked_shr(free).unwrap_or(0) == 0
    };
    Some(ip.is_some_and(same))
}

/// Whether the host of `url` is `name` or below it; `None` if `name` is no name.
fn is_below(name: &str, url: &Url) -> Option<bool> {
    let name = name
        .strip_prefix('*')
        .map_or(Some(name), |rest| rest.starts_with('.').then_some(rest))?;
    let name = name.strip_prefix('.').unwrap_or(name);
    let is_name = name.chars().any(char::is_alphabetic)
        && name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '.' | '-' | '_'));
    // The host of a URL is in small letters and in Punycode.
    let name = Url::parse(&format!("http://{name}"))
        .ok()
        .filter(|_| is_name)?;
    let name = name.domain()?.trim_end_matches('.');
    let host = url.domain().unwrap_or_default().trim_end_matches('.');
    let above = host.strip_suffix(name);
    Some(above.is_some_and(|above| above.is_empty() || above.ends_with('.')))
}

/// The password of `proxy`, or its user if there is none: as `typed`, encoded, decoded and as the
/// header has it.
fn secrets(typed: &str, proxy: &Url) -> Vec<Secret> {
    let encoded = proxy.password().unwrap_or(proxy.username());
    let typed = typed.split_once("://").map_or(typed, |(_, rest)| rest);
    let typed = typed.rsplit_once('@').map_or("", |(user, _)| user);
    let typed = typed
        .split_once(':')
        .map_or(typed, |(_, password)| password);
    let decoded = percent_decode_str(encoded).decode_utf8_lossy();
    // What reqwest makes of it, by the same function.
    let matcher = Matcher::builder().all(proxy.as_str()).build();
    let used = matcher.intercept(&hyper::Uri::from_static("http://agent"));
    let header = used.as_ref().and_then(|used| used.basic_auth());
    let header = header.and_then(|v| v.to_str().ok()?.strip_prefix("Basic "));
    [typed, encoded, &decoded, header.unwrap_or_default()]
        .into_iter()
        .filter(|s| !s.is_empty())
        .map(Secret::new)
        .collect()
}

#[cfg(test)]
mod tests {
    use std::os::unix::ffi::OsStringExt as _;

    use super::*;

    fn ask(url: &str, set: &[(&str, &str)]) -> Result<Option<String>, Error> {
        let env = |name: &str| {
            let found = set.iter().find(|(n, _)| *n == name);
            found.map(|(_, v)| OsString::from(v))
        };
        let found = proxy(&Url::parse(url).expect(url), &env)?;
        Ok(found.map(|p| p.url.to_string()))
    }

    // req: CLI-002 (cli.md §3.5; `fixtures/cli/more/f5-proxies.txt`)
    #[test]
    fn which_proxy() {
        const P: (&str, &str) = ("HTTP_PROXY", "http://p:1");
        const S: (&str, &str) = ("HTTPS_PROXY", "http://s:1");
        let agent = "http://10.0.0.5:8500/";
        let (p, s) = (Some("http://p:1/"), Some("http://s:1/"));
        for (url, set, want) in [
            (agent, &[][..], None),
            (agent, &[P, S], p),
            (agent, &[S], None),
            ("https://10.0.0.5:8501/", &[P, S], s),
            ("https://10.0.0.5:8501/", &[P], None),
            ("http://nosuch.test:8500/", &[P], p),
            (agent, &[("http_proxy", "http://p:1")], p),
            (agent, &[("HTTP_PROXY", ""), ("http_proxy", "p:1")], p),
            (agent, &[("HTTP_PROXY", "p:1")], p),
            (agent, &[("ALL_PROXY", "http://p:1")], None),
            (agent, &[("all_proxy", "http://p:1")], None),
            // in a CGI script only the capital one can come from a caller
            (agent, &[P, ("REQUEST_METHOD", "GET")], None),
            (
                agent,
                &[P, ("http_proxy", "http://q:1"), ("REQUEST_METHOD", "GET")],
                Some("http://q:1/"),
            ),
            ("https://10.0.0.5:8501/", &[S, ("REQUEST_METHOD", "GET")], s),
            // never for loopback
            ("http://127.0.0.1:8500/", &[P], None),
            ("http://127.9.9.9:8500/", &[P], None),
            ("http://localhost:8500/", &[P], None),
            ("http://[::1]:8500/", &[P], None),
            ("http://[::ffff:127.0.0.1]:8500/", &[P], None),
            // NO_PROXY
            (agent, &[P, ("NO_PROXY", "10.0.0.5")], None),
            (agent, &[P, ("no_proxy", "10.0.0.5")], None),
            (agent, &[P, ("NO_PROXY", "x.test, 10.0.0.0/8")], None),
            (agent, &[P, ("NO_PROXY", "x.test, *")], None),
            (agent, &[P, ("NO_PROXY", "10.0.0.6,192.168.0.0/16")], p),
            ("http://a.x.test/", &[P, ("NO_PROXY", "x.test")], None),
            ("http://ax.test/", &[P, ("NO_PROXY", "x.test")], p),
            (
                "http://[2001:db8::1]/",
                &[P, ("NO_PROXY", "2001:db8::1")],
                None,
            ),
        ] {
            let got = ask(url, set).expect(url);
            assert_eq!(got.as_deref(), want, "{url} {set:?}");
        }
    }

    // req: CLI-002, SEC-004
    #[test]
    fn who_goes_without_a_proxy() {
        const V4: &str = "http://10.0.0.5:8500/";
        const V6: &str = "http://[2001:db8::1]:8500/";
        const NAME: &str = "http://agent.corp:8500/";
        const MAPPED: &str = "http://[::ffff:10.0.0.5]:8500/";
        for (url, entry, direct) in [
            // with a port: both must fit
            (V4, "10.0.0.5:8500", true),
            (V4, "10.0.0.5:8501", false),
            (V4, "10.0.0.6:8500", false),
            (V4, "10.0.0.0/8:8500", true),
            (V6, "[2001:db8::1]:8500", true),
            (V6, "[2001:db8::1]:8501", false),
            (V6, "[2001:db8::2]:8500", false),
            (V6, "[2001:db8::1]", true),
            (NAME, "agent.corp:8500", true),
            (NAME, "corp:8500", true),
            (NAME, "agent.corp:8501", false),
            (NAME, "*:8500", true),
            (NAME, "*:8501", false),
            // the port of the scheme
            ("http://agent.corp/", "agent.corp:80", true),
            ("http://agent.corp/", "agent.corp:443", false),
            ("https://agent.corp/", "agent.corp:443", true),
            // names
            (NAME, "*.corp", true),
            (NAME, ".corp", true),
            (NAME, "*.corp:8500", true),
            (NAME, "*.CORP", true),
            (NAME, "corp.", true),
            ("http://agent.corp./", "agent.corp", true),
            ("http://agentcorp/", "*.corp", false),
            ("http://xn--bcher-kva.test/", "bücher.test", true),
            // networks
            (V4, "10.0.0.4/31", true),
            (V4, "10.0.0.6/31", false),
            (V4, "0.0.0.0/0", true),
            (V4, "10.0.0.0/08", true),
            (V6, "2001:db8::/32", true),
            (V6, "2001:db9::/32", false),
            (V6, "::/0", true),
            (V6, "0.0.0.0/0", false),
            (NAME, "0.0.0.0/0", false),
            (MAPPED, "10.0.0.5", true),
            (V4, "::ffff:10.0.0.5", true),
        ] {
            for list in [entry.to_owned(), format!("x.test , {entry},")] {
                let set = [
                    ("HTTP_PROXY", "http://p:1"),
                    ("HTTPS_PROXY", "http://p:1"),
                    ("NO_PROXY", &*list),
                ];
                let got = ask(url, &set).expect(entry);
                assert_eq!(got.is_none(), direct, "{url} {list}");
            }
        }
    }

    // req: CLI-002, SEC-004: the token does not go to a proxy that the user may have excluded.
    #[test]
    fn an_exception_that_cannot_be_read() {
        for entry in [
            "10.0.0.5:http",
            "10.0.0.5:99999",
            "10.0.0.0/33",
            "10.0.0.0/x",
            "10.0.0",
            "10.0.0.*",
            "10.0.0.1-10.0.0.9",
            "*corp",
            "a.*.corp",
            "*.",
            ".",
            "a.corp b.corp",
            "a.corp;b.corp",
            "http://a.corp",
            "a.corp/x",
            "[2001:db8::1",
            "2001:db8::1%eth0",
        ] {
            let list = format!("x.test,{entry}");
            let set = [("HTTP_PROXY", "http://p:1"), ("NO_PROXY", &*list)];
            let e = ask("http://10.0.0.5:8500/", &set).expect_err(entry);
            assert_eq!(
                e.to_string(),
                format!("NO_PROXY holds an entry that cannot be read: {entry}")
            );
            // It does no harm where no proxy is used, or another entry says enough.
            let set = [("NO_PROXY", &*list)];
            assert_eq!(ask("http://10.0.0.5:8500/", &set).ok(), Some(None));
            let list = format!("{list},10.0.0.5");
            let set = [("HTTP_PROXY", "http://p:1"), ("NO_PROXY", &*list)];
            assert_eq!(ask("http://10.0.0.5:8500/", &set).ok(), Some(None));
        }
        let set = [
            ("HTTP_PROXY", "http://p:1"),
            ("no_proxy", "http://user:pass@h\u{1b}"),
        ];
        let e = ask("http://10.0.0.5/", &set).expect_err("a URL");
        assert_eq!(
            e.to_string(),
            "NO_PROXY holds an entry that cannot be read: h\\x1b"
        );
    }

    // req: CLI-002, SEC-004
    #[test]
    fn a_variable_that_is_no_text_counts_as_set() {
        let url = Url::parse("http://192.0.2.1/").expect("a URL");
        let ask = |bad: &str, value: &[u8]| {
            let env = |name: &str| match name {
                _ if name == bad => Some(OsString::from_vec(value.to_vec())),
                "HTTP_PROXY" => Some("http://p:1".into()),
                _ => None,
            };
            proxy(&url, &env).err().map(|e| e.to_string())
        };
        let list = "NO_PROXY holds an entry that cannot be read: \u{fffd}";
        assert_eq!(ask("NO_PROXY", b"x.test,\xff").as_deref(), Some(list));
        assert_eq!(ask("NO_PROXY", b"\xff,192.0.2.1"), None);
        let no = Some("HTTP_PROXY is not the address of an HTTP proxy".to_owned());
        assert_eq!(ask("HTTP_PROXY", b"http://user:\xff@p:1"), no);
        assert_eq!(ask("HTTP_PROXY", b"http://\xff:1"), no);
    }

    // req: CLI-002, SEC-004
    #[test]
    fn a_proxy_that_cannot_be_used() {
        for bad in [
            "socks5://user:pass@p:1",
            "http://user:pass@",
            "user:pass@p:x",
        ] {
            let e = ask("http://10.0.0.5/", &[("HTTP_PROXY", bad)]).expect_err(bad);
            assert_eq!(
                e.to_string(),
                "HTTP_PROXY is not the address of an HTTP proxy"
            );
            // It does no harm where it is not used.
            assert_eq!(
                ask("http://127.0.0.1/", &[("HTTP_PROXY", bad)]).ok(),
                Some(None)
            );
        }
    }
}
