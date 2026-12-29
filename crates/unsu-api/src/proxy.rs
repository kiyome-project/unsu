//! The proxy variables (cli.md §3.5): `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`, in small letters
//! too, but not `ALL_PROXY`, which reqwest would read by itself.

use std::net::IpAddr;

use hyper_util::client::proxy::matcher::Matcher;
use reqwest::Url;

use crate::Error;

/// The proxy for `url`, if one is set for it. `env` gives a variable.
pub(crate) fn proxy(url: &Url, env: &dyn Fn(&str) -> Option<String>) -> Result<Option<Url>, Error> {
    let host = url.host_str().unwrap_or_default();
    let ip = host.trim_matches(['[', ']']).parse::<IpAddr>();
    // In a CGI script `HTTP_PROXY` is a header of whoever called it: he would get the token.
    if host == "localhost"
        || ip.is_ok_and(|ip| ip.to_canonical().is_loopback())
        || env("REQUEST_METHOD").is_some()
    {
        return Ok(None);
    }
    let set = |large: &str, small: &str| {
        let given = |name| env(name).filter(|v| !v.is_empty());
        given(large).or_else(|| given(small))
    };
    let (large, small) = if url.scheme() == "https" {
        ("HTTPS_PROXY", "https_proxy")
    } else {
        ("HTTP_PROXY", "http_proxy")
    };
    let Some(proxy) = set(large, small) else {
        return Ok(None);
    };
    let no = set("NO_PROXY", "no_proxy").unwrap_or_default();
    // For hyper-util `*` is every name, but no address. A matcher that would send all to a proxy
    // says what the rest of the list excepts.
    let refuse = || Error::Settings(format!("{large} is not the address of an HTTP proxy"));
    let uri = url.as_str().parse().map_err(|_| refuse())?;
    let all = Matcher::builder().all("http://proxy").no(no.as_str());
    if no.split(',').any(|part| part.trim() == "*") || all.build().intercept(&uri).is_none() {
        return Ok(None);
    }
    let proxy = if proxy.contains("://") {
        proxy
    } else {
        format!("http://{proxy}")
    };
    match Url::parse(&proxy) {
        Ok(proxy) if matches!(proxy.scheme(), "http" | "https") => Ok(Some(proxy)),
        // Without the value: it may hold a password.
        _ => Err(refuse()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(url: &str, set: &[(&str, &str)]) -> Result<Option<String>, Error> {
        let env = |name: &str| {
            let found = set.iter().find(|(n, _)| *n == name);
            found.map(|(_, v)| (*v).to_owned())
        };
        let found = proxy(&Url::parse(url).expect(url), &env)?;
        Ok(found.map(|p| p.to_string()))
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
            (agent, &[P, ("REQUEST_METHOD", "GET")], None),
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
