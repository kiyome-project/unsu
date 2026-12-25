//! The browser guard (rulings M5-Q10, Q42; http-api.md §9.12).
#![allow(clippy::unwrap_used, clippy::panic)] // test-only crate

mod common;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, Request, Version, header};
use common::{Answer, on_server, request, send};
use unsu_http::ConnInfo;

const LEADER: &str = "/v1/status/leader";
const LOOPBACK: &str = "127.0.0.1:8500";
const LAN: &str = "10.0.0.5:8500";

/// A request that reaches the listener at `local` with these lines for `Host` and `Origin`.
fn asked(method: &str, local: &str, hosts: &[&str], origins: &[&str]) -> Request<Body> {
    let mut r = request(method, LEADER);
    let client = "127.0.0.1:40000".parse().unwrap();
    r.extensions_mut()
        .insert(ConnInfo::new(client, local.parse().unwrap()));
    r.headers_mut().remove(header::HOST);
    for (name, values) in [(header::HOST, hosts), (header::ORIGIN, origins)] {
        for value in values {
            let value = HeaderValue::from_bytes(value.as_bytes()).unwrap();
            r.headers_mut().append(&name, value);
        }
    }
    r
}

/// `r` with these lines for `Sec-Fetch-Site`.
fn from_site(mut r: Request<Body>, sites: &[&'static str]) -> Request<Body> {
    for site in sites {
        let site = HeaderValue::from_static(site);
        r.headers_mut().append("sec-fetch-site", site);
    }
    r
}

/// The 403 names the way out, and holds nothing of the server.
fn assert_refused(a: &Answer, what: &str) {
    assert_eq!(a.status, 403, "{what}: {}", a.text());
    assert!(a.text().contains("compat_mode"), "{what}: {}", a.text());
    let kind = a.header("content-type");
    assert_eq!(kind, Some("text/plain; charset=utf-8"), "{what}");
    assert_eq!(a.header("allow"), None, "{what}");
}

async fn status(app: &Router, r: Request<Body>) -> u16 {
    send(app, r).await.status.as_u16()
}

// req: SEC-010
#[test]
fn foreign_host_on_loopback_is_refused() {
    on_server("", async |app| {
        for host in [
            "evil.example:8500",
            "evil.example",
            "localhost.evil.example",
            "evillocalhost",
            "127.0.0.1.evil.example",
            "127.0.0.1@evil.example",
            "node-1.evil.example",
            ":8500",
        ] {
            for method in ["GET", "PUT", "OPTIONS"] {
                let a = send(&app, asked(method, LOOPBACK, &[host], &[])).await;
                assert_refused(&a, &format!("{method} {host}"));
            }
        }
        // A page there is of the same origin as its own name.
        let r = asked("PUT", LOOPBACK, &["evil.example"], &["http://evil.example"]);
        assert_refused(&send(&app, r).await, "same origin");
        let mut unknown = asked("GET", LOOPBACK, &["evil.example"], &[]);
        *unknown.uri_mut() = "/v1/nope".parse().unwrap();
        assert_refused(&send(&app, unknown).await, "unknown path");
    });
}

// req: SEC-010
#[test]
fn a_mapped_loopback_is_loopback() {
    on_server("", async |app| {
        for local in ["[::ffff:127.0.0.1]:8500", "[::1]:8500", "127.0.0.2:8500"] {
            let a = send(&app, asked("GET", local, &["evil.example:8500"], &[])).await;
            assert_refused(&a, local);
        }
    });
}

// req: SEC-010
#[test]
fn a_request_without_its_connection_is_checked() {
    on_server("", async |app| {
        let mut r = asked("GET", LAN, &["evil.example"], &[]);
        r.extensions_mut().remove::<ConnInfo>();
        assert_refused(&send(&app, r).await, "no ConnInfo");
    });
}

// req: SEC-010
#[test]
fn what_no_browser_sends_is_refused() {
    on_server("", async |app| {
        let own = "http://localhost:8500";
        for local in [LOOPBACK, LAN] {
            let two = asked("PUT", local, &["localhost:8500"], &[own, own]);
            assert_refused(&send(&app, two).await, "two origins");
            let mut old = asked("PUT", local, &[], &[own]);
            *old.version_mut() = Version::HTTP_10;
            assert_refused(&send(&app, old).await, "no host");
            let empty = asked("PUT", local, &[""], &[own]);
            assert_refused(&send(&app, empty).await, "an empty host");
        }
    });
}

// req: SEC-010
#[test]
fn tools_pass_the_browser_guard() {
    on_server("", async |app| {
        for host in [
            "127.0.0.1:8500",
            "[::1]:8500",
            "[::1]",
            "192.0.2.7",
            "localhost",
            "LOCALHOST:8500",
            "a.localhost",
            "node-1",
            "NODE-1:8500",
            "",
        ] {
            let r = asked("GET", LOOPBACK, &[host], &[]);
            assert_eq!(status(&app, r).await, 200, "{host}");
        }
        let mut old = asked("GET", LOOPBACK, &[], &[]);
        *old.version_mut() = Version::HTTP_10;
        assert_eq!(status(&app, old).await, 200);
        let named = asked("GET", LAN, &["consul.example"], &[]);
        assert_eq!(status(&app, named).await, 200);
        // A page may read what its browser lets it read.
        let read = asked("GET", LOOPBACK, &["localhost"], &["https://evil.example"]);
        assert_eq!(status(&app, read).await, 200);
    });
}

// req: SEC-010
#[test]
fn cross_origin_write_is_refused() {
    let open = r#"http_config { response_headers { "access-control-allow-origin" = "*" } }"#;
    for hcl in ["", open] {
        on_server(hcl, async |app| {
            for local in [LOOPBACK, LAN] {
                for origin in [
                    "https://evil.example",
                    "null",
                    "",
                    "http://localhost",
                    "http://localhost:8501",
                    "https://localhost",
                    "http://localhost:8500.evil.example",
                    "http://localhost:8500@evil.example",
                    "http://localhost:8500/",
                    "ftp://localhost:8500",
                    "localhost:8500",
                ] {
                    for method in ["POST", "PUT", "DELETE", "PATCH"] {
                        let r = asked(method, local, &["localhost:8500"], &[origin]);
                        let what = format!("{method} {origin:?} {local}");
                        assert_refused(&send(&app, r).await, &what);
                    }
                }
            }
        });
    }
}

// req: SEC-010
#[test]
fn a_rebound_write_is_refused_everywhere() {
    on_server("", async |app| {
        let asked = |method, origin| asked(method, LAN, &["evil.example:8500"], origin);
        for method in ["POST", "PUT", "DELETE"] {
            for origin in [
                &["http://evil.example:8500"][..],
                &["HTTP://evil.example:8500"],
                &["null"],
                &["https:/"],
                &["https://\u{e9}"],
                &["https://evil.example:8500", "http://evil.example:8500"],
            ] {
                for site in [&[][..], &["same-origin"]] {
                    let a = send(&app, from_site(asked(method, origin), site)).await;
                    assert_refused(&a, &format!("{method} {origin:?} {site:?}"));
                    assert!(a.text().starts_with("Host is"), "{}", a.text());
                }
            }
            // The page moved its name, then sent a form over plain HTTP (ruling M5-Q10).
            let tls = || asked(method, &["https://evil.example:8500"]);
            for site in [
                &[][..],
                &["cross-site"],
                &["same-site"],
                &["none"],
                &[""],
                &["same-origin", "same-origin"],
                &["same-origin", "cross-site"],
            ] {
                let a = send(&app, from_site(tls(), site)).await;
                assert_refused(&a, &format!("{method} {site:?}"));
                assert!(a.text().starts_with("Host is"), "{}", a.text());
            }
            // A UI behind a TLS proxy.
            let ui = from_site(tls(), &["same-origin"]);
            assert_eq!(status(&app, ui).await, 405);
            assert_eq!(status(&app, asked(method, &[])).await, 405);
        }
        let read = asked("GET", &["http://evil.example:8500"]);
        assert_eq!(status(&app, read).await, 200);
    });
}

// req: SEC-010
#[test]
fn same_origin_and_plain_writes_pass_the_guard() {
    on_server("", async |app| {
        for (local, host, origin) in [
            (LOOPBACK, "localhost:8500", Some("http://localhost:8500")),
            (LOOPBACK, "LocalHost:8500", Some("http://localhost:8500")),
            (LOOPBACK, "[::1]:8500", Some("http://[::1]:8500")),
            (LAN, "consul.example", Some("https://consul.example")),
            (LAN, "consul.example:443", Some("https://consul.example")),
            (LAN, "consul.example", Some("HTTPS://consul.example:443")),
            (LAN, "10.0.0.5", Some("http://10.0.0.5:80")),
            (LAN, "localhost:8500", Some("http://localhost:8500")),
            (LAN, "node-1:8500", Some("http://node-1:8500")),
            (LOOPBACK, "localhost:8500", None),
            (LAN, "consul.example", None),
        ] {
            let origins: Vec<_> = origin.into_iter().collect();
            let mut r = asked("PUT", local, &[host], &origins);
            // Browsers send it to `https` only, or to the machine itself.
            if origin.is_some_and(|o| o.to_ascii_lowercase().starts_with("https:")) {
                r = from_site(r, &["same-origin"]);
            }
            assert_eq!(status(&app, r).await, 405, "{host} {origin:?}");
        }
    });
}

/// `r` with these for `Sec-Fetch-Mode` and `Sec-Fetch-Dest`; no line for an empty one.
fn loads(mut r: Request<Body>, mode: &'static str, dest: &'static str) -> Request<Body> {
    for (name, value) in [("sec-fetch-mode", mode), ("sec-fetch-dest", dest)] {
        if !value.is_empty() {
            r.headers_mut()
                .insert(name, HeaderValue::from_static(value));
        }
    }
    r
}

// req: SEC-010
#[test]
fn what_a_foreign_page_loads_is_refused() {
    // ruling: M5-Q42
    let open = r#"http_config { response_headers { "access-control-allow-origin" = "https://ui.example" } }"#;
    let other = r#"http_config { response_headers { "X-Own" = "1" } }"#;
    for (hcl, opened) in [("", false), (other, false), (open, true)] {
        on_server(hcl, async move |app| {
            // The second as over HTTPS: a browser sends these headers there too.
            for local in [LOOPBACK, LAN] {
                let asked = |method| asked(method, local, &["localhost:8500"], &[]);
                for site in [
                    &["cross-site"][..],
                    &["same-site"],
                    &["same-origin", "cross-site"],
                ] {
                    for (mode, dest) in [
                        ("no-cors", "script"),
                        ("no-cors", "document"),
                        ("cors", "empty"),
                        ("navigate", "iframe"),
                        ("navigate", "frame"),
                        ("navigate", "object"),
                        ("navigate", "embed"),
                        ("navigate", ""),
                        ("", "document"),
                        ("", ""),
                    ] {
                        for method in ["GET", "HEAD", "OPTIONS", "PUT"] {
                            let r = loads(from_site(asked(method), site), mode, dest);
                            let a = send(&app, r).await;
                            let what = format!("{hcl} {local} {method} {site:?} {mode} {dest}");
                            // Opened are the reads alone.
                            if opened && method != "PUT" {
                                assert_ne!(a.status, 403, "{what}");
                            } else if method == "HEAD" {
                                // Without the body, and so its text.
                                assert_eq!(a.status, 403, "{what}");
                            } else {
                                assert_refused(&a, &what);
                            }
                        }
                    }
                    // A link to the API, and a form that writes.
                    let link =
                        |method| loads(from_site(asked(method), site), "navigate", "document");
                    assert_eq!(status(&app, link("GET")).await, 200, "{site:?}");
                    assert_refused(&send(&app, link("POST")).await, "form");
                }
                for site in [&["same-origin"][..], &["none"], &[]] {
                    let r = loads(from_site(asked("GET"), site), "cors", "empty");
                    assert_eq!(status(&app, r).await, 200, "{site:?}");
                }
            }
        });
    }
}

// req: SEC-010
#[test]
fn over_plain_http_to_another_address_a_foreign_page_is_not_seen() {
    // Not defended (ruling M5-Q42): the browser sends no `Sec-Fetch-*` there, and what a page
    // loads as a script has no `Origin`.
    on_server("", async |app| {
        let script = asked("GET", LAN, &["10.0.0.5:8500"], &[]);
        assert_eq!(status(&app, script).await, 200);
    });
}

// req: SEC-010
#[test]
fn compat_mode_turns_the_guard_off() {
    on_server("compat_mode = true", async |app| {
        let read = asked("GET", LOOPBACK, &["evil.example"], &[]);
        assert_eq!(status(&app, read).await, 200);
        for origin in ["https://evil.example", "null"] {
            let write = asked("PUT", LOOPBACK, &["evil.example"], &[origin]);
            assert_eq!(status(&app, write).await, 405);
        }
        let script = from_site(asked("GET", LAN, &["10.0.0.5"], &[]), &["cross-site"]);
        assert_eq!(status(&app, script).await, 200);
    });
}
