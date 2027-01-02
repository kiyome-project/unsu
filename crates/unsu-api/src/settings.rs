//! What the caller sets: address, token, TLS (`docs/protocol/cli.md` §3).

use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use reqwest::{Certificate, ClientBuilder, Identity, Url};
use zeroize::Zeroizing;

use crate::Error;
use crate::error::{chain, escape, os_text};

/// A token or a password (SEC-004): zeroized on drop. Its `Debug` shows nothing of it, and it has no
/// `Display`.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    /// Wraps `value`.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    /// Whether there is nothing to hide.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The text, for who sends it.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// How to reach an agent. Flags and variables are the caller's business, except those of the proxies,
/// which [`crate::Client::new`] reads itself.
#[derive(Clone)]
pub struct Settings {
    /// `host:port`, `http://…`, `https://…` or `unix:///path` (cli.md §3.3).
    pub address: String,
    /// `https`, whatever the address says.
    pub ssl: bool,
    /// Whether the certificate of the agent is checked.
    pub verify: bool,
    /// Sent as `X-Consul-Token`.
    pub token: Option<Secret>,
    /// `user:password` for HTTP Basic.
    pub auth: Option<Secret>,
    /// The CA certificates to trust, in place of those of the system.
    pub ca_file: Option<PathBuf>,
    /// A directory of them. `ca_file` wins (cli.md §3.4).
    pub ca_path: Option<PathBuf>,
    /// The certificate this client shows, with `client_key`.
    pub client_cert: Option<PathBuf>,
    /// Its key.
    pub client_key: Option<PathBuf>,
    /// The name that the certificate of the agent must have, in place of the host.
    pub server_name: Option<String>,
}

impl Default for Settings {
    /// The agent on this host (cli.md §3.3), with the check of certificates on.
    fn default() -> Self {
        Self {
            address: "localhost:8500".to_owned(),
            ssl: false,
            verify: true,
            token: None,
            auth: None,
            ca_file: None,
            ca_path: None,
            client_cert: None,
            client_key: None,
            server_name: None,
        }
    }
}

impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // ruling: M7-Q10. Everything before the last `@`, as a password may hold any character.
        let address = match self.address.rsplit_once('@') {
            Some((_, host)) if !self.address.starts_with(UNIX) => format!("<redacted>@{host}"),
            _ => self.address.clone(),
        };
        f.debug_struct("Settings")
            .field("address", &address)
            .field("ssl", &self.ssl)
            .field("verify", &self.verify)
            .field("token", &self.token)
            .field("auth", &self.auth)
            .field("ca_file", &self.ca_file)
            .field("ca_path", &self.ca_path)
            .field("client_cert", &self.client_cert)
            .field("client_key", &self.client_key)
            .field("server_name", &self.server_name)
            .finish()
    }
}

const UNIX: &str = "unix://";

/// Where the agent is.
#[derive(Debug, PartialEq)]
pub(crate) struct Address {
    /// Scheme, host, port and a path that stands before `/v1`.
    pub url: Url,
    /// The socket to use in place of the host.
    pub unix: Option<PathBuf>,
}

impl Settings {
    /// The address, read as cli.md §3.3 has it, except that a slash at the end does not count.
    pub(crate) fn address(&self) -> Result<Address, Error> {
        let refuse = |why: String| Err(Error::Settings(why));
        let (mut scheme, rest, unix) = if let Some(path) = self.address.strip_prefix(UNIX) {
            if path.is_empty() {
                return refuse("unix:// needs the path of a socket".to_owned());
            }
            ("http", "", Some(PathBuf::from(path)))
        } else if self.address.contains('@') {
            // Consul takes it for a host name and shows it in the error; ruling: M7-Q10.
            return refuse(
                "an address cannot hold a user or a password: use CONSUL_HTTP_AUTH".to_owned(),
            );
        } else {
            match self.address.split_once("://") {
                Some((scheme @ ("http" | "https"), rest)) => (scheme, rest, None),
                Some((other, _)) => {
                    return refuse(format!("Unknown protocol scheme: {}", escape(other)));
                }
                None if self.address.contains('/') => {
                    return refuse(
                        "an address with a path needs http:// or https:// in front".to_owned(),
                    );
                }
                None => ("http", self.address.as_str(), None),
            }
        };
        if self.ssl {
            scheme = "https";
        }
        // `:port` is this host.
        let host = if rest.is_empty() || rest.starts_with([':', '/']) {
            "localhost"
        } else {
            ""
        };
        match Url::parse(&format!("{scheme}://{host}{rest}")) {
            Ok(url) if url.query().is_none() && url.fragment().is_none() => {
                Ok(Address { url, unix })
            }
            Ok(_) => refuse("an address cannot hold `?` or `#`".to_owned()),
            Err(e) => refuse(format!("the address cannot be used: {e}")),
        }
    }

    /// Adds the TLS files. They are read for `http` too (cli.md §3.4). The certificates of the
    /// system are loaded only if `tls`: a host may have none, and does not need them for `http`.
    pub(crate) fn tls(
        &self,
        mut builder: ClientBuilder,
        tls: bool,
    ) -> Result<ClientBuilder, Error> {
        let mut roots = None;
        if let Some(file) = &self.ca_file {
            let found = certificates(file).map_err(|why| ca_file(&why))?;
            if found.is_empty() {
                return Err(ca_file(&format!(
                    "Couldn't parse PEM in: {}",
                    file.display()
                )));
            }
            roots = Some(found);
        } else if let Some(dir) = &self.ca_path {
            let failed = |why: &str| Error::Settings(format!("Error loading CA Path: {why}"));
            let open = |e: &io::Error| failed(&open_text(dir, e));
            let mut found = Vec::new();
            for entry in fs::read_dir(dir).map_err(|e| open(&e))? {
                let path = entry.map_err(|e| open(&e))?.path();
                if path.is_file() {
                    found.extend(certificates(&path).map_err(|why| failed(&why))?);
                }
            }
            // An empty directory is no error: no certificate passes then (cli.md §3.4).
            roots = Some(found);
        }
        if let Some(roots) = roots.or((!tls).then(Vec::new)) {
            builder = builder.tls_certs_only(roots);
        }
        match (&self.client_cert, &self.client_key) {
            (Some(cert), Some(key)) => {
                let read = |path| {
                    fs::read(path)
                        .map(Zeroizing::new)
                        .map_err(|e| Error::Settings(open_text(path, &e)))
                };
                let mut pem = read(cert)?;
                pem.push(b'\n');
                pem.extend_from_slice(&read(key)?);
                builder = builder.identity(Identity::from_pem(&pem).map_err(|_| {
                    Error::Settings(format!(
                        "no certificate with its key in: {}, {}",
                        cert.display(),
                        key.display()
                    ))
                })?);
            }
            (None, None) => {}
            // cli.md §3.4
            _ => {
                return Err(Error::Settings(
                    "both client cert and client key must be provided".to_owned(),
                ));
            }
        }
        Ok(builder.tls_danger_accept_invalid_certs(!self.verify))
    }
}

/// cli.md §3.4
fn ca_file(why: &str) -> Error {
    Error::Settings(format!("Error loading CA File: {why}"))
}

/// cli.md §3.4
fn open_text(path: &Path, e: &io::Error) -> String {
    format!("open {}: {}", path.display(), os_text(e))
}

/// The certificates in a file; none if it holds no PEM.
fn certificates(path: &Path) -> Result<Vec<Certificate>, String> {
    let pem = fs::read(path).map_err(|e| open_text(path, &e))?;
    Certificate::from_pem_bundle(&pem)
        .map_err(|e| format!("Couldn't parse PEM in: {}: {}", path.display(), chain(&e)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(address: &str, ssl: bool) -> Result<Address, Error> {
        let s = Settings {
            address: address.to_owned(),
            ssl,
            ..Settings::default()
        };
        s.address()
    }

    // req: CLI-002 (cli.md §3.3 and §3.4)
    #[test]
    fn addresses() {
        for (address, ssl, want) in [
            ("host:1", false, "http://host:1/"),
            ("host:1", true, "https://host:1/"),
            ("http://host:1", false, "http://host:1/"),
            ("http://host:1", true, "https://host:1/"),
            ("https://host:1", false, "https://host:1/"),
            ("https://host:1", true, "https://host:1/"),
            ("host", false, "http://host/"),
            (":1", false, "http://localhost:1/"),
            ("", false, "http://localhost/"),
            ("[::1]:1", false, "http://[::1]:1/"),
            ("https://[2001:db8::1]:1", false, "https://[2001:db8::1]:1/"),
            ("http://host:1/base", false, "http://host:1/base"),
            ("http://host:1/base/", false, "http://host:1/base/"),
            ("localhost:8500", false, "http://localhost:8500/"),
        ] {
            let got = read(address, ssl).expect(address);
            assert_eq!(got.url.as_str(), want, "{address}");
            assert_eq!(got.unix, None, "{address}");
        }
        let got = read("unix:///run/a@b.sock", false).expect("a socket");
        assert_eq!(got.url.as_str(), "http://localhost/");
        assert_eq!(got.unix, Some("/run/a@b.sock".into()));
        assert_eq!(Settings::default().address, "localhost:8500");
        assert!(Settings::default().verify);
    }

    // req: CLI-002 (cli.md §3.3)
    #[test]
    fn addresses_that_are_refused() {
        for (address, want) in [
            ("ftp://host:1", "Unknown protocol scheme: ftp"),
            ("tcp://host:1", "Unknown protocol scheme: tcp"),
            ("HTTP://host:1", "Unknown protocol scheme: HTTP"),
            ("://host:1", "Unknown protocol scheme: "),
            ("\u{1b}[2J://host", "Unknown protocol scheme: \\x1b[2J"),
            ("unix://", "unix:// needs the path of a socket"),
            (
                "host:1/base",
                "an address with a path needs http:// or https:// in front",
            ),
            ("http://host:1/?a", "an address cannot hold `?` or `#`"),
            ("http://host:1/#a", "an address cannot hold `?` or `#`"),
            ("host:x", "the address cannot be used: invalid port number"),
        ] {
            let got = read(address, false).expect_err(address);
            assert!(matches!(got, Error::Settings(_)), "{address}");
            assert_eq!(got.to_string(), want, "{address}");
        }
    }

    // req: CLI-002
    #[test]
    fn an_empty_secret_is_empty() {
        assert!(Secret::new("").is_empty());
        assert!(!Secret::new(" ").is_empty());
    }

    // req: CLI-002, SEC-004 (ruling M7-Q10)
    #[test]
    fn no_text_shows_a_secret() {
        for address in [
            "http://user:pass@host:1",
            "user:pass@host:1",
            "https://user:pa/ss@x@host:1",
            "ftp://user:pass@host:1",
        ] {
            let s = Settings {
                address: address.to_owned(),
                token: Some(Secret::new("pass-token")),
                auth: Some(Secret::new("user:pass-word")),
                ..Settings::default()
            };
            let e = s.address().expect_err(address);
            for text in [format!("{s:?}"), format!("{e:?}"), e.to_string()] {
                for secret in ["user:", "pass@", "pa/ss", "ss@", "pass-"] {
                    assert!(!text.contains(secret), "{text}");
                }
            }
            assert!(format!("{s:?}").contains("<redacted>@host:1"), "{s:?}");
            assert!(
                format!("{s:?}").contains("token: Some(<redacted>)"),
                "{s:?}"
            );
        }
        let socket = Settings {
            address: "unix:///run/a@b".to_owned(),
            ..Settings::default()
        };
        assert!(format!("{socket:?}").contains("///run/a@b"), "{socket:?}");
        let plain = format!("{:?}", Settings::default());
        assert!(plain.contains("localhost:8500"), "{plain}");
    }
}
