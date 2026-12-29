//! What can go wrong, and whether a write may have been done all the same (ruling M7-Q12).

use std::error::Error as StdError;
use std::fmt::Write as _;
use std::io;

use rustls::{AlertDescription, CertificateError, InvalidMessage};

/// The most of a body that an error holds (ruling M7-Q14).
pub(crate) const BODY: usize = 4096;

/// A request that failed. No text holds a token, a password or a value.
#[derive(thiserror::Error, Debug)]
pub enum Error {
    /// A setting or an argument that cannot be used. Nothing was sent.
    #[error("{0}")]
    Settings(String),
    /// Nothing was sent.
    #[error("{0}")]
    Connect(String),
    /// Sent, but no whole answer came: a write may have been done.
    #[error("{0}")]
    Lost(String),
    /// The server says no. For a redirect, which is not followed, `body` says where it points.
    // cli.md §4.1
    #[error("Unexpected response code: {code} ({body})")]
    Status {
        /// The status code.
        code: u16,
        /// The body, cut at 4 KiB, with control characters as escapes.
        body: String,
    },
    /// The server says yes with a body that cannot be read.
    #[error("{0}")]
    Decode(String),
    /// Reading or writing on this side failed.
    #[error("{0}")]
    File(String),
}

impl Error {
    /// Whether a write that ended so may have been done: read before you write again.
    #[must_use]
    pub fn may_have_been_done(&self) -> bool {
        match self {
            Self::Lost(_) | Self::Decode(_) => true,
            // A gateway that lost the server (RFC 9110 §15.6.3 to §15.6.5): some answer 503 for that.
            Self::Status { code, .. } => matches!(code, 502..=504),
            Self::Settings(_) | Self::Connect(_) | Self::File(_) => false,
        }
    }
}

/// The error of an operation of the system as Go writes it (cli.md §4.1): without its number.
pub(crate) fn os_text(e: &io::Error) -> String {
    let text = e.to_string();
    let text = text.split(" (os error").next().unwrap_or_default();
    let mut chars = text.chars();
    chars
        .next()
        .map(|c| c.to_ascii_lowercase())
        .into_iter()
        .chain(chars)
        .collect()
}

/// `text` with its control characters as escapes: a terminal obeys them.
pub(crate) fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\n' | '\r' | '\t' => out.extend(c.escape_default()),
            c if c.is_control() => {
                let _ = write!(out, "\\x{:02x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out
}

/// `e` and its causes. An `io::Error` hides the error that it wraps.
fn causes<'a>(e: &'a (dyn StdError + 'static)) -> Vec<&'a (dyn StdError + 'static)> {
    let (mut all, mut next) = (Vec::new(), Some(e));
    while let Some(e) = next {
        all.push(e);
        next = match e.downcast_ref::<io::Error>().and_then(io::Error::get_ref) {
            Some(inner) => Some(inner),
            None => e.source(),
        };
    }
    all
}

/// The last cause of `e`, which says most.
pub(crate) fn chain(e: &(dyn StdError + 'static)) -> String {
    let last = causes(e).last().map(ToString::to_string);
    escape(&last.unwrap_or_default())
}

/// Whether nothing was sent, and why it failed. `peer` is the text before the reason of a connection
/// that did not come to stand; `reading` says that the header of the answer had come.
pub(crate) fn why(e: &reqwest::Error, peer: &str, host: &str, reading: bool) -> (bool, String) {
    let all = causes(e);
    let find = |kind: io::ErrorKind| {
        all.iter()
            .filter_map(|e| e.downcast_ref::<io::Error>())
            .any(|e| e.kind() == kind)
    };
    let tls = all.iter().find_map(|e| e.downcast_ref::<rustls::Error>());
    // With TLS 1.3 the client has sent its request when the server refuses its certificate. The
    // server ends the handshake then, and never gives the request to anybody (RFC 8446 §4.4.2.4).
    let certificate = matches!(
        tls,
        Some(rustls::Error::AlertReceived(
            AlertDescription::CertificateRequired
                | AlertDescription::BadCertificate
                | AlertDescription::UnsupportedCertificate
                | AlertDescription::CertificateRevoked
                | AlertDescription::CertificateExpired
                | AlertDescription::CertificateUnknown
                | AlertDescription::UnknownCA
                | AlertDescription::AccessDenied
                | AlertDescription::DecryptError
                | AlertDescription::HandshakeFailure
        ))
    );
    let unsent = e.is_connect() || certificate;
    let text = if let Some(tls) = tls {
        tls_text(tls)
    } else if e.is_dns() {
        format!("dial tcp: lookup {host}: no such host")
    } else if e.is_timeout() {
        if unsent {
            format!("{peer}: no connection in time")
        } else {
            "no answer in time".to_owned()
        }
    } else if find(io::ErrorKind::UnexpectedEof)
        || all
            .iter()
            .filter_map(|e| e.downcast_ref::<hyper::Error>())
            .any(hyper::Error::is_incomplete_message)
    {
        // cli.md §4.1 and §6.8
        if reading { "unexpected EOF" } else { "EOF" }.to_owned()
    } else if let Some(e) = all
        .iter()
        .filter_map(|e| e.downcast_ref::<io::Error>())
        .find(|e| e.raw_os_error().is_some())
    {
        if unsent {
            format!("{peer}: connect: {}", os_text(e))
        } else {
            os_text(e)
        }
    } else {
        chain(e)
    };
    (unsent, text)
}

/// cli.md §4.1 where a text was recorded, else that of rustls.
fn tls_text(e: &rustls::Error) -> String {
    match e {
        rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer) => {
            "tls: failed to verify certificate: x509: certificate signed by unknown authority"
                .to_owned()
        }
        rustls::Error::InvalidCertificate(e) => {
            format!(
                "tls: failed to verify certificate: {}",
                escape(&e.to_string())
            )
        }
        rustls::Error::InvalidMessage(InvalidMessage::InvalidContentType) => {
            "http: server gave HTTP response to HTTPS client".to_owned()
        }
        rustls::Error::AlertReceived(AlertDescription::CertificateRequired) => {
            // `fixtures/cli/more/f4-tls.txt`
            "remote error: tls: certificate required".to_owned()
        }
        e => format!("tls: {}", escape(&e.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CLI-002 (ruling M7-Q12)
    #[test]
    fn what_may_have_been_done() {
        let text = String::new;
        let status = |code| Error::Status { code, body: text() };
        for (e, want) in [
            (Error::Settings(text()), false),
            (Error::Connect(text()), false),
            (Error::File(text()), false),
            (Error::Lost(text()), true),
            (Error::Decode(text()), true),
            (status(307), false),
            (status(403), false),
            (status(500), false),
            (status(502), true),
            (status(504), true),
        ] {
            assert_eq!(e.may_have_been_done(), want, "{e:?}");
        }
    }

    // req: CLI-002 (ruling M7-Q14)
    #[test]
    fn control_characters_are_escaped() {
        assert_eq!(
            escape("a\u{1b}[2J\n\t\0\u{7f}\u{9b}ä\"'\\"),
            "a\\x1b[2J\\n\\t\\x00\\x7f\\x9bä\"'\\"
        );
    }
}
