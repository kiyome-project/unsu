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
        /// `X-Consul-Index`, which the 404 of a missing key has.
        index: Option<u64>,
    },
    /// The server says yes with a body that cannot be read.
    #[error("{0}")]
    Decode(String),
    /// Reading or writing a file on this side failed, or what came for it is not whole.
    #[error("{0}")]
    File(String),
}

impl Error {
    /// Whether a write that ended so may have been done: read before you write again.
    #[must_use]
    pub fn may_have_been_done(&self) -> bool {
        match self {
            // A gateway that lost the server (RFC 9110 §15.6.3 to §15.6.5): some answer 503 for that.
            Self::Lost(_)
            | Self::Decode(_)
            | Self::Status {
                code: 502..=504, ..
            } => true,
            Self::Status {
                code: 500, body, ..
            } => was_proposed(body),
            Self::Settings(_) | Self::Connect(_) | Self::File(_) | Self::Status { .. } => false,
        }
    }
}

/// Whether the text of a 500 leaves open what became of a write: it was proposed, or sent on to the
/// leader. All others refuse it.
fn was_proposed(text: &str) -> bool {
    // `http-api.md` §3.7: once for each server that sent it on; what the store refused
    const BEFORE: [&str; 4] = [
        "rpc error making call: ",
        // `LEADER_LOST` of unsu-rpc
        "the way to the leader broke: ",
        "raft apply failed: ",
        "apply failed: ",
    ];
    const OPEN: [&str; 14] = [
        "No cluster leader",
        // `http-api.md` §9.11
        "leadership transfer in progress",
        // The texts of unsu's servers: `LEADER_CHANGED`, `ProposeError`, `RestoreError`, and what
        // its clients get in place of a halt and of an error of Raft
        "the leader changed ",
        "no commit within ",
        "the restore was proposed ",
        "internal error: ",
        // the same two for a restore on the leader itself
        "the server halted: ",
        "raft: ",
        // applied, with an answer that this method never gives
        "unexpected apply answer: ",
        // `CallError` of kiyome-rpc: the leader may have it
        "RPC call timed out",
        "stream closed before the reply",
        "RPC header: ",
        "RPC reply: ",
        "reply Seq ",
    ];
    // yamux below kiyome-rpc, and `MAY_APPLY` of unsu-server
    const ENDS: [&str; 3] = [
        ": connection is closed",
        "; the restore may still apply",
        // of a client agent of unsu
        "; the write may have been done",
    ];
    let mut text = text;
    while let Some(rest) = BEFORE.iter().find_map(|b| text.strip_prefix(b)) {
        text = rest;
    }
    OPEN.iter().any(|open| text.starts_with(open))
        || ENDS.iter().any(|end| text.ends_with(end))
        || text.contains(" (os error ")
}

/// The error of an operation of the system as Go writes it (cli.md §4.1): without its number.
#[must_use]
pub fn os_text(e: &io::Error) -> String {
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

/// `text` with escapes for control characters, which a terminal obeys, and for those that turn text
/// round or hide it, so that a name cannot show another one.
#[must_use]
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\n' | '\r' | '\t' => out.extend(c.escape_default()),
            c if c.is_control() => {
                let _ = write!(out, "\\x{:02x}", u32::from(c));
            }
            '\u{061c}'
            | '\u{200b}'..='\u{200f}'
            | '\u{2028}'..='\u{2029}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2060}'..='\u{2069}'
            | '\u{feff}' => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out
}

/// `text` for a terminal: with the escapes of [`escape`], but newlines and tabs stay. Names, keys and
/// values that others chose stand in it.
#[must_use]
pub fn printable(text: &str) -> String {
    let parts = text.split_inclusive(['\n', '\t']);
    let parts = parts.flat_map(|part| {
        let bare = part.trim_end_matches(['\n', '\t']);
        [
            escape(bare),
            part.get(bare.len()..).unwrap_or_default().to_owned(),
        ]
    });
    parts.collect()
}

/// `json` with the escapes of Go for what HTML or JavaScript would read. These stand in strings only.
#[must_use]
pub fn go_escapes(mut json: String) -> String {
    for (c, escaped) in [
        ('<', "\\u003c"),
        ('>', "\\u003e"),
        ('&', "\\u0026"),
        ('\u{2028}', "\\u2028"),
        ('\u{2029}', "\\u2029"),
    ] {
        if json.contains(c) {
            json = json.replace(c, escaped);
        }
    }
    json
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
    let unsent = !reading && (e.is_connect() || certificate);
    let text = if let Some(tls) = tls {
        tls_text(tls)
    } else if e.is_dns() {
        // `peer` without its address
        let dial = peer.rsplit_once(' ').map_or(peer, |(dial, _)| dial);
        format!("{dial}: lookup {host}: {}", lookup(&chain(e)))
    } else if e.is_timeout() {
        if unsent {
            format!("{peer}: no connection in time")
        } else {
            // The system gave up a connection that stood.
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

/// Why a lookup failed, from the text of the standard library: it keeps no code.
fn lookup(text: &str) -> &str {
    let why = text.strip_prefix("failed to lookup address information: ");
    match why.unwrap_or(text) {
        // glibc, then musl
        "Name or service not known"
        | "No address associated with hostname"
        | "Name does not resolve"
        | "Name has no usable address" => "no such host",
        why => why,
    }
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
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use tokio::io::ReadBuf;

    use super::*;

    // req: CLI-002 (ruling M7-Q12)
    #[test]
    fn what_may_have_been_done() {
        let text = String::new;
        let status = |code| Error::Status {
            code,
            body: text(),
            index: None,
        };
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

    // req: CLI-002 (ruling M7-Q12)
    #[test]
    fn a_500_for_a_write_that_was_proposed() {
        for (body, want) in [
            ("No cluster leader", true),
            ("rpc error making call: No cluster leader", true),
            (
                "rpc error making call: rpc error making call: No cluster leader",
                true,
            ),
            (
                "rpc error making call: the leader changed during the call",
                true,
            ),
            (
                "raft apply failed: no commit within the propose timeout",
                true,
            ),
            ("apply failed: no commit within the propose timeout", true),
            // `NO_COMMIT` of unsu-rpc
            (
                "rpc error making call: no commit within the propose timeout; the write may have been done",
                true,
            ),
            ("raft apply failed: leadership transfer in progress", true),
            ("raft apply failed: internal error: raft", true),
            (
                "the restore was proposed but did not apply within 30s; it may still apply",
                true,
            ),
            ("rpc error making call: RPC call timed out", true),
            (
                "rpc error making call: Connection reset by peer (os error 104)",
                true,
            ),
            // `CallError::Io` of kiyome-rpc 0.17.0, `client.rs`: `value`; the request was out
            (
                "rpc error making call: stream closed before the reply",
                true,
            ),
            // yamux 0.14.1, `connection/stream.rs`: `write_zero_err`
            ("rpc error making call: 5a1b/3: connection is closed", true),
            // `LEADER_LOST` of unsu-rpc
            (
                "rpc error making call: rpc error making call: the way to the leader broke: \
                 stream closed before the reply",
                true,
            ),
            (
                "rpc error making call: the way to the leader broke: RPC session closed",
                false,
            ),
            // `CallError::Header`, `Read` and `Seq`
            ("rpc error making call: RPC header: x", true),
            ("rpc error making call: RPC reply: x", true),
            ("rpc error making call: reply Seq 1 to call Seq 2", true),
            // `MAY_APPLY` of unsu-server, `snapshot_conn.rs`
            (
                "rpc error making call: no reply within the timeout; the restore may still apply",
                true,
            ),
            // `MAYBE_DONE` of unsu-agent, `client.rs`
            (
                "rpc error making call: the server is gone from the pool; the write may have been \
                 done",
                true,
            ),
            (
                "rpc error making call: 5a1b/3: connection is closed; the write may have been done",
                true,
            ),
            // unsu-server, `endpoints/mod.rs`: `unexpected`; it was applied
            ("unexpected apply answer: Nothing", true),
            // `ProposeError::Halted` and `Raft` of a restore on the leader itself
            ("the server halted: x", true),
            ("raft: x", true),
            // Not sent: `dial` and `Session::open` of kiyome-rpc
            ("rpc error making call: dial timed out", false),
            ("rpc error making call: RPC session closed", false),
            // `Dialler::connect` of unsu-agent
            (
                "rpc error making call: 10.0.0.1:8300: Connection refused",
                false,
            ),
            // refused
            ("", false),
            (
                "raft apply failed: invalid session \"; the restore may still apply\"",
                false,
            ),
            ("raft apply failed: invalid session \"x\"", false),
            (
                "raft apply failed: invalid session \"No cluster leader\"",
                false,
            ),
            ("rpc error making call: Must provide node", false),
            ("rpc error making call: No path to datacenter", false),
        ] {
            let e = Error::Status {
                code: 500,
                body: body.to_owned(),
                index: None,
            };
            assert_eq!(e.may_have_been_done(), want, "{body}");
        }
    }

    // req: CLI-002 (cli.md §4.1)
    #[test]
    fn why_a_lookup_failed() {
        let system = |why| format!("failed to lookup address information: {why}");
        for (e, want) in [
            (system("Name or service not known"), "no such host"),
            (
                system("No address associated with hostname"),
                "no such host",
            ),
            (system("Name does not resolve"), "no such host"),
            (system("Name has no usable address"), "no such host"),
            (
                system("Temporary failure in name resolution"),
                "Temporary failure in name resolution",
            ),
            ("odd".to_owned(), "odd"),
        ] {
            assert_eq!(lookup(&e), want);
        }
    }

    struct Died;

    impl tokio::io::AsyncRead for Died {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
        }
    }

    // req: CLI-002
    #[tokio::test]
    async fn a_connection_that_died_is_no_connection_that_did_not_come() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("a port");
        let url = format!("http://{}", listener.local_addr().expect("its address"));
        // As the system ends a connection whose other side is gone.
        let body = reqwest::Body::wrap_stream(tokio_util::io::ReaderStream::new(Died));
        let sent = reqwest::Client::new().put(url).body(body).send().await;
        let e = sent.expect_err("no answer");
        assert!(e.is_timeout(), "{e:?}");
        let want = (false, "no answer in time".to_owned());
        assert_eq!(why(&e, "dial tcp 192.0.2.1:1", "192.0.2.1", false), want);
    }

    // req: CLI-002 (ruling M7-Q14)
    #[test]
    fn control_characters_are_escaped() {
        assert_eq!(
            escape("a\u{1b}[2J\n\t\0\u{7f}\u{9b}ä\"'\\"),
            "a\\x1b[2J\\n\\t\\x00\\x7f\\x9bä\"'\\"
        );
        // What turns text round or hides it, so a name shows another one.
        for c in "\u{61c}\u{2028}\u{2029}\u{200b}\u{200f}\u{202a}\u{202e}\u{2060}\u{2069}\u{feff}"
            .chars()
        {
            assert_eq!(
                escape(&format!("a{c}")),
                format!("a\\u{:04x}", u32::from(c))
            );
        }
        assert_eq!(escape("\u{2010}日本"), "\u{2010}日本");
    }
}
