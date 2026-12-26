//! The bytes of a request's body (http-api.md §9.14, §9.23). That they come in time is for
//! `serve::timed`.

use axum::body::{Body, Bytes, HttpBody as _};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use http_body_util::BodyExt as _;
use unsu_config::Limits;
use unsu_server::LARGE;

use crate::budget::Charge;
use crate::conventions::{NoPolicy, text, too_large};

const DOCS: &str = "https://developer.hashicorp.com/docs/agent/config/config-files";

/// Which limit of http-api.md §9.14 a body has.
#[derive(Clone, Copy)]
pub(crate) enum Cap {
    General,
    /// That of `General`, but autopilot's configuration has its own text for a body that is cut.
    Autopilot,
    Kv,
    Txn,
}

impl Cap {
    /// The 413 for a body of `length`, or of more than `max` bytes without one.
    fn exceeded(self, max: u64, length: Option<u64>) -> Response {
        // http-api.md §9.14.
        let mut res = too_large(match (self, length) {
            (Self::General | Self::Autopilot, _) => {
                format!("Request body too large, max size: {max} bytes")
            }
            (Self::Kv, None) => {
                format!("Request body too large. Max allowed is {max} bytes.")
            }
            (Self::Kv, Some(n)) => format!(
                "Request body({n} bytes) too large, max size: {max} bytes. See {DOCS}#kv_max_value_size."
            ),
            (Self::Txn, None) => format!(
                "Request body too large, max size: {max} bytes. See {DOCS}#txn_max_req_len."
            ),
            (Self::Txn, Some(n)) => format!(
                "Request body({n} bytes) too large, max size: {max} bytes. See {DOCS}#txn_max_req_len."
            ),
        });
        let close = HeaderValue::from_static("close");
        res.headers_mut().insert(header::CONNECTION, close);
        if matches!(self, Self::General | Self::Autopilot) {
            res.extensions_mut().insert(NoPolicy);
        }
        res
    }

    /// The answer to a body that does not come to its end (http-api.md §9.23, ruling M5-Q48).
    fn cut(self) -> Response {
        let (status, prefix) = match self {
            Self::General => (StatusCode::BAD_REQUEST, "Request decode failed: "),
            Self::Autopilot => (StatusCode::BAD_REQUEST, "Error parsing autopilot config: "),
            Self::Kv => (StatusCode::INTERNAL_SERVER_ERROR, ""),
            Self::Txn => (StatusCode::BAD_REQUEST, "Failed to parse body: "),
        };
        text(status, format!("{prefix}unexpected EOF"))
    }
}

/// The whole body. Once more than [`LARGE`] bytes of it are here, they are charged to the budget
/// for bodies until the last part of it is dropped (ruling M5-Q60).
///
/// # Errors
/// 413 above the limit, with `Connection: close`, by `Content-Length` before anything is read;
/// `unexpected EOF` for a body that does not come to its end (ruling M5-Q48); 503 without room in
/// the budget, and the connection closes.
pub(crate) async fn bytes(limits: &Limits, mut body: Body, cap: Cap) -> Result<Bytes, Response> {
    let max = match cap {
        Cap::General | Cap::Autopilot => limits.http_max_request_body_size,
        Cap::Kv => limits.kv_max_value_size,
        Cap::Txn => limits.txn_max_req_len,
    };
    let length = body.size_hint().exact();
    if length.is_some_and(|n| n > max) {
        return Err(cap.exceeded(max, length));
    }
    // Not `axum::body::to_bytes`: it keeps every piece until the end, and with chunks of one byte
    // these take 32 times the memory of what is in them.
    let mut all = Vec::new();
    let mut charge = Charge::body(0)?;
    let most = usize::try_from(length.unwrap_or(max)).unwrap_or(usize::MAX);
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| cap.cut())?;
        // Else trailers, which count for nothing.
        if let Ok(piece) = frame.into_data() {
            let size = all.len() + piece.len();
            if size as u64 > max {
                return Err(cap.exceeded(max, None));
            }
            if size > all.capacity() {
                // Charged is what is allocated: twice as much each time, but no more than can
                // come, and nothing for a body that may still be a small one.
                let most = if size > LARGE { most } else { most.min(LARGE) };
                let capacity = (2 * all.capacity()).min(most).max(size);
                charge.resize(capacity)?;
                all.reserve_exact(capacity - all.len());
            }
            all.extend_from_slice(&piece);
        }
    }
    Ok(charge.hold(all.into()))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::VecDeque;
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use axum::body::{HttpBody, to_bytes};
    use hyper::body::{Frame, SizeHint};
    use hyper::ext::ReasonPhrase;
    use unsu_config::{Source, Sources, load};

    use super::*;
    use crate::budget::{ALL, body_room, room};

    /// The limits of a config with `keys` in its block `limits`.
    pub(crate) fn limits(keys: &str) -> Limits {
        let hcl = format!("data_dir = \"/x\"\nbind_addr = \"192.0.2.1\"\nlimits {{\n{keys}\n}}");
        let mut sources = Sources::default();
        sources.sources.push(Source::Hcl(hcl));
        load(&sources).unwrap().config.limits
    }

    const DOCS: &str = "https://developer.hashicorp.com/docs/agent/config/config-files";

    /// A body without a length: these pieces, then the end, or an error.
    struct Pieces(VecDeque<Bytes>, bool);

    impl HttpBody for Pieces {
        type Data = Bytes;
        type Error = io::Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
            Poll::Ready(match self.0.pop_front() {
                Some(piece) => Some(Ok(Frame::data(piece))),
                None if self.1 => Some(Err(io::ErrorKind::UnexpectedEof.into())),
                None => None,
            })
        }
    }

    /// `text` in pieces of 300 bytes.
    fn pieces(text: &[u8], is_cut: bool) -> Body {
        let pieces = text.chunks(300).map(Bytes::copy_from_slice);
        Body::new(Pieces(pieces.collect(), is_cut))
    }

    /// The status and the text of a refusal, whose form is checked.
    async fn refused(got: Result<Bytes, Response>) -> (u16, String) {
        let res = got.unwrap_err();
        let status = res.status().as_u16();
        let kind = &res.headers()[header::CONTENT_TYPE];
        assert_eq!(kind, "text/plain; charset=utf-8");
        if status == 413 {
            assert_eq!(res.headers()[header::CONNECTION], "close");
            let reason = res.extensions().get::<ReasonPhrase>().unwrap();
            assert_eq!(reason.as_bytes(), b"Request Entity Too Large");
        }
        let text = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8(text.into()).unwrap())
    }

    // req: API-003, ARC-6, SEC-003
    #[tokio::test]
    async fn a_large_body_is_charged_until_it_is_dropped() {
        // ruling: M5-Q60
        let limits = limits("kv_max_value_size = 500000");
        let free = body_room();
        // The size of a body, and the KiB it is charged with: the memory it was read into.
        for (size, kib) in [
            (LARGE, 0),
            (LARGE + 1, 128),
            (128 << 10, 128),
            (200_000, 256),
            (500_000, 489),
        ] {
            let sent = vec![b'x'; size];
            let body = bytes(&limits, pieces(&sent, false), Cap::Kv).await.unwrap();
            assert_eq!(body, sent);
            assert_eq!(free - body_room(), kib, "{size}");
            let part = body.slice(..1);
            drop(body);
            assert_eq!(free - body_room(), kib, "{size}");
            drop(part);
            assert_eq!(body_room(), free);
        }
        // Not more than its length, and nothing of the budget for answers.
        let body = bytes(&limits, vec![b'x'; 70_000].into(), Cap::Kv).await;
        assert_eq!((free - body_room(), room()), (69, ALL));
        drop(body);
        for (size, is_cut, status) in [(500_001, false, 413), (200_000, true, 500)] {
            let got = bytes(&limits, pieces(&vec![b'x'; size], is_cut), Cap::Kv).await;
            assert_eq!(refused(got).await.0, status);
            assert_eq!(body_room(), free);
        }
    }

    // req: API-003, KV-001, ARC-6
    #[tokio::test]
    async fn sizes_are_refused_as_recorded() {
        let limits = limits(
            "http_max_request_body_size = 1000\nkv_max_value_size = 2000\ntxn_max_req_len = 3000",
        );
        // http-api.md §9.14: by the length, and by counting.
        let general = "Request body too large, max size: 1000 bytes";
        for (cap, max, by_length, by_count) in [
            (Cap::General, 1000, general.to_owned(), general.to_owned()),
            (
                Cap::Kv,
                2000,
                format!(
                    "Request body(2001 bytes) too large, max size: 2000 bytes. \
                     See {DOCS}#kv_max_value_size."
                ),
                "Request body too large. Max allowed is 2000 bytes.".to_owned(),
            ),
            (
                Cap::Txn,
                3000,
                format!(
                    "Request body(3001 bytes) too large, max size: 3000 bytes. \
                     See {DOCS}#txn_max_req_len."
                ),
                format!(
                    "Request body too large, max size: 3000 bytes. See {DOCS}#txn_max_req_len."
                ),
            ),
        ] {
            let sent: Vec<u8> = (0..=max).map(|i| u8::try_from(i % 251).unwrap()).collect();
            let fits = &sent[..max];
            for body in [Body::from(fits.to_vec()), pieces(fits, false)] {
                assert_eq!(bytes(&limits, body, cap).await.unwrap(), fits);
            }
            let got = refused(bytes(&limits, Body::from(sent.clone()), cap).await).await;
            assert_eq!(got, (413, by_length));
            let got = refused(bytes(&limits, pieces(&sent, false), cap).await).await;
            assert_eq!(got, (413, by_count));
        }
    }

    /// A body that says how long it is, and that nobody may read.
    struct Unread(u64);

    impl HttpBody for Unread {
        type Data = Bytes;
        type Error = io::Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
            panic!("read");
        }

        fn size_hint(&self) -> SizeHint {
            SizeHint::with_exact(self.0)
        }
    }

    // req: API-003, ARC-6
    #[tokio::test]
    async fn a_length_above_the_limit_reads_nothing() {
        let limits = limits("");
        for cap in [Cap::General, Cap::Kv, Cap::Txn] {
            for length in [524_289, u64::MAX] {
                let got = refused(bytes(&limits, Body::new(Unread(length)), cap).await).await;
                assert_eq!(got.0, 413, "{length}");
            }
        }
    }

    // req: API-003, ARC-6, KV-001
    #[tokio::test]
    async fn a_body_that_ends_early_is_no_body() {
        let limits = limits("");
        // http-api.md §9.23; ruling: M5-Q48, also behind a whole JSON value.
        for sent in [&br#"{"Node":"a"}"#[..], b""] {
            for (cap, status, text) in [
                (Cap::General, 400, "Request decode failed: unexpected EOF"),
                (
                    Cap::Autopilot,
                    400,
                    "Error parsing autopilot config: unexpected EOF",
                ),
                (Cap::Kv, 500, "unexpected EOF"),
                (Cap::Txn, 400, "Failed to parse body: unexpected EOF"),
            ] {
                let got = refused(bytes(&limits, pieces(sent, true), cap).await).await;
                assert_eq!(got, (status, text.to_owned()));
            }
        }
    }
}
