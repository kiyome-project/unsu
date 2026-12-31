//! The in-process way to the endpoints, for the HTTP API (rulings M5-Q2, Q3).

use std::net::SocketAddr;
use std::sync::Arc;

use kiyome_codec::Options;
use kiyome_rpc::Body;
use serde::de::DeserializeOwned;
use unsu_rpc::{Method, Request, decode_request};

use crate::Server;
use crate::offload::{LARGE, Permit, place};
use crate::raft::MAX_ENTRY;

/// What [`Server::call`] answers to a request that would make a Raft entry above
/// [`MAX_ENTRY`]: a follower could not pass it on. So do `Catalog.Register` and `Txn.Apply`, on the
/// RPC port too, to one that would with its absent fields filled in.
// unsu text, ruling M5-Q50
pub const REQUEST_TOO_LARGE: &str = "the request takes more than 4128768 bytes between servers";

/// What [`Server::call`] answers to a request with more values than a request body may have (ruling
/// M4c-Q21), as the RPC port does.
pub const TOO_MANY_VALUES: &str = "codec.decoder: input exceeds the decode budget of 65536 units";

/// An answer of [`Server::call`] as the RPC port would send it.
pub struct RawReply {
    method: Method,
    body: Bytes,
}

enum Bytes {
    Own(Body),
    Kept(Arc<dyn AsRef<[u8]> + Send + Sync>),
}

/// The body of `request` within what the RPC port takes, and the request as the port decodes it.
///
/// # Errors
/// [`REQUEST_TOO_LARGE`] or [`TOO_MANY_VALUES`].
pub fn request_body(request: Request) -> Result<(Request, Vec<u8>), String> {
    let method = request.method();
    let body = request.encode().map_err(|e| e.text)?;
    // The type byte of the Raft entry and the body. Here and not on the leader alone, so that
    // the answer does not depend on the server asked.
    if 1 + body.len() > MAX_ENTRY {
        return Err(REQUEST_TOO_LARGE.into());
    }
    // Not kept beside its copy for the whole of a blocking read.
    drop(request);
    // The element budget of a request body (ruling M4c-Q21), as the RPC port applies it.
    let request = decode_request(method, &body).map_err(|e| e.text)?;
    Ok((request, body))
}

impl RawReply {
    /// The reply `body` of `method`.
    #[must_use]
    pub fn new(method: Method, body: Body) -> Self {
        let body = Bytes::Own(body);
        Self { method, body }
    }

    /// The reply `body` of `method`, which others have as well.
    #[must_use]
    pub fn kept(method: Method, body: Arc<dyn AsRef<[u8]> + Send + Sync>) -> Self {
        let body = Bytes::Kept(body);
        Self { method, body }
    }

    /// It as it came.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        match &self.body {
            Bytes::Own(body) => body,
            Bytes::Kept(body) => (**body).as_ref(),
        }
    }

    /// Its bytes, without what they hold of a budget.
    #[must_use]
    pub fn into_vec(self) -> Vec<u8> {
        match self.body {
            Bytes::Own(body) => body.into_vec(),
            Bytes::Kept(body) => (*body).as_ref().to_vec(),
        }
    }

    /// Its size in bytes.
    #[expect(clippy::len_without_is_empty, reason = "it never is")]
    #[must_use]
    pub fn len(&self) -> usize {
        self.bytes().len()
    }

    /// Whether this reply of `Txn.Apply` says that nothing was applied. Read from its first bytes,
    /// so without a permit: the keys are sorted, and `Errors`, the first of the two, is a list with
    /// entries only after a transaction that was refused (rpc.md §4, §5).
    #[must_use]
    pub fn is_failed_txn(&self) -> bool {
        let errors = self.bytes().strip_prefix(b"\x82\xa6Errors");
        let first = errors.and_then(<[u8]>::first);
        // msgpack: a list of 1 to 15 entries, or with its length in 16 or 32 bits.
        matches!(first, Some(0x91..=0x9f | 0xdc | 0xdd))
    }

    /// Waits until it may be decoded: a large one takes one of the permits for long work (ruling
    /// M5-Q40).
    pub async fn permit(&self) -> Permit {
        let large = self.len() >= LARGE;
        if large {
            place().await;
        }
        Permit::acquire(large).await
    }

    /// The answer, decoded with the [`permit`](Self::permit) of this reply.
    ///
    /// # Errors
    /// A text for a reply that is no `T`.
    pub fn decode<T: DeserializeOwned>(self, permit: &Permit) -> Result<T, String> {
        let method = self.method;
        let decode = move || kiyome_codec::from_slice_with(self.bytes(), Options::consul());
        permit.run(decode).map_err(|_| {
            // unsu text; without the decode error, which can quote the reply.
            let text = format!("unsu: cannot decode the {} reply", method.name());
            tracing::warn!("{text}");
            text
        })
    }
}

impl Server {
    /// Answers `request` as the RPC port answers it from `client`: with the same leader hold,
    /// forwarding and limits per client IP (ruling M5-Q2). Dropping the future is a client's
    /// reset: a read ends, a write that has its slots goes on (rulings M4c-Q89, Q109).
    ///
    /// See "In-process calls" in the crate docs for what differs from an RPC call.
    ///
    /// # Errors
    /// The error text an RPC client reads, [`TOO_MANY_VALUES`] among them, or
    /// [`REQUEST_TOO_LARGE`].
    pub async fn call(&self, request: Request, client: SocketAddr) -> Result<RawReply, String> {
        // Everything else that these refuse is the leader's to say.
        let refusal = match &request {
            Request::CatalogRegister(r) => self.filled(r).err(),
            Request::TxnApply(r) => self.filled_txn(r).err(),
            _ => None,
        };
        if refusal.is_some_and(|e| e.text == REQUEST_TOO_LARGE) {
            return Err(REQUEST_TOO_LARGE.into());
        }
        let method = request.method();
        let (request, body) = request_body(request)?;
        let reply = self.handle(request, Body::new(body), client, false).await;
        let body = reply.map_err(|e| e.text)?;
        Ok(RawReply::new(method, body))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use unsu_rpc::encode_reply;
    use unsu_structs::{TxnError, TxnResponse};

    use super::*;
    use crate::offload::{all_permits, with_places};

    // req: WIRE-004
    #[test]
    fn the_refusal_names_the_limit() {
        assert!(REQUEST_TOO_LARGE.contains(&format!(" {MAX_ENTRY} bytes ")));
    }

    // req: TXN-001, WIRE-004
    #[test]
    fn the_first_bytes_tell_a_failed_txn() {
        let is_failed = |body| {
            let method = Method::TxnApply;
            RawReply::new(method, body).is_failed_txn()
        };
        // rpc.md §5: what Consul's leader sent after one that was applied.
        let sent = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/wire/rpc/consul-2.1.1-phase1/conns/000.s2c"
        ));
        let begin = b"\x82\xa6Errors";
        let at = sent.windows(begin.len()).position(|w| w == begin);
        assert!(!is_failed(Body::new(sent[at.unwrap()..].to_vec())));
        let error = TxnError::default();
        let many = |n| Some(vec![error.clone(); n]);
        for (errors, failed) in [
            (None, false),
            (many(0), false),
            (many(1), true),
            (many(16), true),
            (many(65_536), true),
        ] {
            let results = None;
            let reply = encode_reply(Method::TxnApply, &TxnResponse { errors, results });
            assert_eq!(is_failed(Body::new(reply.unwrap())), failed);
        }
    }

    // req: ARC-3
    #[tokio::test(start_paused = true)]
    async fn a_large_reply_waits_for_a_permit() {
        // ruling: M5-Q40
        let reply = |len| {
            let mut body = kiyome_codec::to_vec(&vec![0_u8; len]).unwrap();
            body.truncate(len);
            RawReply::new(Method::KvsList, Body::new(body))
        };
        let held = all_permits().await;
        for (len, waits) in [(LARGE - 1, false), (LARGE, true)] {
            let reply = reply(len);
            let done = tokio::time::timeout(Duration::from_secs(1), reply.permit()).await;
            assert_eq!(done.is_err(), waits, "{len}");
        }
        // Without a place, as of those of DNS, it does not wait at all.
        for (len, answers) in [(LARGE - 1, true), (LARGE, false)] {
            let none = Arc::new(Semaphore::new(0));
            let reply = reply(len);
            let done = with_places(none, reply.permit());
            let done = tokio::time::timeout(Duration::from_secs(1), done).await;
            assert_eq!(done.unwrap().is_some(), answers, "{len}");
        }
        drop(held);
        // Cut short, so no list.
        let reply = reply(LARGE);
        let permit = reply.permit().await;
        assert!(permit.is_long());
        assert!(reply.decode::<Vec<u8>>(&permit).is_err());
    }
}
