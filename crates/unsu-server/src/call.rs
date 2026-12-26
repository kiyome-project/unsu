//! The in-process way to the endpoints, for the HTTP API (rulings M5-Q2, Q3).

use std::net::SocketAddr;

use kiyome_codec::Options;
use kiyome_rpc::Body;
use serde::de::DeserializeOwned;
use unsu_rpc::{Method, Request, decode_request};

use crate::Server;
use crate::offload::{LARGE, Permit};
use crate::raft::MAX_ENTRY;

/// What [`Server::call`] answers to a request that would make a Raft entry above
/// [`MAX_ENTRY`]: a follower could not pass it on. So do `Catalog.Register` and `Txn.Apply`, on the
/// RPC port too, to one that would with its absent fields filled in.
// unsu text, ruling M5-Q50
pub const REQUEST_TOO_LARGE: &str = "the request takes more than 4128768 bytes between servers";

/// An answer of [`Server::call`] as the RPC port would send it.
pub struct RawReply {
    method: Method,
    body: Body,
}

impl RawReply {
    /// Its size in bytes.
    #[expect(clippy::len_without_is_empty, reason = "it never is")]
    #[must_use]
    pub fn len(&self) -> usize {
        self.body.len()
    }

    /// Waits until it may be decoded: a large one takes one of the permits for long work (ruling
    /// M5-Q40).
    pub async fn permit(&self) -> Permit {
        Permit::acquire(self.len() >= LARGE).await
    }

    /// The answer, decoded with the [`permit`](Self::permit) of this reply.
    ///
    /// # Errors
    /// A text for a reply that is no `T`.
    pub fn decode<T: DeserializeOwned>(self, permit: &Permit) -> Result<T, String> {
        let Self { method, body } = self;
        let decode = move || kiyome_codec::from_slice_with(&body, Options::consul());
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
    /// The error text an RPC client reads, or [`REQUEST_TOO_LARGE`].
    pub async fn call(&self, request: Request, client: SocketAddr) -> Result<RawReply, String> {
        let method = request.method();
        let body = request.encode().map_err(|e| e.text)?;
        // The type byte of the Raft entry and the body. Here and not on the leader alone, so that
        // the answer does not depend on the server asked.
        if 1 + body.len() > MAX_ENTRY {
            return Err(REQUEST_TOO_LARGE.into());
        }
        // Everything else that these refuse is the leader's to say.
        let refusal = match &request {
            Request::CatalogRegister(r) => self.filled(r).err(),
            Request::TxnApply(r) => self.filled_txn(r).err(),
            _ => None,
        };
        if refusal.is_some_and(|e| e.text == REQUEST_TOO_LARGE) {
            return Err(REQUEST_TOO_LARGE.into());
        }
        // Not kept beside its copy for the whole of a blocking read.
        drop(request);
        // The element budget of a request body (ruling M4c-Q21), as the RPC port applies it.
        let request = decode_request(method, &body).map_err(|e| e.text)?;
        let reply = self.handle(request, Body::new(body), client, false).await;
        let body = reply.map_err(|e| e.text)?;
        Ok(RawReply { method, body })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::offload::all_permits;

    // req: WIRE-004
    #[test]
    fn the_refusal_names_the_limit() {
        assert!(REQUEST_TOO_LARGE.contains(&format!(" {MAX_ENTRY} bytes ")));
    }

    // req: ARC-3
    #[tokio::test(start_paused = true)]
    async fn a_large_reply_waits_for_a_permit() {
        // ruling: M5-Q40
        let reply = |len| {
            let mut body = kiyome_codec::to_vec(&vec![0_u8; len]).unwrap();
            body.truncate(len);
            RawReply {
                method: Method::KvsList,
                body: Body::new(body),
            }
        };
        let held = all_permits().await;
        for (len, waits) in [(LARGE - 1, false), (LARGE, true)] {
            let reply = reply(len);
            let done = tokio::time::timeout(Duration::from_secs(1), reply.permit()).await;
            assert_eq!(done.is_err(), waits, "{len}");
        }
        drop(held);
        // Cut short, so no list.
        let reply = reply(LARGE);
        let permit = reply.permit().await;
        assert!(permit.is_long());
        assert!(reply.decode::<Vec<u8>>(&permit).is_err());
    }
}
