//! The in-process way to the endpoints, for the HTTP API (rulings M5-Q2, Q3).

use std::net::SocketAddr;

use kiyome_codec::Options;
use kiyome_rpc::Body;
use serde::de::DeserializeOwned;
use unsu_rpc::{Request, decode_request};

use crate::Server;

impl Server {
    /// Answers `request` as the RPC port answers it from `client`: with the same leader hold,
    /// forwarding and limits per client IP (ruling M5-Q2). Dropping the future is a client's
    /// reset: a read ends, a write that has its slots goes on (rulings M4c-Q89, Q109).
    ///
    /// See "In-process calls" in the crate docs for what differs from an RPC call.
    ///
    /// # Errors
    /// The error text an RPC client reads.
    pub async fn call<T: DeserializeOwned>(
        &self,
        request: Request,
        client: SocketAddr,
    ) -> Result<T, String> {
        let method = request.method();
        let body = request.encode().map_err(|e| e.text)?;
        // Not kept beside its copy for the whole of a blocking read.
        drop(request);
        // The element budget of a request body (ruling M4c-Q21), as the RPC port applies it.
        let request = decode_request(method, &body).map_err(|e| e.text)?;
        let reply = self.handle(request, Body::new(body), client, false).await;
        let reply = reply.map_err(|e| e.text)?;
        kiyome_codec::from_slice_with(&reply, Options::consul()).map_err(|_| {
            // unsu text; without the decode error, which can quote the reply.
            let text = format!("unsu: cannot decode the {} reply", method.name());
            tracing::warn!("{text}");
            text
        })
    }
}
