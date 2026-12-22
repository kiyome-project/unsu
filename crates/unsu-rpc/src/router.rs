//! The RPC layer: `ServiceMethod` parsing, its error texts (`rpc.md` §9.2, ruling M4c-Q20) and
//! the session limits of port 8300.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::{BodyDeadline, ErrorReply, Reply, Router, SessionConfig};
use tokio::sync::Semaphore;
use unsu_structs::DCSpecificRequest;

use crate::decode::decode_body;

/// A method unsu serves. M4c-2 adds the rest of `rpc.md` §5.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    /// `Status.Leader`.
    StatusLeader,
    /// `Status.Peers`.
    StatusPeers,
}

/// Parses a `ServiceMethod` (ruling M4c-Q20): split at the last dot; a service is known when
/// unsu serves one of its methods.
///
/// # Errors
/// The `rpc.md` §9.2 text as an [`ErrorReply::end`]: `rpc: service/method request ill-formed: `,
/// `rpc: can't find service ` or `rpc: can't find method `, followed by `sm`.
pub fn parse_method(sm: &str) -> Result<Method, ErrorReply> {
    let Some((service, method)) = sm.rsplit_once('.') else {
        return Err(ErrorReply::end(format!(
            "rpc: service/method request ill-formed: {sm}"
        )));
    };
    match (service, method) {
        ("Status", "Leader") => Ok(Method::StatusLeader),
        ("Status", "Peers") => Ok(Method::StatusPeers),
        ("Status", _) => Err(ErrorReply::end(format!("rpc: can't find method {sm}"))),
        _ => Err(ErrorReply::end(format!("rpc: can't find service {sm}"))),
    }
}

/// The methods' handlers, implemented by the server.
pub trait Endpoints: Clone + Send + Sync + 'static {
    /// Answers `method`. `body` is the raw msgpack request body, which [`RpcRouter`] has
    /// already decoded once with [`decode_body`] into the method's request type.
    fn call(
        &self,
        method: Method,
        body: Vec<u8>,
        peer: SocketAddr,
    ) -> impl Future<Output = Reply> + Send;
}

/// The `kiyome_rpc::Router` of port 8300: parses the method and checks that the body decodes,
/// answering the RPC-layer errors of `rpc.md` §9.2, then calls the endpoint.
#[derive(Debug, Clone)]
pub struct RpcRouter<E>(pub E);

impl<E: Endpoints> Router for RpcRouter<E> {
    async fn call(&self, method: String, body: Vec<u8>, peer: SocketAddr) -> Reply {
        let method = parse_method(&method)?;
        match method {
            // rpc.md §5.1: both take a DCSpecificRequest.
            Method::StatusLeader | Method::StatusPeers => {
                decode_body::<DCSpecificRequest>(&body)?;
            }
        }
        self.0.call(method, body, peer).await
    }
}

/// The listener-wide read budget shared by all sessions, in bytes (ruling: M4c-Q33).
pub const LISTENER_BUDGET: usize = 256 << 20;

/// The session settings of port 8300. `budget` is the listener's one semaphore of
/// [`LISTENER_BUDGET`] permits.
#[must_use]
pub fn session_config(budget: Arc<Semaphore>) -> SessionConfig {
    SessionConfig {
        // ruling: M4-Q4.
        max_value: 4 << 20,
        // rpc.md §9.2: a 512-byte header is answered, 513 bytes get no reply.
        max_header: 512,
        // ruling: M4c-Q33.
        max_streams: 1024,
        budget: Some(budget),
        // rpc.md §9.2: 5 s from the end of the header, then `i/o deadline reached`.
        body_deadline: Some(BodyDeadline {
            after: Duration::from_secs(5),
            text: "i/o deadline reached".to_owned(),
        }),
        // rpc.md §4: Consul writes non-negative signed integers in unsigned forms.
        header_options: kiyome_codec::Options::consul(),
        ..SessionConfig::default()
    }
}
