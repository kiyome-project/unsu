//! The unsu Raft stream on [`RAFT_BYTE`] (ADR-0015, ADR-0002): the dialler and the handler.

use std::io;
use std::time::Duration;

use kiyome_raft::network::Connector;
use kiyome_raft::openraft::{Raft, RaftTypeConfig};
use kiyome_rpc::{BoxIo, ClientTls, Conn, Net, Preamble, TlsInfo, dial};
use rustls::pki_types::ServerName;

use crate::table::{RAFT_BYTE, Route};

/// `rpc.md` §1: the TLS upgrade byte.
const RPC_TLS: u8 = 0x03;

/// Dials unsu Raft peers: [`RAFT_BYTE`] plain, or `0x03`, TLS and [`RAFT_BYTE`] when `tls` is
/// set (`rpc.md` §8.3, ruling M4c-Q22). `tls.byte` is always sent as `0x03`.
#[derive(Debug, Clone)]
pub struct RaftConnector<N: Net> {
    /// The network.
    pub net: N,
    /// Client TLS; its `server_name` is always verified (ruling: M4c-Q22).
    pub tls: Option<ClientTls>,
    /// Bounds the connect, the TLS handshake and the type byte.
    pub timeout: Duration,
}

impl<N: Net> Connector for RaftConnector<N> {
    type Stream = BoxIo;

    async fn connect(&self, addr: &str) -> io::Result<BoxIo> {
        let tls = self.tls.clone().map(|t| ClientTls {
            byte: Some(RPC_TLS),
            ..t
        });
        let preamble = Preamble {
            tls,
            byte: RAFT_BYTE,
        };
        dial(&self.net, addr, &preamble, self.timeout).await
    }
}

/// Checks that a Raft peer may connect (`rpc.md` §8.3): with `verify_server_hostname`, its
/// end-entity certificate must be valid for `name` (`server.<dc>.<domain>`). The listener's TLS
/// config has already verified the chain of a certificate that was sent (with `verify_incoming`,
/// or with `verify_server_hostname` alone, which asks for one without requiring it).
///
/// # Errors
/// The reason, an unsu text: no client certificate, or one not valid for `name`.
pub fn authorize_server_conn(
    tls: Option<&TlsInfo>,
    name: &ServerName<'_>,
    verify_server_hostname: bool,
) -> Result<(), &'static str> {
    if !verify_server_hostname {
        return Ok(());
    }
    // unsu texts, not Consul's (rpc.md §8.3 has only the log line `AuthorizeServerConn failed`).
    let cert = tls
        .and_then(|t| t.peer_certs.first())
        .ok_or("Raft peer refused: no client certificate")?;
    webpki::EndEntityCert::try_from(cert)
        .and_then(|ee| ee.verify_is_valid_for_subject_name(name))
        .map_err(|_| "Raft peer refused: certificate not valid for the server name")
}

/// Serves one Raft connection after [`authorize_server_conn`], with
/// `kiyome_raft::network::serve` (frames capped at `kiyome_raft::network::MAX_FRAME`).
///
/// # Errors
/// [`io::ErrorKind::PermissionDenied`] with the refusal reason, or the I/O error of the frame.
pub async fn serve_raft<C: RaftTypeConfig>(
    raft: &Raft<C>,
    conn: Conn<Route>,
    name: &ServerName<'_>,
    verify_server_hostname: bool,
) -> io::Result<()> {
    authorize_server_conn(conn.tls.as_ref(), name, verify_server_hostname)
        .map_err(|reason| io::Error::new(io::ErrorKind::PermissionDenied, reason))?;
    kiyome_raft::network::serve(raft, conn.io).await
}
