//! The unsu Raft stream on [`RAFT_BYTE`] (ADR-0015, ADR-0002): the dialler and the peer check.
//! `unsu-server` serves the stream itself, under its frame limits (ruling M4c-Q48).

use std::io;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use kiyome_raft::network::Connector;
use kiyome_rpc::{BoxIo, ClientTls, Net, Preamble, TlsInfo, dial};
use rustls::pki_types::ServerName;
use tokio::io::AsyncWriteExt as _;

use crate::table::RAFT_BYTE;

/// `rpc.md` §1: the TLS upgrade byte.
const RPC_TLS: u8 = 0x03;

/// The length of a Raft group ID (ruling M4d-Q94).
pub const GROUP_LEN: usize = 16;

/// This server's Raft group ID, once known: set once, never changed. Clones share it.
#[derive(Debug, Clone, Default)]
pub struct Group(Arc<OnceLock<[u8; GROUP_LEN]>>);

impl Group {
    /// The ID, if known.
    #[must_use]
    pub fn get(&self) -> Option<[u8; GROUP_LEN]> {
        self.0.get().copied()
    }

    /// Sets the ID; `false` for zeros, or when another ID is set.
    #[must_use]
    pub fn set(&self, id: [u8; GROUP_LEN]) -> bool {
        id != [0; GROUP_LEN] && *self.0.get_or_init(|| id) == id
    }

    /// The ID as a connection carries it: zeros while unknown.
    #[must_use]
    pub fn wire(&self) -> [u8; GROUP_LEN] {
        self.get().unwrap_or_default()
    }
}

/// `id` as 32 lower-case hex digits.
#[must_use]
pub fn group_hex(id: &[u8; GROUP_LEN]) -> String {
    format!("{:032x}", u128::from_be_bytes(*id))
}

/// The ID that [`group_hex`] writes as `text`: `None` for anything but 32 lower-case hex digits,
/// and for zeros, which mean "not known".
#[must_use]
pub fn group_id(text: &str) -> Option<[u8; GROUP_LEN]> {
    let id = u128::from_str_radix(text, 16).ok()?.to_be_bytes();
    // The round trip refuses upper case, a sign and any other length.
    (id != [0; GROUP_LEN] && group_hex(&id) == text).then_some(id)
}

/// Dials unsu Raft peers: [`RAFT_BYTE`] plain, or `0x03`, TLS and [`RAFT_BYTE`] when `tls` is
/// set (`rpc.md` §8.3, ruling M4c-Q22), then the 16 bytes of `group` (ruling M4d-Q94).
/// `tls.byte` is always sent as `0x03`.
#[derive(Debug, Clone)]
pub struct RaftConnector<N: Net> {
    /// The network.
    pub net: N,
    /// Client TLS; its `server_name` is always verified (ruling: M4c-Q22).
    pub tls: Option<ClientTls>,
    /// Bounds the connect, the TLS handshake, the type byte and the group ID.
    pub timeout: Duration,
    /// The Raft group this server is in.
    pub group: Group,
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
        let connect = async {
            let mut io = dial(&self.net, addr, &preamble, self.timeout).await?;
            // Not flushed here: the frame that follows is.
            io.write_all(&self.group.wire()).await?;
            Ok(io)
        };
        tokio::time::timeout(self.timeout, connect)
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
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

#[cfg(test)]
mod tests {
    use super::*;

    // req: RFT-004
    #[test]
    fn hex_round_trips_and_zeros_are_no_id() {
        // ruling: M4d-Q94.
        let mut id = [0; GROUP_LEN];
        id[1] = 0xaf;
        id[15] = 1;
        let hex = group_hex(&id);
        assert_eq!(hex, "00af0000000000000000000000000001");
        assert_eq!(group_id(&hex), Some(id));
        assert_eq!(group_id(&group_hex(&[0; GROUP_LEN])), None);
        for bad in [
            "",
            &hex[1..],
            &format!("0{hex}"),
            &hex.to_uppercase(),
            &format!("+{}", &hex[1..]),
            &format!("{hex}\n"),
            &format!("{}g", &hex[1..]),
        ] {
            assert_eq!(group_id(bad), None, "{bad:?}");
        }
    }

    // req: RFT-004
    #[test]
    fn set_keeps_the_first() {
        let group = Group::default();
        assert_eq!((group.get(), group.wire()), (None, [0; GROUP_LEN]));
        assert!(!group.set([0; GROUP_LEN]));
        assert_eq!(group.get(), None);
        // Clones share the ID.
        assert!(group.clone().set([1; GROUP_LEN]));
        assert!(group.set([1; GROUP_LEN]));
        assert!(!group.set([2; GROUP_LEN]));
        assert!(!group.set([0; GROUP_LEN]));
        assert_eq!(group.get(), Some([1; GROUP_LEN]));
        assert_eq!(group.wire(), [1; GROUP_LEN]);
    }
}
