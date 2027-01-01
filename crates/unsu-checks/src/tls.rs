//! TLS of checks (`checks.md` §4; ruling M11-Q16).

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{Resumption, verify_server_cert_signed_by_trust_anchor, verify_server_name};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error, InvalidMessage, RootCertStore,
    SignatureScheme,
};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::net::{Tcp, lost};
use crate::out::short;
use crate::{Stream, Tls};

/// What the files of the agent's TLS hold, for checks: empty unless `enable_agent_tls_for_checks` is on.
#[derive(Default)]
pub struct TlsFiles {
    /// The CAs that sign the targets' certificates; empty are those of the system.
    pub ca: Vec<CertificateDer<'static>>,
    /// The certificate that a target gets if it asks for one, with its chain, and its key.
    pub own: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
}

/// Makes connections with TLS.
pub struct Connector {
    config: ClientConfig,
    /// Without the agent's own certificate.
    without: ClientConfig,
    verifier: Arc<Verifier>,
}

impl Connector {
    /// Reads the certificates of the system, if there are no others.
    ///
    /// # Errors
    /// A CA, a certificate or a key that is none.
    pub fn new(files: TlsFiles) -> io::Result<Self> {
        let mut roots = RootCertStore::empty();
        if files.ca.is_empty() {
            let found = rustls_native_certs::load_native_certs();
            roots.add_parsable_certificates(found.certs);
            if roots.is_empty() {
                // unsu text
                tracing::warn!("the system has no CA certificates: checks with TLS will fail");
            }
        } else {
            for ca in files.ca {
                roots.add(ca).map_err(io::Error::other)?;
            }
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = Arc::new(Verifier {
            roots,
            provider: Arc::clone(&provider),
            skip: false,
        });
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .dangerous()
            .with_custom_certificate_verifier(verifier.clone());
        let mut without = config.clone().with_no_client_auth();
        // A connection that goes on with an old session does not show its certificate again.
        without.resumption = Resumption::disabled();
        let config = match files.own {
            Some((chain, key)) => {
                let own = config.with_client_auth_cert(chain, key);
                let mut own = own.map_err(io::Error::other)?;
                own.resumption = Resumption::disabled();
                own
            }
            None => without.clone(),
        };
        Ok(Self {
            config,
            without,
            verifier,
        })
    }

    /// The handshake on `tcp`, a connection to `host`; `alpn` is offered, and the agent's certificate shown if
    /// it `is_own`. The error is what a check says.
    pub(crate) async fn connect(
        &self,
        tls: &Tls,
        host: &str,
        alpn: Option<&[u8]>,
        is_own: bool,
        tcp: Tcp,
    ) -> Result<TlsStream<Box<dyn Stream>>, String> {
        let name = if tls.name.is_empty() { host } else { &tls.name };
        // unsu text
        let name = ServerName::try_from(name.to_owned())
            .map_err(|_| format!("tls: {:?} is no name of a server", short(name)))?;
        let config = if is_own { &self.config } else { &self.without };
        let mut config = config.clone();
        config.alpn_protocols = alpn.map(<[u8]>::to_vec).into_iter().collect();
        if tls.skip_verify {
            let verifier = Verifier {
                roots: RootCertStore::empty(),
                provider: Arc::clone(&self.verifier.provider),
                skip: true,
            };
            let mut danger = config.dangerous();
            danger.set_certificate_verifier(Arc::new(verifier));
        }
        let connector = TlsConnector::from(Arc::new(config));
        let connected = connector.connect(name, tcp.stream).await;
        connected.map_err(|e| tls_error(tcp.peer, &e))
    }
}

/// What a check says of an error of a connection with TLS (`checks.md` §4).
pub(crate) fn tls_error(peer: SocketAddr, e: &io::Error) -> String {
    let Some(tls) = e.get_ref().and_then(|e| e.downcast_ref::<Error>()) else {
        return lost("tcp", peer, e);
    };
    let certificate = "tls: failed to verify certificate:";
    match tls {
        Error::InvalidMessage(InvalidMessage::InvalidContentType) => {
            "tls: first record does not look like a TLS handshake".to_owned()
        }
        Error::InvalidCertificate(CertificateError::UnknownIssuer) => {
            format!("{certificate} x509: certificate signed by unknown authority")
        }
        Error::InvalidCertificate(CertificateError::NotValidForNameContext {
            expected,
            presented,
        }) => {
            // `DnsName("a.test")`, `IpAddress(10.0.0.1)`
            let kind = match expected {
                ServerName::IpAddress(_) => "IpAddress(",
                _ => "DnsName(",
            };
            let names = presented.iter().filter_map(|n| n.strip_prefix(kind));
            let names: Vec<_> = names.map(|n| n.trim_matches(['"', ')'])).collect();
            let names = names.join(", ");
            let name = expected.to_str();
            if names.is_empty() {
                // unsu text
                format!("{certificate} x509: certificate is not valid for {name}")
            } else {
                let names = short(&names);
                format!("{certificate} x509: certificate is valid for {names}, not {name}")
            }
        }
        // Texts of rustls
        Error::InvalidCertificate(e) => format!("{certificate} {}", short(&e.to_string())),
        e => format!("tls: {}", short(&e.to_string())),
    }
}

/// Looks at the name before the CA, as the recording has it, or at nothing.
#[derive(Debug)]
struct Verifier {
    roots: RootCertStore,
    provider: Arc<CryptoProvider>,
    skip: bool,
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if !self.skip {
            let cert = ParsedCertificate::try_from(end_entity)?;
            verify_server_name(&cert, server_name)?;
            let algorithms = self.provider.signature_verification_algorithms.all;
            verify_server_cert_signed_by_trust_anchor(
                &cert,
                &self.roots,
                intermediates,
                now,
                algorithms,
            )?;
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        if self.skip {
            // It could only say that this is the certificate that nobody has looked at.
            return Ok(HandshakeSignatureValid::assertion());
        }
        let algorithms = &self.provider.signature_verification_algorithms;
        verify_tls12_signature(message, cert, dss, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        if self.skip {
            return Ok(HandshakeSignatureValid::assertion());
        }
        let algorithms = &self.provider.signature_verification_algorithms;
        verify_tls13_signature(message, cert, dss, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}
