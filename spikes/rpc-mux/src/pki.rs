//! A throwaway CA generated at run time (no committed keys): server and client
//! certificates for `server.<dc>.consul`, mutual TLS as with `verify_incoming`.

use std::sync::Arc;

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};

/// The name servers present and clients verify (rpc.md §8.4: `server.<dc>.<domain>`).
pub const SERVER_NAME: &str = "server.unsu-ref.consul";

/// A CA with its signing key.
pub struct Pki {
    ca: CertificateDer<'static>,
    issuer: Issuer<'static, KeyPair>,
}

type Leaf = (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>);

impl Pki {
    /// A fresh CA.
    ///
    /// # Panics
    /// If key generation fails.
    #[must_use]
    pub fn new() -> Self {
        let key = KeyPair::generate().expect("CA key");
        let mut params = CertificateParams::new(Vec::new()).expect("CA params");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = params.self_signed(&key).expect("CA cert").der().clone();
        Self {
            ca,
            issuer: Issuer::new(params, key),
        }
    }

    fn leaf(&self, name: &str) -> Leaf {
        let key = KeyPair::generate().expect("leaf key");
        let cert = CertificateParams::new(vec![name.to_owned()])
            .expect("leaf params")
            .signed_by(&key, &self.issuer)
            .expect("leaf cert");
        (
            vec![cert.der().clone()],
            PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
    }

    fn roots(&self) -> Arc<RootCertStore> {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.clone()).expect("CA root");
        Arc::new(roots)
    }

    /// Server TLS: requires a client certificate from this CA; offers `alpn`.
    ///
    /// # Panics
    /// If rustls rejects the generated material.
    #[must_use]
    pub fn server_config(&self, alpn: &[&str]) -> Arc<ServerConfig> {
        let verifier = WebPkiClientVerifier::builder_with_provider(self.roots(), provider())
            .build()
            .expect("client verifier");
        let (chain, key) = self.leaf(SERVER_NAME);
        let mut cfg = ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .expect("TLS versions")
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, key)
            .expect("server config");
        cfg.alpn_protocols = alpn.iter().map(|p| p.as_bytes().to_vec()).collect();
        Arc::new(cfg)
    }

    /// Client TLS trusting this CA, with a client certificate signed by `signer`.
    ///
    /// # Panics
    /// If rustls rejects the generated material.
    #[must_use]
    pub fn client_config(&self, signer: &Pki, alpn: &[&str]) -> Arc<ClientConfig> {
        let (chain, key) = signer.leaf("client.unsu-ref.consul");
        let mut cfg = ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .expect("TLS versions")
            .with_root_certificates(self.roots())
            .with_client_auth_cert(chain, key)
            .expect("client config");
        cfg.alpn_protocols = alpn.iter().map(|p| p.as_bytes().to_vec()).collect();
        Arc::new(cfg)
    }
}

impl Default for Pki {
    fn default() -> Self {
        Self::new()
    }
}

/// aws-lc-rs, the provider of DEP-5.
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// The server name clients verify.
///
/// # Panics
/// Never: [`SERVER_NAME`] is a valid DNS name.
#[must_use]
pub fn server_name() -> ServerName<'static> {
    ServerName::try_from(SERVER_NAME).expect("valid DNS name")
}
