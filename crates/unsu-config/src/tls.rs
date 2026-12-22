//! RPC TLS material from `tls.internal_rpc` (config.md §5.4; rpc.md §8.3,
//! §8.4; ruling M4c-Q22). No error or `Debug` output carries key material
//! (SEC-004): a file that does not parse is named by its path only.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};

use crate::config::{Config, check_tls_min_version};
use crate::error::ConfigError;
use crate::{dir_files, read_bytes, refuse};

/// The server and client TLS configs of the RPC port.
pub struct RpcTls {
    /// Accepts `0x03` connections; requires a client certificate when
    /// `verify_incoming` is set, and asks for one (verifying it when sent)
    /// when only `verify_server_hostname` is.
    pub server: Arc<ServerConfig>,
    /// Dials servers, presenting the same certificate, and always checks
    /// `server_name` (ruling M4c-Q22).
    pub client: Arc<ClientConfig>,
    /// `server.<datacenter>.<domain without the trailing dot>` (M4c-Q22).
    pub server_name: ServerName<'static>,
    /// `tls.internal_rpc.verify_incoming`.
    pub verify_incoming: bool,
    /// `tls.internal_rpc.verify_server_hostname`.
    pub verify_server_hostname: bool,
}

impl fmt::Debug for RpcTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcTls")
            .field("server_name", &self.server_name)
            .field("verify_incoming", &self.verify_incoming)
            .field("verify_server_hostname", &self.verify_server_hostname)
            .finish_non_exhaustive()
    }
}

/// The RPC TLS configs of `c`, or `None` unless `tls.internal_rpc` (with
/// what it inherits) sets both `cert_file` and `key_file`.
///
/// # Errors
/// Only one of `cert_file` and `key_file`, a `tls_min_version` other than
/// `TLSv1_0` to `TLSv1_3`, a file that cannot be read or holds no usable
/// PEM, no CA in `ca_file` or `ca_path`, or a certificate and key that do
/// not form a pair.
pub fn rpc_tls(c: &Config) -> Result<Option<RpcTls>, ConfigError> {
    let t = &c.tls.internal_rpc;
    let (cert_file, key_file) = match (&t.cert_file, &t.key_file) {
        (Some(cert_file), Some(key_file)) => (cert_file, key_file),
        (None, None) => return Ok(None),
        // A half pair would otherwise mean plaintext without a word.
        // unsu text
        _ => {
            return Err(ConfigError::Invalid(
                "tls.internal_rpc: cert_file and key_file must be set together".to_owned(),
            ));
        }
    };
    // ruling: M4c-Q44, checked again: `Config` fields are public, so this one
    // may not have come from `load` (its warning was given there).
    check_tls_min_version(
        "tls.internal_rpc.tls_min_version",
        &t.tls_min_version,
        &mut Vec::new(),
    )?;
    // ruling: M4c-Q45. Outgoing Raft TLS verifies the server even with
    // `verify_outgoing = false` (M4c-Q22): Raft runs only between unsu
    // servers (WIRE-005), so the CA is required.
    // ruling: M4c-Q46. The effective `ca_file` wins over `ca_path`; the
    // two are never combined, so the trust store is never widened.
    let mut ca = Vec::new();
    if let Some(ca_file) = &t.ca_file {
        ca.push((ca_file.clone(), certs(ca_file)?));
    } else if let Some(ca_path) = &t.ca_path {
        for file in dir_files(ca_path)? {
            let found = pem_certs(&file)?;
            if !found.is_empty() {
                ca.push((file, found));
            }
        }
    }
    if ca.is_empty() {
        // unsu text
        return Err(ConfigError::Invalid(
            "tls.internal_rpc: ca_file or ca_path must be set with cert_file and key_file"
                .to_owned(),
        ));
    }
    let mut roots = RootCertStore::empty();
    for (file, ders) in ca {
        for der in ders {
            roots
                .add(der)
                // unsu text
                .map_err(|e| refuse(&file, format!("invalid CA certificate: {e}")))?;
        }
    }
    let roots = Arc::new(roots);
    let chain = certs(cert_file)?;
    let key = {
        let bytes = read_bytes(key_file)?;
        // The PEM error can quote the file, so only the path is reported.
        // unsu text
        PrivateKeyDer::from_pem_slice(&bytes)
            .map_err(|_| refuse(key_file, "no valid PEM private key".to_owned()))?
    };
    // unsu text
    let invalid = |e: &dyn fmt::Display| {
        ConfigError::Invalid(format!(
            "tls.internal_rpc: {} and {}: {e}",
            cert_file.display(),
            key_file.display()
        ))
    };

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    // ruling: M4c-Q44. Other values were refused above; rustls has no
    // TLS 1.0 or 1.1, so those mean 1.2. `TLS12` needs rustls' `tls12`.
    let versions: &[&rustls::SupportedProtocolVersion] = if t.tls_min_version == "TLSv1_3" {
        &[&rustls::version::TLS13]
    } else {
        &[&rustls::version::TLS13, &rustls::version::TLS12]
    };
    let client_certs =
        WebPkiClientVerifier::builder_with_provider(Arc::clone(&roots), Arc::clone(&provider));
    let verifier = if t.verify_incoming {
        client_certs.build().map_err(|e| invalid(&e))?
    } else if t.verify_server_hostname {
        // ruling: M4c-Q22. A Raft peer's certificate name is checked (rpc.md §8.3), so it is
        // asked for and verified when sent; a client without one is still accepted.
        client_certs
            .allow_unauthenticated()
            .build()
            .map_err(|e| invalid(&e))?
    } else {
        WebPkiClientVerifier::no_client_auth()
    };
    let server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(versions)
        .map_err(|e| invalid(&e))?
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain.clone(), key.clone_key())
        .map_err(|e| invalid(&e))?;
    let client = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|e| invalid(&e))?
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, key)
        .map_err(|e| invalid(&e))?;

    let name = format!("server.{}.{}", c.datacenter, c.domain.trim_end_matches('.'));
    let server_name = ServerName::try_from(name.as_str())
        // unsu text
        .map_err(|_| ConfigError::Invalid(format!("RPC server name {name} is not a DNS name")))?
        .to_owned();
    Ok(Some(RpcTls {
        server: Arc::new(server),
        client: Arc::new(client),
        server_name,
        verify_incoming: t.verify_incoming,
        verify_server_hostname: t.verify_server_hostname,
    }))
}

// unsu text
const NO_CERT: &str = "no valid PEM certificate";

/// The PEM certificates of `path`; at least one.
fn certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, ConfigError> {
    let certs = pem_certs(path)?;
    if certs.is_empty() {
        return Err(refuse(path, NO_CERT.to_owned()));
    }
    Ok(certs)
}

/// The PEM certificates of `path`, perhaps none; malformed PEM fails.
fn pem_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, ConfigError> {
    // Bytes, not text: a binary file in `ca_path` holds no certificate and
    // is skipped, while a malformed PEM certificate block still fails.
    let bytes = read_bytes(path)?;
    CertificateDer::pem_slice_iter(&bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| refuse(path, NO_CERT.to_owned()))
}
