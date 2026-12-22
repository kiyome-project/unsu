//! RPC TLS material (config.md §5.4; rpc.md §8.3, §8.4; ruling M4c-Q22).
//! The certificates are made by rcgen at test time; no key file is committed.
#![allow(clippy::unwrap_used, clippy::expect_used)] // test-only helpers

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::server_hcl;
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use unsu_config::{Config, RpcTls, load, rpc_tls};

/// A CA, and a server certificate for `server.dc1.consul` with server and
/// client usage, as `consul tls cert create -server` makes (rpc.md §8.3).
struct Pki {
    dir: tempfile::TempDir,
}

impl Pki {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_cert = ca.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca, ca_key);
        let key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::new(vec!["server.dc1.consul".to_owned()]).unwrap();
        leaf.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let cert = leaf.signed_by(&key, &issuer).unwrap();
        std::fs::write(dir.path().join("ca.pem"), ca_cert.pem()).unwrap();
        std::fs::write(dir.path().join("cert.pem"), cert.pem()).unwrap();
        std::fs::write(dir.path().join("key.pem"), key.serialize_pem()).unwrap();
        Self { dir }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// An HCL `tls` block naming the three files, plus `extra` keys.
    fn block(&self, block: &str, key: &Path, extra: &str) -> String {
        format!(
            "tls {{\n  {block} {{\n    ca_file = \"{}\"\n    cert_file = \"{}\"\n    key_file = \"{}\"\n{extra}\n  }}\n}}",
            self.path("ca.pem").display(),
            self.path("cert.pem").display(),
            key.display(),
        )
    }
}

fn config(hcl: &str) -> Config {
    load(&server_hcl(hcl)).unwrap().config
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// A handshake of `client` against `tls.server` over an in-memory pipe;
/// `Err` if either side fails.
async fn handshake(tls: &RpcTls, client: Arc<rustls::ClientConfig>) -> Result<(), String> {
    let (server_io, client_io) = tokio::io::duplex(64 << 10);
    let accept = TlsAcceptor::from(Arc::clone(&tls.server)).accept(server_io);
    let connect = TlsConnector::from(client).connect(tls.server_name.clone(), client_io);
    let (accepted, connected) = tokio::join!(accept, connect);
    let mut server = accepted.map_err(|e| format!("server: {e}"))?;
    let mut client = connected.map_err(|e| format!("client: {e}"))?;
    // TLS 1.3 reports a refused client certificate after the handshake.
    let (written, read) = tokio::join!(client.write_all(b"x"), server.read_u8());
    written.map_err(|e| format!("client: {e}"))?;
    read.map(drop).map_err(|e| format!("server: {e}"))
}

// req: WIRE-006
#[tokio::test]
async fn tls_loads_rcgen_material() {
    let pki = Pki::new();
    assert!(rpc_tls(&config("")).unwrap().is_none());
    let c = config(&pki.block(
        "internal_rpc",
        &pki.path("key.pem"),
        "    verify_incoming = true\n    verify_server_hostname = true",
    ));
    let tls = rpc_tls(&c).unwrap().unwrap();
    // ruling M4c-Q22: server.<datacenter>.<domain without the trailing dot>.
    assert_eq!(
        tls.server_name,
        ServerName::try_from("server.dc1.consul").unwrap()
    );
    assert!(tls.verify_incoming && tls.verify_server_hostname);
    assert!(format!("{tls:?}").contains("server.dc1.consul"));

    // The pair's own client config presents the certificate and is accepted.
    handshake(&tls, Arc::clone(&tls.client)).await.unwrap();

    // A client without a certificate is refused when verify_incoming is set.
    let mut roots = rustls::RootCertStore::empty();
    for der in CertificateDer::pem_file_iter(pki.path("ca.pem")).unwrap() {
        roots.add(der.unwrap()).unwrap();
    }
    let anonymous = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let e = handshake(&tls, Arc::new(anonymous.clone()))
        .await
        .unwrap_err();
    assert!(e.starts_with("server:"), "{e}");

    // Without verify_incoming the same client is accepted.
    let open = rpc_tls(&config(&pki.block("defaults", &pki.path("key.pem"), "")))
        .unwrap()
        .unwrap();
    assert!(!open.verify_incoming);
    handshake(&open, Arc::new(anonymous)).await.unwrap();
}

// req: ARC-6
#[test]
fn tls_key_errors_name_the_path_only() {
    let pki = Pki::new();
    for (name, text) in [
        ("garbage.pem", "SECRET-MARKER not a key\n".to_owned()),
        (
            "armoured.pem",
            "-----BEGIN PRIVATE KEY-----\nSECRET-MARKER\n-----END PRIVATE KEY-----\n".to_owned(),
        ),
        (
            "line.pem",
            "-----BEGIN PRIVATE KEY SECRET-MARKER\n".to_owned(),
        ),
    ] {
        let key = pki.path(name);
        std::fs::write(&key, text).unwrap();
        let e = rpc_tls(&config(&pki.block("defaults", &key, ""))).unwrap_err();
        for shown in [e.to_string(), format!("{e:?}")] {
            assert!(shown.contains(&key.display().to_string()), "{shown}");
            assert!(!shown.contains("SECRET-MARKER"), "{shown}");
        }
    }
    // A missing file is a read error naming the path.
    let missing = pki.path("missing.pem");
    let e = rpc_tls(&config(&pki.block("defaults", &missing, ""))).unwrap_err();
    assert!(
        e.to_string().contains(&missing.display().to_string()),
        "{e}"
    );

    // A certificate file without a certificate is named too.
    let hcl = pki
        .block("defaults", &pki.path("key.pem"), "")
        .replace("cert.pem", "garbage.pem");
    let e = rpc_tls(&config(&hcl)).unwrap_err().to_string();
    assert!(e.ends_with("garbage.pem: no valid PEM certificate"), "{e}");

    // Outgoing Raft TLS always verifies the server (M4c-Q22), so a CA is needed.
    let hcl = format!(
        "tls {{\n  defaults {{\n    cert_file = \"{}\"\n    key_file = \"{}\"\n  }}\n}}",
        pki.path("cert.pem").display(),
        pki.path("key.pem").display()
    );
    assert_eq!(
        rpc_tls(&config(&hcl)).unwrap_err().to_string(),
        "tls.internal_rpc.ca_file must be set with cert_file and key_file"
    );
}

// req: WIRE-006
#[test]
fn internal_rpc_inherits_defaults() {
    // config.md §5.4: sub-blocks inherit `defaults`; `internal_rpc` sets only
    // its own `verify_incoming`.
    let pki = Pki::new();
    let hcl = pki
        .block(
            "defaults",
            &pki.path("key.pem"),
            "    verify_server_hostname = true",
        )
        .replace(
            "\n}",
            "\n  internal_rpc {\n    verify_incoming = true\n  }\n}",
        );
    let tls = rpc_tls(&config(&hcl)).unwrap().unwrap();
    assert!(tls.verify_incoming && tls.verify_server_hostname);

    // Only `internal_rpc` material counts for RPC TLS: no cert there or in
    // `defaults` means no TLS.
    let https_only = pki.block("https", &pki.path("key.pem"), "");
    assert!(rpc_tls(&config(&https_only)).unwrap().is_none());
}
