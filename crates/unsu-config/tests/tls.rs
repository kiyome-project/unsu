//! RPC TLS material (config.md §5.4; rpc.md §8.3, §8.4; ruling M4c-Q22).
//! The certificates are made by rcgen at test time; no key file is committed.
#![allow(clippy::unwrap_used, clippy::expect_used)] // test-only helpers

mod common;

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::server_hcl;
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::version::{TLS12, TLS13};
use rustls::{ClientConfig, HandshakeKind, ProtocolVersion, ServerConfig};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use unsu_config::{Config, RpcTls, checks_tls, https_tls, load, no_own_certificate, rpc_tls};

/// A CA, and a server certificate for `server.dc1.consul` with server and
/// client usage, as `consul tls cert create -server` makes (rpc.md §8.3).
struct Pki {
    dir: tempfile::TempDir,
}

impl Pki {
    fn new() -> Self {
        Self::for_name("server.dc1.consul")
    }

    /// Its own CA and a leaf for `name`.
    fn for_name(name: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_cert = ca.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca, ca_key);
        let key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::new(vec![name.to_owned()]).unwrap();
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

    /// A client config that trusts this CA, presents `cert`'s pair if given,
    /// and offers only `versions`.
    fn client(
        &self,
        cert: Option<&Pki>,
        versions: &[&'static rustls::SupportedProtocolVersion],
    ) -> Arc<rustls::ClientConfig> {
        let mut roots = rustls::RootCertStore::empty();
        for der in CertificateDer::pem_file_iter(self.path("ca.pem")).unwrap() {
            roots.add(der.unwrap()).unwrap();
        }
        let builder = rustls::ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots);
        Arc::new(match cert {
            None => builder.with_no_client_auth(),
            Some(p) => builder
                .with_client_auth_cert(
                    CertificateDer::pem_file_iter(p.path("cert.pem"))
                        .unwrap()
                        .map(Result::unwrap)
                        .collect(),
                    PrivateKeyDer::from_pem_file(p.path("key.pem")).unwrap(),
                )
                .unwrap(),
        })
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

/// A handshake of `client` against `tls.server` over an in-memory pipe: the
/// negotiated version, or `Err` if either side fails.
async fn handshake(
    tls: &RpcTls,
    client: Arc<rustls::ClientConfig>,
) -> Result<ProtocolVersion, String> {
    let (server_io, client_io) = tokio::io::duplex(64 << 10);
    let accept = TlsAcceptor::from(Arc::clone(&tls.server)).accept(server_io);
    let connect = TlsConnector::from(client).connect(tls.server_name.clone(), client_io);
    let (accepted, connected) = tokio::join!(accept, connect);
    // The client side first: when both fail, the client's error says why.
    let mut client = connected.map_err(|e| format!("client: {e}"))?;
    let mut server = accepted.map_err(|e| format!("server: {e}"))?;
    // TLS 1.3 reports a refused client certificate after the handshake.
    let (written, read) = tokio::join!(client.write_all(b"x"), server.read_u8());
    written.map_err(|e| format!("client: {e}"))?;
    read.map_err(|e| format!("server: {e}"))?;
    client
        .get_ref()
        .1
        .protocol_version()
        .ok_or_else(|| "no version".to_owned())
}

// req: WIRE-006 (ruling M9-Q4)
#[tokio::test]
async fn a_client_agent_needs_no_certificate() {
    let pki = Pki::new();
    let load = |server: bool, extra: &str| {
        let ca = pki.path("ca.pem");
        let mut c = config(&format!(
            "tls {{\n  internal_rpc {{\n    ca_file = \"{}\"\n{extra}\n  }}\n}}",
            ca.display()
        ));
        c.server = server;
        c
    };
    let checks = "verify_outgoing = true\nverify_server_hostname = true";
    let c = load(false, checks);
    assert!(no_own_certificate(&c));
    let own = rpc_tls(&c).unwrap().unwrap();
    assert!(!own.client.client_auth_cert_resolver.has_certs());
    // It takes the right server, and no other.
    let block = |p: &Pki, extra| p.block("internal_rpc", &p.path("key.pem"), extra);
    let server = |p: &Pki, extra| rpc_tls(&config(&block(p, extra))).unwrap().unwrap();
    let v13 = Ok(ProtocolVersion::TLSv1_3);
    let to = handshake(&server(&pki, ""), Arc::clone(&own.client)).await;
    assert_eq!(to, v13);
    let to = handshake(&server(&Pki::new(), ""), Arc::clone(&own.client)).await;
    assert!(to.unwrap_err().starts_with("client: "));
    let to = handshake(
        &server(&pki, "verify_incoming = true"),
        Arc::clone(&own.client),
    )
    .await;
    assert!(to.is_err());
    // Its server side serves nobody.
    assert!(handshake(&own, pki.client(None, &[&TLS13])).await.is_err());
    // Without the check nothing is encrypted; a server has to have a certificate.
    assert!(rpc_tls(&load(false, "")).unwrap().is_none());
    assert!(rpc_tls(&load(true, checks)).unwrap().is_none());
    assert!(!no_own_certificate(&load(
        false,
        &format!("{checks}\nverify_incoming = true")
    )));
    let mut c = load(false, checks);
    c.tls.internal_rpc.ca_file = None;
    let e = rpc_tls(&c).unwrap_err().to_string();
    assert!(
        e.contains("ca_file or ca_path must be set with verify_outgoing"),
        "{e}"
    );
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
    assert!(tls.verify_incoming() && tls.verify_server_hostname);
    assert!(format!("{tls:?}").contains("server.dc1.consul"));

    // The pair's own client config presents the certificate and is accepted.
    handshake(&tls, Arc::clone(&tls.client)).await.unwrap();

    // A client without a certificate is refused when verify_incoming is set.
    let anonymous = pki.client(None, &[&TLS13, &TLS12]);
    let e = handshake(&tls, Arc::clone(&anonymous)).await.unwrap_err();
    assert!(e.starts_with("server:"), "{e}");

    // Without verify_incoming the same client is accepted.
    let open = rpc_tls(&config(&pki.block("defaults", &pki.path("key.pem"), "")))
        .unwrap()
        .unwrap();
    assert!(!open.verify_incoming());
    handshake(&open, anonymous).await.unwrap();
}

// req: SEC-004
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
}

// req: WIRE-006
#[tokio::test]
async fn ca_comes_from_ca_file_or_ca_path() {
    // ruling M4c-Q45: outgoing Raft TLS always verifies the server
    // (M4c-Q22), so a CA is needed: `ca_file`, or every certificate of the
    // regular files in `ca_path`.
    let pki = Pki::new();
    let pair = format!(
        "    cert_file = \"{}\"\n    key_file = \"{}\"\n",
        pki.path("cert.pem").display(),
        pki.path("key.pem").display()
    );
    let no_ca = "tls.internal_rpc: ca_file or ca_path must be set with cert_file and key_file";
    let hcl = format!("tls {{\n  defaults {{\n{pair}  }}\n}}");
    assert_eq!(rpc_tls(&config(&hcl)).unwrap_err().to_string(), no_ca);

    let dir = tempfile::tempdir().unwrap();
    let hcl = format!(
        "tls {{\n  defaults {{\n{pair}    ca_path = \"{}\"\n  }}\n  internal_rpc {{\n    verify_incoming = true\n  }}\n}}",
        dir.path().display()
    );
    // A directory without certificates is no CA.
    std::fs::write(dir.path().join("README"), "no certificate here\n").unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    // A binary, non-UTF-8 file holds no certificate either: skipped.
    std::fs::write(dir.path().join("blob.der"), [0xff, 0xfe, 0x00, 0x80, 0xc3]).unwrap();
    assert_eq!(rpc_tls(&config(&hcl)).unwrap_err().to_string(), no_ca);

    std::fs::copy(pki.path("ca.pem"), dir.path().join("ca.crt")).unwrap();
    let tls = rpc_tls(&config(&hcl)).unwrap().unwrap();
    handshake(&tls, Arc::clone(&tls.client)).await.unwrap();

    // A malformed certificate block still fails, naming the file.
    std::fs::write(
        dir.path().join("bad.pem"),
        "-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let e = rpc_tls(&config(&hcl)).unwrap_err().to_string();
    assert!(e.ends_with("bad.pem: no valid PEM certificate"), "{e}");
}

// req: WIRE-006
#[tokio::test]
async fn ca_file_takes_precedence_over_ca_path() {
    // ruling M4c-Q46: the effective `ca_file` wins; `ca_path` is read only
    // when it is unset, and the two are never combined.
    let a = Pki::new();
    let b = Pki::new();
    let b_dir = tempfile::tempdir().unwrap();
    std::fs::copy(b.path("ca.pem"), b_dir.path().join("b.pem")).unwrap();
    let path = |p: &Path| p.display().to_string();
    let pair = format!(
        "    cert_file = \"{}\"\n    key_file = \"{}\"\n",
        path(&a.path("cert.pem")),
        path(&a.path("key.pem"))
    );
    let same_block = format!(
        "tls {{\n  internal_rpc {{\n{pair}    ca_file = \"{}\"\n    ca_path = \"{}\"\n    verify_incoming = true\n  }}\n}}",
        path(&a.path("ca.pem")),
        path(b_dir.path())
    );
    let inherited = format!(
        "tls {{\n  defaults {{\n{pair}    ca_path = \"{}\"\n  }}\n  internal_rpc {{\n    ca_file = \"{}\"\n    verify_incoming = true\n  }}\n}}",
        path(b_dir.path()),
        path(&a.path("ca.pem"))
    );
    let b_tls = rpc_tls(&config(&b.block("internal_rpc", &b.path("key.pem"), "")))
        .unwrap()
        .unwrap();
    for hcl in [same_block, inherited] {
        let tls = rpc_tls(&config(&hcl)).unwrap().unwrap();
        // A peer signed by A is accepted.
        handshake(&tls, Arc::clone(&tls.client)).await.unwrap();
        // A client certificate signed by B is refused by the server ...
        let e = handshake(&tls, a.client(Some(&b), &[&TLS13, &TLS12]))
            .await
            .unwrap_err();
        assert!(e.starts_with("server:"), "{e}");
        // ... and a server certificate signed by B by the client.
        let to_b = RpcTls {
            server: Arc::clone(&b_tls.server),
            client: Arc::clone(&tls.client),
            server_name: tls.server_name.clone(),
            verify_server_hostname: false,
            keys: tls.keys.clone(),
        };
        let e = handshake(&to_b, Arc::clone(&tls.client)).await.unwrap_err();
        assert!(e.starts_with("client:"), "{e}");
    }
}

// req: WIRE-006
#[tokio::test]
async fn tls_versions_follow_tls_min_version() {
    // ruling M4c-Q44. The lists are explicit in `rpc_tls`, and `TLS12`
    // exists only with rustls' `tls12` feature, so a build without it fails
    // to compile rather than silently dropping TLS 1.2.
    let pki = Pki::new();
    let with = |extra: &str| config(&pki.block("internal_rpc", &pki.path("key.pem"), extra));
    let both = rpc_tls(&with("")).unwrap().unwrap();
    let only13 = rpc_tls(&with("    tls_min_version = \"TLSv1_3\""))
        .unwrap()
        .unwrap();
    let client12 = pki.client(None, &[&TLS12]);
    let client13 = pki.client(None, &[&TLS13]);

    // The default serves a 1.2-only client and prefers 1.3.
    assert_eq!(
        handshake(&both, Arc::clone(&client12)).await,
        Ok(ProtocolVersion::TLSv1_2)
    );
    assert_eq!(
        handshake(&both, Arc::clone(&both.client)).await,
        Ok(ProtocolVersion::TLSv1_3)
    );
    // The default client also speaks 1.2 to a 1.2-only server.
    let server12 = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&TLS12])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                CertificateDer::pem_file_iter(pki.path("cert.pem"))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect(),
                PrivateKeyDer::from_pem_file(pki.path("key.pem")).unwrap(),
            )
            .unwrap(),
    );
    let as12 = |client: &RpcTls| RpcTls {
        server: Arc::clone(&server12),
        client: Arc::clone(&client.client),
        server_name: client.server_name.clone(),
        verify_server_hostname: false,
        keys: client.keys.clone(),
    };
    assert_eq!(
        handshake(&as12(&both), Arc::clone(&both.client)).await,
        Ok(ProtocolVersion::TLSv1_2)
    );

    // TLSv1_3 refuses 1.2 on both sides.
    handshake(&only13, client12.clone()).await.unwrap_err();
    handshake(&as12(&only13), Arc::clone(&only13.client))
        .await
        .unwrap_err();
    assert_eq!(
        handshake(&only13, client13).await,
        Ok(ProtocolVersion::TLSv1_3)
    );

    // TLSv1_0 and TLSv1_1 warn and give TLS 1.2 and up.
    for old in ["TLSv1_0", "TLSv1_1"] {
        let loaded = load(&server_hcl(&pki.block(
            "internal_rpc",
            &pki.path("key.pem"),
            &format!("    tls_min_version = \"{old}\""),
        )))
        .unwrap();
        let warning = format!("tls_min_version {old} is not supported, using TLSv1_2");
        assert!(loaded.warnings.contains(&warning), "{:?}", loaded.warnings);
        let tls = rpc_tls(&loaded.config).unwrap().unwrap();
        assert_eq!(
            handshake(&tls, Arc::clone(&client12)).await,
            Ok(ProtocolVersion::TLSv1_2)
        );
    }

    // Any other value is refused when the config is built, naming the key.
    for (hcl, key) in [
        ("tls_min_version = \"tls13\"", "tls_min_version"),
        (
            "tls {\n  defaults {\n    tls_min_version = \"TLSv1.3\"\n  }\n}",
            "tls.defaults.tls_min_version",
        ),
        (
            "tls {\n  internal_rpc {\n    tls_min_version = \"TLSV1_3\"\n  }\n}",
            "tls.internal_rpc.tls_min_version",
        ),
    ] {
        let e = load(&server_hcl(hcl)).unwrap_err().to_string();
        let value = hcl.split('"').nth(1).unwrap();
        assert_eq!(
            e,
            format!("{key}: unsupported TLS version \"{value}\"; use TLSv1_2 or TLSv1_3")
        );
    }
}

// req: WIRE-006
#[tokio::test]
async fn foreign_certificates_are_refused() {
    let pki = Pki::new();
    let tls = rpc_tls(&config(&pki.block(
        "internal_rpc",
        &pki.path("key.pem"),
        "    verify_incoming = true",
    )))
    .unwrap()
    .unwrap();

    // A client certificate from another CA is refused by the server.
    let other = Pki::new();
    let e = handshake(&tls, pki.client(Some(&other), &[&TLS13, &TLS12]))
        .await
        .unwrap_err();
    assert!(e.starts_with("server:"), "{e}");

    // The client refuses a server certificate from another CA ...
    let e = handshake(&tls, other.client(Some(&other), &[&TLS13, &TLS12]))
        .await
        .unwrap_err();
    assert!(e.starts_with("client:"), "{e}");

    // ... and one for another name (ruling M4c-Q22).
    let dc2 = Pki::for_name("server.dc2.consul");
    let wrong = rpc_tls(&config(&dc2.block(
        "internal_rpc",
        &dc2.path("key.pem"),
        "",
    )))
    .unwrap()
    .unwrap();
    let e = handshake(&wrong, Arc::clone(&wrong.client))
        .await
        .unwrap_err();
    assert!(e.starts_with("client:"), "{e}");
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
    assert!(tls.verify_incoming() && tls.verify_server_hostname);

    // Only `internal_rpc` material counts for RPC TLS: no cert there or in
    // `defaults` means no TLS.
    let https_only = pki.block("https", &pki.path("key.pem"), "");
    assert!(rpc_tls(&config(&https_only)).unwrap().is_none());
}

// req: WIRE-006
#[tokio::test]
async fn verify_server_hostname_asks_for_client_certificates() {
    // ruling: M4c-Q22. Without verify_incoming the server still asks for a client certificate
    // and verifies one that is sent, so a Raft peer's name can be checked (rpc.md §8.3); a
    // client without one is still accepted (agents on 0x04).
    let pki = Pki::new();
    let tls = rpc_tls(&config(&pki.block(
        "internal_rpc",
        &pki.path("key.pem"),
        "    verify_server_hostname = true",
    )))
    .unwrap()
    .unwrap();
    assert!(!tls.verify_incoming() && tls.verify_server_hostname);

    let (server_io, client_io) = tokio::io::duplex(64 << 10);
    let accept = TlsAcceptor::from(Arc::clone(&tls.server)).accept(server_io);
    let connect =
        TlsConnector::from(Arc::clone(&tls.client)).connect(tls.server_name.clone(), client_io);
    let (accepted, connected) = tokio::join!(accept, connect);
    let (server, _client) = (accepted.unwrap(), connected.unwrap());
    assert_eq!(
        server.get_ref().1.peer_certificates().map(<[_]>::len),
        Some(1)
    );

    handshake(&tls, pki.client(None, &[&TLS13, &TLS12]))
        .await
        .unwrap();
    let other = Pki::new();
    let e = handshake(&tls, pki.client(Some(&other), &[&TLS13, &TLS12]))
        .await
        .unwrap_err();
    assert!(e.starts_with("server:"), "{e}");
}

// req: WIRE-006
#[tokio::test]
async fn ca_keys_are_inherited_as_one_unit() {
    // ruling: M4c-Q46 (amended). `internal_rpc` sets `ca_path`, so the
    // `ca_file` of `defaults` is not inherited: RPC trusts A only.
    let a = Pki::new();
    let b = Pki::new();
    let a_dir = tempfile::tempdir().unwrap();
    std::fs::copy(a.path("ca.pem"), a_dir.path().join("a.pem")).unwrap();
    let hcl = format!(
        "tls {{\n  defaults {{\n    ca_file = \"{}\"\n    cert_file = \"{}\"\n    key_file = \"{}\"\n  }}\n  internal_rpc {{\n    ca_path = \"{}\"\n    verify_incoming = true\n  }}\n}}",
        b.path("ca.pem").display(),
        a.path("cert.pem").display(),
        a.path("key.pem").display(),
        a_dir.path().display()
    );
    let c = config(&hcl);
    assert_eq!(c.tls.internal_rpc.ca_file, None);
    assert_eq!(c.tls.internal_rpc.ca_path.as_deref(), Some(a_dir.path()));
    let tls = rpc_tls(&c).unwrap().unwrap();
    // A peer signed by A is accepted; a client certificate signed by B is not.
    handshake(&tls, Arc::clone(&tls.client)).await.unwrap();
    let e = handshake(&tls, a.client(Some(&b), &[&TLS13, &TLS12]))
        .await
        .unwrap_err();
    assert!(e.starts_with("server:"), "{e}");
}

// req: WIRE-006, SEC-004
#[test]
fn half_pair_is_refused() {
    let pki = Pki::new();
    let ca = pki.path("ca.pem");
    let cert = pki.path("cert.pem");
    let key = pki.path("key.pem");
    for (block, keys) in [
        (
            "internal_rpc",
            format!("cert_file = \"{}\"", cert.display()),
        ),
        ("internal_rpc", format!("key_file = \"{}\"", key.display())),
        // Inherited from `defaults`, with no verify flag anywhere.
        ("defaults", format!("cert_file = \"{}\"", cert.display())),
    ] {
        let hcl = format!(
            "tls {{\n  {block} {{\n    ca_file = \"{}\"\n    {keys}\n  }}\n}}",
            ca.display()
        );
        // So that `validate` finds it.
        let e = load(&server_hcl(&hcl)).unwrap_err().to_string();
        assert_eq!(
            e, "tls.internal_rpc: cert_file and key_file must be set together",
            "{hcl}"
        );
    }
}

// req: WIRE-006
#[tokio::test]
async fn hand_built_tls_min_version_is_checked() {
    // ruling: M4c-Q44, also for a `Config` that did not come from `load`.
    let pki = Pki::new();
    let mut c = config(&pki.block("internal_rpc", &pki.path("key.pem"), ""));
    c.tls.internal_rpc.tls_min_version = "TLSv1.3".to_owned();
    let e = rpc_tls(&c).unwrap_err().to_string();
    assert!(e.contains("unsupported TLS version"), "{e}");
    c.tls.internal_rpc.tls_min_version = "TLSv1_1".to_owned();
    let tls = rpc_tls(&c).unwrap().unwrap();
    assert_eq!(
        handshake(&tls, pki.client(None, &[&TLS12])).await,
        Ok(ProtocolVersion::TLSv1_2)
    );
    c.tls.internal_rpc.tls_min_version = "TLSv1_3".to_owned();
    let tls = rpc_tls(&c).unwrap().unwrap();
    assert!(handshake(&tls, pki.client(None, &[&TLS12])).await.is_err());
}

/// `hcl` with the HTTPS listener on.
fn https(hcl: &str) -> Config {
    config(&format!("ports {{\n  https = 8501\n}}\n{hcl}"))
}

/// The HTTPS config of `c` as a [`RpcTls`], for [`handshake`].
fn https_pair(c: &Config, pki: &Pki) -> RpcTls {
    let keys = pki.block("internal_rpc", &pki.path("key.pem"), "");
    RpcTls {
        server: https_tls(c).unwrap().unwrap(),
        client: pki.client(Some(pki), &[&TLS13, &TLS12]),
        server_name: ServerName::try_from("server.dc1.consul").unwrap(),
        verify_server_hostname: false,
        // Not used by the two above.
        keys: rpc_tls(&config(&keys)).unwrap().unwrap().keys,
    }
}

// req: AGT-001, WIRE-006
#[tokio::test]
async fn tls_https_inherits_the_defaults() {
    // config.md §5.4
    let pki = Pki::new();
    let key = pki.path("key.pem");
    let defaults = pki.block("defaults", &key, "    verify_server_hostname = true");
    let own = defaults.replace("\n}", "\n  https {\n    verify_incoming = true\n  }\n}");
    let top = format!("verify_incoming_https = true\n{defaults}");
    for hcl in [own, top] {
        let c = https(&hcl);
        assert_eq!(c.tls.https.cert_file, Some(pki.path("cert.pem")));
        assert_eq!(c.tls.https.key_file.as_ref(), Some(&key));
        assert!(c.tls.https.verify_incoming);
        assert!(!c.tls.defaults.verify_incoming && !c.tls.internal_rpc.verify_incoming);
        // ruling: M5-Q14
        let tls = https_pair(&c, &pki);
        handshake(&tls, Arc::clone(&tls.client)).await.unwrap();
        for stranger in [None, Some(&Pki::new())] {
            let e = handshake(&tls, pki.client(stranger, &[&TLS13, &TLS12])).await;
            assert!(e.unwrap_err().starts_with("server:"));
        }
    }
    // No client is asked for a certificate, whatever `verify_server_hostname` says.
    let stranger = Pki::new();
    let tls = https_pair(&https(&defaults), &pki);
    handshake(&tls, pki.client(Some(&stranger), &[&TLS13, &TLS12]))
        .await
        .unwrap();
}

// req: AGT-001, WIRE-006
#[test]
fn https_without_a_certificate_refuses_the_start() {
    // `load` refuses it already; this one may get a config that was changed since.
    let e = |hcl: &str| {
        let mut c = config(hcl);
        c.ports.https = 8501;
        https_tls(&c).unwrap_err().to_string()
    };
    assert_eq!(
        e(""),
        "tls.https: cert_file and key_file must be set when ports.https is above 0, or ports.https to -1"
    );
    let pki = Pki::new();
    assert_eq!(
        e(&format!(
            "tls {{\n  https {{\n    cert_file = \"{}\"\n  }}\n}}",
            pki.path("cert.pem").display()
        )),
        "tls.https: cert_file and key_file must be set together"
    );
}

// req: AGT-001
#[test]
fn https_off_needs_no_certificate() {
    for hcl in ["", "ports {\n  https = 0\n}", "ports {\n  https = -1\n}"] {
        assert!(https_tls(&config(hcl)).unwrap().is_none(), "{hcl}");
    }
}

// req: AGT-001, WIRE-006
#[tokio::test]
async fn https_needs_a_ca_only_to_verify_clients() {
    let pki = Pki::new();
    let block = |extra: &str| {
        pki.block("https", &pki.path("key.pem"), extra)
            .replace("ca_file", "#")
    };
    let tls = https_pair(&https(&block("")), &pki);
    handshake(&tls, pki.client(None, &[&TLS13])).await.unwrap();
    let e = https_tls(&https(&block("    verify_incoming = true"))).unwrap_err();
    assert_eq!(
        e.to_string(),
        "tls.https: ca_file or ca_path must be set with verify_incoming"
    );
}

// req: WIRE-006
#[tokio::test]
async fn https_offers_http_1_1_only() {
    // ruling: M5-Q14
    let pki = Pki::new();
    let c = https(&pki.block("https", &pki.path("key.pem"), ""));
    assert_eq!(
        https_tls(&c).unwrap().unwrap().alpn_protocols,
        [b"http/1.1"]
    );
}

// req: AGT-001
#[tokio::test]
async fn https_versions_follow_its_tls_min_version() {
    let pki = Pki::new();
    let hcl = pki.block(
        "https",
        &pki.path("key.pem"),
        "    tls_min_version = \"TLSv1_3\"",
    );
    let tls = https_pair(&https(&hcl), &pki);
    handshake(&tls, pki.client(None, &[&TLS13])).await.unwrap();
    handshake(&tls, pki.client(None, &[&TLS12]))
        .await
        .unwrap_err();
    let e = load(&server_hcl(&hcl.replace("v1_3", "v1.3"))).unwrap_err();
    assert_eq!(
        e.to_string(),
        "tls.https.tls_min_version: unsupported TLS version \"TLSv1.3\"; use TLSv1_2 or TLSv1_3"
    );
}

// req: SEC-004
#[test]
fn a_readable_https_key_is_exposed() {
    let pki = Pki::new();
    let key = pki.path("key.pem");
    let exposed = |block: &str, mode: u32| {
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(mode)).unwrap();
        load(&server_hcl(&pki.block(block, &key, "")))
            .unwrap()
            .exposed
    };
    let line = |port: &str| {
        format!(
            "every user of this host can read {}, which holds the TLS key of the {port} port: \
             give it mode 0600",
            key.display()
        )
    };
    assert_eq!(exposed("https", 0o644), [line("HTTPS")]);
    assert_eq!(exposed("https", 0o600), [""; 0]);
    // One file is one line.
    assert_eq!(exposed("defaults", 0o644), [line("RPC")]);
}

// req: SEC-004, AE-002 (ruling M9-Q21)
#[test]
fn a_readable_token_of_a_definition_is_exposed() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a.hcl");
    let exposed = |text: &str, mode: u32| {
        std::fs::write(&file, format!("data_dir = \"/d\"\n{text}")).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
        let sources = unsu_config::Sources {
            sources: vec![unsu_config::Source::File(file.clone())],
            ..unsu_config::Sources::default()
        };
        unsu_config::load(&sources).unwrap().exposed
    };
    let line = |what: &str| {
        format!(
            "every user of this host can read {}, which holds {what}: give it mode 0600",
            file.display()
        )
    };
    let service = "service { name = \"a\", token = \"s3cret\" }";
    let check = "check { name = \"a\", ttl = \"1s\", token = \"s3cret\" }";
    let token = "the token of a service, check or watch";
    assert_eq!(exposed(service, 0o644), [line(token)]);
    assert_eq!(exposed(check, 0o644), [line(token)]);
    let watch = "watches { type = \"nodes\", token = \"s3cret\" }";
    assert_eq!(exposed(watch, 0o644), [line(token)]);
    assert_eq!(exposed(service, 0o600), [""; 0]);
    assert_eq!(exposed("service { name = \"a\" }", 0o644), [""; 0]);
    let sources = unsu_config::Sources {
        sources: vec![unsu_config::Source::Hcl(format!(
            "data_dir = \"/d\"\n{service}"
        ))],
        ..unsu_config::Sources::default()
    };
    let [typed] = &unsu_config::load(&sources).unwrap().exposed[..] else {
        panic!("one line")
    };
    assert!(typed.contains("the command line, which holds the token"));
    // One file is one line.
    let both = format!("{service}\nencrypt = \"dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDk=\"");
    let line = line(&format!("the gossip key (encrypt) and {token}"));
    assert_eq!(exposed(&both, 0o644), [line]);
}

// req: SEC-004
#[test]
fn the_private_key_never_shows() {
    let pki = Pki::new();
    let good = std::fs::read_to_string(pki.path("key.pem")).unwrap();
    let body = good.lines().nth(1).unwrap();
    let foreign = Pki::new();
    let of_another = std::fs::read_to_string(foreign.path("key.pem")).unwrap();
    for (name, text) in [
        ("garbage.pem", body.to_owned()),
        ("cut.pem", format!("-----BEGIN PRIVATE KEY-----\n{body}\n")),
        (
            "short.pem",
            format!("-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----\n"),
        ),
        ("line.pem", format!("-----BEGIN PRIVATE KEY {body}\n")),
        ("other.pem", of_another.clone()),
    ] {
        let key = pki.path(name);
        std::fs::write(&key, text).unwrap();
        let c = https(&pki.block("https", &key, ""));
        let e = https_tls(&c).unwrap_err();
        let other = of_another.lines().nth(1).unwrap();
        for shown in [e.to_string(), format!("{e:?}"), format!("{c:?}")] {
            assert!(shown.contains(&key.display().to_string()), "{shown}");
            assert!(!shown.contains(body) && !shown.contains(other), "{shown}");
        }
    }
}

// req: AGT-001, WIRE-006, SEC-001
#[tokio::test]
async fn https_checks_its_clients_with_its_own_ca() {
    // ruling: M4c-Q46: a block that names its own CA takes none from `defaults`.
    let (a, b) = (Pki::new(), Pki::new());
    for own in [
        format!("ca_file = \"{}\"", b.path("ca.pem").display()),
        format!("ca_path = \"{}\"", {
            let dir = b.path("ca");
            std::fs::create_dir(&dir).unwrap();
            std::fs::copy(b.path("ca.pem"), dir.join("ca.pem")).unwrap();
            dir.display().to_string()
        }),
    ] {
        let hcl = a.block("defaults", &a.path("key.pem"), "").replace(
            "\n}",
            &format!("\n  https {{\n    {own}\n    verify_incoming = true\n  }}\n}}"),
        );
        let tls = https_pair(&https(&hcl), &a);
        let versions = [&TLS13, &TLS12];
        handshake(&tls, a.client(Some(&b), &versions))
            .await
            .unwrap();
        let e = handshake(&tls, a.client(Some(&a), &versions)).await;
        assert!(e.unwrap_err().starts_with("server:"));
    }
}

// req: CHK-001, WIRE-006 (checks.md §4; ruling M11-Q16)
#[test]
fn checks_use_the_agents_tls_only_with_their_key() {
    let pki = Pki::new();
    let of = |on: bool, keys: &[(&str, &Path)]| {
        let keys = keys
            .iter()
            .map(|(key, path)| format!("{key} = \"{}\"\n", path.display()));
        let keys = keys.collect::<String>();
        let hcl = format!("enable_agent_tls_for_checks = {on}\ntls {{ defaults {{\n{keys}}} }}");
        let tls = checks_tls(&config(&hcl)).map_err(|e| e.to_string());
        tls.map(|tls| (tls.ca.len(), tls.own.is_some()))
    };
    let [ca, cert, key] = ["ca.pem", "cert.pem", "key.pem"].map(|name| pki.path(name));
    let (ca, cert, key) = (
        ("ca_file", &*ca),
        ("cert_file", &*cert),
        ("key_file", &*key),
    );
    assert_eq!(of(false, &[ca, cert, key]), Ok((0, false)));
    assert_eq!(of(true, &[ca, cert, key]), Ok((1, true)));
    assert_eq!(of(true, &[ca]), Ok((1, false)));
    // The system's CAs, as nobody asked for others.
    assert_eq!(of(true, &[]), Ok((0, false)));
    assert_eq!(of(true, &[cert, key]), Ok((0, true)));

    // Never the system's instead of those that were asked for.
    let dir = tempfile::tempdir().unwrap();
    let path = ("ca_path", dir.path());
    let refused = Err(format!(
        "Error reading {}: no valid PEM certificate",
        dir.path().display()
    ));
    assert_eq!(of(true, &[path]), refused);
    std::fs::write(dir.path().join("README"), "none here\n").unwrap();
    assert_eq!(of(true, &[path, cert, key]), refused);
    // `ca_file` counts first (ruling M4c-Q46).
    assert_eq!(of(true, &[path, ca]), Ok((1, false)));
    std::fs::copy(ca.1, dir.path().join("ca.crt")).unwrap();
    assert_eq!(of(true, &[path]), Ok((1, false)));
    let none = dir.path().join("README");
    assert!(of(true, &[("ca_file", &none), path]).is_err());
}

/// The RPC TLS of a server with the files of `pki`.
fn rpc(pki: &Pki, extra: &str) -> RpcTls {
    let hcl = pki.block("internal_rpc", &pki.path("key.pem"), extra);
    rpc_tls(&config(&hcl)).unwrap().unwrap()
}

// req: SEC-001
// ruling: M13-Q13
#[tokio::test]
async fn the_next_handshake_has_the_new_certificate() {
    let (a, b) = (Pki::new(), Pki::new());
    for versions in [&[&TLS12], &[&TLS13]] {
        let tls = rpc(&a, "    verify_incoming = true");
        // As the listener and the dialler hold them: taken once, at the start.
        let held = tls.clone();
        let (of_a, of_b) = (a.client(Some(&a), versions), b.client(Some(&b), versions));
        handshake(&held, Arc::clone(&of_a)).await.unwrap();
        handshake(&held, Arc::clone(&of_b)).await.unwrap_err();
        tls.replace(&rpc(&b, "    verify_incoming = true"));
        handshake(&held, of_b).await.unwrap();
        handshake(&held, of_a).await.unwrap_err();
        // The other direction: a peer with the files of `b`, asked with the client of `held`.
        let peer = rpc(&b, "    verify_incoming = true");
        handshake(&peer, Arc::clone(&held.client)).await.unwrap();
        let before = rpc(&a, "    verify_incoming = true");
        let refused = handshake(&before, Arc::clone(&held.client)).await;
        refused.unwrap_err();
    }
}

// req: SEC-001
// ruling: M13-Q13
#[tokio::test]
async fn verify_incoming_counts_for_new_connections() {
    let pki = Pki::new();
    for versions in [&[&TLS12], &[&TLS13]] {
        let tls = rpc(&pki, "");
        // One client, which would keep a session: none gets it in afterwards.
        let client = pki.client(None, versions);
        for _ in 0..2 {
            handshake(&tls, Arc::clone(&client)).await.unwrap();
        }
        tls.replace(&rpc(&pki, "    verify_incoming = true"));
        assert!(tls.verify_incoming());
        handshake(&tls, Arc::clone(&client)).await.unwrap_err();
        tls.replace(&rpc(&pki, ""));
        handshake(&tls, client).await.unwrap();
    }
}

/// One connection with a byte each way, so that a ticket sent after the handshake arrives.
/// How each side began it: server, client.
async fn kinds(server: &Arc<ServerConfig>, client: &Arc<ClientConfig>) -> [HandshakeKind; 2] {
    let (server_io, client_io) = tokio::io::duplex(64 << 10);
    let accept = TlsAcceptor::from(Arc::clone(server)).accept(server_io);
    let name = ServerName::try_from("server.dc1.consul").unwrap();
    let connect = TlsConnector::from(Arc::clone(client)).connect(name, client_io);
    let (server, client) = tokio::join!(accept, connect);
    let (mut server, mut client) = (server.unwrap(), client.unwrap());
    server.write_all(b"x").await.unwrap();
    client.read_u8().await.unwrap();
    client.write_all(b"x").await.unwrap();
    server.read_u8().await.unwrap();
    [
        server.get_ref().1.handshake_kind().unwrap(),
        client.get_ref().1.handshake_kind().unwrap(),
    ]
}

// req: SEC-001
// ruling: M13-Q20
#[tokio::test]
async fn no_session_goes_on_so_a_new_ca_counts_for_everyone() {
    let (a, b) = (Pki::new(), Pki::new());
    for versions in [&[&TLS12], &[&TLS13]] {
        let verify = "    verify_incoming = true";
        let tls = rpc(&a, verify);
        // Peers that keep and give sessions, as rustls does by itself.
        let client = a.client(Some(&a), versions);
        let peer = https_pair(&https(&a.block("https", &a.path("key.pem"), "")), &a);
        for _ in 0..2 {
            for (server, client) in [(&tls.server, &client), (&peer.server, &tls.client)] {
                let kinds = kinds(server, client).await;
                assert_eq!(kinds, [HandshakeKind::Full; 2], "{versions:?}");
            }
        }
        // That peer does give sessions: without this the lines above would say nothing.
        kinds(&peer.server, &client).await;
        let again = kinds(&peer.server, &client).await;
        assert_eq!(again, [HandshakeKind::Resumed; 2], "{versions:?}");

        tls.replace(&rpc(&b, verify));
        handshake(&tls, client).await.unwrap_err();
        handshake(&peer, Arc::clone(&tls.client)).await.unwrap_err();
    }
}

// req: SEC-001
// ruling: M13-Q13
#[tokio::test]
async fn a_connection_lives_through_it() {
    let (a, b) = (Pki::new(), Pki::new());
    let tls = rpc(&a, "");
    let (server_io, client_io) = tokio::io::duplex(64 << 10);
    let accept = TlsAcceptor::from(Arc::clone(&tls.server)).accept(server_io);
    let connect = TlsConnector::from(a.client(None, &[&TLS13]));
    let connect = connect.connect(tls.server_name.clone(), client_io);
    let (server, client) = tokio::join!(accept, connect);
    let (mut server, mut client) = (server.unwrap(), client.unwrap());
    tls.replace(&rpc(&b, "    verify_incoming = true"));
    client.write_all(b"x").await.unwrap();
    assert_eq!(server.read_u8().await.unwrap(), b'x');
}
