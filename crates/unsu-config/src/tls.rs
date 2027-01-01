//! TLS material from `tls.internal_rpc` (config.md §5.4; rpc.md §8.3, §8.4;
//! ruling M4c-Q22) and `tls.https` (ruling M5-Q14). No error or `Debug` output carries key material
//! (SEC-004): a file that does not parse is named by its path only.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{
    ClientSessionMemoryCache, ClientSessionStore, ResolvesClientCert, Resumption,
    Tls12ClientSessionValue, Tls13ClientSessionValue, WebPkiServerVerifier,
};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{
    ClientHello, ResolvesServerCert, ServerSessionMemoryCache, StoresServerSessions,
    WebPkiClientVerifier,
};
use rustls::sign::CertifiedKey;
use rustls::version::{TLS12, TLS13};
use rustls::{
    ClientConfig, DigitallySignedStruct, DistinguishedName, NamedGroup, RootCertStore,
    ServerConfig, SignatureScheme, SupportedProtocolVersion,
};

use crate::config::{Config, Tls, check_tls_min_version};
use crate::error::ConfigError;
use crate::live::Live;
use crate::{dir_files, read_bytes, refuse};

/// The server and client TLS configs of the RPC port. Clones share what [`RpcTls::replace`] changes.
#[derive(Clone)]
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
    /// `tls.internal_rpc.verify_server_hostname`.
    pub verify_server_hostname: bool,
    /// What `server` and `client` use.
    pub keys: Live<RpcKeys>,
}

impl RpcTls {
    /// `tls.internal_rpc.verify_incoming`.
    #[must_use]
    pub fn verify_incoming(&self) -> bool {
        self.keys.now().verify_incoming
    }

    /// Takes the certificate with its key, the CAs and `verify_incoming` of `new` for each handshake
    /// from now on (ruling M13-Q13). Connections that are there stay as they are, and no session goes
    /// on with what was before.
    pub fn replace(&self, new: &Self) {
        let new = new.keys.now();
        self.keys.set(RpcKeys {
            own: new.own.clone(),
            clients: Arc::clone(&new.clients),
            servers: Arc::clone(&new.servers),
            verify_incoming: new.verify_incoming,
            handshake_timeout: new.handshake_timeout,
            sessions: Sessions::after(new.handshake_timeout),
        });
    }
}

impl fmt::Debug for RpcTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcTls")
            .field("server_name", &self.server_name)
            .field("verify_incoming", &self.verify_incoming())
            .field("verify_server_hostname", &self.verify_server_hostname)
            .finish_non_exhaustive()
    }
}

/// Whether `c` is that of a client agent which checks the servers and has no certificate to show
/// (ruling M9-Q4).
#[must_use]
pub fn no_own_certificate(c: &Config) -> bool {
    shows_none(c.server, &c.tls.internal_rpc)
}

fn shows_none(server: bool, t: &Tls) -> bool {
    !server
        && t.verify_outgoing
        && !t.verify_incoming
        && t.cert_file.is_none()
        && t.key_file.is_none()
}

/// Whether [`rpc_tls`] gives one for an agent with `t` as its `tls.internal_rpc`.
pub(crate) fn has_rpc_tls(server: bool, t: &Tls) -> bool {
    (t.cert_file.is_some() && t.key_file.is_some()) || shows_none(server, t)
}

/// The RPC TLS configs of `c`, or `None` unless `tls.internal_rpc` (with
/// what it inherits) sets both `cert_file` and `key_file`, or [`no_own_certificate`]: then the
/// client shows none, and the server accepts nobody.
///
/// # Errors
/// Only one of `cert_file` and `key_file`, a `tls_min_version` other than
/// `TLSv1_0` to `TLSv1_3`, a file that cannot be read or holds no usable
/// PEM, no CA in `ca_file` or `ca_path`, or a certificate and key that do
/// not form a pair.
pub fn rpc_tls(c: &Config) -> Result<Option<RpcTls>, ConfigError> {
    let t = &c.tls.internal_rpc;
    if no_own_certificate(c) {
        return without_certificate(c).map(Some);
    }
    // ruling: M4c-Q45. Outgoing Raft TLS verifies the server even with
    // `verify_outgoing = false` (M4c-Q22): Raft runs only between unsu
    // servers (WIRE-005), so the CA is required.
    let Some(m) = material("tls.internal_rpc", t, Some("cert_file and key_file"))? else {
        return Ok(None);
    };
    // ruling: M4c-Q22. A Raft peer's certificate name is checked (rpc.md §8.3), so it is
    // asked for and verified when sent; a client without one is still accepted.
    let clients = m.clients(t.verify_incoming, t.verify_server_hostname)?;
    let own = CertifiedKey::from_der(m.chain, m.key, &m.provider);
    let own = own.map_err(|e| m.pair.invalid(&e))?;
    let servers = WebPkiServerVerifier::builder_with_provider(m.roots, Arc::clone(&m.provider));
    let servers = servers.build().map_err(|e| m.pair.invalid(&e))?;
    let invalid = |e: rustls::Error| m.pair.invalid(&e);
    with_keys(
        c,
        m.provider,
        m.versions,
        Some(own),
        clients,
        servers,
        invalid,
    )
    .map(Some)
}

/// The RPC TLS configs of `c` that use the keys given here until they are replaced.
fn with_keys(
    c: &Config,
    provider: Arc<CryptoProvider>,
    versions: &[&'static SupportedProtocolVersion],
    own: Option<CertifiedKey>,
    clients: Arc<dyn ClientCertVerifier>,
    servers: Arc<dyn ServerCertVerifier>,
    invalid: impl Fn(rustls::Error) -> ConfigError,
) -> Result<RpcTls, ConfigError> {
    let name = format!("server.{}.{}", c.datacenter, c.domain.trim_end_matches('.'));
    let server_name = ServerName::try_from(name.as_str())
        // unsu text
        .map_err(|_| ConfigError::Invalid(format!("RPC server name {name} is not a DNS name")))?
        .to_owned();
    let t = &c.tls.internal_rpc;
    let keys = Live::from(RpcKeys {
        own: own.map(Arc::new),
        clients,
        servers,
        verify_incoming: t.verify_incoming,
        handshake_timeout: c.limits.rpc_handshake_timeout,
        sessions: Sessions::after(Duration::ZERO),
    });
    let current = Arc::new(Current(keys.clone()));
    let mut server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(versions)
        .map_err(&invalid)?
        .with_client_cert_verifier(Arc::clone(&current) as _)
        .with_cert_resolver(Arc::clone(&current) as _);
    server.session_storage = Arc::clone(&current) as _;
    let mut client = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(&invalid)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::clone(&current) as _)
        .with_client_cert_resolver(Arc::clone(&current) as _);
    client.resumption = Resumption::store(current);
    Ok(RpcTls {
        server: Arc::new(server),
        client: Arc::new(client),
        server_name,
        verify_server_hostname: t.verify_server_hostname,
        keys,
    })
}

/// The RPC TLS configs of a client agent with [`no_own_certificate`].
fn without_certificate(c: &Config) -> Result<RpcTls, ConfigError> {
    const BLOCK: &str = "tls.internal_rpc";
    let t = &c.tls.internal_rpc;
    let versions = versions(BLOCK, t)?;
    let roots = Arc::new(roots(BLOCK, t, "verify_outgoing")?);
    let invalid = |e: &dyn fmt::Display| ConfigError::Invalid(format!("{BLOCK}: {e}")); // unsu text
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let servers = WebPkiServerVerifier::builder_with_provider(roots, Arc::clone(&provider));
    let servers = servers.build().map_err(|e| invalid(&e))?;
    let clients = WebPkiClientVerifier::no_client_auth();
    with_keys(c, provider, versions, None, clients, servers, |e| {
        invalid(&e)
    })
}

/// What a reload replaces in the TLS of the RPC port.
pub struct RpcKeys {
    /// `None` with [`no_own_certificate`].
    own: Option<Arc<CertifiedKey>>,
    clients: Arc<dyn ClientCertVerifier>,
    servers: Arc<dyn ServerCertVerifier>,
    verify_incoming: bool,
    /// `limits.rpc_handshake_timeout`.
    handshake_timeout: Duration,
    sessions: Sessions,
}

/// The sessions of these keys: one that goes on shows no certificate again, so they end with the keys.
struct Sessions {
    server: Arc<ServerSessionMemoryCache>,
    client: ClientSessionMemoryCache,
    /// Before it a session can be that of a handshake which began with the keys before, and is not
    /// kept.
    from: Instant,
}

impl Sessions {
    /// As many as rustls keeps without this.
    const KEPT: usize = 256;

    fn after(time: Duration) -> Self {
        let now = Instant::now();
        Self {
            server: ServerSessionMemoryCache::new(Self::KEPT),
            client: ClientSessionMemoryCache::new(Self::KEPT),
            from: now.checked_add(time).unwrap_or(now),
        }
    }

    fn keep(&self) -> bool {
        Instant::now() >= self.from
    }
}

/// Asks for the keys of now at each step of a handshake, as kiyome-rpc takes the configs only once. A
/// handshake across a replacement ends by the old or the new ones, or not at all.
struct Current(Live<RpcKeys>);

impl fmt::Debug for Current {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the keys of the RPC port")
    }
}

impl ResolvesServerCert for Current {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.0.now().own.clone()
    }
}

impl ResolvesClientCert for Current {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        self.0.now().own.clone()
    }

    fn has_certs(&self) -> bool {
        self.0.now().own.is_some()
    }
}

impl ClientCertVerifier for Current {
    fn offer_client_auth(&self) -> bool {
        self.0.now().clients.offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        self.0.now().clients.client_auth_mandatory()
    }

    /// None: a client then shows the certificate it has (RFC 5246 §7.4.4, RFC 8446 §4.2.4).
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let clients = &self.0.now().clients;
        clients.verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let clients = &self.0.now().clients;
        clients.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let clients = &self.0.now().clients;
        clients.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.now().clients.supported_verify_schemes()
    }
}

impl ServerCertVerifier for Current {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let servers = &self.0.now().servers;
        servers.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let servers = &self.0.now().servers;
        servers.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let servers = &self.0.now().servers;
        servers.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.now().servers.supported_verify_schemes()
    }
}

impl StoresServerSessions for Current {
    fn put(&self, key: Vec<u8>, value: Vec<u8>) -> bool {
        let sessions = &self.0.now().sessions;
        sessions.keep() && sessions.server.put(key, value)
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.0.now().sessions.server.get(key)
    }

    fn take(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.0.now().sessions.server.take(key)
    }

    fn can_cache(&self) -> bool {
        self.0.now().sessions.keep()
    }
}

impl ClientSessionStore for Current {
    fn set_kx_hint(&self, server_name: ServerName<'static>, group: NamedGroup) {
        self.0.now().sessions.client.set_kx_hint(server_name, group);
    }

    fn kx_hint(&self, server_name: &ServerName<'_>) -> Option<NamedGroup> {
        self.0.now().sessions.client.kx_hint(server_name)
    }

    fn set_tls12_session(&self, server_name: ServerName<'static>, value: Tls12ClientSessionValue) {
        let sessions = &self.0.now().sessions;
        if sessions.keep() {
            sessions.client.set_tls12_session(server_name, value);
        }
    }

    fn tls12_session(&self, server_name: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
        self.0.now().sessions.client.tls12_session(server_name)
    }

    fn remove_tls12_session(&self, server_name: &ServerName<'static>) {
        self.0
            .now()
            .sessions
            .client
            .remove_tls12_session(server_name);
    }

    fn insert_tls13_ticket(
        &self,
        server_name: ServerName<'static>,
        value: Tls13ClientSessionValue,
    ) {
        let sessions = &self.0.now().sessions;
        if sessions.keep() {
            sessions.client.insert_tls13_ticket(server_name, value);
        }
    }

    fn take_tls13_ticket(
        &self,
        server_name: &ServerName<'static>,
    ) -> Option<Tls13ClientSessionValue> {
        self.0.now().sessions.client.take_tls13_ticket(server_name)
    }
}

/// The TLS config of the HTTPS listeners of `c`, or `None` when `ports.https` is 0 or below
/// (ruling M5-Q14).
///
/// # Errors
/// No `cert_file` or `key_file`, or a problem with `tls.https` as for [`rpc_tls`]; a CA is
/// needed, and read, only with `verify_incoming`.
pub fn https_tls(c: &Config) -> Result<Option<Arc<ServerConfig>>, ConfigError> {
    if c.ports.https <= 0 {
        return Ok(None);
    }
    let t = &c.tls.https;
    let ca_for = t.verify_incoming.then_some("verify_incoming");
    let Some(m) = material("tls.https", t, ca_for)? else {
        return Err(no_https_pair());
    };
    let clients = m.clients(t.verify_incoming, false)?;
    let mut server = ServerConfig::builder_with_provider(m.provider)
        .with_protocol_versions(m.versions)
        .map_err(|e| m.pair.invalid(&e))?
        .with_client_cert_verifier(clients)
        .with_single_cert(m.chain, m.key)
        .map_err(|e| m.pair.invalid(&e))?;
    server.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Some(Arc::new(server)))
}

/// Refuses the HTTPS port without `cert_file` and `key_file`, and one of the two alone for the RPC
/// port, before a file is read.
pub(crate) fn check_pairs(c: &Config) -> Result<(), ConfigError> {
    if c.ports.https > 0 && pair("tls.https", &c.tls.https)?.is_none() {
        return Err(no_https_pair());
    }
    pair("tls.internal_rpc", &c.tls.internal_rpc).map(drop)
}

fn no_https_pair() -> ConfigError {
    // unsu text
    ConfigError::Invalid(
        "tls.https: cert_file and key_file must be set when ports.https is above 0, or ports.https to -1".to_owned(),
    )
}

/// What checks use of the agent's TLS.
#[derive(Default)]
pub struct ChecksTls {
    /// The CAs; none are those of the system.
    pub ca: Vec<CertificateDer<'static>>,
    /// The certificate with its chain, and its key.
    pub own: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
}

/// The files of `tls.defaults` for checks: nothing without `enable_agent_tls_for_checks` (checks.md §4;
/// ruling M11-Q16).
///
/// # Errors
/// Only one of `cert_file` and `key_file`, a file that cannot be read or holds no usable PEM, or no
/// certificate in `ca_path`: checks would trust the CAs of the system then.
pub fn checks_tls(c: &Config) -> Result<ChecksTls, ConfigError> {
    if !c.enable_agent_tls_for_checks {
        return Ok(ChecksTls::default());
    }
    let t = &c.tls.defaults;
    let own = match pair("tls.defaults", t)? {
        Some(pair) => Some((certs(pair.cert_file)?, private_key(pair.key_file)?)),
        None => None,
    };
    let ca: Vec<_> = ca(t)?.into_iter().flat_map(|(_, ders)| ders).collect();
    // `certs` has refused such a `ca_file`, which counts first.
    if let (true, Some(path)) = (ca.is_empty(), &t.ca_path) {
        return Err(refuse(path, NO_CERT.to_owned()));
    }
    Ok(ChecksTls { ca, own })
}

const FROM_1_3: &[&SupportedProtocolVersion] = &[&TLS13];
// `TLS12` needs rustls' `tls12`.
const FROM_1_2: &[&SupportedProtocolVersion] = &[&TLS13, &TLS12];

/// What the files and `tls_min_version` of a TLS block give.
struct Material<'a> {
    pair: Pair<'a>,
    provider: Arc<CryptoProvider>,
    versions: &'static [&'static SupportedProtocolVersion],
    /// Empty when no CA was asked for.
    roots: Arc<RootCertStore>,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

/// Where a certificate and its key come from.
struct Pair<'a> {
    block: &'a str,
    cert_file: &'a Path,
    key_file: &'a Path,
}

impl Pair<'_> {
    fn invalid(&self, e: &dyn fmt::Display) -> ConfigError {
        // unsu text
        ConfigError::Invalid(format!(
            "{}: {} and {}: {e}",
            self.block,
            self.cert_file.display(),
            self.key_file.display()
        ))
    }
}

impl Material<'_> {
    /// Demands a client certificate of the CA when `required`, and takes a client without one, but
    /// verifies one that is sent, when only `asked`.
    fn clients(
        &self,
        required: bool,
        asked: bool,
    ) -> Result<Arc<dyn ClientCertVerifier>, ConfigError> {
        Ok(if required || asked {
            let client_certs = WebPkiClientVerifier::builder_with_provider(
                Arc::clone(&self.roots),
                Arc::clone(&self.provider),
            );
            let client_certs = if required {
                client_certs
            } else {
                client_certs.allow_unauthenticated()
            };
            client_certs.build().map_err(|e| self.pair.invalid(&e))?
        } else {
            WebPkiClientVerifier::no_client_auth()
        })
    }
}

/// `cert_file` and `key_file` of the TLS block `t`, which errors call `block`, or `None` when it
/// sets neither.
fn pair<'a>(block: &'a str, t: &'a Tls) -> Result<Option<Pair<'a>>, ConfigError> {
    match (&t.cert_file, &t.key_file) {
        (Some(cert_file), Some(key_file)) => Ok(Some(Pair {
            block,
            cert_file,
            key_file,
        })),
        (None, None) => Ok(None),
        // A half pair would otherwise mean plaintext without a word.
        // unsu text
        _ => Err(ConfigError::Invalid(format!(
            "{block}: cert_file and key_file must be set together"
        ))),
    }
}

/// The material of the TLS block `t`, which errors call `block`, or `None` when it sets neither
/// `cert_file` nor `key_file`. `ca_for` names the keys that need a CA; without them none is read.
fn material<'a>(
    block: &'a str,
    t: &'a Tls,
    ca_for: Option<&str>,
) -> Result<Option<Material<'a>>, ConfigError> {
    let Some(pair) = pair(block, t)? else {
        return Ok(None);
    };
    let versions = versions(block, t)?;
    let roots = match ca_for {
        Some(keys) => roots(block, t, keys)?,
        None => RootCertStore::empty(),
    };
    let chain = certs(pair.cert_file)?;
    let key = private_key(pair.key_file)?;
    Ok(Some(Material {
        pair,
        provider: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        versions,
        roots: Arc::new(roots),
        chain,
        key,
    }))
}

/// The TLS versions of the block `t`, which errors call `block`.
fn versions(
    block: &str,
    t: &Tls,
) -> Result<&'static [&'static SupportedProtocolVersion], ConfigError> {
    // ruling: M4c-Q44, checked again: `Config` fields are public, so this one
    // may not have come from `load` (its warning was given there).
    check_tls_min_version(
        &format!("{block}.tls_min_version"),
        &t.tls_min_version,
        &mut Vec::new(),
    )?;
    // ruling: M4c-Q44. Other values were refused above; rustls has no
    // TLS 1.0 or 1.1, so those mean 1.2.
    Ok(if t.tls_min_version == "TLSv1_3" {
        FROM_1_3
    } else {
        FROM_1_2
    })
}

/// The CAs of the TLS block `t`, which errors call `block`; at least one, as `keys` need it.
fn roots(block: &str, t: &Tls, keys: &str) -> Result<RootCertStore, ConfigError> {
    let mut roots = RootCertStore::empty();
    for (file, ders) in ca(t)? {
        for der in ders {
            roots
                .add(der)
                // unsu text
                .map_err(|e| refuse(&file, format!("invalid CA certificate: {e}")))?;
        }
    }
    if roots.is_empty() {
        // unsu text
        return Err(ConfigError::Invalid(format!(
            "{block}: ca_file or ca_path must be set with {keys}"
        )));
    }
    Ok(roots)
}

/// The CA certificates of `t`, by file; perhaps none.
fn ca(t: &Tls) -> Result<Vec<(PathBuf, Vec<CertificateDer<'static>>)>, ConfigError> {
    // ruling: M4c-Q46. The effective `ca_file` wins over `ca_path`; the
    // two are never combined, so the trust store is never widened.
    if let Some(ca_file) = &t.ca_file {
        return Ok(vec![(ca_file.clone(), certs(ca_file)?)]);
    }
    let mut ca = Vec::new();
    if let Some(ca_path) = &t.ca_path {
        for file in dir_files(ca_path)? {
            let found = pem_certs(&file)?;
            ca.push((file, found));
        }
    }
    Ok(ca)
}

fn private_key(path: &Path) -> Result<PrivateKeyDer<'static>, ConfigError> {
    let bytes = read_bytes(path)?;
    // The PEM error can quote the file, so only the path is reported.
    // unsu text
    PrivateKeyDer::from_pem_slice(&bytes)
        .map_err(|_| refuse(path, "no valid PEM private key".to_owned()))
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
