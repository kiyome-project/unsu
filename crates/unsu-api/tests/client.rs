//! [`Client`] against a server on loopback that answers by script and counts the requests.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "tests"
)]

mod support;

use std::io::Write as _;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use support::{Act, Seen, Server, answer, ok, tunnel};
use tokio::io::AsyncReadExt as _;
use unsu_api::{Client, Error, KvDelete, KvPut, Query, Secret, Settings};

fn at(address: &impl ToString) -> Settings {
    Settings {
        address: address.to_string(),
        ..Settings::default()
    }
}

fn client(server: &Server) -> Client {
    Client::new(at(&server.addr)).expect("a client")
}

async fn put(client: &Client) -> Result<bool, Error> {
    let value = b"value-to-hide".to_vec();
    client.kv_put("k", value, KvPut::default()).await
}

/// The text of [`Error::Lost`].
#[track_caller]
fn lost<T: std::fmt::Debug>(got: Result<T, Error>) -> String {
    match got {
        Err(e @ Error::Lost(_)) => {
            assert!(e.may_have_been_done());
            e.to_string()
        }
        other => panic!("not lost: {other:?}"),
    }
}

/// The text of [`Error::Connect`].
#[track_caller]
fn unsent<T: std::fmt::Debug>(got: Result<T, Error>) -> String {
    match got {
        Err(e @ Error::Connect(_)) => {
            assert!(!e.may_have_been_done());
            e.to_string()
        }
        other => panic!("not a failed connection: {other:?}"),
    }
}

/// An address on which nobody listens, also no other test as long as the socket is there.
fn nobody() -> (tokio::net::TcpSocket, String) {
    let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
    let any = "127.0.0.1:0".parse().expect("an address");
    socket.bind(any).expect("a port");
    let address = socket.local_addr().expect("its address").to_string();
    (socket, address)
}

// req: CLI-002 (cli.md §4.1; rulings M7-Q12 and M7-Q14)
#[tokio::test]
async fn a_lost_answer_is_not_a_refusal() {
    // closed before the header
    let server = Server::start(|_, _| Act::Close(Vec::new()));
    let text = lost(put(&client(&server)).await);
    assert_eq!(text, format!("Put \"http://{}/v1/kv/k\": EOF", server.addr));
    assert_eq!(server.lines(), ["PUT /v1/kv/k"]);

    // in the middle of the header, and of the body
    for (part, want) in [
        ("HTTP/1.1 200 OK\r\nX-Con", "EOF"),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\ntr",
            "unexpected EOF",
        ),
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\ntr\r\n",
            "unexpected EOF",
        ),
    ] {
        let server = Server::start(move |_, _| Act::Close(part.into()));
        let text = lost(put(&client(&server)).await);
        assert!(text.ends_with(&format!(": {want}")), "{text}");
        assert_eq!(server.seen().len(), 1);
    }

    // a port nobody listens on
    let (_held, address) = nobody();
    let text = unsent(put(&Client::new(at(&address)).expect("a client")).await);
    assert_eq!(
        text,
        format!(
            "Put \"http://{address}/v1/kv/k\": dial tcp {address}: connect: connection refused"
        )
    );
    let c = Client::new(at(&address)).expect("a client");
    let any = Query::default();
    let deleted = c.kv_delete("k", KvDelete::default()).await;
    for (text, want) in [
        (unsent(c.kv_get("k", &any).await), "Get \"http"),
        (unsent(deleted), "Delete \"http"),
        (
            unsent(c.raft_transfer_leader(None, None).await),
            "Post \"http",
        ),
    ] {
        assert!(text.starts_with(want), "{text}");
    }
}

/// Ends once `server` has a request.
async fn asked(server: &Server) {
    while server.seen().is_empty() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Runs `call` until `last` ends, after which nothing arrives any more, then lets the time jump:
/// `call` has to end at `quiet`, less what it had waited before and up to a second more. What is
/// still on its way in a socket then comes late, as the time does not wait for it.
async fn silence<T: std::fmt::Debug>(
    last: impl Future<Output = ()>,
    quiet: Duration,
    call: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    tokio::pin!(call);
    tokio::select! {
        got = &mut call => panic!("too early: {got:?}"),
        () = last => {}
    }
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let got = call.await;
    let took = start.elapsed();
    assert!(took <= quiet + Duration::from_secs(1), "{took:?}");
    assert!(took + Duration::from_secs(10) > quiet, "{took:?}");
    tokio::time::resume();
    got
}

// req: CLI-002 (ruling M7-Q14)
#[tokio::test]
async fn silence_ends() {
    let server = || Server::start(|_, _| Act::Hold);
    let any = Query::default();
    let seconds = Duration::from_secs;
    let s = server();
    let text = lost(silence(asked(&s), seconds(60), put(&client(&s))).await);
    assert!(text.ends_with(": no answer in time"), "{text}");
    assert_eq!(s.seen().len(), 1);

    let s = server();
    let query = Query {
        wait: Some((5, seconds(100))),
        ..Query::default()
    };
    lost(silence(asked(&s), seconds(137), client(&s).kv_get("k", &query)).await);
    assert_eq!(s.lines(), ["GET /v1/kv/k?index=5&wait=100000ms"]);

    let s = server();
    let c = client(&s);
    let save = c.snapshot_save(&any, tokio::io::sink());
    let text = lost(silence(asked(&s), seconds(900), save).await);
    assert!(
        text.ends_with("/v1/snapshot\": no byte for 900 s"),
        "{text}"
    );

    // It counts from the last byte.
    let begun =
        "HTTP/1.1 200 OK\r\nX-Consul-Index: 7\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n";
    let s = Server::start(move |_, _| Act::Keep(begun.into()));
    let c = client(&s);
    let (to, mut got) = tokio::io::duplex(8);
    let save = c.snapshot_save(&any, to);
    let byte = async { assert_eq!(got.read_u8().await.expect("a byte"), b'a') };
    let e = silence(byte, seconds(900), save).await.expect_err("silent");
    assert!(matches!(e, Error::File(_)), "{e:?}");

    let s = server();
    let mut file = tempfile::tempfile().expect("a file");
    file.write_all(b"archive").expect("written");
    let c = client(&s);
    let restore = c.snapshot_restore(file, 7, &any);
    let text = lost(silence(asked(&s), seconds(900), restore).await);
    assert!(text.starts_with("Put \"http://"), "{text}");
    assert_eq!(s.seen()[0].body, b"archive");
}

// req: CLI-002 (ruling M7-Q12): no write is sent twice, by reqwest or hyper either.
#[tokio::test]
async fn no_connection_is_used_again() {
    // Even if the server would keep it: one that is used again may be closed just then.
    let server = Server::start(|_, _| Act::Keep(ok("true")));
    let c = client(&server);
    for _ in 0..3 {
        assert!(put(&c).await.expect("written"));
    }
    let connections: Vec<_> = server.seen().iter().map(|s| s.connection).collect();
    assert_eq!(connections, [0, 1, 2]);
    // The server closes first, so a long import does not use up the ports of the client.
    assert!(server.seen()[0].head.contains("connection: close"));

    // It takes the request and closes: that one may have been done.
    let server = Server::start(|_, _| Act::Close(Vec::new()));
    lost(put(&client(&server)).await);
    assert_eq!(server.seen().len(), 1);

    // An answer that asks for a repeat.
    for status in [408, 425, 429, 503] {
        let server = Server::start(move |_, _| Act::Close(answer(status, "", b"again")));
        let got = put(&client(&server)).await.expect_err("refused");
        assert!(matches!(got, Error::Status { .. }), "{got:?}");
        assert_eq!(server.seen().len(), 1, "{status}");
    }
}

// req: CLI-002 (`fixtures/cli/more/f8-keys.txt`; ruling M7-Q18)
#[tokio::test]
async fn keys_arrive_as_typed() {
    let server = Server::answering(ok("true"));
    let c = client(&server);
    for (key, path) in [
        ("a b", "a%20b"),
        ("a%2Fb", "a%252Fb"),
        ("a?b#c", "a%3Fb%23c"),
        ("ä", "%C3%A4"),
        ("a+b", "a%2Bb"),
        ("%2e%2e", "%252e%252e"),
        ("a\\..\\b", "a%5C..%5Cb"),
        ("..a/b../...", "..a/b../..."),
        ("a\nb", "a%0Ab"),
        ("trail/", "trail/"),
        ("~a!$@&=:;,", "~a%21%24%40%26%3D%3A%3B%2C"),
    ] {
        assert!(c.kv_put(key, vec![], KvPut::default()).await.expect(key));
        let line = server.lines().pop().expect("a request");
        assert_eq!(line, format!("PUT /v1/kv/{path}"));
    }
    let before = server.seen().len();
    for key in ["/lead", "/", "//lead"] {
        let got = c.kv_put(key, vec![], KvPut::default()).await;
        let want = format!("Invalid key. Key must not begin with a '/': {key}");
        assert_eq!(got.expect_err(key).to_string(), want);
    }
    for key in ["a//b", "a//", "a/./b", "a/../b", ".", "..", "a/..", "../"] {
        let got = c.kv_put(key, vec![], KvPut::default()).await;
        assert!(matches!(got, Err(Error::Settings(_))), "{key}: {got:?}");
        let got = c.kv_get(key, &Query::default()).await;
        assert!(matches!(got, Err(Error::Settings(_))), "{key}: {got:?}");
        let got = c.kv_delete(key, KvDelete::default()).await;
        assert!(matches!(got, Err(Error::Settings(_))), "{key}: {got:?}");
    }
    assert!(c.kv_get("//lead", &Query::default()).await.is_err());
    assert_eq!(server.seen().len(), before);

    // `get` and `delete` cut one slash.
    assert!(
        c.kv_delete("/lead", KvDelete::default())
            .await
            .expect("deleted")
    );
    assert_eq!(server.lines().pop().as_deref(), Some("DELETE /v1/kv/lead"));
}

// req: CLI-002 (ruling M7-Q13)
#[tokio::test]
async fn a_redirect_is_an_error() {
    let other = Server::answering(ok("true"));
    let to = format!("Location: http://user:pass@{}/v1/kv/x\r\n", other.addr);
    for status in [301, 302, 303, 307, 308] {
        let to = to.clone();
        let server = Server::start(move |_, _| Act::Keep(answer(status, &to, b"<a>")));
        let c = Client::new(Settings {
            token: Some(Secret::new("token-to-hide")),
            ..at(&server.addr)
        });
        let e = put(&c.expect("a client")).await.expect_err("a redirect");
        assert_eq!(
            e.to_string(),
            format!(
                "Unexpected response code: {status} (a redirect to http://{}/v1/kv/x, not followed)",
                other.addr
            )
        );
        assert_eq!(server.seen().len(), 1);
    }
    assert_eq!(other.seen().len(), 0);

    // cli.md §3.5: without a `Location`; a relative one
    let server = Server::start(|_, n| {
        let to = ["", "Location: /v1/kv/a%1Bb\r\n"][n];
        Act::Keep(answer(307, to, b"x"))
    });
    let c = client(&server);
    let texts = [
        put(&c).await.expect_err("307").to_string(),
        put(&c).await.expect_err("307").to_string(),
    ];
    assert_eq!(texts[0], "Unexpected response code: 307 (x)");
    assert!(texts[1].contains("/v1/kv/a%1Bb, not"), "{}", texts[1]);
}

// req: CLI-002 (ruling M7-Q14)
#[tokio::test]
async fn an_error_body_is_cut_and_escaped() {
    let server = Server::start(|_, n| {
        let body = match n {
            0 => "x".repeat(1 << 20),
            1 => "a\u{1b}[2Jb\nc\n \n".to_owned(),
            2 => "ä".repeat(4096),
            _ => "you sent token-to-hide, password-to-hide, dTpwYXNzd29yZC10by1oaWRl".to_owned(),
        };
        Act::Keep(answer(500, "", body.as_bytes()))
    });
    let c = Client::new(Settings {
        token: Some(Secret::new("token-to-hide")),
        auth: Some(Secret::new("u:password-to-hide")),
        ..at(&server.addr)
    });
    let c = c.expect("a client");
    let mut bodies = Vec::new();
    for _ in 0..4 {
        match put(&c).await {
            Err(Error::Status {
                code: 500, body, ..
            }) => bodies.push(body),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(bodies[0], "x".repeat(4096));
    assert_eq!(bodies[1], "a\\x1b[2Jb\\nc");
    assert_eq!(bodies[2], "ä".repeat(2048));
    assert_eq!(bodies[3], "you sent <redacted>, <redacted>, <redacted>");

    // What came of a body that is cut.
    let half = "HTTP/1.1 403 X\r\nContent-Length: 99\r\n\r\nPermission denied";
    let server = Server::start(move |_, _| Act::Close(half.into()));
    let e = put(&client(&server)).await.expect_err("403");
    assert_eq!(
        e.to_string(),
        "Unexpected response code: 403 (Permission denied)"
    );
}

// req: CLI-002, SEC-004 (cli.md §3.3)
#[tokio::test]
async fn token_and_password_travel_in_headers_only() {
    let server = Server::answering(ok("true"));
    for (token, auth, want) in [
        (None, None, (None, None)),
        (Some(""), Some(""), (None, None)),
        (Some("t"), None, (Some("t"), None)),
        (None, Some("user:pass"), (None, Some("Basic dXNlcjpwYXNz"))),
        (None, Some("user"), (None, Some("Basic dXNlcjo="))),
        (None, Some(":"), (None, Some("Basic Og=="))),
        (
            Some("t"),
            Some("user:pa:ss"),
            (Some("t"), Some("Basic dXNlcjpwYTpzcw==")),
        ),
    ] {
        let c = Client::new(Settings {
            token: token.map(Secret::new),
            auth: auth.map(Secret::new),
            ..at(&server.addr)
        })
        .expect("a client");
        assert!(put(&c).await.expect("written"));
        let seen = server.seen().pop().expect("a request");
        let got = (seen.header("x-consul-token"), seen.header("authorization"));
        assert_eq!(got, want);
        assert_eq!(seen.line, "PUT /v1/kv/k");
        let shown = format!("{c:?}");
        assert_eq!(
            shown,
            format!("Client {{ address: \"http://{}/\", .. }}", server.addr)
        );
    }
    let bad = Client::new(Settings {
        token: Some(Secret::new("token-to\nhide")),
        ..at(&"127.0.0.1:1")
    });
    let e = bad.expect_err("a newline");
    assert_eq!(
        e.to_string(),
        "the token holds a character that cannot be sent"
    );
}

// req: CLI-002 (cli.md §3.3)
#[tokio::test]
async fn a_path_before_v1_is_kept() {
    let server = Server::answering(ok("true"));
    for (path, want) in [
        ("", "PUT /v1/kv/k"),
        ("/", "PUT /v1/kv/k"),
        ("/base", "PUT /base/v1/kv/k"),
        ("/base/", "PUT /base/v1/kv/k"),
        ("/a%20b/c", "PUT /a%20b/c/v1/kv/k"),
    ] {
        let c = Client::new(at(&format!("http://{}{path}", server.addr)));
        assert!(put(&c.expect("a client")).await.expect("written"));
        assert_eq!(server.lines().pop().as_deref(), Some(want));
    }
}

// req: CLI-002 (cli.md §3.3)
#[tokio::test]
async fn a_unix_socket() {
    use std::os::unix::net::UnixListener;
    let dir = tempfile::tempdir().expect("a directory");
    let path = dir.path().join("a@b.sock");
    let address = format!("unix://{}", path.display());
    let c = Client::new(at(&address)).expect("a client");
    assert_eq!(
        unsent(put(&c).await),
        format!(
            "Put \"http://localhost/v1/kv/k\": dial unix {}: connect: no such file or directory",
            path.display()
        )
    );
    let listener = UnixListener::bind(&path).expect("a socket");
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("a connection");
        let seen = support::request(&mut stream, 0).expect("a request");
        stream.write_all(&ok("true")).expect("written");
        seen
    });
    assert!(put(&c).await.expect("written"));
    assert_eq!(server.join().expect("no panic").line, "PUT /v1/kv/k");
}

// req: CLI-002, SEC-004: the text of the JSON reader shows what it read.
#[tokio::test]
async fn an_answer_that_is_no_json() {
    for body in [
        "",
        "<html>",
        "null",
        "\"value-to-hide\"",
        "[{\"Key\":\"k\",\"Value\":7}]",
        "[{\"Key\":\"k\",\"Value\":\"value-to-hide!\"}]",
        "[{\"Key\":\"k\",\"Flags\":\"value-to-hide\"}]",
    ] {
        let server = Server::answering(ok(body));
        let c = client(&server);
        let mut errors = vec![put(&c).await.expect_err(body)];
        if body != "null" {
            errors.push(c.kv_get("k", &Query::default()).await.expect_err(body));
        }
        for e in errors {
            assert!(matches!(e, Error::Decode(_)), "{e:?}");
            assert!(e.may_have_been_done());
            assert!(e.to_string().contains("not the JSON expected here"), "{e}");
            assert!(!format!("{e:?}").contains("hide"), "{e:?}");
        }
    }
}

mod tls {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::server::WebPkiClientVerifier;
    use rustls::{RootCertStore, ServerConfig};

    use super::*;

    struct Ca(CertifiedIssuer<'static, KeyPair>);

    impl Ca {
        fn new(name: &str) -> Self {
            let mut params = CertificateParams::new(Vec::new()).expect("parameters");
            params.distinguished_name.push(DnType::CommonName, name);
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            let key = KeyPair::generate().expect("a key");
            Self(CertifiedIssuer::self_signed(params, key).expect("a CA"))
        }

        /// Certificate and key for `names`.
        fn issue(&self, names: &[&str]) -> (rcgen::Certificate, KeyPair) {
            let names: Vec<_> = names.iter().map(ToString::to_string).collect();
            let key = KeyPair::generate().expect("a key");
            let params = CertificateParams::new(names).expect("parameters");
            (params.signed_by(&key, &self.0).expect("a certificate"), key)
        }

        fn server(&self, names: &[&str], clients: Option<&Ca>) -> Arc<ServerConfig> {
            let (cert, key) = self.issue(names);
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_safe_default_protocol_versions()
                .expect("versions");
            let builder = match clients {
                None => builder.with_no_client_auth(),
                Some(ca) => {
                    let mut roots = RootCertStore::empty();
                    roots.add(ca.0.der().clone()).expect("a root");
                    let verifier =
                        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
                    builder.with_client_cert_verifier(verifier.build().expect("a verifier"))
                }
            };
            let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(key.serialize_der()));
            let config = builder.with_single_cert(vec![cert.der().clone()], key);
            Arc::new(config.expect("a configuration"))
        }
    }

    fn write(dir: &tempfile::TempDir, name: &str, text: &str) -> std::path::PathBuf {
        let path = dir.path().join(name);
        std::fs::write(&path, text).expect("written");
        path
    }

    fn https(server: &Server) -> Settings {
        at(&format!("https://{}", server.addr))
    }

    async fn ask(s: Settings) -> Result<bool, Error> {
        put(&Client::new(s)?).await
    }

    // req: CLI-002 (cli.md §3.4 and §4.1; `fixtures/cli/more/f4-tls.txt`)
    #[tokio::test]
    async fn who_the_server_is() {
        let (ca, other) = (Ca::new("a"), Ca::new("b"));
        let dir = tempfile::tempdir().expect("a directory");
        let right = write(&dir, "ca.pem", &ca.0.pem());
        let wrong = write(&dir, "other.pem", &other.0.pem());
        let roots = tempfile::tempdir().expect("a directory");
        write(&roots, "a.pem", &other.0.pem());
        write(&roots, "b.pem", &ca.0.pem());
        write(&roots, "README", "no certificate");
        std::fs::create_dir(roots.path().join("sub")).expect("a directory");
        let empty = tempfile::tempdir().expect("a directory");
        let config = ca.server(&["127.0.0.1", "server.dc1.consul"], None);
        let server = Server::tls(config, |_, _| Act::Keep(ok("true")));
        let with = |f: &dyn Fn(&mut Settings)| {
            let mut s = https(&server);
            f(&mut s);
            s
        };

        // What passes. A CA for `http` is read and not used.
        let good = [
            with(&|s| s.ca_file = Some(right.clone())),
            with(&|s| s.ca_path = Some(roots.path().into())),
            with(&|s| s.verify = false),
            with(&|s| {
                s.address = server.addr.to_string();
                s.ssl = true;
                s.ca_file = Some(right.clone());
            }),
            with(&|s| {
                s.ca_file = Some(right.clone());
                s.server_name = Some("server.dc1.consul".to_owned());
            }),
            with(&|s| {
                s.ca_file = Some(right.clone());
                s.server_name = Some(String::new());
            }),
        ];
        let count = good.len();
        for s in good {
            let shown = format!("{s:?}");
            assert!(ask(s).await.unwrap_or_else(|e| panic!("{shown}: {e}")));
        }
        let seen = server.seen();
        assert_eq!(seen.len(), count);
        for s in seen {
            assert_eq!(s.header("host"), Some(server.addr.to_string().as_str()));
        }

        // What does not. Nothing was sent then.
        let start = format!("Put \"https://{}/v1/kv/k\": ", server.addr);
        let unknown = "tls: failed to verify certificate: \
                       x509: certificate signed by unknown authority";
        for (s, want) in [
            // the certificates of the system
            (with(&|_| {}), unknown),
            (with(&|s| s.ca_file = Some(wrong.clone())), unknown),
            (with(&|s| s.ca_path = Some(empty.path().into())), unknown),
            (
                // the file wins
                with(&|s| {
                    s.ca_file = Some(wrong.clone());
                    s.ca_path = Some(roots.path().into());
                }),
                unknown,
            ),
            (
                with(&|s| {
                    s.ca_file = Some(right.clone());
                    s.server_name = Some("x.test".to_owned());
                }),
                "tls: failed to verify certificate: ",
            ),
        ] {
            let text = unsent(ask(s).await);
            assert!(text.starts_with(&format!("{start}{want}")), "{text}");
        }
        assert_eq!(server.seen().len(), count);
    }

    // req: CLI-002 (cli.md §3.4; `fixtures/cli/more/f4-tls.txt`)
    #[tokio::test]
    async fn who_the_client_is() {
        let ca = Ca::new("a");
        let dir = tempfile::tempdir().expect("a directory");
        let ca_file = write(&dir, "ca.pem", &ca.0.pem());
        let config = ca.server(&["127.0.0.1"], Some(&ca));
        let server = Server::tls(config, |_, _| Act::Keep(ok("true")));
        let show = |ca: &Ca| {
            let (cert, key) = ca.issue(&["client"]);
            Settings {
                ca_file: Some(ca_file.clone()),
                client_cert: Some(write(&dir, "cert.pem", &cert.pem())),
                client_key: Some(write(&dir, "key.pem", &key.serialize_pem())),
                ..https(&server)
            }
        };
        assert!(ask(show(&ca)).await.expect("written"));

        // The client has sent its request when the server refuses it: nobody has read it.
        let nobody = Settings {
            ca_file: Some(ca_file.clone()),
            ..https(&server)
        };
        // Of the two others, one says that it is the right one.
        for s in [nobody, show(&Ca::new("a")), show(&Ca::new("b"))] {
            match ask(s).await {
                Err(Error::Connect(text)) => assert!(text.contains(": tls: "), "{text}"),
                // The system may drop the alert behind a reset. Then nobody knows.
                Err(Error::Lost(text)) => assert!(text.contains("reset"), "{text}"),
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(server.seen().len(), 1);
    }

    // req: CLI-002 (cli.md §4.1)
    #[tokio::test]
    async fn tls_meets_no_tls() {
        let plain = Server::start(|_, _| Act::Close(ok("true")));
        // It answers whatever comes, as a server does that takes the hello for a request.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
        let addr = listener.local_addr().expect("its address");
        thread::spawn(move || {
            for stream in listener.incoming() {
                let _ = stream.expect("a stream").write_all(&answer(400, "", b""));
            }
        });
        let s = Settings {
            verify: false,
            ..at(&format!("https://{addr}"))
        };
        let text = unsent(ask(s).await);
        assert!(
            text.ends_with(": http: server gave HTTP response to HTTPS client"),
            "{text}"
        );
        assert_eq!(plain.seen().len(), 0);
    }

    // req: CLI-002 (cli.md §3.4)
    #[test]
    fn files_that_cannot_be_used() {
        let dir = tempfile::tempdir().expect("a directory");
        let junk = write(&dir, "junk.pem", "junk");
        let broken = write(
            &dir,
            "broken.pem",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        );
        let none = dir.path().join("none");
        let (junk_, none_) = (junk.display(), none.display());
        // They are read for `http` too.
        let base = || at(&"127.0.0.1:1");
        for (s, want) in [
            (
                Settings {
                    ca_file: Some(none.clone()),
                    ..base()
                },
                format!("Error loading CA File: open {none_}: no such file or directory"),
            ),
            (
                Settings {
                    ca_file: Some(junk.clone()),
                    ..base()
                },
                format!("Error loading CA File: Couldn't parse PEM in: {junk_}"),
            ),
            (
                Settings {
                    ca_file: Some(broken),
                    ..base()
                },
                "TLS cannot be set up: ".to_owned(),
            ),
            (
                Settings {
                    ca_path: Some(none.clone()),
                    ..base()
                },
                format!("Error loading CA Path: open {none_}: no such file or directory"),
            ),
            (
                Settings {
                    client_cert: Some(junk.clone()),
                    ..base()
                },
                "both client cert and client key must be provided".to_owned(),
            ),
            (
                Settings {
                    client_key: Some(junk.clone()),
                    ..base()
                },
                "both client cert and client key must be provided".to_owned(),
            ),
            (
                Settings {
                    client_cert: Some(junk.clone()),
                    client_key: Some(none.clone()),
                    ..base()
                },
                format!("open {none_}: no such file or directory"),
            ),
            (
                Settings {
                    client_cert: Some(junk.clone()),
                    client_key: Some(junk.clone()),
                    ..base()
                },
                format!("no certificate with its key in: {junk_}, {junk_}"),
            ),
            (
                Settings {
                    server_name: Some("a b".to_owned()),
                    ..at(&"https://127.0.0.1:1")
                },
                "the TLS server name must be a host name: a b".to_owned(),
            ),
            (
                Settings {
                    server_name: Some("127.1".to_owned()),
                    ..at(&"https://127.0.0.1:1")
                },
                "the TLS server name must be a host name: 127.1".to_owned(),
            ),
        ] {
            let e = Client::new(s).expect_err(&want);
            assert!(matches!(e, Error::Settings(_)), "{e:?}");
            assert!(e.to_string().starts_with(&want), "{e}");
            assert!(!e.to_string().ends_with(": "), "{e}");
        }
    }

    // req: CLI-002 (cli.md §3.5)
    #[test]
    fn https_goes_through_a_tunnel() {
        let ca = Ca::new("a");
        let dir = tempfile::tempdir().expect("a directory");
        let file = write(&dir, "ca.pem", &ca.0.pem());
        let config = ca.server(&["192.0.2.1"], None);
        let server = Server::tls(config, |_, _| Act::Keep(ok("true")));
        let vars = |proxy: String| {
            vec![
                ("UNSU_TEST_ADDRESS", "https://192.0.2.1:8501".to_owned()),
                ("UNSU_TEST_CA", file.display().to_string()),
                ("HTTPS_PROXY", proxy),
            ]
        };
        let (proxy, seen) = tunnel(server.addr, 200);
        let got = child(&vars(format!("http://u:p@{proxy}")));
        assert_eq!(got, "Ok(true)");
        let seen = seen.lock().expect("no panic").clone();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].line, "CONNECT 192.0.2.1:8501");
        assert_eq!(seen[0].header("proxy-authorization"), Some("Basic dTpw"));
        assert_eq!(seen[0].header("x-consul-token"), None);
        let through = server.seen();
        assert_eq!(through.len(), 1);
        assert_eq!(through[0].header("x-consul-token"), Some("token-to-hide"));

        // A proxy that does not let it through: the agent got nothing.
        for status in [407, 502] {
            let (proxy, seen) = tunnel(server.addr, status);
            let got = child(&vars(proxy.to_string()));
            assert!(
                got.starts_with("unsent Put \"https://192.0.2.1:8501/v1/kv/k\": "),
                "{got}"
            );
            assert_eq!(seen.lock().expect("no panic").len(), 1);
        }
        assert_eq!(server.seen().len(), 1);

        let mut named = vars(proxy.to_string());
        named.push(("UNSU_TEST_NAME", "server.dc1.consul".to_owned()));
        assert_eq!(
            child(&named),
            "unsent a TLS server name cannot be used through a proxy: set NO_PROXY"
        );
    }
}

/// Runs [`the_child`] with these variables, as those of the proxies are the process's, and gives its
/// line.
fn child(vars: &[(&str, String)]) -> String {
    let mut cmd = Command::new(std::env::current_exe().expect("this test"));
    cmd.args(["--exact", "the_child", "--ignored", "--nocapture"]);
    for name in ["HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY"] {
        cmd.env_remove(name).env_remove(name.to_lowercase());
    }
    cmd.envs(vars.iter().map(|(n, v)| (*n, v.as_str())));
    let out = cmd.output().expect("it runs");
    let text = String::from_utf8(out.stdout).expect("UTF-8");
    assert!(!text.contains("to-hide"), "{text}");
    let line = text.lines().find_map(|l| l.split_once("got: "));
    line.unwrap_or_else(|| panic!("{text}")).1.to_owned()
}

// req: CLI-002: no test by itself, but the process that `child` starts
#[tokio::test]
#[ignore = "needs the variables that `child` sets"]
async fn the_child() {
    let var = |name| std::env::var(name).ok();
    let Some(address) = var("UNSU_TEST_ADDRESS") else {
        return;
    };
    let c = Client::new(Settings {
        token: Some(Secret::new("token-to-hide")),
        ca_file: var("UNSU_TEST_CA").map(Into::into),
        server_name: var("UNSU_TEST_NAME"),
        ..at(&address)
    });
    let got = match c {
        Ok(c) => put(&c).await,
        Err(e) => Err(e),
    };
    match got {
        Ok(done) => println!("got: Ok({done})"),
        Err(e) if e.may_have_been_done() => println!("got: lost {e}"),
        Err(e) => println!("got: unsent {e}"),
    }
}

// req: CLI-002 (cli.md §3.5; `fixtures/cli/more/f5-proxies.txt`)
#[test]
fn http_goes_through_a_proxy() {
    // An address for documentation: nothing answers there but the proxy.
    let agent = || ("UNSU_TEST_ADDRESS", "http://192.0.2.1:8500".to_owned());
    let proxy = Server::start(|seen: &Seen, _| {
        assert!(seen.line.contains("192.0.2.1"), "{seen:?}");
        Act::Close(ok("true"))
    });
    let via = |name, at: &dyn ToString| (name, at.to_string());
    assert_eq!(
        child(&[agent(), via("HTTP_PROXY", &proxy.addr)]),
        "Ok(true)"
    );
    assert_eq!(
        child(&[agent(), via("http_proxy", &proxy.addr)]),
        "Ok(true)"
    );
    let seen = proxy.seen();
    assert_eq!(seen.len(), 2);
    for s in seen {
        assert_eq!(s.line, "PUT http://192.0.2.1:8500/v1/kv/k");
        assert_eq!(s.header("x-consul-token"), Some("token-to-hide"));
    }

    // Never for loopback, whatever the variables say.
    let here = Server::answering(ok("true"));
    let loopback = || ("UNSU_TEST_ADDRESS", here.addr.to_string());
    let all = ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "ALL_PROXY"];
    for name in all {
        assert_eq!(child(&[loopback(), via(name, &proxy.addr)]), "Ok(true)");
    }
    assert_eq!(here.seen().len(), all.len());
    // A host without any CA certificate needs none for `http`.
    let none = |name| (name, "/nofile".to_owned());
    let got = child(&[loopback(), none("SSL_CERT_FILE"), none("SSL_CERT_DIR")]);
    assert_eq!(got, "Ok(true)");
    assert_eq!(proxy.seen().len(), 2);

    // The proxy is not there: nothing was sent.
    let (_held, nobody) = nobody();
    assert_eq!(
        child(&[agent(), via("HTTP_PROXY", &nobody)]),
        format!(
            "unsent Put \"http://192.0.2.1:8500/v1/kv/k\": \
             proxyconnect tcp: dial tcp {nobody}: connect: connection refused"
        )
    );
    // The dot at the end keeps the search list of the host out.
    let got = child(&[agent(), via("HTTP_PROXY", &"nosuch.invalid.:1")]);
    let want = "proxyconnect tcp: dial tcp: lookup nosuch.invalid.: ";
    assert!(got.starts_with("unsent ") && got.contains(want), "{got}");
    // It took the request and says nothing, or that the agent did not answer: who knows.
    for (reply, want) in [
        (
            Vec::new(),
            "lost Put \"http://192.0.2.1:8500/v1/kv/k\": EOF",
        ),
        (
            answer(504, "", b"token-to-hide"),
            "lost Unexpected response code: 504 (<redacted>)",
        ),
    ] {
        let proxy = Server::start(move |_, _| Act::Close(reply.clone()));
        assert_eq!(child(&[agent(), via("HTTP_PROXY", &proxy.addr)]), want);
        assert_eq!(proxy.seen().len(), 1);
    }
}

// req: CLI-002, SEC-004
#[test]
fn no_text_shows_the_credentials_of_a_proxy() {
    let agent = || ("UNSU_TEST_ADDRESS", "http://192.0.2.1:8500".to_owned());
    // The proxy sends back what it got, and the password as it is typed, encoded and decoded.
    for status in [407, 504, 307] {
        let proxy = Server::start(move |seen: &Seen, _| {
            let got = seen.header("proxy-authorization").expect("credentials");
            let text = format!("{got} p|ss%2Dto-hide p%7Css%2Dto-hide p|ss-to-hide");
            let to = format!("Location: http://x/{text}\r\n");
            Act::Close(answer(status, &to, text.as_bytes()))
        });
        let via = format!("http://us%65r:p|ss%2Dto-hide@{}", proxy.addr);
        let got = child(&[agent(), ("HTTP_PROXY", via)]);
        assert!(got.contains(&status.to_string()), "{got}");
        assert_eq!(got.matches("<redacted>").count(), 4, "{got}");
        assert_eq!(proxy.seen().len(), 1);

        // Without a password the name is the secret.
        let proxy = Server::start(move |seen: &Seen, _| {
            let got = seen.header("proxy-authorization").expect("credentials");
            Act::Close(answer(407, "", format!("{got} name-to-hide").as_bytes()))
        });
        let via = format!("http://name-to-hide@{}", proxy.addr);
        assert_eq!(
            child(&[agent(), ("HTTP_PROXY", via)]),
            "unsent Unexpected response code: 407 (Basic <redacted> <redacted>)"
        );
    }
    // `child` looks for the password in all that the process prints.
    let (_held, nobody) = nobody();
    for (via, want) in [
        (
            format!("http://user:pass-to-hide@{nobody}"),
            "connection refused",
        ),
        (
            "http://user:pass-to-hide@p:x".to_owned(),
            "HTTP_PROXY is not the address of an HTTP proxy",
        ),
        (
            "http://user:pass/to-hide@p:1".to_owned(),
            "HTTP_PROXY is not the address of an HTTP proxy",
        ),
    ] {
        let got = child(&[agent(), ("HTTP_PROXY", via)]);
        assert!(got.starts_with("unsent ") && got.contains(want), "{got}");
    }
}

// req: CLI-002 (ruling M7-Q14)
#[tokio::test]
async fn a_slow_answer_may_take_its_time() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    // In the runtime of the test, whose time jumps.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
    let listener = listener.expect("a port");
    let c = Client::new(at(&listener.local_addr().expect("its address"))).expect("a client");
    tokio::spawn(async move {
        for last in ["\"]", ""] {
            let (mut stream, _) = listener.accept().await.expect("a connection");
            let mut request = [0; 1024];
            assert!(stream.read(&mut request).await.expect("a request") > 0);
            for part in [
                "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n",
                "[",
                "\"a",
                last,
            ] {
                tokio::time::sleep(Duration::from_secs(40)).await;
                stream.write_all(part.as_bytes()).await.expect("written");
            }
            if last.is_empty() {
                // Silent, with the connection open.
                std::future::pending::<()>().await;
            }
        }
    });
    tokio::time::pause();
    let any = Query::default();
    let start = tokio::time::Instant::now();
    assert_eq!(c.catalog_datacenters(&any).await.expect("read"), ["a"]);
    assert!(start.elapsed() > Duration::from_secs(150));

    let text = lost(c.catalog_datacenters(&any).await);
    assert!(
        text.ends_with("/v1/catalog/datacenters\": no byte for 60 s"),
        "{text}"
    );
}
