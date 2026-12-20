//! Dispatch cost per connection on loopback: `cargo run --release` (spike README).

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use unsu_spike_rpc_mux::pki::{Pki, server_name};
use unsu_spike_rpc_mux::{ALPN, BoxIo, Config, Report, UNSU_RAFT, serve};

const N: usize = 2000;

fn percentile(mut d: Vec<Duration>, p: usize) -> Duration {
    d.sort();
    d[(d.len() - 1) * p / 100]
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let pki = Pki::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let cfg = Config {
        tls: Some(pki.server_config(&ALPN)),
        verify_incoming: false,
        handshake_timeout: Duration::from_secs(5),
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<Report>();
    tokio::spawn(serve(listener, Arc::new(cfg), tx));
    // Full handshakes: no session resumption.
    let client = |alpn: &[&str]| {
        let mut c = (*pki.client_config(&pki, alpn)).clone();
        c.resumption = rustls::client::Resumption::disabled();
        tokio_rustls::TlsConnector::from(Arc::new(c))
    };
    let (upgrade, native) = (client(&[]), client(&["consul/rpc-multi"]));

    println!("{N} connections each, loopback, one thread; median / p99");
    for form in [
        "plain 0x55",
        "0x03 TLS + 0x55",
        "native TLS (ALPN consul/rpc-multi)",
    ] {
        let (mut total, mut routed) = (Vec::new(), Vec::new());
        for _ in 0..N {
            let start = Instant::now();
            let mut tcp = TcpStream::connect(addr).await.expect("connect");
            let mut io: BoxIo = match form {
                "plain 0x55" => {
                    tcp.write_all(&[UNSU_RAFT]).await.expect("write");
                    Box::new(tcp)
                }
                "0x03 TLS + 0x55" => {
                    tcp.write_all(&[0x03]).await.expect("write");
                    let mut tls = upgrade.connect(server_name(), tcp).await.expect("tls");
                    tls.write_all(&[UNSU_RAFT]).await.expect("write");
                    Box::new(tls)
                }
                // The yamux session starts and ends on the client's close.
                _ => Box::new(native.connect(server_name(), tcp).await.expect("tls")),
            };
            io.shutdown().await.expect("shutdown");
            let _ = io.read_to_end(&mut Vec::new()).await;
            total.push(start.elapsed());
            let report = rx.recv().await.expect("report");
            routed.push(report.routed_after);
        }
        println!(
            "{form}: dispatch {:?} / {:?}; whole connection {:?} / {:?}",
            percentile(routed.clone(), 50),
            percentile(routed, 99),
            percentile(total.clone(), 50),
            percentile(total, 99),
        );
    }
}
