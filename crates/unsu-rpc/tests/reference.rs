//! Interop with the Consul 2.1.1 reference servers (`devenv/compose.yaml`, profile `reference`).
//! Run only through `NETWORK=unsu_ref ./dev cargo nextest run -p unsu-rpc --run-ignored only`, so
//! the test container sits on the internal network and no agent gains egress.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::time::Duration;

use kiyome_codec::Options;
use kiyome_rpc::{Net, Pool, PoolConfig, Preamble, TokioNet};
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// `server1`, a static address on `unsu_ref`.
const SERVER: &str = "10.89.240.11:8300";

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct DcRequest {
    datacenter: String,
}

fn body() -> Vec<u8> {
    let r = DcRequest {
        datacenter: "unsu-ref".into(),
    };
    kiyome_codec::to_vec_with(&r, Options::consul()).unwrap()
}

// req: WIRE-007
#[tokio::test]
#[ignore = "needs the reference profile"]
async fn status_leader_from_a_reference_server() {
    let mut cfg = PoolConfig::new(Preamble {
        tls: None,
        byte: 0x04,
    });
    cfg.header_options = Options::consul();
    let pool = Pool::new(TokioNet, cfg);

    let leader = pool.call(SERVER, "Status.Leader", &body()).await.unwrap();
    let leader: String = kiyome_codec::from_slice(&leader).unwrap();
    assert!(leader.ends_with(":8300"), "{leader}");

    let peers = pool.call(SERVER, "Status.Peers", &body()).await.unwrap();
    let peers: Vec<String> = kiyome_codec::from_slice(&peers).unwrap();
    assert_eq!(peers.len(), 3, "{peers:?}");
}

// req: WIRE-005
#[tokio::test]
#[ignore = "needs the reference profile"]
async fn go_server_never_answers_0x55() {
    let mut s = TokioNet.connect(SERVER).await.unwrap();
    s.write_all(&[0x55]).await.unwrap();
    let mut got = Vec::new();
    let end = tokio::time::timeout(Duration::from_secs(10), s.read_to_end(&mut got)).await;
    assert!(end.is_ok(), "the server kept the connection open");
    assert!(got.is_empty(), "{got:?}");
}
