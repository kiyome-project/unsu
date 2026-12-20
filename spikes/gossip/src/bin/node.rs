//! node --name client1 --bind ADDR [--advertise ADDR] [--join ADDR] [--key B64] [--serf [--tag k=v]...] [--secs N]
use std::collections::BTreeMap;
use std::time::Duration;

use base64::Engine;
use spike_gossip::node::{Config, Node, log};

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let opt = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let flag = |name: &str| args.iter().any(|a| a == name);
    let keys = opt("--key")
        .map(|k| {
            vec![
                base64::engine::general_purpose::STANDARD
                    .decode(k)
                    .expect("key"),
            ]
        })
        .unwrap_or_default();
    // --tag k=v replaces the default Serf tags.
    let tags: BTreeMap<String, String> = args
        .windows(2)
        .filter(|w| w[0] == "--tag")
        .filter_map(|w| {
            w[1].split_once('=')
                .map(|(k, v)| (k.to_string(), v.to_string()))
        })
        .collect();
    let serf_tags = flag("--serf").then(|| {
        if tags.is_empty() {
            // Consul 2.1.1 client tags (fixtures/wire/gossip/consul-2.1.1-lan-client-tags.json);
            // the node id is generated.
            let id = std::fs::read_to_string("/proc/sys/kernel/random/uuid")
                .expect("uuid")
                .trim()
                .to_string();
            BTreeMap::from(
                [
                    ("build", "2.1.1:294ca169"),
                    ("dc", "dc1"),
                    ("id", id.as_str()),
                    ("role", "node"),
                    ("segment", ""),
                    ("vsn", "2"),
                    ("vsn_max", "3"),
                    ("vsn_min", "2"),
                ]
                .map(|(k, v)| (k.to_string(), v.to_string())),
            )
        } else {
            tags
        }
    });
    let cfg = Config {
        name: opt("--name").unwrap_or_else(|| "client1".into()),
        bind: opt("--bind")
            .unwrap_or_else(|| "127.0.0.1:17950".into())
            .parse()
            .expect("bind"),
        advertise: opt("--advertise").map(|a| a.parse().expect("advertise")),
        keys,
        serf_tags,
    };
    let node = Node::start(cfg).await.expect("start");
    if let Some(peer) = opt("--join") {
        match node.join(peer.parse().expect("join addr")).await {
            Ok(n) => log("joined", format!("{peer}: {n} remote nodes")),
            Err(e) => log("join-error", e),
        }
    }
    let secs = opt("--secs").and_then(|s| s.parse().ok()).unwrap_or(8);
    tokio::time::sleep(Duration::from_secs(secs)).await;
    log("members", format!("{:?}", node.members()));
}
