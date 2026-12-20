//! Throughput loop for NFR-4: single thread, every recorded query that the builder covers.
use hickory_proto::op::Message;
use std::time::{Duration, Instant};
use unsu_spike_dns::{Catalog, Rng, answer, harness};

fn main() {
    let recs: Vec<_> = harness::load()
        .into_iter()
        .filter(|r| !r.query.contains("arpa"))
        .collect();
    let reqs: Vec<Message> = recs
        .iter()
        .map(|r| Message::from_vec(&r.req).expect("req"))
        .collect();
    let wire: Vec<&[u8]> = recs.iter().map(|r| &r.req[..]).collect();
    let tcp: Vec<bool> = recs.iter().map(|r| r.query.contains(" tcp")).collect();
    let cat = Catalog::recorded("10.89.11.5".parse().expect("ip"));
    let cfg = harness::config(1);
    let mut rng = Rng(0x9e3779b97f4a7c15);
    for (label, full) in [
        ("answer + encode", false),
        ("decode + answer + encode", true),
    ] {
        let (mut n, mut bytes) = (0u64, 0usize);
        let t = Instant::now();
        while t.elapsed() < Duration::from_secs(3) {
            for i in 0..reqs.len() {
                let m = if full {
                    let q = Message::from_vec(wire[i]).expect("req");
                    answer(&q, &cat, &cfg, tcp[i], &mut rng)
                } else {
                    answer(&reqs[i], &cat, &cfg, tcp[i], &mut rng)
                };
                bytes += m.to_vec().expect("encode").len();
                n += 1;
            }
        }
        let s = t.elapsed().as_secs_f64();
        println!(
            "{label}: {:.0} answers/s ({} queries mix, avg {} bytes)",
            n as f64 / s,
            reqs.len(),
            bytes as u64 / n
        );
    }
}
