use std::collections::BTreeMap;
use unsu_spike_dns::harness::Bytes;
use unsu_spike_dns::{Rng, harness};

#[test]
fn recorded_queries() {
    let recs = harness::load();
    assert_eq!(recs.len(), 112);
    let mut rng = Rng(0x9e3779b97f4a7c15);
    let outs: Vec<_> = recs.iter().map(|r| harness::run_one(r, &mut rng)).collect();
    let mut by: BTreeMap<&str, [usize; 4]> = BTreeMap::new();
    for o in &outs {
        let e = by.entry(o.form).or_default();
        e[0] += 1;
        e[1] += o.semantic.is_none() as usize;
        e[2] += matches!(o.bytes, Bytes::Equal) as usize;
        e[3] += matches!(o.bytes, Bytes::Differ(_)) as usize;
    }
    println!(
        "{:<20} total  normalised-equal  byte-equal  byte-differ (rest: not byte-compared)",
        "form"
    );
    for (f, [t, s, b, d]) in &by {
        println!("{f:<20} {t:>5} {s:>17} {b:>11} {d:>11}");
    }
    for o in &outs {
        if let Some(d) = &o.semantic {
            println!("MISMATCH {}\n{d}", o.query);
        } else if let Bytes::Differ(d) = &o.bytes {
            println!("BYTES {}: {d}", o.query);
        }
    }
    let built: Vec<_> = outs
        .iter()
        .filter(|o| o.form != "ptr (not built)")
        .collect();
    let ok = built.iter().filter(|o| o.semantic.is_none()).count();
    let equal = built
        .iter()
        .filter(|o| matches!(o.bytes, Bytes::Equal))
        .count();
    let not_compared = built
        .iter()
        .filter(|o| matches!(o.bytes, Bytes::NotCompared))
        .count();
    let differ: Vec<_> = built
        .iter()
        .filter(|o| matches!(o.bytes, Bytes::Differ(_)))
        .map(|o| o.query.as_str())
        .collect();
    println!(
        "normalised-equal {ok}/{}; bytes: {equal} equal, {} differ, {not_compared} not compared",
        built.len(),
        differ.len()
    );
    assert_eq!(ok, built.len());
    // the 3 `subset` queries (big A/SRV/ANY udp) are random subsets: counts only, never bytes
    assert_eq!(not_compared, 3);
    // hickory's 64-candidate compression limit, nothing else
    assert_eq!(
        differ,
        [
            "big.service.consul SRV tcp",
            "big.service.consul SRV udp edns"
        ]
    );
    assert_eq!(equal, 102);
}
