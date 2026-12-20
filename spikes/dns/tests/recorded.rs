use std::collections::BTreeMap;
use unsu_spike_dns::{Rng, harness};

#[test]
fn recorded_queries() {
    let recs = harness::load();
    assert_eq!(recs.len(), 112);
    let mut rng = Rng(0x9e3779b97f4a7c15);
    let outs: Vec<_> = recs.iter().map(|r| harness::run_one(r, &mut rng)).collect();
    let mut by: BTreeMap<&str, [usize; 3]> = BTreeMap::new();
    for o in &outs {
        let e = by.entry(o.form).or_default();
        e[0] += 1;
        e[1] += o.semantic.is_none() as usize;
        e[2] += (o.semantic.is_none() && o.bytes.is_none()) as usize;
    }
    println!(
        "{:<20} total  normalised-equal  byte-equal(ordered like recording)",
        "form"
    );
    for (f, [t, s, b]) in &by {
        println!("{f:<20} {t:>5} {s:>17} {b:>8}");
    }
    for o in &outs {
        if let Some(d) = &o.semantic {
            println!("MISMATCH {}\n{d}", o.query);
        } else if let Some(d) = &o.bytes {
            println!("BYTES {}: {d}", o.query);
        }
    }
    let built: Vec<_> = outs
        .iter()
        .filter(|o| o.form != "ptr (not built)")
        .collect();
    let ok = built.iter().filter(|o| o.semantic.is_none()).count();
    let bytes_ok = built
        .iter()
        .filter(|o| o.semantic.is_none() && o.bytes.is_none())
        .count();
    println!(
        "normalised-equal {ok}/{} built; byte-equal {bytes_ok}",
        built.len()
    );
    assert_eq!(ok, built.len());
    // the two 20-instance SRV answers differ only in hickory's 64-pointer compression limit
    assert_eq!(bytes_ok, built.len() - 2);
}
