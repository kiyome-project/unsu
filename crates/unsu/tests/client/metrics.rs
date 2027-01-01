//! `/v1/agent/metrics` of a whole agent (agent-operations.md §5; ruling M13-Q14).

use super::*;

/// The gauge of this name and with these labels.
fn gauge(shown: &Value, name: &str, labels: &Value) -> Option<f64> {
    let mut all = shown["Gauges"].as_array().unwrap().iter();
    let found = all.find(|g| g["Name"] == name && g["Labels"] == *labels)?;
    found["Value"].as_f64()
}

// req: API-009
#[test]
fn every_interval_has_the_memory() {
    let dir = tempfile::tempdir().unwrap();
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap();
    let host = host.trim_end();
    // The node has a name of its own.
    let s = server(&dir);
    let plain = ["-hcl", "telemetry { disable_hostname = true }"];
    let c = client_of(&s, &plain, dir.path());
    let mut times = BTreeMap::new();
    let end = Instant::now() + Duration::from_secs(23);
    while Instant::now() < end {
        for (agent, name) in [
            (&s, format!("consul.{host}.runtime.alloc_bytes")),
            (&c, "consul.runtime.alloc_bytes".to_owned()),
        ] {
            let shown = get(agent, "/v1/agent/metrics");
            let memory = gauge(&shown, &name, &json!({}));
            assert!(memory.is_some_and(|m| m > 1e6), "{name}: {shown}");
            let time = shown["Timestamp"].as_str().unwrap().to_owned();
            times.insert((agent.ports, time), shown);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    // The first one, and that after it at least.
    assert!(times.len() >= 4, "{:?}", times.keys());
    let alive = json!({"network": "lan", "node_state": "alive"});
    let members = |agent: &Agent, name: &str| {
        let shown = times.iter().rfind(|((ports, _), _)| *ports == agent.ports);
        gauge(shown.unwrap().1, name, &alive)
    };
    let name = "memberlist.node.instances";
    assert_eq!(members(&s, &format!("consul.{host}.{name}")), Some(2.0));
    assert_eq!(members(&c, &format!("consul.{name}")), Some(2.0));
}
