//! The JSON of the HTTP API where it differs from msgpack in more than the format.
#![allow(clippy::unwrap_used)] // test-only

use kiyome_codec::Options;
use serde_json::{Value, json};
use unsu_structs::HealthCheckDefinition;

// req: API-002, WIRE-007
#[test]
fn definition_durations_are_text() {
    let ms = 1_000_000;
    let definition = HealthCheckDefinition {
        interval: 10_000 * ms,
        timeout: 500 * ms,
        ttl: 10_000 * ms,
        ..HealthCheckDefinition::default()
    };
    // http-api.md §9.4.
    let json: Value = serde_json::to_value(&definition).unwrap();
    let want = json!({"Interval": "10s", "Timeout": "500ms", "TTL": 10_000_000_000_i64});
    assert_eq!(json, want);
    let long = HealthCheckDefinition {
        interval: 90_000 * ms,
        deregister_critical_service_after: 72 * 3_600_000 * ms,
        ..HealthCheckDefinition::default()
    };
    let want = json!({"Interval": "1m30s", "DeregisterCriticalServiceAfter": "72h0m0s"});
    assert_eq!(serde_json::to_value(&long).unwrap(), want);

    // Integers in msgpack (rpc.md §4): a decoder that knows only integers reads them.
    let bytes = kiyome_codec::to_vec_with(&definition, Options::consul()).unwrap();
    let got: HealthCheckDefinition =
        kiyome_codec::from_slice_with(&bytes, Options::consul()).unwrap();
    assert_eq!(got, definition);
}

// req: API-003, TXN-001
#[test]
fn base64_is_read_as_recorded() {
    // http-api.md §9.21, log `w8`
    let log = include_str!("../../../fixtures/api/server-agent/logs/w8-1.txt");
    let text = |s: &str| {
        s.replace("\\n", "\n")
            .replace("\\r", "\r")
            .replace("\\x00", "\0")
    };
    let (mut good, mut bad) = (0, 0);
    for line in log.lines().skip(1) {
        let (sent, answer) = line.trim_start().split_once("': ").unwrap();
        let sent = text(&sent[1..]);
        let got = unsu_structs::base64(sent.as_bytes());
        if let Some(stored) = answer.strip_prefix("200 stored b'") {
            let mut stored = text(stored.trim_end_matches('\'')).into_bytes();
            if stored == br"\xfb\xff" {
                stored = vec![0xfb, 0xff];
            }
            assert_eq!(got, Ok(stored), "{sent:?}");
            good += 1;
        } else {
            let (_, at) = answer.rsplit_once("at input byte ").unwrap();
            let at = at.trim_end_matches('\'').parse().unwrap();
            assert_eq!(got, Err(at), "{sent:?}");
            bad += 1;
        }
    }
    assert_eq!((good, bad), (10, 28));
    assert_eq!(unsu_structs::base64(b""), Ok(vec![]));
    let all = (0..=255).collect::<Vec<u8>>();
    let shown = serde_json::to_value(unsu_structs::go::Bytes(all.clone())).unwrap();
    assert_eq!(
        unsu_structs::base64(shown.as_str().unwrap().as_bytes()),
        Ok(all)
    );
}
