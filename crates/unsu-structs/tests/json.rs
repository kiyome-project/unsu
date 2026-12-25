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
