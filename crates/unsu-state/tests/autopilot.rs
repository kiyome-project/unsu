//! Autopilot configuration: set with CAS (RFT-005; `http-api.md` §7.4).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use unsu_state::{Store, write};
use unsu_structs::{AutopilotConfig, AutopilotSetConfigRequest};

fn set(store: &mut Store, index: u64, cas: bool, config: AutopilotConfig) -> bool {
    let mut w = write(store, index).unwrap();
    let ok = w
        .autopilot_set_config(&AutopilotSetConfigRequest {
            cas,
            config,
            ..AutopilotSetConfigRequest::default()
        })
        .unwrap();
    w.commit();
    ok
}

fn cfg(trailing: u64, modify_index: u64) -> AutopilotConfig {
    AutopilotConfig {
        max_trailing_logs: trailing,
        modify_index,
        ..AutopilotConfig::default()
    }
}

// req: RFT-005
#[test]
fn autopilot_cas() {
    let mut store = Store::new();
    assert!(store.snapshot().autopilot_config().is_none());

    // Without CAS the write is unconditional; the RPC reply is false (rpc.md §5.1).
    assert!(!set(&mut store, 4, false, cfg(250, 0)));
    let c = store.snapshot().autopilot_config().unwrap().clone();
    assert_eq!(
        (c.create_index, c.modify_index, c.max_trailing_logs),
        (4, 4, 250)
    );

    // CAS with a stale index fails and changes nothing.
    assert!(!set(&mut store, 5, true, cfg(500, 3)));
    assert!(!set(&mut store, 6, true, cfg(500, 0)));
    assert_eq!(
        store
            .snapshot()
            .autopilot_config()
            .unwrap()
            .max_trailing_logs,
        250
    );

    // CAS with the current ModifyIndex wins; CreateIndex stays. A PUT resets
    // every field the request leaves out.
    let mut c = cfg(500, 4);
    c.min_quorum = 2;
    assert!(set(&mut store, 7, true, c));
    let c = store.snapshot().autopilot_config().unwrap().clone();
    assert_eq!((c.create_index, c.modify_index), (4, 7));
    assert_eq!((c.max_trailing_logs, c.min_quorum), (500, 2));
    assert!(!set(&mut store, 8, false, cfg(1, 0)));
    let c = store.snapshot().autopilot_config().unwrap().clone();
    assert_eq!(
        (c.max_trailing_logs, c.min_quorum, c.create_index),
        (1, 0, 4)
    );

    // An identical write moves `ModifyIndex` (http-api.md §9.26); the request's own `CreateIndex`
    // is ignored.
    assert!(set(&mut store, 9, true, cfg(1, 8)));
    assert!(set(
        &mut store,
        10,
        true,
        AutopilotConfig {
            create_index: 77,
            ..cfg(1, 9)
        }
    ));
    let c = store.snapshot().autopilot_config().unwrap().clone();
    assert_eq!((c.create_index, c.modify_index), (4, 10));

    // CAS 0 on an empty store creates it.
    let mut fresh = Store::new();
    assert!(set(&mut fresh, 1, true, cfg(9, 0)));
    assert_eq!(fresh.snapshot().autopilot_config().unwrap().create_index, 1);
}
