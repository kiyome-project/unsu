//! The feature gates: one entry of the system metadata with all of them as JSON
//! (`agent-operations.md` §11.3).

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use unsu_structs::{
    FeatureGatePolicy, FeatureGateStateRequest, FeatureGateStatus, SystemMetadataEntry,
};

use crate::data::{Data, Write};
use crate::table::Table;

/// The key of the gates in the system metadata.
pub const FEATURE_GATES_STATE: &str = "feature-gates-state";

/// What is stored of the gates, those too that this version does not know.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct FeatureGates {
    /// What an operator has set.
    pub policy: FeatureGatePolicy,
    /// What follows from it.
    pub status: FeatureGateStatus,
}

impl Data {
    /// The gates, and the index of their last change; the default and 0 before one was set. A value
    /// that does not read counts as none that is set.
    // ruling: M13-Q16: of the indexes only that of the entry counts, as all are the same.
    #[must_use]
    pub fn feature_gates(&self) -> (FeatureGates, u64) {
        self.system_metadata(FEATURE_GATES_STATE)
            .map_or_else(Default::default, |e| {
                let gates = serde_json::from_str(&e.value).unwrap_or_default();
                (gates, e.modify_index)
            })
    }
}

impl Write<'_> {
    /// Applies an entry of type 45: all gates as its leader made them, with this entry's index in
    /// place of those in it. False, and no change, if the gates have changed since.
    pub fn feature_gates_apply(&mut self, r: &FeatureGateStateRequest) -> bool {
        let (old, last) = self.data().feature_gates();
        if [r.expected_policy_index, r.expected_status_index] != [last; 2] {
            return false;
        }
        let index = self.index();
        let created = match old.policy.create_index {
            0 => index,
            created => created,
        };
        let new = FeatureGates {
            policy: FeatureGatePolicy {
                create_index: created,
                modify_index: index,
                ..r.policy.clone()
            },
            status: FeatureGateStatus {
                create_index: created,
                modify_index: index,
                policy_index: index,
                ..r.status.clone()
            },
        };
        // Strings, numbers and maps by strings: it always encodes.
        let Ok(value) = serde_json::to_string(&new) else {
            return false;
        };
        let entry = SystemMetadataEntry {
            // As recorded.
            create_index: 0,
            key: FEATURE_GATES_STATE.to_owned(),
            modify_index: index,
            value,
        };
        self.data_mut()
            .metadata
            .insert(FEATURE_GATES_STATE.to_owned(), Arc::new(entry));
        self.touch(Table::SystemMetadata, &[]);
        true
    }
}
