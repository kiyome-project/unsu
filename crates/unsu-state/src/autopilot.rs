//! The autopilot configuration (RFT-005; `http-api.md` §7.4).

use std::sync::Arc;

use unsu_structs::{AutopilotConfig, AutopilotSetConfigRequest};

use crate::data::{Data, Write};
use crate::error::StateError;

impl Data {
    /// The autopilot configuration; none until one was written (the FSM
    /// writes the default one at bootstrap).
    #[must_use]
    pub fn autopilot_config(&self) -> Option<&Arc<AutopilotConfig>> {
        self.autopilot.as_ref()
    }
}

impl Write<'_> {
    /// Applies an `Operator.AutopilotSetConfiguration`: stores `Config` as
    /// given (a PUT that leaves a field out resets it, so the request holds
    /// the defaults for it), keeping the stored `CreateIndex`.
    ///
    /// With `CAS`, the write happens only if the request's `ModifyIndex` is
    /// the stored one (0 if there is none) and the answer says whether it
    /// did. Without `CAS` the write is unconditional and the answer is false
    /// (`rpc.md` §5.1: the HTTP layer answers true itself).
    ///
    /// # Errors
    /// None today; the result is the shape the FSM applies every write by.
    // ruling: the configuration has no index record in snapshots (`snapshot.md` §8.2 lists none),
    // so no table index moves; `GET .../autopilot/configuration` sends no index header (§7.4).
    // A write that changes nothing moves `ModifyIndex` too, unlike others (`http-api.md` §9.26).
    #[allow(
        clippy::unnecessary_wraps,
        reason = "every write answers with a Result, as the FSM dispatches them alike"
    )]
    pub fn autopilot_set_config(
        &mut self,
        req: &AutopilotSetConfigRequest,
    ) -> Result<bool, StateError> {
        let old = self.data().autopilot.clone();
        if req.cas && req.config.modify_index != old.as_ref().map_or(0, |o| o.modify_index) {
            return Ok(false);
        }
        let index = self.index();
        self.data_mut().autopilot = Some(Arc::new(AutopilotConfig {
            create_index: old.map_or(index, |o| o.create_index),
            modify_index: index,
            ..req.config.clone()
        }));
        Ok(req.cas)
    }
}
