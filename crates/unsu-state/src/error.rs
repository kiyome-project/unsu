//! Write errors, with Consul's texts (`http-api.md` §3.7, §4.7).

/// A rejected write. `Display` is the text Consul answers with.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum StateError {
    /// A registration or deregistration without a node name.
    #[error("Must provide node")]
    MissingNode,
    /// A registration without an address that does not skip the node update.
    #[error("Must provide address if SkipNodeUpdate is not set")]
    MissingAddress,
    /// A service without a name.
    #[error("Must provide service name (Service.Service) when service ID is provided")]
    MissingServiceName,
    // ruling: the text recorded for a session on an unknown node (without the RPC layer's
    // "apply failed: " prefix) also rejects a service or check on one — no other text is recorded.
    /// A service or check for a node that is not registered.
    #[error("Missing node registration")]
    MissingNodeRegistration,
    /// A check bound to a service ID the node does not have.
    #[error("unknown service ID \"{service}\" for check ID \"{check}\"")]
    UnknownServiceForCheck {
        /// The check's `ServiceID`.
        service: String,
        /// The check's `CheckID`.
        check: String,
    },
}
