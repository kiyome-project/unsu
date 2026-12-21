//! Write errors, with Consul's texts (`http-api.md` §3.7, §4.7).

use unsu_structs::go::quote;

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
    // ruling: the session text is unrecorded — `http-api.md` §4.7 records only the KV form for
    // txn, and unsu reuses it with `session` for `Session.Apply`.
    /// A KV or session request with an operation unsu does not know (the
    /// KV text as `http-api.md` §4.7 records it for txn).
    #[error("unknown {kind} operation: {op}")]
    UnknownOperation {
        /// `KV` or `session`.
        kind: &'static str,
        /// The request's `Op`.
        op: String,
    },
    /// A lock or unlock naming a session that does not exist.
    #[error("invalid session {}", quote(.0))]
    InvalidSession(String),
    // ruling: a session create needs an ID that is not empty and not taken — the endpoint picks
    // the ID before the Raft apply (the reply carries it, `rpc.md` §5.1) and the apply must be
    // deterministic; no text is recorded, so this one is unsu's.
    /// A session create with an empty or taken ID.
    #[error("invalid session ID {}", quote(.0))]
    InvalidSessionId(String),
    /// A session TTL outside 10 s to 24 h, in nanoseconds.
    #[error("Invalid Session TTL '{0}', must be between [10s=24h0m0s]")]
    InvalidSessionTtl(i64),
    // ruling: the text is Go's `time.ParseDuration` error, as `parse_go_signed` produces it; no
    // recording shows it for a session TTL (§4.6 records only the range text).
    /// A session TTL that is not a Go duration: Go's parse error text.
    #[error("{0}")]
    InvalidDuration(String),
    /// A session `Behavior` other than `release` and `delete`.
    #[error("Invalid Behavior setting '{0}'")]
    InvalidBehavior(String),
    /// A session naming a check its node does not have.
    #[error("Missing check '{0}' registration")]
    MissingCheckRegistration(String),
    // ruling: a session cannot be created on a critical check — it would be invalid at once (a
    // check turning critical invalidates its sessions); the text is unsu's, none is recorded.
    /// A session naming a check that is critical.
    #[error("Check '{0}' is in critical state")]
    CriticalCheck(String),
}
