//! Write errors, with Consul's texts (`http-api.md` §3.7, §4.7).

use unsu_structs::go::quote;

use crate::data::CHECK_COPIES_MAX;
use crate::txn::TXN_ANSWER_MAX;

/// What [`StateError::InsertingNode`] puts before the refusal of a registration's node
/// (`server.md` §5.6). No other error's text begins with it.
pub const INSERTING_NODE: &str = "failed inserting node: ";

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
    /// A service without a name and an ID (`http-api.md` §9.21).
    #[error(
        "service name (Service.Service) is required; both Service ID (Service.ID) and Service Name \
         cannot be empty"
    )]
    MissingService,
    /// A service with an ID and no name.
    #[error("Must provide service name (Service.Service) when service ID is provided")]
    MissingServiceName,
    /// A node with an `ID` that is no UUID (`http-api.md` §9.20).
    #[error("Bad node ID: {0}")]
    BadNodeId(String),
    /// A node name registered with the `ID` of another node, or with another `ID` than its node
    /// has, while the stored `serfHealth` is not critical (`server.md` §5.6).
    #[error(
        "Error while renaming Node ID: {}{}: Node name {name} is reserved by node {old_id} with \
         name {stored_name} ({address})",
        quote(new_id),
        new_address.as_ref().map(|a| format!(" ({a})")).unwrap_or_default()
    )]
    // `Box<str>` keeps every `Result` of the crate under clippy's 128 bytes.
    NodeIdTaken {
        /// The request's node name.
        name: Box<str>,
        /// The request's `ID`.
        new_id: Box<str>,
        /// The request's `Address`, if another node holds the request's `ID`.
        new_address: Option<String>,
        /// The stored node's `ID`, which can be empty.
        old_id: Box<str>,
        /// The stored node's name.
        stored_name: String,
        /// The stored node's `Address`.
        address: Box<str>,
    },
    /// The node of a registration that the state refuses (`server.md` §5.6).
    #[error("{prefix}{0}", prefix = INSERTING_NODE)]
    InsertingNode(Box<StateError>),
    /// Two nodes of a snapshot with one `ID` (ruling M4d-Q109).
    // unsu text
    #[error(
        "nodes {} and {} of the snapshot both have the ID {}",
        quote(first),
        quote(second),
        quote(id)
    )]
    NodeIdTwice {
        /// The node restored first.
        first: String,
        /// The other node.
        second: String,
        /// Their `ID`.
        id: String,
    },
    /// Two nodes of a snapshot whose names are one but for their case (ruling M4d-Q109).
    // unsu text
    #[error(
        "nodes {} and {} of the snapshot have names that differ only in case",
        quote(first),
        quote(second)
    )]
    NodeNameTwice {
        /// The node restored first.
        first: String,
        /// The other node.
        second: String,
    },
    /// Two services or two checks on one node of a snapshot whose IDs are one but for their case
    /// (ruling M4d-Q111).
    // unsu text
    #[error(
        "{kind}s {} and {} on node {} of the snapshot have IDs that differ only in case",
        quote(first),
        quote(second),
        quote(node)
    )]
    IdTwice {
        /// `service` or `check`.
        kind: &'static str,
        /// The node's name.
        node: String,
        /// The ID restored first.
        first: String,
        /// The other ID.
        second: String,
    },
    // ruling: the text recorded for a session on an unknown node (without the RPC layer's
    // "apply failed: " prefix) also rejects a service or check on one — no other text is recorded.
    /// A service or check for a node that is not registered.
    #[error("Missing node registration")]
    MissingNodeRegistration,
    // ruling: M4d-Q78. The recordings use one name for the service's ID and name; a service
    // without an ID is named by the ID it is stored under.
    /// A service whose `Meta` breaks a limit (`http-api.md` §4.3.1).
    #[error("Invalid Service Meta for node {node} and serviceID {service}: {reason}")]
    InvalidServiceMeta {
        /// The node name.
        node: String,
        /// The service's ID.
        service: String,
        /// The limit it breaks.
        reason: String,
    },
    /// The service of a registration that the state refuses (`http-api.md` §4.3.1).
    #[error("failed inserting service: {0}")]
    InsertingService(Box<StateError>),
    /// A check bound to a service ID the node does not have.
    #[error("unknown service ID \"{service}\" for check ID \"{check}\"")]
    UnknownServiceForCheck {
        /// The check's `ServiceID`.
        service: String,
        /// The check's `CheckID`.
        check: String,
    },
    /// The same in a transaction, if the check names the service (`http-api.md` §9.21).
    #[error("Missing service registration")]
    MissingServiceRegistration,
    // ruling: M5-Q63: the text is unsu's. It repeats nothing of the request: each check of a
    // transaction that comes after the limit gets it too.
    /// The checks of one write would copy more than 64 MiB from their services.
    #[error(
        "the checks would copy more than {CHECK_COPIES_MAX} bytes of service names and tags, \
         register fewer at once"
    )]
    CheckCopiesTooLarge,
    // ruling: M5-Q64: the text is unsu's. It repeats nothing of the request, as above.
    /// The results or the errors of one transaction would take more than 32 MiB.
    #[error(
        "the answer to the transaction would take more than {TXN_ANSWER_MAX} bytes, ask for less \
         at once"
    )]
    TxnAnswerTooLarge,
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
    /// A lock with an empty `Session` (`rpc.md` §9.16 l).
    #[error("missing session")]
    MissingSession,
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
    /// A session naming a check without a name (`http-api.md` §9.14).
    #[error("failed check lookup: index error: object is missing a value for this index")]
    UnnamedCheck,
    /// A session naming a check that is critical (`http-api.md` §9.14): it would be invalid at once.
    #[error("Check '{0}' is in critical state")]
    CriticalCheck(String),
    /// A prepared query that fails the checks `http-api.md` §7.2 records
    /// ("Invalid prepared query: ..."): the part after the colon.
    #[error("Invalid prepared query: {0}")]
    InvalidQuery(String),
    /// A prepared query template that does not compile.
    #[error("failed compiling template: {0}")]
    BadTemplate(String),
    /// A query name another query already has, or an existing query's ID.
    #[error("name '{0}' aliases an existing query name")]
    QueryNameAliases(String),
    /// A second template with an empty name.
    #[error("a query template with an empty name already exists")]
    QueryTemplateEmptyName,
    /// A template that is to be run or explained by its ID (http-api.md §7.2).
    #[error("prepared query templates can only be resolved up by name, not by ID")]
    QueryTemplateById,
    /// An update or delete of a query that does not exist.
    #[error("Cannot modify non-existent prepared query: '{0}'")]
    QueryNotFound(String),
    /// An update or delete naming a query by something that is not an ID.
    #[error(
        "Prepared Query lookup failed: failed prepared query lookup: index error: UUID must be 36 characters"
    )]
    QueryLookup,
    // ruling: a query create needs an ID that is not empty and not taken, as for sessions — the
    // endpoint picks it before the Raft apply and no text is recorded, so this one is unsu's.
    /// A query create with an empty or taken ID.
    #[error("invalid prepared query ID '{0}'")]
    InvalidQueryId(String),
    // ruling: M4c-Q144: the text is unsu's.
    /// A template expansion that would add more than the limit's bytes.
    #[error("prepared query template expansion would add more than {0} bytes")]
    QueryExpansionTooLarge(usize),
    // ruling: M5-Q69: the text is unsu's.
    /// A name longer than the limit's bytes for a template with a `Regexp`.
    #[error("a prepared query template with a Regexp takes names of up to {0} bytes")]
    QueryNameTooLong(usize),
    // ruling: an entry needs a key — no text is recorded for system metadata, this one is unsu's.
    /// A system metadata write without an entry or with an empty key.
    #[error("system metadata needs a key")]
    MissingMetadataKey,
}
