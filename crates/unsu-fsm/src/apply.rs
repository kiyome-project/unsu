//! Applying Raft log entries by Consul message type (FSM-1, FSM-2;
//! `docs/protocol/snapshot.md` section 5).
//!
//! An entry is one type byte, possibly with [`IGNORE_UNKNOWN_FLAG`] set, then
//! the msgpack body (Consul rules, `Options::consul()`). One entry is one
//! `unsu_state::Write`: it commits when the handler succeeds and is dropped
//! otherwise, so a failed entry leaves the store, its index and its watches
//! unchanged and the next entry may use `index + 1`.

use MessageType as M;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use unsu_state::{Reader, Snapshot, Store, Write, changes, write};

use crate::size::{SavedSize, saved_size, size_after};
use crate::snapshot::{DEFAULT_RESTORE_LIMITS, RestoreLimits, STATE_CEILING, relief, write_limit};
use unsu_structs::{
    AutopilotSetConfigRequest, Coordinates, DeregisterRequest, FeatureGateStateRequest,
    HealthCheck, KVSRequest, NodeService, PreparedQueryRequest, RegisterRequest, SessionRequest,
    SystemMetadataRequest, TombstoneRequest, TxnOp, TxnRequest, TxnResponse,
};

/// The bit a Raft entry's first byte carries to say "skip me if the type is unknown".
pub const IGNORE_UNKNOWN_FLAG: u8 = 0x80;

/// Consul's message type IDs (`snapshot.md` section 5), v1.16.1 names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
#[non_exhaustive]
pub enum MessageType {
    /// Type 0.
    Register = 0,
    /// Type 1.
    Deregister = 1,
    /// Type 2.
    Kvs = 2,
    /// Type 3.
    Session = 3,
    /// Type 4.
    DeprecatedAcl = 4,
    /// Type 5.
    Tombstone = 5,
    /// Type 6.
    CoordinateBatchUpdate = 6,
    /// Type 7.
    PreparedQuery = 7,
    /// Type 8.
    Txn = 8,
    /// Type 9.
    Autopilot = 9,
    /// Type 10.
    Area = 10,
    /// Type 11.
    AclBootstrap = 11,
    /// Type 12.
    Intention = 12,
    /// Type 13.
    ConnectCa = 13,
    /// Type 14.
    ConnectCaProviderState = 14,
    /// Type 15.
    ConnectCaConfig = 15,
    /// Type 16.
    Index = 16,
    /// Type 17.
    AclTokenSet = 17,
    /// Type 18.
    AclTokenDelete = 18,
    /// Type 19.
    AclPolicySet = 19,
    /// Type 20.
    AclPolicyDelete = 20,
    /// Type 21.
    ConnectCaLeaf = 21,
    /// Type 22.
    ConfigEntry = 22,
    /// Type 23.
    AclRoleSet = 23,
    /// Type 24.
    AclRoleDelete = 24,
    /// Type 25.
    AclBindingRuleSet = 25,
    /// Type 26.
    AclBindingRuleDelete = 26,
    /// Type 27.
    AclAuthMethodSet = 27,
    /// Type 28.
    AclAuthMethodDelete = 28,
    /// Type 29.
    ChunkingState = 29,
    /// Type 30.
    FederationState = 30,
    /// Type 31.
    SystemMetadata = 31,
    /// Type 32.
    ServiceVirtualIp = 32,
    /// Type 33.
    FreeVirtualIp = 33,
    /// Type 34.
    KindServiceNames = 34,
    /// Type 35.
    PeeringWrite = 35,
    /// Type 36.
    PeeringDelete = 36,
    /// Type 37.
    PeeringTerminateById = 37,
    /// Type 38.
    PeeringTrustBundleWrite = 38,
    /// Type 39.
    PeeringTrustBundleDelete = 39,
    /// Type 40.
    PeeringSecretsWrite = 40,
    /// Type 41.
    RaftLogVerifierCheckpoint = 41,
    /// Type 42.
    Resource = 42,
    /// Type 43.
    UpdateVirtualIp = 43,
    /// Type 45, not in v1.16.1 (`agent-operations.md` §11.3): in the log with
    /// [`IGNORE_UNKNOWN_FLAG`].
    FeatureGates = 45,
}

/// Every type of v1.16.1, indexed by ID.
const ALL: [MessageType; 44] = [
    M::Register,
    M::Deregister,
    M::Kvs,
    M::Session,
    M::DeprecatedAcl,
    M::Tombstone,
    M::CoordinateBatchUpdate,
    M::PreparedQuery,
    M::Txn,
    M::Autopilot,
    M::Area,
    M::AclBootstrap,
    M::Intention,
    M::ConnectCa,
    M::ConnectCaProviderState,
    M::ConnectCaConfig,
    M::Index,
    M::AclTokenSet,
    M::AclTokenDelete,
    M::AclPolicySet,
    M::AclPolicyDelete,
    M::ConnectCaLeaf,
    M::ConfigEntry,
    M::AclRoleSet,
    M::AclRoleDelete,
    M::AclBindingRuleSet,
    M::AclBindingRuleDelete,
    M::AclAuthMethodSet,
    M::AclAuthMethodDelete,
    M::ChunkingState,
    M::FederationState,
    M::SystemMetadata,
    M::ServiceVirtualIp,
    M::FreeVirtualIp,
    M::KindServiceNames,
    M::PeeringWrite,
    M::PeeringDelete,
    M::PeeringTerminateById,
    M::PeeringTrustBundleWrite,
    M::PeeringTrustBundleDelete,
    M::PeeringSecretsWrite,
    M::RaftLogVerifierCheckpoint,
    M::Resource,
    M::UpdateVirtualIp,
];

/// What of the log a server of this build applies: one more with each type that it did not apply
/// before, which then gets the new number in [`MessageType::since`]. A server tells it to the others,
/// and the leader writes no entry of a newer type while one of them has a lower number (ruling
/// M13-Q16a): with [`IGNORE_UNKNOWN_FLAG`] that one would skip it, and have another state for good.
///
/// **A new field or operation in a type that is there needs a new number as well**, and a gate that asks
/// for it: an older server would make something else of that entry. No test sees that.
pub const LOG_VERSION: u32 = 1;

impl MessageType {
    /// The type with this ID, if the table has it.
    #[must_use]
    pub fn from_id(id: u8) -> Option<Self> {
        if id == M::FeatureGates.id() {
            return Some(M::FeatureGates);
        }
        ALL.get(usize::from(id)).copied()
    }

    /// The ID.
    #[must_use]
    pub fn id(self) -> u8 {
        self as u8
    }

    /// The [`LOG_VERSION`] from which on a server applies this type; 0 for those that each has applied
    /// since there is the number, and for those that none applies.
    #[must_use]
    pub fn since(self) -> u32 {
        match self {
            M::FeatureGates => 1,
            _ => 0,
        }
    }
}

/// The refusal of a write that would take the state over its size limit (ruling M4d-Q100).
// unsu text
pub const STATE_FULL: &str =
    "the cluster state has reached its size limit: delete data before writing more";

/// What an applied entry answers the submitter with.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Applied {
    /// Nothing to answer (registrations, tombstones, coordinates, metadata,
    /// the no-op checkpoint, a skipped unknown type).
    None,
    /// The answer to a KV operation or to a change of autopilot or the feature gates.
    Bool(bool),
    /// A created session or prepared query ID (empty for a destroy or delete).
    Id(String),
    /// A transaction's reply: `Results` on success, `Errors` if it was rolled back.
    Txn(TxnResponse),
    /// Consul's apply-level error, returned to the RPC caller. The store is unchanged.
    Error(String),
}

/// An entry the FSM cannot apply. The caller must treat it as fatal (FSM-2).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ApplyError {
    /// An entry with no type byte.
    #[error("empty raft entry")]
    Empty,
    /// A type missing from the table, without the ignore flag.
    #[error("unknown message type {0}")]
    UnknownType(u8),
    /// A known type outside Phase 1.
    #[error("message type {0:?} is not supported")]
    Unsupported(MessageType),
    /// A body that does not decode as the type's struct.
    #[error("message type {kind:?}: {source}")]
    Decode {
        /// The type.
        kind: MessageType,
        /// The codec's error.
        source: kiyome_codec::Error,
    },
    /// An index not after the store's.
    #[error(transparent)]
    Index(#[from] kiyome_state::Error),
}

/// The replicated state machine: the store plus the apply.
pub struct Fsm {
    pub(crate) store: Store,
    /// Limits a restored archive must stay within.
    pub(crate) restore_limits: RestoreLimits,
    /// See [`Fsm::saved_size`].
    pub(crate) size: SavedSize,
    /// See [`Fsm::with_state_limits`].
    ceiling: RestoreLimits,
    /// Whether a write was refused by the size and the state is still near the limit; for the log
    /// lines alone, no decision reads it.
    full: bool,
}

/// How an entry is judged that leaves the state above the write limit (ruling M4d-Q100): by what
/// its request carries, not by what the state makes of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    /// It frees: it always applies.
    Frees,
    /// It keeps up what is there: it applies up to the ceiling.
    Upkeep,
    /// A registration that is upkeep if it adds no node, service or check and changes no node.
    Registers,
    /// Anything else: it applies up to the ceiling if the state does not grow.
    Writes,
}

/// Whether `req` is what the leader writes for a member (`server.md` §5.1, §5.2): the node, its
/// `serfHealth` and at most the `consul` service.
fn is_member(req: &RegisterRequest) -> bool {
    let health = |c: &HealthCheck| c.check_id == "serfHealth" && c.service_id.is_empty();
    let consul = |s: &NodeService| s.id == "consul" && s.service == "consul";
    req.check.as_deref().is_some_and(health)
        && req.checks.as_ref().is_none_or(Vec::is_empty)
        && req.service.as_deref().is_none_or(consul)
}

/// Whether the KV operation `op` stores nothing of its request but the key of a tombstone. An
/// `unlock` stores its value (`http-api.md` §4.5).
fn kv_frees(op: &str) -> bool {
    matches!(op, "delete" | "delete-cas" | "delete-tree")
}

/// Whether `op` only frees, reads or checks.
fn op_frees(op: &TxnOp) -> bool {
    let verb = |v: &str| matches!(v, "get" | "delete" | "delete-cas");
    let kv = |v: &str| {
        kv_frees(v)
            || matches!(v, "get" | "get-tree" | "get-or-empty")
            || matches!(v, "check-index" | "check-session" | "check-not-exists")
    };
    op.kv.as_ref().is_none_or(|o| kv(&o.verb))
        && op.node.as_ref().is_none_or(|o| verb(&o.verb))
        && op.service.as_ref().is_none_or(|o| verb(&o.verb))
        && op.check.as_ref().is_none_or(|o| verb(&o.verb))
        && op.session.as_ref().is_none_or(|o| verb(&o.verb))
}

/// Whether an entry of `class` that takes the size of the state from `before` to `after` applies
/// (ruling M4d-Q100). A function of the state, the entry and constants alone, as every server
/// must answer alike.
fn fits(class: Class, before: SavedSize, after: SavedSize, ceiling: RestoreLimits) -> bool {
    class == Class::Frees
        || !after.over(write_limit(ceiling))
        || !after.over(ceiling) && (class == Class::Upkeep || !after.exceeds(before))
}

impl Default for Fsm {
    fn default() -> Self {
        let store = Store::default();
        Self {
            // The two small records of an empty state always encode.
            size: saved_size(&store.snapshot(), u64::MAX).unwrap_or_default(),
            store,
            restore_limits: DEFAULT_RESTORE_LIMITS,
            ceiling: STATE_CEILING,
            full: false,
        }
    }
}

fn decode<T: DeserializeOwned>(kind: MessageType, body: &[u8]) -> Result<T, ApplyError> {
    kiyome_codec::from_slice(body).map_err(|source| ApplyError::Decode { kind, source })
}

impl Fsm {
    /// An empty state machine at index 0.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// This state machine with `limits` for the archives
    /// [`restore`](Self::restore) reads, instead of
    /// [`DEFAULT_RESTORE_LIMITS`].
    #[must_use]
    pub fn with_restore_limits(mut self, limits: RestoreLimits) -> Self {
        self.restore_limits = limits;
        self
    }

    /// This state machine with `ceiling` for the size of its state, instead of [`STATE_CEILING`];
    /// for tests. Replicated semantics: servers that differ in it answer the same entry
    /// differently.
    #[must_use]
    pub fn with_state_limits(mut self, ceiling: RestoreLimits) -> Self {
        self.ceiling = ceiling;
        self
    }

    /// The latest committed state.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        self.store.snapshot()
    }

    /// The size of the state as [`saved_size`] counts it with the longest header, tracked entry
    /// by entry (ruling M4d-Q99).
    ///
    /// Replicated semantics, as [`saved_size`]: never corrected at run time, as servers would do
    /// it at different moments.
    #[must_use]
    pub fn saved_size(&self) -> SavedSize {
        self.size
    }

    /// A read handle that sees every later commit.
    #[must_use]
    pub fn reader(&self) -> Reader {
        self.store.reader()
    }

    /// Applies the entry at Raft `index`. `now_unix_nanos` only arms lock
    /// delays; no apply decision depends on it, so replicas stay identical.
    ///
    /// # Errors
    /// [`ApplyError`] for an entry that cannot be applied at all. A write the
    /// state rejects is `Ok(Applied::Error)`, not an error.
    pub fn apply(
        &mut self,
        index: u64,
        now_unix_nanos: u64,
        entry: &[u8],
    ) -> Result<Applied, ApplyError> {
        self.apply_for(index, now_unix_nanos, entry, true)
    }

    /// [`apply`](Self::apply), for somebody who reads the answer or for nobody. The state is the
    /// same in both cases; a transaction without a reader has neither results nor texts of errors.
    ///
    /// # Errors
    /// As for [`apply`](Self::apply).
    pub fn apply_for(
        &mut self,
        index: u64,
        now_unix_nanos: u64,
        entry: &[u8],
        read: bool,
    ) -> Result<Applied, ApplyError> {
        let (&first, body) = entry.split_first().ok_or(ApplyError::Empty)?;
        let Some(kind) = MessageType::from_id(first & !IGNORE_UNKNOWN_FLAG) else {
            return if first & IGNORE_UNKNOWN_FLAG != 0 {
                Ok(Applied::None)
            } else {
                Err(ApplyError::UnknownType(first))
            };
        };
        match kind {
            M::Register
            | M::Deregister
            | M::Kvs
            | M::Session
            | M::Tombstone
            | M::CoordinateBatchUpdate
            | M::PreparedQuery
            | M::Txn
            | M::Autopilot
            | M::SystemMetadata
            | M::FeatureGates => {}
            M::RaftLogVerifierCheckpoint => return Ok(Applied::None),
            _ => return Err(ApplyError::Unsupported(kind)),
        }
        let before = self.store.snapshot();
        let mut w = write(&mut self.store, index)?;
        w.set_now(now_unix_nanos);
        if !read {
            w.set_unanswered();
        }
        let (applied, class) = run(kind, &mut w, body)?;
        match applied {
            // Dropping `w` discards the entry and consumes no store index.
            applied @ (Applied::Error(_)
            | Applied::Txn(TxnResponse {
                errors: Some(_), ..
            })) => Ok(applied),
            applied => {
                let changes = changes(&before, w.state());
                let class = match class {
                    Class::Registers if !changes.creates && changes.nodes.is_empty() => {
                        Class::Upkeep
                    }
                    class => class,
                };
                let size = match size_after(self.size, &before, w.state(), &changes) {
                    Ok(size) => size,
                    // No entry that decodes is known to do this. An object that does not encode
                    // cannot be saved, so its write is refused, alike on every server.
                    Err(e) => return Ok(Applied::Error(e.to_string())),
                };
                if !fits(class, self.size, size, self.ceiling) {
                    if !std::mem::replace(&mut self.full, true) {
                        // unsu text
                        tracing::error!(size = ?self.size, "state size limit reached, refusing writes");
                    }
                    return Ok(Applied::Error(STATE_FULL.to_owned()));
                }
                w.commit();
                self.size = size;
                if self.full && !size.over(relief(self.ceiling)) {
                    self.full = false;
                    // unsu text
                    tracing::info!(
                        ?size,
                        "state size is below its limit, accepting writes again"
                    );
                }
                Ok(applied)
            }
        }
    }
}

/// Runs the entry on `w`; also how it is judged by the size of the state.
fn run(kind: MessageType, w: &mut Write<'_>, body: &[u8]) -> Result<(Applied, Class), ApplyError> {
    fn done<T>(r: Result<T, unsu_state::StateError>, ok: impl FnOnce(T) -> Applied) -> Applied {
        r.map_or_else(|e| Applied::Error(e.to_string()), ok)
    }
    fn frees_if(frees: bool) -> Class {
        if frees { Class::Frees } else { Class::Writes }
    }
    Ok(match kind {
        M::Register => {
            let req = decode::<RegisterRequest>(kind, body)?;
            let class = if is_member(&req) {
                Class::Upkeep
            } else {
                Class::Registers
            };
            let applied = done(w.ensure_registration(&req), |()| Applied::None);
            (applied, class)
        }
        M::Deregister => {
            let req = decode::<DeregisterRequest>(kind, body)?;
            (done(w.deregister(&req), |()| Applied::None), Class::Frees)
        }
        M::Kvs => {
            let req = decode::<KVSRequest>(kind, body)?;
            let applied = done(w.kvs_apply(&req), Applied::Bool);
            (applied, frees_if(kv_frees(&req.op)))
        }
        M::Session => {
            let req = decode::<SessionRequest>(kind, body)?;
            let applied = done(w.session_apply(&req), Applied::Id);
            (applied, frees_if(req.op == "destroy"))
        }
        M::Tombstone => {
            w.tombstone_reap(&decode::<TombstoneRequest>(kind, body)?);
            (Applied::None, Class::Frees)
        }
        M::CoordinateBatchUpdate => {
            w.coordinate_batch_update(&decode::<Coordinates>(kind, body)?.unwrap_or_default());
            (Applied::None, Class::Upkeep)
        }
        M::PreparedQuery => {
            let req = decode::<PreparedQueryRequest>(kind, body)?;
            let applied = done(w.prepared_query_apply(&req), Applied::Id);
            (applied, frees_if(req.op == "delete"))
        }
        M::Txn => {
            let req = decode::<TxnRequest>(kind, body)?;
            let answer = match w.txn(&req) {
                Ok(results) => TxnResponse {
                    results,
                    ..TxnResponse::default()
                },
                Err(errors) => TxnResponse {
                    errors,
                    ..TxnResponse::default()
                },
            };
            let frees = req.ops.iter().flatten().all(op_frees);
            (Applied::Txn(answer), frees_if(frees))
        }
        M::Autopilot => {
            let req = decode::<AutopilotSetConfigRequest>(kind, body)?;
            let applied = done(w.autopilot_set_config(&req), Applied::Bool);
            (applied, Class::Upkeep)
        }
        M::SystemMetadata => {
            let req = decode::<SystemMetadataRequest>(kind, body)?;
            let applied = done(w.system_metadata_apply(&req), |()| Applied::None);
            (applied, Class::Writes)
        }
        M::FeatureGates => {
            let req = decode::<FeatureGateStateRequest>(kind, body)?;
            // ruling: M13-Q16: as autopilot's configuration, which is of bounded size too.
            (Applied::Bool(w.feature_gates_apply(&req)), Class::Upkeep)
        }
        _ => return Err(ApplyError::Unsupported(kind)),
    })
}
