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
use unsu_state::{Reader, Snapshot, Store, Write, write};

use crate::size::{SavedSize, saved_size, size_after};
use crate::snapshot::{DEFAULT_RESTORE_LIMITS, RestoreLimits};
use unsu_structs::{
    AutopilotSetConfigRequest, Coordinates, DeregisterRequest, KVSRequest, PreparedQueryRequest,
    RegisterRequest, SessionRequest, SystemMetadataRequest, TombstoneRequest, TxnRequest,
    TxnResponse,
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
}

/// Every type, indexed by ID.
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

impl MessageType {
    /// The type with this ID, if the table has it.
    #[must_use]
    pub fn from_id(id: u8) -> Option<Self> {
        ALL.get(usize::from(id)).copied()
    }

    /// The ID.
    #[must_use]
    pub fn id(self) -> u8 {
        self as u8
    }
}

/// What an applied entry answers the submitter with.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Applied {
    /// Nothing to answer (registrations, tombstones, coordinates, metadata,
    /// the no-op checkpoint, a skipped unknown type).
    None,
    /// A KV or autopilot answer.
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
}

impl Default for Fsm {
    fn default() -> Self {
        let store = Store::default();
        Self {
            // The two small records of an empty state always encode.
            size: saved_size(&store.snapshot(), u64::MAX).unwrap_or_default(),
            store,
            restore_limits: DEFAULT_RESTORE_LIMITS,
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
            | M::SystemMetadata => {}
            M::RaftLogVerifierCheckpoint => return Ok(Applied::None),
            _ => return Err(ApplyError::Unsupported(kind)),
        }
        let before = self.store.snapshot();
        let mut w = write(&mut self.store, index)?;
        w.set_now(now_unix_nanos);
        match run(kind, &mut w, body)? {
            // Dropping `w` discards the entry and consumes no store index.
            applied @ (Applied::Error(_)
            | Applied::Txn(TxnResponse {
                errors: Some(_), ..
            })) => Ok(applied),
            applied => {
                let size = match size_after(self.size, &before, w.state()) {
                    Ok(size) => size,
                    // No entry that decodes is known to do this. An object that does not encode
                    // cannot be saved, so its write is refused, alike on every server.
                    Err(e) => return Ok(Applied::Error(e.to_string())),
                };
                w.commit();
                self.size = size;
                Ok(applied)
            }
        }
    }
}

fn run(kind: MessageType, w: &mut Write<'_>, body: &[u8]) -> Result<Applied, ApplyError> {
    fn done<T>(r: Result<T, unsu_state::StateError>, ok: impl FnOnce(T) -> Applied) -> Applied {
        r.map_or_else(|e| Applied::Error(e.to_string()), ok)
    }
    Ok(match kind {
        M::Register => done(
            w.ensure_registration(&decode::<RegisterRequest>(kind, body)?),
            |()| Applied::None,
        ),
        M::Deregister => done(
            w.deregister(&decode::<DeregisterRequest>(kind, body)?),
            |()| Applied::None,
        ),
        M::Kvs => done(
            w.kvs_apply(&decode::<KVSRequest>(kind, body)?),
            Applied::Bool,
        ),
        M::Session => done(
            w.session_apply(&decode::<SessionRequest>(kind, body)?),
            Applied::Id,
        ),
        M::Tombstone => {
            w.tombstone_reap(&decode::<TombstoneRequest>(kind, body)?);
            Applied::None
        }
        M::CoordinateBatchUpdate => {
            w.coordinate_batch_update(&decode::<Coordinates>(kind, body)?.unwrap_or_default());
            Applied::None
        }
        M::PreparedQuery => done(
            w.prepared_query_apply(&decode::<PreparedQueryRequest>(kind, body)?),
            Applied::Id,
        ),
        M::Txn => match w.txn(&decode::<TxnRequest>(kind, body)?) {
            Ok(results) => Applied::Txn(TxnResponse {
                results,
                ..TxnResponse::default()
            }),
            Err(errors) => Applied::Txn(TxnResponse {
                errors,
                ..TxnResponse::default()
            }),
        },
        M::Autopilot => done(
            w.autopilot_set_config(&decode::<AutopilotSetConfigRequest>(kind, body)?),
            Applied::Bool,
        ),
        M::SystemMetadata => done(
            w.system_metadata_apply(&decode::<SystemMetadataRequest>(kind, body)?),
            |()| Applied::None,
        ),
        _ => return Err(ApplyError::Unsupported(kind)),
    })
}
