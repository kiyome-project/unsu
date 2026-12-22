//! The replicated state machine (spec 05 §1; RFT-003, FSM-2, FSM-3).
//!
//! - **Indexes (M4c-Q12, Q36).** A write at log index `i` applies at store
//!   index `i + base`. Blank and membership entries, and a write the state
//!   rejects, advance only the applied log ID. `base` travels in each
//!   snapshot's openraft ID, `<base>-<term>-<index>-<n>`.
//! - **Halts (FSM-2, M4c-Q26).** An entry `Fsm::apply` cannot apply, or a
//!   snapshot install that fails, sets the [`HaltCell`] and returns a
//!   `StorageError`, so openraft stops; a halted machine applies nothing.
//! - **Snapshots (M4c-Q14, Q28, Q31).** A build takes the state on the apply
//!   path and writes the Consul archive off it, in `spawn_blocking`. The
//!   directory holds `<n>.snap` (the archive, mode 0600) and `<n>.json`
//!   (openraft's metadata, written last); `n` counts up and the two newest
//!   pairs are kept. Opening removes leftovers of an interrupted write and
//!   loads the newest pair that reads, falling back to the older one.

// openraft's storage traits are async; the state store is synchronous.
#![allow(clippy::unused_async_trait_impl)]

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use kiyome_core::Clock;
use kiyome_raft::openraft::storage::RaftStateMachine;
use kiyome_raft::openraft::{
    AnyError, BasicNode, Entry, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, Snapshot,
    SnapshotMeta, StorageError, StorageIOError, StoredMembership,
};
use kiyome_snapshot::{Configuration, Server};
use unsu_fsm::{Applied, Fsm, NO_RESTORE_LIMITS, RestoreLimits, SnapshotError, save_snapshot};

use super::{Committed, LogEntry, SnapshotBuf, TypeConfig};

type Meta = SnapshotMeta<u128, BasicNode>;

/// How many snapshot pairs are kept.
// ruling: M4c-Q14
const KEEP: usize = 2;

/// The first reason the machine halted (FSM-2). Clones share it.
#[derive(Debug, Clone, Default)]
pub struct HaltCell(Arc<OnceLock<String>>);

impl HaltCell {
    /// Why the machine halted, if it did.
    #[must_use]
    pub fn get(&self) -> Option<&str> {
        self.0.get().map(String::as_str)
    }

    /// Records `reason` unless a reason is recorded already.
    fn set(&self, reason: String) {
        // The first reason stays.
        let _ = self.0.set(reason);
    }
}

/// Writes a snapshot archive of `snap` with `meta` to `out`.
pub trait SnapshotWriter: Send + Sync + 'static {
    /// Writes the archive.
    ///
    /// # Errors
    /// [`SnapshotError`] if the archive cannot be written.
    fn write(
        &self,
        snap: &unsu_state::Snapshot,
        meta: &kiyome_snapshot::SnapshotMeta,
        out: &mut File,
    ) -> Result<(), SnapshotError>;
}

/// The Consul archive of `unsu_fsm::save_snapshot` (`snapshot.md` §1).
#[derive(Debug, Clone, Copy, Default)]
pub struct ConsulArchive;

impl SnapshotWriter for ConsulArchive {
    fn write(
        &self,
        snap: &unsu_state::Snapshot,
        meta: &kiyome_snapshot::SnapshotMeta,
        out: &mut File,
    ) -> Result<(), SnapshotError> {
        // The tar mtime is the ID's time (M4c-Q31), `<term>-<index>-<unix millis>` (§2).
        let millis = meta
            .id
            .rsplit('-')
            .next()
            .and_then(|m| m.parse::<u64>().ok());
        save_snapshot(snap, out, meta, millis.unwrap_or(0) / 1000).map(drop)
    }
}

/// Why the machine could not load or keep a snapshot.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MachineError {
    /// The snapshot directory.
    #[error("snapshot directory: {0}")]
    Io(#[from] io::Error),
    /// A snapshot's openraft metadata.
    #[error("snapshot metadata: {0}")]
    Meta(#[from] serde_json::Error),
    /// The archive, or the state in it.
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
    /// A snapshot ID that is not `<base>-<term>-<index>-<n>`.
    #[error("snapshot ID {0:?} is not <base>-<term>-<index>-<n>")]
    SnapshotId(String),
    /// No snapshot pair number is left: a pair is numbered `u64::MAX`.
    #[error("snapshot pair numbers are exhausted")]
    PairsExhausted,
}

struct Inner {
    fsm: Fsm,
    applied: Option<LogId<u128>>,
    membership: StoredMembership<u128, BasicNode>,
    base: u64,
    /// The number of the next snapshot pair.
    next: u64,
}

impl Inner {
    /// Draws the next pair number. Callers draw it under the same lock in
    /// which they capture or replace the state, so a higher number always
    /// holds the same or newer state: a build beside an install cannot
    /// publish older state above the installed pair, which openraft may
    /// have purged the log behind.
    fn draw(&mut self) -> Result<u64, MachineError> {
        let n = self.next;
        self.next = n.checked_add(1).ok_or(MachineError::PairsExhausted)?;
        Ok(n)
    }
}

/// The replicated state machine over [`Fsm`]. Clones share it; see the
/// module docs.
#[derive(Clone)]
pub struct Machine {
    inner: Arc<Mutex<Inner>>,
    reader: unsu_state::Reader,
    dir: Arc<Path>,
    /// Held while pairs are published, read or removed.
    files: Arc<Mutex<()>>,
    /// For user restores, and installs from unverified peers (rulings M4c-Q51, M4c-Q53).
    limits: RestoreLimits,
    /// Whether Raft peers are authenticated servers (ruling M4c-Q53).
    verified_peers: bool,
    halt: HaltCell,
    clock: Arc<dyn Clock>,
    writer: Arc<dyn SnapshotWriter>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Machine {
    /// The machine keeping its snapshots in `dir`, from whose newest
    /// readable snapshot it starts. User restores
    /// ([`restore_user`](Self::restore_user)) must stay within `limits`,
    /// and so must installs from the leader unless
    /// [`with_verified_peers`](Self::with_verified_peers); its own pairs
    /// need not (rulings M4c-Q51, M4c-Q53). `clock` dates the snapshots it
    /// builds.
    ///
    /// # Errors
    /// [`MachineError`] when the directory cannot be read, or no pair in it
    /// loads.
    pub fn open(
        dir: &Path,
        limits: RestoreLimits,
        halt: HaltCell,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, MachineError> {
        fs::create_dir_all(dir)?;
        tidy(dir)?;
        let pairs = pairs(dir)?;
        let fsm = Fsm::new();
        let machine = Self {
            reader: fsm.reader(),
            inner: Arc::new(Mutex::new(Inner {
                fsm,
                applied: None,
                membership: StoredMembership::default(),
                base: 0,
                // A pair numbered u64::MAX refuses the open: no number is left after it.
                next: match pairs.last() {
                    Some(n) => n.checked_add(1).ok_or(MachineError::PairsExhausted)?,
                    None => 1,
                },
            })),
            dir: Arc::from(dir),
            files: Arc::default(),
            limits,
            verified_peers: false,
            halt,
            clock,
            writer: Arc::new(ConsulArchive),
        };
        let mut loaded = Ok(());
        let mut unreadable = Vec::new();
        for &n in pairs.iter().rev() {
            // ruling: M4c-Q51: the node's own pairs are not limited.
            loaded = read_pair(dir, n)
                .and_then(|(meta, data)| machine.load(&meta, &data, NO_RESTORE_LIMITS).map(drop));
            match &loaded {
                Ok(()) => break,
                Err(e) if is_corrupt(e) => unreadable.push(n),
                // A failing read may pass: that pair stays (ruling M4c-Q51).
                Err(_) => {}
            }
        }
        loaded?;
        // Newer pairs that do not load go, so openraft is served the loaded
        // one; the next open tidies their archives.
        for n in unreadable {
            fs::remove_file(path(dir, n, "json"))?;
        }
        Ok(machine)
    }

    /// This machine with `writer` for the archives it builds, instead of
    /// [`ConsulArchive`].
    #[must_use]
    pub fn with_writer(mut self, writer: Arc<dyn SnapshotWriter>) -> Self {
        self.writer = writer;
        self
    }

    /// This machine with installs from the leader unlimited when `verified`, that is when every
    /// Raft peer is authenticated as a server (`verify_server_hostname` with TLS); otherwise an
    /// install and its receive buffer are held to the restore limits (ruling M4c-Q53).
    #[must_use]
    pub fn with_verified_peers(mut self, verified: bool) -> Self {
        self.verified_peers = verified;
        self
    }

    /// The limits of an install from the leader (ruling M4c-Q53).
    fn install_limits(&self) -> RestoreLimits {
        if self.verified_peers {
            NO_RESTORE_LIMITS
        } else {
            self.limits
        }
    }

    /// The committed state.
    #[must_use]
    pub fn reader(&self) -> unsu_state::Reader {
        self.reader.clone()
    }

    /// The last applied log ID.
    #[must_use]
    pub fn applied(&self) -> Option<LogId<u128>> {
        lock(&self.inner).applied
    }

    /// The store's index.
    #[must_use]
    pub fn store_index(&self) -> u64 {
        self.reader.snapshot().index()
    }

    /// What a log index is added to for its store index (M4c-Q36).
    #[must_use]
    pub fn base(&self) -> u64 {
        lock(&self.inner).base
    }

    /// Replaces the state with a user's archive (M4c-2's `0x05`), within the
    /// restore limits (ruling M4c-Q51). A refused archive changes nothing.
    ///
    /// # Errors
    /// [`MachineError::Snapshot`] when the archive is refused.
    pub fn restore_user(
        &self,
        archive: &[u8],
    ) -> Result<kiyome_snapshot::SnapshotMeta, MachineError> {
        Ok(lock(&self.inner).fsm.restore_within(archive, self.limits)?)
    }

    /// Replaces the state with the archive `data` that `meta` describes, and
    /// returns the pair number to keep it under (drawn in the same lock). A
    /// refused archive changes nothing.
    fn load(&self, meta: &Meta, data: &[u8], limits: RestoreLimits) -> Result<u64, MachineError> {
        let base = base_of(&meta.snapshot_id)
            .ok_or_else(|| MachineError::SnapshotId(meta.snapshot_id.clone()))?;
        let mut inner = lock(&self.inner);
        match inner.fsm.restore_within(data, limits) {
            // Index 0: no write precedes the snapshot's last log ID, and this
            // store is at an earlier log ID (or is new), so it is empty too.
            Ok(_) | Err(SnapshotError::Install(kiyome_state::Error::ZeroIndex)) => {}
            Err(e) => return Err(e.into()),
        }
        inner.applied = meta.last_log_id;
        inner.membership = meta.last_membership.clone();
        inner.base = base;
        inner.draw()
    }

    /// Publishes snapshot pair `n`, whose archive is written to its
    /// temporary file already, with `meta`; then removes all but the newest
    /// pairs.
    fn publish(&self, n: u64, meta: &Meta) -> Result<(), MachineError> {
        let json = serde_json::to_vec(meta)?;
        write_synced(&tmp(&path(&self.dir, n, "json")), |f| {
            Ok(f.write_all(&json)?)
        })?;
        let _files = lock(&self.files);
        // The `.json` last: a pair is complete once it is there.
        for ext in ["snap", "json"] {
            let to = path(&self.dir, n, ext);
            fs::rename(tmp(&to), to)?;
        }
        File::open(&self.dir)?.sync_all()?;
        for old in pairs(&self.dir)?.iter().rev().skip(KEEP) {
            fs::remove_file(path(&self.dir, *old, "json"))?;
            fs::remove_file(path(&self.dir, *old, "snap"))?;
        }
        Ok(())
    }

    /// The newest snapshot pair on disk.
    fn newest(&self) -> Result<Option<(Meta, Vec<u8>)>, MachineError> {
        let _files = lock(&self.files);
        pairs(&self.dir)?
            .pop()
            .map(|n| read_pair(&self.dir, n))
            .transpose()
    }
}

/// Whether `e` means the pair itself is bad, so a newer pair that fails
/// this way may be removed; a read or limit failure keeps it (ruling
/// M4c-Q51).
fn is_corrupt(e: &MachineError) -> bool {
    !matches!(
        e,
        MachineError::Io(_)
            | MachineError::PairsExhausted
            | MachineError::Snapshot(SnapshotError::Budget { .. } | SnapshotError::TooLarge { .. })
    )
}

/// The archive metadata of a snapshot at store index `index` (`snapshot.md`
/// §2): the term of the last applied log ID, and the voters (M4c-Q28).
fn archive_meta(meta: &Meta, index: u64, unix_millis: u64) -> kiyome_snapshot::SnapshotMeta {
    let m = &meta.last_membership;
    let servers = m
        .voter_ids()
        .map(|id| Server {
            suffrage: 0,
            id: uuid(id),
            address: m
                .membership()
                .get_node(&id)
                .map(|n| n.addr.clone())
                .unwrap_or_default(),
        })
        .collect();
    kiyome_snapshot::SnapshotMeta::new(
        meta.last_log_id.map_or(0, |id| id.leader_id.term),
        index,
        unix_millis,
        Configuration { servers },
        m.log_id().map_or(0, |id| id.index),
    )
}

/// A node ID as its UUID string.
fn uuid(id: u128) -> String {
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        id >> 96,
        (id >> 80) & 0xffff,
        (id >> 64) & 0xffff,
        (id >> 48) & 0xffff,
        id & 0xffff_ffff_ffff
    )
}

/// The base in a snapshot ID `<base>-<term>-<index>-<n>`.
fn base_of(id: &str) -> Option<u64> {
    let parts: Vec<u64> = id
        .split('-')
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    match parts[..] {
        [base, _, _, _] => Some(base),
        _ => None,
    }
}

/// The snapshot pair `n` in `dir`.
fn read_pair(dir: &Path, n: u64) -> Result<(Meta, Vec<u8>), MachineError> {
    let meta = serde_json::from_slice(&fs::read(path(dir, n, "json"))?)?;
    Ok((meta, fs::read(path(dir, n, "snap"))?))
}

fn path(dir: &Path, n: u64, ext: &str) -> PathBuf {
    dir.join(format!("{n:020}.{ext}"))
}

fn tmp(to: &Path) -> PathBuf {
    let mut tmp = OsString::from(to);
    tmp.push(".tmp");
    tmp.into()
}

/// Creates `to` with mode 0600 (it may hold the CA key, SEC-004), fills it
/// with `write` and syncs it.
fn write_synced(
    to: &Path,
    write: impl FnOnce(&mut File) -> Result<(), MachineError>,
) -> Result<(), MachineError> {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(to)?;
    write(&mut file)?;
    Ok(file.sync_all()?)
}

/// The numbers of the complete snapshot pairs in `dir`, oldest first.
fn pairs(dir: &Path) -> io::Result<Vec<u64>> {
    let mut pairs = Vec::new();
    for e in fs::read_dir(dir)? {
        let name = e?.file_name();
        let n = name.to_str().and_then(|n| n.strip_suffix(".json"));
        if let Some(n) = n.and_then(|n| n.parse().ok()) {
            pairs.push(n);
        }
    }
    pairs.sort_unstable();
    Ok(pairs)
}

/// Removes what an interrupted write or removal left in `dir`: temporary
/// files, and either file of a pair without the other.
fn tidy(dir: &Path) -> io::Result<()> {
    let names: Vec<String> = fs::read_dir(dir)?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .collect();
    for name in &names {
        let stray = match name.rsplit_once('.') {
            Some((_, "tmp")) => true,
            Some((n, "snap")) => !names.contains(&format!("{n}.json")),
            Some((n, "json")) => !names.contains(&format!("{n}.snap")),
            _ => false,
        };
        if stray {
            fs::remove_file(dir.join(name))?;
        }
    }
    Ok(())
}

fn write_error(e: &MachineError) -> StorageError<u128> {
    StorageIOError::write_snapshot(None, AnyError::new(e)).into()
}

fn read_error(e: &MachineError) -> StorageError<u128> {
    StorageIOError::read_snapshot(None, AnyError::new(e)).into()
}

impl RaftSnapshotBuilder<TypeConfig> for Machine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<u128>> {
        let (n, snap, meta) = {
            let mut inner = lock(&self.inner);
            let n = inner.draw().map_err(|e| write_error(&e))?;
            let (term, index) = inner
                .applied
                .map_or((0, 0), |id| (id.leader_id.term, id.index));
            let meta = Meta {
                last_log_id: inner.applied,
                last_membership: inner.membership.clone(),
                snapshot_id: format!("{}-{term}-{index}-{n}", inner.base),
            };
            (n, inner.fsm.snapshot(), meta)
        };
        let millis = u64::try_from(self.clock.now().as_millisecond()).unwrap_or(0);
        let archive = archive_meta(&meta, snap.index(), millis);
        let (this, built) = (self.clone(), meta.clone());
        // Off the apply path, outside every lock until the pair is published.
        let data = tokio::task::spawn_blocking(move || {
            let file = tmp(&path(&this.dir, n, "snap"));
            write_synced(&file, |f| Ok(this.writer.write(&snap, &archive, f)?))?;
            let data = fs::read(&file)?;
            this.publish(n, &built).map(|()| data)
        })
        .await
        .map_err(|e| MachineError::Io(io::Error::other(e)))
        .and_then(|r| r)
        .map_err(|e| write_error(&e))?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(SnapshotBuf::from_vec(data)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u128>>, StoredMembership<u128, BasicNode>), StorageError<u128>> {
        let inner = lock(&self.inner);
        Ok((inner.applied, inner.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Committed>, StorageError<u128>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut inner = lock(&self.inner);
        let mut out = Vec::new();
        for entry in entries {
            let log_id = entry.log_id;
            let applied = match (self.halt.get(), entry.payload) {
                (Some(reason), _) => Err(reason.to_owned()),
                (
                    None,
                    EntryPayload::Normal(LogEntry::Fsm {
                        now_unix_nanos,
                        entry,
                    }),
                ) => match log_id.index.checked_add(inner.base) {
                    Some(index) => inner
                        .fsm
                        .apply(index, now_unix_nanos, &entry)
                        .map_err(|e| e.to_string()),
                    None => Err(format!("log index {} plus base overflows", log_id.index)),
                },
                (None, EntryPayload::Membership(m)) => {
                    inner.membership = StoredMembership::new(Some(log_id), m);
                    Ok(Applied::None)
                }
                (None, EntryPayload::Blank) => Ok(Applied::None),
            };
            match applied {
                Ok(applied) => {
                    inner.applied = Some(log_id);
                    // ruling: M4c-Q64: the store index after the apply.
                    let index = inner.fsm.snapshot().index();
                    out.push(Committed { applied, index });
                }
                Err(reason) => {
                    self.halt.set(reason.clone());
                    return Err(StorageIOError::apply(log_id, AnyError::error(reason)).into());
                }
            }
        }
        Ok(out)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<SnapshotBuf>, StorageError<u128>> {
        // ruling: M4c-Q53, M4c-Q15: the buffer holds the compressed archive, under the
        // limits of the install.
        let a = self.install_limits().archive;
        let max = a
            .state_bin
            .saturating_add(a.small_member.saturating_mul(2))
            .saturating_add(1 << 20);
        Ok(Box::new(SnapshotBuf::new(max)))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        snapshot: Box<SnapshotBuf>,
    ) -> Result<(), StorageError<u128>> {
        let data = snapshot.into_inner();
        // ruling: M4c-Q26; openraft stops on either error, so both halt.
        let halt = |what: &str, e: MachineError| {
            self.halt.set(format!("snapshot install {what}: {e}"));
            write_error(&e)
        };
        let n = self
            .load(meta, &data, self.install_limits())
            .map_err(|e| halt("refused", e))?;
        write_synced(&tmp(&path(&self.dir, n, "snap")), |f| {
            Ok(f.write_all(&data)?)
        })
        .and_then(|()| self.publish(n, meta))
        .map_err(|e| halt("failed", e))
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<u128>> {
        let newest = self.newest().map_err(|e| read_error(&e))?;
        Ok(newest.map(|(meta, data)| Snapshot {
            meta,
            snapshot: Box::new(SnapshotBuf::from_vec(data)),
        }))
    }
}
