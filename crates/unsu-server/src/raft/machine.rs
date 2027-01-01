//! The replicated state machine (spec 05 §1; RFT-003, FSM-2, FSM-3).
//!
//! - **Indexes (M4c-Q12, Q36).** A write at log index `i` applies at store
//!   index `i + base`. Blank and membership entries, and a write the state
//!   rejects, advance only the applied log ID. `base` travels in each
//!   snapshot's openraft ID, `<base>-<term>-<index>-<n>`.
//! - **Halts (FSM-2, M4c-Q26, M8-Q5).** An entry `Fsm::apply` cannot apply, a
//!   snapshot install that fails, or a restore that this server cannot take though its leader
//!   did, sets the [`HaltCell`] and returns a `StorageError`, so openraft stops; a halted machine
//!   applies nothing.
//! - **Snapshots (M4c-Q14, Q28, Q31, M4d-Q80).** The state is captured under
//!   the lock, checked against the apply ceiling, and that capture written as
//!   a Consul archive off the apply path, in `spawn_blocking`. The
//!   directory holds `<n>.snap` (the archive, mode 0600) and `<n>.json`
//!   (a checksum and openraft's metadata, written last); `n` counts up and
//!   the two newest pairs are kept. Opening removes leftovers of an
//!   interrupted write and loads the newest pair, falling back to the older one
//!   when it is corrupt, but refuses a whole pair in a form this version does not
//!   know, or with a state it refuses, and a pair whose files cannot be read. An
//!   archive is written while the state is encoded, and openraft reads a pair
//!   from its files, so neither is held in memory (ruling M4d-Q101).
//! - **User restores (M4c-Q91, Q104).** `RestorePart` entries stage an
//!   archive in the file `staging`, up to a cluster-wide ceiling; a `Restore`
//!   entry decodes it from there under the cluster-wide apply limits (M4c-Q115),
//!   not the node's own, and installs it at log index `r` with
//!   `base = max(base, A + 1 - r)` for the archive `Index` `A` (M4c-Q36). A
//!   snapshot taken while a staging is open carries it: its ID ends in
//!   `-<id as 32 hex digits>-<len>`, the pair keeps `<n>.stage`, and its data
//!   is the archive followed by the staged bytes.
//! - **Decoding (ruling M5-Q76).** An archive is read twice and decoded record by
//!   record: from its file at a start and for a `Restore` entry, from memory, as
//!   it came, for an install and a user's check. That takes no lock, and for
//!   entries and installs it runs in `spawn_blocking`, so reads go on with the
//!   old state. The lock is held to put the new state in place. openraft applies
//!   and installs one after the other, so no write is lost in between.
//! - **Syncs.** The lock of the state is held while the staging and the group's file are synced, and
//!   the lock of the files while a pair is published. So both are waited for off the workers only
//!   ([`in_place`], `spawn_blocking`), and what the workers ask has no part in them:
//!   [`Machine::applied`], [`Machine::group_entry_seen`] and [`Machine::reader`].

// openraft's storage traits are async; the state store is synchronous.
#![allow(clippy::unused_async_trait_impl)]

use std::cell::RefCell;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Seek as _, Write as _};
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, mpsc};

use kiyome_core::Clock;
use kiyome_raft::openraft::storage::RaftStateMachine;
use kiyome_raft::openraft::{
    AnyError, BasicNode, Entry, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, Snapshot,
    SnapshotMeta, StorageError, StorageIOError, StoredMembership,
};
use kiyome_snapshot::{ArchiveError, Configuration, EndError, Server, check_archive_end};
use sha2::{Digest as _, Sha256};
use tokio::sync::watch;
use unsu_config::Config;
use unsu_fsm::{
    Applied, Fsm, NO_RESTORE_LIMITS, PreparedRestore, RestoreLimits, SavedSize, SnapshotError,
    check_counted, check_save, prepare_restore, save_snapshot, saved_size,
};
use unsu_rpc::{BODY_MAX_DEPTH, BODY_MAX_STRUCTS, GROUP_LEN, group_hex};
use unsu_state::INSERTING_NODE;

use crate::group::GroupFile;
use crate::offload::in_place;
use crate::server::restore_limits;

use super::{
    APPLY_RESTORE_LIMITS, Committed, LogEntry, RESTORE_ARCHIVE_CEILING, SnapshotBuf, TypeConfig,
};

type Meta = SnapshotMeta<u128, BasicNode>;

/// How many snapshot pairs are kept.
// ruling: M4c-Q14
const KEEP: usize = 2;

/// The file of the open staging, in the snapshot directory (ruling M4c-Q104).
const STAGING: &str = "staging";

/// The name a user save's file has for a moment; [`tidy`] removes it after a crash in between.
const USER_SAVE: &str = "user-save.tmp";

/// The characters of a refused registration's text that are logged: more than two IDs, names and
/// addresses of usual length.
const REFUSAL_LOGGED: usize = 512; // unsu value

/// `text`, which can hold a catalog write's name, ID and address whole, as it is logged: cut at
/// [`REFUSAL_LOGGED`]. Log it with `?`: a name may hold control characters.
pub(crate) fn logged(text: &str) -> String {
    format!("{text:.REFUSAL_LOGGED$}")
}

/// The first reason the machine halted (FSM-2). Clones share it.
#[derive(Debug, Clone)]
pub struct HaltCell(Arc<(OnceLock<String>, watch::Sender<bool>)>);

impl Default for HaltCell {
    fn default() -> Self {
        Self(Arc::new((OnceLock::new(), watch::Sender::new(false))))
    }
}

impl HaltCell {
    /// Why the machine halted, if it did.
    #[must_use]
    pub fn get(&self) -> Option<&str> {
        self.0.0.get().map(String::as_str)
    }

    /// Turns `true` once the machine halted (ruling M4d-Q16).
    pub(crate) fn watch(&self) -> watch::Receiver<bool> {
        self.0.1.subscribe()
    }

    /// Records `reason` unless a reason is recorded already.
    pub(crate) fn set(&self, reason: String) {
        // The first reason stays.
        if self.0.0.set(reason).is_ok() {
            self.0.1.send_replace(true);
        }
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
        // ruling: M4d-Q75: a state past the apply ceiling is refused before it is built; the
        // backstop of the size check before each build (Q77).
        let ceiling = APPLY_RESTORE_LIMITS;
        save_snapshot(snap, out, meta, millis.unwrap_or(0) / 1000, ceiling).map(drop)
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
    /// A pair's `.json` that is not what was written.
    // unsu text
    #[error("snapshot metadata does not match its checksum")]
    MetaChecksum,
    /// A pair's `.json` of a version of unsu that wrote no checksum.
    // unsu text
    #[error("snapshot metadata without a checksum")]
    MetaNoChecksum,
    /// The archive, or the state in it.
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),
    /// A snapshot ID that is not `<base>-<term>-<index>-<n>[-<id>-<len>]`.
    #[error("snapshot ID {0:?} is not <base>-<term>-<index>-<n>[-<id>-<len>]")]
    SnapshotId(String),
    /// A user archive whose `Index` is above 2^62 and this server's own (ruling M5-Q93).
    // unsu text
    #[error(
        "the snapshot's Index {0} is too large to restore: it must be at most 2^62, or the index of this cluster"
    )]
    IndexTooLarge(u64),
    /// A user archive or staging longer than [`RESTORE_ARCHIVE_CEILING`] (ruling M4c-Q115).
    // unsu text
    #[error("snapshot archive is larger than the restore ceiling of {0} bytes")]
    ArchiveTooLarge(u64),
    /// Uncompressed bytes after the tar's end blocks.
    // rpc.md §9.17 r
    #[error("{0} unread uncompressed bytes remain")]
    Unread(u64),
    /// A user archive whose tar is not exactly the three members of `snapshot.md` §1, as
    /// regular files in that order (ruling M4c-Q116).
    // unsu text
    #[error("snapshot archive: {0}")]
    Archive(String),
    /// Bytes after the archive's gzip stream (ruling M4c-Q115).
    // unsu text
    #[error("snapshot archive has {0} bytes after its gzip stream")]
    AfterGzip(u64),
    /// The end of the archive's gzip stream, or what follows it, in Consul's words.
    // http-api.md §9.26
    #[error("{0}")]
    GzipEnd(&'static str),
    /// A user archive that ends early, after the tar header of `state.bin`.
    // http-api.md §9.26
    #[error("failed to read or write snapshot data: unexpected EOF")]
    CutState,
    /// A snapshot shorter than the staged length its ID names.
    #[error("snapshot {0:?} is shorter than its staged length")]
    ShortStage(String),
    /// One of this server's own pairs that is whole, not corrupt, so the older pair is no way out
    /// (ruling M4d-Q93).
    // unsu text
    #[error(
        "snapshot pair {0} is whole, but this version refuses it: {1}. If an older \
         version of unsu wrote it, reset the data directory of every server of the cluster; if a \
         newer one did, start that version again"
    )]
    RefusedState(u64, Box<Self>),
    /// No snapshot pair number is left: a pair is numbered `u64::MAX`.
    #[error("snapshot pair numbers are exhausted")]
    PairsExhausted,
}

struct Inner {
    fsm: Fsm,
    membership: StoredMembership<u128, BasicNode>,
    base: u64,
    /// The number of the next snapshot pair.
    next: u64,
    /// The open staging of a user restore; its bytes are in [`STAGING`].
    staging: Option<Staging>,
}

/// A user restore being staged (rulings M4c-Q91, Q104).
struct Staging {
    id: u128,
    len: u64,
    /// The log term of its first part.
    term: u64,
}

/// What applying one entry leaves to do.
enum Step {
    Done(Committed),
    /// A `Restore` entry whose staging matches: `len` bytes of `file` to decode.
    Decode {
        file: File,
        len: u64,
    },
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

/// What one snapshot holds, taken under one lock.
struct Captured {
    /// The pair number.
    n: u64,
    snap: unsu_state::Snapshot,
    /// The size of `snap` as the state machine tracked it.
    tracked: SavedSize,
    meta: Meta,
    /// The open staging's file and length.
    stage: Option<(File, u64)>,
}

impl Captured {
    fn check(&self, limits: RestoreLimits) -> Result<SavedSize, SnapshotError> {
        check_save(&self.snap, self.snap.index(), limits)
    }

    /// The size of the state as a full count gives it, with the longest header. Another tracked
    /// size is a bug, which is reported and left: servers that corrected it would do so at
    /// different moments and then answer differently (ruling M4d-Q99).
    fn count(&self) -> Result<SavedSize, SnapshotError> {
        let (tracked, counted) = (self.tracked, saved_size(&self.snap, u64::MAX)?);
        if tracked != counted {
            // unsu text
            tracing::error!(
                ?tracked,
                ?counted,
                "tracked state size differs from the count"
            );
        }
        debug_assert_eq!(
            tracked, counted,
            "tracked state size differs from the count"
        );
        Ok(counted)
    }
}

type Job = Box<dyn FnOnce() + Send>;

/// The one thread that decodes archives, until the last clone is gone (ruling M5-Q95). The C
/// library gives threads heaps of their own, and memory freed in one does not serve another: with
/// a new thread for each decode the process grew with every restore.
#[derive(Clone)]
struct DecodeThread(mpsc::Sender<Job>);

impl DecodeThread {
    fn start() -> io::Result<Self> {
        let (jobs, todo) = mpsc::channel::<Job>();
        std::thread::Builder::new()
            .name("restore".into())
            .spawn(move || todo.into_iter().for_each(|job| job()))?;
        Ok(Self(jobs))
    }

    /// Runs `f` there and waits for it; a panic goes on here, and the thread stays.
    fn run<T: Send + 'static>(&self, f: impl FnOnce() -> T + Send + 'static) -> T {
        let (done, result) = mpsc::channel();
        let job = move || {
            let _ = done.send(catch_unwind(AssertUnwindSafe(f)));
        };
        // Neither fails: the thread ends only after the last sender.
        let _ = self.0.send(Box::new(job));
        match result.recv() {
            Ok(Ok(out)) => out,
            Ok(Err(panic)) => resume_unwind(panic),
            Err(e) => resume_unwind(Box::new(e.to_string())),
        }
    }
}

/// The replicated state machine over [`Fsm`]. Clones share it; see the
/// module docs.
#[derive(Clone)]
pub struct Machine {
    /// Held over syncs, so no worker waits for it while an entry other than a write applies or a
    /// snapshot is installed.
    inner: Arc<Mutex<Inner>>,
    /// The last applied log ID. Changes only while `inner` is held, so it belongs to the state
    /// there; read alone it waits for no sync.
    applied: Arc<Mutex<Option<LogId<u128>>>>,
    /// See [`Machine::group_entry_seen`].
    group_entry_seen: Arc<AtomicBool>,
    reader: unsu_state::Reader,
    dir: Arc<Path>,
    /// Held while pairs are published, read or removed.
    files: Arc<Mutex<()>>,
    /// For user restores, and installs from unverified peers (rulings M4c-Q51, M4c-Q53).
    limits: RestoreLimits,
    /// Whether Raft peers are authenticated servers (ruling M4c-Q53).
    verified_peers: bool,
    halt: HaltCell,
    /// The log index of the last user `Restore` installed since the open (ruling M4d-Q17).
    restores: Arc<watch::Sender<u64>>,
    /// The log index of the newest state that a build tried to write, and whether it did.
    tried: Arc<watch::Sender<(u64, bool)>>,
    /// The log index of the last user `Restore` whose snapshot and purge have ended, or failed.
    settled: Arc<watch::Sender<u64>>,
    clock: Arc<dyn Clock>,
    writer: Arc<dyn SnapshotWriter>,
    /// Takes the ID of the first `Group` entry; `None` on a machine without a server.
    group: Option<GroupFile>,
    /// What a state must save within to be built: the apply ceiling, or a test's.
    snapshot_limits: RestoreLimits,
    /// The checked capture the next build writes (ruling M4d-Q80).
    pending: Arc<Mutex<Option<Captured>>>,
    /// The corrupt pairs newer than the loaded one.
    skipped: Arc<[u64]>,
    /// The log indexes of [`await_results`](Self::await_results).
    awaited: Arc<Mutex<Vec<u64>>>,
    decodes: DecodeThread,
}

/// See [`Machine::await_results`].
#[must_use]
#[derive(Debug)]
pub struct Awaited {
    after: u64,
    all: Arc<Mutex<Vec<u64>>>,
}

impl Drop for Awaited {
    fn drop(&mut self) {
        let mut all = lock(&self.all);
        if let Some(i) = all.iter().position(|after| *after == self.after) {
            all.swap_remove(i);
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Machine {
    /// The machine keeping its snapshots in `dir`, from whose newest
    /// readable snapshot it starts. User restores
    /// ([`check_user`](Self::check_user)) must stay within `limits`;
    /// installs from the leader stay within the cluster-wide apply ceiling
    /// unless [`with_verified_peers`](Self::with_verified_peers), and its own
    /// pairs are not limited (rulings M4c-Q51, Q53, Q117). `clock` dates the
    /// snapshots it builds.
    ///
    /// A newer pair that is corrupt is logged and never served, but stays
    /// on disk until [`remove_unreadable`](Self::remove_unreadable). The
    /// caller syncs the directory that holds `dir`.
    ///
    /// # Errors
    /// [`MachineError`] when the directory, or a file of the newest pair that is
    /// not corrupt, cannot be read or synced, no pair loads, or the newest whose
    /// archive reads holds a state that this version refuses.
    pub fn open(
        dir: &Path,
        limits: RestoreLimits,
        halt: HaltCell,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, MachineError> {
        fs::create_dir_all(dir)?;
        tidy(dir)?;
        // ruling: M4c-Q104: the loaded pair brings its own.
        remove_if_exists(&dir.join(STAGING))?;
        // A pair renamed just before a crash may not be on disk yet, and Raft purges the log up
        // to the pair loaded here.
        sync_dir(dir)?;
        let pairs = pairs(dir)?;
        let fsm = Fsm::new();
        let mut machine = Self {
            reader: fsm.reader(),
            inner: Arc::new(Mutex::new(Inner {
                fsm,
                membership: StoredMembership::default(),
                base: 0,
                // A pair numbered u64::MAX refuses the open: no number is left after it.
                next: match pairs.last() {
                    Some(n) => n.checked_add(1).ok_or(MachineError::PairsExhausted)?,
                    None => 1,
                },
                staging: None,
            })),
            applied: Arc::default(),
            group_entry_seen: Arc::default(),
            dir: Arc::from(dir),
            files: Arc::default(),
            limits,
            verified_peers: false,
            halt,
            restores: Arc::new(watch::Sender::new(0)),
            tried: Arc::new(watch::Sender::new((0, false))),
            settled: Arc::new(watch::Sender::new(0)),
            clock,
            writer: Arc::new(ConsulArchive),
            group: None,
            snapshot_limits: APPLY_RESTORE_LIMITS,
            pending: Arc::default(),
            skipped: Arc::default(),
            awaited: Arc::default(),
            decodes: DecodeThread::start()?,
        };
        let mut loaded = Ok(());
        let mut skipped = Vec::new();
        for &n in pairs.iter().rev() {
            loaded = prepare_pair(dir, n)
                .and_then(|(meta, decoded, stage)| machine.load(&meta, decoded, stage).map(drop));
            loaded = match loaded {
                // This version would lose what the older pair lacks.
                Err(e) if is_whole(&e) => return Err(MachineError::RefusedState(n, Box::new(e))),
                // ruling: M5-Q76: that may pass, and says nothing about the pair.
                Err(e @ MachineError::Io(_)) => return Err(e),
                other => other,
            };
            let Err(e) = &loaded else { break };
            tracing::error!("snapshot pair {n} not loaded: {:?}", logged(&e.to_string())); // unsu text
            skipped.push(n);
        }
        loaded?;
        machine.skipped = skipped.into();
        Ok(machine)
    }

    /// Keeps the results of the transactions that apply after log index `after`, for as long as the
    /// answer lives. Without one they are left out: openraft holds the answers of all entries that
    /// it applies at once, up to 300 of 32 MiB, on a server that starts or catches up too, where
    /// nobody reads them.
    pub fn await_results(&self, after: u64) -> Awaited {
        lock(&self.awaited).push(after);
        Awaited {
            after,
            all: Arc::clone(&self.awaited),
        }
    }

    /// Removes the corrupt pairs newer than the loaded one. Only for a server whose start was
    /// accepted: when the log does not reach back to the loaded pair, they are all that is left.
    pub(crate) fn remove_unreadable(&self) {
        for n in self.skipped.iter() {
            if let Err(e) = self.discard(*n) {
                tracing::error!("snapshot pair {n} not removed: {e}"); // unsu text
            }
        }
    }

    /// This machine with `writer` for the archives it builds, instead of
    /// [`ConsulArchive`].
    #[must_use]
    pub fn with_writer(mut self, writer: Arc<dyn SnapshotWriter>) -> Self {
        self.writer = writer;
        self
    }

    /// This machine with `limits` for the state a build may save and for the writes that are
    /// refused (ruling M4d-Q100), instead of the apply ceiling; for tests.
    #[doc(hidden)]
    #[must_use]
    pub fn with_snapshot_limits(mut self, limits: RestoreLimits) -> Self {
        self.snapshot_limits = limits;
        {
            let fsm = &mut lock(&self.inner).fsm;
            *fsm = std::mem::take(fsm).with_state_limits(limits);
        }
        self
    }

    /// This machine with installs from the leader unlimited when `verified`, that is when every
    /// Raft peer is authenticated as a server (`verify_server_hostname` with TLS); otherwise an
    /// install and its receive buffer are held to the cluster-wide apply ceiling (rulings
    /// M4c-Q53, Q117).
    #[must_use]
    pub fn with_verified_peers(mut self, verified: bool) -> Self {
        self.verified_peers = verified;
        self
    }

    /// This machine with `group` taking the first `Group` entry applied (ruling M4d-Q95).
    #[must_use]
    pub(crate) fn with_group(mut self, group: GroupFile) -> Self {
        self.group = Some(group);
        self
    }

    /// Whether a `Group` entry was applied since the open, a replay of the log included: with
    /// nothing purged and no snapshot, `false` proves that the log never named the group (ruling
    /// M4d-Q95). A user restore does not reset it.
    #[must_use]
    pub fn group_entry_seen(&self) -> bool {
        self.group_entry_seen.load(Ordering::SeqCst)
    }

    /// The limits of an install from the leader (ruling M4c-Q53): the apply ceiling, not this
    /// node's limits, so a follower with smaller limits takes any state the cluster accepted
    /// (ruling M4c-Q117), whatever it takes decoded.
    fn install_limits(&self) -> RestoreLimits {
        if self.verified_peers {
            NO_RESTORE_LIMITS
        } else {
            RestoreLimits {
                decoded_bytes: u64::MAX,
                ..APPLY_RESTORE_LIMITS
            }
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
        *lock(&self.applied)
    }

    /// The store's index.
    #[must_use]
    pub fn store_index(&self) -> u64 {
        self.reader.snapshot().index()
    }

    /// What a log index is added to for its store index (M4c-Q36). It can wait for a sync: not for
    /// the workers.
    #[must_use]
    pub fn base(&self) -> u64 {
        lock(&self.inner).base
    }

    /// [`check_user`](Self::check_user) on the thread of all decodes, for which it waits: call it
    /// off the async workers. Gives the archive back.
    pub(crate) fn check_owned(&self, archive: Vec<u8>) -> Result<Vec<u8>, MachineError> {
        let this = self.clone();
        self.decodes
            .run(move || this.check_user(&archive).map(|_| archive))
    }

    /// Checks a user's archive (M4c-2's `0x05`) against the restore limits as
    /// its apply would decode it, and returns its metadata; it installs
    /// nothing (rulings M4c-Q51, Q92).
    ///
    /// # Errors
    /// - [`MachineError::Snapshot`] when the archive does not read or is over
    ///   the limits, a raw length over `state_bin + 2 × small_member + 1 MiB`
    ///   included (`TooLarge` of the `archive`; ruling M4c-Q115), or when its state would save
    ///   above the apply ceiling (`SavesTooLarge`; ruling M4d-Q75);
    /// - [`MachineError::IndexTooLarge`] for an `Index` above 2^62 and the server's
    ///   own (M5-Q93);
    /// - [`MachineError::Unread`], [`MachineError::AfterGzip`] and
    ///   [`MachineError::GzipEnd`] for bytes after the tar or the gzip stream (Q115), the last
    ///   also for a gzip trailer that is cut or wrong;
    /// - [`MachineError::CutState`] for an archive cut inside `state.bin`;
    /// - [`MachineError::Archive`] for a tar that is not exactly the three
    ///   regular files of `snapshot.md` §1 in order (Q116).
    pub fn check_user(
        &self,
        archive: &[u8],
    ) -> Result<kiyome_snapshot::SnapshotMeta, MachineError> {
        self.check_len(u64::try_from(archive.len()).unwrap_or(u64::MAX))?;
        let open = || {
            #[cfg(test)]
            tests::decoding();
            Ok(archive)
        };
        // ruling: M5-Q92: what a request may hold, and in its last service the `Proxy` with the
        // `AccessLogs` that a save writes also where the request had none. The apply and the
        // start take any nesting.
        let limits = RestoreLimits {
            max_structs: BODY_MAX_STRUCTS + 2,
            max_depth: BODY_MAX_DEPTH,
            ..self.limits
        };
        let prepared = prepare_restore(open, limits).map_err(|e| archive_error(archive, e))?;
        // ruling: M4d-Q75: the state must save again within the apply ceiling.
        prepared.check_saved(APPLY_RESTORE_LIMITS)?;
        let meta = prepared.meta().clone();
        // ruling: M5-Q93: so `base` stays far below 2^63 (M4c-Q36) and `log index + base` cannot
        // overflow (M4c-Q114). What is not above the own index raises nothing, and is a backup of
        // this cluster, whose index goes on from a restore at the limit. The tables' own indexes
        // are taken as they are and enter no sum (a lock's `LockIndex` saturates).
        if meta.index > 1 << 62 && meta.index > lock(&self.inner).fsm.snapshot().index() {
            return Err(MachineError::IndexTooLarge(meta.index));
        }
        check_archive_end(archive, raw_bound(self.limits)).map_err(|e| end_error(archive, e))?;
        Ok(meta)
    }

    /// Refuses a user archive of `len` raw bytes over the bound of an install, or over the
    /// ceiling of the apply when that is lower, before it is read (ruling M4c-Q115).
    ///
    /// # Errors
    /// `TooLarge` of the `archive`, whose text names `limits.restore_max_bytes` either way
    /// (ruling M4c-Q93): a `restore_max_bytes` above the ceiling is held to it.
    pub fn check_len(&self, len: u64) -> Result<(), MachineError> {
        check_len(len, self.user_bound())
    }

    /// The most raw bytes of a user archive [`check_len`](Self::check_len) accepts.
    #[must_use]
    pub fn user_bound(&self) -> u64 {
        raw_bound(self.limits).min(raw_ceiling())
    }

    /// A Consul archive of the latest state and its store index, which is the archive's `Index`
    /// (ruling M4c-Q93, `rpc.md` §6). The archive is in a file without a name in the snapshot
    /// directory, open at its start, which is gone once it is closed (ruling M4d-Q101). The state
    /// is taken under the lock and written outside it; call it off the async workers. It builds no
    /// Raft snapshot.
    ///
    /// # Errors
    /// [`MachineError::Io`] and [`MachineError::Snapshot`] when the archive cannot be written.
    pub fn save_user(&self) -> Result<(File, u64), MachineError> {
        let (snap, meta) = {
            let inner = lock(&self.inner);
            let meta = Meta {
                last_log_id: self.applied(),
                last_membership: inner.membership.clone(),
                snapshot_id: String::new(),
            };
            (inner.fsm.snapshot(), meta)
        };
        let index = snap.index();
        let millis = u64::try_from(self.clock.now().as_millisecond()).unwrap_or(0);
        let archive = archive_meta(&meta, index, millis);
        // The tar mtime is the ID's time, as for the node's own snapshots (M4c-Q31).
        let (file, mtime) = (self.unnamed_file()?, millis / 1000);
        let mut file = save_snapshot(&snap, file, &archive, mtime, APPLY_RESTORE_LIMITS)?;
        file.rewind()?;
        Ok((file, index))
    }

    /// A new file in the snapshot directory (mode 0600) whose name is removed at once.
    fn unnamed_file(&self) -> io::Result<File> {
        let path = self.dir.join(USER_SAVE);
        // Two saves share the name.
        let _files = lock(&self.files);
        remove_if_exists(&path)?;
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        fs::remove_file(&path)?;
        Ok(file)
    }

    /// The log index of the last user `Restore` installed since the open, a replay of the log
    /// included, and 0 for none; a refused one does not count (ruling M4d-Q17).
    #[must_use]
    pub fn restores(&self) -> watch::Receiver<u64> {
        self.restores.subscribe()
    }

    /// The log index of the newest state that a snapshot build tried to write, 0 for none since
    /// the open, and whether it did.
    pub(crate) fn tried(&self) -> watch::Receiver<(u64, bool)> {
        self.tried.subscribe()
    }

    /// Says that the snapshot after the user `Restore` at `restore`, and the purge up to it, have
    /// ended or failed (ruling M5-Q94).
    pub(crate) fn settle(&self, restore: u64) {
        self.settled.send_replace(restore);
    }

    /// Waits until [`settle`](Self::settle) was called for the last user restore installed here.
    pub(crate) async fn settled(&self) {
        let last = *self.restores.borrow();
        // The sender is in `self`.
        let _ = self.settled.subscribe().wait_for(|s| *s >= last).await;
    }

    /// The open staging of a user restore, as its ID and length (ruling M4c-Q91). It can wait for a
    /// sync: not for the workers.
    #[must_use]
    pub fn staged(&self) -> Option<(u128, u64)> {
        lock(&self.inner).staging.as_ref().map(|s| (s.id, s.len))
    }

    /// Replaces the state with the decoded one of the snapshot that `meta` describes, and the
    /// staging with the snapshot's, whose bytes `stage` begins with; returns the pair number to
    /// keep it under (drawn in the same lock).
    fn load(
        &self,
        meta: &Meta,
        decoded: Decoded,
        stage: Option<impl io::Read>,
    ) -> Result<u64, MachineError> {
        let mut inner = lock(&self.inner);
        let index = decoded.restore.meta().index;
        match inner.fsm.install_restore(decoded.restore, index) {
            // Index 0: no write precedes the snapshot's last log ID, and this
            // store is at an earlier log ID (or is new), so it is empty too.
            Ok(()) | Err(SnapshotError::Install(kiyome_state::Error::ZeroIndex)) => {}
            Err(e) => return Err(e.into()),
        }
        // ruling: M4c-Q104: a new file, so a build that holds the old one keeps it.
        inner.staging = None;
        remove_if_exists(&self.dir.join(STAGING))?;
        if let Some(((id, len), stage)) = decoded.staged.zip(stage) {
            write_synced(&self.dir.join(STAGING), |f| copy_exact(stage, len, f))?;
            // The staging's term is the last applied entry's (see `step`).
            let term = meta.last_log_id.map_or(0, |id| id.leader_id.term);
            inner.staging = Some(Staging { id, len, term });
        }
        *lock(&self.applied) = meta.last_log_id;
        inner.membership = meta.last_membership.clone();
        inner.base = decoded.base;
        inner.draw()
    }

    /// Drops the open staging and unlinks its file (ruling M4c-Q104).
    fn drop_staging(&self, inner: &mut Inner) -> io::Result<()> {
        if inner.staging.take().is_some() {
            remove_if_exists(&self.dir.join(STAGING))?;
        }
        Ok(())
    }

    /// Applies `payload` at `log_id` under the lock, but for the decode of a
    /// `Restore` entry. An `Err` halts (FSM-2, M4c-Q26).
    fn step(
        &self,
        inner: &mut Inner,
        log_id: LogId<u128>,
        payload: EntryPayload<TypeConfig>,
    ) -> Result<Step, String> {
        let path = self.dir.join(STAGING);
        let io = |e: io::Error| format!("restore staging {}: {e}", path.display());
        let term = log_id.leader_id.term;
        // ruling: M4c-Q91, Q104: a blank entry, or any entry of another term, drops the
        // staging; so an open staging's term is always the last applied entry's.
        if matches!(payload, EntryPayload::Blank)
            || inner.staging.as_ref().is_some_and(|s| s.term != term)
        {
            self.drop_staging(inner).map_err(io)?;
        }
        let applied = match payload {
            EntryPayload::Normal(LogEntry::Fsm {
                now_unix_nanos,
                entry,
            }) => {
                let Some(index) = log_id.index.checked_add(inner.base) else {
                    return Err(format!("log index {} plus base overflows", log_id.index));
                };
                let read = lock(&self.awaited)
                    .iter()
                    .any(|after| *after < log_id.index);
                let applied = inner
                    .fsm
                    .apply_for(index, now_unix_nanos, &entry, read)
                    .map_err(|e| e.to_string())?;
                if let Applied::Error(error) = &applied
                    && error.starts_with(INSERTING_NODE)
                {
                    // server.md §5.6: on every server.
                    tracing::warn!(error = ?logged(error), "node registration refused"); // unsu text
                }
                applied
            }
            EntryPayload::Normal(LogEntry::RestorePart { id, offset, bytes }) => {
                let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
                let continues = inner
                    .staging
                    .as_ref()
                    .is_some_and(|s| s.id == id && s.len == offset);
                let ceiling = raw_ceiling();
                if (offset == 0 || continues)
                    && offset.checked_add(len).is_none_or(|end| end > ceiling)
                {
                    // ruling: M4c-Q115
                    self.drop_staging(inner).map_err(io)?;
                    // unsu text
                    return Err(not_taken(format_args!(
                        "restore {id:032x} is larger than the ceiling of {ceiling} bytes"
                    )));
                }
                if offset == 0 {
                    // ruling: M4c-Q104: a new file, so a build that holds the old one keeps it.
                    inner.staging = None;
                    remove_if_exists(&path).map_err(io)?;
                    write_synced(&path, |f| Ok(f.write_all(&bytes)?)).map_err(|e| e.to_string())?;
                    inner.staging = Some(Staging { id, len, term });
                } else if let Some(s) = inner
                    .staging
                    .as_mut()
                    .filter(|s| s.id == id && s.len == offset)
                {
                    let mut f = fs::OpenOptions::new()
                        .append(true)
                        .open(&path)
                        .map_err(io)?;
                    f.write_all(&bytes).map_err(io)?;
                    #[cfg(test)]
                    tests::syncing(&path);
                    f.sync_all().map_err(io)?;
                    s.len = s.len.saturating_add(len);
                }
                Applied::None
            }
            EntryPayload::Normal(LogEntry::Restore { id, len }) => {
                if inner
                    .staging
                    .as_ref()
                    .is_some_and(|s| s.id == id && s.len == len)
                {
                    let file = File::open(&path).map_err(io)?;
                    return Ok(Step::Decode { file, len });
                }
                self.drop_staging(inner).map_err(io)?;
                // unsu text, ruling M4c-Q91
                Applied::Error(format!("restore {id:032x} is not staged"))
            }
            EntryPayload::Normal(LogEntry::Group { id }) => {
                self.group_entry_seen.store(true, Ordering::SeqCst);
                if let Some(group) = &self.group {
                    take_group(group, id);
                }
                Applied::None
            }
            EntryPayload::Membership(m) => {
                inner.membership = StoredMembership::new(Some(log_id), m);
                Applied::None
            }
            EntryPayload::Blank => Applied::None,
        };
        Ok(Step::Done(self.commit(inner, log_id, applied)))
    }

    /// Decodes the staged archive off the apply path and outside the lock,
    /// then installs it (rulings M4c-Q36, Q91). Whatever fails halts: the leader has read the same
    /// bytes under limits that are never wider, so this server has other bytes or another version
    /// of unsu, and would go on with other data than the rest (ruling M8-Q5).
    async fn restore(
        &self,
        log_id: LogId<u128>,
        file: File,
        len: u64,
    ) -> Result<Committed, String> {
        #[cfg(test)]
        let gate = tests::take_gate();
        let path = self.dir.join(STAGING);
        let io = |e: io::Error| format!("restore staging {}: {e}", path.display());
        // The last word of a server that the kernel ends for its memory (ruling M8-Q6).
        // unsu text
        tracing::info!(
            bytes = len,
            "applying a restore: it takes two to three times the memory of its state"
        );
        let limits = apply_limits(&self.dir);
        let decode = move || {
            #[cfg(test)]
            tests::set_gate(gate);
            // ruling: M4c-Q51, Q92, Q115: the proposer checked its own limits; the apply takes
            // the cluster-wide ceiling. M4d-Q75: and the saved size, as the proposer did.
            let prepared = prepare_file(&file, len, limits)?;
            Ok::<_, io::Error>(prepared.and_then(|p| p.check_saved(limits).map(|_| p)))
        };
        let thread = self.decodes.clone();
        let prepared = tokio::task::spawn_blocking(move || thread.run(decode))
            .await
            .map_err(|e| format!("restore decode: {e}"))?
            .map_err(io)?
            .map_err(|e| {
                if e.is_damage() {
                    // unsu text
                    format!(
                        "restore staging {} is damaged: {e}; check the disk and the memory, then start this server again; if it stops again, see \"A restore that a server cannot take\" in docs/operating.md",
                        path.display()
                    )
                } else {
                    not_taken(e)
                }
            })?;
        #[cfg(test)]
        tokio::time::sleep(tests::restore_delay()).await;
        // A large file goes, and the old state.
        in_place(|| {
            let mut inner = lock(&self.inner);
            self.drop_staging(&mut inner).map_err(io)?;
            install(&mut inner, log_id.index, prepared)?;
            self.restores.send_replace(log_id.index);
            Ok(self.commit(&inner, log_id, Applied::None))
        })
    }

    /// Records `applied` as the answer at `log_id`, with the store index after it.
    fn commit(&self, inner: &Inner, log_id: LogId<u128>, applied: Applied) -> Committed {
        *lock(&self.applied) = Some(log_id);
        // ruling: M4c-Q64: the store index after the apply.
        let index = inner.fsm.snapshot().index();
        Committed { applied, index }
    }

    /// Takes what a snapshot of now holds, under the lock.
    fn capture(&self) -> Result<Captured, MachineError> {
        let mut inner = lock(&self.inner);
        let n = inner.draw()?;
        let applied = self.applied();
        let (term, index) = applied.map_or((0, 0), |id| (id.leader_id.term, id.index));
        let staged = inner.staging.as_ref().map(|s| (s.id, s.len));
        // ruling: M4c-Q104: opened under the lock that captures `(id, len)`; later
        // appends and drops do not reach the copy.
        let stage = staged
            .map(|(_, len)| File::open(self.dir.join(STAGING)).map(|f| (f, len)))
            .transpose()?;
        let suffix = staged.map_or_else(String::new, |(id, len)| format!("-{id:032x}-{len}"));
        let meta = Meta {
            last_log_id: applied,
            last_membership: inner.membership.clone(),
            snapshot_id: format!("{}-{term}-{index}-{n}{suffix}", inner.base),
        };
        Ok(Captured {
            n,
            snap: inner.fsm.snapshot(),
            tracked: inner.fsm.saved_size(),
            meta,
            stage,
        })
    }

    /// Captures the state and checks that it saves within the snapshot limits; the next
    /// build writes exactly that capture (ruling M4d-Q80). Logs a tracked size that the count
    /// does not confirm (ruling M4d-Q99). Encodes the whole state: call it
    /// off the async workers.
    ///
    /// # Errors
    /// [`MachineError::Snapshot`] with `SaveTooLarge` for a state over the limits, and
    /// [`MachineError`] when it cannot be captured. An earlier capture that no build took yet
    /// stays: it was within the limits.
    pub fn check_build(&self) -> Result<SavedSize, MachineError> {
        let captured = self.capture()?;
        let index = captured.snap.index();
        let size = check_counted(captured.count()?, index, self.snapshot_limits)?;
        *lock(&self.pending) = Some(captured);
        Ok(size)
    }

    /// Writes `pending`, or the current state if it fits the limits, as the next pair; see
    /// [`write_pair`](Self::write_pair). A build that fails leaves no files and answers the newest
    /// pair before it, or else an empty snapshot (ruling M4d-Q80 (amended)): openraft ignores
    /// both, as neither is newer than what it has, while an error would stop it.
    fn build(&self, pending: Option<Captured>) -> Result<(Meta, SnapshotBuf), MachineError> {
        let mut n = None;
        let built = pending
            .map_or_else(
                || {
                    let captured = self.capture()?;
                    captured.check(self.snapshot_limits)?;
                    Ok(captured)
                },
                Ok,
            )
            .and_then(|captured| {
                n = Some(captured.n);
                self.write_pair(captured)
            });
        let e = match built {
            Ok(pair) => return Ok(pair),
            Err(e) => e,
        };
        // The failed pair first: its renames may not be on disk, so it must not be answered.
        let discarded = n.is_none_or(|n| self.discard(n).is_ok());
        if discarded && let Ok(Some(newest)) = self.newest() {
            // unsu text
            tracing::error!("snapshot not built: {e}; keeping the one before");
            return Ok(newest);
        }
        tracing::error!("snapshot not built: {e}"); // unsu text
        if discarded {
            return Ok((Meta::default(), SnapshotBuf::new(0)));
        }
        Err(e)
    }

    /// [`remove_pair`] under the files lock.
    fn discard(&self, n: u64) -> io::Result<()> {
        let _files = lock(&self.files);
        remove_pair(&self.dir, n)
    }

    /// Writes and publishes `captured` as its pair; returns its metadata and its data, the
    /// archive and then any staged bytes. The files are opened before they get their names, so
    /// the data stays readable when newer pairs replace this one.
    fn write_pair(&self, captured: Captured) -> Result<(Meta, SnapshotBuf), MachineError> {
        let Captured {
            n,
            snap,
            tracked: _,
            meta,
            stage,
        } = captured;
        let millis = u64::try_from(self.clock.now().as_millisecond()).unwrap_or(0);
        let archive = archive_meta(&meta, snap.index(), millis);
        let file = tmp(&path(&self.dir, n, "snap"));
        write_synced(&file, |f| Ok(self.writer.write(&snap, &archive, f)?))?;
        let archive = File::open(&file)?;
        let mut staged = None;
        if let Some((staging, len)) = stage {
            let file = tmp(&path(&self.dir, n, "stage"));
            write_synced(&file, |f| copy_exact(staging, len, f))?;
            staged = Some(File::open(&file)?);
        }
        let data = SnapshotBuf::from_files(archive, staged)?;
        self.publish(n, &meta)?;
        Ok((meta, data))
    }

    /// Publishes snapshot pair `n`, whose archive (and staging, if `meta`
    /// names one) is written to its temporary file already, with `meta`;
    /// then removes all but the newest pairs, or logs that it could not. A
    /// pair that is not renamed and synced is removed.
    fn publish(&self, n: u64, meta: &Meta) -> Result<(), MachineError> {
        let json = serde_json::to_vec(meta)?;
        write_synced(&tmp(&path(&self.dir, n, "json")), |f| {
            Ok(f.write_all(&[&checksum(&json)[..], &json].concat())?)
        })?;
        let staged = parse_id(&meta.snapshot_id).is_some_and(|(_, s)| s.is_some());
        let _files = lock(&self.files);
        // The `.json` last: a pair is complete once it is there.
        let placed = ["snap", "stage", "json"]
            .into_iter()
            .filter(|ext| *ext != "stage" || staged)
            .map(|ext| path(&self.dir, n, ext))
            .try_for_each(|to| fs::rename(tmp(&to), to))
            .and_then(|()| sync_dir(&self.dir));
        if let Err(e) = placed {
            // Under the same lock, so nobody is served a pair that a power loss can take back.
            let _ = remove_pair(&self.dir, n);
            return Err(e.into());
        }
        // The new pair is on disk, so an old one that stays fails nothing: an error would discard
        // the new one. The next publish tries an old pair again only while its `.json` is there;
        // other files of it stay until the next open.
        let removed = pairs(&self.dir).and_then(|pairs| {
            let mut old = pairs.iter().rev().skip(KEEP);
            old.try_for_each(|n| remove_pair(&self.dir, *n))
        });
        if let Err(e) = removed {
            tracing::error!("old snapshot pairs not removed: {e}"); // unsu text
        }
        Ok(())
    }

    /// The newest snapshot pair on disk, but for those the open skipped. Its files are opened
    /// under the files lock, so it stays readable when newer pairs replace it.
    fn newest(&self) -> Result<Option<(Meta, SnapshotBuf)>, MachineError> {
        let _files = lock(&self.files);
        let mut pairs = pairs(&self.dir)?;
        pairs.retain(|n| !self.skipped.contains(n));
        let Some(n) = pairs.pop() else {
            return Ok(None);
        };
        let (meta, archive, stage) = open_pair(&self.dir, n)?;
        Ok(Some((meta, SnapshotBuf::from_files(archive, stage)?)))
    }
}

/// Whether the pair that did not load for `e` is what an unsu wrote, but none that this version
/// reads: its checksums are verified before any of these errors (rulings M4d-Q80, Q93).
fn is_whole(e: &MachineError) -> bool {
    matches!(
        e,
        MachineError::Meta(_)
            | MachineError::MetaNoChecksum
            | MachineError::SnapshotId(_)
            | MachineError::Snapshot(
                SnapshotError::State(_)
                    | SnapshotError::StateBin(_)
                    | SnapshotError::UnknownRecord(_)
                    | SnapshotError::Enterprise(_)
                    | SnapshotError::Decode { .. }
                    | SnapshotError::Archive(ArchiveError::Version(_) | ArchiveError::Meta(_))
            )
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

/// A staging's ID and length, as a snapshot ID carries them (ruling M4c-Q91).
type Staged = Option<(u128, u64)>;

/// The base and the staging in a snapshot ID
/// `<base>-<term>-<index>-<n>[-<id as 32 hex digits>-<len>]`.
fn parse_id(id: &str) -> Option<(u64, Staged)> {
    let parts: Vec<&str> = id.split('-').collect();
    let (head, staged) = match parts[..] {
        [base, term, index, n] => ([base, term, index, n], None),
        [base, term, index, n, id, len] => ([base, term, index, n], Some((id, len))),
        _ => return None,
    };
    let [base, rest @ ..] = head;
    if rest.iter().any(|p| p.parse::<u64>().is_err()) {
        return None;
    }
    let staged = match staged {
        Some((id, len)) if id.len() == 32 => {
            Some((u128::from_str_radix(id, 16).ok()?, len.parse().ok()?))
        }
        Some(_) => return None,
        None => None,
    };
    Some((base.parse().ok()?, staged))
}

/// A snapshot off the store, for [`Machine::load`].
struct Decoded {
    base: u64,
    staged: Staged,
    restore: PreparedRestore,
}

/// The base and staging of `meta`'s ID, of whose staged bytes there are at most `there`.
fn base_and_staged(meta: &Meta, there: u64) -> Result<(u64, Staged), MachineError> {
    let id = &meta.snapshot_id;
    let (base, staged) = parse_id(id).ok_or_else(|| MachineError::SnapshotId(id.clone()))?;
    let len = staged.map_or(0, |(_, len)| len);
    if len > there {
        return Err(MachineError::ShortStage(id.clone()));
    }
    // ruling: M4c-Q115: a peer's staging within the ceiling too.
    if len > raw_ceiling() {
        return Err(MachineError::ArchiveTooLarge(raw_ceiling()));
    }
    Ok((base, staged))
}

/// The archive in `data` and the staged bytes after it, as many as `staged` says.
fn split(staged: Staged, data: &[u8]) -> (&[u8], &[u8]) {
    let len = staged.and_then(|(_, len)| usize::try_from(len).ok());
    data.split_at(data.len().saturating_sub(len.unwrap_or(0)))
}

/// Decodes the snapshot `data` of a leader, the archive and then any staged bytes, under `limits`.
fn prepare_install(
    meta: &Meta,
    data: &[u8],
    limits: RestoreLimits,
) -> Result<Decoded, MachineError> {
    let (base, staged) = base_and_staged(meta, u64::try_from(data.len()).unwrap_or(u64::MAX))?;
    let (archive, _) = split(staged, data);
    // ruling: M4c-Q117 (amended): the archive within its own bound, before it is decoded.
    let limit = raw_bound(limits);
    if u64::try_from(archive.len()).unwrap_or(u64::MAX) > limit {
        let member = "archive";
        return Err(SnapshotError::TooLarge { member, limit }.into());
    }
    let open = || {
        #[cfg(test)]
        tests::decoding();
        Ok(archive)
    };
    let restore = prepare_restore(open, limits)?;
    Ok(Decoded {
        base,
        staged,
        restore,
    })
}

/// Decodes the pair `n` of `dir`; also its metadata, and the file of its staging if it has one. An
/// error of reading a file names it.
fn prepare_pair(dir: &Path, n: u64) -> Result<(Meta, Decoded, Option<Stage>), MachineError> {
    let (meta, archive, stage) = open_pair(dir, n)?;
    let stage = stage.map(|file| Stage {
        file,
        path: path(dir, n, "stage"),
    });
    let there = (stage.as_ref())
        .map_or(Ok(0), |s| s.file.metadata().map(|m| m.len()))
        .map_err(|e| named(&path(dir, n, "stage"), &e))?;
    let (base, staged) = base_and_staged(&meta, there)?;
    // ruling: M4c-Q51: the node's own pairs are not limited.
    let restore = (archive.metadata())
        .and_then(|m| prepare_file(&archive, m.len(), NO_RESTORE_LIMITS))
        .map_err(|e| named(&path(dir, n, "snap"), &e))??;
    let decoded = Decoded {
        base,
        staged,
        restore,
    };
    Ok((meta, decoded, stage))
}

/// Decodes the archive in the first `len` bytes of `file`, read twice by offset (ruling M5-Q76).
/// The outer error: the file could not be read, or is shorter than `len`, which says nothing about
/// the archive.
fn prepare_file(
    file: &File,
    len: u64,
    limits: RestoreLimits,
) -> io::Result<Result<PreparedRestore, SnapshotError>> {
    if file.metadata()?.len() < len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    let failure = RefCell::new(None);
    let open = || {
        #[cfg(test)]
        tests::decoding();
        Ok(Part {
            file,
            pos: 0,
            len,
            failure: &failure,
        })
    };
    let prepared = prepare_restore(open, limits);
    match failure.take() {
        Some(e) => Err(e),
        None => Ok(prepared),
    }
}

/// The bytes of `file` from `pos` to `len`. Keeps the error of a read in `failure`, also an end of
/// the file before `len`, as an archive's reader would take it for one of the archive.
struct Part<'a> {
    file: &'a File,
    pos: u64,
    len: u64,
    failure: &'a RefCell<Option<io::Error>>,
}

impl io::Read for Part<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = usize::try_from(self.len.saturating_sub(self.pos)).unwrap_or(usize::MAX);
        let most = buf.len().min(left);
        let buf = buf.get_mut(..most).unwrap_or_default();
        let e = loop {
            match self.file.read_at(buf, self.pos) {
                Ok(0) if most > 0 => break io::ErrorKind::UnexpectedEof.into(),
                Ok(read) => {
                    self.pos = self
                        .pos
                        .saturating_add(u64::try_from(read).unwrap_or(u64::MAX));
                    return Ok(read);
                }
                // Not every reader above would try again.
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => break e,
            }
        };
        let kind = e.kind();
        self.failure.replace(Some(e));
        Err(kind.into())
    }
}

/// The staging's file of a pair. An error of reading it names it.
struct Stage {
    file: File,
    path: PathBuf,
}

impl io::Read for Stage {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (self.file.read(buf)).map_err(|e| named(&self.path, &e))
    }
}

/// `e` with the file it is about.
fn named(file: &Path, e: &io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("{}: {e}", file.display()))
}

/// Writes the first `len` bytes of `from` to `to`; an error if there are fewer.
fn copy_exact(from: impl io::Read, len: u64, to: &mut File) -> Result<(), MachineError> {
    if io::copy(&mut from.take(len), to)? != len {
        return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
    }
    Ok(())
}

/// Takes the `id` of an applied `Group` entry if no ID is known (ruling M4d-Q95 (b)).
fn take_group(group: &GroupFile, id: [u8; GROUP_LEN]) {
    let entry = group_hex(&id);
    if group.keep(id) {
        tracing::info!(group = %entry, source = "log entry", "Raft group ID taken"); // unsu text
    } else if let Some(own) = group.group().get().filter(|own| *own != id) {
        // unsu text
        tracing::error!(own = %group_hex(&own), %entry, "Raft group entry differs, ignored");
    }
}

/// Installs a user restore applied at log index `r` (ruling M4c-Q36).
fn install(inner: &mut Inner, r: u64, prepared: PreparedRestore) -> Result<(), String> {
    let at_least = prepared.meta().index.saturating_add(1).saturating_sub(r);
    let base = inner.base.max(at_least);
    let index = r
        .checked_add(base)
        .ok_or_else(|| format!("log index {r} plus base overflows"))?;
    inner
        .fsm
        .install_restore(prepared, index)
        .map_err(not_taken)?;
    inner.base = base;
    Ok(())
}

/// Why a server halts at a part or a restore that its leader took (ruling M8-Q5).
fn not_taken(why: impl std::fmt::Display) -> String {
    // unsu text
    format!(
        "this server cannot take a restore that its leader took: {why}; run the same version of unsu on all servers, then start this one again"
    )
}

/// The first line of a pair's `.json`: the SHA-256 of `json`, the rest of the file, in hex. First, so
/// that a file that is cut is no older one without it.
fn checksum(json: &[u8]) -> Vec<u8> {
    let sum = Sha256::digest(json);
    let hex: Vec<_> = sum.iter().map(|b| format!("{b:02x}")).collect();
    (hex.concat() + "\n").into()
}

/// The metadata in a pair's `.json`. [`MachineError::Meta`] only when its checksum holds.
fn read_meta(file: &[u8]) -> Result<Meta, MachineError> {
    match file.split_at_checked(65) {
        Some((sum, json)) if sum == checksum(json) => Ok(serde_json::from_slice(json)?),
        _ if serde_json::from_slice::<Meta>(file).is_ok() => Err(MachineError::MetaNoChecksum),
        _ => Err(MachineError::MetaChecksum),
    }
}

/// The snapshot pair `n` in `dir`: its metadata, and the files of its archive
/// and of its staging if it has one. An error of a file names it.
fn open_pair(dir: &Path, n: u64) -> Result<(Meta, File, Option<File>), MachineError> {
    let open = |ext| {
        let path = path(dir, n, ext);
        File::open(&path).map_err(|e| named(&path, &e))
    };
    let json = path(dir, n, "json");
    let meta = read_meta(&fs::read(&json).map_err(|e| named(&json, &e))?)?;
    let archive = open("snap")?;
    let staged = parse_id(&meta.snapshot_id).is_some_and(|(_, s)| s.is_some());
    let stage = staged.then(|| open("stage")).transpose()?;
    Ok((meta, archive, stage))
}

/// Runs `f` off the async workers.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, MachineError> + Send + 'static,
) -> Result<T, MachineError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| MachineError::Io(io::Error::other(e)))?
}

/// [`Machine::check_len`] with the bound `limit`.
pub(crate) fn check_len(len: u64, limit: u64) -> Result<(), MachineError> {
    if len > limit {
        let e = SnapshotError::TooLarge {
            member: "archive",
            limit,
        };
        return Err(e.into());
    }
    Ok(())
}

/// [`Machine::user_bound`] of an agent with `cfg`.
pub(crate) fn user_bound(cfg: &Config) -> u64 {
    raw_bound(restore_limits(cfg)).min(raw_ceiling())
}

/// The longest raw archive under `limits`: `state.bin`, both small members and 1 MiB (ruling
/// M4c-Q15, Q115).
fn raw_bound(limits: RestoreLimits) -> u64 {
    let a = limits.archive;
    a.state_bin
        .saturating_add(a.small_member.saturating_mul(2))
        .saturating_add(1 << 20)
}

/// [`RESTORE_ARCHIVE_CEILING`], or a test's.
fn raw_ceiling() -> u64 {
    #[cfg(test)]
    if let Some(c) = tests::raw_ceiling() {
        return c;
    }
    RESTORE_ARCHIVE_CEILING
}

/// [`APPLY_RESTORE_LIMITS`], or a test's for the machine in `dir`.
#[cfg_attr(not(test), expect(unused_variables))]
fn apply_limits(dir: &Path) -> RestoreLimits {
    #[cfg(test)]
    if let Some(max_elements) = tests::apply_elements(dir) {
        return RestoreLimits {
            max_elements,
            ..APPLY_RESTORE_LIMITS
        };
    }
    APPLY_RESTORE_LIMITS
}

/// The length of a gzip header (RFC 1952).
const GZIP_HEADER: usize = 10;

/// The members of an archive, in order (`snapshot.md` §1).
const MEMBERS: [&str; 3] = ["meta.json", "state.bin", "SHA256SUMS"];

/// Consul's word for `bytes` that do not start a gzip stream (`1f 8b 08`, `rpc.md` §6, §9.17 r),
/// or are shorter than its header (`http-api.md` §7.5, §9.26; ruling M5-Q80).
pub(crate) fn not_gzip(bytes: &[u8]) -> Option<&'static str> {
    match bytes {
        [] => Some("EOF"),
        _ if bytes.len() < GZIP_HEADER => Some("unexpected EOF"),
        [0x1f, 0x8b, 8, ..] => None,
        _ => Some("gzip: invalid header"),
    }
}

/// `e` of reading the user archive `archive`; [`MachineError::CutState`] when that is what it is.
fn archive_error(archive: &[u8], e: SnapshotError) -> MachineError {
    let cut = matches!(&e, SnapshotError::Archive(ArchiveError::Gzip(e))
        if e.kind() == io::ErrorKind::UnexpectedEof);
    // Refused for the size in its header, `state.bin` was reached.
    let limits = kiyome_snapshot::Limits {
        state_bin: 0,
        ..kiyome_snapshot::Limits::DEFAULT
    };
    let reached = || {
        matches!(
            kiyome_snapshot::read_archive_with_limits(archive, limits),
            Err(ArchiveError::TooLarge { member, .. }) if member == MEMBERS[1]
        )
    };
    if cut && reached() {
        return MachineError::CutState;
    }
    e.into()
}

/// [`kiyome_snapshot::check_archive_end`]'s refusal of `archive` in unsu's `0x05` answers (ruling
/// M4d-Q8).
fn end_error(archive: &[u8], e: EndError) -> MachineError {
    match e {
        EndError::TooLarge { limit } => MachineError::Snapshot(SnapshotError::TooLarge {
            member: "archive",
            limit,
        }),
        EndError::Member {
            expected,
            found,
            kind,
        } => MachineError::Archive(format!(
            "expected the regular file {expected}, found {found:?} of tar type {:?}",
            char::from(kind)
        )),
        EndError::Size(name) => MachineError::Archive(format!("{name}: bad tar size")),
        EndError::AfterMembers => {
            MachineError::Archive(format!("a member after {}", MEMBERS.join(", ")))
        }
        // rpc.md §9.17 r
        EndError::Unread(n) => MachineError::Unread(n),
        // http-api.md §9.26: what follows is read as one more gzip stream.
        EndError::AfterGzip(n) => usize::try_from(n)
            .ok()
            .and_then(|n| archive.get(archive.len().checked_sub(n)?..))
            .and_then(not_gzip)
            .map_or(MachineError::AfterGzip(n), MachineError::GzipEnd),
        // http-api.md §9.26: the gzip trailer.
        EndError::Io(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            MachineError::GzipEnd("unexpected EOF")
        }
        EndError::Io(e) if e.to_string().contains("checksum") => {
            MachineError::GzipEnd("gzip: invalid checksum")
        }
        EndError::Io(e) => MachineError::Archive(e.to_string()),
        // A variant after v0.9.0: its text without the prefix `Archive` adds again, with or
        // without its colon.
        e => MachineError::Archive(unprefixed(&e.to_string()).to_owned()),
    }
}

/// `text` without a leading `snapshot archive` word and its colon, if it has them.
fn unprefixed(text: &str) -> &str {
    text.strip_prefix("snapshot archive")
        .filter(|rest| rest.is_empty() || rest.starts_with([':', ' ']))
        .map_or(text, |rest| rest.trim_start_matches(':').trim_start())
}

fn remove_if_exists(file: &Path) -> io::Result<()> {
    match fs::remove_file(file) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        r => r,
    }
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
    #[cfg(test)]
    tests::syncing(to);
    Ok(file.sync_all()?)
}

/// Removes what there is of pair `n` in `dir`, its `.json` first.
fn remove_pair(dir: &Path, n: u64) -> io::Result<()> {
    for ext in ["json", "snap", "stage"] {
        let file = path(dir, n, ext);
        remove_if_exists(&file)?;
        remove_if_exists(&tmp(&file))?;
    }
    Ok(())
}

/// Syncs `dir`, so the renames and removals in it outlast a power loss.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    tests::sync_dir_result(dir)?;
    File::open(dir)?.sync_all()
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

/// Whether `dir` holds a complete snapshot pair, readable or not, of anything applied; changes
/// nothing.
pub(crate) fn has_pair(dir: &Path) -> io::Result<bool> {
    if !dir.try_exists()? {
        return Ok(false);
    }
    let nothing = |json: &[u8]| read_meta(json).is_ok_and(|meta| meta.last_log_id.is_none());
    for n in pairs(dir)? {
        if path(dir, n, "snap").try_exists()? && !nothing(&fs::read(path(dir, n, "json"))?) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Removes what an interrupted write or removal left in `dir`: temporary
/// files, either file of a pair without the other, and a `.stage` without
/// its pair (ruling M4c-Q104).
fn tidy(dir: &Path) -> io::Result<()> {
    let names: Vec<String> = fs::read_dir(dir)?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .collect();
    for name in &names {
        let stray = match name.rsplit_once('.') {
            Some((_, "tmp")) => true,
            Some((n, "snap" | "stage")) => !names.contains(&format!("{n}.json")),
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
    /// Writes the state [`Machine::check_build`] captured and checked, so a write since then
    /// cannot fail the build (ruling M4d-Q80). openraft 0.9.26 takes a snapshot below its
    /// applied log ID and purges by the snapshot's own; it ignores one that is not newer than
    /// the current one.
    ///
    /// Without a capture it takes the current state and checks it here. When that is too
    /// large, or the pair cannot be written (a full disk), it answers the newest published
    /// pair, which openraft ignores: an error would stop Raft.
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<u128>> {
        let pending = lock(&self.pending).take();
        // Without a capture, the state that the build takes is at least this one.
        let of = (pending.as_ref()).map_or_else(|| self.applied(), |c| c.meta.last_log_id);
        let this = self.clone();
        // Off the apply path, outside every lock until the pair is published.
        let built = blocking(move || this.build(pending)).await;
        // One that failed answers the pair before.
        let written = matches!(&built, Ok((meta, _)) if meta.last_log_id >= of);
        let tried = (of.map_or(0, |id| id.index), written);
        self.tried.send_if_modified(|newest| {
            let newer = tried.0 >= newest.0;
            if newer {
                *newest = tried;
            }
            newer
        });
        let (meta, data) = built.map_err(|e| write_error(&e))?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u128>>, StoredMembership<u128, BasicNode>), StorageError<u128>> {
        let inner = lock(&self.inner);
        Ok((self.applied(), inner.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Committed>, StorageError<u128>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut out = Vec::new();
        for entry in entries {
            let log_id = entry.log_id;
            let step = if let Some(reason) = self.halt.get() {
                Err(reason.to_owned())
            } else {
                let write = matches!(entry.payload, EntryPayload::Normal(LogEntry::Fsm { .. }));
                let step = || self.step(&mut lock(&self.inner), log_id, entry.payload);
                // The others sync files. A write removes one only if it is the first of a new term
                // and a staging is open.
                if write { step() } else { in_place(step) }
            };
            let committed = match step {
                Ok(Step::Done(committed)) => Ok(committed),
                Ok(Step::Decode { file, len }) => self.restore(log_id, file, len).await,
                Err(reason) => Err(reason),
            };
            match committed {
                Ok(committed) => out.push(committed),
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
        // limits of the install; M4c-Q91: and a staging of the same bound.
        // ruling: M4c-Q117 (amended): the leader's own archive and at most one staging.
        let max = raw_bound(self.install_limits()).saturating_add(raw_ceiling());
        Ok(Box::new(SnapshotBuf::new(max)))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        snapshot: Box<SnapshotBuf>,
    ) -> Result<(), StorageError<u128>> {
        // ruling: M4c-Q26; openraft stops on either error, so both halt.
        let halt = |what: &str, e: MachineError| {
            self.halt.set(format!("snapshot install {what}: {e}"));
            write_error(&e)
        };
        let data = blocking(move || Ok(snapshot.into_inner()?))
            .await
            .map_err(|e| halt("failed", e))?;
        let (of, limits) = (meta.clone(), self.install_limits());
        #[cfg(test)]
        let gate = tests::take_gate();
        let decode = move || {
            #[cfg(test)]
            tests::set_gate(gate);
            let decoded = prepare_install(&of, &data, limits)?;
            Ok((data, decoded))
        };
        let thread = self.decodes.clone();
        let (data, decoded) = blocking(move || thread.run(decode))
            .await
            .map_err(|e| halt("refused", e))?;
        let (archive, stage) = split(decoded.staged, &data);
        let stage = decoded.staged.map(|_| stage);
        let n = in_place(|| self.load(meta, decoded, stage)).map_err(|e| halt("refused", e))?;
        #[cfg(test)]
        tokio::time::sleep(tests::install_delay()).await;
        let write = |ext, bytes: &[u8]| {
            write_synced(&tmp(&path(&self.dir, n, ext)), |f| Ok(f.write_all(bytes)?))
        };
        in_place(|| {
            write("snap", archive)?;
            stage.map_or(Ok(()), |stage| write("stage", stage))?;
            self.publish(n, meta)
        })
        .map_err(|e| halt("failed", e))
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<u128>> {
        let this = self.clone();
        let newest = blocking(move || this.newest()).await;
        Ok(newest
            .map_err(|e| read_error(&e))?
            .map(|(meta, data)| Snapshot {
                meta,
                snapshot: Box::new(data),
            }))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::cell::Cell;
    use std::io::Read as _;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::time::{Duration, Instant};

    use kiyome_raft::openraft::CommittedLeaderId;
    use kiyome_testkit::FakeClock;
    use unsu_fsm::{DEFAULT_RESTORE_LIMITS, MessageType};
    use unsu_structs::{DirEntry, HealthCheck, KVSRequest, NodeService, RegisterRequest};

    use super::*;
    use crate::support::capture;

    thread_local! {
        /// The passes that decodes began on this thread.
        static PASSES: Cell<usize> = const { Cell::new(0) };
        /// How long a `Restore` apply waits after its decode, on this thread's runtimes.
        static RESTORE_DELAY: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    }

    // req: FSM-2
    #[test]
    fn only_the_whole_prefix_word_is_stripped() {
        assert_eq!(unprefixed("snapshot archive: bad end"), "bad end");
        assert_eq!(unprefixed("snapshot archive bad end"), "bad end");
        assert_eq!(
            unprefixed("snapshot archives differ"),
            "snapshot archives differ"
        );
        assert_eq!(unprefixed("other"), "other");
    }

    /// Where a decode stops at the start of each of its two passes: it says so, and waits.
    pub(crate) struct Gate {
        reached: tokio::sync::mpsc::UnboundedSender<()>,
        go: std::sync::mpsc::Receiver<()>,
    }

    thread_local! {
        /// The gate of the next `Restore` or install on this thread's runtimes, then of the
        /// decode on this one.
        static GATE: RefCell<Option<Gate>> = const { RefCell::new(None) };
    }

    pub(crate) fn take_gate() -> Option<Gate> {
        GATE.take()
    }

    pub(crate) fn set_gate(gate: Option<Gate>) {
        GATE.set(gate);
    }

    pub(crate) fn decoding() {
        PASSES.set(PASSES.get() + 1);
        GATE.with_borrow(|gate| {
            if let Some(Gate { reached, go }) = gate {
                // An error: the test ended.
                let _ = reached.send(());
                let _ = go.recv();
            }
        });
    }

    pub(crate) fn restore_delay() -> Duration {
        RESTORE_DELAY.with(Cell::get)
    }

    thread_local! {
        /// The staging ceiling on this thread, if a test lowered it.
        static RAW_CEILING: Cell<Option<u64>> = const { Cell::new(None) };
    }

    pub(crate) fn raw_ceiling() -> Option<u64> {
        RAW_CEILING.with(Cell::get)
    }

    thread_local! {
        /// The element budget of a `Restore` apply on this thread, if a test lowered it.
        static APPLY_ELEMENTS: RefCell<Option<(PathBuf, u64)>> = const { RefCell::new(None) };
    }

    pub(crate) fn apply_elements(dir: &Path) -> Option<u64> {
        APPLY_ELEMENTS.with_borrow(|c| c.as_ref().filter(|(d, _)| d == dir).map(|(_, max)| *max))
    }

    /// Makes each `Restore` apply in the snapshot directory `of` on this thread refuse more than
    /// so many elements, until `None`: another version of unsu.
    pub(crate) fn set_apply_elements(of: Option<(PathBuf, u64)>) {
        APPLY_ELEMENTS.set(of);
    }

    thread_local! {
        /// How long an install waits before it writes its pair, on this thread's runtimes.
        static INSTALL_DELAY: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    }

    pub(crate) fn install_delay() -> Duration {
        INSTALL_DELAY.with(Cell::get)
    }

    /// Makes each install on this thread wait `d` before it writes its pair.
    pub(crate) fn set_install_delay(d: Duration) {
        INSTALL_DELAY.with(|c| c.set(d));
    }

    thread_local! {
        /// Syncing a directory that holds an entry of this name fails on this thread; "" is any.
        static SYNC_DIR_FAILS: Cell<Option<&'static str>> = const { Cell::new(None) };
    }

    pub(crate) fn sync_dir_result(dir: &Path) -> io::Result<()> {
        syncing(dir);
        if SYNC_DIR_FAILS
            .with(Cell::get)
            .is_some_and(|name| dir.join(name).exists())
        {
            return Err(io::Error::other("sync refused"));
        }
        Ok(())
    }

    /// Makes syncing a directory that holds `name` fail on this thread, until `None`.
    pub(crate) fn set_sync_dir_fails(name: Option<&'static str>) {
        SYNC_DIR_FAILS.with(|c| c.set(name));
    }

    /// Slow syncs of the files below `dir`: each waits until the ticker of [`beside_syncs`] has
    /// gone on, and is `stuck` if it does not.
    struct Syncs {
        dir: PathBuf,
        ticks: AtomicUsize,
        /// What the ticker read last: the applied index, and whether the group ID is stored.
        now: Mutex<(Option<u64>, bool)>,
        /// The name of each synced file, with what the ticker read during its sync.
        done: Mutex<Vec<(String, Option<u64>, bool)>>,
        stuck: Mutex<Vec<PathBuf>>,
    }

    static SYNCS: Mutex<Vec<Arc<Syncs>>> = Mutex::new(Vec::new());

    /// Called before `file` is synced.
    pub(crate) fn syncing(file: &Path) {
        let found = lock(&SYNCS)
            .iter()
            .find(|s| file.starts_with(&s.dir))
            .cloned();
        let Some(s) = found else { return };
        let (from, began) = (s.ticks.load(SeqCst), Instant::now());
        // The first tick may have begun before the sync.
        while s.ticks.load(SeqCst) < from + 2 {
            if began.elapsed() > Duration::from_secs(5) {
                lock(&s.stuck).push(file.to_owned());
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let (applied, stored) = *lock(&s.now);
        let name = file.file_name().unwrap().to_str().unwrap().to_owned();
        lock(&s.done).push((name, applied, stored));
    }

    /// Runs `work` in a task, and beside it one that sleeps and reads what the workers read of `m`
    /// and `group`. Gives the syncs below `dir`; fails if one held that task up.
    async fn beside_syncs(
        dir: &Path,
        m: &Machine,
        group: &GroupFile,
        work: impl Future<Output = ()> + Send + 'static,
    ) -> Vec<(String, Option<u64>, bool)> {
        let syncs = Arc::new(Syncs {
            dir: dir.to_owned(),
            ticks: AtomicUsize::new(0),
            now: Mutex::default(),
            done: Mutex::default(),
            stuck: Mutex::default(),
        });
        lock(&SYNCS).push(Arc::clone(&syncs));
        let (s, m, group) = (Arc::clone(&syncs), m.clone(), group.clone());
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(1)).await;
                let _ = m.group_entry_seen();
                *lock(&s.now) = (m.applied().map(|id| id.index), group.stored());
                s.ticks.fetch_add(1, SeqCst);
            }
        });
        tokio::spawn(work).await.unwrap();
        ticker.abort();
        lock(&SYNCS).retain(|s| !Arc::ptr_eq(s, &syncs));
        assert_eq!(*lock(&syncs.stuck), Vec::<PathBuf>::new());
        std::mem::take(&mut *lock(&syncs.done))
    }

    // req: ARC-3, RFT-004, FSM-2
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn the_workers_go_on_during_each_sync() {
        let tmp = tempfile::tempdir().unwrap();
        let (a_dir, b_dir) = (tmp.path().join("a"), tmp.path().join("b"));
        let raft_dir = tmp.path().join("raft");
        fs::create_dir(&raft_dir).unwrap();
        let group = GroupFile::open(&raft_dir).unwrap();
        let a = applied_to(&a_dir, 2).await.with_group(group.clone());
        let entry = |index, entry| Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(entry),
        };
        let part = |offset| LogEntry::RestorePart {
            id: 7,
            offset,
            bytes: b"part".to_vec(),
        };
        let entries = vec![
            entry(3, LogEntry::Group { id: [1; 16] }),
            entry(4, part(0)),
            entry(5, part(4)),
        ];
        let mut m = a.clone();
        let done = beside_syncs(tmp.path(), &a, &group, async move {
            for entry in entries {
                m.apply(vec![entry]).await.unwrap();
                // Back to the worker, which `in_place` has left: each has to leave it by itself.
                tokio::task::yield_now().await;
            }
        })
        .await;
        // None counts as applied, and the ID not as stored, before its sync has ended.
        let sync = |name: &str, applied, stored| (name.to_owned(), Some(applied), stored);
        let expected = [
            sync("raft", 2, false),
            sync(STAGING, 3, true),
            sync(STAGING, 4, true),
        ];
        assert_eq!(done, expected);
        assert_eq!(a.applied().map(|id| id.index), Some(5));

        let sent = a.clone().build_snapshot().await.unwrap();
        let b = applied_to(&b_dir, 2).await;
        let mut m = b.clone();
        let done = beside_syncs(tmp.path(), &b, &group, async move {
            // As above, between the staging and the pair.
            set_install_delay(Duration::from_millis(1));
            m.install_snapshot(&sent.meta, sent.snapshot).await.unwrap();
        })
        .await;
        let file = |ext| format!("{:020}.{ext}.tmp", 1);
        let expected = [
            sync(STAGING, 2, true),
            sync(&file("snap"), 5, true),
            sync(&file("stage"), 5, true),
            sync(&file("json"), 5, true),
            sync("b", 5, true),
        ];
        assert_eq!(done, expected);
        assert_eq!(b.staged(), Some((7, 8)));

        // As an append or a snapshot of the leader names the group.
        fs::remove_file(raft_dir.join("group")).unwrap();
        let group = GroupFile::open(&raft_dir).unwrap();
        let named = group.clone();
        let done = beside_syncs(tmp.path(), &b, &group, async move {
            assert!(named.keep([1; 16]));
        })
        .await;
        assert_eq!(done, [sync("raft", 5, false)]);
        assert!(group.stored());
    }

    /// Makes each `Restore` apply on this thread wait `d` after its decode.
    pub(crate) fn set_restore_delay(d: Duration) {
        RESTORE_DELAY.with(|c| c.set(d));
    }

    // req: ARC-7, RFT-004, FSM-2
    #[tokio::test]
    async fn one_thread_decodes_every_restore() {
        // ruling: M5-Q95: a new thread for each decode has a heap of its own, and the process grows.
        let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut m = applied_to(a_dir.path(), 1).await;
        let passes = |m: &Machine| m.decodes.run(|| PASSES.get());
        let meta = kiyome_snapshot::SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
        let archive = Fsm::new().save(Vec::new(), &meta, 0).unwrap();
        let len = u64::try_from(archive.len()).unwrap();
        for id in 1..=10 {
            let entry = |index, payload| Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
                payload: EntryPayload::Normal(payload),
            };
            let bytes = m.check_owned(archive.clone()).unwrap();
            let part = LogEntry::RestorePart {
                id: id.into(),
                offset: 0,
                bytes,
            };
            let restore = LogEntry::Restore { id: id.into(), len };
            let out = m
                .apply(vec![entry(2 * id, part), entry(2 * id + 1, restore)])
                .await
                .unwrap();
            assert_eq!(out[1].applied, Applied::None);
        }
        // Two passes for each check and each apply, and none on this thread.
        assert_eq!((passes(&m), PASSES.get()), (40, 0));

        let sent = m.build_snapshot().await.unwrap();
        let mut b = applied_to(b_dir.path(), 1).await;
        b.install_snapshot(&sent.meta, sent.snapshot).await.unwrap();
        assert_eq!((passes(&b), PASSES.get()), (2, 0));
    }

    // req: FSM-2
    #[tokio::test]
    async fn a_panic_leaves_the_thread_of_the_decodes() {
        let tmp = tempfile::tempdir().unwrap();
        let decodes = applied_to(tmp.path(), 1).await.decodes;
        let id = decodes.run(|| std::thread::current().id());
        let run = decodes.clone();
        let panicked = tokio::task::spawn_blocking(move || run.run(|| panic!("in a check"))).await;
        assert!(panicked.unwrap_err().is_panic());
        assert_eq!(decodes.run(|| std::thread::current().id()), id);
    }

    /// A machine in `dir` that applied blank entries up to `index`.
    async fn applied_to(dir: &Path, index: u64) -> Machine {
        let mut m = Machine::open(
            dir,
            DEFAULT_RESTORE_LIMITS,
            HaltCell::default(),
            Arc::new(FakeClock::default()),
        )
        .unwrap();
        let blank = |index| Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Blank,
        };
        m.apply((1..=index).map(blank).collect::<Vec<_>>())
            .await
            .unwrap();
        m
    }

    // req: SNAP-001, ARC-6
    #[tokio::test]
    async fn a_tracked_size_that_differs_is_reported_and_not_corrected() {
        // ruling: M4d-Q99.
        let tmp = tempfile::tempdir().unwrap();
        let m = applied_to(tmp.path(), 1).await;
        let logs = capture::Logs::default();
        tracing::subscriber::with_default(logs.clone(), || {
            let mut captured = m.capture().unwrap();
            let counted = captured.count().unwrap();
            assert_eq!(counted, captured.tracked);
            assert_eq!(logs.lines(), Vec::<String>::new());
            captured.tracked.bytes += 1;
            // The debug assertion, after the log line.
            let count = std::panic::AssertUnwindSafe(|| captured.count());
            assert!(std::panic::catch_unwind(count).is_err());
            assert_eq!(captured.tracked.bytes, counted.bytes + 1);
        });
        let lines = logs.lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        for part in [
            "tracked state size differs from the count",
            "tracked=",
            "counted=",
        ] {
            assert!(lines[0].contains(part), "{lines:?}");
        }
    }

    // req: RFT-004, RFT-003
    #[tokio::test]
    async fn a_pair_counts_when_it_holds_anything_applied() {
        // ruling: M4d-Q113.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        assert!(!has_pair(&dir.join("missing")).unwrap());
        // Half a pair, and one of a server that applied nothing.
        fs::write(path(dir, 9, "snap"), b"x").unwrap();
        applied_to(dir, 0).await.build_snapshot().await.unwrap();
        assert_eq!(pairs(dir).unwrap().len(), 1);
        fs::write(path(dir, 8, "json"), b"x").unwrap();
        assert!(!has_pair(dir).unwrap());
        // One that does not read may hold anything.
        fs::write(path(dir, 8, "snap"), b"x").unwrap();
        assert!(has_pair(dir).unwrap());
        remove_pair(dir, 8).unwrap();
        applied_to(dir, 2).await.build_snapshot().await.unwrap();
        assert!(has_pair(dir).unwrap());
    }

    // req: RFT-004, RFT-003
    #[tokio::test]
    async fn a_group_entry_is_met_once_and_a_restore_does_not_reset_it() {
        // ruling: M4d-Q95.
        let tmp = tempfile::tempdir().unwrap();
        let raft_dir = tempfile::tempdir().unwrap();
        let group = GroupFile::open(raft_dir.path()).unwrap();
        let mut m = applied_to(tmp.path(), 2).await.with_group(group.clone());
        assert!(!m.group_entry_seen());
        let entry = |index, entry| Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(entry),
        };
        let at = m.store_index();
        let first = entry(3, LogEntry::Group { id: [1; 16] });
        let answer = m.apply(vec![first]).await.unwrap();
        // It takes no store index.
        let none = |index| Committed {
            applied: Applied::None,
            index,
        };
        assert_eq!(answer, [none(at)]);
        assert!(m.group_entry_seen());
        assert_eq!((group.group().get(), group.stored()), (Some([1; 16]), true));

        // The archive of another machine.
        let other = tempfile::tempdir().unwrap();
        let (mut file, ..) = applied_to(other.path(), 1).await.save_user().unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        let len = u64::try_from(bytes.len()).unwrap();
        let part = LogEntry::RestorePart {
            id: 7,
            offset: 0,
            bytes,
        };
        let restore = entry(5, LogEntry::Restore { id: 7, len });
        let answers = m.apply(vec![entry(4, part), restore]).await.unwrap();
        assert!(matches!(answers[1].applied, Applied::None), "{answers:?}");
        assert!(m.group_entry_seen());
        let second = entry(6, LogEntry::Group { id: [2; 16] });
        m.apply(vec![second]).await.unwrap();
        assert_eq!(group.group().get(), Some([1; 16]));
    }

    // req: RFT-003, CAT-001
    #[test]
    fn only_a_refused_node_id_is_logged_at_apply() {
        // server.md §5.6: every server logs it, as it applies the entry.
        let node = |name: &str, id: &str| RegisterRequest {
            node: name.into(),
            id: id.into(),
            address: "192.0.2.1".into(),
            check: Some(Box::new(HealthCheck {
                check_id: "serfHealth".into(),
                status: "passing".into(),
                ..HealthCheck::default()
            })),
            ..RegisterRequest::default()
        };
        // http-api.md §4.3.1: a key with a dot is refused, and the text shows the pair.
        let bad_meta = RegisterRequest {
            service: Some(Box::new(NodeService {
                service: "web".into(),
                meta: Some([("a.b".to_owned(), "hunter2".to_owned())].into()),
                ..NodeService::default()
            })),
            ..node("n2", "")
        };
        let requests = [
            node("n1\nforged", "00000000-0000-4000-8000-000000000001"),
            node("n1\nforged", "00000000-0000-4000-8000-000000000002"),
            bad_meta,
            node("", ""),
            node(&"x".repeat(100_000), "00000000-0000-4000-8000-000000000001"),
            // A rename onto the long name: refused, with that name in the text twice.
            node("n3", "00000000-0000-4000-8000-000000000003"),
            node(&"x".repeat(100_000), "00000000-0000-4000-8000-000000000003"),
        ];
        let entries: Vec<_> = (1..)
            .zip(&requests)
            .map(|(index, request)| {
                let body = kiyome_codec::to_vec(request).unwrap();
                Entry {
                    log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
                    payload: EntryPayload::Normal(LogEntry::Fsm {
                        now_unix_nanos: 0,
                        entry: [&[MessageType::Register.id()], &body[..]].concat(),
                    }),
                }
            })
            .collect();
        let tmp = tempfile::tempdir().unwrap();
        let logs = capture::Logs::default();
        let out = tracing::subscriber::with_default(logs.clone(), || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut m = applied_to(tmp.path(), 0).await;
                m.apply(entries).await.unwrap()
            })
        });
        let texts: Vec<&str> = out
            .iter()
            .filter_map(|c| match &c.applied {
                Applied::Error(text) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert!(matches!(&texts[..], [_, meta, "Must provide node", long]
            if meta.contains("hunter2") && long.len() > 200_000));
        let lines = logs.lines();
        let [first, second] = &lines[..] else {
            panic!("{} lines", lines.len());
        };
        // The whole of a long text would be in every server's log.
        assert!(second.contains("node registration refused") && second.len() < 1000);
        assert_eq!(
            [first],
            [
                r#"unsu_server::raft::machine message=node registration refused error="failed inserting node: Error while renaming Node ID: \"00000000-0000-4000-8000-000000000002\": Node name n1\nforged is reserved by node 00000000-0000-4000-8000-000000000001 with name n1\nforged (192.0.2.1)""#
            ]
        );
    }

    // req: RFT-003, FSM-3
    #[tokio::test]
    async fn open_syncs_the_directory_before_it_trusts_a_pair() {
        // A process crash between a pair's rename and the directory sync leaves a pair that a
        // power loss could still take back; the log must not be purged up to it.
        let tmp = tempfile::tempdir().unwrap();
        let mut m = applied_to(tmp.path(), 2).await;
        m.build_snapshot().await.unwrap();
        drop(m);
        let open = || {
            Machine::open(
                tmp.path(),
                DEFAULT_RESTORE_LIMITS,
                HaltCell::default(),
                Arc::new(FakeClock::default()),
            )
        };
        set_sync_dir_fails(Some(""));
        let refused = open().map(|m| m.applied()).map_err(|e| e.to_string());
        set_sync_dir_fails(None);
        assert_eq!(refused, Err("snapshot directory: sync refused".to_owned()));
        assert_eq!(open().unwrap().applied().map(|id| id.index), Some(2));
    }

    // req: RFT-003, FSM-3
    #[tokio::test]
    async fn a_pair_whose_publish_failed_is_not_answered() {
        // The failed pair's rename may not be on disk, so the log must not be purged up to it.
        let tmp = tempfile::tempdir().unwrap();
        let mut m = applied_to(tmp.path(), 2).await;
        let failed = |m: &Machine| {
            set_sync_dir_fails(Some(""));
            let logs = capture::Logs::default();
            let answered = tracing::subscriber::with_default(logs.clone(), || m.build(None));
            set_sync_dir_fails(None);
            let [line] = &logs.lines()[..] else {
                panic!("one line: {:?}", logs.lines())
            };
            (answered.unwrap().0, line.clone())
        };
        let text = "snapshot not built: snapshot directory: sync refused";
        // ruling: M4d-Q80 (amended): the first one.
        let (none, line) = failed(&m);
        assert!(none == Meta::default() && line.ends_with(text), "{line}");
        assert!(m.newest().unwrap().is_none());
        let (first, _) = m.build(None).unwrap();
        let next = Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 3),
            payload: EntryPayload::Blank,
        };
        m.apply(vec![next]).await.unwrap();
        let (kept, line) = failed(&m);
        assert_eq!(kept, first);
        let text = format!("{text}; keeping the one before");
        assert!(line.ends_with(&text), "{line}");
        assert_eq!(m.newest().unwrap().unwrap().0, first);
        assert_eq!(m.build(None).unwrap().0.last_log_id.unwrap().index, 3);
    }

    // req: RFT-003, FSM-3
    #[tokio::test]
    async fn a_pair_whose_publish_failed_is_never_served() {
        // Neither a build's nor an install's, whoever asks before it is cleaned up.
        let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut a = applied_to(a_dir.path(), 3).await;
        let sent = a.build_snapshot().await.unwrap();
        let mut b = applied_to(b_dir.path(), 2).await;
        let (first, _) = b.build(None).unwrap();
        set_sync_dir_fails(Some(""));
        let built = b.write_pair(b.capture().unwrap());
        let served = b.newest().unwrap().unwrap().0;
        let installed = b.install_snapshot(&sent.meta, sent.snapshot).await;
        set_sync_dir_fails(None);
        assert!(built.is_err() && installed.is_err());
        assert_eq!(served, first);
        assert_eq!(b.newest().unwrap().unwrap().0, first);
    }

    // req: RFT-003, FSM-3
    #[tokio::test]
    async fn an_old_pair_that_cannot_be_removed_keeps_the_new_one() {
        let tmp = tempfile::tempdir().unwrap();
        let mut m = applied_to(tmp.path(), 2).await;
        m.build(None).unwrap();
        let old = path(tmp.path(), 1, "snap");
        // A directory: removing it as a file fails.
        fs::remove_file(&old).unwrap();
        fs::create_dir(&old).unwrap();
        m.build(None).unwrap();
        let next = Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 3),
            payload: EntryPayload::Blank,
        };
        m.apply(vec![next]).await.unwrap();
        let logs = capture::Logs::default();
        let built = tracing::subscriber::with_default(logs.clone(), || m.build(None));
        let built = built.unwrap().0;
        assert_eq!(built.last_log_id.unwrap().index, 3);
        assert_eq!(m.newest().unwrap().unwrap().0, built);
        let lines = logs.lines();
        let text = "old snapshot pairs not removed: ";
        assert!(matches!(&lines[..], [l] if l.contains(text)), "{lines:?}");
    }

    // req: SNAP-001, ARC-6
    #[tokio::test]
    async fn archive_over_the_ceiling_names_the_config_key() {
        // restore_max_bytes (1 GiB by default) above a ceiling of 100 bytes.
        RAW_CEILING.with(|c| c.set(Some(100)));
        let tmp = tempfile::tempdir().unwrap();
        let m = Machine::open(
            tmp.path(),
            DEFAULT_RESTORE_LIMITS,
            HaltCell::default(),
            Arc::new(FakeClock::default()),
        )
        .unwrap();
        assert_eq!(m.user_bound(), 100);
        m.check_len(100).unwrap();
        // ruling: M4c-Q93: the limit's text names the key.
        assert_eq!(
            m.check_len(101).unwrap_err().to_string(),
            "snapshot archive is larger than the limit of 100 bytes (limits.restore_max_bytes)"
        );
        RAW_CEILING.with(|c| c.set(None));
    }

    // req: RFT-003, FSM-2, ARC-7
    #[tokio::test]
    async fn restore_parts_past_the_apply_ceiling_stop_the_server() {
        // rulings: M4c-Q115, M8-Q5, with the ceiling lowered to 100 bytes.
        RAW_CEILING.with(|c| c.set(Some(100)));
        let part = |index, id, offset, len| Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(LogEntry::RestorePart {
                id,
                offset,
                bytes: vec![7; len],
            }),
        };
        for (id, offset, len) in [(1, 60, 41), (3, 0, 101)] {
            let tmp = tempfile::tempdir().unwrap();
            let halt = HaltCell::default();
            let clock = Arc::new(FakeClock::default());
            let mut m =
                Machine::open(tmp.path(), DEFAULT_RESTORE_LIMITS, halt.clone(), clock).unwrap();
            // A part that is not staged changes nothing, however large.
            m.apply(vec![part(1, 1, 0, 60), part(2, 2, 60, 200)])
                .await
                .unwrap();
            assert_eq!(m.staged(), Some((1, 60)));
            m.apply(vec![part(3, id, offset, len)]).await.unwrap_err();
            let why = format!("restore {id:032x} is larger than the ceiling of 100 bytes");
            assert_eq!(halt.get(), Some(&*not_taken(why)));
            assert_eq!(m.staged(), None);
            assert!(!tmp.path().join(STAGING).exists());
        }
        let tmp = tempfile::tempdir().unwrap();
        let mut m = applied_to(tmp.path(), 0).await;
        m.apply(vec![part(1, 4, 0, 60), part(2, 4, 60, 40)])
            .await
            .unwrap();
        assert_eq!(m.staged(), Some((4, 100)));
        RAW_CEILING.with(|c| c.set(None));
    }

    // req: ARC-6
    #[test]
    fn archive_end_check_bounds_total_decompressed_bytes() {
        // ruling: M4c-Q116: 32 MiB of zeros after the tar, in about 32 KiB of gzip.
        let meta = kiyome_snapshot::SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
        let archive = Fsm::new().save(Vec::new(), &meta, 0).unwrap();
        let mut tar = Vec::new();
        flate2::read::GzDecoder::new(&archive[..])
            .read_to_end(&mut tar)
            .unwrap();
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(&tar).unwrap();
        let zeros = vec![0; 1 << 20];
        for _ in 0..32 {
            gz.write_all(&zeros).unwrap();
        }
        let bomb = gz.finish().unwrap();
        assert!(bomb.len() < 1 << 20, "{}", bomb.len());
        let bound = 64 << 10;
        let start = std::time::Instant::now();
        let err = check_archive_end(&bomb, bound)
            .map_err(|e| end_error(&archive, e))
            .unwrap_err();
        assert!(start.elapsed() < Duration::from_secs(2));
        let cap = bound + (1 << 20);
        assert!(
            matches!(
                err,
                MachineError::Snapshot(SnapshotError::TooLarge { limit, .. }) if limit == cap
            ),
            "{err}"
        );
        check_archive_end(&archive, bound).unwrap();
    }

    fn archive() -> Vec<u8> {
        let meta = kiyome_snapshot::SnapshotMeta::new(1, 1, 0, Configuration::default(), 0);
        Fsm::new().save(Vec::new(), &meta, 0).unwrap()
    }

    // req: RFT-004, ARC-6
    #[tokio::test]
    async fn a_file_that_cannot_be_read_is_no_bad_archive() {
        // ruling: M5-Q76.
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("file");
        let archive = archive();
        let len = u64::try_from(archive.len()).unwrap();
        fs::write(&file, [&archive[..], b"more"].concat()).unwrap();
        let prepare = |file: &Path, len| {
            prepare_file(&File::open(file).unwrap(), len, NO_RESTORE_LIMITS)
                .map(|p| p.map(|p| p.meta().index).map_err(|e| e.to_string()))
                .map_err(|e| e.kind())
        };
        assert_eq!(prepare(&file, len), Ok(Ok(1)));
        // Cut by `len`, the archive is bad and the file is not.
        assert!(matches!(prepare(&file, len - 20), Ok(Err(_))));
        // Shorter than `len`, whatever it holds.
        for bytes in [&archive[..], b"x", b""] {
            fs::write(&file, bytes).unwrap();
            assert_eq!(prepare(&file, len + 1), Err(io::ErrorKind::UnexpectedEof));
        }
        // Cut after its length was checked: the error is kept, not only answered.
        for cut in [0, 5, archive.len() - 1] {
            fs::write(&file, &archive[..cut]).unwrap();
            let failure = RefCell::new(None);
            let mut part = Part {
                file: &File::open(&file).unwrap(),
                pos: 0,
                len,
                failure: &failure,
            };
            let mut read = Vec::new();
            let e = part.read_to_end(&mut read).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
            assert_eq!(read, archive[..cut]);
            let kept = failure.take().map(|e| e.kind());
            assert_eq!(kept, Some(io::ErrorKind::UnexpectedEof));
        }
        assert_eq!(prepare(tmp.path(), 1), Err(io::ErrorKind::IsADirectory));

        let snapshots = tmp.path().join("snapshots");
        let mut m = applied_to(&snapshots, 1).await;
        m.build_snapshot().await.unwrap();
        let next = Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 2),
            payload: EntryPayload::Blank,
        };
        m.apply(vec![next]).await.unwrap();
        m.build_snapshot().await.unwrap();
        drop(m);
        let open = || {
            let halt = HaltCell::default();
            let clock = Arc::new(FakeClock::default());
            Machine::open(&snapshots, DEFAULT_RESTORE_LIMITS, halt, clock)
        };
        let newest = path(&snapshots, 2, "snap");
        let good = fs::read(&newest).unwrap();
        // A directory in its place cannot be read, by root neither.
        fs::remove_file(&newest).unwrap();
        fs::create_dir(&newest).unwrap();
        let refused = open().map(drop).unwrap_err();
        assert!(matches!(&refused, MachineError::Io(e) if e.kind() == io::ErrorKind::IsADirectory));
        let text = refused.to_string();
        assert!(text.contains(newest.to_str().unwrap()), "{text}");
        assert!(text.contains("Is a directory"), "{text}");
        assert_eq!(pairs(&snapshots).unwrap(), [1, 2]);
        fs::remove_dir(&newest).unwrap();
        // A wrong byte is the pair's own fault.
        let mut bad = good.clone();
        bad[good.len() / 2] ^= 1;
        fs::write(&newest, bad).unwrap();
        let m = open().unwrap();
        assert_eq!(m.applied().map(|id| id.index), Some(1));
        m.remove_unreadable();
        assert_eq!(pairs(&snapshots).unwrap(), [1]);
    }

    /// Runs `work`, which decodes a state with the key `new` for `m`, and reads the old state of `m`
    /// during both passes of the decode.
    async fn reads_go_on_during<T>(m: &Machine, work: impl Future<Output = T>) -> T {
        let (reached, mut at) = tokio::sync::mpsc::unbounded_channel();
        let (go, wait) = std::sync::mpsc::channel();
        set_gate(Some(Gate { reached, go: wait }));
        let mut work = std::pin::pin!(work);
        let applied = m.applied();
        for _ in 0..2 {
            tokio::select! {
                _ = &mut work => panic!("ended without a decode"),
                reached = at.recv() => reached.unwrap(),
            }
            // Nobody holds the lock while the decode waits.
            drop(m.inner.try_lock().unwrap());
            assert_eq!(m.applied(), applied);
            assert!(!m.reader().snapshot().kv_entries().any(|e| e.key == "new"));
            go.send(()).unwrap();
        }
        let out = work.await;
        assert!(m.reader().snapshot().kv_entries().any(|e| e.key == "new"));
        out
    }

    /// The entry at `index` that sets the key `new`.
    fn set_new(index: u64) -> Entry<TypeConfig> {
        let set = KVSRequest {
            op: "set".into(),
            dir_ent: DirEntry {
                key: "new".into(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        };
        let body = kiyome_codec::to_vec(&set).unwrap();
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(LogEntry::Fsm {
                now_unix_nanos: 0,
                entry: [&[MessageType::Kvs.id()], &body[..]].concat(),
            }),
        }
    }

    // req: RFT-004, ARC-6
    #[tokio::test]
    async fn reads_go_on_during_the_decode_of_an_install() {
        // ruling: M5-Q76.
        let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut a = applied_to(a_dir.path(), 2).await;
        a.apply(vec![set_new(3)]).await.unwrap();
        let sent = a.build_snapshot().await.unwrap();
        let mut b = applied_to(b_dir.path(), 2).await;
        let machine = b.clone();
        reads_go_on_during(&machine, b.install_snapshot(&sent.meta, sent.snapshot))
            .await
            .unwrap();
        assert_eq!(machine.applied().map(|id| id.index), Some(3));
    }

    // req: FSM-2, ARC-6
    #[tokio::test]
    async fn reads_go_on_during_the_decode_of_a_restore() {
        // ruling: M5-Q76.
        let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut a = applied_to(a_dir.path(), 2).await;
        a.apply(vec![set_new(3)]).await.unwrap();
        let meta = kiyome_snapshot::SnapshotMeta::new(1, 3, 0, Configuration::default(), 0);
        let archive = lock(&a.inner).fsm.save(Vec::new(), &meta, 0).unwrap();
        let len = u64::try_from(archive.len()).unwrap();
        let entry = |index, payload| Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(payload),
        };
        let mut b = applied_to(b_dir.path(), 2).await;
        let part = LogEntry::RestorePart {
            id: 1,
            offset: 0,
            bytes: archive,
        };
        b.apply(vec![entry(3, part)]).await.unwrap();
        let machine = b.clone();
        let restore = vec![entry(4, LogEntry::Restore { id: 1, len })];
        let out = reads_go_on_during(&machine, b.apply(restore))
            .await
            .unwrap();
        assert_eq!(out[0].applied, Applied::None);
        assert_eq!(machine.applied().map(|id| id.index), Some(4));
    }

    // req: RFT-004, ARC-6
    #[tokio::test]
    async fn a_staging_that_cannot_be_read_is_named() {
        let tmp = tempfile::tempdir().unwrap();
        let mut m = applied_to(tmp.path(), 1).await;
        let part = Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 2),
            payload: EntryPayload::Normal(LogEntry::RestorePart {
                id: 1,
                offset: 0,
                bytes: b"x".to_vec(),
            }),
        };
        m.apply(vec![part]).await.unwrap();
        m.build_snapshot().await.unwrap();
        drop(m);
        let stage = path(tmp.path(), 1, "stage");
        fs::remove_file(&stage).unwrap();
        // Not empty, so that it is as long as the byte that is staged on every file system.
        fs::create_dir_all(stage.join("x")).unwrap();
        let clock = Arc::new(FakeClock::default());
        let halt = HaltCell::default();
        let refused = Machine::open(tmp.path(), DEFAULT_RESTORE_LIMITS, halt, clock);
        let text = refused.map(drop).unwrap_err().to_string();
        assert!(text.contains(stage.to_str().unwrap()), "{text}");
        assert!(text.contains("Is a directory"), "{text}");
    }
}
