//! What an agent owns, on the disk (AGT-003, ADR-0003, ruling M9-Q6).

use std::collections::BTreeSet;
use std::fs::{self, File, Permissions, TryLockError};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use redb::backends::FileBackend;
use redb::{
    Builder, Database, DatabaseError, ReadableDatabase, ReadableTable, StorageError,
    TableDefinition,
};
use serde::{Deserialize, Serialize};
use unsu_checks::{Critical, State, Status};
use unsu_config::Secret;
use unsu_state::fold;
use unsu_structs::{CheckType, NodeService};

use crate::local::{Kind, Last};
use crate::{Change, Check, Local, Now, Refusal, Saved, Service, Source};

/// Of the tables and rows below. A newer one is refused. Version 1 has no definitions but of TTL checks, and an
/// unsu that knows only that would take the others for maintenance modes (ruling M11-Q17).
const VERSION: u64 = 2;

type Rows = TableDefinition<'static, &'static str, &'static [u8]>;
type Written = Result<(), redb::Error>;

const META: TableDefinition<&str, u64> = TableDefinition::new("meta");
const SERVICES: Rows = TableDefinition::new("services");
const CHECKS: Rows = TableDefinition::new("checks");

/// Where an agent keeps what it owns. Its functions block.
pub trait Store: Send + Sync {
    /// All that was committed, with the states that checks have after a restart at `now`.
    ///
    /// # Errors
    /// Not all of it can be read. The agent must not start then: its first sync would remove from the
    /// catalog what is missing.
    fn load(&self, now: Now) -> Result<Saved, StoreError>;

    /// Commits `change`, whole or not at all. With `synced` damage of the file cannot undo it
    /// unnoticed; without, for states of checks alone, it costs half as much.
    ///
    /// # Errors
    /// The disk may have it all the same, if only its last sync failed. So what it changed has to be
    /// committed again, as it is then: see [`Unstored`].
    fn commit(&self, change: &Change, synced: bool) -> Result<(), StoreError>;
}

/// Why a store cannot be used. The texts name the file and the way out (unsu texts).
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// Its content is not what was written.
    #[error(
        "{} is damaged ({why}). The agent does not start, as it would remove the services of this \
         node from the catalog. Bring the file back from a backup, or move it away and register the \
         services again", file.display()
    )]
    Damaged {
        /// The file.
        file: PathBuf,
        /// What is wrong with it.
        why: String,
    },
    /// A later unsu wrote it.
    #[error(
        "{} has the version {version}, and this unsu knows {VERSION}: start the version of unsu \
         that wrote it, or a later one", file.display()
    )]
    Newer {
        /// The file.
        file: PathBuf,
        /// Its version.
        version: u64,
    },
    /// Another process has it.
    #[error(
        "{} is in use by another process: is an agent with this data_dir still running?",
        file.display()
    )]
    Locked {
        /// The file.
        file: PathBuf,
    },
    /// The system refused, for example as the disk is full.
    #[error("{}: {error}", file.display())]
    Io {
        /// The file.
        file: PathBuf,
        /// The error.
        error: io::Error,
    },
    /// The agent has stopped, or a [`StopsAt`].
    #[error("the store has stopped")]
    Stopped,
}

/// Why a change was not made.
#[derive(Debug, thiserror::Error)]
pub enum ChangeError {
    /// By the rules.
    #[error(transparent)]
    Refused(#[from] Refusal),
    /// It could not be stored.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// The [`fold`]ed IDs of what `Local` has otherwise than the store does or may. Only the IDs: what is
/// committed is always the entry of that moment.
#[derive(Default)]
pub struct Unstored {
    services: BTreeSet<String>,
    checks: BTreeSet<String>,
    synced: bool,
}

impl Unstored {
    /// Whether the store has all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.services.is_empty() && self.checks.is_empty()
    }

    /// Adds what `change` has, which is more than states of checks if it is to be `synced`.
    pub fn add(&mut self, change: &Change, synced: bool) {
        self.services.extend(change.services.keys().cloned());
        self.checks.extend(change.checks.keys().cloned());
        self.synced |= synced && !change.is_empty();
    }

    /// Adds the check `key`.
    pub fn add_check(&mut self, key: String) {
        self.checks.insert(key);
    }

    /// Whether the check `key` is in it.
    #[must_use]
    pub fn has_check(&self, key: &str) -> bool {
        self.checks.contains(key)
    }

    /// Commits all of it as `local` has it, and gives the IDs of its checks. If that fails, it stays.
    ///
    /// # Errors
    /// The store fails.
    pub async fn store(
        &mut self,
        store: &Arc<dyn Store>,
        local: &Local,
    ) -> Result<BTreeSet<String>, StoreError> {
        if self.is_empty() {
            return Ok(BTreeSet::new());
        }
        let change = local.entries(&self.services, &self.checks);
        commit(store, change, self.synced).await?;
        Ok(std::mem::take(self).checks)
    }
}

/// Commits `change` on a thread that may block.
async fn commit(store: &Arc<dyn Store>, change: Change, synced: bool) -> Result<(), StoreError> {
    let store = Arc::clone(store);
    let commit = tokio::task::spawn_blocking(move || store.commit(&change, synced));
    commit.await.map_err(|_| StoreError::Stopped)?
}

/// Makes a change of `local` once `store` has it. If that fails, `local` is as it was, and `unstored`
/// has the change. The future must not be dropped halfway: `store` could have what `local` has not.
///
/// # Errors
/// `make` refuses it, or the store fails.
pub async fn change(
    store: &Arc<dyn Store>,
    local: &mut Local,
    unstored: &mut Unstored,
    make: impl FnOnce(&mut Local) -> Result<Change, Refusal>,
) -> Result<Change, ChangeError> {
    let mut next = local.clone();
    let change = make(&mut next)?;
    if !change.is_empty() {
        if let Err(e) = commit(store, change.clone(), true).await {
            unstored.add(&change, true);
            return Err(e.into());
        }
        for key in change.services.keys() {
            unstored.services.remove(key);
        }
        for key in change.checks.keys() {
            unstored.checks.remove(key);
        }
        unstored.synced &= !unstored.is_empty();
    }
    *local = next;
    Ok(change)
}

/// The store in `data_dir/agent/state.redb`.
pub struct RedbStore {
    file: PathBuf,
    /// `None` after a failure: redb then refuses all further use, so the next commit opens the file
    /// again.
    db: Mutex<Option<Database>>,
    /// Set by a test: whether the disk is full.
    #[cfg(test)]
    full: Option<Arc<std::sync::atomic::AtomicBool>>,
}

#[derive(Serialize, Deserialize)]
struct ServiceRow {
    service: NodeService,
    token: String,
}

#[derive(Serialize, Deserialize)]
struct CheckRow {
    status: String,
    output: String,
    expires: i64,
    /// Absent for a check of a file.
    def: Option<CheckDef>,
    /// Of a check of a file, whose service it is for; M9 stored only those of the node.
    #[serde(default)]
    service: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct CheckDef {
    id: String,
    name: String,
    notes: String,
    service: Option<String>,
    token: String,
    alone: bool,
    /// Nanoseconds, if it has one.
    ttl: Option<u64>,
    /// What it does, as it was registered, but for the texts above. None for a maintenance mode, and for
    /// a check with nothing but its TTL, as M9 stored all.
    #[serde(default)]
    check: Option<CheckType>,
}

impl RedbStore {
    /// Opens the store below `data_dir`, or makes an empty one if there is none. All of the file is
    /// verified.
    ///
    /// # Errors
    /// It is damaged, newer or locked, or the system refuses.
    pub fn open(data_dir: &Path) -> Result<Self, StoreError> {
        let dir = data_dir.join("agent");
        let store = Self {
            file: dir.join("state.redb"),
            db: Mutex::new(None),
            #[cfg(test)]
            full: None,
        };
        // It names the directory.
        unsu_server::private_dir(&dir).map_err(|error| StoreError::Io {
            file: dir.clone(),
            error,
        })?;
        let there = store.file.try_exists().map_err(|e| store.io(e))?;
        if !there && data_dir.join("node-id").exists() {
            // unsu text. A lost file cannot be told from the first start of a version that has one.
            tracing::warn!(
                "{} is not there, though this agent has run before: what was registered at it over \
                 its API is gone, and so are these services from the catalog. That is right once, \
                 after an update from a version without this file",
                store.file.display()
            );
        }
        let db = match (!there).then(|| store.create(&dir)).transpose()?.flatten() {
            Some(new) => new,
            None => store.open_file()?,
        };
        *store.db.lock().unwrap_or_else(PoisonError::into_inner) = Some(db);
        Ok(store)
    }

    /// Makes the file under another name first, so one that is cut short is never taken for a new one.
    /// `None` if another process has just made it.
    fn create(&self, dir: &Path) -> Result<Option<Database>, StoreError> {
        let tmp = self.file.with_extension("new");
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&tmp)
            .map_err(|e| self.io(e))?;
        // Held until the file has its name.
        file.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => self.locked(),
            TryLockError::Error(e) => self.io(e),
        })?;
        if self.file.try_exists().map_err(|e| self.io(e))? {
            return Ok(None);
        }
        file.set_len(0).map_err(|e| self.io(e))?;
        let db = FileBackend::new(file).and_then(|file| builder().create_with_backend(file));
        let db = db.map_err(|e| self.opening(e))?;
        let write = || -> Result<(), redb::Error> {
            let tx = db.begin_write()?;
            tx.open_table(META)?.insert("version", VERSION)?;
            tx.open_table(SERVICES)?;
            tx.open_table(CHECKS)?;
            Ok(tx.commit()?)
        };
        write().map_err(|e| self.failed(e))?;
        fs::rename(&tmp, &self.file)
            .and_then(|()| File::open(dir)?.sync_all())
            .map_err(|e| self.io(e))?;
        Ok(Some(db))
    }

    fn open_file(&self) -> Result<Database, StoreError> {
        let mode = Permissions::from_mode(0o600);
        fs::set_permissions(&self.file, mode).map_err(|e| self.io(e))?;
        #[cfg(test)]
        if let Some(full) = &self.full {
            let db = tests::Disk::open(&self.file, Arc::clone(full));
            return db.map_err(|e| self.opening(e));
        }
        let db = builder().open(&self.file).map_err(|e| self.opening(e))?;
        let version = || -> Result<_, redb::Error> {
            let version = db.begin_read()?.open_table(META)?.get("version")?;
            Ok(version.map(|v| v.value()))
        };
        match version().map_err(|e| self.failed(e))? {
            Some(VERSION) => Ok(db),
            Some(1) => {
                let write = || -> Written {
                    let tx = db.begin_write()?;
                    tx.open_table(META)?.insert("version", VERSION)?;
                    Ok(tx.commit()?)
                };
                write().map_err(|e| self.failed(e))?;
                Ok(db)
            }
            Some(version) if version > VERSION => Err(StoreError::Newer {
                file: self.file.clone(),
                version,
            }),
            _ => Err(self.damaged(&"it has no version")),
        }
    }

    fn io(&self, error: io::Error) -> StoreError {
        let file = self.file.clone();
        StoreError::Io { file, error }
    }

    fn damaged(&self, why: &impl ToString) -> StoreError {
        StoreError::Damaged {
            file: self.file.clone(),
            why: why.to_string(),
        }
    }

    fn locked(&self) -> StoreError {
        let file = self.file.clone();
        StoreError::Locked { file }
    }

    fn opening(&self, e: DatabaseError) -> StoreError {
        match e {
            DatabaseError::DatabaseAlreadyOpen => self.locked(),
            DatabaseError::Storage(StorageError::Io(e))
                if !matches!(e.kind(), ErrorKind::InvalidData | ErrorKind::UnexpectedEof) =>
            {
                self.io(e)
            }
            e => self.damaged(&e),
        }
    }

    fn failed(&self, e: redb::Error) -> StoreError {
        match e {
            redb::Error::Io(e) => self.io(e),
            e => self.damaged(&e),
        }
    }

    fn service(row: &[u8]) -> Option<Service> {
        let row: ServiceRow = kiyome_codec::from_slice(row).ok()?;
        Some(Service {
            service: row.service,
            token: Secret::new(row.token),
            source: Source::Api,
        })
    }

    /// The state of a check, and the check if it is no one of a file.
    fn check(row: &[u8], now: Now) -> Option<(Last, Option<Check>)> {
        let row: CheckRow = kiyome_codec::from_slice(row).ok()?;
        let last = Last {
            state: State {
                status: Status::parse(&row.status)?,
                output: row.output,
            },
            expires: row.expires,
            service: row.service,
        };
        let Some(def) = row.def else {
            return Some((last, None));
        };
        let check = def.check.or_else(|| def.ttl.map(only_ttl));
        let kind = match &check {
            Some(check) => Kind::after_restart(check, last.clone(), now).ok()?,
            None => Kind::Maintenance,
        };
        let check = Check {
            id: def.id,
            name: def.name,
            notes: def.notes,
            service: def.service,
            token: Secret::new(def.token),
            source: Source::Api,
            expires: last.expires,
            alone: def.alone,
            kind,
            def: Arc::new(check.unwrap_or_default()),
            critical: Critical::default(),
        };
        Some((last, Some(check)))
    }

    /// The row of `s`; none if a file has it.
    fn service_row(s: &Service) -> Result<Option<Vec<u8>>, kiyome_codec::Error> {
        let row = ServiceRow {
            service: s.service.clone(),
            token: s.token.expose().to_owned(),
        };
        let own = s.source == Source::Api;
        own.then(|| kiyome_codec::to_vec(&row)).transpose()
    }

    /// The row of `c`: of one of a file only its state, as the file has the rest.
    fn check_row(c: &Check) -> Result<Vec<u8>, kiyome_codec::Error> {
        let of_file = c.source == Source::File;
        let ttl = c.ttl();
        let ttl = ttl.map(|t| u64::try_from(t.as_nanos()).unwrap_or(u64::MAX));
        let has_more =
            !matches!(c.kind, Kind::Maintenance) && ttl.map(only_ttl).as_ref() != Some(&*c.def);
        let row = CheckRow {
            status: c.status().as_str().to_owned(),
            output: c.output().to_owned(),
            expires: c.expires,
            service: c.service.clone().filter(|_| of_file),
            def: (!of_file).then(|| CheckDef {
                id: c.id.clone(),
                name: c.name.clone(),
                notes: c.notes.clone(),
                service: c.service.clone(),
                token: c.token.expose().to_owned(),
                alone: c.alone,
                ttl,
                check: has_more.then(|| CheckType::clone(&c.def)),
            }),
        };
        kiyome_codec::to_vec(&row)
    }

    fn write(db: &Database, rows: &[(Rows, &str, Option<Vec<u8>>)], synced: bool) -> Written {
        let mut tx = db.begin_write()?;
        // With one phase a damaged last commit is taken back at the next start.
        tx.set_two_phase_commit(synced);
        for (table, key, row) in rows {
            let mut table = tx.open_table(*table)?;
            match row {
                Some(row) => table.insert(key, &**row)?,
                None => table.remove(key)?,
            };
        }
        Ok(tx.commit()?)
    }
}

/// The definition of a check with this TTL and nothing else.
fn only_ttl(ttl: u64) -> CheckType {
    CheckType {
        ttl: i64::try_from(ttl).unwrap_or(i64::MAX),
        ..CheckType::default()
    }
}

fn builder() -> Builder {
    let mut b = Builder::new();
    // The file has some MiB at most; the default is 1 GiB.
    b.set_cache_size(16 << 20);
    b.set_check_integrity_on_open(true);
    b
}

impl Store for RedbStore {
    fn load(&self, now: Now) -> Result<Saved, StoreError> {
        let mut slot = self.db.lock().unwrap_or_else(PoisonError::into_inner);
        let db = match slot.take() {
            Some(db) => db,
            None => self.open_file()?,
        };
        let mut saved = Saved::default();
        // Whether every row has a content that fits its key.
        let mut read = || -> Result<bool, redb::Error> {
            let tx = db.begin_read()?;
            for row in tx.open_table(SERVICES)?.iter()? {
                let (key, row) = row?;
                let Some(s) = Self::service(row.value()) else {
                    return Ok(false);
                };
                if fold(&s.service.id) != key.value() {
                    return Ok(false);
                }
                saved.services.push(s);
            }
            for row in tx.open_table(CHECKS)?.iter()? {
                let (key, row) = row?;
                match Self::check(row.value(), now) {
                    Some((_, Some(c))) if fold(&c.id) == key.value() => saved.checks.push(c),
                    Some((last, None)) => {
                        saved.last.insert(key.value().to_owned(), last);
                    }
                    _ => return Ok(false),
                }
            }
            Ok(true)
        };
        if !read().map_err(|e| self.failed(e))? {
            return Err(self.damaged(&"an entry cannot be read"));
        }
        *slot = Some(db);
        Ok(saved)
    }

    fn commit(&self, change: &Change, synced: bool) -> Result<(), StoreError> {
        let mut rows = Vec::new();
        let codec = |e: kiyome_codec::Error| self.io(io::Error::other(e.to_string()));
        for (key, s) in &change.services {
            let row = s.as_ref().map(|s| Self::service_row(s)).transpose();
            rows.push((SERVICES, &**key, row.map_err(codec)?.flatten()));
        }
        for (key, c) in &change.checks {
            let row = c.as_ref().map(|c| Self::check_row(c)).transpose();
            rows.push((CHECKS, &**key, row.map_err(codec)?));
        }
        let mut slot = self.db.lock().unwrap_or_else(PoisonError::into_inner);
        let db = match slot.take() {
            Some(db) => db,
            None => self.open_file()?,
        };
        Self::write(&db, &rows, synced).map_err(|e| self.failed(e))?;
        *slot = Some(db);
        Ok(())
    }
}

/// For tests: a store that fails for good at its `commit`-th commit, counted from 1, before or `after`
/// that is on the disk, as an agent that is killed there.
pub struct StopsAt<S> {
    store: S,
    commit: usize,
    after: bool,
    done: AtomicUsize,
}

impl<S: Store> StopsAt<S> {
    /// `store` until then.
    pub fn new(store: S, commit: usize, after: bool) -> Self {
        Self {
            store,
            commit,
            after,
            done: AtomicUsize::new(0),
        }
    }
}

impl<S: Store> Store for StopsAt<S> {
    fn load(&self, now: Now) -> Result<Saved, StoreError> {
        self.store.load(now)
    }

    fn commit(&self, change: &Change, synced: bool) -> Result<(), StoreError> {
        let n = self.done.fetch_add(1, Ordering::SeqCst) + 1;
        if n < self.commit {
            return self.store.commit(change, synced);
        }
        if n == self.commit && self.after {
            self.store.commit(change, synced)?;
        }
        Err(StoreError::Stopped)
    }
}

#[cfg(test)]
mod tests;
