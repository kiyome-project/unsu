//! `unsu snapshot` (cli.md §6.8; rulings M7-Q12, Q14, Q15 and Q24 to Q26).

use std::ffi::{OsStr, OsString};
use std::fmt::Display;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead as _, BufReader, Read, Seek as _, Write};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use kiyome_snapshot::{ArchiveError, Limits, SnapshotMeta, read_archive_streamed};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::oneshot;
use unsu_api::{Client, Error, Query, os_text};

use crate::command::Run;
use crate::global::{Connection, Env};
use crate::io::{Exit, Io, Stop};

#[derive(clap::Args)]
#[command(
    after_help = "FILE is replaced only when the whole snapshot is on the disk and its checksums are \
                  right. Until then it is written to FILE.unverified. It holds all values of the KV \
                  store and private keys: only its owner can read it, and it should stay so."
)]
pub(crate) struct Save {
    #[command(flatten)]
    connection: Connection,
    /// Put `version`, that of the leader, and `dc`, the datacenter, into the name of FILE, before its
    /// extension: one of them, or both with a comma between them
    #[arg(long, value_name = "WORDS", default_value = "")]
    append_filename: String,
    #[arg(value_name = "FILE")]
    arguments: Vec<OsString>,
}

#[derive(clap::Args)]
#[command(
    after_help = "This replaces ALL data of the datacenter by those in FILE. FILE is checked before \
                  anything is sent. -stale has no effect."
)]
pub(crate) struct Restore {
    #[command(flatten)]
    connection: Connection,
    #[arg(value_name = "FILE")]
    arguments: Vec<OsString>,
}

impl Run for Save {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.connection.client(env, io)?;
        let query = self.connection.query();
        let path = one_file(self.arguments)?;
        // ruling: M7-Q24: before anything is asked.
        refuse_taken(&path)?;
        let parts = name_parts(&self.append_filename, &client, &query, io).await?;
        let path = named(&path, &parts);
        refuse_taken(&path)?;
        let index = save(&client, &query, &path).await?;
        // unsu text: the second one
        io.written(
            &format!("Saved and verified snapshot to index {index}"),
            "The snapshot was saved.",
        );
        Ok(Exit::Ok)
    }
}

impl Run for Restore {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        let client = self.connection.client(env, io)?;
        let path = one_file(self.arguments)?;
        let (file, len) = open(&path)?;
        // ruling: M7-Q26. unsu text: Consul sends it, and the server refuses it.
        verify(&file).map_err(|why| {
            Stop::Failed(format!(
                "Error reading snapshot: {why}\nNothing was sent to the server."
            ))
        })?;
        let query = self.connection.query();
        let sent = client.snapshot_restore(file, len, &query);
        sent.await.map_err(|e| {
            let mut text = format!("Error restoring snapshot: {e}");
            if e.may_have_been_done() {
                // ruling: M7-Q26. unsu text
                text += "\nThe restore may still be applied: look before you try again.";
            }
            Stop::Failed(text)
        })?;
        // unsu text: the second one
        io.written("Restored snapshot", "The restore was done.");
        Ok(Exit::Ok)
    }
}

// unsu text
const NOT_REGULAR: &str = "not a regular file";

/// The snapshot at `path`, and its length.
pub(crate) fn open(path: &Path) -> Result<(File, u64), Stop> {
    let failed = |why: &str| {
        let path = path.display();
        Stop::Failed(format!("Error opening snapshot file: open {path}: {why}"))
    };
    let failed_io = |e: io::Error| failed(&os_text(&e));
    // First, as the opening of a pipe waits for its writer.
    if !fs::metadata(path).map_err(failed_io)?.is_file() {
        return Err(failed(NOT_REGULAR));
    }
    let file = File::open(path).map_err(failed_io)?;
    let len = file.metadata().map_err(failed_io)?.len();
    Ok((file, len))
}

/// The one argument. An empty one, as of `"$X"` without an `X`, names no file.
pub(crate) fn one_file(arguments: Vec<OsString>) -> Result<PathBuf, Stop> {
    let given = arguments.len();
    if given > 1 {
        let why = format!("Too many arguments (expected 1, got {given})");
        return Err(Stop::Failed(why));
    }
    let file = arguments.into_iter().next().filter(|f| !f.is_empty());
    let file = file.ok_or_else(|| Stop::Failed("Missing FILE argument".to_owned()));
    file.map(PathBuf::from)
}

/// What `-append-filename` adds to the name (ruling M7-Q25), in the order of
/// `fixtures/cli/more/f14-save.txt`.
async fn name_parts(
    words: &str,
    client: &Client,
    query: &Query,
    io: &mut Io<'_>,
) -> Result<Vec<String>, Stop> {
    let words: Vec<_> = words.split(',').filter(|w| !w.is_empty()).collect();
    for word in words.iter().filter(|w| !["version", "dc"].contains(w)) {
        // unsu text
        io.err(&format!(
            "[WARN] -append-filename: {word} has no effect, only version and dc have"
        ));
    }
    // unsu text
    let failed = |word: &str, why: &dyn Display| {
        Stop::Failed(format!(
            "Error saving snapshot: no {word} for -append-filename: {why}"
        ))
    };
    let mut parts = Vec::new();
    if words.contains(&"version") {
        let state = client.autopilot_state(query).await;
        let mut state = state.map_err(|e| failed("version", &e))?;
        let leader = state.servers.remove(&state.leader).unwrap_or_default();
        parts.push(("version", leader.version));
    }
    if words.contains(&"dc") {
        let agent = client.agent_self().await.map_err(|e| failed("dc", &e))?;
        parts.push(("dc", agent.config.datacenter));
    }
    let checked = parts.into_iter().map(|(word, part)| {
        // A slash would lead to another directory.
        let plain = |c: char| c.is_ascii_alphanumeric() || "-_.+~".contains(c);
        if part.is_empty() || !part.chars().all(plain) {
            let why = format!("{part:?} cannot stand in a name");
            return Err(failed(word, &why));
        }
        Ok(part)
    });
    checked.collect()
}

/// `path` with `parts` before the last extension of its name, or at the end without one.
fn named(path: &Path, parts: &[String]) -> PathBuf {
    let path = path.as_os_str().as_bytes();
    let name = path.iter().rposition(|&b| b == b'/').map_or(0, |at| at + 1);
    let dot = path.iter().rposition(|&b| b == b'.');
    let (stem, extension) = path.split_at(dot.filter(|&at| at >= name).unwrap_or(path.len()));
    let mut all = stem.to_vec();
    for part in parts {
        all.push(b'-');
        all.extend_from_slice(part.as_bytes());
    }
    all.extend_from_slice(extension);
    OsString::from_vec(all).into()
}

/// `path` with `.unverified` behind it.
fn unverified(path: &Path) -> PathBuf {
    [path.as_os_str(), OsStr::new(".unverified")]
        .into_iter()
        .collect::<OsString>()
        .into()
}

/// Golden file `snapshot-save-dir.stderr`
fn renaming(path: &Path, why: &str) -> Stop {
    let (from, to) = (unverified(path), path.display());
    let from = from.display();
    let why = format!("Error renaming \"{from}\" to \"{to}\": rename {from} {to}: {why}");
    Stop::Failed(why)
}

/// Refuses a `path` that a file cannot or must not replace: for root, a rename over `/dev/null` works.
fn refuse_taken(path: &Path) -> Result<(), Stop> {
    match fs::symlink_metadata(path) {
        Ok(there) if there.is_dir() => Err(renaming(path, "file exists")),
        Ok(there) if !there.is_file() && !there.is_symlink() => Err(renaming(path, NOT_REGULAR)),
        _ => Ok(()),
    }
}

fn writing(why: impl Display) -> Stop {
    Stop::Failed(format!("Error writing unverified snapshot file: {why}"))
}

#[expect(clippy::needless_pass_by_value, reason = "for `map_err`")]
fn writing_io(e: io::Error) -> Stop {
    writing(os_text(&e))
}

/// `FILE.unverified`, as long as it is not renamed: dropping it removes the file.
struct Part {
    path: PathBuf,
    file: File,
}

impl Part {
    fn new(path: PathBuf) -> Result<Self, Stop> {
        // An old one, also a link. If it cannot go, `create_new` says so.
        let _ = fs::remove_file(&path);
        let mut options = OpenOptions::new();
        let options = options.read(true).write(true).create_new(true).mode(0o600);
        let file = options
            .open(&path)
            .map_err(|e| writing(format!("open {}: {}", path.display(), os_text(&e))))?;
        Ok(Self { path, file })
    }

    /// Whether the name still leads to this file: another save to the same FILE replaces it.
    fn is_there(&self) -> bool {
        let id = |m: fs::Metadata| (m.dev(), m.ino());
        let there = fs::symlink_metadata(&self.path).map(id).ok();
        there.is_some() && there == self.file.metadata().map(id).ok()
    }
}

impl Drop for Part {
    fn drop(&mut self) {
        if self.is_there() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// Saves to `path` and gives the index (ruling M7-Q24). After an error `path` is as it was.
async fn save(client: &Client, query: &Query, path: &Path) -> Result<u64, Stop> {
    // They would end the process and leave the part behind.
    let mut interrupt = signal(SignalKind::interrupt()).map_err(writing_io)?;
    let mut terminate = signal(SignalKind::terminate()).map_err(writing_io)?;
    let part = Part::new(unverified(path))?;
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty());
    let dir = dir.unwrap_or(Path::new("."));
    // Before the work: without it nobody can say that the new name is on the disk.
    let synced =
        File::open(dir).map_err(|e| writing(format!("open {}: {}", dir.display(), os_text(&e))))?;
    let index = tokio::select! {
        index = fill(client, query, &part.file) => index?,
        _ = interrupt.recv() => return Err(stopped()),
        _ = terminate.recv() => return Err(stopped()),
    };
    if !part.is_there() {
        // unsu text
        let why = "it is not the file that was written: does another save run?";
        return Err(renaming(path, why));
    }
    fs::rename(&part.path, path).map_err(|e| renaming(path, &os_text(&e)))?;
    renamed(path, synced.sync_all())?;
    Ok(index)
}

/// The end of a save whose directory was `synced`.
fn renamed(path: &Path, synced: io::Result<()>) -> Result<(), Stop> {
    match synced {
        // Some file systems cannot do it for a directory.
        Err(e) if e.kind() != io::ErrorKind::InvalidInput => {
            let (path, why) = (path.display(), os_text(&e));
            // unsu text
            Err(Stop::Failed(format!(
                "Error syncing the directory of {path}: {why}\n\
                 {path} is the new snapshot, but a crash may undo that."
            )))
        }
        _ => Ok(()),
    }
}

// unsu text
fn stopped() -> Stop {
    Stop::Failed("Error saving snapshot: stopped by a signal".to_owned())
}

/// Fills `file` with a snapshot, and gives its index when it is on the disk and whole.
async fn fill(client: &Client, query: &Query, file: &File) -> Result<u64, Stop> {
    let to = tokio::fs::File::from_std(file.try_clone().map_err(writing_io)?);
    let index = client.snapshot_save(query, to).await;
    let index = index.map_err(|e| match e {
        // cli.md §6.8
        Error::Lost(_) | Error::File(_) => writing(e),
        _ => Stop::Failed(format!("Error saving snapshot: {e}")),
    })?;
    let file = file.try_clone().map_err(writing_io)?;
    let (tx, rx) = oneshot::channel();
    // Not `spawn_blocking`: after a signal the end of the runtime would wait for it.
    let check = move || {
        let checked = file.sync_all().map_err(writing_io).and_then(|()| {
            verify(&file)
                .map_err(|why| Stop::Failed(format!("Error verifying snapshot file: {why}")))
        });
        let _ = tx.send(checked);
    };
    let thread = std::thread::Builder::new().spawn(check);
    thread.map_err(writing_io)?;
    rx.await.map_err(writing)??;
    Ok(index)
}

/// Whether `file` is a whole archive, see [`read`].
fn verify(file: &File) -> Result<(), String> {
    // Whoever takes the snapshot has a limit for its size.
    let limits = Limits {
        state_bin: u64::MAX,
        ..Limits::DEFAULT
    };
    read(file, limits, |_| ()).map(drop)
}

/// The `meta.json` of `file`, and what `state` made of its `state.bin`, if `file` is a whole archive with
/// right checksums, nothing behind it and no more than `limits`. Else why not, in the words of Consul
/// where they are recorded (cli.md §6.8, `http-api.md` §7.5 and §9.26). It keeps nothing in memory.
pub(crate) fn read<T>(
    mut file: &File,
    limits: Limits,
    state: impl FnOnce(&mut dyn Read) -> T,
) -> Result<(SnapshotMeta, T), String> {
    let unpack = |why: &str| format!("failed to decompress snapshot: {why}");
    let mut head = Vec::new();
    let read = file
        .rewind()
        .and_then(|()| file.take(10).read_to_end(&mut head));
    read.map_err(|e| os_text(&e))?;
    match head.as_slice() {
        [] => return Err(unpack("EOF")),
        head if head.len() < 10 => return Err(unpack("unexpected EOF")),
        [0x1f, 0x8b, 8, ..] => {}
        _ => return Err(unpack("gzip: invalid header")),
    }
    file.rewind().map_err(|e| os_text(&e))?;
    let mut in_state = false;
    let whole = read_archive_streamed(file, limits, |input| {
        let done = state(input);
        // An input that failed once fails again.
        in_state = io::copy(input, &mut io::sink()).is_err();
        Ok::<_, ArchiveError>(done)
    });
    let whole = whole.map_err(|e| {
        let why = match e {
            ArchiveError::Gzip(e) | ArchiveError::Tar(e) if in_state => {
                format!("failed to read or write snapshot data: {}", eof(&e))
            }
            ArchiveError::Gzip(e) => format!("failed reading snapshot: {}", eof(&e)),
            // `http-api.md` §9.26: Go's words; those of our reader show the bytes.
            ArchiveError::Tar(e) => match &*eof(&e) {
                cut @ "unexpected EOF" => format!("failed reading snapshot: {cut}"),
                _ => "failed reading snapshot: archive/tar: invalid tar header".to_owned(),
            },
            ArchiveError::Missing("SHA256SUMS") => "failed checking integrity of snapshot: \
                 file missing for \"meta.json\""
                .to_owned(),
            ArchiveError::Checksum(member) | ArchiveError::Missing(member) => {
                format!("failed checking integrity of snapshot: hash check failed for \"{member}\"")
            }
            other => other.to_string(),
        };
        format!("failed to read snapshot file: {why}")
    })?;
    // It stops at the end of the tar: the checksum of gzip comes behind that.
    file.rewind().map_err(|e| os_text(&e))?;
    let mut gzip = flate2::bufread::GzDecoder::new(BufReader::new(file));
    let mut tail = Tail::default();
    // Room for the other two members, and for what a tar has around them.
    let most = limits.state_bin.saturating_add(4 << 20);
    io::copy(&mut gzip.by_ref().take(most), &mut tail).map_err(|e| eof(&e))?;
    if tail.all == most {
        // unsu text
        return Err(format!("it is larger than the limit of {most} bytes"));
    }
    // shortcut: only zeros behind the end are seen, until kiyome-snapshot checks the end of a stream.
    let end = tail.data.next_multiple_of(512).saturating_add(1024);
    if tail.all > end {
        let unread = tail.all.saturating_sub(end);
        return Err(format!("{unread} unread uncompressed bytes remain"));
    }
    let behind = gzip.into_inner().fill_buf().map(|rest| !rest.is_empty());
    if behind.map_err(|e| os_text(&e))? {
        // unsu text
        return Err("there are bytes behind the end of the snapshot".to_owned());
    }
    Ok(whole)
}

/// Counts the bytes that are written to it.
#[derive(Default)]
struct Tail {
    all: u64,
    /// As far as the last one that is not zero.
    data: u64,
}

impl Write for Tail {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        if let Some(at) = bytes.iter().rposition(|&b| b != 0) {
            self.data = self.all.saturating_add(len(at)).saturating_add(1);
        }
        self.all = self.all.saturating_add(len(bytes.len()));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// `e`, or Go's words for an early end. The tar reader has only a text for that.
fn eof(e: &io::Error) -> String {
    let text = e.to_string();
    let tar = ["failed to read entire block", "unexpected EOF during skip"];
    if e.kind() == io::ErrorKind::UnexpectedEof || tar.contains(&&*text) {
        "unexpected EOF".to_owned()
    } else {
        os_text(e)
    }
}

#[cfg(test)]
pub(crate) mod tests;
