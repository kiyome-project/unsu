//! The snapshot stream `0x05` (`rpc.md` §6, §9.7, §9.11, §9.17 r; rulings M4c-Q37, Q38, Q93,
//! Q102, Q105): one request header, then a save's archive from the server or a restore's
//! archive from the client.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_rpc::{BoxIo, Conn, ValueReader};
use kiyome_snapshot::ArchiveError;
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader, ReadBuf};
use tokio::time::timeout;
use unsu_fsm::SnapshotError;
use unsu_rpc::{
    FORWARDED, FORWARDED_SNAPSHOT_BYTE, NO_LEADER, NO_PATH, Route, SNAPSHOT_HEADER_MAX,
    SNAPSHOT_READ_FAILED, STALE_RESTORE, TARGET_LEN, Target, decode_body,
};
use unsu_structs::go::quote;
use unsu_structs::{SnapshotRequest, SnapshotResponse};

use crate::forward::{Leader, Peer};
use crate::raft::{MachineError, RESTORE_PART, logged};
use crate::{RestoreError, Server};

// rpc.md §6: `Op` 0 saves, 1 restores.
const SAVE: i64 = 0;
const RESTORE: i64 = 1;

/// A save while another snapshot operation runs here (ruling M4c-Q102).
// unsu text
const SAVE_BUSY: &str = "a snapshot save is already running";

/// The length of a gzip header (RFC 1952): an archive cut inside it does not decompress.
const GZIP_HEADER: usize = 10;

/// The most bytes one read takes from the client or the leader.
const CHUNK: usize = 8 << 10;

/// The most bytes of a save's archive that are read from its file at once.
const FILE_CHUNK: usize = 64 << 10;

/// The most bytes one read takes while the header is read.
// ruling: M4c-Q119
const HEADER_CHUNK: usize = 1 << 10;

/// The connection's stream after the header: the bytes read past it first.
type Io = Pushback<BoxIo>;

/// Serves one `0x05` connection, or one that another server relays: behind the [`Target`] it is
/// for, which is checked before the header is decoded (ruling M4d-Q118).
pub(crate) async fn serve_snapshot(server: Server, conn: Conn<Route>) {
    let mut io = conn.io;
    let idle = server.0.config.limits.rpc_client_timeout;
    let budget = Arc::clone(&server.0.listener_budget);
    let read = async {
        let mut taken = true;
        if conn.route == Route::ForwardedSnapshot {
            let mut to = [0; TARGET_LEN];
            io.read_exact(&mut to).await.map_err(|e| e.to_string())?;
            taken = server.takes(&Target::from_bytes(to));
        }
        let (raw, left) = read_header(&mut io, budget).await?;
        Ok((taken, raw, left))
    };
    let outcome = match timeout(idle, read).await {
        Ok(Ok((true, raw, left))) => serve(&server, &mut Pushback::new(io, left), &raw).await,
        Ok(Ok((false, _, left))) => refuse(&mut Pushback::new(io, left), NO_LEADER).await,
        Ok(Err(e)) => Err(e),
        // unsu text
        Err(_) => Err("no header within the client timeout".to_owned()),
    };
    if let Err(why) = outcome {
        tracing::debug!("snapshot connection from {}: {:?}", conn.peer, logged(&why));
    }
}

/// Hands a [`ValueReader`] at most [`HEADER_CHUNK`] bytes per read, keeping a copy of the last
/// chunk and the count of all of them, so the bytes read past the header can be recovered.
struct Chunks<'a, R> {
    io: &'a mut R,
    last: Vec<u8>,
    total: usize,
}

impl<R: AsyncRead + Unpin> AsyncRead for Chunks<'_, R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let mut chunk = [0u8; HEADER_CHUNK];
        let room = buf.remaining().min(HEADER_CHUNK);
        let mut read = ReadBuf::new(chunk.get_mut(..room).unwrap_or_default());
        ready!(Pin::new(&mut *this.io).poll_read(cx, &mut read))?;
        let got = read.filled();
        if !got.is_empty() {
            buf.put_slice(got);
            this.last.clear();
            this.last.extend_from_slice(got);
            this.total += got.len();
        }
        Poll::Ready(Ok(()))
    }
}

/// Reads the request header: one msgpack map within 4 MiB (rulings M4c-Q37, Q93), charged to
/// `budget`, and returns it with the bytes read past it.
///
/// ruling: M4c-Q119: in chunks of at most 1 KiB, so a 4 MiB header costs about 4 Ki reads, not
/// one per byte; up to 1 KiB of the archive may be read with the header, so a refused archive
/// that fits in the header's last chunk closes with a FIN, not a reset. The left-over is the
/// tail of the last chunk because the header is the stream's first value and `ValueReader`
/// scans what it holds before every read (kiyome-rpc v0.8.1, still in v0.12.2): its value ends
/// inside the last chunk. A kiyome-rpc upgrade must re-check this.
async fn read_header<R: AsyncRead + Unpin>(
    io: &mut R,
    budget: Arc<tokio::sync::Semaphore>,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    let chunks = Chunks {
        io,
        last: Vec::new(),
        total: 0,
    };
    let mut reader = ValueReader::new(chunks, SNAPSHOT_HEADER_MAX).with_budget(budget);
    let raw = reader
        .next()
        .await
        .map_err(|e| e.to_string())?
        // unsu text
        .ok_or("closed before a header")?;
    let chunks = reader.get_mut();
    let past = chunks.total.checked_sub(raw.len());
    debug_assert!(past.is_some_and(|p| p <= chunks.last.len()));
    let left = past
        .and_then(|p| chunks.last.len().checked_sub(p))
        .and_then(|at| chunks.last.get(at..))
        // unsu text
        .ok_or("header read past its last chunk")?;
    Ok((raw, left.to_vec()))
}

/// A stream that yields `front` before its own bytes; writes pass through (ruling M4c-Q119).
pub(crate) struct Pushback<R> {
    front: Vec<u8>,
    at: usize,
    inner: R,
}

impl<R> Pushback<R> {
    fn new(inner: R, front: Vec<u8>) -> Self {
        Self {
            front,
            at: 0,
            inner,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Pushback<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let front = this.front.get(this.at..).unwrap_or_default();
        if front.is_empty() {
            return Pin::new(&mut this.inner).poll_read(cx, buf);
        }
        let n = front.len().min(buf.remaining());
        buf.put_slice(front.get(..n).unwrap_or_default());
        this.at += n;
        Poll::Ready(Ok(()))
    }
}

impl<R: AsyncWrite + Unpin> AsyncWrite for Pushback<R> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

async fn serve(server: &Server, io: &mut Io, raw: &[u8]) -> Result<(), String> {
    let idle = server.0.config.limits.rpc_client_timeout;
    let req: SnapshotRequest = decode_body(raw).map_err(|e| e.text)?;
    let restore = req.op == RESTORE;
    // ruling: M4c-Q93: refusals before anything else, the archive unread (rpc.md §9.11, §9.17 r).
    let dc = &req.datacenter;
    if !dc.is_empty() && *dc != server.0.config.datacenter {
        return refuse(io, NO_PATH).await;
    }
    if req.op != SAVE && !restore {
        // rpc.md §9.17 r
        return refuse(io, &format!("unrecognized snapshot op {}", req.op)).await;
    }
    if restore && req.allow_stale {
        return refuse(io, STALE_RESTORE).await;
    }
    // rpc.md §9.11: no hold.
    let Some(leader) = server.await_leader(Duration::ZERO).await else {
        return refuse(io, NO_LEADER).await;
    };
    // ruling: M4c-Q102: after the header checks, before any archive byte past the header's
    // last chunk (ruling M4c-Q119).
    let Some(slot) = server.snapshot_slot() else {
        let busy = if restore {
            RestoreError::Busy.to_string()
        } else {
            SAVE_BUSY.to_owned()
        };
        return refuse(io, &busy).await;
    };
    let leader = match leader {
        // rpc.md §9.11: a stale save answers from this server's state.
        Leader::Other(_) if req.allow_stale => Leader::Me,
        l => l,
    };
    if !restore {
        return match leader {
            Leader::Me => save(server, io, slot, idle).await,
            Leader::Other(leader) => relay_save(server, io, &leader, raw, idle).await,
        };
    }
    // ruling: M4c-Q93: up to the half-close, under the bound of Q15.
    let archive = match read_archive(io, server.0.machine.user_bound(), idle).await? {
        Ok(archive) => archive,
        Err(len) => {
            let e = server.0.machine.check_len(len).err();
            let text = e.map_or_else(String::new, |e| {
                restore_text(&RestoreError::Refused(e), false)
            });
            return answer(io, &failure(text)?, idle).await;
        }
    };
    match leader {
        // Asked only now, as the archive can take long to come. Nothing is proposed yet.
        Leader::Me if server.defers(true) => {
            answer(io, &failure(NO_LEADER.to_owned())?, idle).await
        }
        Leader::Me => {
            let not_gzip = not_gzip(&archive);
            let cut = archive.len() < GZIP_HEADER;
            let reply = match server.restore_in(slot, archive).await {
                // rpc.md §9.7: Error "", Index 0, KnownLeader false.
                Ok(_) => failure(String::new())?,
                Err(RestoreError::Refused(e)) if not_gzip.is_some() && !bare(&e) => {
                    failure(not_gzip.unwrap_or_default().to_owned())?
                }
                Err(e) => failure(restore_text(&e, cut))?,
            };
            answer(io, &reply, idle).await
        }
        Leader::Other(leader) => {
            let wait = first_byte_wait(server, u64::try_from(archive.len()).unwrap_or(u64::MAX));
            relay_restore(server, io, &leader, raw, archive, wait).await
        }
    }
}

/// A reply of `error` with `Index` 0, `KnownLeader` false and `LastContact` 0.
fn failure(error: String) -> Result<Vec<u8>, String> {
    encode(&SnapshotResponse {
        error,
        ..SnapshotResponse::default()
    })
}

fn encode(reply: &SnapshotResponse) -> Result<Vec<u8>, String> {
    kiyome_codec::to_vec_with(reply, Options::consul()).map_err(|e| e.to_string())
}

/// Answers `text` and closes without reading on: with an archive unread, the close is a reset
/// (`rpc.md` §9.17 r).
async fn refuse(io: &mut Io, text: &str) -> Result<(), String> {
    let reply = failure(text.to_owned())?;
    io.write_all(&reply).await.map_err(|e| e.to_string())?;
    io.flush().await.map_err(|e| e.to_string())
}

/// Writes `bytes`, each chunk within `idle`, then closes the write side.
async fn answer(io: &mut Io, bytes: &[u8], idle: Duration) -> Result<(), String> {
    for chunk in bytes.chunks(CHUNK) {
        write(io, chunk, idle).await?;
    }
    close(io, idle).await
}

/// Closes the write side within `idle`: TLS first writes what it still holds, which a client
/// that reads nothing keeps waiting.
async fn close(io: &mut (impl AsyncWrite + Unpin), idle: Duration) -> Result<(), String> {
    timeout(idle, io.shutdown())
        .await
        // unsu text
        .map_err(|_| "the peer read nothing within the timeout".to_owned())?
        .map_err(|e| e.to_string())
}

async fn write(
    to: &mut (impl AsyncWrite + Unpin),
    bytes: &[u8],
    idle: Duration,
) -> Result<(), String> {
    timeout(idle, to.write_all(bytes))
        .await
        // unsu text
        .map_err(|_| "the peer read nothing within the timeout".to_owned())?
        .map_err(|e| e.to_string())
}

/// Reads what `from` has into `buf` within `wait`: 0 at the end.
async fn read_some(
    from: &mut (impl AsyncRead + Unpin),
    buf: &mut [u8],
    wait: Duration,
) -> Result<usize, String> {
    timeout(wait, from.read(buf))
        .await
        // unsu text
        .map_err(|_| "no byte within the timeout".to_owned())?
        .map_err(|e| e.to_string())
}

/// Reserves room for `room` more bytes in `v`, growing by doubling but never beyond `limit`
/// bytes in all (review M8): `room` is at most `limit - v.len()`.
fn reserve_within(v: &mut Vec<u8>, room: usize, limit: usize) {
    if v.capacity() - v.len() < room {
        let cap = v.capacity().saturating_mul(2).max(CHUNK).min(limit);
        v.reserve_exact(cap.saturating_sub(v.len()));
    }
}

/// The client's archive up to its half-close, or its length once it is over `bound`. `Err`
/// when the client sent no byte within `idle` (ruling M4c-Q93: a close without a reply).
async fn read_archive(
    io: &mut Io,
    bound: u64,
    idle: Duration,
) -> Result<Result<Vec<u8>, u64>, String> {
    let mut archive = Vec::new();
    let limit = usize::try_from(bound.saturating_add(1)).unwrap_or(usize::MAX);
    loop {
        let len = u64::try_from(archive.len()).unwrap_or(u64::MAX);
        if len > bound {
            return Ok(Err(len));
        }
        let room = bound
            .saturating_add(1)
            .saturating_sub(len)
            .min(CHUNK as u64);
        reserve_within(&mut archive, usize::try_from(room).unwrap_or(CHUNK), limit);
        let n = timeout(idle, (&mut *io).take(room).read_buf(&mut archive))
            .await
            // unsu text
            .map_err(|_| "no archive byte within the client timeout".to_owned())?
            .map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(Ok(archive));
        }
    }
}

/// Saves this server's state: the reply, then the archive (ruling M4c-Q93) from its file, each
/// chunk within `idle`, so a client that stops reading holds neither slot nor file for longer
/// (ruling M4d-Q101).
async fn save(
    server: &Server,
    io: &mut Io,
    slot: tokio::sync::OwnedMutexGuard<()>,
    idle: Duration,
) -> Result<(), String> {
    let machine = server.0.machine.clone();
    // The work owns the slot (ruling M4c-Q102), and the slot is held until the archive is sent.
    let (_slot, saved) = tokio::task::spawn_blocking(move || (slot, machine.save_user()))
        .await
        .map_err(|e| e.to_string())?;
    #[cfg(test)]
    tokio::time::sleep(tests::save_delay()).await;
    let (archive, index) = match saved {
        Ok(saved) => saved,
        Err(e) => return answer(io, &failure(e.to_string())?, idle).await,
    };
    // ruling: M4c-Q62: on the leader KnownLeader true and LastContact 0.
    let (known_leader, last_contact) = server.contact_meta();
    let reply = encode(&SnapshotResponse {
        index,
        known_leader,
        last_contact,
        ..SnapshotResponse::default()
    })?;
    write(io, &reply, idle).await?;
    let mut archive = BufReader::with_capacity(FILE_CHUNK, File::from_std(archive));
    relay(io, &mut archive, idle, idle, &AtomicBool::new(true)).await?;
    close(io, idle).await
}

/// Opens a snapshot connection to `leader` for it alone (ruling M4d-Q118) and sends it the
/// client's header unchanged (ruling M4c-Q38).
async fn dial_leader(
    server: &Server,
    leader: &Peer,
    header: &[u8],
    idle: Duration,
) -> Result<BoxIo, String> {
    let dialled = server.0.forward.dial(&leader.addr, FORWARDED_SNAPSHOT_BYTE);
    let mut io = dialled.await.map_err(|e| e.to_string())?;
    write(&mut io, &server.target(leader).to_bytes(), idle).await?;
    write(&mut io, header, idle).await?;
    Ok(io)
}

/// Copies `from` to the client until `from` ends or fails, the first read within `wait`, the
/// others within `idle`; sets `copied` once a byte reached the client. Returns how `from` ended:
/// the bytes read before an error are passed on first (review I1).
async fn relay(
    io: &mut Io,
    from: &mut (impl AsyncRead + Unpin),
    wait: Duration,
    idle: Duration,
    copied: &AtomicBool,
) -> Result<(), String> {
    let mut buf = vec![0; CHUNK];
    loop {
        let within = if copied.load(Ordering::Relaxed) {
            idle
        } else {
            wait
        };
        let n = match read_some(from, &mut buf, within).await? {
            0 => return Ok(()),
            n => n,
        };
        copied.store(true, Ordering::Relaxed);
        write(io, buf.get(..n).unwrap_or_default(), idle).await?;
    }
}

/// How long a relay waits for the leader's first byte when the leader proposes an archive of
/// `len` bytes: each part within `propose_timeout`, then the `Restore` entry (ruling M4c-Q101),
/// and the client timeout on top.
fn first_byte_wait(server: &Server, len: u64) -> Duration {
    let parts = len.div_ceil(RESTORE_PART as u64).saturating_add(1);
    server
        .0
        .propose_timeout
        .saturating_mul(u32::try_from(parts).unwrap_or(u32::MAX))
        .saturating_add(server.0.config.limits.rpc_client_timeout)
}

/// Ends a relay: a client that got none of the leader's reply gets the error after Consul's
/// prefix (rpc.md §9.4; ruling M4c-Q118), any other is closed.
async fn finish(
    io: &mut Io,
    copied: bool,
    end: Result<(), String>,
    idle: Duration,
) -> Result<(), String> {
    match end {
        // unsu text, after Consul's prefix
        Err(e) if !copied => answer(io, &failure(format!("{FORWARDED}{e}"))?, idle).await,
        end => {
            let closed = close(io, idle).await;
            end.and(closed)
        }
    }
}

/// A save on a follower: after the client's half-close, the leader's reply and archive
/// (`rpc.md` §9.11, ruling M4c-Q38).
async fn relay_save(
    server: &Server,
    io: &mut Io,
    leader: &Peer,
    header: &[u8],
    idle: Duration,
) -> Result<(), String> {
    // A save carries nothing after its header; what the client sends is dropped, up to the
    // header's bound (ruling M4c-Q118).
    let mut buf = vec![0; CHUNK];
    let mut dropped = 0;
    loop {
        let n = read_some(io, &mut buf, idle).await?;
        if n == 0 {
            break;
        }
        dropped += n;
        if dropped > SNAPSHOT_HEADER_MAX {
            // unsu text
            return Err("bytes after a save header".to_owned());
        }
    }
    let sent = async {
        let mut leader = dial_leader(server, leader, header, idle).await?;
        leader.shutdown().await.map_err(|e| e.to_string())?;
        Ok::<_, String>(leader)
    };
    // Final review M9: the leader builds the whole archive before its first byte; it is given
    // the time a restore at this server's bound would take, as its build has no bound of its own.
    let wait = first_byte_wait(server, server.0.machine.user_bound());
    let copied = AtomicBool::new(false);
    let end = match sent.await {
        Ok(mut leader) => relay(io, &mut leader, wait, idle, &copied).await,
        Err(e) => Err(e),
    };
    finish(io, copied.load(Ordering::Relaxed), end, idle).await
}

/// A restore on a follower: the archive to the leader, then its reply (`rpc.md` §9.11,
/// ruling M4c-Q38). The reply is read while the archive is sent, so a leader that refuses
/// before reading it (busy, no leader, its own bound) is still heard (review I1).
async fn relay_restore(
    server: &Server,
    io: &mut Io,
    leader: &Peer,
    header: &[u8],
    archive: Vec<u8>,
    wait: Duration,
) -> Result<(), String> {
    let idle = server.0.config.limits.rpc_client_timeout;
    let leader = match dial_leader(server, leader, header, idle).await {
        Ok(leader) => leader,
        Err(e) => return finish(io, false, Err(e), idle).await,
    };
    let (mut from, mut to) = tokio::io::split(leader);
    let copied = AtomicBool::new(false);
    let (end, written) = {
        let upload = async move {
            for chunk in archive.chunks(CHUNK) {
                write(&mut to, chunk, idle).await?;
            }
            // Final review M1: not held while the leader applies it.
            drop(archive);
            to.shutdown().await.map_err(|e| e.to_string())
        };
        let recv = relay(io, &mut from, wait, idle, &copied);
        tokio::pin!(upload, recv);
        let mut written = None;
        loop {
            tokio::select! {
                w = &mut upload, if written.is_none() => written = Some(w),
                end = &mut recv => break (end, written),
                // Final review M3: once the upload failed, a reply comes soon or not at all;
                // the failed write is the answer.
                () = tokio::time::sleep(idle), if matches!(written, Some(Err(_))) => {
                    break (Ok(()), written);
                }
            }
        }
    };
    // A write that failed explains a reply that never came.
    let end = written.unwrap_or(Ok(())).and(end);
    finish(io, copied.load(Ordering::Relaxed), end, idle).await
}

/// Whether `e` is answered bare: the limits name their config key (ruling M4c-Q105).
fn bare(e: &MachineError) -> bool {
    matches!(
        e,
        MachineError::Snapshot(SnapshotError::TooLarge { .. } | SnapshotError::Budget { .. })
            | MachineError::Unread(_)
    )
}

/// `rpc.md` §9.17 r: the answer to an input that is not gzip (`1f 8b 08`, §6).
fn not_gzip(archive: &[u8]) -> Option<&'static str> {
    match archive {
        [] => Some("failed to decompress snapshot: EOF"),
        [0x1f] | [0x1f, 0x8b] | [0x1f, 0x8b, 8, ..] => None,
        _ => Some("failed to decompress snapshot: gzip: invalid header"),
    }
}

/// The `Error` of a restore that failed (ruling M4c-Q105); `cut` when the archive is shorter
/// than a gzip header.
fn restore_text(e: &RestoreError, cut: bool) -> String {
    let RestoreError::Refused(m) = e else {
        return e.to_string();
    };
    match m {
        _ if bare(m) => m.to_string(),
        MachineError::Snapshot(SnapshotError::Archive(ArchiveError::Gzip(g))) if cut => {
            format!("failed to decompress snapshot: {g}")
        }
        // rpc.md §9.17 r
        MachineError::Snapshot(SnapshotError::Archive(ArchiveError::Tar(t))) => {
            format!("{SNAPSHOT_READ_FAILED}failed reading snapshot: {t}")
        }
        MachineError::Snapshot(SnapshotError::Archive(ArchiveError::Checksum(member))) => format!(
            "{SNAPSHOT_READ_FAILED}failed checking integrity of snapshot: hash check failed for {}",
            quote(member)
        ),
        // rpc.md §9.7
        _ => format!("{SNAPSHOT_READ_FAILED}{m}"),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::cell::Cell;

    use tokio::sync::Semaphore;

    use super::*;
    use crate::support::{Cluster, Opts, addr, sim, snapshot_call, snapshot_header};

    thread_local! {
        /// How long a save on this thread waits after its build, before its first byte.
        static SAVE_DELAY: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    }

    pub(super) fn save_delay() -> Duration {
        SAVE_DELAY.with(Cell::get)
    }

    /// A stream over `data` that counts its reads.
    struct Counting<'a> {
        data: &'a [u8],
        reads: usize,
    }

    impl AsyncRead for Counting<'_> {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            this.reads += 1;
            let (now, rest) = this.data.split_at(this.data.len().min(buf.remaining()));
            buf.put_slice(now);
            this.data = rest;
            Poll::Ready(Ok(()))
        }
    }

    /// A stream that never closes, as TLS to a client that reads nothing.
    struct Stuck;

    impl AsyncWrite for Stuck {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    // req: WIRE-004, SNAP-001, ARC-6
    #[tokio::test(start_paused = true)]
    async fn a_close_that_the_client_holds_up_ends_after_the_client_timeout() {
        // ruling: M4d-Q101: it holds the snapshot slot and the file of a save.
        let mut stuck = Stuck;
        let closed = close(&mut stuck, Duration::from_secs(5));
        let closed = timeout(Duration::from_secs(60), closed).await.unwrap();
        assert_eq!(
            closed.unwrap_err(),
            "the peer read nothing within the timeout"
        );
    }

    /// A save header of exactly `len` bytes, its `Token` padded.
    fn header(len: usize) -> Vec<u8> {
        // The padding's string header is 1, 2, 3 or 5 bytes; the empty Token's is 1.
        let bare = header_with(0).len();
        [1, 2, 3, 5]
            .into_iter()
            .filter_map(|k| (len + 1).checked_sub(bare + k))
            .map(header_with)
            .find(|h| h.len() == len)
            .unwrap()
    }

    fn header_with(n: usize) -> Vec<u8> {
        let r = SnapshotRequest {
            token: "t".repeat(n),
            ..SnapshotRequest::default()
        };
        kiyome_codec::to_vec_with(&r, Options::consul()).unwrap()
    }

    /// Reads a header off `header` followed by `archive`, then the rest through [`Pushback`];
    /// returns the header, the bytes after it and the reads taken for the header.
    async fn split(header: &[u8], archive: &[u8]) -> (Vec<u8>, Vec<u8>, usize) {
        let data = [header, archive].concat();
        let mut io = Counting {
            data: &data,
            reads: 0,
        };
        let budget = Arc::new(Semaphore::new(64 << 20));
        let (raw, left) = read_header(&mut io, budget).await.unwrap();
        let reads = io.reads;
        let mut rest = Vec::new();
        Pushback::new(io, left)
            .read_to_end(&mut rest)
            .await
            .unwrap();
        (raw, rest, reads)
    }

    // req: WIRE-004, ARC-6
    #[tokio::test]
    async fn header_and_archive_in_one_segment_come_back_whole() {
        // ruling: M4c-Q119: the bytes read past the header are the archive's prefix.
        let archive: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();
        for len in [45, 1000, 1500] {
            let h = header(len);
            let (raw, rest, _) = split(&h, &archive).await;
            assert_eq!((raw, rest), (h, archive.clone()), "{len}");
        }
    }

    // req: WIRE-004, ARC-6
    #[tokio::test]
    async fn header_ending_at_a_chunk_boundary_leaves_nothing_behind() {
        for len in [HEADER_CHUNK, 2 * HEADER_CHUNK] {
            let h = header(len);
            let (raw, rest, _) = split(&h, b"archive").await;
            assert_eq!((raw, rest), (h.clone(), b"archive".to_vec()), "{len}");
            let (raw, rest, _) = split(&h, b"").await;
            assert_eq!((raw, rest), (h, Vec::new()), "{len}");
        }
    }

    // req: WIRE-004, ARC-6
    #[tokio::test]
    async fn largest_header_takes_about_4_ki_reads() {
        // ruling: M4c-Q119: 1 KiB per read, not one byte.
        let h = header(SNAPSHOT_HEADER_MAX);
        let (raw, rest, reads) = split(&h, b"archive").await;
        assert_eq!(
            (raw.len(), rest),
            (SNAPSHOT_HEADER_MAX, b"archive".to_vec())
        );
        assert!(reads <= SNAPSHOT_HEADER_MAX / HEADER_CHUNK + 1, "{reads}");
    }

    // req: ARC-6
    #[test]
    fn archive_buffer_stays_within_its_limit() {
        // review M8: doubling stops at the limit.
        let limit = 5 * CHUNK + 123;
        let mut v = Vec::new();
        while v.len() < limit {
            let room = (limit - v.len()).min(CHUNK);
            reserve_within(&mut v, room, limit);
            assert!(v.capacity() - v.len() >= room);
            assert!(v.capacity() <= limit, "{}", v.capacity());
            v.resize(v.len() + room, 0);
        }
        assert_eq!(v.capacity(), limit);
    }

    // req: WIRE-004, SNAP-001
    #[test]
    fn relayed_save_waits_for_a_slow_leader() {
        // Final review M9: the leader builds for longer than the client timeout.
        let mut sim = sim(120);
        let opts = Opts {
            hcl: "limits {\n  rpc_client_timeout = \"2s\"\n}".into(),
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 3, &opts);
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let f = c.all().into_iter().find(|i| *i != l).unwrap();
            SAVE_DELAY.with(|d| d.set(Duration::from_secs(5)));
            let header = snapshot_header(SAVE, false, "dc1");
            let (reply, archive) = snapshot_call(&addr(f), &header, None, true).await?;
            SAVE_DELAY.with(|d| d.set(Duration::ZERO));
            assert_eq!(reply.error, "");
            kiyome_snapshot::read_archive(&archive[..])?;
            Ok(())
        });
        sim.run().unwrap();
    }
}
