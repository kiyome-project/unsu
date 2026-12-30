//! The snapshot stream `0x05` (`rpc.md` §6, §9.7, §9.11, §9.17 r; rulings M4c-Q37, Q38, Q93,
//! Q102, Q105): one request header, then a save's archive from the server or a restore's
//! archive from the client. The same operations as calls in this process (ruling M5-Q77).

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use flate2::write::GzDecoder;
use kiyome_codec::Options;
use kiyome_rpc::{BoxIo, Conn, ValueReader};
use kiyome_snapshot::ArchiveError;
use tokio::fs::File;
use tokio::io::{
    AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader, DuplexStream, ReadBuf,
};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use unsu_config::Config;
use unsu_fsm::SnapshotError;
use unsu_rpc::{
    FORWARDED, FORWARDED_SNAPSHOT_BYTE, NO_LEADER, NO_PATH, Route, SNAPSHOT_HEADER_MAX,
    SNAPSHOT_READ_FAILED, STALE_RESTORE, TARGET_LEN, Target, decode_body,
};
use unsu_structs::go::quote;
use unsu_structs::{SnapshotRequest, SnapshotResponse};

use crate::forward::{Leader, Peer};
use crate::raft::{MachineError, RESTORE_PART, check_len, logged, not_gzip, user_bound};
use crate::restore::ROUND_MAX;
use crate::{RestoreError, Server};

// rpc.md §6: `Op` 0 saves, 1 restores.
/// The type byte of the snapshot stream (`rpc.md` §1).
pub const SNAPSHOT_BYTE: u8 = 0x05;
const SAVE: i64 = 0;
const RESTORE: i64 = 1;

/// A save while another snapshot operation runs here (ruling M4c-Q102).
// unsu text
const SAVE_BUSY: &str = "a snapshot save is already running";

/// An archive on [`FORWARDED_SNAPSHOT_BYTE`] that is cut, or longer than announced (ruling
/// M5-Q78).
// unsu text
const WRONG_LENGTH: &str = "the archive does not have the length it was announced with";

/// The files that `SHA256SUMS` lists (`snapshot.md` §1).
const META: &str = "meta.json";
const STATE: &str = "state.bin";

/// The most bytes one read takes from the client or the leader.
const CHUNK: usize = 8 << 10;

/// The most bytes of a save's archive that are read from its file at once, and that wait for the
/// reader of an [`Archive`].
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
        let (raw, left) = read_header(&mut io, Some(budget)).await?;
        Ok((taken, raw, left))
    };
    let outcome = match timeout(idle, read).await {
        Ok(Ok((true, raw, left))) => {
            let relayed = conn.route == Route::ForwardedSnapshot;
            serve(&server, &mut Pushback::new(io, left), &raw, relayed).await
        }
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

/// Reads the header: one msgpack map within 4 MiB (rulings M4c-Q37, Q93), charged to
/// `budget` if there is one, and returns it with the bytes read past it.
///
/// ruling: M4c-Q119: in chunks of at most 1 KiB, so a 4 MiB header costs about 4 Ki reads, not
/// one per byte; up to 1 KiB of the archive may be read with the header, so a refused archive
/// that fits in the header's last chunk closes with a FIN, not a reset. The left-over is the
/// tail of the last chunk because the header is the stream's first value and `ValueReader`
/// scans what it holds before every read (kiyome-rpc v0.8.1, still in v0.18.0): its value ends
/// inside the last chunk. A kiyome-rpc upgrade must re-check this.
async fn read_header<R: AsyncRead + Unpin>(
    io: &mut R,
    budget: Option<Arc<tokio::sync::Semaphore>>,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    let chunks = Chunks {
        io,
        last: Vec::new(),
        total: 0,
    };
    let mut reader = ValueReader::new(chunks, SNAPSHOT_HEADER_MAX);
    if let Some(budget) = budget {
        reader = reader.with_budget(budget);
    }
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

/// Serves the request `raw`; `relayed` when another server sent it.
async fn serve(server: &Server, io: &mut Io, raw: &[u8], relayed: bool) -> Result<(), String> {
    let idle = server.0.config.limits.rpc_client_timeout;
    let req: SnapshotRequest = decode_body(raw).map_err(|e| e.text)?;
    let (leader, slot) = match admit(server, &req).await {
        Ok(admitted) => admitted,
        Err(text) => return refuse(io, &text).await,
    };
    if req.op == SAVE {
        if matches!(leader, Leader::Other(_)) {
            half_closed(io, idle).await?;
        }
        return match save(server, leader, slot, raw).await {
            Ok(mut saved) => {
                let mut head = encode(&saved.reply)?;
                if relayed {
                    // ruling: M5-Q78
                    head.extend(saved.len.unwrap_or_default().to_be_bytes());
                }
                write(io, &head, idle).await?;
                // One that was cut is not closed in good order, which a client sees over TLS.
                saved.send(io, idle).await?;
                close(io, idle).await
            }
            Err(text) => answer(io, &failure(text)?, idle).await,
        };
    }
    // ruling: M5-Q78, the other way round: an upload that dies has the clean end of a whole one.
    let announced = if relayed {
        Some(read_len(io, idle).await?)
    } else {
        None
    };
    // ruling: M4c-Q93: up to the half-close, under the bound of Q15.
    let bound = server.0.machine.user_bound();
    let idle = server.0.config.limits.rpc_client_timeout;
    let done = match read_archive(bound, idle, io).await? {
        Ok(archive) if announced.is_some_and(|len| len != archive.len() as u64) => {
            Err(WRONG_LENGTH.to_owned())
        }
        // Whether the client is still there cannot be seen: it has closed its side.
        Ok(archive) => {
            let gone = CancellationToken::new();
            restore(server, leader, slot, raw, archive, &gone).await
        }
        Err(text) => Err(text),
    };
    // rpc.md §9.7: Error "", Index 0, KnownLeader false.
    answer(io, &failure(done.err().unwrap_or_default())?, idle).await
}

/// Who does the operation `req` asks for, and this server's slot for it; the refusal otherwise,
/// before any archive byte past the header's last chunk is read (rulings M4c-Q93, Q102, Q119).
async fn admit(
    server: &Server,
    req: &SnapshotRequest,
) -> Result<(Leader, OwnedMutexGuard<()>), String> {
    let restore = req.op == RESTORE;
    // rpc.md §9.11, §9.17 r
    let dc = &req.datacenter;
    if !dc.is_empty() && *dc != server.0.config.datacenter {
        return Err(NO_PATH.to_owned());
    }
    if req.op != SAVE && !restore {
        // rpc.md §9.17 r
        return Err(format!("unrecognized snapshot op {}", req.op));
    }
    if restore && req.allow_stale {
        return Err(STALE_RESTORE.to_owned());
    }
    let leader = if req.allow_stale {
        // rpc.md §9.11, http-api.md §9.26: a stale save answers from this server's state, also
        // without a leader; not without Raft state, as a stale read (rpc.md §9.3).
        let applied = server.0.raft.metrics().borrow().last_applied;
        applied.map(|_| Leader::Me)
    } else {
        // rpc.md §9.11: no hold.
        server.await_leader(Duration::ZERO).await
    };
    let leader = leader.ok_or(NO_LEADER)?;
    let slot = server.snapshot_slot().ok_or_else(|| busy(restore))?;
    Ok((leader, slot))
}

/// Restores `archive` on every server; `header` is the request, for the leader. The error is the
/// `Error` of the reply. `gone` is as for `Server::restore_in`.
async fn restore(
    server: &Server,
    leader: Leader,
    slot: OwnedMutexGuard<()>,
    header: &[u8],
    archive: Vec<u8>,
    gone: &CancellationToken,
) -> Result<(), String> {
    match leader {
        // Asked only now, as the archive can take long to come. Nothing is proposed yet.
        Leader::Me if server.defers(true) => Err(NO_LEADER.to_owned()),
        Leader::Me => {
            if let Some(text) = not_gzip(&archive) {
                return Err(format!("failed to decompress snapshot: {text}"));
            }
            let done = server.restore_in(slot, archive, gone).await;
            done.map(drop).map_err(|e| restore_text(&e))
        }
        Leader::Other(leader) => relay_restore(server, &leader, header, archive).await,
    }
}

/// A reply of `error` with `Index` 0, `KnownLeader` false and `LastContact` 0.
fn failure(error: String) -> Result<Vec<u8>, String> {
    encode(&SnapshotResponse {
        error,
        ..SnapshotResponse::default()
    })
}

fn encode(value: &impl serde::Serialize) -> Result<Vec<u8>, String> {
    kiyome_codec::to_vec_with(value, Options::consul()).map_err(|e| e.to_string())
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

/// The length of the archive that follows on [`FORWARDED_SNAPSHOT_BYTE`] (ruling M5-Q78).
async fn read_len(from: &mut (impl AsyncRead + Unpin), idle: Duration) -> Result<u64, String> {
    timeout(idle, from.read_u64())
        .await
        // unsu text
        .map_err(|_| "no byte within the timeout".to_owned())?
        .map_err(|e| e.to_string())
}

/// Reserves room for `room` more bytes in `v`, growing by doubling but never beyond `limit`
/// bytes in all: `room` is at most `limit - v.len()`.
fn reserve_within(v: &mut Vec<u8>, room: usize, limit: usize) {
    if v.capacity() - v.len() < room {
        let cap = v.capacity().saturating_mul(2).max(CHUNK).min(limit);
        v.reserve_exact(cap.saturating_sub(v.len()));
    }
}

/// The client's archive up to its end, or the text for one over the bound. `Err` when it failed
/// or sent no byte within the client timeout (ruling M4c-Q93: a close without a reply).
async fn read_archive(
    bound: u64,
    idle: Duration,
    from: &mut (impl AsyncRead + Unpin),
) -> Result<Result<Vec<u8>, String>, String> {
    let mut archive = Vec::new();
    let limit = usize::try_from(bound.saturating_add(1)).unwrap_or(usize::MAX);
    loop {
        let len = u64::try_from(archive.len()).unwrap_or(u64::MAX);
        if let Err(e) = check_len(len, bound) {
            return Ok(Err(e.to_string()));
        }
        let room = bound
            .saturating_add(1)
            .saturating_sub(len)
            .min(CHUNK as u64);
        reserve_within(&mut archive, usize::try_from(room).unwrap_or(CHUNK), limit);
        let n = timeout(idle, (&mut *from).take(room).read_buf(&mut archive))
            .await
            // unsu text
            .map_err(|_| "no archive byte within the client timeout".to_owned())?
            .map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(Ok(archive));
        }
    }
}

/// A save: the reply, and the archive that follows it.
struct Saved {
    reply: SnapshotResponse,
    /// The archive's length; `None` when the server did not say it.
    len: Option<u64>,
    from: Box<dyn AsyncRead + Send + Unpin>,
    /// Held until the archive is sent (ruling M4c-Q102).
    _slot: OwnedMutexGuard<()>,
}

impl Saved {
    /// The reply, and the archive as a stream, which a task fills.
    fn stream(mut self, idle: Duration) -> (SnapshotResponse, Archive) {
        let reply = std::mem::take(&mut self.reply);
        let (mut to, from) = tokio::io::duplex(FILE_CHUNK);
        let task = tokio::spawn(async move {
            let sent = self.send(&mut to, idle).await;
            if let Err(why) = &sent {
                // The client only sees that no more comes.
                tracing::debug!("a save broke off: {:?}", logged(why));
            }
            sent
        });
        let archive = Archive {
            from,
            task: AbortOnDropHandle::new(task),
            end: None,
        };
        (reply, archive)
    }

    /// Copies the archive to `to`, each chunk within `idle`, so a client that stops reading holds
    /// neither slot nor file for longer (ruling M4d-Q101). `Ok` only for all of it (rulings
    /// M5-Q77, Q78).
    async fn send(
        &mut self,
        to: &mut (impl AsyncWrite + Unpin),
        idle: Duration,
    ) -> Result<(), String> {
        let mut buf = vec![0; CHUNK];
        let Some(mut left) = self.len else {
            return self.send_unmeasured(to, &mut buf, idle).await;
        };
        loop {
            let n = read_some(&mut self.from, &mut buf, idle).await?;
            if n == 0 && left == 0 {
                return Ok(());
            }
            left = left
                .checked_sub(u64::try_from(n).unwrap_or(u64::MAX))
                .filter(|_| n > 0)
                .ok_or(WRONG_LENGTH)?;
            write(to, buf.get(..n).unwrap_or_default(), idle).await?;
        }
    }

    /// As [`send`](Self::send) for an archive of unknown length: without TLS, one that was cut has
    /// the clean end of a whole one, but its gzip stream has not ended.
    async fn send_unmeasured(
        &mut self,
        to: &mut (impl AsyncWrite + Unpin),
        buf: &mut [u8],
        idle: Duration,
    ) -> Result<(), String> {
        // unsu text
        let cut = |e: io::Error| format!("the archive does not end as gzip does: {e}");
        let mut gzip = GzDecoder::new(io::sink());
        loop {
            let n = read_some(&mut self.from, buf, idle).await?;
            if n == 0 {
                return gzip.try_finish().map_err(cut);
            }
            let read = buf.get(..n).unwrap_or_default();
            io::Write::write_all(&mut gzip, read).map_err(cut)?;
            write(to, read, idle).await?;
        }
    }
}

/// Saves this server's state, or has the leader save its own; `header` is the request, for the
/// leader. The error is the `Error` of the reply.
async fn save(
    server: &Server,
    leader: Leader,
    slot: OwnedMutexGuard<()>,
    header: &[u8],
) -> Result<Saved, String> {
    if let Leader::Other(leader) = leader {
        return relay_save(server, &leader, slot, header).await;
    }
    let machine = server.0.machine.clone();
    // The work owns the slot (ruling M4c-Q102).
    let (slot, saved) = tokio::task::spawn_blocking(move || {
        let saved = machine.save_user().and_then(|(archive, index)| {
            let len = archive.metadata()?.len();
            Ok((archive, Some(len), index))
        });
        (slot, saved)
    })
    .await
    .map_err(|e| e.to_string())?;
    #[cfg(test)]
    tokio::time::sleep(tests::save_delay()).await;
    let (archive, len, index) = saved.map_err(|e| e.to_string())?;
    // ruling: M4c-Q62: on the leader KnownLeader true and LastContact 0.
    let (known_leader, last_contact) = server.contact_meta();
    Ok(Saved {
        reply: SnapshotResponse {
            index,
            known_leader,
            last_contact,
            ..SnapshotResponse::default()
        },
        len,
        from: Box::new(BufReader::with_capacity(
            FILE_CHUNK,
            File::from_std(archive),
        )),
        _slot: slot,
    })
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

/// The reply of the leader within `wait`, and the bytes read past it. Not charged to the shared
/// budget: a restore could apply and its reply not be read. The slot allows one relay at a time.
async fn read_reply(
    from: &mut (impl AsyncRead + Unpin),
    wait: Duration,
) -> Result<(SnapshotResponse, Vec<u8>), String> {
    let (raw, left) = timeout(wait, read_header(from, None))
        .await
        // unsu text
        .map_err(|_| "no reply within the timeout".to_owned())??;
    Ok((decode_body(&raw).map_err(|e| e.text)?, left))
}

/// How long a relay waits for the leader's reply when the leader proposes an archive of
/// `len` bytes: each part within `propose`, then the `Restore` entry (ruling M4c-Q101),
/// and the client timeout `idle` on top.
fn reply_wait(propose: Duration, idle: Duration, len: u64) -> Duration {
    let parts = len.div_ceil(RESTORE_PART as u64).saturating_add(1);
    propose
        .saturating_mul(u32::try_from(parts).unwrap_or(u32::MAX))
        .saturating_add(idle)
}

/// Waits for the client's half-close: before it a follower does not ask the leader (`rpc.md`
/// §9.11). A save carries nothing after its header; what the client sends is dropped, up to the
/// header's bound (ruling M4c-Q118).
async fn half_closed(io: &mut Io, idle: Duration) -> Result<(), String> {
    let mut buf = vec![0; CHUNK];
    let mut dropped = 0;
    loop {
        let n = read_some(io, &mut buf, idle).await?;
        if n == 0 {
            return Ok(());
        }
        dropped += n;
        if dropped > SNAPSHOT_HEADER_MAX {
            // unsu text
            return Err("bytes after a save header".to_owned());
        }
    }
}

/// A save on a follower: the leader's reply and archive (`rpc.md` §9.11, ruling M4c-Q38). A
/// leader that cannot be asked is the error after Consul's prefix (rpc.md §9.4; ruling M4c-Q118).
async fn relay_save(
    server: &Server,
    leader: &Peer,
    slot: OwnedMutexGuard<()>,
    header: &[u8],
) -> Result<Saved, String> {
    let idle = server.0.config.limits.rpc_client_timeout;
    // The leader builds the whole archive before its first byte; it is given
    // the time a restore at this server's bound would take, as its build has no bound of its own.
    let wait = reply_wait(
        server.0.propose_timeout,
        idle,
        server.0.machine.user_bound(),
    );
    let ask = async {
        let mut leader = dial_leader(server, leader, header, idle).await?;
        leader.shutdown().await.map_err(|e| e.to_string())?;
        let (reply, left) = read_reply(&mut leader, wait).await?;
        let mut from = Pushback::new(leader, left);
        let len = if reply.error.is_empty() {
            Some(read_len(&mut from, idle).await?)
        } else {
            None
        };
        Ok::<_, String>((reply, len, from))
    };
    let (reply, len, from) = ask.await.map_err(|e| format!("{FORWARDED}{e}"))?;
    if !reply.error.is_empty() {
        return Err(reply.error);
    }
    Ok(Saved {
        reply,
        len,
        from: Box::new(from),
        _slot: slot,
    })
}

/// A restore on a follower (`rpc.md` §9.11, ruling M4c-Q38). The errors are as for
/// [`relay_save`].
async fn relay_restore(
    server: &Server,
    leader: &Peer,
    header: &[u8],
    archive: Vec<u8>,
) -> Result<(), String> {
    let idle = server.0.config.limits.rpc_client_timeout;
    let len = u64::try_from(archive.len()).unwrap_or(u64::MAX);
    let wait = reply_wait(server.0.propose_timeout, idle, len)
        // The leader may first wait for the one before.
        .saturating_add(ROUND_MAX);
    let leader = dial_leader(server, leader, header, idle)
        .await
        .map_err(|e| format!("{FORWARDED}{e}"))?;
    upload(leader, archive, true, idle, wait).await
}

/// What the error of a restore ends with when the leader had all of the archive.
// unsu text
const MAY_APPLY: &str = "; the restore may still apply";

/// Sends `leader` the archive, if `measured` behind its length (ruling M5-Q78), then reads its
/// reply within `wait`. The reply is read while the archive is sent, so a leader that refuses before reading
/// it (busy, no leader, its own bound) is still heard. A success counts only after all is sent,
/// within `idle` from then on.
async fn upload(
    leader: BoxIo,
    archive: Vec<u8>,
    measured: bool,
    idle: Duration,
    wait: Duration,
) -> Result<(), String> {
    let (mut from, mut to) = tokio::io::split(leader);
    let whole = AtomicBool::new(false);
    let sent = &whole;
    let upload = async move {
        if measured {
            write(&mut to, &(archive.len() as u64).to_be_bytes(), idle).await?;
        }
        for chunk in archive.chunks(CHUNK) {
            write(&mut to, chunk, idle).await?;
        }
        // With its length first, the leader does not wait for the end of the stream.
        sent.store(true, Ordering::Relaxed);
        // Not held while the leader applies it.
        drop(archive);
        close(&mut to, idle).await
    };
    let recv = read_reply(&mut from, wait);
    tokio::pin!(upload, recv);
    let mut written = Ok(());
    let mut uploading = true;
    let reply = loop {
        tokio::select! {
            // So a lost answer never hides that all was sent.
            biased;
            w = &mut upload, if uploading => (uploading, written) = (false, w),
            reply = &mut recv => break reply,
            // Once the upload failed, a reply comes soon or not at all.
            () = tokio::time::sleep(idle), if written.is_err() => {
                break Err("no reply within the timeout".to_owned());
            }
        }
    };
    let failed = |e: String| {
        let sent = whole.load(Ordering::Relaxed);
        format!("{FORWARDED}{e}{}", if sent { MAY_APPLY } else { "" })
    };
    match reply {
        Ok((reply, _)) if reply.error.is_empty() => {
            if uploading {
                written = timeout(idle, upload)
                    .await
                    // unsu text
                    .map_err(|_| "the leader did not read the archive in time".to_owned())
                    .flatten();
            }
            written.map_err(failed)
        }
        Ok((reply, _)) => Err(reply.error),
        // A write that failed explains a reply that never came.
        Err(e) => Err(failed(written.err().unwrap_or(e))),
    }
}

/// A saved archive as it is sent. Ends only at its true end; an error where it was cut (ruling
/// M5-Q77). Dropping it ends the save.
pub struct Archive {
    from: DuplexStream,
    task: AbortOnDropHandle<Result<(), String>>,
    /// How `task` ended.
    end: Option<Result<(), String>>,
}

impl AsyncRead for Archive {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.remaining();
        ready!(Pin::new(&mut this.from).poll_read(cx, buf))?;
        if before == 0 || buf.remaining() < before {
            return Poll::Ready(Ok(()));
        }
        // The end of the pipe does not say why it ended.
        let end = if let Some(end) = &this.end {
            end
        } else {
            let end = ready!(Pin::new(&mut this.task).poll(cx));
            this.end.insert(end.unwrap_or_else(|e| Err(e.to_string())))
        };
        let cut = |e: String| io::Error::new(io::ErrorKind::UnexpectedEof, e);
        Poll::Ready(end.clone().map_err(cut))
    }
}

impl Server {
    /// Saves the state as a `0x05` save does (`rpc.md` §6): the leader's, or with `allow_stale`
    /// this server's own. Sets the request's `op` itself, as
    /// [`restore_snapshot`](Self::restore_snapshot) does. This server's one snapshot slot is held
    /// until the last bytes are in the 64 KiB that wait for the [`Archive`]'s reader, until it is
    /// dropped, or until its reader takes nothing for `limits.rpc_client_timeout`.
    ///
    /// # Errors
    /// The `Error` that a client on `0x05` reads.
    pub async fn save_snapshot(
        &self,
        mut request: SnapshotRequest,
    ) -> Result<(SnapshotResponse, Archive), String> {
        request.op = SAVE;
        let (leader, slot) = admit(self, &request).await?;
        let saved = save(self, leader, slot, &encode(&request)?).await?;
        Ok(saved.stream(self.0.config.limits.rpc_client_timeout))
    }

    /// Replaces the state of every server with `archive`, as a `0x05` restore does (`rpc.md`
    /// §9.7). Reads `archive` to its end first, a byte at least every `limits.rpc_client_timeout`.
    /// An error of the reader restores nothing. Goes on when the caller is dropped after that, unless
    /// it still waits here for the restore before (ruling M5-Q94).
    ///
    /// # Errors
    /// The error of the reader, or the `Error` that a client on `0x05` reads.
    pub async fn restore_snapshot(
        &self,
        mut request: SnapshotRequest,
        mut archive: impl AsyncRead + Send + Unpin + 'static,
    ) -> Result<(), String> {
        request.op = RESTORE;
        let (leader, slot) = admit(self, &request).await?;
        let (bound, idle) = (
            self.0.machine.user_bound(),
            self.0.config.limits.rpc_client_timeout,
        );
        let archive = read_archive(bound, idle, &mut archive).await??;
        let header = encode(&request)?;
        let server = self.clone();
        let gone = CancellationToken::new();
        let _here = gone.clone().drop_guard();
        tokio::spawn(async move { restore(&server, leader, slot, &header, archive, &gone).await })
            .await
            .map_err(|e| e.to_string())?
    }
}

/// The snapshot operations of a client agent, one at a time as on a server (ruling M4c-Q102): each
/// over a new connection of the type [`SNAPSHOT_BYTE`] to a server.
#[derive(Clone, Default)]
pub struct Snapshots(Arc<Mutex<()>>);

/// The right to the one operation.
pub struct SnapshotSlot(OwnedMutexGuard<()>);

impl Snapshots {
    /// The slot for a save, or with `restore` for a restore.
    ///
    /// # Errors
    /// The text of a server whose slot is taken.
    pub fn slot(&self, restore: bool) -> Result<SnapshotSlot, String> {
        let slot = Arc::clone(&self.0).try_lock_owned();
        slot.map(SnapshotSlot).map_err(|_| busy(restore))
    }
}

impl SnapshotSlot {
    /// Asks the server at the other end of `io` for a save (`rpc.md` §9.11). The inner error is the
    /// server's.
    ///
    /// # Errors
    /// Why no answer came.
    pub async fn save(
        self,
        mut io: BoxIo,
        mut request: SnapshotRequest,
        cfg: &Config,
    ) -> Result<Result<(SnapshotResponse, Archive), String>, String> {
        request.op = SAVE;
        let idle = cfg.limits.rpc_client_timeout;
        let wait = reply_wait(
            cfg.performance.rpc_hold_timeout,
            // A server that asks its leader waits as long itself.
            idle.saturating_mul(2),
            user_bound(cfg),
        );
        let ask = async {
            write(&mut io, &encode(&request)?, idle).await?;
            close(&mut io, idle).await?;
            read_reply(&mut io, wait).await
        };
        let (reply, left) = ask.await?;
        if !reply.error.is_empty() {
            return Ok(Err(reply.error));
        }
        let saved = Saved {
            reply,
            len: None,
            from: Box::new(Pushback::new(io, left)),
            _slot: self.0,
        };
        Ok(Ok(saved.stream(idle)))
    }

    /// Reads `archive` to its end, within the bounds of `cfg`, as [`Server::restore_snapshot`].
    ///
    /// # Errors
    /// The error of the reader, or the text for an archive over the bound.
    pub async fn read(
        &self,
        mut archive: impl AsyncRead + Unpin,
        cfg: &Config,
    ) -> Result<Vec<u8>, String> {
        let idle = cfg.limits.rpc_client_timeout;
        read_archive(user_bound(cfg), idle, &mut archive).await?
    }

    /// Has the server at the other end of `io` restore `archive`.
    ///
    /// # Errors
    /// The server's, or why no answer came, after the prefix of `rpc.md` §9.4.
    pub async fn restore(
        self,
        mut io: BoxIo,
        mut request: SnapshotRequest,
        archive: Vec<u8>,
        cfg: &Config,
    ) -> Result<(), String> {
        request.op = RESTORE;
        let idle = cfg.limits.rpc_client_timeout;
        let len = u64::try_from(archive.len()).unwrap_or(u64::MAX);
        let hold = cfg.performance.rpc_hold_timeout;
        let wait = reply_wait(hold, idle.saturating_mul(2), len).saturating_add(ROUND_MAX);
        write(&mut io, &encode(&request)?, idle)
            .await
            .map_err(|e| format!("{FORWARDED}{e}"))?;
        upload(io, archive, false, idle, wait).await
    }
}

fn busy(restore: bool) -> String {
    if restore {
        RestoreError::Busy.to_string()
    } else {
        SAVE_BUSY.to_owned()
    }
}

/// Whether `e` is answered bare: the limits name their config key (ruling M4c-Q105), and the
/// end of the archive has no prefix (`http-api.md` §9.26).
fn bare(e: &MachineError) -> bool {
    matches!(
        e,
        MachineError::Snapshot(
            SnapshotError::TooLarge { .. }
                | SnapshotError::Budget { .. }
                | SnapshotError::DecodedTooLarge { .. }
        ) | MachineError::Unread(_)
            | MachineError::GzipEnd(_)
    )
}

/// The `Error` of a restore that failed (ruling M4c-Q105), in Consul's words where the reader
/// tells the case apart (`rpc.md` §9.17 r, `http-api.md` §9.26).
fn restore_text(e: &RestoreError) -> String {
    let RestoreError::Refused(m) = e else {
        return e.to_string();
    };
    if bare(m) {
        return m.to_string();
    }
    let integrity = |text: String| format!("failed checking integrity of snapshot: {text}");
    let text = match m {
        MachineError::Snapshot(SnapshotError::Archive(e)) => match e {
            ArchiveError::Gzip(e) | ArchiveError::Tar(e) if is_cut(e) => {
                "failed reading snapshot: unexpected EOF".to_owned()
            }
            ArchiveError::Tar(_) => {
                "failed reading snapshot: archive/tar: invalid tar header".to_owned()
            }
            ArchiveError::Checksum(file) | ArchiveError::Missing(file @ (META | STATE)) => {
                integrity(format!("hash check failed for {}", quote(file)))
            }
            ArchiveError::Sums(text) => unlisted(text).map_or_else(
                || m.to_string(),
                |file| integrity(format!("file missing for {}", quote(file))),
            ),
            ArchiveError::Unexpected(name) => {
                format!("unexpected file {} in snapshot", quote(name))
            }
            _ => m.to_string(),
        },
        // rpc.md §9.7
        _ => m.to_string(),
    };
    format!("{SNAPSHOT_READ_FAILED}{text}")
}

/// Whether `e` is of an archive that ends early. The tar reader has only a text for it.
fn is_cut(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::UnexpectedEof
        || ["failed to read entire block", "unexpected EOF during skip"]
            .contains(&e.to_string().as_str())
}

/// The file that `SHA256SUMS` lacks, by the text of its refusal, which quotes those it lists.
fn unlisted(text: &str) -> Option<&'static str> {
    let listed = text.strip_prefix("lists ")?;
    [META, STATE]
        .into_iter()
        .find(|file| !listed.contains(&format!("\"{file}\"")))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::cell::Cell;

    use tokio::sync::Semaphore;
    use unsu_state::KvRead as _;

    use super::*;
    use crate::raft::set_restore_delay;
    use crate::support::{Cluster, Opts, addr, archive_with, sim, snapshot_call, snapshot_header};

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
        let (raw, left) = read_header(&mut io, Some(budget)).await.unwrap();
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
        // Doubling stops at the limit.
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

    // req: WIRE-004, SNAP-001, SNAP-002
    #[tokio::test]
    async fn a_save_longer_than_announced_is_an_error() {
        // rulings: M5-Q77, Q78: also when the first read ends just where it should.
        for reads in [[&b"abc"[..], b"def"], [b"abcdef", b""]] {
            let slot = Arc::new(tokio::sync::Mutex::new(()));
            let mut saved = Saved {
                reply: SnapshotResponse::default(),
                len: Some(3),
                from: Box::new(tokio::io::AsyncReadExt::chain(reads[0], reads[1])),
                _slot: slot.lock_owned().await,
            };
            let sent = saved.send(&mut Vec::new(), Duration::from_secs(5)).await;
            assert_eq!(sent, Err(WRONG_LENGTH.to_owned()));
        }
    }

    // req: WIRE-002, SNAP-001, SNAP-002
    #[tokio::test]
    async fn a_save_of_unknown_length_ends_as_gzip_does() {
        let whole = archive_with(5, &[("k".into(), b"v".to_vec())]);
        let more = [&whole[..], b"x"].concat();
        for (bytes, want) in [
            (&whole[..], true),
            (&whole[..whole.len() - 1], false),
            (&whole[..whole.len() / 2], false),
            (&more, false),
            (b"", false),
        ] {
            let slot = Arc::new(tokio::sync::Mutex::new(()));
            let saved = Saved {
                reply: SnapshotResponse::default(),
                len: None,
                from: Box::new(io::Cursor::new(bytes.to_vec())),
                _slot: slot.lock_owned().await,
            };
            let (_, mut archive) = saved.stream(Duration::from_secs(5));
            let mut read = Vec::new();
            let end = archive.read_to_end(&mut read).await;
            assert_eq!(end.is_ok(), want, "{end:?}");
            assert!(!want || read == whole);
        }
    }

    // req: WIRE-004, SNAP-001, SNAP-002
    #[tokio::test(start_paused = true)]
    async fn a_success_counts_once_the_upload_has_ended() {
        let idle = Duration::from_secs(5);
        let archive = vec![7; 4 * CHUNK];
        for reads_on in [true, false] {
            let (io, mut leader) = tokio::io::duplex(CHUNK);
            let sent = tokio::spawn(upload(Box::new(io), archive.clone(), true, idle, idle));
            leader
                .write_all(&failure(String::new()).unwrap())
                .await
                .unwrap();
            tokio::time::sleep(idle / 2).await;
            assert!(!sent.is_finished());
            if reads_on {
                let mut got = Vec::new();
                leader.read_to_end(&mut got).await.unwrap();
                assert_eq!(
                    got.split_at(8),
                    (&(archive.len() as u64).to_be_bytes()[..], &archive[..])
                );
                assert_eq!(sent.await.unwrap(), Ok(()));
            } else {
                drop(leader);
                let e = sent.await.unwrap().unwrap_err();
                assert!(e.starts_with(FORWARDED), "{e}");
            }
        }
    }

    // req: WIRE-004, SNAP-001, ARC-6
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_reads_slowly_behind_its_answer_ends_the_relay() {
        // It holds the only snapshot slot.
        let idle = Duration::from_secs(5);
        let (io, mut leader) = tokio::io::duplex(CHUNK);
        let start = tokio::time::Instant::now();
        let mut sent = tokio::spawn(upload(Box::new(io), vec![7; 40 * CHUNK], true, idle, idle));
        leader
            .write_all(&failure(String::new()).unwrap())
            .await
            .unwrap();
        let reads = async {
            loop {
                tokio::time::sleep(idle / 2).await;
                leader.read_exact(&mut [0; CHUNK]).await.unwrap();
            }
        };
        let sent = tokio::select! { sent = &mut sent => sent.unwrap(), () = reads => return };
        assert_eq!(start.elapsed(), idle);
        assert!(sent.unwrap_err().starts_with(FORWARDED));
    }

    // req: WIRE-004, SNAP-001
    #[tokio::test(start_paused = true)]
    async fn a_lost_answer_to_a_whole_archive_says_that_it_may_apply() {
        let idle = Duration::from_secs(5);
        let archive = vec![7; 4 * CHUNK];
        let whole = 8 + archive.len();
        let gone = "closed before a header";
        let late = "no reply within the timeout";
        for (read, stays, text) in [
            (whole, false, format!("{gone}{MAY_APPLY}")),
            (whole, true, format!("{late}{MAY_APPLY}")),
            // The leader never had all of it.
            (whole / 2, false, "broken pipe".to_owned()),
        ] {
            let (io, mut leader) = tokio::io::duplex(CHUNK);
            let sent = tokio::spawn(upload(Box::new(io), archive.clone(), true, idle, 3 * idle));
            leader.read_exact(&mut vec![0; read]).await.unwrap();
            tokio::time::sleep(idle / 2).await;
            let leader = stays.then_some(leader);
            let e = sent.await.unwrap().unwrap_err();
            assert_eq!(e, format!("{FORWARDED}{text}"));
            assert_eq!(crate::may_have_been_done(&e), read == whole);
            drop(leader);
        }
    }

    // req: WIRE-004, SNAP-001
    #[test]
    fn a_leader_that_dies_in_a_restore_leaves_it_open_on_both_ways() {
        let mut sim = sim(300);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        let cc = c.clone();
        sim.client("test", async move {
            for http in [false, true] {
                c.started().await?;
                let l = c.wait_leader(&c.all()).await?;
                c.converged(&c.all()).await?;
                let f = c.all().into_iter().find(|i| *i != l).unwrap();
                let archive = archive_with(5, &[("k".into(), b"v".to_vec())]);
                set_restore_delay(Duration::from_secs(5));
                let relay = async {
                    if http {
                        let s = c.server(f).unwrap();
                        let archive = io::Cursor::new(archive);
                        let done = s.restore_snapshot(SnapshotRequest::default(), archive);
                        return done.await.unwrap_err();
                    }
                    let header = snapshot_header(RESTORE, false, "dc1");
                    let called = snapshot_call(&addr(f), &header, Some(&archive), true).await;
                    called.unwrap().0.error
                };
                let crash = async {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    c.crash(l);
                };
                let (error, ()) = tokio::join!(relay, crash);
                set_restore_delay(Duration::ZERO);
                assert!(
                    error.starts_with(FORWARDED) && error.ends_with(MAY_APPLY),
                    "{error}"
                );
                c.restart(l);
            }
            Ok(())
        });
        cc.run(&mut sim);
    }

    // req: WIRE-004, SNAP-001, ARC-6
    #[test]
    fn a_relay_needs_nothing_of_the_shared_budget() {
        // Else a restore could apply and be answered as failed.
        let mut sim = sim(120);
        let c = Cluster::start(&mut sim, 3, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let f = c.all().into_iter().find(|i| *i != l).unwrap();
            let f = c.server(f).unwrap();
            let budget = Arc::clone(&f.0.listener_budget);
            let all = u32::try_from(budget.available_permits())?;
            let _taken = budget.acquire_many_owned(all).await?;
            let archive = archive_with(5, &[("k".into(), b"v".to_vec())]);
            let request = SnapshotRequest::default();
            f.restore_snapshot(request.clone(), io::Cursor::new(archive))
                .await?;
            assert!(
                c.server(l)
                    .unwrap()
                    .reader()
                    .snapshot()
                    .kv_get("k")
                    .0
                    .is_some()
            );
            let (_, mut archive) = f.save_snapshot(request).await?;
            archive.read_to_end(&mut Vec::new()).await?;
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: WIRE-004, SNAP-001
    #[test]
    fn relayed_save_waits_for_a_slow_leader() {
        // The leader builds for longer than the client timeout.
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
