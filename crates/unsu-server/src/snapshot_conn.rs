//! The snapshot stream `0x05` (`rpc.md` §6, §9.7, §9.11, §9.17 r; rulings M4c-Q37, Q38, Q93,
//! Q102, Q105): one request header, then a save's archive from the server or a restore's
//! archive from the client.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_rpc::{BoxIo, Conn, ValueReader};
use kiyome_snapshot::ArchiveError;
use tokio::io::{
    AsyncBufRead, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader, ReadBuf,
};
use tokio::time::timeout;
use unsu_fsm::SnapshotError;
use unsu_rpc::{
    FORWARDED, NO_LEADER, NO_PATH, Route, SNAPSHOT_HEADER_MAX, SNAPSHOT_READ_FAILED, STALE_RESTORE,
    decode_body,
};
use unsu_structs::go::quote;
use unsu_structs::{SnapshotRequest, SnapshotResponse};

use crate::forward::Leader;
use crate::raft::{MachineError, RESTORE_PART};
use crate::{RestoreError, Server};

// rpc.md §6: `Op` 0 saves, 1 restores.
const SAVE: i64 = 0;
const RESTORE: i64 = 1;
// rpc.md §1: the snapshot type byte.
const RPC_SNAPSHOT: u8 = 0x05;

/// A save while another snapshot operation runs here (ruling M4c-Q102).
// unsu text
const SAVE_BUSY: &str = "a snapshot save is already running";

/// The length of a gzip header (RFC 1952): an archive cut inside it does not decompress.
const GZIP_HEADER: usize = 10;

/// The most bytes one read takes from the client or the leader.
const CHUNK: usize = 8 << 10;

/// The connection's stream, read through a buffer so the archive starts where the header ends.
type Io = BufReader<BoxIo>;

/// Serves one `0x05` connection.
pub(crate) async fn serve_snapshot(server: Server, conn: Conn<Route>) {
    let peer = conn.peer;
    let mut io = BufReader::with_capacity(CHUNK, conn.io);
    if let Err(why) = serve(&server, &mut io).await {
        tracing::debug!("snapshot connection from {peer}: {why}");
    }
}

/// Hands out one byte per read, so a [`ValueReader`] over it stops at the end of its value
/// and the bytes after it stay in the buffer.
struct OneByte<'a>(&'a mut Io);

impl AsyncRead for OneByte<'_> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let io = &mut *self.get_mut().0;
        let byte = match Pin::new(&mut *io).poll_fill_buf(cx) {
            Poll::Ready(Ok(bytes)) => bytes.first().copied(),
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        };
        if let Some(b) = byte.filter(|_| buf.remaining() > 0) {
            buf.put_slice(&[b]);
            Pin::new(io).consume(1);
        }
        Poll::Ready(Ok(()))
    }
}

async fn serve(server: &Server, io: &mut Io) -> Result<(), String> {
    let idle = server.0.config.limits.rpc_client_timeout;
    // ruling: M4c-Q37, Q93: one msgpack map within 4 MiB; anything else closes without a reply.
    // Headers read at once share the `0x04` listener budget, so they cannot exhaust memory.
    let budget = Arc::clone(&server.0.listener_budget);
    let raw = timeout(
        idle,
        ValueReader::new(OneByte(io), SNAPSHOT_HEADER_MAX)
            .with_budget(budget)
            .next(),
    )
    .await
    // unsu text
    .map_err(|_| "no header within the client timeout".to_owned())?
    .map_err(|e| e.to_string())?
    // unsu text
    .ok_or("closed before a header")?;
    let req: SnapshotRequest = decode_body(&raw).map_err(|e| e.text)?;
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
    // ruling: M4c-Q102: after the header checks, before any archive byte.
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
            Leader::Other(addr) => relay_save(server, io, &addr, &raw, idle).await,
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
        Leader::Other(addr) => {
            // The leader proposes the archive in parts, each within propose_timeout, then
            // waits for the Restore entry (ruling M4c-Q101).
            let parts = u32::try_from(archive.len().div_ceil(RESTORE_PART) + 1).unwrap_or(u32::MAX);
            let wait = server
                .0
                .propose_timeout
                .saturating_mul(parts)
                .saturating_add(idle);
            relay_restore(server, io, &addr, &raw, &archive, wait).await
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
    io.shutdown().await.map_err(|e| e.to_string())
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

/// Reads one chunk of `from` within `idle`; empty at the end.
async fn read(from: &mut (impl AsyncRead + Unpin), idle: Duration) -> Result<Vec<u8>, String> {
    let mut buf = Vec::with_capacity(CHUNK);
    timeout(idle, (&mut *from).take(CHUNK as u64).read_to_end(&mut buf))
        .await
        // unsu text
        .map_err(|_| "no byte within the timeout".to_owned())?
        .map_err(|e| e.to_string())?;
    Ok(buf)
}

/// The client's archive up to its half-close, or its length once it is over `bound`. `Err`
/// when the client sent no byte within `idle` (ruling M4c-Q93: a close without a reply).
async fn read_archive(
    io: &mut Io,
    bound: u64,
    idle: Duration,
) -> Result<Result<Vec<u8>, u64>, String> {
    let mut archive = Vec::new();
    loop {
        let len = u64::try_from(archive.len()).unwrap_or(u64::MAX);
        if len > bound {
            return Ok(Err(len));
        }
        let room = bound
            .saturating_add(1)
            .saturating_sub(len)
            .min(CHUNK as u64);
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

/// Saves this server's state: the reply, then the archive (ruling M4c-Q93).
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
    let (archive, index) = match saved {
        Ok(saved) => saved,
        Err(e) => return answer(io, &failure(e.to_string())?, idle).await,
    };
    // ruling: M4c-Q62: on the leader KnownLeader true and LastContact 0.
    let (known_leader, last_contact) = server.contact_meta();
    let mut bytes = encode(&SnapshotResponse {
        index,
        known_leader,
        last_contact,
        ..SnapshotResponse::default()
    })?;
    bytes.extend_from_slice(&archive);
    answer(io, &bytes, idle).await
}

/// Opens a `0x05` connection to the leader and sends it the client's header unchanged
/// (ruling M4c-Q38).
async fn dial_leader(
    server: &Server,
    addr: &str,
    header: &[u8],
    idle: Duration,
) -> Result<BoxIo, String> {
    let mut leader = server
        .0
        .forward
        .dial(addr, RPC_SNAPSHOT)
        .await
        .map_err(|e| e.to_string())?;
    write(&mut leader, header, idle).await?;
    Ok(leader)
}

/// Copies `from` to the client until `from` ends, each read within `wait`, then closes.
async fn relay(
    io: &mut Io,
    from: &mut BoxIo,
    wait: Duration,
    idle: Duration,
) -> Result<(), String> {
    loop {
        let chunk = read(from, wait).await?;
        if chunk.is_empty() {
            return io.shutdown().await.map_err(|e| e.to_string());
        }
        write(io, &chunk, idle).await?;
    }
}

/// A save on a follower: after the client's half-close, the leader's reply and archive
/// (`rpc.md` §9.11, ruling M4c-Q38).
async fn relay_save(
    server: &Server,
    io: &mut Io,
    addr: &str,
    header: &[u8],
    idle: Duration,
) -> Result<(), String> {
    // A save carries nothing after its header; what the client sends is dropped, up to the
    // header's bound.
    let mut dropped = 0;
    loop {
        let n = read(io, idle).await?.len();
        if n == 0 {
            break;
        }
        dropped += n;
        if dropped > SNAPSHOT_HEADER_MAX {
            // unsu text
            return Err("bytes after a save header".to_owned());
        }
    }
    let mut leader = match dial_leader(server, addr, header, idle).await {
        Ok(leader) => leader,
        // unsu text, after Consul's prefix (rpc.md §9.4)
        Err(e) => return answer(io, &failure(format!("{FORWARDED}{e}"))?, idle).await,
    };
    leader.shutdown().await.map_err(|e| e.to_string())?;
    relay(io, &mut leader, idle, idle).await
}

/// A restore on a follower: the archive to the leader, then its reply (`rpc.md` §9.11,
/// ruling M4c-Q38).
async fn relay_restore(
    server: &Server,
    io: &mut Io,
    addr: &str,
    header: &[u8],
    archive: &[u8],
    wait: Duration,
) -> Result<(), String> {
    let idle = server.0.config.limits.rpc_client_timeout;
    let sent = async {
        let mut leader = dial_leader(server, addr, header, idle).await?;
        for chunk in archive.chunks(CHUNK) {
            write(&mut leader, chunk, idle).await?;
        }
        leader.shutdown().await.map_err(|e| e.to_string())?;
        Ok::<_, String>(leader)
    };
    match sent.await {
        Ok(mut leader) => relay(io, &mut leader, wait, idle).await,
        // unsu text, after Consul's prefix (rpc.md §9.4)
        Err(e) => answer(io, &failure(format!("{FORWARDED}{e}"))?, idle).await,
    }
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
