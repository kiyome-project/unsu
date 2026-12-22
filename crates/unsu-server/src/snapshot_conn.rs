//! The snapshot stream `0x05` (`rpc.md` §6, §9.7, §9.11, §9.17 r; rulings M4c-Q37, Q38, Q93,
//! Q102, Q105): one request header, then a save's archive from the server or a restore's
//! archive from the client.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_rpc::{BoxIo, Conn, ValueReader};
use kiyome_snapshot::ArchiveError;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};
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

type Io = BoxIo;

/// Serves one `0x05` connection.
pub(crate) async fn serve_snapshot(server: Server, mut conn: Conn<Route>) {
    if let Err(why) = serve(&server, &mut conn.io).await {
        tracing::debug!("snapshot connection from {}: {why}", conn.peer);
    }
}

/// Reads one byte at a time from the stream, so a [`ValueReader`] over it takes nothing past
/// its value: the archive stays unread until the checks and the slot (review M1; rpc.md §9.11,
/// §9.17 r: a refusal then closes with it unread, a reset).
struct OneByte<'a>(&'a mut Io);

impl AsyncRead for OneByte<'_> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut one = [0u8; 1];
        let mut byte = ReadBuf::new(&mut one);
        if buf.remaining() > 0 {
            ready!(Pin::new(&mut *self.get_mut().0).poll_read(cx, &mut byte))?;
            buf.put_slice(byte.filled());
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
    let reply = encode(&SnapshotResponse {
        index,
        known_leader,
        last_contact,
        ..SnapshotResponse::default()
    })?;
    // Review M9: the archive is sent as it is, not copied behind the reply.
    write(io, &reply, idle).await?;
    answer(io, &archive, idle).await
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

/// Copies `from` to the client until `from` ends or fails, each read within `wait`. Returns
/// whether any byte reached the client, and how `from` ended: the bytes read before an error are
/// passed on first (review I1).
async fn relay(
    io: &mut Io,
    from: &mut (impl AsyncRead + Unpin),
    wait: Duration,
    idle: Duration,
) -> (bool, Result<(), String>) {
    let mut buf = vec![0; CHUNK];
    let mut copied = false;
    loop {
        let n = match read_some(from, &mut buf, wait).await {
            Ok(0) => return (copied, Ok(())),
            Ok(n) => n,
            Err(e) => return (copied, Err(e)),
        };
        if let Err(e) = write(io, buf.get(..n).unwrap_or_default(), idle).await {
            return (true, Err(e));
        }
        copied = true;
    }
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
            let closed = io.shutdown().await.map_err(|e| e.to_string());
            end.and(closed)
        }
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
        let mut leader = dial_leader(server, addr, header, idle).await?;
        leader.shutdown().await.map_err(|e| e.to_string())?;
        Ok::<_, String>(leader)
    };
    let (copied, end) = match sent.await {
        Ok(mut leader) => relay(io, &mut leader, idle, idle).await,
        Err(e) => (false, Err(e)),
    };
    finish(io, copied, end, idle).await
}

/// A restore on a follower: the archive to the leader, then its reply (`rpc.md` §9.11,
/// ruling M4c-Q38). The reply is read while the archive is sent, so a leader that refuses
/// before reading it (busy, no leader, its own bound) is still heard (review I1).
async fn relay_restore(
    server: &Server,
    io: &mut Io,
    addr: &str,
    header: &[u8],
    archive: &[u8],
    wait: Duration,
) -> Result<(), String> {
    let idle = server.0.config.limits.rpc_client_timeout;
    let leader = match dial_leader(server, addr, header, idle).await {
        Ok(leader) => leader,
        Err(e) => return finish(io, false, Err(e), idle).await,
    };
    let (mut from, mut to) = tokio::io::split(leader);
    let (copied, end, written) = {
        let upload = async {
            for chunk in archive.chunks(CHUNK) {
                write(&mut to, chunk, idle).await?;
            }
            to.shutdown().await.map_err(|e| e.to_string())
        };
        let recv = relay(io, &mut from, wait, idle);
        tokio::pin!(upload, recv);
        let mut written = None;
        loop {
            tokio::select! {
                w = &mut upload, if written.is_none() => written = Some(w),
                (copied, end) = &mut recv => break (copied, end, written),
            }
        }
    };
    // A write that failed explains a reply that never came.
    let end = written.unwrap_or(Ok(())).and(end);
    finish(io, copied, end, idle).await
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
    use super::*;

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
}
