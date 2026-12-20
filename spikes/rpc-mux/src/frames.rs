//! Frame counters for the replay evidence: yamux (rpc.md §2), HTTP/2 with gRPC
//! messages (§8.2) and TLS records (§8.5). A [`Tap`] feeds every byte a handler
//! reads into a counter, so the counts are of what the handler actually consumed.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The HTTP/2 client connection preface.
pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Which framing a counter parses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Proto {
    /// 12-byte yamux headers; only data frames carry a payload.
    Yamux,
    /// 9-byte HTTP/2 headers; `preface` for the client side.
    Http2 {
        /// Expect the 24-byte client preface first.
        preface: bool,
    },
    /// 5-byte TLS record headers.
    Tls,
}

/// Counts of one direction of one connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frames {
    proto: Proto,
    buf: Vec<u8>,
    grpc_buf: BTreeMap<u32, Vec<u8>>,
    /// Complete frames (records for TLS).
    pub frames: usize,
    /// Frames by type byte.
    pub by_type: BTreeMap<u8, usize>,
    /// yamux frames with the SYN flag.
    pub syn: usize,
    /// yamux frames with the ACK flag.
    pub ack: usize,
    /// Non-zero stream IDs seen.
    pub streams: BTreeSet<u32>,
    /// Complete gRPC length-prefixed messages in HTTP/2 DATA frames.
    pub grpc: usize,
    /// The HTTP/2 preface was present and correct.
    pub preface_ok: bool,
}

impl Frames {
    /// An empty counter.
    #[must_use]
    pub fn new(proto: Proto) -> Self {
        Self {
            proto,
            buf: Vec::new(),
            grpc_buf: BTreeMap::new(),
            frames: 0,
            by_type: BTreeMap::new(),
            syn: 0,
            ack: 0,
            streams: BTreeSet::new(),
            grpc: 0,
            preface_ok: false,
        }
    }

    /// Counts a whole recorded direction.
    #[must_use]
    pub fn of(proto: Proto, bytes: &[u8]) -> Self {
        let mut f = Self::new(proto);
        f.feed(bytes);
        f
    }

    /// Bytes after the last complete frame (0 when the input ends on a frame boundary).
    #[must_use]
    pub fn trailing(&self) -> usize {
        self.buf.len()
    }

    /// Feeds bytes; complete frames are counted, a partial one is kept.
    pub fn feed(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
        if self.proto == (Proto::Http2 { preface: true }) && !self.preface_ok {
            if self.buf.len() < PREFACE.len() {
                return;
            }
            self.preface_ok = self.buf.starts_with(PREFACE);
            self.buf.drain(..PREFACE.len());
        }
        loop {
            let (head, len) = match (self.proto, self.buf.as_slice()) {
                (Proto::Yamux, [_, kind, _, _, _, _, _, _, l0, l1, l2, l3, ..]) => {
                    let len = u32::from_be_bytes([*l0, *l1, *l2, *l3]);
                    (12, if *kind == 0 { len as usize } else { 0 })
                }
                (Proto::Http2 { .. }, [l0, l1, l2, ..]) if self.buf.len() >= 9 => {
                    (9, u32::from_be_bytes([0, *l0, *l1, *l2]) as usize)
                }
                (Proto::Tls, [_, _, _, l0, l1, ..]) => {
                    (5, usize::from(u16::from_be_bytes([*l0, *l1])))
                }
                _ => return,
            };
            if self.buf.len() < head + len {
                return;
            }
            let frame: Vec<u8> = self.buf.drain(..head + len).collect();
            self.count(&frame[..head], &frame[head..]);
        }
    }

    fn count(&mut self, head: &[u8], payload: &[u8]) {
        self.frames += 1;
        let (kind, id) = match self.proto {
            Proto::Yamux => {
                let flags = u16::from_be_bytes([head[2], head[3]]);
                self.syn += usize::from(flags & 1 != 0);
                self.ack += usize::from(flags & 2 != 0);
                (
                    head[1],
                    u32::from_be_bytes([head[4], head[5], head[6], head[7]]),
                )
            }
            Proto::Http2 { .. } => {
                let id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff;
                if head[3] == 0 {
                    self.grpc_data(id, head[4], payload);
                }
                (head[3], id)
            }
            Proto::Tls => (head[0], 0),
        };
        *self.by_type.entry(kind).or_default() += 1;
        if id != 0 {
            self.streams.insert(id);
        }
    }

    fn grpc_data(&mut self, id: u32, flags: u8, payload: &[u8]) {
        // PADDED (0x8): one pad-length byte, then data, then that many pad bytes.
        let data = match (flags & 0x8 != 0, payload.split_first()) {
            (true, Some((&pad, rest))) => &rest[..rest.len().saturating_sub(usize::from(pad))],
            _ => payload,
        };
        let buf = self.grpc_buf.entry(id).or_default();
        buf.extend_from_slice(data);
        while let [_, l0, l1, l2, l3, ..] = buf.as_slice() {
            let len = 5 + u32::from_be_bytes([*l0, *l1, *l2, *l3]) as usize;
            if buf.len() < len {
                break;
            }
            buf.drain(..len);
            self.grpc += 1;
        }
    }
}

/// Wraps an IO object and counts the frames of everything read through it.
pub struct Tap<T> {
    inner: T,
    frames: Arc<Mutex<Frames>>,
}

impl<T> Tap<T> {
    /// A tap and the shared counter it fills.
    pub fn new(inner: T, proto: Proto) -> (Self, Arc<Mutex<Frames>>) {
        let frames = Arc::new(Mutex::new(Frames::new(proto)));
        (
            Self {
                inner,
                frames: Arc::clone(&frames),
            },
            frames,
        )
    }
}

/// The counts so far.
#[must_use]
pub fn snapshot(frames: &Mutex<Frames>) -> Frames {
    frames
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

impl<T: AsyncRead + Unpin> AsyncRead for Tap<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = poll {
            self.frames
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .feed(&buf.filled()[before..]);
        }
        poll
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Tap<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_feeds_count_like_one_feed() {
        // yamux: window update SYN on stream 1, then a 3-byte data frame.
        let bytes = [
            0, 1, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 3, 7, 8, 9,
        ];
        let mut f = Frames::new(Proto::Yamux);
        for b in bytes {
            f.feed(&[b]);
        }
        assert_eq!(f, Frames::of(Proto::Yamux, &bytes));
        assert_eq!((f.frames, f.syn, f.trailing()), (2, 1, 0));
    }

    #[test]
    fn grpc_message_across_padded_data_frames() {
        let mut bytes = PREFACE.to_vec();
        // DATA, stream 1, PADDED, pad 2: first 3 bytes of a 6-byte gRPC message (len 1).
        bytes.extend([0, 0, 6, 0, 0x8, 0, 0, 0, 1, 2, 0, 0, 0, 0, 0]);
        // DATA, stream 1: the remaining 3 bytes.
        bytes.extend([0, 0, 3, 0, 0, 0, 0, 0, 1, 0, 1, 42]);
        let f = Frames::of(Proto::Http2 { preface: true }, &bytes);
        assert!(f.preface_ok);
        assert_eq!((f.frames, f.grpc, f.trailing()), (2, 1, 0));
    }
}
