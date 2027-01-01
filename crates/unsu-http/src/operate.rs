//! What the API asks of the process of the agent, and answers without an end.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::body::{Body, Bytes, HttpBody};
use axum::response::Response;
use hyper::body::Frame;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::serve::NoDeadline;

/// About the most bytes that go out as one piece (unsu value).
const PIECE: usize = 16 << 10;

/// What only the process can do.
pub trait Operate: Send + Sync {
    /// Takes the agent out of its cluster and ends its process. Done once the gossip pools are left; the API
    /// then stops, with the answer to this.
    fn leave(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;

    /// What is logged from now on at `level`, one line after the other, as text or `json`.
    ///
    /// # Errors
    /// See [`Refused`].
    fn monitor(&self, level: &str, json: bool) -> Result<Box<dyn Feed>, Refused>;
}

/// Why nobody can watch the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// There is no level of that name.
    Level,
    /// As many as may watch it already.
    Busy,
}

/// Pieces of an answer that come as time goes on.
pub trait Feed: Send {
    /// The next piece; `None` after the last one.
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Arc<[u8]>>>;
}

/// A body of what `feed` has, which goes out at once and ends with the API.
struct Endless {
    feed: Box<dyn Feed>,
    stopping: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl HttpBody for Endless {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let mut ready = Vec::new();
        let mut ended = false;
        while ready.len() < PIECE && !ended {
            match self.feed.poll_next(cx) {
                Poll::Ready(Some(piece)) => ready.extend_from_slice(&piece),
                Poll::Ready(None) => ended = true,
                Poll::Pending => break,
            }
        }
        if !ready.is_empty() {
            return Poll::Ready(Some(Ok(Frame::data(ready.into()))));
        }
        if ended || self.stopping.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    }
}

/// 200 with what `feed` gives until `stopping`. A reader that takes nothing is cut off (ruling M13-Q7).
pub(crate) fn endless(
    feed: Box<dyn Feed>,
    no_deadline: Option<&NoDeadline>,
    stopping: &CancellationToken,
) -> Response {
    if let Some(no_deadline) = no_deadline {
        no_deadline.stream();
    }
    let stopping = Box::pin(stopping.clone().cancelled_owned());
    Response::new(Body::new(Endless { feed, stopping }))
}
