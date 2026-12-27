//! The memory that large answers (ruling M5-Q43) and large request bodies (ruling M5-Q60) take. An
//! answer is held whole until its client has read it, and a body from its first byte on until its
//! handler is done with it: a client that stalls can make either last a quarter of an hour.

use std::sync::Arc;

use axum::body::Bytes;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use tokio::sync::{Semaphore, SemaphorePermit};
use unsu_server::{LARGE, Permit};

use crate::conventions::text;

const KIB: usize = 1_024;

/// What all that is above [`LARGE`] bytes may hold together.
struct Budget {
    /// In KiB, as the permits of `room`.
    size: usize,
    room: Semaphore,
    no_room: fn() -> Response,
}

impl Budget {
    const fn new(size: usize, no_room: fn() -> Response) -> Self {
        Self {
            size,
            room: Semaphore::const_new(size),
            no_room,
        }
    }
}

/// For answers: 1 GiB (unsu value).
static ANSWERS: Budget = Budget::new(1 << 20, || {
    // unsu text
    text(
        StatusCode::SERVICE_UNAVAILABLE,
        "unsu: other large answers take all the memory there is for them; ask for less, or try again",
    )
});

/// For request bodies: 256 MiB (unsu value; ruling M5-Q60). Not the one of the answers: clients
/// that do not read would stop writes.
static BODIES: Budget = Budget::new(256 << 10, || {
    // unsu text
    let mut res = text(
        StatusCode::SERVICE_UNAVAILABLE,
        "unsu: other large request bodies take all the memory there is for them; try again",
    );
    // The rest of the body is not read.
    let close = HeaderValue::from_static("close");
    res.headers_mut().insert(header::CONNECTION, close);
    res
});

/// What one answer holds of its budget, from the server's reply on until its last byte is handed
/// to the socket, or one request body of its own. Dropped, it gives that back.
///
/// While the answer is made from the reply, a large one holds its permit for long work here too.
/// So at most four decoded replies exist, which can be several times as large as they are charged:
/// what waits is a raw reply or a finished answer.
pub(crate) struct Charge {
    budget: &'static Budget,
    held: SemaphorePermit<'static>,
    pub permit: Permit,
    /// The place of a transaction that reads (ruling M5-Q71) or of a look at the machine, until the
    /// answer is made.
    pub place: Option<SemaphorePermit<'static>>,
}

/// The 503 of an answer that has no room.
pub(crate) fn no_room() -> Response {
    (ANSWERS.no_room)()
}

impl Charge {
    /// For an answer of `size` bytes.
    ///
    /// # Errors
    /// The 503 when there is no room for it.
    pub(crate) fn new(size: usize) -> Result<Self, Response> {
        Self::to(&ANSWERS, size)
    }

    /// For `size` bytes of a request body.
    ///
    /// # Errors
    /// The 503 when there is no room for them; the connection closes.
    pub(crate) fn body(size: usize) -> Result<Self, Response> {
        Self::to(&BODIES, size)
    }

    fn to(budget: &'static Budget, size: usize) -> Result<Self, Response> {
        let held = budget.room.try_acquire_many(0);
        let mut charge = Self {
            budget,
            held: held.map_err(|_| (budget.no_room)())?,
            permit: Permit::default(),
            place: None,
        };
        charge.resize(size)?;
        Ok(charge)
    }

    /// It has `size` bytes now. What is larger than the whole budget takes all of it.
    ///
    /// # Errors
    /// The 503 when there is no room for what it grew by.
    pub(crate) fn resize(&mut self, size: usize) -> Result<(), Response> {
        let kib = if size > LARGE {
            size.div_ceil(KIB).min(self.budget.size)
        } else {
            0
        };
        let held = self.held.num_permits();
        if let Some(more) = kib.checked_sub(held) {
            // At most the budget's size, so it fits.
            let more = u32::try_from(more).unwrap_or(u32::MAX);
            // Not waited for: a client that does not read would hold up all others.
            let more = self.budget.room.try_acquire_many(more);
            self.held.merge(more.map_err(|_| (self.budget.no_room)())?);
        } else {
            drop(self.held.split(held - kib));
        }
        Ok(())
    }

    /// `res`, whose body becomes this answer, with the charge.
    pub(crate) fn on(self, mut res: Response) -> Response {
        if self.held.num_permits() > 0 || self.permit.is_long() || self.place.is_some() {
            // An extension can be cloned.
            res.extensions_mut().insert(Arc::new(self));
        }
        res
    }

    /// What [`on`](Self::on) put on `res`.
    pub(crate) fn of(res: &mut Response) -> Option<Self> {
        res.extensions_mut()
            .remove::<Arc<Self>>()
            .and_then(Arc::into_inner)
    }

    /// `body`, which holds the charge until it is dropped.
    pub(crate) fn hold(self, body: Bytes) -> Bytes {
        if self.held.num_permits() == 0 {
            return body;
        }
        Bytes::from_owner(Charged {
            body,
            _charge: self,
        })
    }
}

struct Charged {
    body: Bytes,
    _charge: Charge,
}

impl AsRef<[u8]> for Charged {
    fn as_ref(&self) -> &[u8] {
        &self.body
    }
}

/// How much is free for answers, in KiB.
#[cfg(test)]
pub(crate) fn room() -> usize {
    ANSWERS.room.available_permits()
}
#[cfg(test)]
pub(crate) const ALL: usize = 1 << 20;

/// How much is free for request bodies, in KiB, of 256 MiB.
#[cfg(test)]
pub(crate) fn body_room() -> usize {
    BODIES.room.available_permits()
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: ARC-6, SEC-003
    #[test]
    fn a_charge_follows_the_size_of_its_answer() {
        // ruling: M5-Q43
        let used = || ALL - room();
        let mut a = Charge::new(LARGE).unwrap_or_else(|_| panic!());
        assert_eq!(used(), 0);
        for (size, kib) in [
            (LARGE + 1, 65),
            (200 * KIB, 200),
            (100 * KIB, 100),
            (KIB, 0),
            (4 * ALL * KIB, ALL),
            (100 * KIB, 100),
        ] {
            assert!(a.resize(size).is_ok());
            assert_eq!(used(), kib, "{size}");
        }
        // Another one that takes the rest, and none beside the two.
        let b = Charge::new((ALL - 100) * KIB);
        assert!(b.is_ok());
        assert_eq!(room(), 0);
        for refused in [Charge::new(LARGE + 1).err(), a.resize(101 * KIB).err()] {
            assert_eq!(refused.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        assert!(Charge::new(LARGE).is_ok());
        // One above the whole budget only where no other is held.
        drop(b);
        assert!(Charge::new(2 * ALL * KIB).is_err());
        assert_eq!(used(), 100);
        let res = a.on(Response::default());
        assert_eq!(used(), 100);
        drop(res);
        assert_eq!(used(), 0);
        let body = Charge::new(2 * ALL * KIB).map(|c| c.hold(Bytes::from_static(b"x")));
        let body = body.unwrap_or_else(|_| panic!());
        let part = body.slice(..1);
        drop(body);
        assert_eq!((used(), &part[..]), (ALL, &b"x"[..]));
        drop(part);
        assert_eq!(used(), 0);
    }
}
