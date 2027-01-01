//! Long work off the runtime's threads (ruling M5-Q40). The worker of tokio that last waited for
//! the sockets keeps that duty while it runs a task: long work on it holds up every connection,
//! those of Raft and gossip too.

use std::cell::{Cell, OnceCell};
use std::future::{pending, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

/// A reply of this many bytes takes long to encode or to decode (unsu value).
pub const LARGE: usize = 64 << 10;

/// How much long work runs at once in the process (unsu value).
static PERMITS: Semaphore = Semaphore::const_new(4);

/// How many filters are compiled or evaluated at once in the process (unsu value). One can take
/// seconds, so they wait for each other here and leave two of the four permits to other work.
static FILTERS: Semaphore = Semaphore::const_new(2);

/// The right to do long work: one of four permits, given back when it is dropped. Its holder waits
/// for nothing: not for another one, a place among the filters, a client, a leader or a change. So
/// whoever has a place among the filters gets a permit at last, and the two cannot wait for each
/// other. The default is none, for short work.
#[derive(Default)]
pub struct Permit(Option<SemaphorePermit<'static>>);

impl Permit {
    /// Waits for a permit; for work that is not `long` it takes none.
    pub async fn acquire(long: bool) -> Self {
        // The permits are never closed.
        Self(if long {
            PERMITS.acquire().await.ok()
        } else {
            None
        })
    }

    /// Whether there is one, for long work.
    #[must_use]
    pub fn is_long(&self) -> bool {
        self.0.is_some()
    }

    /// Runs `work`, long work off the runtime's threads. Until it ends, nothing else in the same
    /// task runs.
    pub fn run<T>(&self, work: impl FnOnce() -> T) -> T {
        if self.is_long() {
            in_place(work)
        } else {
            work()
        }
    }
}

/// Runs `work` here while the tasks of this worker go on at another thread: for what waits for a
/// disk, or for a lock that is held meanwhile.
///
/// A current-thread runtime, as the tests on turmoil have it, has no other thread to go on with:
/// there, and outside a runtime, `work` runs as it is.
pub(crate) fn in_place<T>(work: impl FnOnce() -> T) -> T {
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        _ => work(),
    }
}

/// What a piece of work is; `true` is [`Kind::Long`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Short,
    Long,
    /// Long work that compiles or evaluates the filter of a client.
    Filter,
}

impl Kind {
    /// The work of a client's filter, if there is `one`.
    pub(crate) fn filter(one: bool) -> Self {
        if one { Self::Filter } else { Self::Short }
    }
}

impl From<bool> for Kind {
    fn from(long: bool) -> Self {
        if long { Self::Long } else { Self::Short }
    }
}

/// Runs `work` with a [`Permit`] unless it is short; a filter first takes its place among the
/// filters, never the other way round (ruling M5-Q40). Both go when `work` ends or panics, and
/// `work` does not run when the future is dropped before.
pub(crate) async fn offload<T>(kind: impl Into<Kind>, work: impl FnOnce() -> T) -> T {
    let (done, _permit) = offload_on(kind, work).await;
    done
}

tokio::task_local! {
    /// Of the work under [`with_places`].
    static PLACES: Places;
}

struct Places {
    free: Arc<Semaphore>,
    own: OnceCell<OwnedSemaphorePermit>,
    refused: Cell<bool>,
}

/// Runs `work`, which takes one of `places` before its first long work, and has it until it ends.
/// With none free it ends there, and there is no result.
pub async fn with_places<T>(places: Arc<Semaphore>, work: impl Future<Output = T>) -> Option<T> {
    let places = Places {
        free: places,
        own: OnceCell::new(),
        refused: Cell::new(false),
    };
    let work = async {
        let mut work = pin!(work);
        poll_fn(|cx| {
            let done = work.as_mut().poll(cx);
            if PLACES.with(|p| p.refused.get()) {
                Poll::Ready(None)
            } else {
                done.map(Some)
            }
        })
        .await
    };
    PLACES.scope(places, work).await
}

/// Whether this runs under [`with_places`], so that long work needs a place.
pub(crate) fn needs_place() -> bool {
    PLACES.try_with(|_| ()).is_ok()
}

/// The places of [`with_places`] if this runs under it, for a task that works for this one.
#[must_use]
pub fn places() -> Option<Arc<Semaphore>> {
    PLACES.try_with(|p| Arc::clone(&p.free)).ok()
}

/// Whether this runs under [`with_places`] and has its place.
#[must_use]
pub fn has_place() -> bool {
    PLACES.try_with(|p| p.own.get().is_some()).unwrap_or(false)
}

/// Takes the place for long work, under [`with_places`]. Whoever waits for the long work of others
/// asks for it too.
pub async fn place() {
    let refused = PLACES.try_with(|p| {
        if p.own.get().is_none() {
            match Arc::clone(&p.free).try_acquire_owned() {
                // Checked above.
                Ok(place) => drop(p.own.set(place)),
                Err(_) => p.refused.set(true),
            }
        }
        p.refused.get()
    });
    if refused.unwrap_or(false) {
        // `with_places` drops this.
        pending::<()>().await;
    }
}

/// As [`offload`], and gives the permit with the result, for work that goes on with it.
pub(crate) async fn offload_on<T>(kind: impl Into<Kind>, work: impl FnOnce() -> T) -> (T, Permit) {
    let kind = kind.into();
    if kind != Kind::Short {
        place().await;
    }
    let _place = if kind == Kind::Filter {
        FILTERS.acquire().await.ok()
    } else {
        None
    };
    let permit = Permit::acquire(kind != Kind::Short).await;
    (permit.run(work), permit)
}

/// How many permits and how many places of the filters are free.
#[cfg(test)]
pub(crate) fn free() -> (usize, usize) {
    (PERMITS.available_permits(), FILTERS.available_permits())
}

/// All four permits: long work waits until they are dropped.
#[cfg(test)]
pub(crate) async fn all_permits() -> SemaphorePermit<'static> {
    PERMITS.acquire_many(4).await.unwrap()
}

/// Both places of the filters: another filter waits until they are dropped.
#[cfg(test)]
pub(crate) async fn all_filters() -> SemaphorePermit<'static> {
    FILTERS.acquire_many(2).await.unwrap()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    use std::thread::sleep;
    use std::time::{Duration, Instant};

    use super::*;

    const SOME: Duration = Duration::from_millis(200);

    // req: ARC-3
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn long_work_leaves_the_runtime_its_threads() {
        static RUNNING: AtomicUsize = AtomicUsize::new(0);
        static MOST: AtomicUsize = AtomicUsize::new(0);
        let start = Instant::now();
        let work: Vec<_> = (0..8)
            .map(|_| {
                tokio::spawn(offload(true, || {
                    MOST.fetch_max(RUNNING.fetch_add(1, SeqCst) + 1, SeqCst);
                    sleep(SOME);
                    RUNNING.fetch_sub(1, SeqCst);
                }))
            })
            .collect();
        // The one worker's thread is busy, and the runtime goes on.
        while RUNNING.load(SeqCst) < 4 && start.elapsed() < SOME {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(start.elapsed() < SOME, "{:?}", start.elapsed());
        // What is short waits for no permit.
        assert_eq!(offload(false, || 7).await, 7);
        assert!(start.elapsed() < SOME, "{:?}", start.elapsed());
        for w in work {
            w.await.unwrap();
        }
        assert_eq!(MOST.load(SeqCst), 4);
    }

    // req: ARC-3, ARC-6
    #[tokio::test(flavor = "multi_thread")]
    async fn slow_filters_leave_two_permits_to_the_rest() {
        static RUNNING: AtomicUsize = AtomicUsize::new(0);
        static GO: AtomicBool = AtomicBool::new(false);
        let begin = Instant::now();
        let filters: Vec<_> = (0..8)
            .map(|_| {
                tokio::spawn(offload(Kind::Filter, move || {
                    RUNNING.fetch_add(1, SeqCst);
                    while !GO.load(SeqCst) && begin.elapsed() < 50 * SOME {
                        sleep(Duration::from_millis(1));
                    }
                }))
            })
            .collect();
        while RUNNING.load(SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // Two run and six wait.
        for _ in 0..8 {
            let list = tokio::time::timeout(10 * SOME, offload(true, || 7));
            assert_eq!(list.await, Ok(7));
        }
        assert_eq!(RUNNING.load(SeqCst), 2);
        // Those that wait for a permit take their turn among the lists.
        GO.store(true, SeqCst);
        for f in filters {
            f.await.unwrap();
        }
        assert_eq!(RUNNING.load(SeqCst), 8);
    }

    // req: ARC-3, ARC-6
    #[tokio::test(flavor = "multi_thread")]
    async fn a_panic_gives_the_permit_back() {
        for _ in 0..8 {
            let work = tokio::spawn(offload(true, || -> u8 { panic!("as intended") }));
            assert!(work.await.unwrap_err().is_panic());
        }
        let work = tokio::time::timeout(SOME, offload(true, || 7));
        assert_eq!(work.await, Ok(7));
    }

    // req: ARC-3
    #[tokio::test]
    async fn a_current_thread_runtime_runs_it_directly() {
        let thread = || std::thread::current().id();
        assert_eq!(offload(true, thread).await, thread());
    }
}
