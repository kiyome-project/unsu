//! Long work off the runtime's threads (ruling M5-Q40). The worker of tokio that last waited for
//! the sockets keeps that duty while it runs a task: long work on it holds up every connection,
//! those of Raft and gossip too.

use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{Semaphore, SemaphorePermit};

/// A reply of this many bytes takes long to encode or to decode (unsu value).
pub const LARGE: usize = 64 << 10;

/// How much long work runs at once in the process (unsu value).
static PERMITS: Semaphore = Semaphore::const_new(4);

/// The right to do long work: one of four permits, given back when it is dropped. Its holder waits
/// for nothing: not for another one, a client, a leader or a change. The default is none, for
/// short work.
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
    ///
    /// A current-thread runtime, as the tests on turmoil have it, has no other thread to go on
    /// with: there `work` runs as it is.
    pub fn run<T>(&self, work: impl FnOnce() -> T) -> T {
        let elsewhere =
            self.is_long() && Handle::current().runtime_flavor() != RuntimeFlavor::CurrentThread;
        if elsewhere {
            tokio::task::block_in_place(work)
        } else {
            work()
        }
    }
}

/// Runs `work` with a [`Permit`] if it is `long`. The permit goes when `work` ends or panics, and
/// `work` does not run when the future is dropped before.
pub(crate) async fn offload<T>(long: bool, work: impl FnOnce() -> T) -> T {
    Permit::acquire(long).await.run(work)
}

/// All four permits: long work waits until they are dropped.
#[cfg(test)]
pub(crate) async fn all_permits() -> SemaphorePermit<'static> {
    PERMITS.acquire_many(4).await.unwrap()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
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
