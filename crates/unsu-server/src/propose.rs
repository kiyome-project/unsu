//! The propose lane: one Consul entry into the Raft log, stamped with the leader's wall time
//! (M4-Q7), under a size cap (ruling M4c-Q18) and a deadline (ruling M4c-Q30), in the order of
//! the write lane (ruling M4c-Q63).

use std::cell::Cell;
use std::future::Future;
use std::time::Duration;

use kiyome_raft::openraft::ServerState;
use kiyome_raft::openraft::error::{CheckIsLeaderError, ClientWriteError, RaftError};
use unsu_fsm::MessageType;
use unsu_rpc::GROUP_LEN;

use crate::Server;
use crate::raft::{Committed, LogEntry, MAX_ENTRY};

tokio::task_local! {
    /// Of the write that a call waits for: whether Raft may have got it.
    static PROPOSED: Cell<bool>;
}

/// Runs `write`, in which [`is_proposed`] says what became of it.
pub(crate) async fn watched<T>(write: impl Future<Output = T>) -> T {
    PROPOSED.scope(Cell::new(false), write).await
}

/// Whether Raft may have got the write under [`watched`].
pub(crate) fn is_proposed() -> bool {
    PROPOSED.try_with(Cell::get).unwrap_or(false)
}

/// Notes that Raft gets an entry or a membership change now.
/// In the task of the call: a task that it starts does not have the note.
pub(crate) fn proposes() {
    // Of the leader's own ones nobody asks.
    let _ = PROPOSED.try_with(|p| p.set(true));
}

/// Why an entry was not committed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProposeError {
    /// This server does not lead; `leader` is the leader's RPC address when known.
    // unsu text
    #[error("not the leader")]
    NotLeader {
        /// The leader's RPC address.
        leader: Option<String>,
    },
    /// openraft refused the entry once it had it: this server lost its leadership around the
    /// proposal, and the entry was dropped before the append or truncated after it. The caller
    /// must not propose it again elsewhere (ruling M4c-Q83).
    // unsu text
    #[error("the leader changed after the proposal")]
    LeaderChanged {
        /// The leader's RPC address.
        leader: Option<String>,
    },
    /// The state machine halted for this reason (FSM-2, ruling M4c-Q26).
    // unsu text
    #[error("the server halted: {0}")]
    Halted(String),
    /// The entry is longer than [`MAX_ENTRY`] (ruling M4c-Q18).
    // unsu text
    #[error("entry is larger than {MAX_ENTRY} bytes")]
    TooLarge,
    /// No commit within `propose_timeout` (ruling M4c-Q30); the entry may still commit.
    // unsu text
    #[error("no commit within the propose timeout")]
    Timeout,
    /// Raft failed otherwise.
    // unsu text
    #[error("raft: {0}")]
    Raft(String),
}

impl Server {
    /// Proposes `entry` (the type byte, then the msgpack body), stamped with this server's
    /// wall time in Unix nanoseconds, and returns what applying it answered with the store
    /// index. It holds a read guard of the write lane until the entry has applied.
    ///
    /// # Errors
    /// [`ProposeError`]: refused before Raft for its size or a halt, refused by a follower,
    /// not committed within `propose_timeout`, or a Raft failure.
    pub async fn propose(&self, entry: Vec<u8>) -> Result<Committed, ProposeError> {
        self.admit(&entry)?;
        deadline(self.0.propose_timeout, async {
            let _lane = self.0.lane.read().await;
            self.write_entry(LogEntry::Fsm {
                now_unix_nanos: self.now(),
                entry,
            })
            .await
        })
        .await
    }

    /// Proposes an entry of the leader's own subsystems, as [`propose`](Self::propose) does,
    /// after waiting for the end of a leadership transfer (ruling M4d-Q82).
    ///
    /// # Errors
    /// As for [`propose`](Self::propose); the wait does not count towards `propose_timeout`.
    pub(crate) async fn propose_own(&self, entry: Vec<u8>) -> Result<Committed, ProposeError> {
        self.unpaused().await;
        self.propose(entry).await
    }

    /// Proposes `entry` as [`propose`](Self::propose) does, if `check` passes on the latest
    /// state at the time stamped into the entry; an `Err` from `check` proposes nothing. It
    /// holds the write guard of the lane, so every entry before it has applied when `check`
    /// runs and every lane entry after it follows it in the log (ruling M4c-Q63).
    ///
    /// # Errors
    /// [`ProposeError`] as for [`propose`](Self::propose); the wait for the lane and for the
    /// earlier entries counts towards `propose_timeout`.
    pub async fn propose_checked<E: Send>(
        &self,
        entry: Vec<u8>,
        check: impl FnOnce(&unsu_state::Snapshot, u64) -> Result<(), E> + Send,
    ) -> Result<Result<Committed, E>, ProposeError> {
        self.admit(&entry)?;
        self.propose_built(|snap, now| check(snap, now).map(|()| entry))
            .await
    }

    /// Proposes the entry that `build` makes of the latest state, as
    /// [`propose_checked`](Self::propose_checked) does with its check: no lane entry comes
    /// between that state and the entry.
    ///
    /// # Errors
    /// As for [`propose_checked`](Self::propose_checked).
    pub(crate) async fn propose_built<E: Send>(
        &self,
        build: impl FnOnce(&unsu_state::Snapshot, u64) -> Result<Vec<u8>, E> + Send,
    ) -> Result<Result<Committed, E>, ProposeError> {
        deadline(self.0.propose_timeout, async {
            let _lane = self.0.lane.write().await;
            self.applied_all().await?;
            let now = self.now();
            let checked = self.0.machine.applied().map(|id| id.index);
            let entry = match build(&self.reader().snapshot(), now) {
                Ok(entry) => entry,
                Err(e) => {
                    // ruling: M4c-Q79: a deposed leader must not refuse from stale state.
                    self.confirm_leadership(checked).await?;
                    return Ok(Err(e));
                }
            };
            self.admit(&entry)?;
            self.write_entry(LogEntry::Fsm {
                now_unix_nanos: now,
                entry,
            })
            .await
            .map(Ok)
        })
        .await
    }

    /// Proposes `entry` under the lane's read guard, as [`propose`](Self::propose) does, within
    /// `timeout`.
    pub(crate) async fn propose_entry(
        &self,
        entry: LogEntry,
        timeout: Duration,
    ) -> Result<Committed, ProposeError> {
        if let Some(reason) = self.halted() {
            return Err(ProposeError::Halted(reason));
        }
        deadline(timeout, async {
            let _lane = self.0.lane.read().await;
            self.write_entry(entry).await
        })
        .await
    }

    /// Proposes `id` as the Raft group's (ruling M4d-Q95), under the lane's read guard.
    ///
    /// # Errors
    /// [`ProposeError`] as for [`propose`](Self::propose).
    #[doc(hidden)]
    pub async fn propose_group(&self, id: [u8; GROUP_LEN]) -> Result<Committed, ProposeError> {
        self.propose_entry(LogEntry::Group { id }, self.0.propose_timeout)
            .await
    }

    /// Refuses `entry` before Raft for its size or a halt.
    fn admit(&self, entry: &[u8]) -> Result<(), ProposeError> {
        if entry.len() > MAX_ENTRY {
            return Err(ProposeError::TooLarge);
        }
        match self.halted() {
            Some(reason) => Err(ProposeError::Halted(reason)),
            None => Ok(()),
        }
    }

    /// M4-Q7: the leader's time; before 1970 reads as 0.
    fn now(&self) -> u64 {
        u64::try_from(self.0.clock.now().as_nanosecond()).unwrap_or(0)
    }

    /// Waits until every entry of this leader's log has applied: entries no guard covers, a
    /// `propose` that timed out or an earlier term's, come before a check too. A non-leader
    /// answers [`ProposeError::NotLeader`] before any check (ruling M4c-Q79).
    // ruling: M4c-Q63 (amended)
    // shortcut: a timed-out `propose` that the Raft core has queued but not yet shown in its
    // metrics is missed; it needs a core stalled for about `propose_timeout`. Upgrade if one is
    // seen.
    async fn applied_all(&self) -> Result<(), ProposeError> {
        let mut metrics = self.0.raft.metrics();
        loop {
            // Copied out, the guard dropped before `leader_addr` borrows the
            // channel again. tokio's watch is a std `RwLock`, which refuses a second read while
            // openraft's core waits to write: both would block for good. turmoil runs on one
            // thread, so no test can show it.
            let (leads, caught_up) = {
                let m = metrics.borrow_and_update();
                let caught_up = m.last_applied.map(|id| id.index) >= m.last_log_index;
                (m.state == ServerState::Leader, caught_up)
            };
            if !leads {
                return Err(ProposeError::NotLeader {
                    leader: self.leader_addr(),
                });
            }
            if caught_up {
                return Ok(());
            }
            if metrics.changed().await.is_err() {
                // unsu text
                return Err(ProposeError::Raft("raft stopped".to_owned()));
            }
        }
    }

    /// Confirms with a quorum that this server still leads and that the check read every
    /// entry up to the confirmed read point (`checked` is the log index it read); otherwise
    /// [`ProposeError::NotLeader`], and the call is routed again (ruling M4c-Q79).
    async fn confirm_leadership(&self, checked: Option<u64>) -> Result<(), ProposeError> {
        match self.0.raft.ensure_linearizable().await {
            Ok(read) if read.map(|id| id.index) > checked => {
                Err(ProposeError::NotLeader { leader: None })
            }
            Ok(_) => Ok(()),
            Err(RaftError::APIError(CheckIsLeaderError::ForwardToLeader(f))) => {
                Err(ProposeError::NotLeader {
                    leader: f.leader_node.map(|n| n.addr),
                })
            }
            Err(RaftError::APIError(_)) => Err(ProposeError::NotLeader { leader: None }),
            Err(e) => Err(self
                .halted()
                .map_or_else(|| ProposeError::Raft(e.to_string()), ProposeError::Halted)),
        }
    }

    /// Writes `entry` and waits for its apply. A non-leader answers
    /// [`ProposeError::NotLeader`] before openraft sees the entry; openraft's own refusal after
    /// that is [`ProposeError::LeaderChanged`] (ruling M4c-Q83).
    pub(crate) async fn write_entry(&self, entry: LogEntry) -> Result<Committed, ProposeError> {
        // The borrow ends with this block, before `leader_addr`'s.
        let (leads, last) = {
            let metrics = self.0.raft.metrics();
            let m = metrics.borrow();
            (
                m.state == ServerState::Leader,
                m.last_log_index.unwrap_or(0),
            )
        };
        if !leads {
            return Err(ProposeError::NotLeader {
                leader: self.leader_addr(),
            });
        }
        // Before the proposal, and given back however this ends, by a dropped future too. The entry
        // comes after all that this leader's log has now, so a backlog that is still to apply has
        // no results.
        let is_txn = matches!(&entry, LogEntry::Fsm { entry, .. }
            if entry.first() == Some(&(MessageType::Txn as u8)));
        let awaited = is_txn.then(|| self.0.machine.await_results(last));
        // openraft 0.9.26 answers `ForwardToLeader` both before the append and for an appended
        // entry that a new leader's log truncated; neither can apply, but the second was
        // proposed, so it is never routed again.
        proposes();
        let written = self.0.raft.client_write(entry).await;
        drop(awaited);
        match written {
            // This server lost its place and won it again in between, and its log was cut: the
            // entry has applied without its results.
            Ok(response) if is_txn && response.log_id.index <= last => {
                Err(ProposeError::LeaderChanged { leader: None })
            }
            Ok(response) => Ok(response.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => {
                Err(ProposeError::LeaderChanged {
                    leader: f.leader_node.map(|n| n.addr),
                })
            }
            // An apply error halts first, then stops openraft (ruling M4c-Q26).
            Err(e) => Err(self
                .halted()
                .map_or_else(|| ProposeError::Raft(e.to_string()), ProposeError::Halted)),
        }
    }
}

/// `work`, or [`ProposeError::Timeout`] after `timeout` from the call.
// ruling: M4c-Q30: a leader without a quorum leads on for a while.
async fn deadline<T>(
    timeout: Duration,
    work: impl Future<Output = Result<T, ProposeError>>,
) -> Result<T, ProposeError> {
    tokio::time::timeout(timeout, work)
        .await
        .unwrap_or(Err(ProposeError::Timeout))
}
