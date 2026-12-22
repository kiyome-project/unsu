//! The propose lane: one Consul entry into the Raft log, stamped with the leader's wall time
//! (M4-Q7), under a size cap (ruling M4c-Q18) and a deadline (ruling M4c-Q30).

use kiyome_raft::openraft::error::{ClientWriteError, RaftError};
use unsu_fsm::Applied;

use crate::Server;
use crate::raft::{LogEntry, MAX_ENTRY};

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
    /// wall time in Unix nanoseconds, and returns what applying it answered.
    ///
    /// # Errors
    /// [`ProposeError`]: refused before Raft for its size or a halt, refused by a follower,
    /// not committed within `propose_timeout`, or a Raft failure.
    pub async fn propose(&self, entry: Vec<u8>) -> Result<Applied, ProposeError> {
        if entry.len() > MAX_ENTRY {
            return Err(ProposeError::TooLarge);
        }
        if let Some(reason) = self.halted() {
            return Err(ProposeError::Halted(reason));
        }
        // M4-Q7: the leader's time; before 1970 reads as 0.
        let now_unix_nanos = u64::try_from(self.0.clock.now().as_nanosecond()).unwrap_or(0);
        let write = self.0.raft.client_write(LogEntry::Fsm {
            now_unix_nanos,
            entry,
        });
        // ruling: M4c-Q30: openraft 0.9 has no check-quorum step-down.
        let Ok(written) = tokio::time::timeout(self.0.propose_timeout, write).await else {
            return Err(ProposeError::Timeout);
        };
        match written {
            Ok(response) => Ok(response.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => {
                Err(ProposeError::NotLeader {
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
