//! The Raft group ID (rulings M4d-Q88, Q94 to Q98): its file, and who may name it.
//!
//! A server rebuilt with `bootstrap = true` founds a group of its own. The ID in front of every
//! `0x55` frame keeps the two groups apart, so the rebuilt server cannot take the live cluster
//! over and lose acknowledged writes. An ID comes from three sources only: `Bootstrap::Single`
//! on a Raft that holds nothing, the first `LogEntry::Group` applied, and the leader of this
//! server: with a matched append ([`follows_member`]), or with the snapshot or the entries that
//! make a joining server part of the group. It is no secret and no authentication: that is TLS.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use kiyome_core::Rng;
use kiyome_raft::openraft::{BasicNode, Membership, Vote};
use unsu_rpc::{GROUP_LEN, Group, group_hex, group_id};

use crate::StartError;
use crate::raft::sync_dir;
use crate::server::write_aside;

/// This server's group ID and the file that keeps it, `raft/group`: 32 hex digits and a newline.
/// Clones share both.
#[derive(Debug, Clone)]
pub(crate) struct GroupFile {
    path: Arc<Path>,
    group: Group,
    /// Whether the file holds the ID. Held while the file is written.
    stored: Arc<Mutex<bool>>,
}

impl GroupFile {
    /// The ID stored in `raft_dir`; unknown without a file.
    ///
    /// # Errors
    /// [`StartError::Io`], which names the file, when it cannot be read or holds no group ID.
    pub(crate) fn open(raft_dir: &Path) -> Result<Self, StartError> {
        let path = raft_dir.join("group");
        let refused = |kind, why: String| {
            StartError::Io(io::Error::new(kind, format!("{}: {why}", path.display())))
        };
        let group = Group::default();
        let stored = match fs::read_to_string(&path) {
            Ok(text) => group_id(text.trim()).is_some_and(|id| group.set(id)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Ok(Self::new(path, group, false));
            }
            Err(e) => return Err(refused(e.kind(), e.to_string())),
        };
        if !stored {
            // unsu text
            let why = "not a Raft group ID (32 lower-case hex digits)".to_owned();
            return Err(refused(io::ErrorKind::InvalidData, why));
        }
        Ok(Self::new(path, group, true))
    }

    fn new(path: PathBuf, group: Group, stored: bool) -> Self {
        Self {
            path: Arc::from(path),
            group,
            stored: Arc::new(Mutex::new(stored)),
        }
    }

    pub(crate) fn group(&self) -> &Group {
        &self.group
    }

    /// Whether the ID is known and in the file.
    pub(crate) fn stored(&self) -> bool {
        *self.lock()
    }

    fn lock(&self) -> MutexGuard<'_, bool> {
        self.stored.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Draws a new ID and stores it, in place of a file that is there: for the founder of a
    /// group, before it initialises Raft (ruling M4d-Q95 (a)).
    ///
    /// # Errors
    /// The write's; also when an ID is known already, so no group is founded under the ID of
    /// another ([`GroupFile::discard`] comes first).
    pub(crate) fn create(&self, rng: &dyn Rng) -> io::Result<()> {
        let id = (u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64());
        if self.group.get().is_some() || !self.group.set(id.to_be_bytes()) {
            // unsu text
            return Err(io::Error::other("a new Raft group needs a new ID"));
        }
        self.store()?;
        tracing::info!(group = %group_hex(&id.to_be_bytes()), "new Raft group"); // unsu text
        Ok(())
    }

    /// Forgets the ID and removes its file: for a Raft that holds nothing, before anything
    /// has the [`Group`]. The ID is left from a start that died or from a deleted Raft log; with
    /// it the server could join no cluster (ruling M4d-Q95).
    ///
    /// # Errors
    /// The removal's.
    pub(crate) fn discard(&mut self) -> io::Result<()> {
        let Some(id) = self.group.get() else {
            return Ok(());
        };
        fs::remove_file(&self.path)?;
        self.sync()?;
        // unsu text
        tracing::warn!(group = %group_hex(&id), "Raft group ID removed: Raft holds no data");
        *self = Self::new(self.path.to_path_buf(), Group::default(), false);
        Ok(())
    }

    /// Takes `id` if no ID is known, and stores it; whether it took it. An ID that cannot be
    /// stored is logged and stays known, for [`GroupFile::store`] to try again.
    pub(crate) fn keep(&self, id: [u8; GROUP_LEN]) -> bool {
        if self.group.get().is_some() || !self.group.set(id) {
            return false;
        }
        if let Err(e) = self.store() {
            tracing::error!("Raft group ID not stored: {}: {e}", self.path.display()); // unsu text
        }
        true
    }

    /// Stores the ID if it is known and not stored yet.
    ///
    /// # Errors
    /// The write's.
    pub(crate) fn store(&self) -> io::Result<()> {
        if self.stored() {
            return Ok(());
        }
        let mut stored = self.lock();
        if let Some(id) = self.group.get() {
            write_aside(&self.path, format!("{}\n", group_hex(&id)).as_bytes())?;
            self.sync()?;
            *stored = true;
        }
        Ok(())
    }

    /// Syncs the directory of the file.
    fn sync(&self) -> io::Result<()> {
        self.path.parent().map_or(Ok(()), sync_dir)
    }
}

/// Whether `vote`, a frame's, is of the leader that a server whose own vote is `current` follows,
/// another than `me` and one that `members` holds: only its ID may be taken (ruling M4d-Q96). Two
/// frames can be answered at once, and the server then follows the later vote only.
pub(crate) fn follows_member(
    vote: &Vote<u128>,
    current: &Vote<u128>,
    members: &Membership<u128, BasicNode>,
    me: u128,
) -> bool {
    let leader = vote.leader_id.node_id;
    vote == current && vote.is_committed() && leader != me && members.get_node(&leader).is_some()
}

/// Whether server `me` is a voter in `members`.
pub(crate) fn is_voter(members: &Membership<u128, BasicNode>, me: u128) -> bool {
    members.voter_ids().any(|id| id == me)
}

/// Whether server `me` serves a frame whose vote names `vote_node`, on a connection that carried
/// `theirs`, while it knows `own` and has `members` as its effective membership (ruling
/// M4d-Q96). With both known they must be equal. With one known, the node in the vote must be a
/// member, unless this server is no voter and knows none: it may be joining.
pub(crate) fn serves(
    own: Option<[u8; GROUP_LEN]>,
    theirs: Option<[u8; GROUP_LEN]>,
    vote_node: u128,
    members: &Membership<u128, BasicNode>,
    me: u128,
) -> bool {
    match (own, theirs) {
        (Some(own), Some(theirs)) => own == theirs,
        (None, None) => true,
        (None, Some(_)) if !is_voter(members, me) => true,
        _ => members.get_node(&vote_node).is_some(),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::collections::{BTreeMap, BTreeSet};
    use std::os::unix::fs::PermissionsExt as _;

    use kiyome_testkit::SeededRng;

    use super::*;
    use crate::raft::set_sync_dir_fails;

    const A: [u8; GROUP_LEN] = [0xa1; GROUP_LEN];
    const B: [u8; GROUP_LEN] = [0xb2; GROUP_LEN];

    fn text(dir: &Path) -> Option<String> {
        fs::read_to_string(dir.join("group")).ok()
    }

    // req: RFT-004
    #[test]
    fn file_is_private_and_survives_a_reopen() {
        // ruling: M4d-Q94.
        let dir = tempfile::tempdir().unwrap();
        let g = GroupFile::open(dir.path()).unwrap();
        assert_eq!((g.group().get(), g.stored()), (None, false));
        // Nothing is known, so nothing is written.
        g.store().unwrap();
        assert_eq!(text(dir.path()), None);
        assert!(g.keep(A));
        // The first one stays.
        assert!(!g.keep(B));
        assert!(g.stored());
        assert_eq!(text(dir.path()), Some(format!("{}\n", "a1".repeat(16))));
        let mode = fs::metadata(dir.path().join("group")).unwrap();
        assert_eq!(mode.permissions().mode() & 0o777, 0o600);
        // Written aside and renamed: no other file is left.
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        let again = GroupFile::open(dir.path()).unwrap();
        assert_eq!((again.group().get(), again.stored()), (Some(A), true));
    }

    // req: RFT-004
    #[test]
    fn malformed_group_file_refuses_start() {
        let dir = tempfile::tempdir().unwrap();
        for bad in [
            "a".repeat(31),
            "A1".repeat(16),
            "0".repeat(32),
            String::new(),
            "a1".repeat(17),
        ] {
            fs::write(dir.path().join("group"), format!("{bad}\n")).unwrap();
            let e = GroupFile::open(dir.path()).unwrap_err().to_string();
            assert!(
                e.contains(dir.path().join("group").to_str().unwrap()),
                "{e}"
            );
        }
        fs::write(dir.path().join("group"), [0xff; 33]).unwrap();
        let e = GroupFile::open(dir.path()).unwrap_err().to_string();
        assert!(
            e.contains(dir.path().join("group").to_str().unwrap()),
            "{e}"
        );
    }

    // req: RFT-004
    #[test]
    fn a_founder_never_uses_an_id_that_is_there() {
        // ruling: M4d-Q95 (a): the file outlived a deleted Raft log.
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("group"), "a1".repeat(16)).unwrap();
        let rng = SeededRng::new(1);
        let mut g = GroupFile::open(dir.path()).unwrap();
        // Still known: refused, and the file stays.
        assert!(g.create(&rng).is_err());
        assert_eq!(text(dir.path()), Some("a1".repeat(16)));
        g.discard().unwrap();
        assert_eq!((g.group().get(), g.stored()), (None, false));
        assert_eq!(text(dir.path()), None);
        // Without a file it changes nothing.
        g.discard().unwrap();
        // Also over a file that came back meanwhile.
        fs::write(dir.path().join("group"), "a1".repeat(16)).unwrap();
        g.create(&rng).unwrap();
        let id = g.group().get().unwrap();
        assert_ne!(id, A);
        assert!(g.stored());
        assert_eq!(text(dir.path()), Some(format!("{}\n", group_hex(&id))));
    }

    // req: RFT-004
    #[test]
    fn an_id_that_is_not_stored_stays_known_and_is_stored_later() {
        let dir = tempfile::tempdir().unwrap();
        let g = GroupFile::open(dir.path()).unwrap();
        // The rename may not outlast a power loss, so the file does not count.
        set_sync_dir_fails(Some(""));
        let took = g.keep(A);
        let again = g.store().is_err();
        set_sync_dir_fails(None);
        assert_eq!((took, again), (true, true));
        assert_eq!((g.group().get(), g.stored()), (Some(A), false));
        g.store().unwrap();
        assert!(g.stored());
        assert_eq!(text(dir.path()), Some(format!("{}\n", "a1".repeat(16))));
        // Stored once: nothing is written any more.
        set_sync_dir_fails(Some(""));
        let stored = g.store();
        set_sync_dir_fails(None);
        stored.unwrap();
    }

    /// Voters 1 and 2, learner 3.
    fn members() -> Membership<u128, BasicNode> {
        let nodes = (1..=3).map(|i| (i, BasicNode::new(format!("192.0.2.{i}:8300"))));
        Membership::new(
            vec![BTreeSet::from([1, 2])],
            nodes.collect::<BTreeMap<_, _>>(),
        )
    }

    // req: RFT-004
    #[test]
    fn follows_member_needs_a_committed_vote_of_another_member() {
        // ruling: M4d-Q96.
        let m = members();
        let follows = |vote, current| follows_member(&vote, &current, &m, 2);
        let leader = Vote::new_committed(5, 1);
        assert!(follows(leader, leader));
        for vote in [
            Vote::new(5, 1),
            Vote::new_committed(5, 2),
            Vote::new_committed(5, 9),
        ] {
            assert!(!follows(vote, vote));
        }
        // Another leader came up while the frame was answered.
        assert!(!follows(leader, Vote::new_committed(6, 3)));
    }

    // req: RFT-004
    #[test]
    fn serves_asks_for_a_member_when_one_id_is_unknown() {
        // ruling: M4d-Q96. 9 is no member; 3 is a learner.
        let m = members();
        let serves = |own, theirs, node, me| serves(own, theirs, node, &m, me);
        for me in [1, 3, 9] {
            for node in [2, 9] {
                assert!(serves(Some(A), Some(A), node, me));
                assert!(!serves(Some(A), Some(B), node, me));
                assert!(serves(None, None, node, me));
                assert_eq!(serves(Some(A), None, node, me), node == 2);
                // Only a voter asks: another server may be joining.
                assert_eq!(serves(None, Some(A), node, me), node == 2 || me != 1);
            }
        }
        // A joiner with an empty Raft.
        let none = Membership::<u128, BasicNode>::default();
        assert!(super::serves(None, Some(A), 9, &none, 1));
        assert!(!super::serves(Some(A), None, 9, &none, 1));
    }
}
